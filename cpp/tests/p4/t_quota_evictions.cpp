// The store is a first-in, first-out queue at its quota: the engine evicts
// the oldest records itself once a second after flatsql_set_quota, and an
// explicit QUOTA_GC evicts the same way. flatsql_stats counts the records
// both evict (kStQuotaRecords), so a node can show its FIFO evictions (stack
// #1400); until 3.12.19 neither pass counted anything.
#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "internal.h"
#include "p4/p4_test.h"

using namespace p4t;

namespace {

constexpr long kRecords = 4000;

std::vector<uint8_t> recordFrame(long i) { return ommFrame(uint32_t(60000 + i), "2026-001A", isoTime(1790000000 + i)); }

// Records of [0, kRecords) the store still holds.
long held() {
    long n = 0;
    for (long at = 0; at < kRecords; at += 512) {
        std::vector<std::vector<uint8_t>> cids;
        for (long i = at; i < std::min(kRecords, at + 512); i++) {
            uint8_t cid[36];
            cidOf(recordFrame(i), cid);
            cids.emplace_back(cid, cid + 36);
        }
        const Result g = get("OMM", cids);
        if (g.status != FLATSQL_OK) return -1;
        n += long(g.rows.size());
    }
    return n;
}

uint64_t evicted() {
    const std::vector<uint64_t> v = stats();
    return v.size() > size_t(flatsql::p4::kStQuotaRecords) ? v[flatsql::p4::kStQuotaRecords] : UINT64_MAX;
}

}  // namespace

FLATSQL_TEST(t_quota_evictions_counted) {
    const std::string dir = scratchDir("t_quota_evictions_counted");
    REQUIRE(openEngine(dir) == FLATSQL_OK, "open");
    REQUIRE(registerType(ommType()) == FLATSQL_OK, "register");
    // Arrival order is record order: 40 batches of 100, each a second later.
    for (long at = 0; at < kRecords; at += 100) {
        Batch b;
        b.type = "OMM";
        b.peer = "12D3KooWQuotaFifo";
        b.at = 1790000000 + at;
        for (long i = at; i < at + 100; i++) {
            In in;
            in.frame = recordFrame(i);
            in.ts = 1790000000 + at;
            b.recs.push_back(std::move(in));
        }
        const Result w = put(b);
        REQUIRE(w.status == FLATSQL_OK, "put: " + w.err);
    }
    REQUIRE(held() == kRecords, "every record is held");
    REQUIRE(evicted() == 0, "flatsql_stats has the quota-evicted entry, at 0");

    // An explicit QUOTA_GC: halve the bound until a pass evicts some records.
    uint64_t bound = 1ull << 30;
    int64_t dropped = 0;
    while (bound > 4096 && dropped == 0) {
        bound /= 2;
        TlvW q;
        q.u64(62, bound);
        const Result r = call(FLATSQL_OPC_QUOTA_GC, q.b);
        REQUIRE(r.status == FLATSQL_OK, "QUOTA_GC: " + r.err);
        dropped = r.i(0, "records_dropped");
    }
    REQUIRE(dropped > 0 && dropped < kRecords, "a QUOTA_GC evicts part of the store (" + std::to_string(dropped) + ")");
    CHECK_EQ(held(), kRecords - dropped, "QUOTA_GC's records_dropped are the records gone");
    CHECK_EQ(evicted(), uint64_t(dropped), "flatsql_stats counts QUOTA_GC's evictions");
    report("quota_gc_evicted_records", double(dropped), "records");

    // The engine's own pass, at half that bound.
    REQUIRE(flatsql_set_quota(double(bound / 2)) == FLATSQL_OK, "set quota");
    long now = held();
    for (int tries = 0; tries < 300 && now == kRecords - dropped; tries++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        now = held();
    }
    // Let the pass finish: the count settles once a second goes by unchanged.
    for (long last = -2; last != now;) {
        last = now;
        std::this_thread::sleep_for(std::chrono::milliseconds(1500));
        now = held();
    }
    REQUIRE(now >= 0 && now < kRecords - dropped, "the engine's own pass evicts (" + std::to_string(now) + " held)");
    CHECK_EQ(evicted(), uint64_t(kRecords - now), "flatsql_stats counts every record gone, both passes");
    report("engine_pass_evicted_records", double(kRecords - dropped - now), "records");
    REQUIRE(closeEngine() == FLATSQL_OK, "close");
    removeTree(dir);
}
