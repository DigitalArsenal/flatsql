// A compaction's heap grows with the feed's objects, never with its rows (stack #3020, flatsql#34).
//
// SQLite is built with SQLITE_TEMP_STORE=3, so its sorter keeps every row it orders in the heap. A compaction's fresh
// checkpoint picked each object's latest row with one ORDER BY over the whole feed, and a feed of tens of millions of
// rows ran into the hard heap limit there: from 2026-12-18 every compaction of host-02's CelesTrak MPE feed failed
// with NOMEM at 888 MiB, after rewriting the feed for thirteen minutes.
//
// t_compact_heap writes --records MPE rows (default 1,000,000) of --objects objects (default 2,000) under a hard heap
// limit of --heap-mib (default 64), each object's newest second held by two rows that differ only in their CIDs, and
// compacts the feed. The compaction answers OK. In the new checkpoint every object's latest row is the one SQLite's
// ORDER BY e DESC, cid, rid puts first for that object: the newest epoch, then the lowest CID, then the lowest rid.
#include <sqlite3.h>

#include <map>
#include <string>
#include <vector>

#include "internal.h"
#include "checkpoint.h"
#include "p4/p4_test.h"
#include "sql_bridge.h"

using namespace p4t;
namespace fp = flatsql::p4;
namespace flatsql { namespace p4 { P4Engine* currentEngine(); } }

namespace {
In mpeRow(long object, long second, double meanMotion) {
    In r;
    r.frame = mpeFrame("COMPACT-" + std::to_string(object), 1789000000.0 + double(second) * 600.0 + 0.25, meanMotion);
    r.ts = 1790000000;
    return r;
}
}  // namespace

FLATSQL_SLOW_TEST(t_compact_heap) {
    const long records = argInt("records", 1000000);
    const long objects = argInt("objects", 2000);
    const uint64_t hard = uint64_t(argInt("heap-mib", 64)) << 20;
    const long perObject = records / objects;  // seconds per object; the newest is held twice
    REQUIRE(perObject >= 2, "at least two rows an object");
    const std::string dir = scratchDir("t_compact_heap");
    EngineOpts o;
    o.hardHeap = hard;
    o.softHeap = hard / 10 * 9;
    REQUIRE(openEngine(dir, o) == FLATSQL_OK, "open a fresh store");
    REQUIRE(registerType(mpeType()) == FLATSQL_OK, "register MPE");
    Batch b;
    long written = 0;
    auto flush = [&]() {
        if (b.recs.empty()) return;
        const Result w = put(b);
        REQUIRE(w.status == FLATSQL_OK, "put at " + std::to_string(written) + ": " + w.err);
        written += long(b.recs.size());
        b.recs.clear();
    };
    b.type = "MPE";
    b.peer = "12D3KooWCompactHeap";
    b.tags.push_back(Tag{"compact-heap", "celestrak-gp", "", "b1", "", "", ""});
    for (long second = 0; second < perObject - 1; second++)
        for (long object = 0; object < objects; object++) {
            b.recs.push_back(mpeRow(object, second, 15.0 + double(second) * 1e-6));
            if (b.recs.size() == 4096) flush();
        }
    // The tie: two rows of the newest second, their CIDs in either order against their arrival.
    for (long object = 0; object < objects; object++) {
        b.recs.push_back(mpeRow(object, perObject - 1, 16.0));
        b.recs.push_back(mpeRow(object, perObject - 1, 16.5));
        if (b.recs.size() >= 4096) flush();
    }
    flush();
    std::printf("t_compact_heap: %ld rows of %ld objects written\n", written, objects);

    auto* e = fp::currentEngine();
    auto* t = e->findType("MPE");
    REQUIRE(t, "the MPE type");
    fp::Feed* feed = nullptr;
    {
        std::lock_guard<std::mutex> lock(t->mu);
        for (auto& f : t->feeds)
            if (f && f->provider == "compact-heap") feed = f.get();
    }
    REQUIRE(feed, "the feed");
    fp::Internal in;
    in.what = feed->fid;
    in.force = true;
    const int32_t compacted = fp::runOnWriter(e, t, fp::kOpCompact, &in);
    std::printf("t_compact_heap: compaction status %d (%s); SQLite heap peak %llu MiB of %llu\n", int(compacted),
                in.err.c_str(), (unsigned long long)(p4sql_heap_peak() >> 20), (unsigned long long)(hard >> 20));
    REQUIRE(compacted == FLATSQL_OK && in.b > 0, "compaction under the heap limit: " + in.err);

    std::map<uint32_t, fp::CheckpointLatest> latest;
    {
        std::lock_guard<std::mutex> lock(t->mu);
        REQUIRE(feed->checkpoint, "the new generation's checkpoint");
        latest = feed->checkpoint->latest;
    }
    // SQLite's answer, one object at a time through r_ke (a compaction merges every row first), so each sort holds
    // one object's rows under the same heap limit.
    fp::Conn* reader = nullptr;
    std::string err;
    REQUIRE(fp::openConn(feed->path, fp::OpenKind::Reader, 4096, 0, &reader, &err) == SQLITE_OK, "a reader: " + err);
    sqlite3_stmt* keys = reader->sql("SELECT count(DISTINCT kk) FROM r INDEXED BY r_ke WHERE m=1 AND kk IS NOT NULL AND e IS NOT NULL");
    sqlite3_stmt* best = reader->sql("SELECT e,rid FROM r INDEXED BY r_ke WHERE kk=?1 AND m=1 AND e IS NOT NULL ORDER BY e DESC,cid,rid LIMIT 1");
    sqlite3_stmt* tied = reader->sql("SELECT min(rid) FROM r INDEXED BY r_ke WHERE kk=?1 AND m=1 AND e=?2");
    REQUIRE(keys && best && tied, "the reader's queries");
    REQUIRE(sqlite3_step(keys) == SQLITE_ROW, "the object count");
    CHECK_EQ(long(latest.size()), long(sqlite3_column_int64(keys, 0)), "one latest row per object");
    CHECK_EQ(long(latest.size()), objects, "every object");
    sqlite3_reset(keys);
    long wrong = 0, ties = 0;
    for (const auto& x : latest) {
        sqlite3_bind_int64(best, 1, x.first);
        if (sqlite3_step(best) != SQLITE_ROW || sqlite3_column_int64(best, 0) != x.second.epoch ||
            uint64_t(sqlite3_column_int64(best, 1)) != x.second.rid)
            wrong++;
        sqlite3_reset(best);
        sqlite3_bind_int64(tied, 1, x.first);
        sqlite3_bind_int64(tied, 2, x.second.epoch);
        if (sqlite3_step(tied) == SQLITE_ROW && uint64_t(sqlite3_column_int64(tied, 0)) < x.second.rid) ties++;
        sqlite3_reset(tied);
    }
    delete reader;
    std::printf("t_compact_heap: %ld of %ld objects' latest rows arrived after a row of the same second with a higher CID\n",
                ties, objects);
    CHECK(ties > 0 && ties < objects, "the ties go both ways against arrival");
    CHECK_EQ(wrong, 0, "every object's latest row is the one ORDER BY e DESC, cid, rid puts first");
    CHECK_EQ(closeEngine(300000), FLATSQL_OK, "the stop");
    removeTree(dir);
}
