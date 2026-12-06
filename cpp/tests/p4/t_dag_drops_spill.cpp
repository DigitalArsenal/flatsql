// A lane's list of dropped blocks does not stay in linear memory (stack #818).
//
// The DAG cache gains one drop per removed record and keeps it for the
// generation, so a lane heavy in deletes and supersedes grew it without bound
// (a std::string CID per drop, about 88 bytes of heap a removal). It now
// spills to <root>/dagcache/<stream>.<generation>.drops in 65,536-entry
// blocks of 48 bytes, as frames and rows do (stack #1366).
//
// t_dag_drops_spill stores 210,000 records in one feed and deletes all of
// them in one DELETE call (one round: every removal lands in generation 0,
// whenever the compaction that follows starts), then asks the engine for the
// feed's DROPS through its public call. The answer names every deleted
// record, and the drops scratch file holds the list's full blocks: at least
// 3 x 65,536 x 48 bytes on disk while the cache lives. Before the change
// there is no such file (the list was all heap).
#include <array>
#include <filesystem>
#include <set>
#include <string>
#include <vector>

#include "internal.h"
#include "p4/p4_test.h"

using namespace p4t;

namespace {
const char* kProvider = "dag";
const char* kSource = "drops";
constexpr long kRecords = 210000;

std::vector<uint8_t> object(long i) {
    return ommFrame(uint32_t(100000 + i), "2026-" + std::to_string(200000 + i), isoTime(1789000000 + i % 86400));
}
bool deleteCids(const std::vector<std::array<uint8_t, 36>>& cids) {
    const uint32_t n = uint32_t(cids.size());
    std::vector<uint8_t> body{uint8_t(n), uint8_t(n >> 8), uint8_t(n >> 16), uint8_t(n >> 24)};
    for (const auto& c : cids) body.insert(body.end(), c.begin(), c.end());
    TlvW del;
    del.text(1, "OMM").raw(40, body.data(), body.size());
    return call(FLATSQL_OPC_DELETE, del.b).status == FLATSQL_OK;
}
// Bytes in the store's drops scratch files.
uint64_t dropsFileBytes(const std::string& root) {
    namespace fs = std::filesystem;
    uint64_t total = 0;
    std::error_code ec;
    const fs::path dir = fs::path(root) / "dagcache";
    if (!fs::exists(dir, ec)) return 0;
    for (fs::recursive_directory_iterator it(dir, ec), end; it != end; it.increment(ec))
        if (it->is_regular_file(ec) && it->path().extension() == ".drops") total += uint64_t(it->file_size(ec));
    return total;
}
}  // namespace

FLATSQL_TEST(t_dag_drops_spill) {
    const std::string dir = scratchDir("t_dag_drops_spill");
    REQUIRE(openEngine(dir) == FLATSQL_OK, "open");
    REQUIRE(registerType(ommType()) == FLATSQL_OK, "register");
    std::vector<std::array<uint8_t, 36>> written;
    written.reserve(kRecords);
    for (long at = 0; at < kRecords; at += 10000) {
        Batch b;
        b.type = "OMM";
        b.peer = "12D3KooWDagDrops";
        b.at = 1790000000 + at;
        b.tags.push_back(Tag{kProvider, kSource, "", "b" + std::to_string(at), "", "", ""});
        for (long i = at; i < at + 10000; i++) {
            In in;
            in.frame = object(i);
            in.ts = 1790000000 + at;
            std::array<uint8_t, 36> c;
            cidOf(in.frame, c.data());
            written.push_back(c);
            b.recs.push_back(std::move(in));
        }
        const Result w = put(b);
        REQUIRE(w.status == FLATSQL_OK, "put: " + w.err);
    }
    REQUIRE(deleteCids(written), "delete every record in one call");

    TlvW w;
    w.text(1, "OMM").text(3, kProvider).text(4, kSource).u64(80, 0);
    CallOpts o;
    o.maxResultRows = 10000000;
    o.maxResultBytes = uint64_t(1) << 30;
    const Result drops = call(FLATSQL_OPC_DROPS, w.b, o);
    REQUIRE(drops.status == FLATSQL_OK, "drops: " + drops.err);
    std::set<std::string> named;
    for (size_t i = 0; i < drops.rows.size(); i++) named.insert(drops.s(i, "cid"));
    long missing = 0;
    for (const auto& c : written)
        if (!named.count(std::string(reinterpret_cast<const char*>(c.data()), c.size()))) missing++;
    CHECK_EQ(missing, 0L, "DROPS names every deleted record");
    report("drops_rows", double(drops.rows.size()), "drops");

    const uint64_t spilled = dropsFileBytes(dir);
    report("drops_scratch_bytes", double(spilled), "bytes");
    CHECK(spilled >= 3ull * 65536 * 48,
          "the drops list's full blocks are in its scratch file, not the heap (" + std::to_string(spilled) + " bytes)");
    REQUIRE(closeEngine(300000) == FLATSQL_OK, "close");
    removeTree(dir);
}
