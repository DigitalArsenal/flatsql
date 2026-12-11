// A feed that checkpoints often stays near the size of its live data
// (stack issue 2034).
//
// Until 3.12.20 a level's row-order segments merged oldest four first or not
// at all. One segment larger than a merge may be (1/8 of the live rows)
// blocked the rest for good: every idle checkpoint added a segment and then
// listed all of them again, and those dead checkpoints never counted towards
// a compaction. Two production feeds of 3.2 GB grew to 31 and 34 GB.
//
// The feed here gets 4,200 records in one checkpoint (its oldest segment,
// above the 4,096-pair floor of the bound), then one record per idle
// checkpoint. The segments must keep merging, the engine must compact the
// file by itself to near its live size, and it must do so once. Every record
// is read back with its bytes, before and after a reopen. A second feed holds
// tiny records in small commits, so its live metadata outweighs them: it is
// compacted when its records die, and neither before nor again.
//
// --phase=write, --phase=append and --phase=read run one step of it on
// --root (--checkpoints=N), to hand a store from one engine version to
// another.
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <string>
#include <thread>
#include <vector>

#include "checkpoint.h"
#include "frame_walk.h"
#include "internal.h"
#include "p4/p4_test.h"

using namespace p4t;
namespace fp = flatsql::p4;
namespace flatsql { namespace p4 { P4Engine* currentEngine(); } }

namespace {
constexpr long kOversized = 4200;

std::vector<uint8_t> ommRecord(long i) {
    return ommFrame(uint32_t(10000 + i), "2026-" + std::to_string(100000 + i), isoTime(1789000000 + i));
}
std::vector<uint8_t> tinyRecord(long i) {
    static const TestType pnm = pnmLikeType("PNM");
    return buildFrame(pnm, {Field::str("FILE_ID", "n" + std::to_string(i))});
}
using Maker = std::vector<uint8_t> (*)(long);

Result putRange(const std::string& type, Maker make, long from, long to) {
    Batch b;
    b.type = type;
    b.peer = "12D3KooWBacklog";
    b.tags.push_back(Tag{"backlog", "feed", "", "b1", "", "", ""});
    for (long i = from; i < to; i++) {
        In r;
        r.frame = make(i);
        r.ts = 1790000000 + i;
        b.recs.push_back(std::move(r));
    }
    return put(b);
}
std::vector<uint8_t> cidOfRecord(Maker make, long i) {
    uint8_t cid[36];
    cidOf(make(i), cid);
    return std::vector<uint8_t>(cid, cid + 36);
}
// Records of [from, to) that are missing or differ in a byte.
long wrongRecords(const std::string& type, Maker make, long from, long to) {
    long wrong = 0;
    for (long at = from; at < to; at += 512) {
        std::vector<std::vector<uint8_t>> cids;
        std::map<std::string, std::string> want;  // CID text -> record bytes
        for (long i = at; i < std::min(to, at + 512); i++) {
            const std::vector<uint8_t> frame = make(i), cid = cidOfRecord(make, i);
            cids.push_back(cid);
            want[cidText(cid.data())] = std::string(reinterpret_cast<const char*>(frame.data() + 4), frame.size() - 4);
        }
        const Result g = get(type, cids);
        if (g.status != FLATSQL_OK) return -1;
        long right = 0;
        for (size_t r = 0; r < g.rows.size(); r++) {
            const auto it = want.find(g.s(r, "cid"));
            if (it != want.end() && it->second == g.s(r, "data")) right++;
        }
        wrong += long(want.size()) - right;
    }
    return wrong;
}
// The records a scan in arrival order answers (ROWS_BY_SEQ and the tail).
long scanned(const std::string& type) {
    TlvW q;
    q.text(1, type).u8(5, FLATSQL_ORDER_SEQ_ASC).u64(3, 100000);
    const Result r = call(FLATSQL_OPC_SCAN, q.b);
    return r.status == FLATSQL_OK ? long(r.rows.size()) : -1;
}

fp::Feed* feedOf(const std::string& type) {
    auto* t = fp::currentEngine()->findType(type);
    if (!t) return nullptr;
    std::lock_guard<std::mutex> g(t->mu);
    for (auto& f : t->feeds)
        if (f && f->provider == "backlog") return f.get();
    return nullptr;
}
struct State {
    uint32_t gen = 0;
    int64_t mark = 0, records = 0;
    std::shared_ptr<const fp::CheckpointState> checkpoint;
    bool clean() const { return checkpoint && checkpoint->end == uint64_t(mark); }
};
State stateOf(fp::Feed* f) {
    State s;
    std::lock_guard<std::mutex> g(f->type->mu);
    s.gen = f->gen; s.mark = f->mark; s.records = f->k.fbytes; s.checkpoint = f->checkpoint;
    return s;
}
// The feed's checkpoint after 30 idle seconds, without the 30 seconds.
bool idleCheckpoint(fp::Feed* f) {
    for (int tries = 0; tries < 30000; tries++) {
        if (stateOf(f).clean()) return true;
        {
            std::lock_guard<std::mutex> g(f->type->mu);
            f->checkpointAt = flatsql::ps::monoNs() - 31000000000ull;
        }
        auto* e = f->type->e;
        e->wake(e->firstOfClass[1] + f->type->owner);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
}
size_t segmentsOf(const State& s, uint8_t kind, int level = -1) {
    size_t n = 0;
    for (const auto& d : s.checkpoint->segments) n += d.kind == kind && (level < 0 || d.level == level);
    return n;
}
// The row-order segments' seq ranges do not overlap: every merge took
// neighbors in seq order and none reached across a segment it skipped.
bool disjoint(const State& s, uint8_t kind) {
    std::map<uint64_t, uint64_t> ranges;
    for (const auto& d : s.checkpoint->segments)
        if (d.kind == kind && !ranges.emplace(d.minSeq, d.maxSeq).second) return false;
    uint64_t last = 0;
    for (const auto& r : ranges) {
        if (r.first <= last) return false;
        last = r.second;
    }
    return true;
}
// The stream as a stock reader walks it, every frame checked: "" and the
// bytes of its records, $FMBs, newest $FCK and the segments that lists. With
// no record removed since the generation began, that is all it needs.
std::string liveStream(const std::string& path, const std::string& fid, uint64_t* live) {
    std::ifstream in(path, std::ios::binary);
    const uint64_t size = std::filesystem::file_size(path);
    auto read = [&](uint64_t at, void* p, size_t n) {
        in.seekg(std::streamoff(at));
        in.read(static_cast<char*>(p), std::streamsize(n));
        return bool(in);
    };
    FrameWalk walk;
    const std::string why = walkFrames(size, read, fid, &walk);
    if (!why.empty()) return why;
    *live = walk.metadataBytes;
    for (const auto& f : walk.frames) *live += uint64_t(f.second) + 4;
    uint64_t newest = 0, length = 0;
    for (uint64_t at = 0; at < size;) {
        uint8_t head[12];
        if (!read(at, head, 12)) return "unreadable";
        const uint32_t n = walkU32(head);
        if (!std::memcmp(head + 8, "$FCK", 4)) { newest = at; length = n; }
        at += 4 + uint64_t(n);
    }
    std::vector<uint64_t> ck((length + 7) / 8);
    if (!read(newest + 4, ck.data(), length)) return "unreadable $FCK";
    *live += length + 4;
    if (const auto* segments = GetFCK(ck.data())->SEGMENTS())
        for (const auto* s : *segments) *live += s->LENGTH() + 4;
    return "";
}
std::string streamFile(fp::Feed* f) {
    std::lock_guard<std::mutex> g(f->smu);
    return fp::streamPath(f, f->gen);
}
bool reopen(const std::string& root, uint8_t createMode) {
    EngineOpts o;
    o.createMode = createMode;
    return openEngine(root, o) == FLATSQL_OK && registerType(ommType()) == FLATSQL_OK && registerType(pnmLikeType("PNM")) == FLATSQL_OK;
}
bool writeOversized() {
    return putRange("OMM", ommRecord, 0, kOversized).status == FLATSQL_OK && idleCheckpoint(feedOf("OMM"));
}
// One record per idle checkpoint; the most level-0 ROWS_BY_SEQ segments and
// the most segments of any kind a checkpoint listed.
bool trickle(fp::Feed* f, long from, long to, size_t* unmerged, size_t* listed) {
    for (long i = from; i < to; i++) {
        if (putRange("OMM", ommRecord, i, i + 1).status != FLATSQL_OK || !idleCheckpoint(f)) return false;
        const State s = stateOf(f);
        *unmerged = std::max(*unmerged, segmentsOf(s, fp::kFsgSeq, 0));
        *listed = std::max(*listed, s.checkpoint->segments.size());
    }
    return true;
}
long heldOmm() { return feedOf("OMM") ? long(feedOf("OMM")->k.recs) : 0; }
void printState(const char* at, const std::string& root) {
    const State s = stateOf(feedOf("OMM"));
    std::printf("  %s: %ld records (%lld B), generation %u, stream %lld B, checkpoint %llu B of %zu segments (%zu level-0 ROWS_BY_SEQ) %s\n",
                at, heldOmm(), (long long)s.records, s.gen, (long long)s.mark, (unsigned long long)(s.checkpoint->end - s.checkpoint->offset),
                s.checkpoint->segments.size(), segmentsOf(s, fp::kFsgSeq, 0), root.c_str());
}
void runPhase(const std::string& phase) {
    const std::string root = argStr("root", "");
    const long n = argInt("checkpoints", 2000);
    REQUIRE(!root.empty(), "--root");
    REQUIRE(reopen(root, phase == "write" ? 1 : 0), "open " + root);
    if (phase == "write") REQUIRE(writeOversized(), "the oversized segment");
    fp::Feed* f = feedOf("OMM");
    REQUIRE(f, "the feed");
    const long held = heldOmm();
    printState("opened", root);
    size_t unmerged = 0, listed = 0;
    if (phase != "read") REQUIRE(trickle(f, held, held + n, &unmerged, &listed), "checkpoints");
    CHECK_EQ(wrongRecords("OMM", ommRecord, 0, heldOmm()), 0, "every record has its bytes");
    CHECK_EQ(scanned("OMM"), heldOmm(), "a scan answers every record");
    printState("done", root);
    const std::string file = streamFile(f);
    REQUIRE(closeEngine(300000) == FLATSQL_OK, "close");
    uint64_t live = 0;
    const std::string why = liveStream(file, "$OMM", &live);
    CHECK(why.empty(), "a stock reader walks the stream: " + why);
}
}  // namespace

FLATSQL_TEST(t_checkpoint_backlog) {
    const std::string phase = argStr("phase", "");
    if (!phase.empty()) return runPhase(phase);

    const std::string root = scratchDir("t_checkpoint_backlog");
    REQUIRE(reopen(root, 1), "open a fresh store");
    REQUIRE(writeOversized(), "the oversized segment");
    fp::Feed* f = feedOf("OMM");

    // Merging goes on behind the oversized segment.
    size_t unmerged = 0, listed = 0;
    REQUIRE(trickle(f, kOversized, kOversized + 400, &unmerged, &listed), "400 idle checkpoints");
    report("most_level0_segments", double(unmerged), "segments");
    report("most_listed_segments", double(listed), "segments");
    CHECK(unmerged <= 4, "four small neighbors merge behind a segment too large to merge (" + std::to_string(unmerged) + ")");
    // Seven kinds, at most three segments of a level, five levels for 400.
    CHECK(listed <= 7 * 3 * 5 + 2, "a checkpoint lists few segments (" + std::to_string(listed) + ")");
    CHECK(disjoint(stateOf(f), fp::kFsgSeq), "ROWS_BY_SEQ ranges do not overlap");
    CHECK(disjoint(stateOf(f), fp::kFsgObjectEpoch), "ROWS_BY_OBJECT_EPOCH seq ranges do not overlap");

    // The dead checkpoints and segments bring on a compaction.
    const uint32_t generation = stateOf(f).gen;
    long records = kOversized + 400;
    int64_t before = 0;
    while (stateOf(f).gen == generation && records < kOversized + 6000) {
        before = stateOf(f).mark;
        REQUIRE(trickle(f, records, records + 1, &unmerged, &listed), "idle checkpoint");
        records++;
    }
    const State compacted = stateOf(f);
    REQUIRE(compacted.gen == generation + 1, "the engine compacts the feed by itself (" + std::to_string(before) + " B, " +
                                                 std::to_string(compacted.records) + " B of records)");
    REQUIRE(idleCheckpoint(f), "checkpoint");
    uint64_t live = 0;
    const std::string why = liveStream(streamFile(f), "$OMM", &live);
    CHECK(why.empty(), "a stock reader walks the new generation: " + why);
    const uint64_t after = std::filesystem::file_size(streamFile(f));
    report("stream_before_compaction", double(before), "bytes");
    report("stream_after_compaction", double(after), "bytes");
    report("live_bytes", double(live), "bytes");
    CHECK(double(after) <= 1.02 * double(live), "the file is near its live size");
    CHECK(double(before) >= 1.9 * double(after), "more than half of it was dead");
    CHECK_EQ(wrongRecords("OMM", ommRecord, 0, records), 0, "every record has its bytes after the compaction");
    CHECK_EQ(scanned("OMM"), records, "a scan answers every record after the compaction");

    // Tiny records, ten a commit: their live $FMBs outweigh them.
    const long tiny = 12000, kept = 1000;
    for (long i = 0; i < tiny; i += 10) REQUIRE(putRange("PNM", tinyRecord, i, i + 10).status == FLATSQL_OK, "tiny put");
    fp::Feed* small = feedOf("PNM");
    REQUIRE(small && idleCheckpoint(small), "tiny checkpoint");
    std::this_thread::sleep_for(std::chrono::seconds(3));
    CHECK(stateOf(small).mark > 3 * stateOf(small).records, "metadata outweighs the tiny records");
    CHECK_EQ(stateOf(small).gen, 0u, "live metadata does not count as dead");
    std::vector<uint8_t> cids;
    const uint32_t gone = uint32_t(tiny - kept);
    for (int b = 0; b < 4; b++) cids.push_back(uint8_t(gone >> (8 * b)));
    for (long i = kept; i < tiny; i++) {
        const auto cid = cidOfRecord(tinyRecord, i);
        cids.insert(cids.end(), cid.begin(), cid.end());
    }
    TlvW del;
    del.text(1, "PNM").raw(40, cids.data(), cids.size());
    REQUIRE(call(FLATSQL_OPC_DELETE, del.b).status == FLATSQL_OK, "delete");
    REQUIRE(idleCheckpoint(small), "checkpoint of the removals");
    for (int tries = 0; tries < 100 && stateOf(small).gen == 0; tries++) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    CHECK_EQ(stateOf(small).gen, 1u, "the $FMBs of removed rows count as dead");

    // Idle, then with a few more checkpoints: no second compaction.
    std::this_thread::sleep_for(std::chrono::seconds(7));
    REQUIRE(trickle(f, records, records + 20, &unmerged, &listed), "idle checkpoints after the compaction");
    records += 20;
    std::this_thread::sleep_for(std::chrono::seconds(3));
    CHECK_EQ(stateOf(f).gen, generation + 1, "a compacted feed is not due again");
    CHECK_EQ(stateOf(small).gen, 1u, "a compacted feed of tiny records is not due again");

    const std::string index = f->path;
    REQUIRE(closeEngine(60000) == FLATSQL_OK, "close");
    for (int pass = 0; pass < 2; pass++) {
        const std::string how = pass ? "reopened without the index" : "reopened";
        if (pass) std::filesystem::remove(index);
        REQUIRE(reopen(root, 0), how);
        CHECK_EQ(heldOmm(), records, how + ": every record is held");
        CHECK_EQ(wrongRecords("OMM", ommRecord, 0, records), 0, how + ": every record has its bytes");
        CHECK_EQ(scanned("OMM"), records, how + ": a scan answers every record");
        CHECK_EQ(wrongRecords("PNM", tinyRecord, 0, kept), 0, how + ": every kept tiny record has its bytes");
        CHECK_EQ(scanned("PNM"), kept, how + ": the removed tiny records stay removed");
        std::this_thread::sleep_for(std::chrono::seconds(3));
        CHECK_EQ(stateOf(feedOf("OMM")).gen, generation + 1, how + ": not compacted again");
        REQUIRE(closeEngine(60000) == FLATSQL_OK, how + ": close");
    }
    CHECK(liveStream(root + "/P/OMM/" + std::filesystem::path(index).stem().string() + "." + std::to_string(generation + 1) + ".fsdata",
                     "$OMM", &live).empty(), "a stock reader walks the stream at the end");
    removeTree(root);
}
