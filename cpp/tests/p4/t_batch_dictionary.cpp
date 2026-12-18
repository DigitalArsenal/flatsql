// A feed names only the batches its records are in (stack issue 1378).
//
// Until 3.12.22 a batch stayed in the feed's dictionary (its table, the
// engine's memory and every checkpoint) after its last record had gone. Twelve
// production feeds of about a thousand live rows held 2.96 million batches, and
// the engine ran out of its 4 GiB many times a day.
//
// The feed here replaces its records again and again, each time in a new
// batch, with two records that stay from the first. The table, the memory and
// the checkpoint must hold the live batches only, no batch id may be given out
// twice, and every record must answer with its own batch, before and after a
// reopen and a rebuild from the stream. A file of 3.12.22 (the retired batches
// back in its table by name) must be cleaned when it opens.
//
// An engine of 3.12.22 reads a feed's batch ids densely from 1, and gives out
// the id after the highest its table or its checkpoint names. So a batch that
// went keeps its row as a placeholder, the checkpoint names the highest id, and
// the store stays at layout 1 or 2 (3.12.24 wrote layout 3 and left gaps: such
// a store is filled and lowered when it opens).
#include <chrono>
#include <filesystem>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "checkpoint.h"
#include "internal.h"
#include "p4/p4_test.h"

using namespace p4t;
namespace fp = flatsql::p4;
namespace flatsql { namespace p4 { P4Engine* currentEngine(); } }

namespace {
constexpr long kRounds = 600, kPerRound = 2;

std::vector<uint8_t> record(long i) {
    return ommFrame(uint32_t(10000 + i), "2026-" + std::to_string(100000 + i), isoTime(1789000000 + i));
}
std::string cidOfRecord(long i) {
    uint8_t cid[36];
    cidOf(record(i), cid);
    return std::string(reinterpret_cast<const char*>(cid), 36);
}
std::string batchOf(long round) { return "attempt-" + std::to_string(round); }
Result putRound(long round) {
    Batch b;
    b.type = "OMM";
    b.peer = "12D3KooWBatches";
    b.tags.push_back(Tag{"attempts", "feed", "", batchOf(round), "", "", ""});
    for (long i = round * kPerRound; i < (round + 1) * kPerRound; i++) {
        In r;
        r.frame = record(i);
        r.ts = 1790000000 + i;
        b.recs.push_back(std::move(r));
    }
    return put(b);
}
Result dropRound(long round) {
    std::vector<uint8_t> cids{uint8_t(kPerRound), 0, 0, 0};
    for (long i = round * kPerRound; i < (round + 1) * kPerRound; i++) {
        const std::string cid = cidOfRecord(i);
        cids.insert(cids.end(), cid.begin(), cid.end());
    }
    TlvW del;
    del.text(1, "OMM").raw(40, cids.data(), cids.size());
    return call(FLATSQL_OPC_DELETE, del.b);
}
fp::Feed* feed() {
    auto* t = fp::currentEngine()->findType("OMM");
    if (!t) return nullptr;
    std::lock_guard<std::mutex> g(t->mu);
    for (auto& f : t->feeds)
        if (f && f->provider == "attempts") return f.get();
    return nullptr;
}
std::shared_ptr<const fp::CheckpointState> checkpoint() {
    fp::Feed* f = feed();
    for (int tries = 0; tries < 30000; tries++) {
        {
            std::lock_guard<std::mutex> g(f->type->mu);
            if (f->checkpoint && f->checkpoint->end == uint64_t(f->mark)) return f->checkpoint;
            f->checkpointAt = flatsql::ps::monoNs() - 31000000000ull;
        }
        auto* e = f->type->e;
        e->wake(e->firstOfClass[1] + f->type->owner);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return nullptr;
}
// Through the engine's own file layer: a second one would drop its locks.
long one(const std::string& path, const char* sql) {
    fp::Conn* c = nullptr;
    std::string err;
    if (fp::openConn(path, fp::OpenKind::Reader, 256, 0, &c, &err) != SQLITE_OK) return -1;
    sqlite3_stmt* q = c->sql(sql);
    const long v = q && sqlite3_step(q) == SQLITE_ROW ? long(sqlite3_column_int64(q, 0)) : -1;
    if (q) sqlite3_reset(q);
    delete c;
    return v;
}
std::set<std::string> batchesIn(const fp::CheckpointState& ck) {
    std::set<std::string> names;
    for (const auto& e : ck.dictionary)
        if (e.first.first == 2 && e.second.text.at(1) != fp::kBatchGone) names.insert(e.second.text.at(0));
    return names;
}
// The feed holds exactly the rounds in `live`, each record in its own batch.
void checkFeed(const std::string& at, const std::set<long>& live) {
    std::set<std::string> want;
    for (long r : live) want.insert(batchOf(r));
    const auto ck = checkpoint();
    REQUIRE(ck, at + ": checkpoint");
    CHECK(batchesIn(*ck) == want, at + ": the checkpoint names the live batches only (" + std::to_string(batchesIn(*ck).size()) + ")");
    fp::Feed* f = feed();
    CHECK_EQ(one(f->path, "SELECT count(*) FROM batch WHERE " P4_BATCH_LIVE), long(live.size()), at + ": the table holds the live batches");
    CHECK_EQ(one(f->path, "SELECT count(*) FROM batch"), one(f->path, "SELECT max(id) FROM batch"),
             at + ": and a placeholder for every other id, densely from 1, as an engine of 3.12.22 reads it");
    CHECK_EQ(one(f->path, "SELECT count(*) FROM batch WHERE NOT " P4_BATCH_LIVE " AND (batch<>'' OR pkey<>'')"), 0, at + ": a placeholder holds no name");
    CHECK_EQ(long(ck->batchTop), one(f->path, "SELECT max(id) FROM batch"),
             at + ": the checkpoint names the highest id, so an engine of 3.12.22 gives out the next one");
    CHECK_EQ(one(f->path, "SELECT count(*) FROM r WHERE b NOT IN (SELECT id FROM batch WHERE " P4_BATCH_LIVE ")"), 0,
             at + ": every row's batch is there");
    for (long r : live)
        for (long i = r * kPerRound; i < (r + 1) * kPerRound; i++) {
            const std::string cid = cidOfRecord(i);
            std::vector<uint8_t> one{1, 0, 0, 0};
            one.insert(one.end(), cid.begin(), cid.end());
            TlvW q;
            q.text(1, "OMM").raw(40, one.data(), one.size());
            const Result g = call(FLATSQL_OPC_TAGS, q.b);
            CHECK(g.status == FLATSQL_OK && g.rows.size() == 1 && g.s(0, "batch") == batchOf(r),
                  at + ": record " + std::to_string(i) + " is in " + batchOf(r));
        }
    {
        std::lock_guard<std::mutex> g(f->dictMu);
        CHECK_EQ(long(f->dict.batch.size()), long(live.size()), at + ": memory holds the live batches only");
        CHECK_EQ(long(f->dict.batchId.size()), long(live.size()), at + ": and their names");
    }
}
bool open(const std::string& root, uint8_t createMode) {
    EngineOpts o;
    o.createMode = createMode;
    return openEngine(root, o) == FLATSQL_OK && registerType(ommType()) == FLATSQL_OK;
}
}  // namespace

FLATSQL_TEST(t_batch_dictionary) {
    const std::string root = scratchDir("t_batch_dictionary");
    REQUIRE(open(root, 1), "open a fresh store");
    long high = 0, next = 0;
    auto rounds = [&](long n) {
        for (const long end = next + n; next < end; next++) {
            REQUIRE(putRound(next).status == FLATSQL_OK, "put");
            const long id = one(feed()->path, "SELECT max(id) FROM batch");
            CHECK(id > high, "a batch id is given out once (" + std::to_string(id) + " after " + std::to_string(high) + ")");
            high = id;
            if (next > 1) REQUIRE(dropRound(next - 1).status == FLATSQL_OK, "delete");
            if (next % 40 == 0) REQUIRE(checkpoint(), "checkpoint");
        }
    };
    rounds(kRounds);
    auto live = [&]() { return std::set<long>{0, next - 1}; };
    checkFeed("after the rounds", live());
    const std::string index = feed()->path;

    for (int pass = 0; pass < 4; pass++) {
        const std::string how = pass == 0 ? "reopened" : pass == 1 ? "a file of 3.12.22" : pass == 2 ? "a store of 3.12.24" : "rebuilt from the stream";
        REQUIRE(closeEngine(60000) == FLATSQL_OK, how + ": close");
        if (pass == 1) {
            sqlite3* db = nullptr;
            REQUIRE(sqlite3_open(index.c_str(), &db) == SQLITE_OK, "open the index");
            CHECK_EQ(sqlite3_exec(db, "UPDATE batch SET batch='retired-'||id, ppeer='' WHERE ppeer=char(1)", nullptr, nullptr, nullptr), SQLITE_OK,
                     "the retired batches by name, as 3.12.22 kept them");
            sqlite3_close(db);
            CHECK_EQ(one(index, "SELECT count(*) FROM batch WHERE " P4_BATCH_LIVE), high, "the old table");
            std::vector<uint8_t> store;
            REQUIRE(fp::ioReadAll(root + "/STORE", &store) == FLATSQL_OK && store.size() == 64 && store[6] == 1 && store[44] == 0,
                    "a bounded store of layout 1");
            store[6] = 2;
            fp::st32(store.data() + 56, flatsql::ps::crc32c(store.data(), 56));
            REQUIRE(fp::ioWriteNew(root + "/STORE", store.data(), store.size()) == FLATSQL_OK, "an unlimited store of layout 2");
        }
        if (pass == 2) {
            // 3.12.24 deleted a batch with its last record, kept the highest id
            // given out in meta, and marked the store layout 3 (unlimited: a flag).
            sqlite3* db = nullptr;
            REQUIRE(sqlite3_open(index.c_str(), &db) == SQLITE_OK, "open the index");
            CHECK_EQ(sqlite3_exec(db, ("DELETE FROM batch WHERE NOT " P4_BATCH_LIVE "; INSERT OR REPLACE INTO meta(k,v) VALUES('batchhigh'," +
                                       std::to_string(high) + ")").c_str(), nullptr, nullptr, nullptr), SQLITE_OK, "the gaps of 3.12.24");
            sqlite3_close(db);
            CHECK(one(index, "SELECT count(*) FROM batch") < one(index, "SELECT max(id) FROM batch"), "a table with gaps");
            std::vector<uint8_t> store;
            REQUIRE(fp::ioReadAll(root + "/STORE", &store) == FLATSQL_OK && store.size() == 64 && store[6] == 2, "an unlimited store of layout 2");
            store[6] = 3;
            fp::st32(store.data() + 44, fp::kStoreUnlimited);
            fp::st32(store.data() + 56, flatsql::ps::crc32c(store.data(), 56));
            REQUIRE(fp::ioWriteNew(root + "/STORE", store.data(), store.size()) == FLATSQL_OK, "an unlimited store of layout 3");
        }
        if (pass == 3)
            for (const char* suffix : {"", "-wal", "-shm"}) std::filesystem::remove(index + suffix);
        REQUIRE(open(root, 0), how);
        std::vector<uint8_t> marker;
        REQUIRE(fp::ioReadAll(root + "/STORE", &marker) == FLATSQL_OK && marker.size() == 64, how + ": STORE");
        CHECK(marker[6] == (pass == 0 ? 1 : 2) && marker[44] == 0, how + ": layout 1 or 2 as before, which an engine of 3.12.22 opens");
        checkFeed(how, live());
        rounds(20);
        checkFeed(how + ", then written to", live());
    }
    // A batch whose records went comes back under its name as a new one.
    REQUIRE(putRound(5).status == FLATSQL_OK, "put a retired batch again");
    auto with5 = live();
    with5.insert(5);
    checkFeed("a batch that came back", with5);
    REQUIRE(closeEngine(60000) == FLATSQL_OK, "close");
    removeTree(root);
}
