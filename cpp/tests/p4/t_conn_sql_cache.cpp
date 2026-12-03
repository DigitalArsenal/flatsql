// Conn::sql's statement cache must not finalize a statement its caller still
// holds. Up to 70026dcb (3.12.1) a full cache (64 texts) finalized
// dyn.begin() for the next new text; in libc++ that is often the statement
// handed out just before, and appendConsolidated (frames.cpp:215-242) and
// checkpointAppend (checkpoint.cpp:232-235) hold one statement across the
// prepare of another. SUPERSEDE filled the cache with one-off
// "... WHERE b IN (...)" texts (remove.cpp, until 3.12.17 ran them through
// Conn::once), so a node writing a supersede per object stepped finalized
// statements and corrupted its heap.
#include <sqlite3.h>

#include <mutex>
#include <string>

#include "internal.h"
#include "p4/p4_test.h"

namespace flatsql {
namespace p4 {
P4Engine* currentEngine();
}  // namespace p4
}  // namespace flatsql

using namespace p4t;

namespace {

bool held(flatsql::p4::Conn& c, const std::string& text) { return c.dyn.count(text) == 1; }

// The texts every writer connection's statement cache holds that list batch
// ids ("... WHERE b IN (...)"), and all the texts it holds.
void cachedInLists(size_t* inLists, size_t* cached) {
    *inLists = *cached = 0;
    P4Engine* e = flatsql::p4::currentEngine();
    std::lock_guard<std::mutex> g(e->typesMu);
    for (auto& t : e->types) {
        std::lock_guard<std::mutex> tg(t->mu);
        for (auto& f : t->feeds) {
            if (!f || !f->w) continue;
            for (auto& kv : f->w->dyn) {
                (*cached)++;
                if (kv.first.find(" WHERE b IN (") != std::string::npos) (*inLists)++;
            }
        }
    }
}

}  // namespace

// SUPERSEDE lists every batch id of the feed's dictionary but the kept one,
// and the dictionary keeps the ids of batches it has already superseded. A
// feed superseded on every write (the catalog builder's attempt feeds: one
// row, 17,000 to 87,000 batch ids) built a new, larger text each time, and
// the writer's statement cache kept up to 64 of them: 1.5 to 8 MB each,
// about 1.2 GB of the builder's SQLite heap across its writers, rising
// 170-330 MiB/h until the idle-reader line (stack #1554). The texts run once
// and are finalized; the supersede itself is unchanged.
FLATSQL_TEST(t_supersede_keeps_no_one_off_statement) {
    const std::string dir = scratchDir("t_supersede_keeps_no_one_off_statement");
    REQUIRE(openEngine(dir) == FLATSQL_OK, "open");
    REQUIRE(registerType(ommType()) == FLATSQL_OK, "register");
    const long rounds = argInt("rounds", 300);
    for (long r = 0; r < rounds; r++) {
        const std::string batch = "attempt-" + std::to_string(r);
        Batch b;
        b.type = "OMM";
        b.peer = "12D3KooWSupersedeOnce";
        b.at = 1790000000 + r;
        b.tags.push_back(Tag{"catalog-producer", "catalog-attempts", "", batch, "", "", ""});
        In in;
        in.frame = ommFrame(uint32_t(40000 + r), "2020-001A", isoTime(1790000000 + r));
        in.ts = 1790000000 + r;
        b.recs.push_back(std::move(in));
        const Result w = put(b);
        REQUIRE(w.status == FLATSQL_OK, "put: " + w.err);
        // Count, then apply: both of SUPERSEDE's listed texts run.
        for (uint8_t apply = 0; apply < 2; apply++) {
            TlvW s;
            s.text(1, "OMM").text(11, "catalog-producer").text(12, "catalog-attempts").text(60, batch).u8(61, apply);
            const Result x = call(FLATSQL_OPC_SUPERSEDE, s.b);
            REQUIRE(x.status == FLATSQL_OK, "supersede: " + x.err);
            // The previous attempt's one row goes (counted, then deleted).
            if (r > 0) CHECK_EQ(x.i(0, "tags_deleted"), 1, "round " + std::to_string(r) + " apply " + std::to_string(apply));
        }
    }
    size_t inLists = 0, cached = 0;
    cachedInLists(&inLists, &cached);
    CHECK_EQ(inLists, size_t(0), "SUPERSEDE's one-off texts stay in a writer's statement cache");
    report("supersede_cached_texts", double(cached), "statements");
    REQUIRE(closeEngine() == FLATSQL_OK, "close");
    removeTree(dir);
}

FLATSQL_TEST(t_conn_sql_cache_keeps_held_statements) {
    flatsql::p4::Conn c;
    REQUIRE(sqlite3_open_v2(":memory:", &c.db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MEMORY,
                            nullptr) == SQLITE_OK,
            "open");
    REQUIRE(sqlite3_exec(c.db, "CREATE TABLE r(rid INTEGER PRIMARY KEY, b INTEGER); INSERT INTO r(b) VALUES(1),(2),(3)",
                         nullptr, nullptr, nullptr) == SQLITE_OK,
            "schema");
    // A full cache of one-off texts, as per-object supersedes leave it.
    for (int i = 0; i < 64; i++) REQUIRE(c.sql("SELECT rid FROM r WHERE b IN (" + std::to_string(i) + ")"), "fill");
    for (int round = 0; round < 64; round++) {
        const std::string n = std::to_string(round);
        // appendConsolidated: q is stepped, and a new text is prepared inside
        // the step loop before q is stepped again.
        const std::string qText = "SELECT rid, b FROM r ORDER BY rid /* q " + n + " */";
        sqlite3_stmt* q = c.sql(qText);
        REQUIRE(q, "prepare q");
        REQUIRE(sqlite3_step(q) == SQLITE_ROW, "first row");
        REQUIRE(c.sql("SELECT b FROM r WHERE rid=?1 /* iq " + n + " */"), "prepare iq");
        CHECK(held(c, qText), "a statement being stepped was finalized by a nested prepare (round " + n + ")");
        if (!held(c, qText)) return;  // stepping q now would use freed memory
        int rows = 1;
        while (sqlite3_step(q) == SQLITE_ROW) rows++;
        CHECK_EQ(rows, 3, "rows of the held statement");
        sqlite3_reset(q);
        // checkpointAppend: q is prepared, a second new text is prepared, then
        // q is bound and stepped.
        const std::string pText = "SELECT rid FROM r WHERE rid=?1 /* p " + n + " */";
        sqlite3_stmt* p = c.sql(pText);
        REQUIRE(p, "prepare p");
        REQUIRE(c.sql("SELECT b FROM r WHERE rid=?1 /* cid " + n + " */"), "prepare cid");
        CHECK(held(c, pText), "a prepared statement was finalized by the next prepare (round " + n + ")");
        if (!held(c, pText)) return;
        sqlite3_bind_int64(p, 1, 2);
        CHECK_EQ(sqlite3_step(p), SQLITE_ROW, "the held statement still answers");
        sqlite3_reset(p);
    }
    CHECK(c.dyn.size() <= 64, "the cache stays bounded");
}
