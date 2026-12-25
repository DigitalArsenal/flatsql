// FlatSQL store format 4, SQL surface: the record relations (CONTRACT.md
// §3.9 "Relations"; design §6). Copy-adapted from format 2's
// ps/vtab_partition.cpp (module, plans, columns) onto the p4 reader
// (flatsql/p4/p4_reader.h).
//
// A18 (C-31), one reader cursor per scan with the type's bound N:
//   "<TYPE>@<source>"  lane.source = the source: the newest N records of the
//                      type from that source (the reader walks the source's
//                      own index newest-first and stops at N);
//   "<TYPE>@local"     the type's local file (its untagged records) plus any
//                      feed whose source is "local": format 1's "local"
//                      partition (C-43 B2);
//   <TYPE>             no lane filter: the type's newest N records, one row
//                      each, _source from the record's earliest live tag, or
//                      "<TYPE>@local" with none (format 1 keeps one resident
//                      row per record, in its first source's partition).
//
// SQLite's catalog folds case, so a relation serves every spelling of its
// name; what it reads follows the running statement's spelling, resolved once
// per statement (C-43 B3).
//
// Pushed down (always re-checked by SQLite, so a pushdown only has to be a
// superset of the rows SQLite keeps): _seq/_rowid ranges, _epoch and _ts
// ranges, COL0/COL1 (the columns the type's `col 0`/`col 1` rules extract).
// A _source equality only empties a scan it cannot match.
#include <algorithm>
#include <cmath>
#include <cstring>
#include <cstdio>
#include <deque>
#include <memory>

#include "internal.h"
#include "flatsql/record_search.h"

namespace flatsql {
namespace p4sql {

std::string lower(const std::string& s) {
    std::string o = s;
    for (char& c : o)
        if (c >= 'A' && c <= 'Z') c = char(c - 'A' + 'a');
    return o;
}

namespace {

std::string rulesOf(const P4TypeInfo& t) { return t.rules ? std::string(t.rules, t.rulesLen) : std::string(); }

// COL0/COL1 from the type's rules: one alternative on a top-level field
// ("col 0 u64pos:NORAD_CAT_ID", "col 1 str:OBJECT_ID") makes that column's
// constraints a reader predicate (format 2's mapColumns).
void mapCols(TypeEntry* t, const std::string& rules) {
    size_t at = 0;
    while (at < rules.size()) {
        size_t nl = rules.find('\n', at);
        if (nl == std::string::npos) nl = rules.size();
        std::string line = rules.substr(at, nl - at);
        at = nl + 1;
        const size_t hash = line.find('#');
        if (hash != std::string::npos) line.resize(hash);
        char word[16], alts[400];
        unsigned n;
        if (std::sscanf(line.c_str(), "%15s %u %399s", word, &n, alts) != 3 || std::strcmp(word, "col") != 0) continue;
        const std::string a = alts;
        if (a.find('|') != std::string::npos) continue;
        const size_t colon = a.find(':');
        if (colon == std::string::npos) continue;
        const std::string kind = a.substr(0, colon);
        const std::string path = a.substr(colon + 1);
        if (path.find('.') != std::string::npos || path.find('[') != std::string::npos) continue;
        for (size_t i = 0; i < t->cols.size(); i++) {
            const Column& c = t->cols[i];
            if (c.name != path || c.placeholder) continue;
            const bool isInt = c.kind >= kColI8 && c.kind <= kColU64;
            if (n == 0 && kind == "u64pos" && isInt) t->col0 = int(i);
            if (n == 1 && kind == "str" && c.kind == kColText) t->col1 = int(i);
        }
    }
}

bool allZero(const uint8_t fid[4]) { return !fid[0] && !fid[1] && !fid[2] && !fid[3]; }

}  // namespace

int32_t loadTypes(LaneState* ls, std::string* err) {
    const P4TypeInfo* ts = nullptr;
    uint32_t n = 0;
    int32_t rc;
    {
        EngineCall ec;
        rc = p4_types(ls->lane, &ts, &n);
    }
    if (rc < 0) {
        if (err) *err = "registered types unavailable";
        return rc;
    }
    for (uint32_t i = 0; i < n; i++) {
        const P4TypeInfo& ti = ts[i];
        // CID-only registrations retain durable access without a SQL relation.
        if (!ti.name || allZero(ti.fid) || !ti.bfbsLen) continue;
        const std::string key = lower(ti.name);
        auto cached=ls->types.find(key);
        if(cached!=ls->types.end()) {
            cached->second.bound=ti.a18Bound;
            cached->second.bfbs=ti.bfbs;
            cached->second.bfbsLen=ti.bfbsLen;
            continue;
        }
        TypeEntry t;
        t.name = ti.name;
        std::memcpy(t.fid, ti.fid, 4);
        t.bound = ti.a18Bound;
        t.bfbs = ti.bfbs;
        t.bfbsLen = ti.bfbsLen;
        std::string e;
        if(!schemaColumns(t.name, ti.bfbs, ti.bfbsLen, &t.cols, &e)) {
            if(p4_report_hidden_once(ls->lane,ti.name))
                std::fprintf(stderr,"FlatSQL: SQL relation %s hidden: %s\n",t.name.c_str(),e.c_str());
            continue;
        }
        mapCols(&t, rulesOf(ti));
        ls->types.emplace(key, std::move(t));
    }
    return FLATSQL_OK;
}

const TypeEntry* typeByName(LaneState* ls, const std::string& name) {
    auto it = ls->types.find(lower(name));
    return it == ls->types.end() ? nullptr : &it->second;
}

int32_t sourcesOf(LaneState* ls, const std::string& type, std::vector<std::string>* out, bool everyFeed) {
    out->clear();
    const char* const* srcs = nullptr;
    uint32_t n = 0;
    EngineCall ec;
    const int32_t rc = everyFeed ? p4_feed_sources(ls->lane, type.c_str(), &srcs, &n)
                                 : p4_sources(ls->lane, type.c_str(), &srcs, &n);
    if (rc < 0) return rc;
    for (uint32_t i = 0; i < n; i++)
        if (srcs[i]) out->emplace_back(srcs[i]);
    std::sort(out->begin(), out->end());
    out->erase(std::unique(out->begin(), out->end()), out->end());
    return FLATSQL_OK;
}

// ---------------------------------------------------------------------------
// Module
// ---------------------------------------------------------------------------
namespace {

// Hidden columns after the schema columns and format 1's four meta columns.
enum Meta : int { kSource = 0, kRowid, kOffset, kData, kSeq, kCid, kTs, kEpoch, kProducer, kPeer, kSignature, kSearch, kMetaCount };
const char* const kMetaDecl[kMetaCount] = {
    "\"_source\" TEXT",          "\"_rowid\" INTEGER",       "\"_offset\" INTEGER",    "\"_data\" BLOB",
    "\"_seq\" INTEGER HIDDEN",   "\"_cid\" TEXT HIDDEN",     "\"_ts\" INTEGER HIDDEN", "\"_epoch\" INTEGER HIDDEN",
    "\"_producer\" TEXT HIDDEN", "\"_peer\" TEXT HIDDEN",
    "\"_signature\" BLOB HIDDEN", "\"_search\" TEXT HIDDEN",
};

struct RelVtab : sqlite3_vtab {
    LaneState* ls = nullptr;
    std::string key;      // the lane's relation (lower-case name)
    RelKind kind = kRelType;
    const TypeEntry* t = nullptr;
    int ns = 0;           // schema columns
    int meta(Meta m) const { return ns + int(m); }
};

std::string quoteIdent(const std::string& s) {
    std::string o = "\"";
    for (char c : s) {
        if (c == '"') o += "\"\"";
        else o += c;
    }
    return o + "\"";
}

int relConnect(sqlite3* db, void* aux, int argc, const char* const* argv, sqlite3_vtab** out, char** err) {
    LaneState* ls = static_cast<LaneState*>(aux);
    const std::string name = argc > 2 && argv[2] ? argv[2] : "";
    auto it = ls->relations.find(lower(name));
    const TypeEntry* t = it == ls->relations.end() ? nullptr : typeByName(ls, it->second.spec.type);
    if (!t) {
        *err = sqlite3_mprintf("flatsql_p4: %s is not a record relation", name.c_str());
        return SQLITE_ERROR;
    }
    std::unique_ptr<RelVtab> vt(new RelVtab());
    vt->ls = ls;
    vt->key = it->first;
    vt->kind = it->second.spec.kind;
    vt->t = t;
    vt->ns = int(t->cols.size());
    std::string ddl = "CREATE TABLE x(";
    for (const Column& c : t->cols) {
        ddl += quoteIdent(c.name);
        ddl += " ";
        ddl += c.sqlType();
        ddl += ", ";
    }
    for (int i = 0; i < kMetaCount; i++) {
        if (i) ddl += ", ";
        ddl += kMetaDecl[i];
    }
    ddl += ")";
    const int rc = sqlite3_declare_vtab(db, ddl.c_str());
    if (rc != SQLITE_OK) {
        *err = sqlite3_mprintf("flatsql_p4: declare failed: %s", sqlite3_errmsg(db));
        return rc;
    }
    *out = vt.release();
    return SQLITE_OK;
}

int relDisconnect(sqlite3_vtab* v) {
    delete static_cast<RelVtab*>(v);
    return SQLITE_OK;
}

// ---- plans ----------------------------------------------------------------
// idxStr: two characters per argv entry, in argv order: the target
// (S seq, E _epoch, T _ts, A COL0, B COL1, R _source) and the operator
// (= EQ, > GT, ) GE, < LT, ( LE). idxNum: kPlan* flags.
enum : int { kPlanOrdered = 1, kPlanDesc = 2, kPlanHydrate = 4, kPlanCounted = 8, kPlanTags = 16 };

char opChar(int op) {
    switch (op) {
        case SQLITE_INDEX_CONSTRAINT_EQ: return '=';
        case SQLITE_INDEX_CONSTRAINT_GT: return '>';
        case SQLITE_INDEX_CONSTRAINT_GE: return ')';
        case SQLITE_INDEX_CONSTRAINT_LT: return '<';
        case SQLITE_INDEX_CONSTRAINT_LE: return '(';
        default: return 0;
    }
}

bool colUsed(sqlite3_uint64 used, int i) { return i >= 63 ? (used >> 63) & 1 : (used >> i) & 1; }

int relBestIndex(sqlite3_vtab* v, sqlite3_index_info* info) {
    RelVtab* vt = static_cast<RelVtab*>(v);
    std::string plan;
    int argc = 0;
    double rows = vt->t->bound ? double(vt->t->bound) : 1e6;
    // With a reader's key the indexes do not hold what the rows show.
    const bool keyed = vt->t->sealed() && vt->ls->cur && !vt->ls->cur->keys.empty();
    for (int i = 0; i < info->nConstraint; i++) {
        const auto& c = info->aConstraint[i];
        if (!c.usable) continue;
        const bool search = c.iColumn == vt->meta(kSearch) && c.op == SQLITE_INDEX_CONSTRAINT_MATCH;
        const char op = search ? '~' : opChar(c.op);
        if (!op) continue;
        char target = 0;
        const int col = c.iColumn;
        if (search) target = 'F';
        else if (col == -1 || col == vt->meta(kRowid) || col == vt->meta(kSeq)) target = 'S';
        else if (col == vt->meta(kEpoch)) target = 'E';
        else if (col == vt->meta(kTs)) target = 'T';
        else if (col >= 0 && col == vt->t->col0) target = 'A';
        else if (col >= 0 && col == vt->t->col1 && op == '=') target = 'B';
        else if (col == vt->meta(kSource) && op == '=') target = 'R';
        else if (col == vt->meta(kCid) && op == '=' && std::strcmp(sqlite3_vtab_collation(info,i),"BINARY")==0) target = 'C';
        if (!target || (keyed && std::strchr("EAB", target))) continue;
        info->aConstraintUsage[i].argvIndex = ++argc;
        info->aConstraintUsage[i].omit = search ? 1 : 0;
        plan += target;
        plan += op;
        if (op == '=') rows = target == 'S' ? 1 : target == 'R' ? rows : rows / 100;
        else rows /= 4;
    }
    int flags = 0;
    if (info->nOrderBy == 1) {
        const int col = info->aOrderBy[0].iColumn;
        if (col == -1 || col == vt->meta(kRowid) || col == vt->meta(kSeq)) {
            info->orderByConsumed = 1;
            flags |= kPlanOrdered;
            if (info->aOrderBy[0].desc) flags |= kPlanDesc;
        }
    }
    bool hydrate = colUsed(info->colUsed, vt->meta(kData));
    for (int i = 0; i < vt->ns && !hydrate; i++) hydrate = colUsed(info->colUsed, i);
    if (keyed) hydrate |= colUsed(info->colUsed, vt->meta(kEpoch)) || plan.find('F') != std::string::npos;
    if (hydrate) flags |= kPlanHydrate;
    if (colUsed(info->colUsed, vt->meta(kSource))) flags |= kPlanTags;
    // No constraint, no order and no column read (COUNT(*) of a type): the
    // rows need not be read, only counted.
    if (argc == 0 && info->nOrderBy == 0 && info->colUsed == 0 && vt->kind != kRelAlias) flags |= kPlanCounted;
    if (rows < 1) rows = 1;
    info->idxNum = flags;
    info->idxStr = sqlite3_mprintf("%s", plan.c_str());
    info->needToFreeIdxStr = 1;
    info->estimatedRows = sqlite3_int64(rows);
    info->estimatedCost = rows * (hydrate ? 4.0 : 1.0);
    return SQLITE_OK;
}

// ---- cursors ----------------------------------------------------------------
// A full-text search over opened records: the store's index holds none of
// their encrypted text, so each record is indexed in memory and matched by the
// same FTS5.
class OpenedSearch {
public:
    ~OpenedSearch() {
        sqlite3_finalize(add_);
        sqlite3_finalize(find_);
        sqlite3_finalize(clear_);
        sqlite3_close(db_);
    }
    bool prepare(const std::string& term) {
        return sqlite3_open_v2(":memory:", &db_, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MEMORY | SQLITE_OPEN_NOMUTEX, nullptr) == SQLITE_OK &&
               sqlite3_exec(db_, "CREATE VIRTUAL TABLE fts USING fts5(t)", nullptr, nullptr, nullptr) == SQLITE_OK &&
               sqlite3_prepare_v2(db_, "INSERT INTO fts(rowid, t) VALUES(1,?1)", -1, &add_, nullptr) == SQLITE_OK &&
               sqlite3_prepare_v2(db_, "SELECT 1 FROM fts WHERE fts MATCH ?1", -1, &find_, nullptr) == SQLITE_OK &&
               sqlite3_prepare_v2(db_, "DELETE FROM fts", -1, &clear_, nullptr) == SQLITE_OK &&
               sqlite3_bind_text(find_, 1, term.data(), int(term.size()), SQLITE_TRANSIENT) == SQLITE_OK;
    }
    // 1 the text matches, 0 it does not, -1 the search is not valid.
    int match(const std::string& text) {
        sqlite3_bind_text(add_, 1, text.data(), int(text.size()), SQLITE_STATIC);
        const int added = sqlite3_step(add_);
        sqlite3_reset(add_);
        const int found = sqlite3_step(find_);
        sqlite3_reset(find_);
        const int cleared = sqlite3_step(clear_);
        sqlite3_reset(clear_);
        if (added != SQLITE_DONE || cleared != SQLITE_DONE) return -1;
        return found == SQLITE_ROW ? 1 : found == SQLITE_DONE ? 0 : -1;
    }

private:
    sqlite3* db_ = nullptr;
    sqlite3_stmt *add_ = nullptr, *find_ = nullptr, *clear_ = nullptr;
};

struct RelCursor : sqlite3_vtab_cursor {
    RelVtab* vt = nullptr;
    RelScan scan;
    std::unique_ptr<OpenedSearch> search;
    // The current row of an encrypted type.
    bool viewed = false, isOpen = false;
    sealed::Frame parts;
    std::vector<uint8_t> opened;   // the plain record behind its length
    ~RelCursor() { forget(); }
    void forget() {
        if (!opened.empty()) sealed::wipe(opened.data(), opened.size());
        opened.clear();
        viewed = isOpen = false;
    }
    // Reads the row's trailer and opens the record if the statement has a key.
    void view() {
        if (viewed) return;
        viewed = true;
        const P4Row& r = scan.row();
        const TypeEntry& t = *vt->t;
        if (!r.data || sealed::parse(t.fid, r.data, r.dataLen, &parts)) { parts = sealed::Frame(); return; }
        const Stmt* st = vt->ls->cur;
        isOpen = st && !st->keys.empty() && sealed::open(parts, st->keys, t.bfbs, t.bfbsLen, &opened);
    }
};

Stmt* stmtOf(RelVtab* vt) { return vt->ls->cur; }

int fail(RelCursor* c, int32_t status, const std::string& what) {
    if (Stmt* s = stmtOf(c->vt)) s->raise(status, what);
    sqlite3_free(c->vt->zErrMsg);
    c->vt->zErrMsg = sqlite3_mprintf("%s", what.c_str());
    return SQLITE_ERROR;
}

// ---- xFilter ------------------------------------------------------------------
struct Bounds {
    int64_t after = 0;               // exclusive
    int64_t through = INT64_MAX;     // inclusive
    bool empty = false;
};

// An integer constraint value; reals are rounded toward the side that keeps
// every integer SQLite would keep. false: no integer bound (SQLite filters).
bool intBound(sqlite3_value* v, char op, int64_t* out, bool* empty) {
    const int t = sqlite3_value_numeric_type(v);
    if (t == SQLITE_INTEGER) {
        *out = sqlite3_value_int64(v);
        return true;
    }
    if (t != SQLITE_FLOAT) return false;
    const double d = sqlite3_value_double(v);
    if (std::isnan(d) || d > 9.2e18 || d < -9.2e18) return false;
    const double f = std::floor(d), ce = std::ceil(d);
    switch (op) {
        case '=':
            if (f != d) *empty = true;
            *out = int64_t(f);
            return true;
        case '>':
        case '(': *out = int64_t(f); return true;   // x > 5.5 == x > 5;  x <= 5.5 == x <= 5
        case ')':
        case '<': *out = int64_t(ce); return true;  // x >= 5.5 == x >= 6; x < 5.5 == x < 6
        default: return false;
    }
}

void applySeq(Bounds* b, char op, int64_t v) {
    switch (op) {
        case '=':
            b->after = std::max(b->after, v - 1);
            b->through = std::min(b->through, v);
            break;
        case '>': b->after = std::max(b->after, v); break;
        case ')': b->after = std::max(b->after, v - 1); break;
        case '<': b->through = std::min(b->through, v - 1); break;
        case '(': b->through = std::min(b->through, v); break;
    }
}

uint8_t predOp(char op) {
    switch (op) {
        case '=': return FLATSQL_OP_EQ;
        case '>': return FLATSQL_OP_GT;
        case ')': return FLATSQL_OP_GE;
        case '<': return FLATSQL_OP_LT;
        case '(': return FLATSQL_OP_LE;
        default: return 0;
    }
}

bool spaceAt(const unsigned char* s, int n) {
    auto sp = [](unsigned char ch) { return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\f' || ch == '\v'; };
    return n > 0 && (sp(s[0]) || sp(s[n - 1]));
}

// What the relation reads for the running statement: its spelling's
// resolution, made once per statement (sources come and go between
// statements; C-43 B3). 1, 0 (the spelling names no relation now), or a status.
int32_t currentSpec(RelVtab* vt, const RelSpec** out, std::string* err) {
    auto it = vt->ls->relations.find(vt->key);
    if (it == vt->ls->relations.end()) return 0;
    Relation& r = it->second;
    if (r.spec.kind == kRelAlias && r.resolvedAt != vt->ls->gen) {
        RelSpec spec;
        const int32_t found = resolveRelation(vt->ls, r.spelling, &spec, err);
        if (found <= 0) return found;
        r.spec = spec;
        r.resolvedAt = vt->ls->gen;
    }
    *out = &r.spec;
    return 1;
}

// Moves on to the next row an opened-record search keeps.
int skipUnmatched(RelCursor* c) {
    while (c->search && !c->scan.eof()) {
        c->view();
        const P4Row& r = c->scan.row();
        const TypeEntry& t = *c->vt->t;
        std::string text, id(reinterpret_cast<const char*>(t.fid), 4);
        bool readable;
        if (c->isOpen) {
            id[0] = '$';
            readable = reflectedRecordSearchText(t.bfbs, t.bfbsLen, id, c->opened.data(), c->opened.size(), text, nullptr);
        } else {
            std::vector<uint8_t> framed(4 + size_t(r.dataLen));
            for (int i = 0; i < 4; i++) framed[size_t(i)] = uint8_t(r.dataLen >> (8 * i));
            if (r.dataLen) std::memcpy(framed.data() + 4, r.data, r.dataLen);
            readable = reflectedRecordSearchText(t.bfbs, t.bfbsLen, id, framed.data(), framed.size(), text, nullptr);
        }
        const int hit = readable ? c->search->match(text) : 0;
        if (!text.empty()) sealed::wipe(&text[0], text.size());
        if (hit < 0) return fail(c, FLATSQL_E_SQL, "invalid full-text search");
        if (hit) return SQLITE_OK;
        c->forget();
        const int32_t rc = c->scan.next();
        if (rc < 0) return fail(c, rc, "reader cursor failed");
    }
    return SQLITE_OK;
}

int relFilter(sqlite3_vtab_cursor* cur, int idxNum, const char* idxStr, int argc, sqlite3_value** argv) {
    RelCursor* c = static_cast<RelCursor*>(cur);
    RelVtab* vt = c->vt;
    c->scan.close();
    c->forget();
    c->search.reset();
    const RelSpec* rel = nullptr;
    std::string err;
    const int32_t found = currentSpec(vt, &rel, &err);
    if (found < 0) return fail(c, found, err.empty() ? "sources unavailable" : err);
    if (found == 0) {
        auto it = vt->ls->relations.find(vt->key);
        return fail(c, FLATSQL_E_SQL, "no such table: " + (it == vt->ls->relations.end() ? vt->key : it->second.spelling));
    }
    ScanArgs args;
    args.desc = (idxNum & kPlanDesc) != 0;
    args.hydrate = (idxNum & kPlanHydrate) != 0;
    args.tags = (idxNum & kPlanTags) != 0;
    const std::string prefix = vt->t->name + "@";
    if (idxNum & kPlanCounted) {
        int64_t n;
        {
            EngineCall ec;
            n = p4_type_rows(vt->ls->lane, vt->t->name.c_str());
        }
        if (n < 0 && n != FLATSQL_E_BUSY) return fail(c, int32_t(n), "metadata count unavailable");
        if(n>=0) {
            if (vt->t->bound && uint64_t(n) > vt->t->bound) n = int64_t(vt->t->bound);
            c->scan.openCounted(n);
            return SQLITE_OK;
        }
    }

    // Constraints.
    Bounds seq;
    int64_t col0Lo = INT64_MIN, col0Hi = INT64_MAX, col0Eq = 0;
    bool col0HasEq = false;
    const size_t plen = idxStr ? std::strlen(idxStr) : 0;
    for (int i = 0; i < argc && size_t(2 * i + 1) < plen; i++) {
        const char target = idxStr[2 * i], op = idxStr[2 * i + 1];
        sqlite3_value* v = argv[i];
        if (sqlite3_value_type(v) == SQLITE_NULL) {   // any comparison with NULL keeps no row
            seq.empty = true;
            continue;
        }
        int64_t iv = 0;
        switch (target) {
            case 'F': {
                if (sqlite3_value_type(v) != SQLITE_TEXT) return fail(c, FLATSQL_E_ARG, "full-text search requires text");
                const std::string term(reinterpret_cast<const char*>(sqlite3_value_text(v)), size_t(sqlite3_value_bytes(v)));
                if (term.empty() || term.find('\0') != std::string::npos) return fail(c, FLATSQL_E_ARG, "empty or invalid full-text search");
                args.search = args.search.empty() ? term : "(" + args.search + ") AND (" + term + ")";
                break;
            }
            case 'S':
                if (intBound(v, op, &iv, &seq.empty)) applySeq(&seq, op, iv);
                break;
            case 'E':
            case 'T':
                if (intBound(v, op, &iv, &seq.empty)) {
                    ScanPred p;
                    p.field = target == 'E' ? FLATSQL_F_EPOCH : FLATSQL_F_TS;
                    p.op = predOp(op);
                    p.i = iv;
                    args.preds.push_back(p);
                }
                break;
            case 'A':   // COL0 is `u64pos`: zero and negatives are absent there
                if (intBound(v, op, &iv, &seq.empty)) {
                    if (op == '=') {
                        col0HasEq = true;
                        col0Eq = iv;
                    } else if (op == '>') col0Lo = std::max(col0Lo, iv == INT64_MAX ? iv : iv + 1);
                    else if (op == ')') col0Lo = std::max(col0Lo, iv);
                    else if (op == '<') col0Hi = std::min(col0Hi, iv == INT64_MIN ? iv : iv - 1);
                    else if (op == '(') col0Hi = std::min(col0Hi, iv);
                }
                break;
            case 'C':
                if(sqlite3_value_type(v)==SQLITE_TEXT) {
                    const std::string text(reinterpret_cast<const char*>(sqlite3_value_text(v)),size_t(sqlite3_value_bytes(v)));
                    uint8_t parsed[36];
                    if(p4_cid_parse(text.data(),uint32_t(text.size()),parsed)) args.cid=text;
                    else seq.empty=true;
                }
                break;
            case 'B':   // COL1 is `str`, trimmed, empty = absent: push untrimmed non-empty text only
                if (sqlite3_value_type(v) == SQLITE_TEXT) {
                    const unsigned char* s = sqlite3_value_text(v);
                    const int n = sqlite3_value_bytes(v);
                    if (n > 0 && !spaceAt(s, n)) {
                        ScanPred p;
                        p.field = FLATSQL_F_COL1;
                        p.op = FLATSQL_OP_EQ;
                        p.isText = true;
                        p.text.assign(reinterpret_cast<const char*>(s), size_t(n));
                        args.preds.push_back(p);
                    }
                }
                break;
            case 'R':   // _source = s: an alias holds one value; <TYPE> holds "<TYPE>@..." only
                if (sqlite3_value_type(v) == SQLITE_TEXT) {
                    const std::string s(reinterpret_cast<const char*>(sqlite3_value_text(v)), size_t(sqlite3_value_bytes(v)));
                    if (rel->kind == kRelAlias ? s != prefix + rel->source : s.compare(0, prefix.size(), prefix) != 0)
                        seq.empty = true;
                }
                break;
        }
    }
    auto col0 = [&](uint8_t op, int64_t v) {
        ScanPred p;
        p.field = FLATSQL_F_COL0;
        p.op = op;
        p.i = v;
        args.preds.push_back(p);
    };
    if (col0HasEq) {
        if (col0Eq >= 1) col0(FLATSQL_OP_EQ, col0Eq);
    } else if (col0Lo >= 1) {
        col0(FLATSQL_OP_GE, col0Lo);
        if (col0Hi != INT64_MAX) col0(FLATSQL_OP_LE, col0Hi);
    }
    if (seq.after < 0) seq.after = 0;
    if (seq.through < 1 || seq.after >= seq.through) seq.empty = true;
    if (seq.empty) return SQLITE_OK;

    args.seqAfter = seq.after;
    args.seqThrough = seq.through == INT64_MAX ? 0 : seq.through;
    if (!args.search.empty() && vt->t->sealed() && vt->ls->cur && !vt->ls->cur->keys.empty()) {
        c->search.reset(new OpenedSearch());
        if (!c->search->prepare(args.search)) return fail(c, FLATSQL_E_SQL, "full-text search unavailable");
        args.search.clear();
    }
    const int32_t rc = c->scan.open(vt->ls, *vt->t, *rel, args);
    if (rc < 0) return fail(c, rc, "reader cursor failed");
    return skipUnmatched(c);
}

int relNext(sqlite3_vtab_cursor* cur) {
    RelCursor* c = static_cast<RelCursor*>(cur);
    c->forget();
    const int32_t rc = c->scan.next();
    if (rc < 0) return fail(c, rc, "reader cursor failed");
    return skipUnmatched(c);
}

int relEof(sqlite3_vtab_cursor* cur) { return static_cast<RelCursor*>(cur)->scan.eof() ? 1 : 0; }

int relColumn(sqlite3_vtab_cursor* cur, sqlite3_context* ctx, int i) {
    RelCursor* c = static_cast<RelCursor*>(cur);
    RelVtab* vt = c->vt;
    if (c->scan.eof()) {
        sqlite3_result_null(ctx);
        return SQLITE_OK;
    }
    const P4Row& r = c->scan.row();
    const uint8_t* p = nullptr;
    size_t n = 0;
    const sealed::Hidden* hidden = nullptr;
    if (vt->t->sealed() && (i < vt->ns || i == vt->meta(kData) || i == vt->meta(kEpoch))) {
        if (!r.data && r.len > 0 && i != vt->meta(kEpoch)) {
            sqlite3_result_error(ctx, "flatsql_p4: record bytes not read (plan without hydration)", -1);
            return SQLITE_ERROR;
        }
        c->view();
        if (c->isOpen) {
            p = c->opened.data() + 4;
            n = c->opened.size() - 4;
        } else if (i == vt->meta(kData)) {
            p = r.data;
            n = r.dataLen;
        } else {
            p = c->parts.record;
            n = c->parts.recordLen;
            hidden = &c->parts.hidden;
        }
    } else if (i < vt->ns || i == vt->meta(kData)) {
        if (!r.data && r.len > 0) {
            sqlite3_result_error(ctx, "flatsql_p4: record bytes not read (plan without hydration)", -1);
            return SQLITE_ERROR;
        }
        payloadOf(vt->t->fid, r.data, r.dataLen, &p, &n);
    }
    if (i < vt->ns) {
        resultColumn(ctx, vt->t->cols[size_t(i)], p, n, hidden);
        return SQLITE_OK;
    }
    switch (i - vt->ns) {
        case kSource: {
            const std::string& st = c->scan.sourceText();
            sqlite3_result_text(ctx, st.data(), int(st.size()), SQLITE_TRANSIENT);
            break;
        }
        case kRowid:
        case kSeq: sqlite3_result_int64(ctx, r.seq); break;
        case kOffset: sqlite3_result_int64(ctx, 0); break;
        case kData:
            if (n > 0) sqlite3_result_blob(ctx, p, int(n), SQLITE_TRANSIENT);
            else sqlite3_result_null(ctx);
            break;
        case kCid:
            if (r.cid) sqlite3_result_text(ctx, r.cid, -1, SQLITE_TRANSIENT);
            else sqlite3_result_null(ctx);
            break;
        case kTs: sqlite3_result_int64(ctx, r.ts); break;
        case kEpoch:
            if (c->isOpen) {
                int64_t at = 0;
                int32_t has;
                {
                    EngineCall ec;
                    has = p4_record_epoch(vt->ls->lane, vt->t->name.c_str(), c->opened.data(), uint32_t(c->opened.size()), &at);
                }
                if (has) sqlite3_result_int64(ctx, at);
                else sqlite3_result_null(ctx);
            } else if (r.hasEpoch) sqlite3_result_int64(ctx, r.epoch);
            else sqlite3_result_null(ctx);
            break;
        case kProducer:
            if (r.producer) sqlite3_result_text(ctx, r.producer, -1, SQLITE_TRANSIENT);
            else sqlite3_result_null(ctx);
            break;
        case kSignature:
            if (r.sigLen) sqlite3_result_blob(ctx, r.sig, int(r.sigLen), SQLITE_TRANSIENT);
            else sqlite3_result_null(ctx);
            break;
        case kPeer:
            if (r.peer) sqlite3_result_text(ctx, r.peer, -1, SQLITE_TRANSIENT);
            else sqlite3_result_null(ctx);
            break;
        default: sqlite3_result_null(ctx); break;
    }
    return SQLITE_OK;
}

int relRowid(sqlite3_vtab_cursor* cur, sqlite3_int64* out) {
    RelCursor* c = static_cast<RelCursor*>(cur);
    *out = c->scan.eof() ? 0 : c->scan.row().seq;
    return SQLITE_OK;
}

int relOpen(sqlite3_vtab* v, sqlite3_vtab_cursor** out) {
    RelCursor* c = new RelCursor();
    c->vt = static_cast<RelVtab*>(v);
    *out = c;
    return SQLITE_OK;
}

int relClose(sqlite3_vtab_cursor* cur) {
    delete static_cast<RelCursor*>(cur);
    return SQLITE_OK;
}

sqlite3_module gRelModule = {
    3,          relConnect, relConnect, relBestIndex, relDisconnect, relDisconnect, relOpen, relClose,
    relFilter,  relNext,    relEof,     relColumn,    relRowid,
    nullptr,  // xUpdate
    nullptr, nullptr, nullptr, nullptr,  // xBegin, xSync, xCommit, xRollback
    nullptr,  // xFindFunction
    nullptr,  // xRename
    nullptr, nullptr, nullptr,  // xSavepoint, xRelease, xRollbackTo
    nullptr,  // xShadowName
    nullptr,  // xIntegrity
};

// Point lookup of every persisted copy and tag, including copies hidden by
// the deduplicated record relation. Same SQL/QRP boundary as record queries.
struct ProvenanceVtab : sqlite3_vtab { LaneState* ls = nullptr; };
struct ProvenanceRow {
    std::string cid, producer, peer, sig, provider, source, url, batch, key, producerPeer, producerKey;
    int64_t seq = 0, ts = 0, at = 0;
    bool tagged = false;
};
struct ProvenanceCursor : sqlite3_vtab_cursor {
    ProvenanceVtab* vt = nullptr;
    std::vector<ProvenanceRow> rows;
    std::string type, cid;
    size_t pos = 0;
    LaneArena* arena = nullptr;
};
int provenanceConnect(sqlite3* db, void* aux, int, const char* const*, sqlite3_vtab** out, char**) {
    const int rc = sqlite3_declare_vtab(db,
        "CREATE TABLE x(cid TEXT,seq INTEGER,producer TEXT,peer TEXT,ts INTEGER,sig BLOB,"
        "provider TEXT,source TEXT,source_url TEXT,batch TEXT,content_key_id TEXT,"
        "producer_peer TEXT,producer_pubkey TEXT,at INTEGER,type TEXT HIDDEN,record_cid TEXT HIDDEN)");
    if (rc != SQLITE_OK) return rc;
    auto* v = new ProvenanceVtab(); v->ls = static_cast<LaneState*>(aux); *out = v;
    return SQLITE_OK;
}
int provenanceDisconnect(sqlite3_vtab* v) { delete static_cast<ProvenanceVtab*>(v); return SQLITE_OK; }
int provenanceBestIndex(sqlite3_vtab*, sqlite3_index_info* info) {
    int args[2] = {-1,-1};
    for (int i=0; i<info->nConstraint; ++i) {
        const auto& c = info->aConstraint[i];
        if (c.usable && c.op == SQLITE_INDEX_CONSTRAINT_EQ && c.iColumn >= 14 && c.iColumn <= 15)
            args[c.iColumn-14] = i;
    }
    // Never allow an accidental unbounded scan of provenance across a store.
    if (args[0] < 0 || args[1] < 0) return SQLITE_CONSTRAINT;
    for (int i=0; i<2; ++i) { info->aConstraintUsage[args[i]].argvIndex = i+1; info->aConstraintUsage[args[i]].omit = 1; }
    info->estimatedCost = 10; info->estimatedRows = 4;
    return SQLITE_OK;
}
int provenanceOpen(sqlite3_vtab* v, sqlite3_vtab_cursor** out) {
    auto* c = new ProvenanceCursor(); c->vt = static_cast<ProvenanceVtab*>(v); *out = c; return SQLITE_OK;
}
int provenanceClose(sqlite3_vtab_cursor* c) { delete static_cast<ProvenanceCursor*>(c); return SQLITE_OK; }
int32_t provenanceCopy(void* context, const P4Row* row) {
    auto* c = static_cast<ProvenanceCursor*>(context);
    // Engine connections use the system allocator; retained SQL result cells
    // belong to this statement's bounded arena.
    LaneArena* before = arenaBound(); arenaBind(c->arena);
    ProvenanceRow r;
    r.cid = row->cid; r.seq = row->seq; r.producer = row->producer; r.peer = row->peer; r.ts = row->ts;
    if (row->sigLen) r.sig.assign(reinterpret_cast<const char*>(row->sig), row->sigLen);
    if (row->tag) {
        const P4Tag& t = *row->tag; r.tagged = true;
        r.provider=t.provider; r.source=t.source; r.url=t.sourceUrl; r.batch=t.batch;
        r.key=t.contentKeyId; r.producerPeer=t.producerPeer; r.producerKey=t.producerPubkey; r.at=t.at;
    }
    c->rows.push_back(std::move(r));
    arenaBind(before);
    return FLATSQL_OK;
}
int provenanceFilter(sqlite3_vtab_cursor* cur, int, const char*, int argc, sqlite3_value** argv) {
    auto* c = static_cast<ProvenanceCursor*>(cur); c->rows.clear(); c->pos=0;
    if (argc != 2) return SQLITE_ERROR;
    if (sqlite3_value_type(argv[0]) == SQLITE_NULL || sqlite3_value_type(argv[1]) == SQLITE_NULL) return SQLITE_OK;
    for (int i=0; i<2; ++i) {
        if (sqlite3_value_type(argv[i]) != SQLITE_TEXT) return SQLITE_MISMATCH;
        const auto* text = reinterpret_cast<const char*>(sqlite3_value_text(argv[i]));
        const size_t n = size_t(sqlite3_value_bytes(argv[i]));
        if (!text || std::memchr(text, 0, n)) return SQLITE_MISMATCH;
        (i ? c->cid : c->type).assign(text,n);
    }
    c->arena = arenaBound();
    int32_t rc;
    { EngineCall ec; rc = p4_record_provenance(c->vt->ls->lane, c->type.c_str(), c->cid.c_str(), provenanceCopy, c); }
    if (rc >= 0) return SQLITE_OK;
    if (c->vt->ls->cur) c->vt->ls->cur->raise(rc,"record provenance read failed");
    sqlite3_free(c->vt->zErrMsg); c->vt->zErrMsg = sqlite3_mprintf("record provenance read failed");
    return SQLITE_ERROR;
}
int provenanceNext(sqlite3_vtab_cursor* c) { ++static_cast<ProvenanceCursor*>(c)->pos; return SQLITE_OK; }
int provenanceEof(sqlite3_vtab_cursor* c) { auto* p=static_cast<ProvenanceCursor*>(c); return p->pos >= p->rows.size(); }
int provenanceRowid(sqlite3_vtab_cursor* c, sqlite3_int64* id) { *id=sqlite3_int64(static_cast<ProvenanceCursor*>(c)->pos+1); return SQLITE_OK; }
int provenanceColumn(sqlite3_vtab_cursor* cur, sqlite3_context* ctx, int col) {
    auto* c=static_cast<ProvenanceCursor*>(cur);
    if (c->pos >= c->rows.size()) { sqlite3_result_null(ctx); return SQLITE_OK; }
    const auto& r=c->rows[c->pos];
    auto text=[&](const std::string& s) { sqlite3_result_text(ctx,s.data(),int(s.size()),SQLITE_TRANSIENT); };
    if (col >= 6 && col <= 13 && !r.tagged) { sqlite3_result_null(ctx); return SQLITE_OK; }
    switch (col) {
        case 0: text(r.cid); break; case 1: sqlite3_result_int64(ctx,r.seq); break;
        case 2: text(r.producer); break; case 3: text(r.peer); break; case 4: sqlite3_result_int64(ctx,r.ts); break;
        case 5: if(r.sig.empty()) sqlite3_result_null(ctx); else sqlite3_result_blob(ctx,r.sig.data(),int(r.sig.size()),SQLITE_TRANSIENT); break;
        case 6: text(r.provider); break; case 7: text(r.source); break; case 8: text(r.url); break;
        case 9: text(r.batch); break; case 10: text(r.key); break; case 11: text(r.producerPeer); break;
        case 12: text(r.producerKey); break; case 13: sqlite3_result_int64(ctx,r.at); break;
        case 14: text(c->type); break; case 15: text(c->cid); break; default: sqlite3_result_null(ctx);
    }
    return SQLITE_OK;
}
sqlite3_module gProvenanceModule = {
    3, nullptr, provenanceConnect, provenanceBestIndex, provenanceDisconnect, nullptr,
    provenanceOpen, provenanceClose, provenanceFilter, provenanceNext, provenanceEof, provenanceColumn, provenanceRowid,
    nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr
};

}  // namespace

// ---------------------------------------------------------------------------
// RelScan
// ---------------------------------------------------------------------------
void RelScan::openCounted(int64_t n) {
    close();
    counted_ = n;
    row_ = P4Row{};
    row_.seq = n;
    eof_ = n <= 0;
}

void RelScan::close() {
    counted_ = -1;
    if (c_) {
        EngineCall ec;
        p4_cursor_close(c_);
        c_ = nullptr;
    }
    preds_.clear();
    vals_.clear();
    strs_.clear();
    eof_ = true;
}

int32_t RelScan::open(LaneState* ls, const TypeEntry& t, const RelSpec& rel, const ScanArgs& a) {
    close();
    alias_ = rel.kind == kRelAlias;
    prefix_ = t.name + "@";
    for (const ScanPred& p : a.preds) {
        P4Value v{p.isText ? uint8_t(3) : uint8_t(1), p.i, 0, nullptr, 0};
        if (p.isText) {
            strs_.push_back(p.text);
            v.s = reinterpret_cast<const uint8_t*>(strs_.back().data());
            v.n = uint32_t(strs_.back().size());
        }
        vals_.push_back(v);
        preds_.push_back(P4Pred{p.field, p.op, 1, &vals_.back()});
    }
    std::memset(&spec_, 0, sizeof(spec_));
    spec_.type = t.name.c_str();
    if(!a.cid.empty() && p4_cid_parse(a.cid.data(),uint32_t(a.cid.size()),cid_)) spec_.cid=cid_;
    spec_.seqAfter = a.seqAfter;
    spec_.seqThrough = a.seqThrough;
    spec_.preds = preds_.empty() ? nullptr : preds_.data();
    spec_.nPreds = uint32_t(preds_.size());
    spec_.order = a.desc ? FLATSQL_ORDER_SEQ_DESC : FLATSQL_ORDER_SEQ_ASC;
    spec_.hydrate = a.hydrate ? 1 : 0;
    spec_.noTags = a.tags ? 0 : 1;
    spec_.bound = t.bound;
    if (!a.search.empty()) { strs_.push_back(a.search); spec_.search = strs_.back().c_str(); }
    if (alias_) {
        if (rel.empty) return FLATSQL_OK;   // a source the type holds no feed of (C-39 S1): no rows
        strs_.push_back(rel.source);
        spec_.lane.source = strs_.back().c_str();
        spec_.part = rel.part;   // 3 for "<TYPE>@local": the local file too (C-43 B2)
        source_ = prefix_ + rel.source;
    }
    int32_t rc;
    {
        EngineCall ec;
        rc = p4_cursor_open(ls->lane, &spec_, &c_);
    }
    if (rc < 0) {
        c_ = nullptr;
        return rc;
    }
    eof_ = false;
    return next();
}

int32_t RelScan::next() {
    if (counted_ >= 0) {
        row_.seq = --counted_;
        if (counted_ <= 0) eof_ = true;
        return FLATSQL_OK;
    }
    if (!c_) {
        eof_ = true;
        return FLATSQL_OK;
    }
    EngineCall ec;
    const int32_t rc = p4_cursor_next(c_, &row_);
    if (rc > 0) return FLATSQL_OK;
    p4_cursor_close(c_);
    c_ = nullptr;
    eof_ = true;
    return rc;   // 0 at the end, else the reader's status
}

const std::string& RelScan::sourceText() {
    if (!alias_) {
        const P4Tag* tag = row_.tag;
        source_ = prefix_ + (tag && tag->source ? tag->source : "local");
    }
    return source_;
}

int registerModule(LaneState* ls) {
    const int rc = sqlite3_create_module_v2(ls->db, "flatsql_p4", &gRelModule, ls, nullptr);
    return rc == SQLITE_OK ? sqlite3_create_module_v2(ls->db,"flatsql_provenance",&gProvenanceModule,ls,nullptr) : rc;
}

bool isRelation(const LaneState* ls, const char* name) {
    return name && (lower(name) == "flatsql_provenance" || ls->relations.count(lower(name)) != 0);
}

// Whether any registered type has a feed of the source `asked` (records or
// none, as format 1 keeps every source's table): spelled exactly, or equal but
// for case. 1 yes, 0 no, < 0 status.
int32_t knownSource(LaneState* ls, const std::string& asked, bool exact) {
    const P4TypeInfo* infos = nullptr;
    uint32_t n = 0;
    std::vector<std::string> names;
    {
        EngineCall ec;
        const int32_t rc = p4_types(ls->lane, &infos, &n);
        if (rc < 0) return rc;
        for (uint32_t i = 0; i < n; i++)
            if (infos[i].name) names.emplace_back(infos[i].name);
    }
    const std::string want = lower(asked);
    for (const std::string& t : names) {
        std::vector<std::string> srcs;
        const int32_t rc = sourcesOf(ls, t, &srcs, true);
        if (rc < 0) return rc;
        for (const std::string& s : srcs)
            if (exact ? s == asked : lower(s) == want) return 1;
    }
    return 0;
}

// "<TYPE>@<source>" as spelled (C-43 B3; format 1 names its tables by the
// source, and serves untagged records as the source "local"):
//   1. "local" is format 1's "local" partition: the type's local file plus
//      any feed whose source is "local" (C-43 B2);
//   2. a feed source of the type spelled exactly so;
//   3. a case variant of "local" with no such feed: as 1;
//   4. the type's one feed source equal but for case;
//   5. otherwise C-39 S1: empty when a type has a feed of the source (spelled
//      exactly when the type has case twins of it, else equal but for case),
//      else no relation. A name never reads another feed.
// The feeds are every feed the type has, with records or none (a feed
// emptied by deletes, supersede or quota still names its relation, empty, as
// format 1's table does).
int32_t resolveRelation(LaneState* ls, const std::string& name, RelSpec* out, std::string* err) {
    const size_t at = name.find('@');
    const std::string typePart = at == std::string::npos ? name : name.substr(0, at);
    const TypeEntry* t = typeByName(ls, typePart);
    if (!t) {
        const int32_t rc = loadTypes(ls, err);
        if (rc < 0) return rc;
        t = typeByName(ls, typePart);
        if (!t) return 0;
    }
    RelSpec spec;
    spec.type = t->name;
    if (at == std::string::npos) {
        *out = spec;
        return 1;
    }
    spec.kind = kRelAlias;
    const std::string asked = name.substr(at + 1);
    const std::string want = lower(asked);
    auto local = [&]() {
        spec.source = "local";
        spec.part = 3;
        *out = spec;
        return 1;
    };
    if (asked == "local") return local();
    std::vector<std::string> srcs;
    const int32_t rc = sourcesOf(ls, t->name, &srcs, true);
    if (rc < 0) {
        if (err) *err = "sources unavailable";
        return rc;
    }
    bool exact = false;
    std::vector<std::string> twins;
    for (const std::string& s : srcs) {
        if (s == asked) exact = true;
        if (lower(s) == want) twins.push_back(s);
    }
    if (exact) {
        spec.source = asked;
        *out = spec;
        return 1;
    }
    if (want == "local") return local();
    if (twins.size() == 1) {
        spec.source = twins[0];
        *out = spec;
        return 1;
    }
    const int32_t known = knownSource(ls, asked, !twins.empty());
    if (known < 0) {
        if (err) *err = "sources unavailable";
        return known;
    }
    if (!known) return 0;
    spec.source = asked;
    spec.empty = true;
    *out = spec;
    return 1;
}

int32_t ensureRelation(LaneState* ls, const std::string& name, std::string* err) {
    const std::string key = lower(name);
    if (ls->relations.count(key)) return 0;
    Relation r;
    const int32_t found = resolveRelation(ls, name, &r.spec, err);
    if (found <= 0) return found;
    r.spelling = name;
    r.resolvedAt = ls->gen;
    ls->relations.emplace(key, std::move(r));
    const std::string ddl = "CREATE VIRTUAL TABLE " + quoteIdent(name) + " USING flatsql_p4";
    char* msg = nullptr;
    const int rc = sqlite3_exec(ls->db, ddl.c_str(), nullptr, nullptr, &msg);
    if (rc != SQLITE_OK) {
        ls->relations.erase(key);
        if (err) *err = msg ? msg : sqlite3_errstr(rc);
        sqlite3_free(msg);
        return rc == SQLITE_NOMEM ? FLATSQL_E_NOMEM : FLATSQL_E_SQL;
    }
    return 1;
}

// ---- spellings (C-43 B3) ---------------------------------------------------
namespace {

// The quoted names statement `sql` spells with an '@' ("...", `...`, [...]),
// and apart from them its '...' strings with an '@' (SQLite reads a string as
// a name where no string can stand, as in FROM 'OMM@x'), outside comments.
void spelledNames(const char* sql, size_t n, std::vector<std::string>* names, std::vector<std::string>* strs) {
    const char* p = sql;
    const char* e = sql + n;
    while (p < e) {
        const char ch = *p;
        if (ch == '-' && p + 1 < e && p[1] == '-') {
            while (p < e && *p != '\n') p++;
            continue;
        }
        if (ch == '/' && p + 1 < e && p[1] == '*') {
            p += 2;
            while (p + 1 < e && !(p[0] == '*' && p[1] == '/')) p++;
            p = p + 1 < e ? p + 2 : e;
            continue;
        }
        if (ch == '"' || ch == '`' || ch == '\'' || ch == '[') {
            const char close = ch == '[' ? ']' : ch;
            std::string tok;
            for (p++; p < e; p++) {
                if (*p != close) {
                    tok.push_back(*p);
                    continue;
                }
                if (ch != '[' && p + 1 < e && p[1] == close) {   // a doubled quote is one quote
                    tok.push_back(close);
                    p++;
                    continue;
                }
                p++;
                break;
            }
            if (tok.find('@') != std::string::npos) (ch == '\'' ? strs : names)->push_back(tok);
            continue;
        }
        p++;
    }
}

}  // namespace

int32_t bindSpellings(LaneState* ls, const char* sql, size_t n, std::string* msg) {
    std::vector<std::string> names, strs;
    spelledNames(sql, n, &names, &strs);
    // key -> its distinct spellings, first seen first; strings only for keys
    // no quoted name spells (a string beside a name is a value).
    std::map<std::string, std::vector<std::string>> byKey;
    for (const std::string& s : names) {
        std::vector<std::string>& v = byKey[lower(s)];
        if (std::find(v.begin(), v.end(), s) == v.end()) v.push_back(s);
    }
    for (const std::string& s : strs) {
        const std::string k = lower(s);
        if (!byKey.count(k)) byKey[k].push_back(s);
    }
    for (auto& kv : byKey) {
        const std::vector<std::string>& v = kv.second;
        // Two spellings of one name: SQLite serves both with one relation,
        // so they must read the same thing.
        if (v.size() > 1) {
            RelSpec first;
            const int32_t f0 = resolveRelation(ls, v[0], &first, msg);
            if (f0 < 0) return f0;
            for (size_t i = 1; i < v.size(); i++) {
                RelSpec other;
                const int32_t fi = resolveRelation(ls, v[i], &other, msg);
                if (fi < 0) return fi;
                if (fi != f0 || (f0 == 1 && !first.same(other))) {
                    *msg = "relation names \"" + v[0] + "\" and \"" + v[i] +
                           "\" differ only by case and read different sources; one statement can name only one of them";
                    return FLATSQL_E_SQL;
                }
            }
        }
        auto it = ls->relations.find(kv.first);
        if (it != ls->relations.end()) it->second.spelling = v[0];
    }
    return FLATSQL_OK;
}

}  // namespace p4sql
}  // namespace flatsql
