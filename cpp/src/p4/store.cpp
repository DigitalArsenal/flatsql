// Store format 5: the store (markers, the type catalog, registration,
// activation, stop, stats) and the feed / token registry.
#include <algorithm>
#include <cstdio>

#include "flatsql/flatsql_io.h"
#include "internal.h"
#include "sql_bridge.h"

namespace flatsql {
namespace p4 {

std::string pathJoin(const std::string& a, const std::string& b) { return a + "/" + b; }

void Type::visRecompute() {
    int64_t v = nextSeq - 1;
    for (const auto& r : inflight)
        if (r.first - 1 < v) v = r.first - 1;
    vis.store(v, std::memory_order_release);
}

// ---- specs (§3.3 type spec TLV) ------------------------------------------------------------
namespace {
std::string trimLine(const std::string& s) {
    size_t a = 0, b = s.size();
    while (a < b && (s[a] == ' ' || s[a] == '\t' || s[a] == '\r')) a++;
    while (b > a && (s[b - 1] == ' ' || s[b - 1] == '\t' || s[b - 1] == '\r')) b--;
    return s.substr(a, b - a);
}
bool validTypeName(const std::string& n) {
    if (n.empty() || n.size() > 64) return false;
    std::string folded = n;
    for (char& c : folded) if (c >= 'A' && c <= 'Z') c = char(c - 'A' + 'a');
    if (folded == "flatsql_provenance") return false;
    for (char c : n)
        if (!((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_')) return false;
    return true;
}
}  // namespace

int32_t buildSpec(const uint8_t* p, size_t n, std::shared_ptr<Spec>* out, std::string* err) {
    std::vector<Tlv> v;
    if (!tlvParse(p, n, &v)) { *err = "spec: malformed TLV"; return FLATSQL_E_ARG; }
    auto s = std::make_shared<Spec>();
    std::string schema;
    if (!tlvText(v, 1, &schema)) { *err = "spec: no schema name (tag 1)"; return FLATSQL_E_ARG; }
    s->name = schema.substr(0, schema.find('.'));
    if (!validTypeName(s->name)) { *err = "spec: bad type name " + s->name; return FLATSQL_E_ARG; }
    const Tlv* fid = tlvFind(v, 2);
    if (!fid || fid->n != 4) { *err = "spec: tag 2 (file identifier) must be 4 bytes"; return FLATSQL_E_ARG; }
    if (!std::memcmp(fid->v, "$FMB", 4) || !std::memcmp(fid->v, "$FCK", 4) || !std::memcmp(fid->v, "$FSG", 4)) {
        *err = "spec: FMB, FCK and FSG identifiers are reserved";
        return FLATSQL_E_ARG;
    }
    bool bad = false;
    uint32_t u32 = 0;
    uint64_t u64 = 0;
    uint8_t u8 = 0;
    if (tlvU32(v, 8, &u32, &bad)) {
        if (u32 < 512 || u32 > 65536 || (u32 & (u32 - 1))) { *err = "spec: page size"; return FLATSQL_E_ARG; }
        s->pageSize = u32;
    }
    if (tlvU8(v, 9, &u8, &bad)) s->identity = u8 != 0;
    // Tag 10 zero retains its historical default meaning. Unlimited is an
    // independent opt-in, so an old persisted zero never changes policy.
    if (tlvU32(v, 10, &u32, &bad) && u32) s->a18Bound = u32;
    if (tlvU8(v, 11, &u8, &bad)) {
        if (u8 > 2) { *err = "spec: epoch profile"; return FLATSQL_E_ARG; }
        s->epochProfile = u8;
    }
    if (tlvU8(v, 12, &u8, &bad)) s->fullText = u8 != 0;
    if (tlvU8(v, 13, &u8, &bad)) {
        if (u8 > 1) bad = true;
        else if (u8) s->a18Bound = 0;
    }
    if (tlvU64(v, 5, &u64, &bad) && u64 == 0) bad = true;
    if (tlvU32(v, 7, &u32, &bad)) {}
    if (bad) { *err = "spec: a typed tag has the wrong length"; return FLATSQL_E_ARG; }
    // Only tags 1-7 reach the type config (format 2's TypeConfig::build shape).
    std::vector<uint8_t> tc;
    for (const Tlv& t : v)
        if (t.tag >= 1 && t.tag <= 7) tlvPut(tc, t.tag, t.v, t.n);
    const std::string e = s->tc.parse(tc.data(), tc.size());
    if (!e.empty()) { *err = "spec: " + e; return FLATSQL_E_ARG; }
    s->bytes.assign(p, p + n);
    s->rules = s->tc.rules();
    s->hasEpochRule = s->tc.hasEpochRule();
    s->hasSupersede = s->tc.hasSupersede();
    size_t at = 0;
    const std::string& r = s->rules;
    while (at <= r.size()) {
        size_t nl = r.find('\n', at);
        if (nl == std::string::npos) nl = r.size();
        std::string line = r.substr(at, nl - at);
        const size_t hash = line.find('#');
        if (hash != std::string::npos) line = line.substr(0, hash);
        line = trimLine(line);
        if (line.rfind("object ", 0) == 0) s->hasObject = true;
        if (line.rfind("epoch ", 0) == 0) s->epochRule += line + "\n";
        if (line.rfind("object ", 0) == 0 || line.rfind("col ", 0) == 0) s->keyRules += line + "\n";
        at = nl + 1;
    }
    s->ek = s->hasEpochRule && s->hasObject;
    *out = std::move(s);
    return FLATSQL_OK;
}

namespace {
// .spec: the TLV, then [u16 0xFFFF][u32 4][crc32c of the TLV].
std::vector<uint8_t> specFileBytes(const std::vector<uint8_t>& tlv) {
    std::vector<uint8_t> b = tlv;
    uint8_t c[4];
    st32(c, ps::crc32c(tlv.data(), tlv.size()));
    tlvPut(b, 0xFFFF, c, 4);
    return b;
}
bool specFromFile(const std::vector<uint8_t>& b, std::vector<uint8_t>* tlv) {
    if (b.size() < 10) return false;
    const size_t at = b.size() - 10;
    if (ld16(&b[at]) != 0xFFFF || ld32(&b[at + 2]) != 4) return false;
    if (ld32(&b[at + 6]) != ps::crc32c(b.data(), at)) return false;
    tlv->assign(b.begin(), b.begin() + long(at));
    return true;
}
// A durable intent retains a complete spec across an interrupted overwrite.
// Recovery uses the same CRC as the authoritative file and is idempotent.
int32_t recoverSpec(const std::string& path, std::vector<uint8_t>* bytes) {
    const auto intentPath = path + ".intent";
    const int32_t read = ioReadAll(path, bytes);
    if (!ioExists(intentPath)) return read;
    std::vector<uint8_t> intent, tlv;
    if (ioReadAll(intentPath, &intent) != FLATSQL_OK) return FLATSQL_E_IO;
    if (!specFromFile(intent, &tlv)) {
        if (read != FLATSQL_OK || !specFromFile(*bytes, &tlv)) return FLATSQL_E_CORRUPT;
        return ioUnlink(intentPath);
    }
    const int32_t rc = ioWriteNew(path, intent.data(), intent.size());
    if (rc != FLATSQL_OK) return rc;
    *bytes = std::move(intent);
    return ioUnlink(intentPath);
}
int32_t writeSpec(const std::string& path, const std::vector<uint8_t>& bytes) {
    const auto intent = path + ".intent";
    std::vector<uint8_t> previous;
    const bool existed=ioExists(path);
    if (existed && ioReadAll(path,&previous)!=FLATSQL_OK) return FLATSQL_E_IO;
    int32_t rc = ioWriteNew(intent, bytes.data(), bytes.size());
    if (rc == FLATSQL_OK) rc = ioWriteNew(path, bytes.data(), bytes.size());
    if (rc == FLATSQL_OK) {
        // The spec is durable. A leftover intent replays the same accepted
        // value, so cleanup failure does not report a rejected registration.
        ioUnlink(intent);
        return FLATSQL_OK;
    }
    // A returned error must not leave a complete roll-forward intent, also
    // after a power loss: the removal is made durable.
    const int32_t removed=ioUnlinkDurable(intent);
    const int32_t restored=existed?ioWriteNew(path,previous.data(),previous.size()):ioUnlink(path);
    if (removed!=FLATSQL_OK || restored!=FLATSQL_OK) return FLATSQL_E_IO;
    return rc;
}
// T/TYPES: records [u32 crc32c(name)][u16 len][name]; a torn tail is ignored.
std::vector<std::string> catalogRead(const std::string& path, bool* complete = nullptr) {
    std::vector<std::string> names;
    std::vector<uint8_t> b;
    if(complete) *complete=!ioExists(path);
    if (ioReadAll(path, &b) != FLATSQL_OK) return names;
    size_t at = 0;
    while (b.size() - at >= 6) {
        const uint32_t crc = ld32(&b[at]);
        const uint16_t len = ld16(&b[at + 4]);
        if (b.size() - at - 6 < len) break;
        std::string name(reinterpret_cast<const char*>(&b[at + 6]), len);
        if (ps::crc32c(name.data(), name.size()) != crc) break;
        bool dup = false;
        for (const auto& x : names) dup = dup || x == name;
        if (!dup) names.push_back(name);
        at += 6 + len;
    }
    if(complete) *complete=at==b.size();
    return names;
}
int32_t catalogAppend(const std::string& path, const std::string& name) {
    std::vector<uint8_t> rec(6 + name.size());
    st32(rec.data(), ps::crc32c(name.data(), name.size()));
    st16(rec.data() + 4, uint16_t(name.size()));
    std::memcpy(rec.data() + 6, name.data(), name.size());
    return ioAppend(path, rec.data(), rec.size());
}

std::mutex gGlobalMu;
bool gGlobalDone = false;
// SQLite's own error log, kept per thread: a read that fails names the
// SQLite error behind its status.
void sqlLog(void*, int code, const char* msg) {
    if ((code & 0xff) == SQLITE_NOTICE || (code & 0xff) == SQLITE_WARNING) return;
    std::snprintf(tSqlLog, sizeof tSqlLog, "%s (%d)", msg ? msg : "", code);
}
int32_t globalInit() {
    std::lock_guard<std::mutex> g(gGlobalMu);
    if (gGlobalDone) return FLATSQL_OK;
    // p4sql installs its per-lane allocators before SQLite initializes (§3.9).
    int32_t rc = p4sql_global_init();
    if (rc != FLATSQL_OK) return rc;
    sqlite3_config(SQLITE_CONFIG_LOG, sqlLog, nullptr);  // refused (ignored) once SQLite is initialized
    if (sqlite3_initialize() != SQLITE_OK) return FLATSQL_E_INTERNAL;
    if (flatsql::registerFlatSqlIoVfs(false) != SQLITE_OK) return FLATSQL_E_INTERNAL;
    gGlobalDone = true;
    return FLATSQL_OK;
}

void randomUuid(uint8_t out[16]) {
    // Wall clock and a counter through SHA-256: unique per store, never secret.
    static std::atomic<uint64_t> n{0};
    uint8_t seed[24];
    st64(seed, uint64_t(wallMs()));
    st64(seed + 8, monoNs());
    st64(seed + 16, n.fetch_add(1) ^ uint64_t(uintptr_t(out)));
    uint8_t d[32];
    ps::sha256(seed, sizeof seed, d);
    std::memcpy(out, d, 16);
    out[6] = uint8_t((out[6] & 0x0f) | 0x40);
    out[8] = uint8_t((out[8] & 0x3f) | 0x80);
}

int32_t recoverPromotion(Engine* e, std::vector<uint8_t>* store,
                         const std::vector<uint8_t>& migrated) {
    const auto intentPath = pathJoin(e->cfg.root, "STORE.unlimited");
    if (!ioExists(intentPath)) return FLATSQL_OK;
    std::vector<uint8_t> intent;
    if (ioReadAll(intentPath, &intent) != FLATSQL_OK) return FLATSQL_E_IO;
    Markers pending, existing;
    decodeMarkers(intent.data(), intent.size(), migrated.data(), migrated.size(), &pending);
    decodeMarkers(store->data(), store->size(), migrated.data(), migrated.size(), &existing);
    const bool valid = pending.storeValid && pending.layout >= 1 && pending.layout <= kStoreLayoutRead && pending.format == 5 &&
        pending.migratedValid && pending.migratedFormat == 5 &&
        std::memcmp(pending.uuid, pending.migratedUuid, 16) == 0;
    if (!valid) {
        // An incomplete intent cannot precede a STORE overwrite. Discard it
        // only when the original activated marker is intact.
        if (!existing.storeValid || !existing.migratedValid || existing.layout > kStoreLayoutRead ||
            existing.format != 5 || existing.migratedFormat != 5 ||
            std::memcmp(existing.uuid, existing.migratedUuid, 16) != 0) return FLATSQL_E_FORMAT;
        return ioUnlink(intentPath);
    }
    if (existing.storeValid && (existing.layout > kStoreLayoutRead || existing.format != 5 ||
        existing.gseqFloor != pending.gseqFloor || std::memcmp(existing.uuid, pending.uuid, 16) != 0))
        return FLATSQL_E_FORMAT;
    const int32_t rc = ioWriteNew(pathJoin(e->cfg.root, "STORE"), intent.data(), intent.size());
    if (rc != FLATSQL_OK) return rc;
    *store = std::move(intent);
    std::fprintf(stderr, "FlatSQL: recovered an interrupted layout promotion; type registrations are restored from their persisted specs\n");
    return ioUnlink(intentPath);
}

int32_t readMarkers(Engine* e, Markers* m) {
    std::vector<uint8_t> s, g;
    const std::string sp = pathJoin(e->cfg.root, "STORE"), mp = pathJoin(e->cfg.root, "MIGRATED");
    const bool hs = ioExists(sp), hm = ioExists(mp);
    if (hs && ioReadAll(sp, &s) != FLATSQL_OK) return FLATSQL_E_IO;
    if (hm && ioReadAll(mp, &g) != FLATSQL_OK) return FLATSQL_E_IO;
    const int32_t recovered = recoverPromotion(e, &s, g);
    if (recovered != FLATSQL_OK) return recovered;
    *m = Markers();
    decodeMarkers(s.empty() ? nullptr : s.data(), s.size(), hm ? g.data() : nullptr, g.size(), m);
    if (hs && !s.data()) m->storePresent = true;
    if (hm && !g.data()) m->migratedPresent = true;
    return FLATSQL_OK;
}

int32_t writeMarkers(Engine* e, const uint8_t uuid[16], uint64_t floor, uint32_t from, bool migratedToo,
                     int64_t createdMs = wallMs()) {
    if (migratedToo) {
        uint8_t mig[40];
        encodeMigrated(mig, uuid, wallMs());
        const int32_t rc = ioWriteNew(pathJoin(e->cfg.root, "MIGRATED"), mig, sizeof mig);
        if (rc != FLATSQL_OK) return rc;
    }
    uint8_t st[64];
    encodeStore(st, uuid, createdMs, floor, from);
    if (e->unlimitedRelations) { st16(st + 6, 2); st32(st + 56, ps::crc32c(st, 56)); }
    return ioWriteNew(pathJoin(e->cfg.root, "STORE"), st, sizeof st);
}

bool markersActivated(const Markers& m) {
    return m.storeValid && m.migratedValid && std::memcmp(m.uuid, m.migratedUuid, 16) == 0 && m.format == 5 &&
           m.migratedFormat == 5;
}

// Writes STORE's layout (and, at layout 3, the unlimited flag) through a
// synced intent, so a torn overwrite completes at the next open.
int32_t writeStoreLayout(Engine* e, uint16_t layout, bool unlimited, std::string* err) {
    std::vector<uint8_t> marker, original;
    const auto path = pathJoin(e->cfg.root, "STORE");
    if (ioReadAll(path, &marker) != FLATSQL_OK || marker.size() != 64) {
        *err = "layout promotion could not read the STORE marker";
        return FLATSQL_E_IO;
    }
    original = marker;
    st16(marker.data() + 6, layout);
    st32(marker.data() + 44, layout == 3 && unlimited ? kStoreUnlimited : 0);
    st32(marker.data() + 56, ps::crc32c(marker.data(), 56));
    // The synced intent retains the complete marker across a torn overwrite.
    // It precedes STORE and every unlimited type spec; recovery is idempotent.
    const auto intent = pathJoin(e->cfg.root, "STORE.unlimited");
    int32_t rc = ioWriteNew(intent, marker.data(), marker.size());
    if (rc != FLATSQL_OK) {
        // An incomplete intent is discarded at open beside the intact STORE.
        ioUnlinkDurable(intent);
        *err = "layout promotion intent write failed";
        return rc;
    }
    rc = ioWriteNew(path, marker.data(), marker.size());
    if (rc != FLATSQL_OK) {
        // The truncating overwrite failed (EIO, a full device). A returned
        // error must not take effect at the next open: put the former
        // marker back, then drop the intent. When STORE cannot be restored,
        // the intent is the store's only complete marker: it stays, and the
        // next open completes the promotion (and logs it).
        *err = "layout promotion write failed";
        const bool restored = ioWriteNew(path, original.data(), original.size()) == FLATSQL_OK;
        if (!restored || ioUnlinkDurable(intent) != FLATSQL_OK)
            *err += "; the promotion was not withdrawn: the next open completes it from STORE.unlimited";
        return rc;
    }
    e->markers.layout = layout;
    e->markers.unlimited = unlimited;
    return ioUnlink(intent);
}

// Raises STORE to layout 2 before the first unlimited spec; a store once
// unlimited stays so. A layout-3 store keeps its layout (with the flag) until
// its open lowers it.
int32_t promoteStore(Engine* e, bool unlimited, std::string* err) {
    unlimited = unlimited || e->markers.unlimited;
    if (!e->markers.storeValid) return FLATSQL_OK;
    const uint16_t layout = e->markers.layout == 3 ? 3 : unlimited ? 2 : e->markers.layout;
    if (layout == e->markers.layout && unlimited == e->markers.unlimited) return FLATSQL_OK;
    return writeStoreLayout(e, layout, unlimited, err);
}

// A layout-3 store (3.12.24) back to 1 or 2, after every feed opened: each
// open filled its feed's batch ids. A quarantined feed keeps the store at 3.
int32_t lowerStore(Engine* e, std::string* err) {
    if (!e->markers.storeValid || e->markers.layout != 3) return FLATSQL_OK;
    for (const auto& t : e->types)
        for (const auto& f : t->feeds)
            if (f->quarantined) {
                std::fprintf(stderr, "FlatSQL: STORE stays at layout 3: feed %s is quarantined\n", f->path.c_str());
                return FLATSQL_OK;
            }
    return writeStoreLayout(e, e->markers.unlimited ? 2 : 1, e->markers.unlimited, err);
}

// The type index opened (made when absent), then every feed it names, before
// any read (M8): each feed file's counters, instances and tokens read from
// the file, its stream cut back to its committed mark; a missing or damaged
// index rebuilt from its stream (after the other feeds: its records get fresh
// seqs above theirs); a move a crash cut between a feed and local finished
// (the local rows of a seq the feed took in go once the feed holds it).
int32_t typeFilesOpen(Type* t, std::string* err) {
    int32_t rc = typeIndexOpen(t, err);
    if (rc != FLATSQL_OK) return rc;
    if (t->e->cfg.createMode == 3) return convertFormat4Type(t, err);
    std::vector<Feed*> feeds;
    {
        std::lock_guard<std::mutex> g(t->mu);
        for (auto& f : t->feeds)
            if (f->provider.rfind("\x1f#", 0) != 0) feeds.push_back(f.get());
    }
    std::vector<Feed*> rebuild;
    std::vector<std::pair<Feed*, int64_t>> moved;
    for (Feed* f : feeds) {
        std::vector<int64_t> mv;
        rc = feedOpen(t, f, &mv, err);
        if (rc == FLATSQL_E_CORRUPT) {
            rebuild.push_back(f);
            continue;
        }
        if (rc != FLATSQL_OK) return rc;
        for (int64_t seq : mv) moved.push_back({f, seq});
    }
    {
        std::lock_guard<std::mutex> g(t->mu);
        if (t->nextSeq < int64_t(t->e->cfg.gseqFloor)) t->nextSeq = int64_t(t->e->cfg.gseqFloor);
    }
    for (Feed* f : rebuild) {
        int64_t n = 0;
        rc = rebuildFeed(t->e, t, f, &n, err);
        if (rc != FLATSQL_OK) return rc;
        std::vector<int64_t> mv;
        rc = feedOpen(t, f, &mv, err);
        if (rc != FLATSQL_OK) return rc;
        for (int64_t seq : mv) moved.push_back({f, seq});
    }
    if (!moved.empty()) {
        Feed* local;
        {
            std::lock_guard<std::mutex> g(t->mu);
            local = feedFor(t, "", "", false);
            if (local && !local->created) local = nullptr;
        }
        std::vector<int64_t> finished;
        if (local) {
            WriteCtx w(t->e, t);
            for (auto& m : moved) {
                bool held = false;
                int32_t st = FLATSQL_OK;
                std::string er;
                Conn* c = writerPin(t->e, m.first, &st, &er);
                if (!c) {
                    if (err) *err = "open " + m.first->path + ": " + er;
                    return st;
                }
                st = fileHoldsSeq(c, m.second, &held);
                writerUnpin(t->e, m.first);
                if (st != FLATSQL_OK) return st;
                if (!held) continue;
                RecState* r = w.bySeq(local->fid, m.second, &st);
                if (!r) {
                    if (err) *err = "move of seq " + std::to_string(m.second) + ": " + w.err;
                    return st;
                }
                if (!r->existed) continue;
                w.dropAll(r, 5);  // MOVED_OUT: finish the already durable feed-side move.
                finished.push_back(m.second);
            }
            rc = w.commit();
            if (rc != FLATSQL_OK) {
                if (err) *err = "finishing moves: " + w.err;
                return rc;
            }
            // The moved records keep their full-text rows (the feed holds the seq).
            std::lock_guard<std::mutex> g(t->ftsGoneMu);
            for (int64_t seq : finished) t->ftsGone.erase(std::remove(t->ftsGone.begin(), t->ftsGone.end(), seq), t->ftsGone.end());
        }
    }
    std::lock_guard<std::mutex> g(t->mu);
    for (Feed* f : feeds) f->movedDone = true;
    t->visRecompute();
    return FLATSQL_OK;
}

// Persist an empty registry at registration, before publishing TYPES. A host
// with the seven-import ABI cannot enumerate streams to distinguish an empty
// type from a lost registry on reopen.
int32_t openType(Engine* e, Type* t, const std::shared_ptr<const Spec>& sp, std::string* err, bool fresh = false) {
    t->e = e;
    t->name = sp->name;
    t->spec_ = sp;
    t->pDir = pathJoin(pathJoin(e->cfg.root, "P"), t->name);
    t->pIdx = pathJoin(pathJoin(e->cfg.root, "T"), t->name + ".idx");
    t->pFts = pathJoin(pathJoin(e->cfg.root, "T"), t->name + ".fts");
    t->pSpec = pathJoin(pathJoin(e->cfg.root, "T"), t->name + ".spec");
    // Every feed file of a type is written by one writer thread (one writer
    // per file).
    t->owner = e->cfg.writers ? e->nextOwner.fetch_add(1) % e->cfg.writers : 0;
    {
        std::lock_guard<std::mutex> g(t->mu);
        t->nextSeq = int64_t(e->cfg.gseqFloor);
        t->visRecompute();
    }
    if (!fresh && !ioExists(t->pIdx)) {
        // An unused registered type can have only its spec, including after
        // conversion. Enumerate streams when supported; on hosts whose I/O
        // ABI has no readdir, absence of the stream directory proves there
        // is nothing to enumerate.
        std::vector<std::string> streams;
        if (p4ListStreams(t->pDir, &streams)) {
            if (streams.empty()) return FLATSQL_OK;
        } else if (!ioExists(t->pDir)) {
            return FLATSQL_OK;
        } else {
            *err = "missing type index requires stream directory enumeration";
            return FLATSQL_E_UNSUPPORTED;
        }
    }
    const int32_t rc = typeFilesOpen(t, err);
    if (rc != FLATSQL_OK) {
        // The caller deletes the type: nothing the open made may outlive it
        // (its feeds sit in the writer LRU, which engineStop walks).
        std::vector<Feed*> fs;
        {
            std::lock_guard<std::mutex> g(t->mu);
            for (auto& f : t->feeds) fs.push_back(f.get());
        }
        for (Feed* f : fs) {
            writerDrop(e, f);
            e->rpool.dropPath(f->path);
            streamClose(f);
            std::lock_guard<std::mutex> g(t->mu);
            stagedPublish(e, f, nullptr, false);
        }
        delete t->idx;
        t->idx = nullptr;
        return rc;
    }
    t->hasFiles.store(true, std::memory_order_release);
    typeFileBytes(t);
    return FLATSQL_OK;
}

// A file name for a feed: its provider and source, URL-escaped outside
// [A-Za-z0-9._-], joined by '@' ("local" for no source). A name that would
// collide with another feed's on a case-insensitive file system, or is long,
// carries the feed id.
std::string feedFileName(Type* t, const std::string& provider, const std::string& source, uint32_t fid) {
    if (provider.empty() && source.empty()) return "local";
    auto enc = [](const std::string& s) {
        static const char* hx = "0123456789ABCDEF";
        std::string o;
        for (unsigned char c : s) {
            if ((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' ||
                c == '-') {
                o.push_back(char(c));
            } else {
                o.push_back('%');
                o.push_back(hx[c >> 4]);
                o.push_back(hx[c & 15]);
            }
        }
        return o;
    };
    std::string name = enc(provider) + "@" + enc(source);
    if (name.size() > 160) name = name.substr(0, 140) + "~" + std::to_string(fid);
    auto lower = [](std::string s) {
        for (char& c : s)
            if (c >= 'A' && c <= 'Z') c = char(c - 'A' + 'a');
        return s;
    };
    const std::string ln = lower(name);
    bool clash = name[0] == '.';
    for (auto& f : t->feeds) clash = clash || lower(f->name) == ln;
    if (clash) name += "~" + std::to_string(fid);
    return name;
}
}  // namespace

int32_t typeFilesEnsure(Type* t, std::string* err) {
    if (t->hasFiles.load(std::memory_order_acquire)) return FLATSQL_OK;
    std::lock_guard<std::mutex> g(t->openMu);
    if (t->hasFiles.load(std::memory_order_acquire)) return FLATSQL_OK;
    const int32_t rc = typeFilesOpen(t, err);
    if (rc != FLATSQL_OK) {
        delete t->idx;
        t->idx = nullptr;
        return rc;
    }
    t->hasFiles.store(true, std::memory_order_release);
    return FLATSQL_OK;
}

// ---- registry --------------------------------------------------------------------------
Feed* feedRestore(Type* t, uint32_t fid, const std::string& provider, const std::string& source, const std::string& name) {
    while (t->feeds.size() < fid) {
        // Ids are assigned in order; a gap (never expected) keeps numbering stable.
        auto ph = std::make_unique<Feed>();
        ph->type = t;
        ph->fid = uint32_t(t->feeds.size() + 1);
        ph->provider = "\x1f#" + std::to_string(ph->fid);
        ph->name = "\x1f#" + std::to_string(ph->fid);
        t->feeds.push_back(std::move(ph));
    }
    Feed* f = t->feeds[fid - 1].get();
    if (f->provider.rfind("\x1f#", 0) == 0 || f->name.empty()) {
        f->provider = provider;
        f->source = source;
        f->name = name;
        f->local = provider.empty() && source.empty();
        f->path = pathJoin(t->pDir, name + ".db");
        t->feedByKey[unitJoin({&provider, &source})] = fid;
    }
    f->registered = true;
    return f;
}

Feed* feedRestoreFresh(Type* t,uint32_t fid,const std::string& provider,const std::string& source,std::string* err) {
    auto collision=[&]() -> Feed* { if(err) *err="CAR destination feed identity or FEED_ID is already occupied"; return nullptr; };
    if(!fid || fid>1000000) return collision();
    auto identity=t->feedByKey.find(unitJoin({&provider,&source}));
    if(identity!=t->feedByKey.end() && identity->second!=fid) return collision();
    Feed* slot=t->feedById(fid);
    const bool placeholder=slot && (slot->provider.rfind("\x1f#",0)==0 || slot->name.empty());
    if(slot && !placeholder) {
        if(slot->provider!=provider || slot->source!=source || slot->created || slot->mark || slot->registered) return collision();
        return slot;
    }
    const std::string name=feedFileName(t,provider,source,fid);
    slot=feedRestore(t,fid,provider,source,name);
    // No stream or type-index registration exists until restore succeeds.
    slot->registered=false;
    return slot;
}

Feed* feedFor(Type* t, const std::string& provider, const std::string& source, bool create, bool* made) {
    if (made) *made = false;
    auto it = t->feedByKey.find(unitJoin({&provider, &source}));
    if (it != t->feedByKey.end()) return t->feeds[it->second - 1].get();
    if (!create) return nullptr;
    auto f = std::make_unique<Feed>();
    f->type = t;
    f->fid = uint32_t(t->feeds.size() + 1);
    f->provider = provider;
    f->source = source;
    f->local = provider.empty() && source.empty();
    f->name = feedFileName(t, provider, source, f->fid);
    f->path = pathJoin(t->pDir, f->name + ".db");
    Feed* raw = f.get();
    t->feeds.push_back(std::move(f));
    t->feedByKey.emplace(unitJoin({&provider, &source}), raw->fid);
    if (made) *made = true;
    return raw;
}

uint32_t tokFor(Type* t, const std::string& token, const std::string& peer, bool create, bool* made) {
    if (made) *made = false;
    auto it = t->tokByToken.find(token);
    if (it != t->tokByToken.end()) return it->second;
    if (!create) return 0;
    TokDef d;
    d.token = token;
    d.peer = peer;
    t->toks.push_back(std::move(d));
    const uint32_t id = uint32_t(t->toks.size());
    t->tokByToken.emplace(token, id);
    if (made) *made = true;
    return id;
}

// ---- init ----------------------------------------------------------------------------------
int32_t engineInit(Engine* e, const uint8_t* cfgBytes, size_t n, std::string* err) {
    int32_t rc = parseConfig(cfgBytes, n, &e->cfg, err);
    if (rc != FLATSQL_OK) return rc;
    e->rowCache->configure(size_t(std::min<uint64_t>(e->cfg.rowCacheBytes,SIZE_MAX)));
    rc = globalInit();
    if (rc != FLATSQL_OK) { *err = "SQLite or the SQL surface failed to initialize"; return rc; }
    for (auto& s : e->stat) s.store(0);
    sqlite3_soft_heap_limit64(int64_t(e->cfg.softHeap));
    sqlite3_hard_heap_limit64(int64_t(e->cfg.hardHeap));
    flatsql::setFlatSqlIoReadahead(int(e->cfg.raStreams), int(e->cfg.raBytes));
    // The reader pool's share of the one budget: its connections' caches,
    // and idle readers close while the heap is past three quarters of the
    // soft limit (the writers' share is never taken by idle readers).
    e->rpool.configure(e->cfg.readerConns, e->cfg.readerCacheKiB, e->cfg.softHeap / 4 * 3);

    Markers& m = e->markers;
    rc = readMarkers(e, &m);
    if (rc != FLATSQL_OK) { *err = "markers: read failed"; return rc; }
    const bool converting = e->cfg.createMode == 3;
    const uint16_t requiredFormat = converting ? 4 : 5;
    const uint16_t maxLayout = converting ? 1 : kStoreLayoutRead;
    if (m.storeValid && (m.format != requiredFormat || m.layout > maxLayout)) {
        *err = converting ? "STORE requires format 4 and layout 1"
                          : "STORE has an unsupported format or layout (requires format 5, layout 1 to 3)";
        return FLATSQL_E_FORMAT;
    }
    if (m.migratedValid && m.migratedFormat != requiredFormat) {
        *err = converting ? "MIGRATED has an unsupported format"
                          : "MIGRATED has an unsupported format (requires format 5)";
        return FLATSQL_E_FORMAT;
    }
    const std::string catalog = pathJoin(pathJoin(e->cfg.root, "T"), "TYPES");
    bool completeCatalog=false;
    const std::vector<std::string> names = catalogRead(catalog,&completeCatalog);
    if(converting && !completeCatalog) { *err="conversion: incomplete type catalog"; return FLATSQL_E_CORRUPT; }
    uint64_t floor = e->cfg.gseqFloor;
    switch (e->cfg.createMode) {
        case 3:
            if (!m.storeValid || !m.migratedValid || m.format != 4 || m.migratedFormat != 4 ||
                m.layout != 1 || std::memcmp(m.uuid, m.migratedUuid, 16)) {
                *err = "conversion requires a complete format-4 copy";
                return FLATSQL_E_FORMAT;
            }
            floor = m.gseqFloor;
            e->ftsHold.store(true);
            break;
        case 0:
            if (!markersActivated(m)) { *err = "not an activated format-5 store (STORE and MIGRATED)"; return FLATSQL_E_FORMAT; }
            floor = m.gseqFloor;
            break;
        case 1:
            if (markersActivated(m)) {
                floor = m.gseqFloor;
            } else if (!m.storePresent && !m.migratedPresent && names.empty()) {
                uint8_t uuid[16];
                randomUuid(uuid);
                rc = writeMarkers(e, uuid, floor, 0, true);
                if (rc != FLATSQL_OK) { *err = "markers: write failed"; return rc; }
                readMarkers(e, &m);
            } else if (m.storePresent && !m.storeValid && m.migratedValid && names.empty()) {
                // A torn STORE next to a valid MIGRATED: activation in progress.
                rc = writeMarkers(e, m.migratedUuid, floor, 0, false);
                if (rc != FLATSQL_OK) { *err = "markers: write failed"; return rc; }
                readMarkers(e, &m);
            } else {
                *err = "markers: neither an activated store nor an empty directory";
                return FLATSQL_E_FORMAT;
            }
            break;
        case 2:
            // A valid STORE is an activated store. A torn STORE next to a
            // valid MIGRATED is an activation in progress (C-22): reopened
            // here, rewritten by flatsql_activate.
            if (m.storeValid) { *err = "a migration target has no valid STORE yet"; return FLATSQL_E_FORMAT; }
            if (m.storePresent && !m.migratedValid) { *err = "a torn STORE without a valid MIGRATED"; return FLATSQL_E_FORMAT; }
            e->ftsHold.store(true);
            break;
    }
    e->cfg.gseqFloor = floor;
    rc = mailboxInit(e, err);
    if (rc != FLATSQL_OK) return rc;
    // Types: the catalog, then each type's spec; the type index and the feeds
    // tail of the types that have them.
    for (const std::string& name : names) {
        std::vector<uint8_t> fb, tlv;
        const std::string sp = pathJoin(pathJoin(e->cfg.root, "T"), name + ".spec");
        if (converting) {
            if (ioReadAll(sp, &fb) != FLATSQL_OK || !specFromFile(fb, &tlv)) {
                *err = "conversion: unreadable spec " + sp;
                return FLATSQL_E_CORRUPT;
            }
        } else {
            rc = recoverSpec(sp, &fb);
            if (rc != FLATSQL_OK || !specFromFile(fb, &tlv)) {
                if (!m.unlimited) continue;  // The host restores bounded registrations.
                *err = sp + ": registered type spec is unreadable or corrupt; restore the spec from a valid backup before reopening this store";
                return rc != FLATSQL_OK ? rc : FLATSQL_E_CORRUPT;
            }
        }
        std::shared_ptr<Spec> spec;
        std::string e2;
        if (buildSpec(tlv.data(), tlv.size(), &spec, &e2) != FLATSQL_OK || spec->name != name) {
            // Old catalogs can register the SDS metadata types without ever
            // creating a feed. Their specs stay in the copy, but format 5
            // reserves these identifiers for its own authoritative frames.
            if (converting && (name == "FMB" || name == "FCK" || name == "FSG") &&
                !ioExists(pathJoin(pathJoin(e->cfg.root, "T"), name + ".idx")) &&
                !ioExists(pathJoin(pathJoin(e->cfg.root, "P"), name))) continue;
            if (converting) { *err = "conversion: invalid spec " + name + ": " + e2; return FLATSQL_E_FORMAT; }
            if (!m.unlimited) continue;
            *err = sp + ": invalid registered spec; restore the spec from a valid backup before reopening this store";
            return FLATSQL_E_CORRUPT;
        }
        if (!spec->a18Bound) {
            if (!converting && (rc = promoteStore(e, true, err)) != FLATSQL_OK) return rc;
            e->unlimitedRelations = true;
        }
        auto t = std::make_unique<Type>();
        rc = openType(e, t.get(), spec, &e2);
        if (rc != FLATSQL_OK) { *err = name + ": " + e2; return rc; }
        e->typeByName[name] = t.get();
        e->types.push_back(std::move(t));
    }
    if (!converting && (rc = lowerStore(e, err)) != FLATSQL_OK) return rc;
    if (converting) {
        uint64_t feeds=0;
        for(const auto& t:e->types) for(const auto& f:t->feeds) if(f->created) ++feeds;
        if(feeds!=e->cfg.conversionFeeds) {
            *err="conversion: converted "+std::to_string(feeds)+" feed indexes, host inventoried "+std::to_string(e->cfg.conversionFeeds);
            return FLATSQL_E_CORRUPT;
        }
        rc = writeMarkers(e, m.uuid, floor, 4, true, m.createdMs);
        if (rc != FLATSQL_OK) { *err = "conversion: cannot activate verified copy"; return rc; }
        rc = readMarkers(e, &m);
        if (rc != FLATSQL_OK) return rc;
        e->cfg.createMode = 0;
        e->ftsHold.store(false);
    }
    e->markers = m;
    return FLATSQL_OK;
}

int32_t engineRegisterType(Engine* e, const uint8_t* p, size_t n, std::string* err, bool validateOnly) {
    std::shared_ptr<Spec> spec;
    int32_t rc = buildSpec(p, n, &spec, err);
    if (rc != FLATSQL_OK) return rc;
    std::lock_guard<std::mutex> g(e->typesMu);
    auto it = e->typeByName.find(spec->name);
    if (it != e->typeByName.end()) {
        Type* t = it->second;
        if(!t->spec()->a18Bound && spec->a18Bound) { *err="unlimited relation cannot be downgraded to a bounded relation"; return FLATSQL_E_FORMAT; }
        std::shared_ptr<const Spec> cur = t->spec();
        if (cur->bytes == spec->bytes) return FLATSQL_OK;
        bool hasData;
        {
            std::lock_guard<std::mutex> tg(t->mu);
            hasData = !t->feeds.empty();
        }
        if (hasData && cur->epochRule != spec->epochRule) {
            *err = "the epoch rule of a type with data cannot change (C-5)";
            return FLATSQL_E_FORMAT;
        }
        // Rows keep the object key (r.k, r_ke) and sealed records their
        // COL values from the rules they were written under.
        if (hasData && cur->keyRules != spec->keyRules) {
            *err = "the object and col rules of a type with data cannot change (C-5)";
            return FLATSQL_E_FORMAT;
        }
        if (validateOnly) return FLATSQL_OK;
        // Validate the registration before publishing its irreversible guard.
        if (!spec->a18Bound) {
            if ((rc = promoteStore(e, true, err)) != FLATSQL_OK) return rc;
            e->unlimitedRelations = true;
        }
        const std::vector<uint8_t> fb = specFileBytes(spec->bytes);
        rc = writeSpec(t->pSpec, fb);
        if (rc != FLATSQL_OK) { *err = "spec write failed"; return rc; }
        std::lock_guard<std::mutex> tg(t->mu);
        t->spec_ = spec;
        return FLATSQL_OK;
    }
    if (validateOnly) return FLATSQL_OK;
    const std::string tdir = pathJoin(e->cfg.root, "T");
    // Create the catalog's parent before SQLite opens a new type index.
    rc = ioAppend(pathJoin(tdir, "TYPES"), nullptr, 0);
    if (rc != FLATSQL_OK) { *err="type directory creation failed"; return rc; }
    auto t = std::make_unique<Type>();
    rc = openType(e, t.get(), spec, err, true);
    if (rc != FLATSQL_OK) return rc;
    // A new type has no published spec or catalog entry. Opening its index
    // precedes the irreversible marker; release the connection on failure.
    auto fail = [&](int32_t status) {
        for (auto& f : t->feeds) {
            writerDrop(e, f.get());
            e->rpool.dropPath(f->path);
            streamClose(f.get());
            stagedPublish(e, f.get(), nullptr, false);
        }
        delete t->idx; t->idx=nullptr;
        return status;
    };
    if (!spec->a18Bound) {
        if ((rc = promoteStore(e, true, err)) != FLATSQL_OK) return fail(rc);
        e->unlimitedRelations = true;
    }
    const std::vector<uint8_t> fb = specFileBytes(spec->bytes);
    rc = writeSpec(pathJoin(tdir, spec->name + ".spec"), fb);
    if (rc != FLATSQL_OK) { *err = "spec write failed"; return fail(rc); }
    rc = catalogAppend(pathJoin(tdir, "TYPES"), spec->name);
    if (rc != FLATSQL_OK) {
        ioUnlink(t->pSpec+".intent");
        ioUnlink(t->pSpec);
        *err = "type catalog write failed"; return fail(rc);
    }
    e->typeByName[spec->name] = t.get();
    e->types.push_back(std::move(t));
    return FLATSQL_OK;
}

// ---- activation (§2.3 step 1) -------------------------------------------------------------
int32_t engineActivate(Engine* e, std::string* err) {
    if (e->cfg.createMode != 2) {
        *err = "activate: not a migration target (create mode 2)";
        return FLATSQL_E_FORMAT;
    }
    Markers m;
    if (readMarkers(e, &m) != FLATSQL_OK) {
        *err = "activate: markers unreadable";
        return FLATSQL_E_IO;
    }
    if (markersActivated(m)) return FLATSQL_OK;  // idempotent
    std::vector<Type*> types;
    {
        std::lock_guard<std::mutex> g(e->typesMu);
        for (auto& t : e->types)
            if (t->hasFiles.load()) types.push_back(t.get());
    }
    for (Type* t : types) {
        // Every stream is synced at each commit; the index files and the type
        // index are checkpointed into their files.
        std::vector<std::string> paths;
        {
            std::lock_guard<std::mutex> g(t->mu);
            for (auto& f : t->feeds)
                if (f->created) paths.push_back(f->path);
        }
        paths.push_back(t->pIdx);
        for (const std::string& path : paths) {
            Conn* c = nullptr;
            std::string oerr;
            const int orc = openConn(path, OpenKind::Maint, 1024, 0, &c, &oerr);
            if (orc != SQLITE_OK) {
                *err = "activate: open " + path + ": " + oerr + " (" + std::to_string(orc) + ")";
                return FLATSQL_E_IO;
            }
            // The maintenance thread may be checkpointing the same file (a
            // second checkpointer gets SQLITE_BUSY at once, without the busy
            // handler): retry until it is done.
            int log = 0, ck = 0, r = SQLITE_BUSY;
            for (int tries = 0; tries < 600; tries++) {
                r = cacheCheckpoint(c->db, nullptr, SQLITE_CHECKPOINT_TRUNCATE, &log, &ck);
                if ((r & 0xff) != SQLITE_BUSY && (r & 0xff) != SQLITE_LOCKED) break;
                ps::sleepNs(50ull * 1000 * 1000);
            }
            if (r != SQLITE_OK) *err = "activate: checkpoint " + path + ": " + sqlite3_errmsg(c->db) + " (" + std::to_string(r) + ")";
            delete c;
            if (r != SQLITE_OK) return statusOfSqlite(r);
            walNote(e, path, 0);
            walExtNote(e, path, 0);
            e->bump(kStTruncate);
        }
    }
    uint8_t uuid[16];
    if (m.migratedValid && m.storePresent && !m.storeValid)
        std::memcpy(uuid, m.migratedUuid, 16);
    else
        randomUuid(uuid);
    const bool rewriteMigrated = !(m.migratedValid && m.storePresent && !m.storeValid);
    const int32_t rc = writeMarkers(e, uuid, e->cfg.gseqFloor, 1, rewriteMigrated);
    if (rc == FLATSQL_OK) e->ftsHold.store(false);  // full text builds from seq 0 (§11 step 5)
    else *err = "activate: markers write failed";
    return rc;
}

// ---- stats (§3.10) -------------------------------------------------------------------------
int32_t engineStats(Engine* e, uint8_t* out, int32_t cap) {
    uint64_t v[kStCount];
    for (int i = 0; i < kStCount; i++) v[i] = e->stat[i].load(std::memory_order_relaxed);
    uint64_t files = 0, feeds = 0, quarantined = 0, types = 0;
    {
        std::lock_guard<std::mutex> g(e->typesMu);
        types = e->types.size();
        for (auto& t : e->types) {
            std::lock_guard<std::mutex> tg(t->mu);
            feeds += t->feeds.size();
            for (auto& f : t->feeds) {
                if (f->created) files++;
                if (f->quarantined) quarantined++;
            }
        }
    }
    {
        std::lock_guard<std::mutex> g(e->wconnMu);
        v[kStWriterConns] = e->nWConn;
    }
    v[kStReaderConns] = e->rpool.open();
    // C-30: SQLite runs without memory statistics; the SQL surface's
    // allocator counts (0 without the surface).
    v[kStHeap] = p4sql_heap_used();
    v[kStHeapPeak] = p4sql_heap_peak();
    v[kStRowCacheBytes] = e->rowCache->used();
    v[kStRowCachePeak] = e->rowCache->peak();
    v[kStRowCacheBudget] = e->cfg.rowCacheBytes;
    v[kStPendingBytes] = 0;  // nothing is held back: every write commits its feeds
    v[kStLiveFiles] = files;
    v[kStTypes] = types;
    v[kStPartitions] = feeds;
    v[kStQuarantined] = quarantined;
    const int32_t need = int32_t(sizeof v);
    const int32_t n = cap < need ? (cap / 8) * 8 : need;
    for (int32_t i = 0; i < n / 8; i++) st64(out + 8 * i, v[i]);
    return n;
}

}  // namespace p4
}  // namespace flatsql

flatsql::p4::Type* P4Engine::findType(const std::string& name) {
    std::lock_guard<std::mutex> g(typesMu);
    auto it = typeByName.find(name);
    return it == typeByName.end() ? nullptr : it->second;
}
