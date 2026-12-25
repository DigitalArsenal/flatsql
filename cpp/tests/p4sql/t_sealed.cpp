// Encrypted records (flatsql/sealed_record.h) end to end through the exports
// and the mailbox: seal, sign (a stand-in: the host's work), store, query
// without a key and with one, open, and refuse every damaged frame.
#include "QRP/main_generated.h"

#include <chrono>
#include <cstring>
#include <thread>

#include <flatbuffers/idl.h>
#include <flatbuffers/reflection.h>

#include "flatsql/p4/p4_reader.h"
#include "flatsql/sealed_record.h"
#include "p4/p4_test.h"

extern "C" {
int flatsql_mlkem_keypair_derand(uint8_t pk[1184], uint8_t sk[2400], const uint8_t coins[64]);
#include "bearssl.h"
}

using namespace p4t;
namespace sealed = flatsql::sealed;

namespace {

const char* kProfile = R"(
attribute "encrypted";
table Address { STREET: string (encrypted); COUNTRY: string; }
table PRF { NAME: string (encrypted); KEY: string; AGE: int (encrypted); SEQ: ulong; MADE: string (encrypted);
            HOME: Address; TAGS: [string] (encrypted); PHOTO: [ubyte] (encrypted); }
root_type PRF; file_identifier "$PRF";)";
const char* kReading = R"(
table RDG { EPOCH: string; NORAD: uint; NAME: string; VALUES: [double]; OK: bool; NOTE: string; }
root_type RDG; file_identifier "$RDG";)";

std::vector<uint8_t> schemaOf(const char* text) {
    flatbuffers::IDLOptions o;
    o.binary_schema_builtins = o.binary_schema_comments = false;
    flatbuffers::Parser p(o);
    if (!p.Parse(text)) { std::fprintf(stderr, "%s\n", p.error_.c_str()); return {}; }
    p.Serialize();
    return std::vector<uint8_t>(p.builder_.GetBufferPointer(), p.builder_.GetBufferPointer() + p.builder_.GetSize());
}
std::vector<uint8_t> recordOf(const char* text, const std::string& json, bool prefixed) {
    flatbuffers::IDLOptions o;
    o.size_prefixed = prefixed;
    flatbuffers::Parser p(o);
    if (!p.Parse(text) || !p.Parse(json.c_str())) { std::fprintf(stderr, "%s\n", p.error_.c_str()); return {}; }
    return std::vector<uint8_t>(p.builder_.GetBufferPointer(), p.builder_.GetBufferPointer() + p.builder_.GetSize());
}
TestType typeOf(const char* text, const std::string& name, const char fid[5], const std::string& rules) {
    TestType t;
    t.name = name;
    std::memcpy(t.fid, fid, 4);
    t.bfbs = schemaOf(text);
    t.rules = rules;
    t.a18 = 0;
    t.fullText = true;
    return t;
}

struct Person {
    std::vector<uint8_t> secret, open;   // the 96-byte key, the 1216-byte public key
    explicit Person(uint8_t seed) : secret(96), open(1216) {
        for (size_t i = 0; i < 96; i++) secret[i] = uint8_t(seed * 31 + i * 7 + (i >> 5));
        uint8_t sk[2400], base[32] = {9};
        br_ec_c25519_m31.mul(base, 32, secret.data(), 32, BR_EC_curve25519);
        std::memcpy(open.data(), base, 32);
        flatsql_mlkem_keypair_derand(open.data() + 32, sk, secret.data() + 32);
    }
};

std::map<uint16_t, std::vector<uint8_t>> tlvs(const std::vector<uint8_t>& b) {
    std::map<uint16_t, std::vector<uint8_t>> m;
    for (size_t i = 0; i + 6 <= b.size();) {
        const uint16_t tag = uint16_t(b[i] | b[i + 1] << 8);
        const uint32_t n = uint32_t(b[i + 2]) | uint32_t(b[i + 3]) << 8 | uint32_t(b[i + 4]) << 16 | uint32_t(b[i + 5]) << 24;
        m[tag].assign(b.begin() + long(i) + 6, b.begin() + long(i) + 6 + n);
        i += 6 + n;
    }
    return m;
}
int32_t op(int32_t code, const TlvW& in, std::map<uint16_t, std::vector<uint8_t>>* out) {
    uint8_t* p = nullptr;
    uint32_t n = 0;
    std::vector<uint8_t> request = in.b;
    const auto keys = tlvs(in.b)[3];
    const int32_t rc = flatsql_sealed_record(code, request.data(), int32_t(request.size()), &p, &n);
    *out = tlvs(std::vector<uint8_t>(p, p + n));
    std::free(p);
    if (code == FLATSQL_SEALED_OPEN && !keys.empty())
        CHECK(tlvs(request)[3] == std::vector<uint8_t>(keys.size()), "the keys in the input are wiped");
    return rc;
}
std::string reason(std::map<uint16_t, std::vector<uint8_t>>& o) { return std::string(o[9].begin(), o[9].end()); }

uint32_t gRandom = 1;
std::vector<uint8_t> sealFor(const std::string& type, const std::vector<uint8_t>& record, const std::vector<const Person*>& readers, std::string* why = nullptr) {
    TlvW in;
    in.text(1, type).raw(2, record.data(), record.size());
    std::vector<uint8_t> pubs, random(32 + 76 * readers.size()), signer(32, 0x5a);
    for (auto* r : readers) pubs.insert(pubs.end(), r->open.begin(), r->open.end());
    for (auto& b : random) { gRandom = gRandom * 1664525 + 1013904223; b = uint8_t(gRandom >> 24); }
    in.raw(3, pubs.data(), pubs.size()).raw(4, signer.data(), 32).raw(5, random.data(), random.size());
    std::map<uint16_t, std::vector<uint8_t>> out;
    if (op(FLATSQL_SEALED_SEAL, in, &out) != FLATSQL_OK) { if (why) *why = reason(out); return {}; }
    const uint32_t at = uint32_t(out[6][0]) | uint32_t(out[6][1]) << 8 | uint32_t(out[6][2]) << 16 | uint32_t(out[6][3]) << 24;
    for (size_t i = 0; i < sealed::kSignatureSize; i++) out[2][at + i] = uint8_t(i * 13 + 1);
    TlvW look;
    look.text(1, type).raw(2, out[2].data(), out[2].size());
    std::map<uint16_t, std::vector<uint8_t>> seen;
    CHECK_EQ(op(FLATSQL_SEALED_INSPECT, look, &seen), FLATSQL_OK, reason(seen));
    CHECK(seen[7] == out[7] && seen[4] == signer && seen[6] == out[6] && seen[5][0] == readers.size(), "the signed bytes do not depend on the signature");
    return out[2];
}
Batch batchOf(const std::string& type, const std::vector<std::vector<uint8_t>>& frames) {
    Batch b;
    b.type = type;
    b.peer = "12D3KooWExample";
    b.at = 1790000000;
    for (const auto& f : frames) { In r; r.frame = f; r.ts = b.at; b.recs.push_back(std::move(r)); }
    return b;
}
Result ask(const std::string& text, const std::vector<const Person*>& keys, uint32_t flags = 0) {
    flatbuffers::FlatBufferBuilder b;
    const auto s = b.CreateString(text);
    QRPBuilder q(b);
    q.add_SQL(s);
    q.add_REPRESENTATION(qrpRepresentation_FlatBuffer);
    FinishSizePrefixedQRPBuffer(b, q.Finish());
    std::vector<uint8_t> req;
    if (!keys.empty()) {
        const uint32_t n = uint32_t(96 * keys.size());
        req.assign({uint8_t(n), uint8_t(n >> 8), uint8_t(n >> 16), uint8_t(n >> 24), 0, 0, 0, 0});
        for (auto* k : keys) req.insert(req.end(), k->secret.begin(), k->secret.end());
        flags |= FLATSQL_SLOT_KEYED;
    }
    req.insert(req.end(), b.GetBufferPointer(), b.GetBufferPointer() + b.GetSize());
    CallOpts o;
    o.flags = flags;
    // A text search answers "busy" until its index has caught up.
    Result r = call(FLATSQL_OPC_SQL, req, o);
    for (int i = 0; i < 400 && r.status == FLATSQL_E_BUSY; i++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
        r = call(FLATSQL_OPC_SQL, req, o);
    }
    CHECK(r.status != FLATSQL_E_BUSY, text);
    return r;
}
bool holds(const std::vector<uint8_t>& b, const std::string& s) { return std::search(b.begin(), b.end(), s.begin(), s.end()) != b.end(); }

struct Opened {
    std::string root;
    ~Opened() { closeEngine(); removeTree(root); }
};

}  // namespace

FLATSQL_TEST(t_sealed_records) {
    Opened e{scratchDir("sealed_records")};
    REQUIRE(openEngine(e.root) == FLATSQL_OK, "open");
    const std::string rules = "epoch str:MADE\ncol 0 u64pos:SEQ\ncol 1 str:NAME\nobject 1\n";
    REQUIRE(registerType(typeOf(kProfile, "PRF", "$PRF", rules)) == FLATSQL_OK, "register plain");
    REQUIRE(registerType(typeOf(kProfile, "PRF_SEALED", "#PRF", rules)) == FLATSQL_OK, "register sealed");
    REQUIRE(registerType(typeOf(kReading, "RDG_SEALED", "#RDG", "epoch str:EPOCH\ncol 0 u64pos:NORAD\nobject 0\n")) == FLATSQL_OK, "register all-fields type");
    const Person ann(1), bob(2), eve(3);

    const auto profile = [](const std::string& name, int seq) {
        return "{ NAME: \"" + name + "\", KEY: \"key-" + std::to_string(seq) + "\", AGE: " + std::to_string(40 + seq) + ", SEQ: " + std::to_string(seq) +
               ", MADE: \"2026-12-2" + std::to_string(seq) + "T00:00:00Z\", HOME: { STREET: \"Main " + std::to_string(seq) + "\", COUNTRY: \"CH\" }, TAGS: [\"red\", \"tea\"], PHOTO: [1, 2, 3] }";
    };
    const auto zoe = recordOf(kProfile, profile("Zoe Quill", 1), true), max = recordOf(kProfile, profile("Max Stone", 2), false),
               amy = recordOf(kProfile, profile("Amy Quill", 3), true);
    const auto forBoth = sealFor("PRF_SEALED", zoe, {&ann, &bob}), forAnn = sealFor("PRF_SEALED", max, {&ann}), forBob = sealFor("PRF_SEALED", amy, {&bob});
    REQUIRE(!forBoth.empty() && !forAnn.empty() && !forBob.empty(), "sealed");
    CHECK(!holds(forBoth, "Zoe") && !holds(forBoth, "Main 1") && !holds(forBoth, "red") && holds(forBoth, "key-1") && holds(forBoth, "CH"), "what stays readable");
    report("bytes the trailer adds, one reader", double(forAnn.size() - max.size() - 4), "B");
    report("bytes the trailer adds, two readers", double(forBoth.size() - zoe.size()), "B");

    CHECK_EQ(put(batchOf("PRF_SEALED", {forBoth, forAnn, forBob})).status, FLATSQL_OK, "put");
    std::vector<uint8_t> bareMax(4 + max.size());
    for (int i = 0; i < 4; i++) bareMax[size_t(i)] = uint8_t(max.size() >> (8 * i));
    std::memcpy(bareMax.data() + 4, max.data(), max.size());

    // Without a key: the readable columns, and NULL for the rest.
    auto r = ask("SELECT NAME, KEY, AGE, SEQ, MADE, PHOTO, _epoch, _data FROM PRF_SEALED ORDER BY SEQ", {});
    CHECK_EQ(r.status, FLATSQL_OK, r.err);
    REQUIRE(r.rows.size() == 3, "three rows");
    for (size_t i = 0; i < 3; i++) {
        for (const char* c : {"NAME", "AGE", "MADE", "PHOTO", "_epoch"}) CHECK(r.null(i, c), c);
        CHECK_EQ(r.i(i, "SEQ"), int64_t(i + 1), "SEQ");
        CHECK(r.s(i, "KEY") == "key-" + std::to_string(i + 1), "KEY");
    }
    CHECK(r.s(0, "_data") == std::string(forBoth.begin() + 4, forBoth.end()), "_data is the stored record");
    CHECK_EQ(ask("SELECT SEQ FROM PRF_SEALED WHERE NAME='Zoe Quill'", {}).rows.size(), size_t(0), "no match without a key");
    CHECK_EQ(ask("SELECT SEQ FROM PRF_SEALED WHERE _search MATCH 'quill'", {}).rows.size(), size_t(0), "text index holds nothing secret");
    CHECK_EQ(ask("SELECT SEQ FROM PRF_SEALED WHERE _search MATCH 'CH'", {}).rows.size(), size_t(3), "text index holds the rest");
    CHECK_EQ(ask("SELECT COUNT(*) AS n FROM PRF", {}).i(0, "n"), 0, "the plain type holds none of them");

    // With a key: as if in the clear, for the records it opens.
    r = ask("SELECT NAME, AGE, SEQ, MADE, PHOTO, _epoch, _data FROM PRF_SEALED ORDER BY SEQ", {&ann});
    CHECK_EQ(r.status, FLATSQL_OK, r.err);
    REQUIRE(r.rows.size() == 3, "three rows");
    CHECK(r.s(0, "NAME") == "Zoe Quill" && r.i(0, "AGE") == 41 && r.s(0, "PHOTO") == std::string("\1\2\3", 3), "opened row");
    CHECK_EQ(r.i(0, "_epoch"), unixOf(2026, 12, 21), "epoch of an opened row");
    CHECK(r.s(1, "NAME") == "Max Stone" && r.null(2, "NAME") && r.null(2, "_epoch") && r.i(2, "SEQ") == 3, "a record for someone else stays closed");
    CHECK(r.s(0, "_data") == std::string(zoe.begin() + 4, zoe.end()), "_data is the plain record, byte for byte");
    CHECK(r.s(1, "_data") == std::string(max.begin(), max.end()), "also for a record without a size prefix");
    const auto one = [&](const std::string& where, const std::vector<const Person*>& keys, int64_t seq) {
        const auto x = ask("SELECT SEQ FROM PRF_SEALED WHERE " + where, keys);
        CHECK_EQ(x.status, FLATSQL_OK, where + ": " + x.err);
        CHECK(seq ? x.rows.size() == 1 && x.i(0, "SEQ") == seq : x.rows.empty(), where);
    };
    one("NAME='Zoe Quill'", {&ann}, 1);
    one("NAME='Zoe Quill'", {&bob}, 1);
    one("NAME='Zoe Quill'", {&eve}, 0);
    one("AGE > 41", {&ann}, 2);
    one("_epoch >= " + std::to_string(unixOf(2026, 12, 22)), {&ann}, 2);
    one("_search MATCH 'quill'", {&ann}, 1);
    one("_search MATCH 'stone AND main'", {&ann}, 2);
    one("_search MATCH 'stone'", {&bob}, 0);
    one("KEY='key-3'", {&ann}, 3);
    CHECK_EQ(ask("SELECT SEQ FROM PRF_SEALED WHERE _search MATCH 'quill' ORDER BY NAME", {&eve, &bob, &ann}).i(0, "SEQ"), 3, "several keys, ordered by an encrypted column");
    CHECK_EQ(ask("SELECT SEQ FROM PRF_SEALED WHERE _search MATCH '\"'", {&ann}).status, FLATSQL_E_SQL, "a search that is not valid");
    r = ask("SELECT _data FROM PRF_SEALED", {&bob}, FLATSQL_SLOT_RAW);
    CHECK(r.status == FLATSQL_OK && holds(r.raw, "Zoe Quill") && holds(r.raw, "Amy Quill") && !holds(r.raw, "Max Stone"), "record stream with a key");
    r = ask("SELECT _data FROM PRF_SEALED", {}, FLATSQL_SLOT_RAW);
    CHECK(r.status == FLATSQL_OK && !holds(r.raw, "Quill") && !holds(r.raw, "Stone"), "record stream without a key");
    r = ask("SELECT NAME FROM PRF_SEALED WHERE SEQ=1", {});
    CHECK(r.rows.size() == 1 && r.null(0, "NAME"), "a key does not outlive its query");
    std::vector<uint8_t> bad(8 + 95, 0);
    bad[0] = 95;
    CallOpts keyed;
    keyed.flags = FLATSQL_SLOT_KEYED;
    CHECK_EQ(call(FLATSQL_OPC_SQL, bad, keyed).status, FLATSQL_E_ARG, "a key of the wrong size");

    // Open one record.
    const auto open = [&](const std::vector<uint8_t>& frame, const Person& who, std::map<uint16_t, std::vector<uint8_t>>* out) {
        TlvW in;
        in.text(1, "PRF_SEALED").raw(2, frame.data(), frame.size()).raw(3, who.secret.data(), 96);
        return op(FLATSQL_SEALED_OPEN, in, out);
    };
    std::map<uint16_t, std::vector<uint8_t>> out;
    CHECK(open(forBoth, bob, &out) == 1 && out[2] == zoe, "opened");
    CHECK(open(forAnn, ann, &out) == 1 && out[2] == bareMax, "opened, without a size prefix");
    CHECK(open(forAnn, bob, &out) == 0 && out.empty(), "not for this reader");

    // No changed byte opens, and what is not a whole frame is never stored.
    size_t opened = 0, stored = 0, tried = 0;
    const size_t trailer = forAnn.size() - max.size() - 4;
    const size_t signature = forAnn.size() - 16 - sealed::kSignatureSize - 7;   // its bytes are the host's to check
    for (size_t i = 0; i < forAnn.size(); i += i < 4 + max.size() + 64 ? 1 : 37) {
        if (i >= signature && i < forAnn.size() - 16) continue;
        auto f = forAnn;
        f[i] ^= 0x41;
        tried++;
        opened += open(f, ann, &out) == 1;
    }
    CHECK_EQ(opened, size_t(0), "changed bytes that still open");
    for (size_t cut : {size_t(1), size_t(8), size_t(16), size_t(3000), trailer - 8, trailer}) {
        auto f = std::vector<uint8_t>(forAnn.begin(), forAnn.end() - long(cut));
        for (int i = 0; i < 4; i++) f[size_t(i)] = uint8_t((f.size() - 4) >> (8 * i));
        const auto w = put(batchOf("PRF_SEALED", {f}));
        stored += w.status == FLATSQL_OK && w.rows.size() == 1 && w.i(0, "action") != FLATSQL_ACT_REJECTED;
    }
    CHECK_EQ(stored, size_t(0), "frames without their whole trailer that were stored");
    report("changed bytes tried", double(tried), "");
    std::string why;
    CHECK(sealFor("PRF_SEALED", zoe, {&ann, &ann}, &why).empty() && why == "a reader is named twice", why);
    CHECK(sealFor("PRF_SEALED", zoe, {}, &why).empty(), "no reader");

    // A type without marks: every field is encrypted.
    std::vector<std::vector<uint8_t>> many;
    const std::string values = "[1.5, 2.5, 3.5]";
    for (int i = 1; i <= 200; i++)
        many.push_back(sealFor("RDG_SEALED", recordOf(kReading, "{ EPOCH: \"2026-12-25T00:00:00Z\", NORAD: " + std::to_string(i) + ", NAME: \"SAT-" + std::to_string(i) + "\", VALUES: " + values + ", OK: true, NOTE: \"n\" }", true), {&ann}));
    CHECK_EQ(put(batchOf("RDG_SEALED", many)).status, FLATSQL_OK, "put all-fields records");
    r = ask("SELECT * FROM RDG_SEALED LIMIT 1", {});
    CHECK(r.rows.size() == 1 && r.null(0, "NORAD") && r.null(0, "NAME") && r.null(0, "OK") && r.null(0, "EPOCH"), "every column is NULL");
    const auto t0 = std::chrono::steady_clock::now();
    r = ask("SELECT NAME FROM RDG_SEALED WHERE NORAD=117", {&ann});
    const double ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    CHECK(r.rows.size() == 1 && r.s(0, "NAME") == "SAT-117", r.err);
    report("ms to open one record", ms / 200, "ms");

    // Everything holds after the store is closed and opened again.
    CHECK_EQ(closeEngine(), FLATSQL_OK, "close");
    REQUIRE(openEngine(e.root) == FLATSQL_OK, "reopen");
    REQUIRE(registerType(typeOf(kProfile, "PRF_SEALED", "#PRF", rules)) == FLATSQL_OK, "register again");
    one("NAME='Amy Quill'", {&bob}, 3);
    one("NAME='Amy Quill'", {&ann}, 0);
}
