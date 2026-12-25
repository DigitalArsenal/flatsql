#include "flatsql/sealed_record.h"

#include <flatbuffers/encryption.h>
#include <flatbuffers/flatbuffers.h>
#include <flatbuffers/reflection.h>

#include <algorithm>
#include <cstring>

#include "ENC/main_generated.h"
#include "FET/main_generated.h"

extern "C" {
#include "bearssl.h"
int flatsql_mlkem_keypair_derand(uint8_t pk[1184], uint8_t sk[2400], const uint8_t coins[64]);
int flatsql_mlkem_enc_derand(uint8_t ct[1088], uint8_t ss[32], const uint8_t pk[1184], const uint8_t coins[32]);
int flatsql_mlkem_dec(uint8_t ss[32], const uint8_t ct[1088], const uint8_t sk[2400]);
void flatsql_sha3_256(uint8_t out[32], const uint8_t* in, size_t n);
}

namespace flatsql {
namespace sealed {
namespace {

constexpr char kWrapContext[] = "space-data-network/record/v1";
constexpr size_t kTag = 16, kFooter = 16, kX25519 = 32, kKemCiphertext = 1088, kNonce = 12;
constexpr uint8_t kXwingLabel[6] = {0x5c, 0x2e, 0x2f, 0x2f, 0x5e, 0x5c};

uint32_t rd32(const uint8_t* p) { return uint32_t(p[0]) | uint32_t(p[1]) << 8 | uint32_t(p[2]) << 16 | uint32_t(p[3]) << 24; }
void wr32(uint8_t* p, uint32_t v) { for (int i = 0; i < 4; i++) p[i] = uint8_t(v >> (8 * i)); }
size_t trailerSize(size_t fetLen) { return (fetLen + kTag + kSignatureSize + kFooter + 7) & ~size_t(7); }

template <size_t N>
struct Secret {
    uint8_t b[N];
    ~Secret() { wipe(b, N); }
};

class Sha256 {
public:
    Sha256() { br_sha256_init(&c_); }
    Sha256& add(const void* p, size_t n) { br_sha256_update(&c_, p, n); return *this; }
    void out(uint8_t d[32]) { br_sha256_out(&c_, d); }
private:
    br_sha256_context c_;
};

bool equal(const uint8_t* a, const uint8_t* b, size_t n) {
    uint8_t d = 0;
    for (size_t i = 0; i < n; i++) d |= uint8_t(a[i] ^ b[i]);
    return d == 0;
}

// X25519 (RFC 7748). false: the shared value is zero (a point of low order).
bool x25519(uint8_t out[32], const uint8_t scalar[32], const uint8_t point[32]) {
    std::memcpy(out, point, 32);
    br_ec_c25519_m31.mul(out, 32, scalar, 32, BR_EC_curve25519);
    uint8_t any = 0;
    for (int i = 0; i < 32; i++) any |= out[i];
    return any != 0;
}

void x25519Public(uint8_t out[32], const uint8_t scalar[32]) {
    uint8_t base[32] = {9};
    x25519(out, scalar, base);
}

void combine(uint8_t out[32], const uint8_t mlkem[32], const uint8_t x[32], const uint8_t ephemeral[32], const uint8_t reader[32]) {
    Secret<32 * 4 + sizeof kXwingLabel> in;
    std::memcpy(in.b, mlkem, 32);
    std::memcpy(in.b + 32, x, 32);
    std::memcpy(in.b + 64, ephemeral, 32);
    std::memcpy(in.b + 96, reader, 32);
    std::memcpy(in.b + 128, kXwingLabel, sizeof kXwingLabel);
    flatsql_sha3_256(out, in.b, sizeof in.b);
}

void hkdf(uint8_t out[32], const uint8_t key[32], const void* info, size_t n) {
    br_hkdf_context c;
    br_hkdf_init(&c, &br_sha256_vtable, BR_HKDF_NO_SALT, 0);
    br_hkdf_inject(&c, key, 32);
    br_hkdf_flip(&c);
    br_hkdf_produce(&c, info, n, out, 32);
    wipe(&c, sizeof c);
}

class Gcm {
public:
    Gcm(const uint8_t key[32], const uint8_t nonce[kNonce]) {
        br_aes_ct64_ctr_init(&aes_, key, 32);
        br_gcm_init(&c_, &aes_.vtable, br_ghash_ctmul64);
        br_gcm_reset(&c_, nonce, kNonce);
    }
    ~Gcm() { wipe(&aes_, sizeof aes_); wipe(&c_, sizeof c_); }
    void aad(const void* p, size_t n) { br_gcm_aad_inject(&c_, p, n); }
    void zeros(size_t n) {
        static const uint8_t z[256] = {};
        for (; n; n -= std::min(n, sizeof z)) aad(z, std::min(n, sizeof z));
    }
    void start() { br_gcm_flip(&c_); }
    void run(bool encrypt, uint8_t* p, size_t n) { br_gcm_run(&c_, encrypt ? 1 : 0, p, n); }
    void tag(uint8_t out[kTag]) { br_gcm_get_tag(&c_, out); }
    bool check(const uint8_t tag[kTag]) { return br_gcm_check_tag(&c_, tag) != 0; }
private:
    br_aes_ct64_ctr_keys aes_;
    br_gcm_context c_;
};

// The wrap of a record key: AES-256-GCM, field 1 of FETReader, no reader named.
void wrapAad(Gcm& g) {
    static const uint8_t aad[] = {'s','d','n','-','e','n','c','-','f','i','e','l','d','-','v','1', 0, 0, 1};
    g.aad(aad, sizeof aad);
    g.start();
}

void bufferGcm(Gcm& g, const uint8_t* record, size_t n, const std::vector<Span>& spans, const uint8_t* fet, size_t fetLen) {
    size_t at = 0;
    for (const Span& s : spans) {
        g.aad(record + at, s.offset - at);
        g.zeros(s.length);
        at = size_t(s.offset) + s.length;
    }
    g.aad(record + at, n - at);
    uint8_t d[32];
    Sha256().add(fet, fetLen).out(d);
    g.aad("sdn-record/1", 12);
    g.aad(d, 32);
    g.start();
}

struct RecordKeys { Secret<32> cipher; uint8_t check[32]; };
void recordKeys(const uint8_t key[32], RecordKeys* out) {
    static const char info[] = "flatbuffers-buffer-gcm\0\0\0";   // the literal's own end is the fourth zero byte
    hkdf(out->cipher.b, key, info, 26);
    Sha256().add("sdn-record-key/1", 16).add(key, 32).out(out->check);
}

const uint8_t kZeroNonce[kNonce] = {};

bool readerValid(const FETReader* r) {
    if (!r || !r->HEADER() || !r->WRAPPED_KEY() || r->WRAPPED_KEY()->size() != 32) return false;
    const ENC* h = r->HEADER();
    return h->VERSION() == 1 && h->KEY_EXCHANGE() == KeyExchange_X25519_MLKEM768 &&
           h->SYMMETRIC() == SymmetricAlgo_AES_256_GCM && h->KEY_DERIVATION() == KDF_HKDF_SHA256 &&
           h->EPHEMERAL_PUBLIC_KEY() && h->EPHEMERAL_PUBLIC_KEY()->size() == kX25519 &&
           h->KEM_CIPHERTEXT() && h->KEM_CIPHERTEXT()->size() == kKemCiphertext &&
           h->NONCE_START() && h->NONCE_START()->size() == kNonce &&
           h->AUTH_TAG() && h->AUTH_TAG()->size() == kTag && !h->RECIPIENT_KEY_ID() &&
           h->CONTEXT() && h->CONTEXT()->str() == kWrapContext;
}

// $FET at any address: FlatBuffers wants its own alignment.
const FET* fetAt(const uint8_t* p, size_t n, std::vector<uint64_t>* room) {
    room->resize((n + 7) / 8);
    std::memcpy(room->data(), p, n);
    const uint8_t* at = reinterpret_cast<const uint8_t*>(room->data());
    flatbuffers::Verifier v(at, n, 8, 1000);
    return VerifyFETBuffer(v) ? GetFET(at) : nullptr;
}

bool recordValid(const reflection::Schema& schema, const uint8_t* framed, size_t n) {
    // As TypeConfig::checkFrame: aligned to the record, or to its length.
    return flatbuffers::Verify(schema, *schema.root_table(), framed + 4, n, 64, 1000000) ||
           flatbuffers::VerifySizePrefixed(schema, *schema.root_table(), framed, n + 4, 64, 1000000);
}

const reflection::Schema* schemaOf(const uint8_t* bfbs, size_t n) {
    flatbuffers::Verifier v(bfbs, n, 64, 1000000);
    if (!bfbs || !reflection::VerifySchemaBuffer(v)) return nullptr;
    const auto* s = reflection::GetSchema(bfbs);
    return s->root_table() ? s : nullptr;
}

}  // namespace

void wipe(void* p, size_t n) {
    std::memset(p, 0, n);
    __asm__ __volatile__("" : : "r"(p) : "memory");
}

bool Hidden::covers(const void* at) const {
    const uint8_t* p = static_cast<const uint8_t*>(at);
    if (p < record) return false;
    const size_t off = size_t(p - record);
    auto it = std::upper_bound(spans.begin(), spans.end(), off, [](size_t v, const Span& s) { return v < s.offset; });
    return it != spans.begin() && off - (it - 1)->offset < (it - 1)->length;
}

const char* parse(const uint8_t fid[4], const uint8_t* d, size_t n, Frame* out) {
    if (!d || n < 8 + trailerSize(0) || std::memcmp(d + n - 4, "$FET", 4) != 0) return "no trailer";
    const size_t fetLen = rd32(d + n - 16), sigLen = rd32(d + n - 12), size = rd32(d + n - 8);
    if (sigLen != kSignatureSize || fetLen > n || size != trailerSize(fetLen) || size > n - 8) return "trailer sizes";
    const size_t recordLen = n - size;
    if (std::memcmp(d + 4, fid, 4) != 0 || !sealedType(fid)) return "file identifier";
    out->record = d;
    out->recordLen = recordLen;
    out->fet = d + recordLen;
    out->fetLen = fetLen;
    out->tag = out->fet + fetLen;
    out->signature = out->tag + kTag;
    for (const uint8_t* p = out->signature + kSignatureSize; p < d + n - kFooter; p++)
        if (*p) return "trailer padding";
    std::vector<uint64_t> room;
    const FET* f = fetAt(out->fet, fetLen, &room);
    if (!f) return "$FET";
    if (!f->SIGNER_KEY_ID() || f->SIGNER_KEY_ID()->size() != 32 || !f->KEY_CHECK() || f->KEY_CHECK()->size() != 32) return "$FET keys";
    if (!f->READERS() || f->READERS()->size() == 0 || f->READERS()->size() > kMaxReaders) return "$FET readers";
    for (const auto* r : *f->READERS()) if (!readerValid(r)) return "$FET reader";
    std::memcpy(out->signer, f->SIGNER_KEY_ID()->data(), 32);
    out->readers = f->READERS()->size();
    out->hidden.record = d;
    out->hidden.spans.clear();
    uint64_t end = 8;   // the root offset and the identifier are never encrypted
    if (f->SPANS()) for (const FETSpan* s : *f->SPANS()) {
        if (s->LENGTH() == 0 || s->OFFSET() < end || uint64_t(s->OFFSET()) + s->LENGTH() > recordLen) return "$FET spans";
        end = uint64_t(s->OFFSET()) + s->LENGTH();
        out->hidden.spans.push_back({s->OFFSET(), s->LENGTH()});
    }
    return nullptr;
}

std::string signedMessage(const Frame& f) {
    std::string m = "sdn-sealed-record/1";
    uint8_t d[32];
    Sha256().add(f.record, size_t(f.signature - f.record)).out(d);
    m.append(reinterpret_cast<const char*>(d), 32);
    return m;
}

struct ReaderKeys::Impl {
    struct Key { uint8_t x[32], xPublic[32], mlkem[2400]; };
    std::vector<Key> keys;
    ~Impl() { clear(); }
    void clear() { for (Key& k : keys) wipe(&k, sizeof k); keys.clear(); }
};
ReaderKeys::ReaderKeys() : impl_(new Impl()) {}
ReaderKeys::~ReaderKeys() = default;
bool ReaderKeys::empty() const { return impl_->keys.empty(); }
bool ReaderKeys::set(const uint8_t* keys, size_t bytes) {
    impl_->clear();
    if (bytes % kReaderKeySize || bytes / kReaderKeySize > kMaxReaderKeys || (bytes && !keys)) return false;
    impl_->keys.reserve(bytes / kReaderKeySize);   // never moved: a move would leave a copy behind
    for (size_t i = 0; i < bytes; i += kReaderKeySize) {
        impl_->keys.emplace_back();
        Impl::Key& k = impl_->keys.back();
        std::memcpy(k.x, keys + i, 32);
        x25519Public(k.xPublic, k.x);
        uint8_t pk[1184];
        if (flatsql_mlkem_keypair_derand(pk, k.mlkem, keys + i + 32) != 0) { impl_->clear(); return false; }
    }
    return true;
}

bool open(const Frame& f, const ReaderKeys& keys, const uint8_t* bfbs, size_t bfbsLen, std::vector<uint8_t>* plain) {
    std::vector<uint64_t> room;
    const FET* fet = fetAt(f.fet, f.fetLen, &room);
    const reflection::Schema* schema = schemaOf(bfbs, bfbsLen);
    if (!fet || !schema) return false;
    for (const FETReader* r : *fet->READERS()) {
        const ENC* h = r->HEADER();
        for (const auto& k : keys.impl().keys) {
            Secret<32> ssK, ssX, shared, wrap, key;
            if (!x25519(ssX.b, k.x, h->EPHEMERAL_PUBLIC_KEY()->data())) continue;
            if (flatsql_mlkem_dec(ssK.b, h->KEM_CIPHERTEXT()->data(), k.mlkem) != 0) continue;
            combine(shared.b, ssK.b, ssX.b, h->EPHEMERAL_PUBLIC_KEY()->data(), k.xPublic);
            hkdf(wrap.b, shared.b, kWrapContext, sizeof kWrapContext - 1);
            std::memcpy(key.b, r->WRAPPED_KEY()->data(), 32);
            {
                Gcm g(wrap.b, h->NONCE_START()->data());
                wrapAad(g);
                g.run(false, key.b, 32);
                if (!g.check(h->AUTH_TAG()->data())) continue;
            }
            RecordKeys rk;
            recordKeys(key.b, &rk);
            if (!equal(rk.check, fet->KEY_CHECK()->data(), 32)) return false;
            std::vector<uint8_t> framed(4 + f.recordLen);
            wr32(framed.data(), uint32_t(f.recordLen));
            std::memcpy(framed.data() + 4, f.record, f.recordLen);
            Gcm g(rk.cipher.b, kZeroNonce);
            bufferGcm(g, f.record, f.recordLen, f.hidden.spans, f.fet, f.fetLen);
            for (const Span& s : f.hidden.spans) g.run(false, framed.data() + 4 + s.offset, s.length);
            framed[4 + 4] = '$';
            // The writer chose the spans, so what they hide may be offsets:
            // the opened record is checked like any record that arrives.
            if (!g.check(f.tag) || !recordValid(*schema, framed.data(), f.recordLen)) {
                wipe(framed.data(), framed.size());
                return false;
            }
            plain->swap(framed);
            return true;
        }
    }
    return false;
}

const char* seal(const uint8_t* record, size_t n, const uint8_t* bfbs, size_t bfbsLen,
                 const uint8_t* readers, size_t readerBytes, const uint8_t signer[32],
                 const uint8_t* random, size_t randomBytes,
                 std::vector<uint8_t>* frame, size_t* signatureAt) {
    const reflection::Schema* schema = schemaOf(bfbs, bfbsLen);
    if (!schema) return "schema";
    if (!record || n < 8 || n > (size_t(128) << 20) || record[4] != '$' || !schema->file_ident() ||
        schema->file_ident()->size() != 4 || std::memcmp(record + 4, schema->file_ident()->c_str(), 4) != 0)
        return "not a plain record of this type";
    const size_t count = readerBytes / kReaderPublicKeySize;
    if (!readers || readerBytes % kReaderPublicKeySize || count == 0 || count > kMaxReaders) return "1 to 64 readers are needed";
    if (!random || randomBytes != kRandomRecordKey + count * kRandomPerReader) return "random bytes";
    for (size_t i = 0; i < count; i++)
        for (size_t j = 0; j < i; j++)
            if (!std::memcmp(readers + i * kReaderPublicKeySize, readers + j * kReaderPublicKeySize, kReaderPublicKeySize)) return "a reader is named twice";

    std::vector<uint8_t> out(4 + n);
    wr32(out.data(), uint32_t(n));
    std::memcpy(out.data() + 4, record, n);
    struct WipeOnExit { std::vector<uint8_t>& v; bool done = false; ~WipeOnExit() { if (!done) wipe(v.data(), v.size()); } } guard{out};
    if (!recordValid(*schema, out.data(), n)) return "invalid record";

    bool marked = false;
    for (const auto* f : *schema->root_table()->fields())
        marked |= f->attributes() && f->attributes()->LookupByKey("encrypted");
    std::vector<std::pair<uint32_t, uint32_t>> found;
    if (!flatbuffers::GetEncryptedSpans(record, n, bfbs, bfbsLen, &found, !marked).ok()) return "this record cannot be encrypted";
    std::vector<Span> spans;
    for (const auto& s : found) {
        if (s.second == 0) continue;
        if (!spans.empty() && spans.back().offset + spans.back().length == s.first) spans.back().length += s.second;
        else spans.push_back({s.first, s.second});
    }

    RecordKeys rk;
    recordKeys(random, &rk);
    flatbuffers::FlatBufferBuilder b(2048 + count * 1400);
    b.ForceDefaults(true);
    std::vector<flatbuffers::Offset<FETReader>> list;
    for (size_t i = 0; i < count; i++) {
        const uint8_t* pub = readers + i * kReaderPublicKeySize;
        const uint8_t* rnd = random + kRandomRecordKey + i * kRandomPerReader;
        uint8_t ct[kKemCiphertext], ephemeral[32], wrapped[32], tag[kTag];
        Secret<32> ssK, ssX, shared, wrap;
        if (flatsql_mlkem_enc_derand(ct, ssK.b, pub + 32, rnd) != 0 || !x25519(ssX.b, rnd + 32, pub)) return "a reader's key is not valid";
        x25519Public(ephemeral, rnd + 32);
        combine(shared.b, ssK.b, ssX.b, ephemeral, pub);
        hkdf(wrap.b, shared.b, kWrapContext, sizeof kWrapContext - 1);
        std::memcpy(wrapped, random, 32);
        Gcm g(wrap.b, rnd + 64);
        wrapAad(g);
        g.run(true, wrapped, 32);
        g.tag(tag);
        const auto eph = b.CreateVector(ephemeral, 32);
        const auto nonce = b.CreateVector(rnd + 64, kNonce);
        const auto context = b.CreateSharedString(kWrapContext);
        const auto kem = b.CreateVector(ct, kKemCiphertext);
        const auto auth = b.CreateVector(tag, kTag);
        ENCBuilder e(b);
        e.add_VERSION(1);
        e.add_KEY_EXCHANGE(KeyExchange_X25519_MLKEM768);
        e.add_SYMMETRIC(SymmetricAlgo_AES_256_GCM);
        e.add_KEY_DERIVATION(KDF_HKDF_SHA256);
        e.add_EPHEMERAL_PUBLIC_KEY(eph);
        e.add_NONCE_START(nonce);
        e.add_CONTEXT(context);
        e.add_KEM_CIPHERTEXT(kem);
        e.add_AUTH_TAG(auth);
        const auto header = e.Finish();
        const auto body = b.CreateVector(wrapped, 32);
        FETReaderBuilder rb(b);
        rb.add_HEADER(header);
        rb.add_WRAPPED_KEY(body);
        list.push_back(rb.Finish());
    }
    std::vector<FETSpan> rows;
    for (const Span& s : spans) rows.push_back(FETSpan(s.offset, s.length));
    const auto readersAt = b.CreateVector(list);
    const auto check = b.CreateVector(rk.check, 32);
    const auto who = b.CreateVector(signer, 32);
    const auto runs = b.CreateVectorOfStructs(rows);
    FETBuilder fb(b);
    fb.add_SPANS(runs);
    fb.add_SIGNER_KEY_ID(who);
    fb.add_KEY_CHECK(check);
    fb.add_READERS(readersAt);
    FinishFETBuffer(b, fb.Finish());

    const size_t fetLen = b.GetSize(), trailer = trailerSize(fetLen);
    out[4 + 4] = '#';
    Gcm g(rk.cipher.b, kZeroNonce);
    bufferGcm(g, out.data() + 4, n, spans, b.GetBufferPointer(), fetLen);
    for (const Span& s : spans) g.run(true, out.data() + 4 + s.offset, s.length);
    out.resize(4 + n + trailer, 0);
    uint8_t* t = out.data() + 4 + n;
    std::memcpy(t, b.GetBufferPointer(), fetLen);
    g.tag(t + fetLen);
    uint8_t* foot = out.data() + out.size() - kFooter;
    wr32(foot, uint32_t(fetLen));
    wr32(foot + 4, uint32_t(kSignatureSize));
    wr32(foot + 8, uint32_t(trailer));
    std::memcpy(foot + 12, "$FET", 4);
    wr32(out.data(), uint32_t(n + trailer));
    *signatureAt = 4 + n + fetLen + kTag;
    guard.done = true;
    frame->swap(out);
    return nullptr;
}

}  // namespace sealed
}  // namespace flatsql
