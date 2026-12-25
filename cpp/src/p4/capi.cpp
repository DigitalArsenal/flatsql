// Store format 4: the instance C ABI (CONTRACT §3.3). One engine per instance.
// Control calls (init, start, layout, activate, stop, alloc, free) come from
// the host's exec thread and are never concurrent with each other;
// register_type, set_quota and stats may run while service threads run.
// Errors are return values: no C++ exception crosses this boundary.
#include <cstdlib>

#include "flatsql/flatsql.h"
#include "internal.h"
#include "flatsql/sealed_record.h"

namespace {
P4Engine* gEngine = nullptr;
std::string gLastError;
}  // namespace

namespace flatsql {
namespace p4 {
// For native tests (the in-process mailbox client).
P4Engine* currentEngine() { return gEngine; }
const std::string& lastError() { return gLastError; }
}  // namespace p4
}  // namespace flatsql

extern "C" {

FLATSQL_EXPORT("flatsql_capabilities") int32_t flatsql_capabilities(void) { return 1 | 2; }  // unlimited relations; opens a layout-3 store (and lowers it)

int32_t p4_cid_parse(const char* text,uint32_t length,uint8_t out[36]) {
    out[0]=1; out[1]=0x55; out[2]=0x12; out[3]=0x20;
    return flatsql::p4::cidDigestFromText(text,length,out+4)?1:0;
}

FLATSQL_EXPORT("flatsql_init") int32_t flatsql_init(const uint8_t* cfg, int32_t cfgLen) {
    if (gEngine) {
        if (gEngine->stopping.load(std::memory_order_acquire) && !gEngine->stopDone.load(std::memory_order_acquire))
            return FLATSQL_E_BUSY;  // fence new open while a prior stop is still completing
        if (gEngine->started && !gEngine->stopping.load(std::memory_order_acquire))
            return FLATSQL_E_ARG;  // one engine per instance
        if (!gEngine->stopDone.load(std::memory_order_acquire)) {
            flatsql::p4::engineStop(gEngine, 0);
            if (!gEngine->stopDone.load(std::memory_order_acquire)) return FLATSQL_E_BUSY;
        }
        delete gEngine;
        gEngine = nullptr;
    }
    if (!cfg || cfgLen <= 0) return FLATSQL_E_ARG;
    P4Engine* e = new (std::nothrow) P4Engine();
    if (!e) return FLATSQL_E_NOMEM;
    gLastError.clear();
    const int32_t rc = flatsql::p4::engineInit(e, cfg, size_t(cfgLen), &gLastError);
    if (rc != FLATSQL_OK) {
        flatsql::p4::engineStop(e, 0);
        delete e;
        return rc;
    }
    gEngine = e;
    return FLATSQL_OK;
}

FLATSQL_EXPORT("flatsql_start") int32_t flatsql_start(void) {
    if (!gEngine || gEngine->stopping.load(std::memory_order_acquire)) return FLATSQL_E_STOPPED;
    return flatsql::p4::startThreads(gEngine);
}

FLATSQL_EXPORT("flatsql_layout") int32_t flatsql_layout(FlatSQLLayout* out) {
    if (!gEngine || !out) return FLATSQL_E_ARG;
    flatsql::p4::mailboxLayout(gEngine, out);
    return int32_t(sizeof(FlatSQLLayout));
}

FLATSQL_EXPORT("flatsql_wake") int32_t flatsql_wake(uint32_t* addr, int32_t n) {
    if (!addr) return 0;
#if defined(__wasm__)
    return __builtin_wasm_memory_atomic_notify(reinterpret_cast<int*>(addr), n < 0 ? 0xffffffffu : uint32_t(n));
#else
    flatsql::ps::wakeU32(reinterpret_cast<std::atomic<uint32_t>*>(addr), n);
    return 0;
#endif
}

FLATSQL_EXPORT("flatsql_register_type") int32_t flatsql_register_type(const uint8_t* spec, int32_t specLen) {
    if (!gEngine || gEngine->stopping.load(std::memory_order_acquire)) return FLATSQL_E_STOPPED;
    if (!spec || specLen <= 0) return FLATSQL_E_ARG;
    std::string err;
    const int32_t rc = flatsql::p4::engineRegisterType(gEngine, spec, size_t(specLen), &err);
    if (rc != FLATSQL_OK) gLastError = err;
    return rc;
}

FLATSQL_EXPORT("flatsql_validate_type") int32_t flatsql_validate_type(const uint8_t* spec, int32_t specLen) {
    if (!gEngine || gEngine->stopping.load(std::memory_order_acquire)) return FLATSQL_E_STOPPED;
    if (!spec || specLen <= 0) return FLATSQL_E_ARG;
    std::string err;
    const int32_t rc = flatsql::p4::engineRegisterType(gEngine, spec, size_t(specLen), &err, true);
    if (rc != FLATSQL_OK) gLastError = err;
    return rc;
}

FLATSQL_EXPORT("flatsql_set_quota") int32_t flatsql_set_quota(double bytes) {
    if (!gEngine || gEngine->stopping.load(std::memory_order_acquire)) return FLATSQL_E_STOPPED;
    if (!(bytes >= 0)) return FLATSQL_E_ARG;
    gEngine->quota.store(uint64_t(bytes));
    if (bytes == 0) {
        std::lock_guard<std::mutex> g(gEngine->typesMu);
        for (auto& t : gEngine->types) {
            std::lock_guard<std::mutex> tg(t->mu);
            t->overQuota = false;
        }
    }
    gEngine->kickMaintenance();
    return FLATSQL_OK;
}

FLATSQL_EXPORT("flatsql_activate") int32_t flatsql_activate(void) {
    if (!gEngine || gEngine->stopping.load(std::memory_order_acquire)) return FLATSQL_E_STOPPED;
    gLastError.clear();
    return flatsql::p4::engineActivate(gEngine, &gLastError);
}

FLATSQL_EXPORT("flatsql_stats") int32_t flatsql_stats(uint8_t* out, int32_t cap) {
    if (!gEngine || !out || cap < 0) return FLATSQL_E_ARG;
    return flatsql::p4::engineStats(gEngine, out, cap);
}

FLATSQL_EXPORT("flatsql_stop") int32_t flatsql_stop(double deadlineMs) {
    if (!(deadlineMs >= 0)) return FLATSQL_E_ARG;
    if (!gEngine) return FLATSQL_OK;
    return flatsql::p4::engineStop(gEngine, deadlineMs);
}

FLATSQL_EXPORT("flatsql_alloc") void* flatsql_alloc(int32_t n) {
    return n > 0 ? std::malloc(size_t(n)) : nullptr;
}

FLATSQL_EXPORT("flatsql_free") void flatsql_free(void* p) { std::free(p); }

FLATSQL_EXPORT("flatsql_sealed_record") int32_t flatsql_sealed_record(
    int32_t op, uint8_t* input, int32_t size, uint8_t** output, uint32_t* outLen) {
    using namespace flatsql::p4;
    namespace sealed = flatsql::sealed;
    if (!output || !outLen || !input || size < 0) return FLATSQL_E_ARG;
    *output = nullptr;
    *outLen = 0;
    if (!gEngine || gEngine->stopping.load(std::memory_order_acquire)) return FLATSQL_E_STOPPED;
    std::vector<uint8_t> out;
    const auto finish = [&](int32_t status) {
        auto* bytes = static_cast<uint8_t*>(std::malloc(out.size() ? out.size() : 1));
        if (bytes && !out.empty()) std::memcpy(bytes, out.data(), out.size());
        if (op == FLATSQL_SEALED_OPEN && !out.empty()) sealed::wipe(out.data(), out.size());
        if (!bytes) return int32_t(FLATSQL_E_NOMEM);
        *output = bytes;
        *outLen = uint32_t(out.size());
        return status;
    };
    const auto refuse = [&](const char* why) {
        out.clear();
        tlvPut(out, 9, why, uint32_t(std::strlen(why)));
        return finish(FLATSQL_E_ARG);
    };
    std::vector<Tlv> tags;
    std::string name;
    if (!tlvParse(input, size_t(size), &tags) || !tlvText(tags, 1, &name)) return refuse("malformed request");
    std::shared_ptr<const Spec> spec;
    if (Type* t = gEngine->findType(name)) spec = t->spec();
    if (!spec || !sealed::sealedType(spec->tc.fid())) return refuse("not a registered type of encrypted records");
    const std::vector<uint8_t>& bfbs = spec->tc.bfbs();
    const Tlv* record = tlvFind(tags, 2);
    const Tlv* keys = tlvFind(tags, 3);
    struct InputKeys {   // the reader's keys do not outlive the call
        uint8_t* at;
        size_t n;
        ~InputKeys() { if (n) sealed::wipe(at, n); }
    } inputKeys{keys ? input + (keys->v - input) : nullptr, keys && op == FLATSQL_SEALED_OPEN ? keys->n : 0};
    if (!record) return refuse("no record");
    if (op == FLATSQL_SEALED_SEAL) {
        const Tlv* signer = tlvFind(tags, 4);
        const Tlv* random = tlvFind(tags, 5);
        if (!keys || !signer || signer->n != 32 || !random) return refuse("readers, signer and random bytes are needed");
        const uint8_t plain[4] = {'$', spec->tc.fid()[1], spec->tc.fid()[2], spec->tc.fid()[3]};
        const size_t skip = flatsql::recordRootOffset(record->v, record->n, plain);
        std::vector<uint8_t> frame;
        size_t signatureAt = 0;
        const char* why = sealed::seal(record->v + skip, record->n - skip, bfbs.data(), bfbs.size(), keys->v, keys->n,
                                       signer->v, random->v, random->n, &frame, &signatureAt);
        if (why) return refuse(why);
        const int32_t valid = spec->tc.checkFrame(frame.data(), frame.size());
        if (valid) return refuse(valid == FLATSQL_REJ_FRAME_SIZE ? "record too large" : "sealed record does not verify");
        sealed::Frame f;
        if (sealed::parse(spec->tc.fid(), frame.data() + 4, frame.size() - 4, &f)) return FLATSQL_E_INTERNAL;
        const std::string message = sealed::signedMessage(f);
        uint8_t at[4];
        st32(at, uint32_t(signatureAt));
        tlvPut(out, 2, frame.data(), uint32_t(frame.size()));
        tlvPut(out, 6, at, 4);
        tlvPut(out, 7, message.data(), uint32_t(message.size()));
        return finish(FLATSQL_OK);
    }
    if (op != FLATSQL_SEALED_OPEN && op != FLATSQL_SEALED_INSPECT) return refuse("unknown operation");
    if (record->n < 12 || spec->tc.checkFrame(record->v, record->n)) return refuse("not a valid encrypted record");
    sealed::Frame f;
    if (sealed::parse(spec->tc.fid(), record->v + 4, record->n - 4, &f)) return refuse("not a valid encrypted record");
    if (op == FLATSQL_SEALED_INSPECT) {
        const std::string message = sealed::signedMessage(f);
        uint8_t n[4], at[4];
        st32(n, f.readers);
        st32(at, uint32_t(f.signature - record->v));
        tlvPut(out, 4, f.signer, 32);
        tlvPut(out, 5, n, 4);
        tlvPut(out, 6, at, 4);
        tlvPut(out, 7, message.data(), uint32_t(message.size()));
        return finish(FLATSQL_OK);
    }
    sealed::ReaderKeys reader;
    if (!keys || !keys->n || !reader.set(keys->v, keys->n)) return refuse("reader keys");
    std::vector<uint8_t> plain;
    if (!sealed::open(f, reader, bfbs.data(), bfbs.size(), &plain)) return 0;
    tlvPut(out, 2, plain.data(), uint32_t(plain.size()));
    sealed::wipe(plain.data(), plain.size());
    return finish(1);
}

FLATSQL_EXPORT("flatsql_record_request") int32_t flatsql_record_request(
    int32_t opcode, const uint8_t* frames, int32_t size, const uint8_t* metadata, int32_t metadataSize, uint8_t** output, uint32_t* outLen) {
    using namespace flatsql::p4;
    if (!gEngine || gEngine->stopping.load(std::memory_order_acquire)) return FLATSQL_E_STOPPED;
    if (opcode != FLATSQL_OPC_PUT && opcode != FLATSQL_OPC_DELETE) return FLATSQL_E_ARG;
    if (!frames || size < 12 || metadataSize < 0 || (!metadata && metadataSize) || !output || !outLen) return FLATSQL_E_ARG;
    *output = nullptr;
    *outLen = 0;
    if (uint32_t(size) > gEngine->cfg.writeReqBytes) return FLATSQL_E_BUDGET;
    std::vector<Tlv> tags;
    if (!tlvParse(metadata, size_t(metadataSize), &tags)) return FLATSQL_E_ARG;
    std::string name;
    if (!tlvText(tags, 1, &name) || name.empty()) return FLATSQL_E_ARG;
    int64_t at = nowSec();
    bool bad = false;
    uint64_t timestamp;
    if (tlvU64(tags, 54, &timestamp, &bad)) at = int64_t(timestamp);
    if (bad) return FLATSQL_E_ARG;
    std::vector<uint8_t> request;
    const Tlv* signatures = tlvFind(tags, 55);
    size_t sigAt = 4;
    if (signatures && (signatures->n < 4 || opcode != FLATSQL_OPC_PUT)) return FLATSQL_E_ARG;
    for (const auto& tag : tags) {
        if (tag.tag == 55) continue;
        if (tag.tag != 1 && tag.tag != 50 && tag.tag != 51 && tag.tag != 54) return FLATSQL_E_ARG;
        tlvPut(request, tag.tag, tag.v, tag.n);
    }
    uint8_t time[8]; st64(time, uint64_t(at));
    if (!tlvFind(tags, 54)) tlvPut(request, 54, time, sizeof time);
    std::vector<uint8_t> records(4, 0);
    uint32_t count = 0;
    for (size_t offset = 0; offset < size_t(size); ++count) {
        if (size_t(size) - offset < 4) return FLATSQL_E_ARG;
        const size_t n = ld32(frames + offset);
        if (n < 8 || n > size_t(size) - offset - 4) return FLATSQL_E_ARG;
        uint8_t cid[36] = {1, 0x55, 0x12, 0x20};
        flatsql::ps::sha256(frames + offset + 4, n, cid + 4);
        if (opcode == FLATSQL_OPC_DELETE) {
            records.insert(records.end(), cid, cid + sizeof cid);
        } else {
            uint16_t sigLen = 0;
            const uint8_t* sig = nullptr;
            if (signatures) {
                if (sigAt > signatures->n || signatures->n - sigAt < 2) return FLATSQL_E_ARG;
                sigLen = ld16(signatures->v + sigAt); sigAt += 2;
                if (sigLen > signatures->n - sigAt) return FLATSQL_E_ARG;
                sig = signatures->v + sigAt; sigAt += sigLen;
            }
            const size_t start = records.size();
            if (request.size() + start + n + sigLen + 64 > gEngine->cfg.writeReqBytes) return FLATSQL_E_BUDGET;
            records.resize(start + 52 + n + 4 + 2 + sigLen, 0);
            uint8_t* out = records.data() + start;
            std::memcpy(out + 4, cid, sizeof cid);
            st64(out + 40, uint64_t(at));
            st32(out + 48, uint32_t(n + 4));
            std::memcpy(out + 52, frames + offset, n + 4);
            st16(out + 56 + n, sigLen);
            if (sigLen) std::memcpy(out + 58 + n, sig, sigLen);
        }
        offset += n + 4;
    }
    if (signatures && (sigAt != signatures->n || ld32(signatures->v) != count)) return FLATSQL_E_ARG;
    st32(records.data(), count);
    tlvPut(request, opcode == FLATSQL_OPC_PUT ? 53 : 40, records.data(), uint32_t(records.size()));
    if (request.size() > gEngine->cfg.writeReqBytes) return FLATSQL_E_BUDGET;
    auto* bytes = static_cast<uint8_t*>(std::malloc(request.size()));
    if (!bytes) return FLATSQL_E_NOMEM;
    std::memcpy(bytes, request.data(), request.size());
    *outLen = uint32_t(request.size());
    *output = bytes;
    return FLATSQL_OK;
}

}  // extern "C"
