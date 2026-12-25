// Encrypted records (SDS $FET). An encrypted $EPM is a record of the type with
// file identifier "#EPM": the FlatBuffer with ciphertext in some of its bytes,
// then a trailer that says which bytes, who can open them and who wrote it.
// The SDS file schema/FET/main.fbs is the format; this is its only
// implementation, used by the node and by browsers.
//
// The host supplies all random bytes and does the ML-DSA-65 signing and
// checking. Reader keys stay in memory for one call or one statement.
#ifndef FLATSQL_SEALED_RECORD_H
#define FLATSQL_SEALED_RECORD_H

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace flatsql {
namespace sealed {

constexpr size_t kReaderPublicKeySize = 1216;  // X25519 (32) | ML-KEM-768 (1184)
constexpr size_t kReaderKeySize = 96;          // X25519 (32) | ML-KEM-768 seed (64)
constexpr size_t kMaxReaders = 64;
constexpr size_t kMaxReaderKeys = 16;          // of one statement
constexpr size_t kSignatureSize = 3309;        // ML-DSA-65
constexpr size_t kRandomRecordKey = 32;
constexpr size_t kRandomPerReader = 76;        // ML-KEM coins (32) | X25519 key (32) | nonce (12)

inline bool sealedType(const uint8_t fid[4]) { return fid[0] == '#'; }

struct Span { uint32_t offset, length; };

// The encrypted bytes of one record in memory.
struct Hidden {
    const uint8_t* record = nullptr;
    std::vector<Span> spans;   // in order, not empty, not overlapping
    bool covers(const void* at) const;
};

// A frame's parts; pointers into the payload it was read from.
struct Frame {
    const uint8_t* record = nullptr;
    size_t recordLen = 0;
    const uint8_t* fet = nullptr;
    size_t fetLen = 0;
    const uint8_t* tag = nullptr;
    const uint8_t* signature = nullptr;
    Hidden hidden;
    uint8_t signer[32];
    uint32_t readers = 0;
};

// Reads the payload (record and trailer, without the frame's length) of a
// record with file identifier `fid`. nullptr, or why it is refused.
const char* parse(const uint8_t fid[4], const uint8_t* payload, size_t n, Frame* out);
// The bytes the writer signs with ML-DSA-65 (empty context).
std::string signedMessage(const Frame& f);

// Reader keys, expanded; wiped when dropped.
class ReaderKeys {
public:
    ReaderKeys();
    ~ReaderKeys();
    ReaderKeys(const ReaderKeys&) = delete;
    ReaderKeys& operator=(const ReaderKeys&) = delete;
    // `n` keys of kReaderKeySize bytes. false: a wrong count or a bad key.
    bool set(const uint8_t* keys, size_t bytes);
    bool empty() const;
    struct Impl;
    const Impl& impl() const { return *impl_; }
private:
    std::unique_ptr<Impl> impl_;
};

// The plain record ("$EPM") behind its length, when one of the keys opens the
// frame and the result is a valid record of the schema. false: it stays closed.
bool open(const Frame& f, const ReaderKeys& keys, const uint8_t* bfbs, size_t bfbsLen, std::vector<uint8_t>* plain);

// Encrypts a plain record ("$EPM", without a size prefix) for `readers`
// (kReaderPublicKeySize bytes each). `random` holds kRandomRecordKey bytes and
// kRandomPerReader for every reader. The result is the whole frame, length
// included, with a zero signature at *signatureAt. nullptr, or why not.
const char* seal(const uint8_t* record, size_t n, const uint8_t* bfbs, size_t bfbsLen,
                 const uint8_t* readers, size_t readerBytes, const uint8_t signer[32],
                 const uint8_t* random, size_t randomBytes,
                 std::vector<uint8_t>* frame, size_t* signatureAt);

void wipe(void* p, size_t n);

}  // namespace sealed
}  // namespace flatsql

#endif
