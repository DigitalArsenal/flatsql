// Immutable format-5 state: codec and folding stay outside the writer/recovery policy.
#ifndef FLATSQL_P4_CHECKPOINT_H
#define FLATSQL_P4_CHECKPOINT_H
#include "internal.h"
#include <functional>
namespace flatsql { namespace p4 {
// One FSGPair (FORMAT.md §3.3): ROWS_BY_SEQ (KEY_HI = rid) and
// ROWS_BY_OBJECT_EPOCH (KEY_HI = okey id, 0 none; KEY_LO = epoch XOR 2^63, 0 none).
struct FsgPairV {
    uint64_t hi=0,lo=0,rid=0,ref=0;
    bool operator<(const FsgPairV& x) const { return hi!=x.hi?hi<x.hi:lo!=x.lo?lo<x.lo:rid<x.rid; }
};
#define FLATSQL_P4_FSG 1
constexpr uint8_t kFsgSeq=5,kFsgObjectEpoch=6,kFsgMaxKind=6;
// An $FMB holds one 40-byte FMBRow per row.
constexpr int64_t kFmbRowBytes=40;
struct CheckpointLatest {
    uint32_t objectKey=0;
    int64_t epoch=INT64_MIN;
    uint64_t rid=0,rowRef=0;
    bool operator==(const CheckpointLatest& x) const { return objectKey==x.objectKey && epoch==x.epoch && rid==x.rid && rowRef==x.rowRef; }
};
struct CheckpointSegment {
    uint64_t offset=0,minSeq=0,maxSeq=0,coversThrough=0,entries=0;
    uint32_t length=0;
    uint8_t kind=0,level=0;
    std::array<uint8_t,32> digest{};
};
struct CheckpointState {
    uint64_t offset=0,end=0,appliedThrough=0,typeSeqHigh=0;
    uint64_t segmentBytes=0,checkpointBytes=0;
    std::string feedRoot,commitsRoot; // derived from this checkpoint, not extra authority
    Counters counters;
    std::map<std::pair<uint8_t,uint32_t>,FmbEntry> dictionary;
    std::map<uint32_t,CheckpointLatest> latest;
    std::map<InstId,InstCount> instances;
    std::map<uint32_t,TokCount> tokens;
    std::set<uint64_t> tombstones;
    std::vector<CheckpointSegment> segments;
    // The highest batch id its dictionary segments name, kept or not: an
    // engine of 3.12.22 or older gives out the next one, so a feed's batch
    // ids must be dense up to it.
    uint32_t batchTop=0;
    // Row-order segments' pairs whose rows were removed since this process
    // saw the segment, by segment offset (in memory only: after a restart
    // the count starts again; a rewrite drops every dead pair it finds).
    std::map<uint64_t,uint64_t> deadPairs;
    // No $FMB sits between APPLIED_THROUGH and this $FCK (a checkpoint
    // prepared off the writer is installed after later rounds).
    bool current=true;
    // Whether this state is the feed's whole state at the stream offset mark.
    bool holdsStateAt(uint64_t mark) const { return end==mark && current; }
};
// A checkpoint prepared from one snapshot at `at` (that snapshot's mark).
// Its new $FSG frames carry provisional offsets: every offset >= at names one
// of them and moves to the install position; older segments keep theirs.
struct CheckpointPlan {
    std::shared_ptr<Stream> stream;            // the generation it read
    std::shared_ptr<CheckpointState> base;     // the checkpoint it extends
    uint64_t at=0,previous=0;                  // the snapshot's mark and last commit
    CheckpointState state;                     // offsets and digests final at install
    std::vector<std::vector<uint64_t>> frames; // new FSG FlatBuffers (aligned), stream order
    std::vector<uint32_t> lengths;
    std::string previousRoot;                  // PREVIOUS_FEED_ROOT_CID
};
// Cached verification of an immutable ROWS_BY_* segment: its PAIRS location
// and the first pair of each page. Eviction permits verification on a later
// load; active readers own the metadata they use.
struct FsgVerified {
    uint64_t base=0, n=0;
    std::vector<FsgPairV> fences;
};
// The checked identity of desc in stream: verified (the hash, the FlatBuffer
// verifier, the header, sorted PAIRS) on its first load in this process.
// fresh is set when this call hashed it.
int32_t checkpointVerifyPairs(Feed*,Stream*,const CheckpointSegment&,std::shared_ptr<const FsgVerified>*,bool* fresh=nullptr);
// Whether ck lists a segment of row-order kind.
bool checkpointHasRowOrders(const CheckpointState& ck,uint8_t kind);
// Whether desc in stream is checked in this process (no read, no hash).
bool checkpointPairsVerified(Feed*,Stream*,const CheckpointSegment&);
// Checks the feed's checkpoint's row-order segments on the checkpoint worker
// (off the readers and the writer); readers use the SQLite index until then.
void fsgVerifySchedule(Feed*);
// The process's row-order verification counters (t_replay).
struct FsgVerifyStats { uint64_t hashed=0, hashedBytes=0, hashNs=0, reused=0; };
FsgVerifyStats fsgVerifyStats();
// A sorted run of pairs: a tail in memory, or a segment's PAIRS read from
// the stream a page (128 pairs) at a time as lookups reach them.
struct FsgPage {
    const FsgPairV* data=nullptr;
    std::shared_ptr<const void> owner;
    int32_t status=FLATSQL_OK;
    explicit operator bool() const { return data!=nullptr; }
    const FsgPairV& operator[](size_t i) const { return data[i]; }
};
struct FsgRun {
    static constexpr size_t kPage=128;
    const FsgPairV* p=nullptr; size_t n=0;
    std::shared_ptr<const void> keep;  // what p points into
    std::shared_ptr<Stream> stream; uint64_t base=0;
    std::weak_ptr<const FsgVerified> verified;
    std::weak_ptr<PageCache> cache;
    std::string cacheKey;
    const FsgPairV* begin() const { return p; }  // a tail run
    const FsgPairV* end() const { return p+n; }
    FsgPairV at(size_t i,int32_t* status) const;
    // Page pg's pairs, or an explicit I/O, corruption, or admission status.
    // Each returned view pins its allocation and stream generation.
    FsgPage page(size_t pg,size_t* count,int ahead=0) const;
    size_t lowerBound(const FsgPairV& key,int32_t* status) const;
};
int32_t checkpointReadPairs(Feed*,const std::shared_ptr<Stream>&,const CheckpointSegment&,FsgRun*);
// The FlatBuffer row orders of a feed (fsg.cpp): its checkpoint's ROWS_BY_*
// segments plus the rows the $FMB chain added after APPLIED_THROUGH, as
// sorted runs. A superset: a removed row's pair may remain (readers check
// each candidate's row).
struct FsgView {
    std::vector<std::shared_ptr<const FsgRun>> runs[2];  // [0] ROWS_BY_SEQ, [1] ROWS_BY_OBJECT_EPOCH
};
// The feed's view with kind (kFsgSeq or kFsgObjectEpoch) ready; null when
// the feed has no checkpoint yet (the caller uses the SQLite index). c is a
// reader connection inside a read transaction (the tail's keys).
std::shared_ptr<const FsgView> fsgView(Feed*,Conn* c,uint8_t kind,int64_t vis);
// The next n distinct seqs after `from` (asc: > from, desc: < from) inside (lo, hi].
int32_t fsgSeqs(const FsgView&,bool desc,int64_t from,int64_t lo,int64_t hi,size_t n,std::vector<int64_t>* out);
// Visit an object's row IDs while holding each page once. False stops the walk.
// Runs may overlap; the consumer deduplicates candidates.
int32_t fsgObject(const FsgView&,uint64_t kk,const std::function<bool(uint64_t)>& visit);
int32_t checkpointFindNewest(Feed*,Stream*,CheckpointState*,bool* found,std::string* err);
// Reads a candidate checkpoint and every listed segment, including its digest.
// Tail-search and commit-chain validation belong to the recovery caller.
int32_t checkpointReadAt(Feed*,Stream*,uint64_t,CheckpointState*,std::string* err);
// Exact row IDs added by metadata after a checkpoint's APPLIED_THROUGH
// (including the $FMBs before the $FCK itself), including moves and retags
// that preserve a sequence below the checkpoint's sequence high.
int32_t checkpointTailRows(Feed*,Stream*,const CheckpointState&,uint64_t previous,std::vector<uint64_t>* rids,
                          uint64_t* rowCount=nullptr,int64_t* lastCommitAt=nullptr,uint64_t stop=UINT64_MAX,uint64_t workspace=0);
// Restore row/idle cadence from already committed tail metadata after open.
int32_t checkpointRestoreCadence(Feed*,Stream*);
// Folds the feed as of mark (previous: its last commit) into a plan, reading
// c's one snapshot and the immutable stream prefix only; old is the state
// it extends (empty with fresh=true: a new generation with full level-zero
// segments). commitsRoot is the commits tree as of mark.
int32_t checkpointPrepare(Feed*,Conn* c,Stream*,uint64_t previous,uint64_t mark,const Counters&,const CheckpointState& old,
                          bool fresh,const std::string& commitsRoot,CheckpointPlan*,std::string* err,bool includeRowOrders=true);
// Appends the plan's segments and its $FCK at *end (the caller owns the
// stream's appends). Writes no sync and publishes nothing.
int32_t checkpointInstall(Feed*,Stream*,CheckpointPlan&,int64_t* end,uint64_t* previous,CheckpointState* state);
// Prepare and install at once. The caller serializes with this feed's
// writer. This writes no sync and does not publish state: retain *state only
// once the surrounding sync succeeds.
int32_t checkpointAppend(Feed*,Conn*,Stream*,const Counters&,int64_t* end,uint64_t* previous,
                         CheckpointState* state,bool fresh,std::string* err);
// Standalone checkpoint on the drained writer (close, export, or an idle
// install's sync); stream and SQLite mark are published together.
int32_t checkpointFeed(Feed*,bool force,std::string* err);
// Off-writer preparation (checkpoint_worker.cpp). Schedule queues a due feed
// for the preparation thread; the feed's appender (its indexer at a round
// boundary, or the drained writer when idle) installs the ready plan, whose
// frames are synced with that round (or alone) and published by its commit.
void checkpointSchedule(Feed*);
int32_t checkpointInstallReady(Feed*);
void checkpointLoop(Engine*);
void checkpointWorkerSignalStop(Engine*);
void checkpointWorkerStop(Engine*);
// Test-only: runs on the preparation thread once its snapshot is taken.
extern std::function<void(Feed*)> checkpointPreparedHook;
bool checkpointDue(const Feed*,bool idle=false);
// The bytes of ck's own frames: the segments it lists and its $FCK.
uint64_t checkpointStateBytes(const CheckpointState&);
// The metadata bytes a feed still needs as of its commit `previous`: the
// genesis, ck's frames, the $FMBs after APPLIED_THROUGH and the $FMBs that
// name a live row. Reads the immutable stream and c (whether a tombstoned rid
// was used again); FLATSQL_E_UNSUPPORTED for a checkpoint without row orders.
int32_t checkpointLiveMetadata(Feed*,Conn* c,Stream*,const CheckpointState& ck,uint64_t previous,uint64_t* live);
} }
#endif
