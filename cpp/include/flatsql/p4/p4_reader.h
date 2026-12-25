#ifndef FLATSQL_P4_READER_H
#define FLATSQL_P4_READER_H
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif
typedef struct P4Engine P4Engine;
typedef struct P4Lane P4Lane;
typedef struct P4Cursor P4Cursor;

enum { FLATSQL_ORDER_SEQ_ASC = 1, FLATSQL_ORDER_SEQ_DESC = 2, FLATSQL_ORDER_W_DESC = 3, FLATSQL_ORDER_CID = 4,
       /* SCAN over the mailbox only (C-39; p4_cursor_open refuses them): format 1's two-part pages, the
        * tagged records (feed files) in the order with the offset, then, without a lane filter, the
        * untagged (local) records from the start. NEWEST: delivery time desc, CID asc; local ts desc,
        * CID asc. RECENT: delivery time desc, seq desc; local seq desc. In NEWEST and RECENT a tagged
        * record's tag is the instance it is ordered by, its newest matching one (C-41 N9).
        * W_ASC: w asc, CID asc. */
       FLATSQL_ORDER_NEWEST = 5, FLATSQL_ORDER_RECENT = 6, FLATSQL_ORDER_W_ASC = 7 };
enum { FLATSQL_F_EPOCH = 1, FLATSQL_F_TS = 2, FLATSQL_F_W = 3, FLATSQL_F_EPOCH_DAY = 4,
       FLATSQL_F_COL0 = 10, FLATSQL_F_COL1 = 11, FLATSQL_F_COL2 = 12, FLATSQL_F_COL3 = 13 };
enum { FLATSQL_OP_EQ = 1, FLATSQL_OP_NE, FLATSQL_OP_LT, FLATSQL_OP_LE, FLATSQL_OP_GT, FLATSQL_OP_GE, FLATSQL_OP_BETWEEN, FLATSQL_OP_LIKE,
       FLATSQL_OP_IN, FLATSQL_OP_NOTNULL };
#define FLATSQL_SLOT_RAW 1u
#define FLATSQL_SLOT_SANDBOX 2u
/* Op 30 only. The request starts with u32 key bytes, u32 0 and that many bytes
 * of reader keys (96 each, sealed_record.h); the $QRP follows. The engine wipes
 * the keys in the slot when the statement ends. */
#define FLATSQL_SLOT_KEYED 4u

typedef struct P4Value { uint8_t type; int64_t i; double d; const uint8_t* s; uint32_t n; } P4Value; /* RB1 cell type 0..4 */
typedef struct P4Pred { uint8_t field, op; uint16_t nvals; const P4Value* vals; } P4Pred;
typedef struct P4LaneFilter { const char *provider, *source, *batch, *contentKeyId, *producerPeer, *producerPubkey; } P4LaneFilter; /* NULL = any */
typedef struct P4ScanSpec {
    const char* type;            /* required */
    P4LaneFilter lane;
    const uint8_t* cid;          /* 36-byte binary CID, or NULL */
    const char* peer;            /* NULL = any */
    const char* producer;        /* NULL = any */
    int64_t seqAfter;            /* exclusive; 0 = none */
    int64_t seqThrough;          /* inclusive; 0 = none; always clamped to visible-through */
    const P4Pred* preds; uint32_t nPreds;
    const char* search;          /* FTS5 match; NULL = none */
    uint8_t order;               /* FLATSQL_ORDER_* */
    uint8_t hydrate;
    uint8_t noTags;              /* 1: the caller reads no row's tag (P4Row.tag may be NULL) */
    uint8_t part;                /* 0 every file; 2 the type's local file only; 3 the local file plus the feed files the
                                    lane filter selects ("<TYPE>@local": format 1's "local" partition, C-43 B2) */
    uint64_t limit, offset;      /* 0 = none */
    uint64_t bound;              /* A18 newest-N seqs OF THE TYPE, applied before every other filter incl. lane (v2, C-17); 0 = none */
} P4ScanSpec;
typedef struct P4Tag { const char *provider, *source, *sourceUrl, *batch, *contentKeyId, *producerPeer, *producerPubkey; int64_t at; } P4Tag;
typedef struct P4Row {
    int64_t seq, ts, epoch;
    uint8_t hasEpoch;
    uint8_t keyType;             /* 0 none, 1 int, 3 text */
    uint8_t rsv[6];
    int64_t keyInt; const uint8_t* keyText; uint32_t keyTextLen;
    const char* cid;             /* base32 text, NUL-terminated */
    const char* producer; const char* peer;
    const uint8_t* sig; uint32_t sigLen;
    const uint8_t* data; uint32_t dataLen;   /* NULL unless hydrate */
    int64_t len;
    const P4Tag* tag;            /* matched tag (§3.6), or NULL */
} P4Row;                         /* every pointer valid until the next p4_cursor_next or p4_cursor_close */
typedef struct P4TypeInfo { const char* name; const uint8_t* bfbs; uint32_t bfbsLen; uint8_t fid[4];
                            uint64_t a18Bound; uint8_t epochProfile; uint8_t fullText;
                            const char* rules; uint32_t rulesLen; } P4TypeInfo;   /* rules: tag-4 text, verbatim (v2, C-16) */

int32_t   p4_cursor_open(P4Lane* lane, const P4ScanSpec* spec, P4Cursor** out);  /* FLATSQL_OK or status */
/* Parse a canonical raw sha256 CID; returns 1 on success, 0 otherwise. */
int32_t   p4_cid_parse(const char* text, uint32_t length, uint8_t out[36]);
int32_t   p4_cursor_next(P4Cursor* c, P4Row* row);   /* 1 row, 0 end, < 0 status (FLATSQL_E_BUDGET, FLATSQL_E_CANCELLED, ...) */
void      p4_cursor_close(P4Cursor* c);
/* Every stored copy/tag of one CID; no record hydration. Callback pointers
 * last only for the callback. Used by the unified SQL provenance relation. */
typedef int32_t (*P4ProvenanceVisitor)(void* context, const P4Row* row);
int32_t p4_record_provenance(P4Lane* lane, const char* type, const char* cid,
                             P4ProvenanceVisitor visitor, void* context);
int32_t   p4_lane_check(P4Lane* lane);               /* FLATSQL_OK, FLATSQL_E_CANCELLED or FLATSQL_E_BUDGET (progress handler) */
int32_t   p4_emit(P4Lane* lane, const uint8_t* bytes, uint32_t n);   /* append to the slot's ring; may wait for space;
                                                                       FLATSQL_OK, FLATSQL_E_CANCELLED, FLATSQL_E_BUDGET (result bytes) */
P4Engine* p4_lane_engine(P4Lane* lane);
void*     p4_lane_sql_state(P4Lane* lane);
void      p4_lane_set_sql_state(P4Lane* lane, void* state);
int32_t   p4_types(P4Lane* lane, const P4TypeInfo** out, uint32_t* n);   /* registered types; valid until the lane's next call */
int32_t   p4_sources(P4Lane* lane, const char* type, const char* const** out, uint32_t* n); /* sources with >= 1 live tag */
int32_t   p4_feed_sources(P4Lane* lane, const char* type, const char* const** out, uint32_t* n); /* the sources of every feed
                                                               the type has, records or none (relation names, C-43 B3) */
int64_t   p4_visible_through(P4Engine* e, const char* type);
int32_t   p4_report_hidden_once(P4Lane* lane, const char* type);
/* The epoch the type's rules read in a record behind its length: 1, or 0 for none. */
int32_t   p4_record_epoch(P4Lane* lane, const char* type, const uint8_t* frame, uint32_t n, int64_t* seconds);
int64_t   p4_type_rows(P4Lane* lane, const char* type);   /* the type's records (copies once, as a scan returns
                                                               them); -1 for an unknown type */
uint64_t  p4_lane_heap_cap(P4Lane* lane);            /* v2, C-18: slot sandbox heap cap (tag 48, else default) */
void      p4_lane_counters(P4Lane* lane, uint64_t* rowsExamined, uint64_t* bytesRead); /* v2, C-18: this op's cursor totals */
void      p4_lane_set_error(P4Lane* lane, const char* msg, uint32_t n);  /* v3, C-19: the running slot's err (§3.4), truncated to 255 bytes */
void      p4_lane_set_rows(P4Lane* lane, uint64_t rows);                 /* v8, C-29: the op's result rows (slot rowsOut, RB1E.rows) */
#ifdef __cplusplus
}
#endif
#endif
