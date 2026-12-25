# Changelog

## 3.12.29

- Encrypted records (stack issue 829). A record of any type can be stored
  encrypted for 1 to 64 readers, in the format of SDS `$FET`: X25519 with
  ML-KEM-768, AES-256-GCM and an ML-DSA-65 signature. Such a record is of a type
  of its own (`EPM_SEALED`, file identifier `#EPM`), beside the type in the clear.
- `query(request, {readerKeys})` reads, filters, sorts and searches the records
  encrypted for one of the keys as if they were in the clear. Without a key their
  encrypted fields are NULL. Nothing decrypted is stored or indexed.
- New: `sealRecord`, `openRecord` and `inspectRecord`; natively
  `flatsql_sealed_record` and the request flag `FLATSQL_SLOT_KEYED`.
- Text search covers fields marked `(encrypted)` of records in the clear.
- The store format is unchanged. SDS 1.384.0, FlatBuffers `ef8c5551`.

## 3.12.28

- `FlatSQL.close()` waits for a slow shutdown (stack issue 3729). It asked
  `flatsql_stop` once with 5 s; since 3.12.27 a stop that takes longer answers
  busy (-6) while it goes on, so `close()` rejected with "FlatSQL status -6"
  and ended the workers in the middle of the final checkpoints. It now asks
  again until the shutdown has ended, for 30 s at most, and then rejects with
  status -6 and a text that says so.
- The engine and the store format are unchanged.

## 3.12.27

- `flatsql_stop(deadlineMs)` now accounts for every worker-thread join (`slowThread`,
  `ckThread`, writers, indexers, lanes) and every final serial feed and database
  checkpoint (`checkpointFeed`, `SQLITE_CHECKPOINT_TRUNCATE` on writer, type-index,
  and FTS connections, plus file/stream closes) (stack issue 2418).
  - For a started engine, once all other worker threads have quiesced, the existing
    maintenance thread runs final durable checkpoints and closes off the caller
    thread (spawning no new thread). A positive `deadlineMs` returns `FLATSQL_E_BUSY`
    (-6) promptly at the deadline even while a host `flatsql_io_sync` call is in
    progress; remaining shutdown continues off-thread and retrying `flatsql_stop`
    completes cleanly.
  - `deadlineMs == 0` waits without a deadline; negative or `NaN` returns
    `FLATSQL_E_ARG` (-1). An incomplete shutdown is never labeled `FLATSQL_OK`.
  - While a stop has not completed, `flatsql_init` returns `FLATSQL_E_BUSY` (fencing
    a new open on the instance) and mutating control calls return `FLATSQL_E_STOPPED`.
- Rebuilt the reproducible Linux `wasm/flatsql.wasm` and docs demo assets.
- The store format is unchanged.

## 3.12.26

- A compaction's memory grows with a feed's objects, no longer with its rows
  (stack issue 3020). Its new checkpoint chose each object's latest row with
  one sorted query over the whole feed, and SQLite keeps every row it sorts
  in memory in this build (`SQLITE_TEMP_STORE=3`). A feed of tens of millions
  of rows therefore failed every compaction with out of memory at the hard
  heap limit, after the whole rewrite. One pass over the rows now keeps each
  object's winner so far. The same rows win: the newest epoch, then the
  lowest CID, then the lowest row id.
- A failed compaction names the step that failed and why (issue 34), for
  example `compact <path>: checkpoint: out of memory` or `compact <path>: the
  row inventory holds N rows, the feed counts M`. It said only
  `compact <path>` before.
- The store format is unchanged.

## 3.12.25

- A store this release writes opens in 3.12.22 and older again, so a node can
  go back to an earlier release (stack issue 1378). 3.12.23 and 3.12.24 broke
  that; do not use them.
  - A batch whose last record goes keeps its row and id as a placeholder,
    with no name, instead of leaving gaps in the feed's batch ids. The engine
    keeps no placeholder in memory, so its memory stays as small as in
    3.12.23. A checkpoint names only the live batches and the highest id.
  - A store of 3.12.24 (layout 3) is filled when it opens and lowered to
    layout 1 or 2. A store of 3.12.23 (gaps, layout 1 or 2) is filled when it
    opens.
  - Each placeholder costs a small row in the feed's table and an entry in a
    rewritten stream, so these still grow with every batch a feed ever
    stored, as they did up to 3.12.22, only smaller.

## 3.12.24

- A store opened by this release moves to store layout 3 and cannot go back
  to 3.12.23 or older (stack issue 1378).
  - 3.12.23 removes unused batches from a feed. Engines of 3.12.22 or older
    then report that feed as corrupt, and nothing in the store told them to
    stay away: the note below that the store format is unchanged was wrong in
    that respect. Do not use 3.12.23.
  - STORE is raised to layout 3 before the first feed opens, so an older
    engine refuses the store instead.
  - `flatsql_capabilities()` bit 1 advertises layout 3. Unlimited relations
    are a flag in STORE from now on; their behavior is unchanged.

## 3.12.23

- A batch leaves a feed's dictionary when its last record goes (stack issue
  1378). Until now every batch a feed ever stored stayed in its table, in the
  engine's memory and in every checkpoint. Twelve production feeds of about
  1,060 live rows held 2.96 million batches, in an engine that kept reaching
  its 4 GiB.
  - Checkpoints and their merges leave the gone batches out, and so does a
    rebuild from the stream.
  - A file of an older version is cleaned when it opens.
  - A batch id is not given out again. The same batch stored again later
    gets a new dictionary entry. The store format is unchanged.

## 3.12.22

- Idle maintenance leaves the full-text cache unopened for an unused type
  with an empty registry of feeds and no cache to recover (stack issue 2420).
  Its type registration remains durable and an empty search is ready.
  The first write makes the type eligible for indexing. Explicit catch-up,
  rebuild and recovery still open the index. The store format is unchanged.

## 3.12.21

- A segment too large to merge no longer stops the merging of its level
  (stack issue 2034). A level's row-order segments merged oldest four first or
  not at all, so once the oldest was above the bound on a merge (1/8 of the
  live rows) the rest piled up for good. Every idle checkpoint then added
  segments and listed all of them again: two production feeds of 3.2 GB of
  records grew to 31 and 34 GB.
  - A checkpoint now merges the first four neighbors in seq order that fit
    the bound, then the next four, on either side of a segment it skips. No
    merge reaches across one (FORMAT.md section 6).
  - One checkpoint makes at most 256 such merges of 262,144 pairs per kind,
    so a backlog drains over several checkpoints.
- Dead metadata counts towards a compaction: replaced segments, older
  checkpoints and the `$FMB`s of removed rows. Until now only record frames
  counted, so a feed whose growth was all metadata was never compacted.
  - A feed is now also due when more than half of its whole stream, and at
    least 1 MiB, is dead. The rule for record frames is unchanged.
  - Live metadata is measured and never counts. It can outweigh small
    records and a compaction keeps it, so counting it would compact such a
    feed again and again.
- A compaction that fails (a full disk) is tried again after ten minutes, not
  on every maintenance tick, and it is logged.
- Compaction waits for a checkpoint that is being prepared, instead of holding
  the type's writes until that checkpoint has read the old generation.
- A feed's DAG cache of a generation that was unlinked is dropped with it.
- **On upgrade,** a feed that is mostly dead metadata is compacted soon after
  it opens. The type's writes wait for the whole rewrite, and the old file stays
  until 30 seconds after it: the disk needs room for a second copy of the live
  data.
- The store format is unchanged (5). 3.12.20 opens, reads and appends to a
  store this version wrote, merged and compacted.
- New native test `t_checkpoint_backlog`, added to the CI list. A feed gets
  one segment above the bound, then one record per idle checkpoint.
  - At most 4 segments of level 0 and 66 listed in all. On 3.12.20: 401 and
    834 after 400 checkpoints, and no end to it.
  - The engine compacts the stream from 4.0 to 1.9 MB by itself, once. On
    3.12.20 it reached 2.9 GB for 1.7 MB of records, not compacted.
- The WASM artifact changes: sha256
  `c23b67977eebb7a1cc50c37b0bfd2b6c7268e377c050b0391724b629a6cd0ab4`,
  3,874,729 bytes.

## 3.12.20

- A lane's list of dropped blocks spills to a scratch file, as its frames
  and live rows have since 3.12.18 (stack issue 818). The DAG cache gains one
  drop per removed record (a delete, a supersede, a quota eviction, a new
  version of an object) and keeps it for the generation. Each drop was a
  `std::string` CID with its unit and generation, about 88 bytes of heap. So
  a lane heavy in removals grew the list without bound and could end the
  engine through it.
  - A drop is now a fixed 48-byte entry (binary CID, generation, unit) in the
    same 65,536-entry blocks, written to
    `<root>/dagcache/<stream>.<generation>.drops`.
  - A build keeps the eight most recently used blocks and, between builds,
    only the append block. `DROPS` reads the list block by block.
  - A block that cannot be read back drops the cache (`FLATSQL_E_IO`), as
    for frames and rows. The 64-bit offset check covers drop block 1,366,
    the first past 4 GiB.
- New native test `t_dag_drops_spill`, added to the CI list. It stores
  210,000 records in one feed, deletes them all in one call, and reads the
  feed's `DROPS`.
  - The answer names every deleted record (210,023 drops).
  - The drops scratch file holds 3 full blocks (9,437,184 bytes) while the
    cache lives.
  - On 3.12.19 the answer is the same and there is no such file.
- `t_dag_roots` (pinned `DROPS` hash) and its prefix-collide build pass
  unchanged.
- The WASM artifact changes: sha256
  `28e6ea27d41116c860d309acf9eaa07f77017c460280720d22187c1fc31f29fc`,
  3,851,191 bytes.

## 3.12.19

- `flatsql_stats` appends one entry, `kStQuotaRecords` (index 43): the
  records quota eviction removed. It is bumped where both passes evict
  (`quotaWork`), so it covers the engine's own once-a-second pass after
  `flatsql_set_quota` and explicit `QUOTA_GC` calls alike (stack issue 1400).
  Until now neither pass counted anything (`kStQuotaFiles` is always 0), so a
  node could not say how many records its first-in, first-out quota evicted.
- New native test `t_quota_evictions_counted`, added to the CI list. It stores
  4,000 records in arrival order, then a `QUOTA_GC` evicts part of the store
  and the engine's own pass evicts more under a quota of half that bound.
  After each, the counter equals the records no longer held, and QUOTA_GC's
  `records_dropped`. On 3.12.18 the counter stays at 0 (1,296 and 2,954
  records gone in the control run).
- The WASM artifact changes: sha256
  `1481b878abdae6b095e266d31fa5d5f751fe471f345dc579bb12a6c44dffbadc`,
  3,840,449 bytes.

## 3.12.18

- A feed's DAG cache keeps its two per-record arrays (a 24-byte frame and a
  16-byte live row per stored record) mostly in scratch files instead of in
  linear memory. Full 65,536-element blocks are written under
  `<root>/dagcache/` and read back on use; while a build works each array keeps
  its eight most recently used blocks, and between builds only its append block.
  Eviction happens only at points that hold no reference into the arrays
  (between frames, rows, removals and units). A block that cannot be written
  stays in memory; one that cannot be read back drops the cache, which the next
  build replays from the stream. The files hold nothing the stream does not:
  they are truncated when a cache starts and unlinked when it is dropped.
- Measured on a 43 GB store (stack issue 1366): an 18.9-million-record feed's
  cache held 757 MB of heap; spilled, the engine's heap after that feed's build
  was 1.13 GB instead of 1.85 GB, and the feed's checkpoint appended the same
  bytes as before.
- A scratch block's file offset is computed in 64 bits. `size_t` is 32 bits
  on wasm32, so the first version of this change wrapped past 4 GiB (frames
  at block 2,731, about 179 million records; rows at block 4,096) and would
  have written those blocks over block 0. Two compile-time checks hold the
  offsets of those first blocks past 4 GiB on every target.
- The WASM artifact changes: sha256
  `e29fb643c9e00974d183d89c1480e654f8c436e426c29742ca1e10a7abcef8d9`,
  3,840,417 bytes.

## 3.12.17

- SUPERSEDE no longer leaves its batch-id lists in the writer's statement
  cache (stack issue 1554).
  - SUPERSEDE lists every batch id in the feed's dictionary except the kept
    one, and the dictionary keeps the ids of batches already superseded. So
    the text was new, and longer, on every call, and the writer's cache of
    64 texts kept the latest of them.
  - Measured on the engine, a listed id costs about 80 bytes of prepared
    statement. The catalog builder supersedes its attempt feeds on every
    run. Those feeds hold one row each but 17,000 to 87,000 batch ids, so
    each kept statement was about 1.4 to 7 MB.
  - The builder's SQLite heap rose 170 to 330 MiB an hour until idle readers
    began to close at 1,536 MiB, and it needed a restart every 4 to 8 hours.
  - The two texts now run once and are finalized (`Conn::once`). The SQL and
    the result of a supersede are unchanged.
- New native test `t_supersede_keeps_no_one_off_statement`, added to the CI
  list. It runs 300 rounds of a put then a supersede (count, then apply) on
  one feed, each round superseding the previous round's single row.
  - No writer keeps a `WHERE b IN (...)` text.
  - Each supersede still counts and deletes exactly that one row.
  - On 3.12.16 the test fails: the writer's cache is full (64 texts).
- The WASM artifact changes: sha256
  `b8140d2c92163ffa7df29e5cf278d3075d51d41e948632861ebd38ba0a926b07`,
  3,820,100 bytes.

## 3.12.16

- The JavaScript API has no default row bound. `registerSchema` used to bound
  every type to its newest 400,000 records when the caller named no `maxRows`,
  so a store that took more records stopped showing its oldest ones to SQL
  without any error (stack issue 1355: a console place store loaded with a
  school list lost every city, airport and space site from its queries).
  Now every stored record is visible unless the caller states a newest-N
  retention policy on purpose with `retainNewest: N`. `maxRows` is refused
  with a TypeError naming `retainNewest`. A registration without
  `retainNewest` checks the unlimited-relation capability first and promotes
  the store to layout 2 (3.12.12), so an existing bounded registration becomes
  unlimited the next time it is registered; a type registered unlimited cannot
  be registered bounded again.
- The engine's own bound for a native host that sends neither tag 13 nor a
  positive tag 10 is unchanged (10,000); the JavaScript API never sends that.
- The unified E2E stores 400,002 distinct records with no policy and finds all
  of them, the oldest by CID, again after a reopen; a type with
  `retainNewest: 100` shows 100 of 150.
- The WASM artifact is unchanged.

## 3.12.15

- An allocation the engine cannot make no longer aborts it for work that can
  wait. The wasm build counts every C++ allocation (`operator new`), and with
  SQLite's own counter that gives a heap gauge against the linear-memory
  ceiling (`src/p4/heap_gauge.h`). The steps whose memory grows with the store
  check it as they go: a feed's DAG cache build (about 40 bytes per live
  record) and a checkpoint's tail walk and row-order pairs. When fewer than
  384 MiB would be left they stop, keep nothing, and answer `FLATSQL_E_BUDGET`;
  the checkpoint is tried again ten minutes later and says so on stderr.
- The linear-memory ceiling is 4 GiB (65,536 pages), the wasm32 maximum, up
  from 2 GiB. One value in `cmake/flatsql_p4_wasm.cmake` sets the linker's
  `--max-memory` and the gauge. Hosts that grant less keep working and are not
  guarded.
- An allocation that does fail first prints its size, the linear memory, both
  heaps and the step and feed it was in.
- Found on a 43 GB store (stack issue 1347): its DAG caches held 1.7 GB, and the
  checkpoint of an 18.9-million-row feed then failed an allocation at 2 GiB,
  aborting the engine every 30 seconds.

## 3.12.14

- The file-size pass (the T/ files' sizes for SUMMARY 4) and the quota pass
  run only when the store's files have changed since the previous pass
  (`Engine::fileWork`: writes, deletes, supersedes, stream syncs, index merges,
  WAL checkpoints, rebuilds, unlinked generations, full-text rows), and at least
  once a minute regardless. A new quota also starts a quota pass. Each pass opens
  every type's files, about 600 opens in a store of 300 types.
- The one-second spacing between passes now counts from the end of the previous
  pass. In 3.12.13 it counted from the start, so a pass that took more than a
  second ran again at once. That happens in a background-priority process with
  throttled I/O, such as a launchd agent with `ProcessType` Background.
- Result: on such an agent, an idle SDN node on 3.12.13 used about twice the CPU
  of 3.12.12 (40 % of a core against 20 %). 3.12.12 ran the passes every tenth
  tick (stack issue 987).

## 3.12.13

- An idle engine sleeps instead of polling. An idle writer or lane waits on its
  doorbell with a one-second safety timeout (was 50 ms): every new call rings
  it. An indexer with no staged rows waits for a unit or the stop with no
  timeout (was 250 ms). The maintenance and slow loops tick every 100 ms while
  the engine works or holds staged rows and every 2 s once it has been still
  for 2 s; file sizes and the quota run at most once a second, as before. On a
  WasmEdge node an idle engine's share of a core fell from 7.9 % to 4.6 %
  (stack issue 987).

## 3.12.12

- A type registered with type-spec tag 13 (`maxRows: 0` in JavaScript) has an
  unlimited SQL relation: every stored record is visible to SQL, COUNT(*) and
  raw output, not only the newest N. `flatsql_capabilities()` bit 0 advertises
  it. The first unlimited registration promotes the store to layout 2 (stream
  format 5 unchanged); an engine of 3.12.11 or older refuses a store at layout
  2. See `docs/UNLIMITED-RELATIONS.md`.
- Add explicit unlimited SQL relations with a recoverable layout-2 guard and
  type-spec replacement; preserve the historical meaning of a zero bound.
- Bound row-order pages and verification workspace, retain pinned generations,
  and distinguish cache admission from statement budgets.
- Isolate ingest-only schemas and count whole relations from live metadata.
- A promotion whose STORE overwrite fails puts the layout-1 marker back and
  withdraws its intent, so a registration that returned an error never takes
  effect at the next open; withdrawn intents are removed durably (parent
  directory synced), also for a rejected type-spec replacement.
- Config tag 52 (`rowCacheBytes`) sets the shared row-order page cache budget
  (default 32 MiB); a statement whose pages cannot be admitted fails with
  `FLATSQL_E_CACHE_BUDGET` (-15), never a short result.
- Includes 3.12.11 (the DAG cache in blocks of 24-byte frames).
- The WASM artifact is rebuilt (`scripts/build-wasm.sh`).

## 3.12.11

- A feed of more than 8,388,608 records no longer ends the engine with
  `bad_alloc` (`RuntimeError: unreachable` in `flatsql::p4::build` under
  `feedDagCommitRootHeld`, on the checkpoint thread). The feed's DAG cache
  kept every record frame in one doubling vector of 56-byte entries: growing
  it past 8,388,608 frames asked for one 939,524,096-byte block of the 2 GiB
  heap while it still held the 469,762,048-byte array it replaced, and two
  feeds of 9.6 and 12.1 million records could not both hold their caches.
- A frame in the cache is now 24 bytes: its offset, length, reference count
  and the first 8 bytes of its digest. The full digest is read back from the
  frame's FMB in the stream when a unit node, a closure or a drop needs its
  CID; a frame's unit is found from the units' first frames. Frames and live
  rows are held in blocks of 65,536 entries, so growing them never moves
  them and never needs one block the size of the whole array. The first
  block grows as a vector does, so a small feed holds only what it uses.
- Measured on a store of an OMM feed of 9,611,180 records and an MPE feed of
  12,112,720 records over 33,000 objects (the engine's operator-new bytes):
  3.12.10 failed at 8,323,252 frames of the first feed holding 636,388,684
  bytes; this build holds 914,035,944 bytes for both feeds together.
- Every commits root is unchanged: a store whose checkpoints 3.12.10 wrote
  replays to the same `COMMITS_ROOT_CID` in each of its FCK frames.
- A reopened engine reads each unit's digests back from the stream when it
  first builds a feed's DAG. On a store of 605,980 records, from an empty
  cache: the commits root takes 455-463 ms (3.12.10: 303-315 ms), RANGES
  1,017-1,058 ms (855-906 ms), DROPS 510-529 ms (360-374 ms).
- A failed stream read while the DAG cache folds a round drops that
  generation's cache, and the next build replays the stream from its start.
  The fold changes the cache before it reads a removed frame's digest, so
  keeping the cache after such a failure left it half-folded: the next build
  folded the round again, and after a DELETE round it answered OK with a
  commits root other than the one a build from an empty cache gives.
- `t_dag_roots` (in `scripts/ci-e2e.sh`) pins a feed's commits root,
  FEED_ROOT, RANGES and DROPS to the values 3.12.10 computes, with distinct
  digest prefixes and with every prefix equal (`flatsql_p4_collide_test`);
  `t_dag_round_read_fault` fails a read in the middle of a round.
- The WASM artifact is rebuilt (`scripts/build-wasm.sh --linux`).

## 3.12.10

- The engine no longer aborts when its host cannot give it a thread.
  `flatsql_start` created its threads with `std::thread`, and in the WASM
  build, which has no exceptions, a thread that could not be created ended
  the whole instance with `RuntimeError: unreachable`. Now every thread is
  created first and waits; only when all of them exist do they run. If one
  cannot be created, the others exit before doing anything, and
  `flatsql_start` returns `FLATSQL_E_BUSY` (-6): nothing was started, the
  engine is as it was before the call, and `flatsql_start` may be called
  again or `flatsql_stop` called as for an engine that never started.
- `open()` turns that status into an error instead of a fault of the host. In
  Node it is a `FlatSQLError` with status -6 ("FlatSQL could not create its
  engine threads"). In a browser it is the `FlatSQLThreadPoolError` that a
  short thread pool already gives.
- The browser test also covers a thread worker that loads and then fails while
  it starts: `open()` rejects within a second, without a second attempt.
- The WASM artifact is rebuilt (`scripts/build-wasm.sh --linux`).

## 3.12.9

- A browser no longer aborts the engine when its threads are slow to start.
  In a browser each engine thread runs on a worker that has to be ready before
  the engine starts. The workers had 1.5 seconds to get ready; on a busy
  machine some did not, the engine started anyway, and the thread that had no
  worker ended the engine with `RuntimeError: unreachable` in
  `flatsql::p4::startThreads` (the WASM build has no exceptions). A thread
  worker's script that is slow to download is enough: on a fresh page every
  worker waits for that one download. Now the browser runtime reads from the
  configured engine how many threads it starts (two per writer, one per
  reader, and five more) and starts the engine only when every thread has its
  worker. The wait ends as soon as all are ready (under 0.1 s once the worker
  script is loaded). Workers that are merely slow get 4 seconds, and one
  more attempt with fresh workers; a worker that cannot load or fails ends
  the wait at once. New `open()`
  options `threadArmingMs` and `threadAttempts` set the two. If the browser
  does not provide the workers, `open()` rejects with an error named
  `FlatSQLThreadPoolError` that says how many threads were needed, how many
  workers were ready and why; the WASM engine is not started. That error
  comes within a second when a worker fails, and after 8 seconds at most when
  workers never answer.
- The browser and Node runtime adapters are bundled from
  space-data-module-sdk 0.10.4 (was 0.8.24).
- The WASM artifact is 3.12.8's, unchanged.

## 3.12.8

The docs site's copy of the engine is the release's engine. 3.12.7 was tagged
but not published: its release check found the docs copy of the engine stale.

## 3.12.7

- A feed of more than about a million distinct object keys keeps every record
  over a stop and a start. Stream frames were verified with FlatBuffers'
  default limit of 1,000,000 tables, and a checkpoint's dictionary segment is
  one table per key, so a larger segment was refused: the checkpoint at stop
  failed with status -4, and the next open replayed the stream and cut it at
  the refused segment, losing every record after it. Frames are now verified
  with a table limit sized to the frame (a table takes at least 4 bytes),
  never below the default. A store written by an earlier version still holds
  those records in its stream and keeps them when this version opens it.

## 3.12.6

- Full-text search finds records that were stored with their FlatBuffer size
  prefix. Such a record was stored and projected correctly, but its text was
  never indexed: the storage frame puts its own length in front of the record,
  and the search extractor took that length for the record's prefix and looked
  for the file identifier four bytes too early. Search and projection now
  share one detection of the two record forms. Stored bytes, content
  addresses and the store format are unchanged, and a record without a prefix
  is indexed exactly as before.
- A full-text index built by an older engine repairs itself. Each index now
  records which extractor built it and how far. The first time this engine
  opens a store it indexes every full-text type again, once, in the
  background, whether or not anything searches; later opens index nothing
  again. The repair commits in pages of 4,096 records and, after a close or a
  crash, continues from where it stopped. On a made-up store of 1,000,000
  records it ran at about 267,000 records a second (the schedule before this
  release: about 118,000).
- What an embedder sees:
  - After the upgrade, each full-text type reports "building" in `SUMMARY`
    and answers a search with BUSY (-6) until its repair is done. A search is
    never answered from a partly built index.
  - `REBUILD` with mask 4 works whenever it is called. Called right after
    open it used to return OK and do nothing. It now returns OK as soon as the
    index is reset and goes on in the background; the type reports "building"
    until it is done. A second call while a rebuild is running keeps the
    progress; a call during a partial repair rebuilds the whole index.
  - Clearing an index and resetting its progress is one transaction. A crash
    can no longer leave an empty index that reports itself complete.
  - Searches no longer wait behind index maintenance, and searches on one type
    no longer wait for each other. A search that spans a rebuild answers BUSY;
    discard any pages already read.
  - `SUMMARY` reports "ready" while an index is only catching up with newly
    written records, as before. One difference: when catch-up cannot make
    progress (the index file's disk is full, for example) `SUMMARY` still
    says "ready" while searches answer BUSY; earlier releases said "building".
  - If a 3.12.5 or older engine only added to an index after this engine
    built it, the part it added is repaired at the next open. If the older
    engine rebuilt the index, call `REBUILD` once on this engine.

## 3.12.5

- Fix an occasional crash when a database opens under Node: "guest thread N
  trapped: RuntimeError: memory access out of bounds" in
  `__wasi_thread_start_C`. Right after the engine starts, the Node host grows
  its shared memory once, from 32 MiB to about 510 MiB, while its 16 worker
  threads are still starting. A worker that was still receiving the memory
  when it grew could go on seeing the old 32 MiB size for good, and the first
  engine thread it ran crashed on its first write above that. Each worker now
  rechecks the memory's size (`memory.grow(0)`) before it runs an engine
  thread. The race is in every 3.12 release on Node (about 1 in 200 runs of
  the packaged-install test on GitHub's Linux runners, more on a runner's
  first run); 3.12.4's engine changes play no part. The browser host is not
  affected. `flatsql.wasm` and the store format are unchanged.
- 3.12.4 was tagged but never published to npm: its release run hit this
  crash. 3.12.5 is the first npm release with 3.12.4's changes (spread rowid
  lookups, SQLite's math functions).

## 3.12.4

- Answer rowid lookups spread over a large type. SQLite opens one reader
  cursor per value of `_rowid IN (...)` (and of an OR of `_rowid =` terms),
  and each cursor's A18 window cut walked the type's seqs from its rowid down
  to the bound N, below the range it reads, counting every seq walked as a
  row examined. Sixteen rowids spread over 150,000 records walked over
  1,000,000 seqs and failed with "reader cursor failed" (the sandbox's
  rows-examined cap); seven near the newest end did too. The cut now stops at
  the range's floor, which never moves it, so the rows answered are the same.
  The cut still runs one query in each feed file of the type (of the source,
  through `"<TYPE>@<source>"`) on every lookup, and each query now counts one
  row examined, found or not: a lookup examines one row per feed file, plus
  two for the record it finds. On a type of one feed file that is 3 rows, so
  10,000 spread rowids in one statement examine 30,000 rows and answer in
  about 0.1 s; on a type of 64 feed files it is 66, so about 15,000 lookups
  fit under the sandbox's cap of 1,000,000. A cursor that reads no file (a
  rowid past the newest, a type without records) counts one row; those
  lookups were free before. A sandboxed statement of more lookups than its
  type's feed files allow under the cap now fails with `FLATSQL_E_BUDGET`
  ("reader cursor failed"), even where 3.12.3 answered it (for example many
  lookups of low rowids on a type of many feed files); split such IN lists.
  The rows a statement returns do not change. The store format is unchanged.
- Build SQLite with its math functions (`SQLITE_ENABLE_MATH_FUNCTIONS`):
  `pow`, `sqrt`, `sin`, `atan2`, `ln`, `log10`, `exp`, `pi`, `degrees`, ...
  answered "no such function" before.


## 3.12.3

- Add an explicit offline conversion mode for a private copy of a complete
  format-4 store. The real 3.7.2 reader loads the source, the engine writes
  format-5 metadata, and a stream-only index replay must preserve every
  record, provenance dictionary, identity and historical counter before
  activation. The caller must supply its complete feed-index inventory;
  normal opens still reject format 4.
- Stream compaction rows through an indexed SQLite snapshot and emit
  bounded checkpoint row-order runs that respect recovery frame limits.
- Read checkpoint DAG metadata one frame at a time and release each offline
  conversion feed’s derived DAG cache before replaying its index.
- Reopen unused registered schemas whose index and stream directory are
  both absent, including schemas retained by conversion.
- Make the pinned WASM link independent of an optional host wasm-opt binary.


## 3.12.2

- Keep a statement a caller is still stepping when a connection's SQL
  statement cache is full. The cache used to finalize an arbitrary entry,
  often the statement just handed out, which compaction (appendConsolidated)
  and checkpointAppend still held: with one SUPERSEDE per object the engine
  stepped freed memory and corrupted the shared heap (wasm traps). A full
  cache now evicts the least recently handed-out statement that is not being
  stepped, and grows by one when all are. The store format is unchanged.


## 3.12.0

- Unify the public API and native ABI around one persistent WASI threads engine.
- Accept binary reflection schemas and FlatBuffer record streams; use canonical
  SDS QRP for typed SQL requests and result pages and SDS GJN for geometry.
- Remove alternate engines and package entry points, in-engine JSON/GeoJSON/WKT
  conversion, SQLite JSON, and obsolete generated artifacts. Conversion is a
  separate program, such as flatc-wasm.
- Add the binary streaming CLI, bundled generic Node/browser hosts, and a browser
  GJN demo using the identical shipped WASM bytes.
- Correct convex polygon boolean results; explicitly reject unsupported polygon
  operands. Define collection, hole, altitude and derived-geometry semantics.
- Persist an empty type registry before publishing registration, so empty schemas
  reopen correctly on hosts without directory enumeration.
- Gate releases on the installed tarball API/CLI, short native persistence and
  compaction E2Es, artifact integrity and reproducible WASI builds. No unit suites.


## 3.11.1

- Preserve positional writes in the Node filesystem adapter on Linux by
  creating files without append mode; the real persistence E2E covers ingest,
  teardown, reopen, and index rebuild.
- Replace multi-hour push CI with short real-engine E2Es on Linux and macOS,
  including binary persistence and compaction during reads. Publish check
  timings and logs; keep randomized stress campaigns outside the push gate.
- Install the pinned SDS schema dependency before CMake configures native and
  WASM CI builds.
- Use explicit 64-bit bounds when recovery combines SQLite sequence values
  with engine counters, fixing Linux compilation.
- Check the current format-5 refusal message in the old-store rejection E2E.
- Keep crash-verifier metadata and row offsets in one read snapshot and hold
  its stream generation through compaction. A real-store E2E forces compaction
  during verification without weakening the existing durability checks.
- Measure idle reader memory after stopping background writes and warming the
  settled store, retaining the existing growth limit and checking cache budgets
  during the idle rounds as well as ingest.
- Show live main-branch CI status and the current published npm version on the
  website.

## 3.11.0

Store format 5, item 5: FlatBuffer index segments answer two read paths
(`cpp/src/p4/FORMAT.md` §3.3, §6, §7, §12).
- Checkpoints write the row orders `ROWS_BY_SEQ` and (types with an object
  key) `ROWS_BY_OBJECT_EPOCH` as `$FSG` segments of sorted `FSGPair`s. The seq
  walk (explorer paging, the retention SCAN, the whole-lane scan) and the
  object-key path (`NORAD_CAT_ID =`) now read segments plus the in-memory tail
  since the newest checkpoint. The `w` range, delivery time, copy ts and CID
  paths stay on SQLite; latest-per-object stays on the `LATEST` segments.
- Basis, per path: the replay E2E, gate fixture (1 GB WXF sea feed, 3 seed
  days of OMM), 5 interleaved repetitions, against 3.10.1's SQLite paths, each
  build on its own fixture from the same input, native and WasmEdge AOT, equal
  answer hashes. Ratios SQLite / FSG (medians): explorer cold 0.91x native,
  0.95x AOT, warm 1.06x / 1.01x (a second run: cold 0.94x / 0.93x, warm 1.10x
  / 1.00x); sync_norad cold 1.05x / 1.03x, warm 1.00x / 1.02x; retention 1.03x
  / 1.02x; scan_all 0.99x / 0.99x; every other workload 0.96x to 1.03x. All
  within the 10% bar, so both paths switch. Load average 3.5 to 7.6 on a
  28-core Mac Studio.
- Integrity: each row-order segment is digest-checked (sha256, verifier,
  header, sorted pairs) once per process; the checked identity is kept, so
  later loads skip the hash. The check runs on the checkpoint worker; until it
  is done the SQLite index answers, so no reader and no writer waits for a
  hash. First load measured: 5.84 MB of OMM row orders in 18.5 ms native.
  Segments this process wrote are checked by construction.
- Lookups: the first pair of each 128-pair page stays in memory (fence keys),
  so a lookup reads one page; the pairs stay on disk.
- LSM and retention: a row-order merge stays at most 1/8 of the live rows
  (at least 4,096) and leaves out removed rows' pairs. A segment a quarter
  dead is rewritten without them, or dropped whole when none stay.
- A checkpoint written before 3.11.0 has no row orders: the SQLite index
  answers until the next checkpoint folds every live row.
- `DROPS` checks only its candidate CIDs against the DAG cache's live entries
  instead of rebuilding the feed's closure per call: 0.020 ms on the sea feed
  (51.1 ms in 3.10.1). `REPLAY_DAG_SCALE` now bounds it like `FEED_ROOT` and
  `RANGES`.
- The replay gains `scan_all`, the weather node's whole-lane scan (50,000-row
  hydrated seq pages, a tile writer beside it): about 160,000 records/s
  native; a concurrent PUT's ack p99 stays 8 to 12 ms during the scan.
- Cost: `$FSG` bytes on the gate fixture 22.9 MB for 298,986 rows (OMM 17.3%
  of its stream, WXF sea 0.74%); the checkpoint install step measured 96 ms on
  one round (73 ms in 3.10.1).

## 3.10.1

Store format 5 IPFS layout: per-call costs no longer grow with the feed
(`cpp/src/p4/FORMAT.md` §4.3, §5, §12).
- `RANGES` from a commit walks only the DAG nodes rewritten at or after it:
  the new units, the rewritten units and their spine. `FEED_ROOT` computes only
  the root. On the gate's WXF sea feed (110,915 blocks), a pull after one round
  takes 0.089 ms (14 blocks); the whole-closure walk took 68.6 ms.
- The derived DAG cache only moves forward. A commits root asked for an earlier
  commit point comes from the roots it recorded (4 µs); the feed is never
  replayed from genesis for it. A point the cache never stopped at returns
  `P4_E_BUSY`.
- The replay E2E (`REPLAY_DAG_SCALE`) times `FEED_ROOT`, `RANGES` from the
  prior commit and the earlier commits root on the sea feed and on a small feed
  of the same lane shape. Each must stay within 2x + 1 ms of the small feed's.
  The earlier root must equal a fresh cache's, and the pruned `RANGES` must
  hold every block of the full closure past its `from`.
- FORMAT.md §5 records the measured PUT ack latency while a checkpoint
  prepares: p50/p99 9.04/10.44 ms, against 8.80/13.95 ms with none, plus a
  73 ms install step on one round. Basis: the 3.10.0 replay gate, native, on
  the gate fixture (1 GB WXF sea feed and 3 seed days of OMM), one run on a
  28-core Mac Studio at a load average of 23.7.

## 3.10.0

Store format 5, part 3: the IPFS layout (`cpp/src/p4/FORMAT.md` §4, §5, §6,
§8, §10).
- IPFS layout ops: `RANGES` (per-record `(range, CID)` tuples), `FEED_ROOT`,
  `DROPS`, `EXPOSURE` and `RELEASE`.
- Records over 1 MiB get UnixFS DAGs whose root CIDs are byte-equal to Kubo's
  `ipfs add --cid-version=1 --raw-leaves --chunker=size-1048576`.
- The feed root DAG (checkpoint, commits tree, segments) is a pure function of
  the frames. Its resident state is 88.9 B per row (was 515.3).
- CARv2 export and restore. The export writes a checkpoint first, and
  `ipfs dag import` takes the CAR byte for byte.
- Release protocol: physical removal waits for the node's release. Naming a
  retired generation releases all of it; `through` applies only to the current
  generation.
- SDS 1.256.0 fields (`FSG.INSTANCE_URL_IDS`, `FCK.RECORD_BYTES`, `MIN_W`,
  `MAX_W`): a compacted feed with its index deleted rebuilds exactly, including
  urls that only dead rows wrote.
- Checkpoint preparation runs off the PUT path, on a background thread from one
  SQLite read snapshot. The appender installs it at the next round.

## 3.9.0

Store format 5, part 2: checkpoints and state segments (`cpp/src/p4/FORMAT.md`
§3.2, §3.3, §6, §9). Stores from 3.8.0 are refused; nodes rebuild.
- `$FCK` checkpoints are written on the §6 cadence. Each lists LSM-merged
  `$FSG` segments: dictionary, latest per object, instances, tokens and
  tombstones.
- Open reads the newest checkpoint's segments plus the tail `$FMB`s.
- With every index file deleted, open finds the newest `$FCK` by a tail search
  and rebuilds the row index from the `$FMB` chain. On the 15 GB replay fixture
  that is 2.6 s for the checkpoint open and 18.5 s for the row-index rebuild,
  and every answer is equal.
- Compaction runs again where 3.8.0 deferred it. It writes consolidated `$FMB`s
  and fresh segments.
- Segments are 4.8% of an OMM stream (328 B records) and 0.7% of a WXF stream.
  Checkpoints are under 0.01%.
- p4 replay gate, 3.7.2 -> this build, native median: wxf_lead 826 -> 431 ms,
  explorer warm 87.8 -> 9.4 ms, sync_window warm 142 -> 78 ms, latest warm
  112 -> 87 ms.

## 3.8.0

Store format 5 (`cpp/src/p4/FORMAT.md`, owner-approved 2026-10-18), first part.
Format-4 stores are refused with `P4_E_FORMAT`. Nodes rebuild by re-sync; there is
no migration.
- Each feed is still one linear `[u32 LE size][FlatBuffer]` stream with records
  verbatim. A stream starts with a genesis `$FCK` frame. Each commit round adds
  one sibling `$FMB` frame per feed (SDS 1.255.0) holding every row's seq,
  source ts, delivery, node, batch, url, signature, sealed columns and ingest
  identity. Removals and moves are appended `$FMB` frames. The epoch and object
  key are re-extracted from the record bytes; they are not stored.
- An ack costs one stream sync (format 4: two). The index commit is not synced,
  because the index is a cache of the stream.
- Open recovers from the stream tail with each row's own seq and metadata. A
  missing or damaged index is rebuilt from the `$FMB` chain.
- p4 replay gate, 3.7.2 -> this build, native median: wxf_lead 799 -> 398 ms,
  gp_ingest 531 -> 478 ms (1 sync per call). Kill -9 mid-lead (x3) and rebuilds
  with every `.db` deleted answer exactly. `$FMB` is 76 B per row.
- Not yet in this release: checkpoint `$FCK` and `$FSG` segments, IPFS ranges,
  large-record DAGs. Compaction is deferred where live history needs the
  segments.

## 3.7.6

Store format 4's warm reads build no per-row strings and copy no record bytes. Every answer is
3.7.5's; the storage format is unchanged.
- A limited SCAN resolves the candidates its limit still needs (3.7.5 resolved 512 per page
  whatever the limit: 5.1 rows read per row answered by a 100-row explorer page), doubling when
  rows are rejected; walk chunks likewise.
- Rows hold views of the scan's copy of the feed dictionary and a slice of the read buffer
  (the frame in place, extracted without a copy); flat vectors replace the page maps.
- The p4 replay hashes a read pass's answers after its clock stops (a 4-lane hash).
- p4 replay gate, 3.7.2 -> this build, warm median, native then WasmEdge AOT (stock SQLite):
  - Explorer paging: 77.6 -> 9.5 ms, 111 -> 13.8 ms (5.5 ms).
  - EPOCH-window sync: 126 -> 71 ms, 183 -> 107 ms (105 ms).
  - Nearest-epoch latest: 102 -> 87 ms, 138 -> 114 ms (110 ms).

## 3.7.5

The p4 replay E2E fits the gauntlet's budget; the engine and its wasm are 3.7.4's (byte for byte).
- The gate replays a slice: a 1 GB sea feed, three days of gp_history (182,508 OMMs), 32,768
  OMMs ingested, a 64-tile lead and 8 retention pages; 5 repetitions, native and WasmEdge AOT,
  the same Mann-Whitney slower test against 3.7.2.
- Each build builds its own fixture from the same input, so a build whose files 3.7.2 cannot read
  is still compared on the same data; one process per build, runtime and repetition runs every
  workload, each on its own fresh clone.
- The 15 GB replay is `cpp/tests/p4-replay.bench.mjs`, outside the gate.

## 3.7.4

Store format 4 reads a page's frames in fewer, larger reads. Every answer is 3.7.3's.
- Frames up to 64 KiB apart join into one read (runs up to 4 MiB); 3.7.3 joined only frames
  within 4 KiB. A cold random read costs about as much as 250 KB of sequential transfer, and a
  warm one about as much as copying 64 KB.
- p4_replay now also runs every workload the way SDN runs the engine: the wasm32 test command
  under WasmEdge AOT, on sdn-server's flatsqlrt with the node's native host I/O. It also runs
  stock SQLite 3.53.4 on the same index files as a yardstick.
- 3.7.2 -> this build, 5 repetitions, median, native and then WasmEdge AOT:
  - EPOCH-window sync, cold: 480 -> 355 ms native, 576 -> 436 ms AOT.
  - Nearest-epoch latest, cold: 1,066 -> 982 ms native, 1,116 -> 997 ms AOT.
  - Explorer paging, warm: 88 -> 52 ms native, 123 -> 70 ms AOT.
  - Every answer hashes the same on both builds and both runtimes.

## 3.7.3

Store format 4 reads a page of rows in one pass. Every answer is 3.7.2's.
- A dense page's rows load in one rid range of the index, and their frames in stream-offset
  order with neighboring frames joined into one read; the type text of a row is read once per
  page. 3.7.2 sought each row's index entry and read each frame separately.
- p4_replay (cpp/tests/p4, its E2E cpp/tests/p4-replay.e2e.mjs): the node's format-4 workloads
  on a 15 GB store (1.72M WXF records and 623k Space-Track OMMs), 3.7.2 and this build
  interleaved, 5 repetitions, native: explorer paging (100 pages of 100 newest rows) 110 ms ->
  65 ms cold and 96 ms -> 57 ms warm; EPOCH-window sync 292 ms -> 265 ms warm; nearest-epoch
  latest 143 ms -> 128 ms warm. Every answer hashes the same on both builds.

## 3.7.2

Store format 4: a write's cost on a feed no longer grows with the feed. Every answer is 3.7.1's.
- A feed's index transaction keeps only the instances it changes (each taken from the feed's
  committed table when first touched) and the dictionary entries it adds; 3.7.1 copied the
  feed's whole instance table and dictionary into every commit round and replaced them at the
  commit, destroying the old copies under the type's lock.
- A delete's seq bounds are the first and last rows by rowid (two seeks); 3.7.1's
  `SELECT min(seq), max(seq) FROM r` scanned every row of the seq index.
- p4_record_scaling (cpp/tests/p4, its E2E cpp/tests/p4-record-scaling.e2e.mjs), native, a
  15.0 GB WXF feed of 191,331 nine-record tile batches: a 512-tile GFS lead 40.1 s -> 5.3 s
  (each tile now its two durable syncs), a 500-record retention page (SCAN + DELETE) 0.134 s
  -> 0.020 s, and while a lead writes to each of two feeds 0.237 s -> 0.038 s (2,006 -> 11,857
  records/s). The wasm32 test build under the Node wasi-threads host: lead 43.1 s -> 9.9 s, page
  0.172 s -> 0.037 s. The query results hash the same on both engines; REBUILD 8 finds no
  mismatch.

## 3.7.1

Store format 4 follow-ups (CONTRACT C-46, C-47, C-48). Every answer is 3.7.0's except where
C-46 (1)-(3) make it format 1's and (6) makes a crash a refusal. C-47 accepts three epoch edge
cases where format 1's answer depends on the CPU (a clamped epoch's coverage day caps the year
at 9999; a NaN epoch is not indexed; a type whose epochs all sit at one clamped extreme reports
that SUMMARY bound as NULL) and moves SandboxedSelect `SELECT *` rendering (C-46 (4)) to SDN.
C-48 accepts three format-1 defects format 4 does not copy (SDN-side: a `TYPE@source` fast-path
select answers only that source; a NUL inside a text value keeps the whole string; a sealed type
with a binary schema registers CID-only). Equivalence with format 1, field by field: 237 shapes,
195 equal, 1 equal (C-12 copy), 41 accepted, 0 different.
- EPOCH counts and limited pages push the limit down again (a58f818/226872c's design on the
  stream engine): a count probes each entity until one feed has a pick within the max delta; a
  page whose offset + limit fits 4,096 probes only its first entities and stops a text-keyed
  object walk there; a pick deleted before its answer sends the page to the full pass. R16
  (nearest count + limit 200), native warm: 600 feeds 8.2 s -> 0.29 s merged, 8.0 s -> 0.36 s
  staged; 16 feeds 3.5 s -> 0.24 s. The equivalence driver, the 365-variant R16 matrices and
  the new count/page shapes answer as 3.7.0 byte for byte.
- The default soft heap is 576 MiB (was 512): idle readers give way past three quarters of it,
  and a 600-feed type's warm readers hold 404-414 MiB, so type-wide reads no longer reopen up to
  600 connections each. The hard heap stays 640 MiB.
- An index file an earlier format-4 build wrote (74b2f0d, the WIP staged layouts, the feed-table
  and partition eras) is refused with `P4_E_FORMAT` before anything reads or writes it, and a
  failed open cleans up without crashing (3.7.0 dereferenced freed feeds after an init error).
- Full text reads each frame with its size prefix, as format 1 does: records whose 8-byte fields
  align to a prefix the producer cut off are indexed (3.7.0 skipped them silently). A type with
  no records reports `ready` and a search answers no rows (was `building` / unsupported).
- typecfg: a double epoch (`f64floor`) outside the int64 range is clamped to it, as Go's
  conversion on arm64 (format 1); 9.2e18..2^63 is no longer dropped; the millisecond value is
  defined. Format 2 (`flatsql-ps-threads.wasm`) shares the extractor.
- Tests: `cpp/tests/p4/t_c46.cpp` and the fixture `cpp/tests/p4/fixtures/store-74b2f0d`.

## 3.7.0

- Store format 4 (docs/STORE-FORMAT-4.md), the stream engine: each standard's records are kept
  per source feed (provider x source; `local` for none) as two files. `<feed>.fsdata` is a pure
  FlatBuffer stream, `[u32 LE size][FlatBuffer]` frames back to back with no header, tag or
  trailer, that a stock FlatBuffers reader walks from byte 0; `<feed>.db` is SQLite 3.53.4,
  unmodified, holding only the feed's index rows, which point at their frames by `(off, len)`.
  No record bytes are in SQLite. Ships as `wasm/flatsql-p4-threads.wasm` (wasm32-wasip1-threads;
  package export `flatsql/p4-threads.wasm`) and the native `flatsql_p4` library. The ABI is
  `cpp/include/flatsql/p4/flatsql_p4.h`, the SQL surface's reader API `p4_reader.h`.
- Writes: writer threads own feeds and group-commit every queued call. An acknowledged write
  has its frames synced in the stream and its index rows committed staged (appended pages
  only); each writer's indexer thread merges a feed's staged rows into its random-keyed indexes
  in one transaction between rounds (a quiet feed after 30 s; past 8 x flushEntries staged
  rows it merges before acking more). Reads see staged
  rows through capped in-memory views. Open recovers and can rebuild an index from its stream.
  Measured native at 5M records: 1,200 bytes written per record (4,615 when acks wrote every
  index), 74.1k records/s; reads equal within noise; `t_kill` 100/100, `t_power_loss` 100/100,
  `t_kill_merge` 50/50.
- Off by default in SDN: format 1 stays the store unless `SDN_STORE_FORMAT` selects 4. Migrate
  mode loads format 1 keeping its rowids and tag instances.
- SQLite 3.53.4 (the official amalgamation, byte-identical; CMake checks its sha256) for every
  artifact.
- `flatsql_io` VFS: per-path nodes (a shared heap WAL index and in-memory locks for
  connections that opt in with `share=1`, reader readahead with `ra=1`); format 1 behaviour is
  unchanged.
- typecfg: moved from `src/ps/extract.*` to `src/typecfg/`, unchanged.
- CI runs the format-4 suites natively and under the Node wasi-threads host, with kill -9
  loops; `npm-publish.yml` refuses a release whose `flatsql-p4-threads.wasm` is not the
  committed build.

## 3.6.0

- Store format level 3 (TB03, docs/PARTITION-STORE.md §41): a partition no longer stops
  committing past 1,170 live lanes. A batch writes only the lanes it changed (56 B for a
  one-lane batch at 66 lanes or at 5,000, where level 2 wrote 3,760 B at 66 and never acked
  past 1,170). Past 32 live lanes the head names a paged lane checkpoint `lk-<gen>.fsl` and a
  replay offset; checkpoints are cut by cadence (writer TLV 32, default 128 batches with lane
  deltas, 512 in all), before a meta segment they replay from retires, and after the crossing,
  under a crash protocol (write and sync, a durable head names it, then RETIRE the one it
  replaced; no cut while that RETIRE waits). Replay, readers, open and checkpoints fold lane
  tables by one rule; a lane at count 0 starts afresh when it comes back.
- Format levels (`format_level.h`, kFormatMax 3): STORE.format is the store's level. An open
  raises it to writeFormat (writer TLV 31, default kFormatMax) once the registry is non-empty,
  through STORE.tmp and an in-place rewrite; a fresh store is created at it. Older engines
  refuse a raised store without creating a file (3.5.1: "STORE is corrupt"); a host pinned at
  2 keeps its level; a raise that finds no room for STORE.tmp waits for the next open; a torn
  STORE is finished from STORE.tmp. Manifest version 3 is written from level 3. Writer stats
  entries 36-40: the store's level, kFormatMax, the level this open raised STORE from, lane
  checkpoints cut and their bytes (41 entries).
- Live-only candidate caps (N2): supersede, licence, control, CID and tag-instance lookups no
  longer let dead postings crowd out the live row (a CAT key superseded 20 times kept 12 live
  versions). A supersede walks the key's sources newest first and stops at its newest live
  row: a PUT of a key with 800 dead versions costs 2.3x a new key's, not 12.8x.
- A batch that minted lanes and failed rolls `nextLaneId` back to its first minted id; a
  LaneRef head in a store below level 3 quarantines the partition instead of failing the open;
  readers apply the writer's STORE rules.
- `wasm/flatsql-ps-threads.wasm` is rebuilt from this source (Linux wasi-sdk 30), sha256
  `87ea0c727eb3c0b889a2d3fb41f8dac631ec2af07f521fe9526556d094d2e119`.

## 3.5.1

- A fresh partition store survives a crash at any I/O call of its creation (A5). `openStore`
  used to write STORE first and in place, then MIGRATED, then the registry files; a kill
  between STORE's create and its write, before MIGRATED, or before the registry left a store no
  open accepted ("STORE is corrupt", "store is not MIGRATED", "registry: open registry.fsl
  failed"). SDN's format-2 kill -9 test hit it whenever its first kill landed in the creation.
  The I/O ABI has no rename, so the order carries the atomicity: the registry files, then
  MIGRATED (replacing one left by an attempt that never wrote STORE), then STORE, the commit
  point. STORE's one torn state (created, not yet written, or its unsynced bytes lost with
  power) sits beside a whole MIGRATED and an empty registry, and open finishes it from
  MIGRATED; a torn STORE beside registry frames is still refused. `crash_fault_test`
  `crash_fresh_store_creation_every_io_call_A5` freezes a fresh open at each of its mutating
  calls under every crash mode and reopens as SDN's `format2.Open` decides.
- Per-partition bookkeeping is O(1)/O(log S) per commit (B4, docs/PARTITION-STORE.md §40): the
  segment ledger is a hashed table with a change feed, segments are found by binary search, and
  a compaction candidate index replaces the per-commit walks. At S = 5,188 commit rounds p99
  100.7 ms -> 0.12-0.66 ms and 465 -> 2,300-5,400 rec/s. The RETIRE set is held under what one
  batch carries (the valve), and manifest version 3 carries a u32 segment count past 65,535
  (M3).
- `wasm/flatsql-ps-threads.wasm` is rebuilt from this source (Linux wasi-sdk 30), sha256
  `3a215da45a53f3a7016257429c392720e728caf850d3a1213dc501bfb5844359`.

## 3.5.0

- Partition store query gaps (docs/PARTITION-STORE.md §39), found by T6's comparisons with
  format 1 on a host-02-sized store:
  - `ORDER BY _cid` reads the type's cid catalog in text order (A17); an `OFFSET` is counted
    from catalog entries without reading rows. OMM LIMIT 500 OFFSET 1000 through SDN: 3.6 ms
    (9.9 s before; format 1 26 ms).
  - Per-object point profiles: hidden input columns `_asof`, `_forward`, `_nearest` (epoch
    seconds) return each object's live rows at its best second from `OBJECT_EPOCH` keys, and
    `_object` projects the object key. OMM nearest over 32,015 objects: 2.3 s (56 s before;
    format 1 22.7 s).
  - Untrusted SQL reads every type-level shape but a CID or gseq lookup from the newest-N
    arrivals window (A18): `SELECT _data FROM "CAT@celestrak-satcat"` answers in 11 ms instead
    of exceeding the work budget.
  - Type-level tag conditions match a live instance of any live copy (FIRST or REPEAT, any
    partition), each record once; `<TYPE>@<source>` follows.
  - `ORDER BY _gseq` with tag conditions pages in arrivals order, or through the tags'
    collected postings when the lane counters say they are rare. IQC datasync by source: 5
    pages in 32 ms (about 3.8 s a page before).
  - Rows and frames read ahead in pseq order; tag checks from lane tuples and lane `max_pseq`;
    DEAD / TAG_DEAD lookups skipped for snapshots without such postings.
- Records stored with their own size prefix (a `FinishSizePrefixed` buffer kept as is: SDN's
  dataset-publication PNMs, the local EPM) are accepted: `frameRootOffset()` finds the
  FlatBuffer after both prefixes for the frame check, the verifier, extraction and column
  projection. Before, they were refused with -102 (`kRejFid`) and store-migrate could not
  activate a store holding them. Stored bytes and CIDs are unchanged.
- Memory safety and races (§38, 668f0e6): the ps-wasm trap was V8's shared-memory grow race
  (the Node host and the wasm test main grow the heap before threads start); TSAN-clean
  partition publication and sync pool; the reader gate waits for calls in flight; a space
  emergency spends the ballast only on eviction work.
- UBSan: `EntryIter::next` compares distances (no offset on a null pointer), no `memcpy` with
  a null pointer for 0 bytes, packed counters and head fields read by value.
- The terabyte harness (audit §4): unit gates, engine tiers and a metadata-only 10 TB tier as
  slow tests (`cpp/test/ps/tb_*`, `scripts/tb`).
- `wasm/flatsql-ps-threads.wasm` sha256
  `787adbcccf52a9e9fe2767d6679b6f2d94a4ead41985bf2a7bb0855f821abc72` (2,484,927 bytes); the other
  artifacts are 3.4.0's.

## 3.4.0

- Format-1 arena compaction (docs/STORAGE-DURABILITY.md §6.4.2): `compactArena` /
  C API `flatsql_compact_arena(handle, maxStepBytes)` packs the record arena in place with
  only the rows a query can still see. Every surviving row keeps its sequence (sequence runs
  in `_flatsql_seq_runs`, `next_sequence` in `_flatsql_state`; a state with runs writes
  `format_version` 2, which older builds refuse with -2 instead of renumbering). Offsets are
  rewritten everywhere they live: index rows' `data_offset`, the partition map, per-table
  record lists; tombstones of dropped rows go with them. Nothing is allocated for the bytes
  (the peak is the arena already there). It runs in bounded I/O steps with reads, ingests,
  tombstones and flushes allowed between them; inside an open transaction it packs in memory
  and returns 2, and the persist runs at the next call outside a transaction or at the next
  flush. The persist is a redo log (`<db>.fsdata.compact`, one `synchronous=FULL` layout
  commit with `compact_pending`, in-place copy, cut at the mark) that `flatsql_open_state`
  finishes after a crash at any point. `flatsql_arena_stat(handle, which)` reports the arena
  (size, capacity, records, dead bytes) and the last compaction.
- WAL restored on the wasi engines (`flatsql-wasi.wasm`, `flatsql-wasi-noeh.wasm`): the VFS
  implements `xShm*` on the heap (the single-connection case SQLite's own unix VFS handles
  the same way) and `SQLITE_OMIT_WAL` is off those two targets (feat/wal-heap-shm, 51471e7,
  cherry-picked). SDN's embedded engine (2.0.3 plus that commit) opens its control database
  in `journal_mode=WAL`; every release since 2.0.3 had built these targets without WAL and
  could not have opened it.
- A partition's virtual table shows only its own rows: an index scan or a rowid lookup on
  `Table@source` used to return rows of every partition sharing the base table's index table
  (and, by rowid, rows of other tables).
- Index inserts are `INSERT OR REPLACE` on (key, sequence): the tail past the mark replayed at
  open after a crash between the stream's fsync and the mark's commit no longer throws (a
  trap on the no-exceptions artifact).
- Artifacts (sha256): `wasm/flatsql.wasm`
  `eb61e4d65b90e3f5c5651a820b74f85fa200e3e46a0cbd9417fb82ed2db85bf8`, `wasm/flatsql-wasi.wasm`
  `8e6a491141fa8334bcdb4fe2d3c848ea3fe7255b48fd6e9a1e012e873bca8c7a`, `wasm/flatsql-wasi-noeh.wasm`
  `8f11fd49ee2e6961b9c1c22dd891d5a6645d0faf481f815408c0f1f5d3a385ab` (emscripten/emsdk 4.0.23, FlatBuffers 8af3053e).
- Partition store: a reader's index state is bounded by bytes, not by the store
  (docs/PARTITION-STORE.md §37); `flatsql-ps-threads.wasm` rebuilt for it.

## 3.3.1

- flatsql_sdn_node links flatbuffers util.cpp again; no published artifact changes.
  (`idl_parser.cpp` needs its `AbsolutePath` and `ClassicLocale::instance_`; a9c0943 had
  dropped it from that target. `wasm/flatsql.wasm`, `flatsql-wasi.wasm`,
  `flatsql-wasi-noeh.wasm` and `flatsql-ps-threads.wasm` are 3.3.0's.)

## 3.3.0

- Database-key record encryption follows FlatBuffers field-encryption format 3: each record is
  encrypted under its own key (DeriveBufferKey(sequence), the record index being its rowid by
  stream order) with an IV per instance position. `ingestOneEncrypted`, `encryptRecord` and
  `decryptRecord` take the record index; a database holding records in tables with
  (encrypted) columns must declare stored format 3, and format 2 is refused (README
  "Database-key encryption" has the migration from 3.2.0). C API:
  `flatsql_set_encryption_key` (+storedFormat), `flatsql_encrypt_buffer` and
  `flatsql_decrypt_buffer` (+recordIndex), `flatsql_ingest_one_encrypted`.
- Every build derives keys with HKDF-SHA256: the wasm builds (`flatsql.wasm`,
  `flatsql-wasi.wasm`, `flatsql-wasi-noeh.wasm`) take FlatBuffers 8af3053e, whose fallback
  backend implements HKDF-SHA256, AES-256-CTR and HMAC-SHA256, so they accept a key for a
  database with (encrypted) columns; native builds without a real HKDF-SHA256 refuse one.
  `computeHMAC`/`verifyHMAC` use `flatbuffers::HMACSha256` in every build.
- Partition store (docs/PARTITION-STORE.md §32-§35): the hot-partition split with stage-1
  helpers and prep states, arrivals compaction (A15: sealed arrivals segments rewritten
  without the GONE and REHOME postings they cover), the L0 accelerator fix, prefix-key sort
  for random-key posting buckets, and `flatsql_ps_stats` entries 26-35.
- Artifacts (sha256): `wasm/flatsql.wasm`
  `45e291c9293fc0c2c27e87cd410c813cd54f97ba6c3459d328122c1c37909d1f`, `wasm/flatsql-wasi.wasm`
  `989ea9fc7be9539bda7878e5202bee46b4ba45fd59d8718b01a2a8a6c7cb1afd`,
  `wasm/flatsql-wasi-noeh.wasm` `7315eb0361513578c7a011db8b1e10a7d41625e8fae59c276b61e2d1529bb591`,
  `wasm/flatsql-ps-threads.wasm` `e61120642b300997f59ef064d7cc6375bfc937e7cc4d551b47695f6d23ef03e6`
  (2,325,490 bytes).

## 3.2.0

- store-migrate gseqs: `RecordAttr.migrated_gseq` (field 6) on a FIRST copy keeps that gseq
  (the legacy `sdn_record_index.rowid`) when it is above the type's committed `gseq_hi`; any
  other case allocates and counts a fallback. `flatsql_ps_stats` appends entries 24
  (migrated gseqs used) and 25 (fallbacks); a type commit's arrivals are sorted by gseq
  (docs/PARTITION-STORE.md §31).
- Writer init TLV 19: `maxEntryBytes` (u64, clamped to [64 KiB, 1 GiB]; default 1 MiB + 4 KiB).
- Tag conditions (`_provider`, `_batch`, `_peer_id`, `_source`, `_source_name`) match when one
  live tag instance (the PUT or a RETAG) satisfies all of them, the legacy ANY-row semantics
  (§31.1).
- `wasm/flatsql-ps-threads.wasm` sha256
  `a90d9488187e527bccd3f02ce3f68be6443690bc1a2ee6c6786c64c907376e36` (2,261,085 bytes).

## 3.1.0

- The partition store gains compaction, reclamation and quota (docs/PARTITION-STORE.md
  Part III): live-frame compaction of sealed segments behind an INTENT_COMPACT/SWAP pair,
  retired files unlinked behind the reader gate, meta-segment and type-log retirement,
  exact `disk_bytes` per partition and type, arrival-order quota eviction to 0.85 of the
  cap, and a space emergency with a ballast file on ENOSPC.
- Two new exports on `flatsql-ps-threads.wasm`: `flatsql_ps_reader_gate(oldestStartNs)`
  (the host passes the oldest running reader statement's start, so retired files outlive
  every statement that may read them) and `flatsql_ps_set_quota(bytes)`.
- `wasm/flatsql-ps-threads.wasm` sha256
  `075dd0a104694df39b2776c34dc6444be224442717967d9cea5dd9af15964379` (2,237,656 bytes).

## 3.0.0

- The partition store ships as `wasm/flatsql-ps-threads.wasm` (`flatsql/ps-threads.wasm`):
  a `wasm32-wasip1-threads` reactor built with wasi-sdk 30, reproducible, whose imports are
  WASI preview1, `wasi.thread-spawn`, a shared `env.memory` (at most 32768 pages) and the
  seven `env.flatsql_io_*` (docs/PARTITION-STORE-WASM.md).
- `flatsql/ps/node-host`: the Node wasi-threads host (thread pool, WASI, the
  space-data-module-sdk sync-fs flatsql_io provider, the fault overlay `flatsql/ps/fault`).
- `wasm/integrity.json` (`flatsql/integrity.json`) lists the sha256, sha384 SRI and size of
  every shipped wasm.
- **Breaking.** The package root is the wasm bindings (`wasm/index.js` plus the partition store
  locator). Removed: the TypeScript engine (`FlatSQLDatabase`, `DirectAccessor`,
  `FlatcAccessor`, `TableStore` from `src/`), the `node:sqlite` artifact builder
  (`FlatSQLArtifactBuilder`), `flatsql/standalone` (`wasm/standalone.js`),
  `flatsql/artifacts/standalone`, and the `sql.js` and `flatbuffers` dependencies. The BTree,
  stacked store, schema parser and cluster detection moved to `flatsql/btree`,
  `flatsql/storage`, `flatsql/schema` and `flatsql/cluster`.
- `npm run bench` measures the WASM engine only (the ratio gates compared it with the removed
  TypeScript engine); docs/performance.md no longer claims a WAL cluster mode.
