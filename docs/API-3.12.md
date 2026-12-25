# FlatSQL 3.12 binary API

FlatSQL has one public JavaScript entry point, `flatsql`, exporting `FlatSQL`
and `FlatSQLError`, and one native ABI, `cpp/include/flatsql/flatsql.h`.
`flatsql/flatsql.wasm` identifies the same WASI threads artifact on every host.
There are no PS/P4 selectors or old engine aliases. Normal opens require store
format 5; an explicit native initialization mode converts a private format-4
copy as described in `cpp/src/p4/FORMAT.md`. It is not a normal open mode.

## Schemas, records, and queries

- `FlatSQL.open(options)` opens persistent host storage. Node `root` is a
  filesystem directory; browser `root` is an OPFS directory. Node without a
  root creates a temporary store. `close()` drains/cancels operations and stops
  the engine. Close an instance before opening the same directory again. A slow
  shutdown is waited for, up to 30 s; past that `close()` rejects with status -6
  and ends the engine. Records written since the last completed close may then
  not survive a power loss.
- `registerSchema({name, fileIdentifier, bfbs, ...})` registers a binary
  reflection schema. Type names are SQL identifiers, up to 64 characters; the
  file identifier is four bytes. Indexed extraction rules and full-text
  indexing are schema configuration, executed inside the guest.
- Every stored record of a registered type is visible to SQL: the JavaScript
  API has no default row bound. The registration sends type-spec tag 13 value
  1 after a capability check and promotes the store to layout 2.
  `retainNewest: N` (a positive integer) states a newest-N retention policy on
  purpose: SQL then sees only the newest N records of the type, and the older
  ones stay stored and reachable by CID. `maxRows` is refused. Native hosts
  that send neither tag 13 nor a positive tag 10 still get the engine's
  historical bound (10,000). Layout-1-only engines refuse a promoted store, and
  a type registered unlimited cannot be registered bounded again.
- `rowCacheBytes` controls shared row-order pages, verification metadata, views
  and run descriptors (32 MiB default,
  16 KiB minimum). Status -15 identifies cache admission blocked by pinned
  pages; status -8 identifies statement execution budgets. Whole-type,
  unfiltered `COUNT(*)` and `COUNT(_cid)` use visible live metadata and reject
  quarantined feeds. A filtered count retains scan budgets: metadata bytes,
  and payload bytes when its predicate requires payload hydration, are charged
  to bytes read; returned rows are charged separately.
  Committed tails enter the same cache before row-order use; tails whose
  reservation cannot fit use the SQLite snapshot index. The cache budget does
  not bound all engine allocations. Registrations without reflection schemas or
  without SQL columns have no SQL relation, including through trusted queries,
  and retain durable record access by CID.
- `ingest(type, records, metadata)` accepts concatenated frames:
  `[u32 little-endian payload length][FlatBuffer payload]`. The guest validates
  records, computes identities, persists streams and updates indexes. Provider,
  source, producer, batch and timestamp metadata are optional. `signatures`
  supplies one opaque byte array per record, retained in `_signature`.
- `remove(type, records)` deletes those original binary payloads and returns a
  QRP receipt. Record hashing and deletion stay inside the engine.
- `query(request, options)` returns an async stream of byte chunks; `execute`
  collects it within a byte budget. Requests are canonical SDS QRP buffers,
  optionally size-prefixed, with `KIND=Request` and `REPRESENTATION=FlatBuffer`
  (or their schema defaults). `SQL` and `PARAMETERS` drive the query. Express
  filters, sort, selection, and paging in SQL; unrelated QRP selection fields
  are rejected instead of silently ignored.
- Projection output is a stream of size-prefixed SDS QRP pages: column names,
  typed rows, and a final summary containing counts, status and truncation.
  Chunk boundaries need not coincide with frame boundaries. QRP null, integer,
  float, text and bytes preserve SQLite values; boolean parameters bind as
  SQLite integers 0/1. Integers remain signed 64-bit values.
- `SELECT _data` with `{records:true}` streams original record frames unchanged.
  IDs, properties, altitude, null geometry and bounding boxes are preserved
  byte for byte. Derived geometry has the separate semantics below.
- With `registerSchema({..., fullText:true})`, SQL `_search MATCH ?1` uses the
  engine's FTS5 index over the record's text fields, including nested text.
  The engine returns `BUSY` when the index does not cover the search snapshot;
  retry the query, and never treat that condition as zero matches.
  Bare and size-prefixed stored records have identical search semantics; stored
  bytes and their content addresses are preserved. The index records its
  extractor version and the sequence range it covers. Opening an index built by an older extractor automatically
  re-extracts that type in the background, including records previously skipped
  because of their size prefix. Repair runs even without a search or rebuild
  request. SUMMARY mode 5 reports `building` through the fixed sequence mark
  captured when a build or repair starts, then `ready` even while newer records
  await extraction. That mark survives reopening. Searches whose snapshot is
  not covered return `FLATSQL_E_BUSY` (-6), as do searches that overlap a reset.
  Retry the entire query on BUSY; partial streamed pages are not a complete answer.
  Progress commits in bounded pages, resumes after interruption, and records
  the completed extractor version with the final page. A current index reopens
  without re-extracting its records. If an older engine advances the index beyond
  the recorded extractor coverage, opening repairs only that uncovered suffix.
  Searches on a complete snapshot do not contend with maintenance or other
  readers, and continue while newer records await extraction. A reset counter
  invalidates searches spanning a reset, even if the index catches up again.
  Background extraction commits 4,096-record pages within an 80 ms budget per
  type per 100 ms tick, releasing its maintenance mutex between pages.
  An explicit `FLATSQL_OPC_REBUILD` (opcode 5), with the type name in TLV 1 and
  full-text mask `4` as a uint32 in TLV 63, re-extracts the type at any time,
  including immediately after open. It opens the index connection as needed
  and returns OK once the reset commits; extraction continues in the background.
  Repeating REBUILD during a full rebuild or repair from zero returns OK and
  preserves its progress. During a suffix repair, REBUILD resets the whole index
  once; repeated requests preserve that full rebuild's progress.
  An index rebuilt by a 3.12.5 or older engine after this engine indexed it is
  not repaired automatically; call REBUILD once on this engine.
  A held extraction remains building after the accepted reset. The
  JavaScript API has no rebuild method; the C ABI exposes this maintenance
  operation. Automatic repair requires no embedder action or store-format migration.
- Hidden metadata columns `_cid`, `_seq`, `_ts`, `_epoch`, `_producer`, `_peer`
  and `_signature` are available alongside `_source`, `_rowid` and `_data`.
- `flatsql_provenance(type, cid)` is a SQL table-valued function returning every
  persisted copy and source tag for that content record. Both arguments are
  required; `cid` is the `_cid` text from the record relation. Join it to the
  record relation to preserve provider, source, batch, producer, original peer,
  timestamp and signature when copying records. Its columns are `cid`, `seq`,
  `producer`, `peer`, `ts`, `sig`, `provider`, `source`, `source_url`, `batch`,
  `content_key_id`, `producer_peer`, `producer_pubkey` and `at`. Untagged copies
  have NULL tag columns. Use distinct CIDs when joining the ordinary record
  relation: a CID can occur in several feeds, and `_source` alone does not
  enumerate every membership. Results use the same
  typed QRP pages and query budgets as other SQL queries.
  The function name is reserved and cannot be registered as a schema name.
- Root scalar/string/byte-vector fields are exposed by BFBS reflection.
  Complex/nested fields remain in `_data`. Unsigned integers above the SQLite
  signed 64-bit range produce an error; retrieve `_data` to preserve them.
- `surface()` returns the SQL catalog in QRP pages. `setQuota(bytes)` changes the
  disk budget; zero removes that budget. Low-level mailbox maintenance and
  storage controls are documented in the C header, behind the same engine.

`QueryOptions` provides cancellation (`AbortSignal`), elapsed timeout,
rows/result bytes, rows examined, bytes read, and bulk/sandbox lane selection.
QRP `MAX_ROWS`, `LIMIT`, `MAX_BYTES`, and `MAX_ELAPSED_MS` are enforced by the
engine. Breaking a stream cancels and drains its lane before its slot is reused.
`execute` defaults to a 16 MiB collected result budget, with bounded room for
terminal framing. A budget failure throws `FlatSQLError`; already streamed
chunks are partial, never a successful complete answer.

The data boundary accepts `Uint8Array`, not JavaScript rows or SQL strings.
The package does not parse or render JSON, GeoJSON or WKT, compile schema text,
or provide the SQLite JSON extension. Manifest JSON is tooling metadata.
Convert separately with flatc-wasm or generated SDS bindings. Private packed
control messages configure memory and files; they do not carry a second public
record or SQL result format.

## Encrypted records

Any record can be stored encrypted for one or more readers, beside records in
the clear. The format is SDS `$FET` (X25519 and ML-KEM-768, AES-256-GCM,
ML-DSA-65); the engine is its implementation on every host.

- An encrypted `$EPM` is a type of its own. Register it with the same schema as
  `{name: 'EPM_SEALED', fileIdentifier: '#EPM', bfbs}`. Neither type accepts the
  other's records. If the schema's root table marks fields `(encrypted)`, those
  are encrypted, in nested tables too; if it marks none, every field is.
- `sealRecord(type, record, {readers, signerKeyId, sign})` returns the encrypted
  frame. `readers` are 1 to 64 public keys of 1,216 bytes. `sign` signs the bytes
  it is given with ML-DSA-65. A record grows by about 4.8 KB for one reader and
  1.25 KB for each further one.
- `query(request, {readerKeys})` runs one query with the reader's own keys (96
  bytes each, at most 16). Records encrypted for one of them are read, filtered,
  sorted, searched and returned as if they were in the clear. Encrypted fields of
  all other records are NULL. Nothing that is decrypted reaches the store or its
  indexes, and the engine wipes the keys when the query ends. Such a query opens
  each record it examines, about 0.1 ms each, so narrow it with a readable field
  or a limit when a type holds many.
- `openRecord(type, frame, readerKeys)` returns one record in the clear, or null.
- `inspectRecord(type, frame)` returns the signer's key id, the signature and the
  bytes it covers. The engine checks that a frame is whole; the caller checks the
  signature.
- Native hosts set `FLATSQL_SLOT_KEYED` for the query and call
  `flatsql_sealed_record` for the rest.

## Geometry

Geometry arguments are canonical SDS GJN (`$GJN`, root `GJN`) FlatBuffers,
provided as a payload or one size-prefixed frame. Results are GJN payloads in
QRP `Bytes` values. Every result verifies against the same SDS schema. No
custom geometry blob or JSON parser exists inside the engine.

All seven GJN geometry kinds are decoded, including multi-geometries and
collections. Multiple features are evaluated as a collection; null feature
geometries contribute no points. SQL NULL propagates. Malformed buffers,
non-finite positions, open polygon rings, and unsupported combinations produce
SQL errors. Properties remain opaque, including SDS `JSON_VALUE` strings.

| Function | Behavior |
| --- | --- |
| `geo_distance`, `geo_within_radius`, `geo_bearing` | Spherical calculations; distances/radii in kilometers, coordinates in latitude/longitude order. |
| `geo_bbox_contains`, `geo_area_bbox` | Scalar bounding-box predicates and spherical area. |
| `geo_contains(g,lat,lon)` | Point/polygon membership, including polygon holes and collection members. |
| `geo_area_geom(g)` | Sum of planar polygon areas minus holes, in square degrees. Non-area members contribute zero. |
| `geo_length_geom(g)` | Haversine line length in kilometers; collection members contribute their lengths. |
| `geo_envelope(g)`, `geo_convex_hull(g)` | Two-dimensional envelope/hull over every member's coordinates. |
| `geo_centroid(g)` | Planar centroid, weighted by polygon area minus holes, then line length, then point count. Highest-dimensional members contribute; empty/degenerate input returns NULL. |
| `geo_intersection`, `geo_union`, `geo_difference`, `geo_sym_difference` | Convex, hole-free polygon operands, either winding. Exact clipped pieces; concave or holed operands are rejected. Results may contain multiple polygon pieces with touching boundaries. |
| `geo_buffer(g,d)` | Point buffer with positive distance in degrees, approximated by a 16-segment circle. Other geometry kinds are rejected. |
| `geo_voronoi`, `geo_delaunay` | Point/multipoint sites in the longitude/latitude plane. Voronoi bounds must be a convex, hole-free polygon. |
| `geo_destination`, `geo_midpoint` | GJN point results from spherical calculations. |
| `geo_to_ecef_x/y/z(lat,lon,alt)` | Separate numeric Cartesian components in meters; altitude input is meters. |
| `geo_from_ecef(x,y,z)` | GJN point with WGS84 longitude, latitude and altitude in meters. |

Derived map geometry is explicitly 2D: it contains newly computed coordinates
and no feature IDs, properties, source bbox or altitude. `geo_from_ecef` computes
altitude. Scalar map measurements ignore altitude. Original record queries
preserve the complete original 3D record. Geometry computations are planar
unless explicitly described as spherical; they do not unwrap antimeridian
crossings or act as a global spherical topology engine.

## Integrity and hosts

Default loads verify the adjacent `integrity.json`: browser Fetch SRI and Node
SHA-256. Supplying `wasmBytes` requires a verification callback, allowing a host
to enforce its signed artifact policy before instantiation. Generic adapters
provide threads, memory, filesystem I/O and transport; query, geometry, indexing,
and record identity logic stay inside C++/WASM.

Browser hosting requires shared memory and cross-origin isolation. Worker URLs
can be supplied explicitly for bundlers. In a browser each engine thread runs on
a worker that is started before the engine: `open()` reads from the configured
engine how many threads it starts (two per writer, one per reader, and five
more) and starts the engine only when that many workers are ready. The wait
ends as soon as all are ready (in headless Chromium, with the worker script
already at hand: under 20 ms, and under 100 ms with the processor slowed
fourfold). A worker that cannot load or fails
while it starts ends the wait at once. Two browser-only options bound it:

- `threadArmingMs` (default 4000, 100 to 60000): how long one attempt waits for
  workers that are merely slow, such as a worker script that is slow to download.
- `threadAttempts` (default 2, 1 to 5): attempts with fresh workers, made only
  when the previous one ran out of time.

If the browser does not provide the workers, `open()` rejects with an error
named `FlatSQLThreadPoolError` and the engine is not started. Its fields:
`needed` (threads), `armed` (the most workers ready in one attempt),
`armedPerAttempt`, and `attempts` (per attempt: `armed`, `failed`, `ms`,
`reason`). A worker that cannot load or fails gives that error within a second;
workers that never answer give it after `threadArmingMs` x `threadAttempts`
(8 s by default).

On any host, an engine thread that cannot be created is a status, not a
fault: `flatsql_start` creates every thread before any runs, and if one cannot
be created it starts none and returns `FLATSQL_E_BUSY` (-6). The engine is as
before the call; `flatsql_start` may be called again, or `flatsql_stop`. In
Node, `open()` then rejects with a `FlatSQLError` of status -6 (for example
when `maxThreads` caps the host's pool below the engine's threads); in a
browser, with the `FlatSQLThreadPoolError` above.

`flatsql_stop(deadlineMs)` covers worker-thread quiescing, final serial feed
checkpoints, SQLite `TRUNCATE` checkpoints, and file closes. For a started
engine, final checkpoints and closes run off the caller thread once all other
worker threads have quiesced:
- `deadlineMs > 0` bounds the call and returns `FLATSQL_E_BUSY` (-6) at the
  deadline even while a storage sync call is in progress; remaining shutdown
  work continues in the background, and callers may safely retry
  `flatsql_stop`.
- `deadlineMs == 0` waits without a deadline until shutdown completes; negative
  or `NaN` returns `FLATSQL_E_ARG` (-1).
- An incomplete shutdown is never labeled `FLATSQL_OK`. While a stop has not
  completed, `flatsql_init` returns `FLATSQL_E_BUSY` (fencing a new open on the
  instance) and mutating control calls return `FLATSQL_E_STOPPED` (-11). Once
  complete, repeated `flatsql_stop` calls idempotently return `FLATSQL_OK` or
  the first durable checkpoint error.

The distributed private runtime adapters bundle only the necessary published SDK
host code and its license; they do not bring the SDK's legacy FlatSQL dependency
into the package.
