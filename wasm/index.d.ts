export class FlatSQLError extends Error { readonly status: number; }
export interface FlatSQLOptions {
  /** Host filesystem directory in Node; OPFS directory in browsers. */
  root?: string;
  /** Absolute path inside the host's filesystem. */
  path?: string;
  wasmUrl?: string | URL;
  wasmBytes?: Uint8Array;
  verify?: (bytes: Uint8Array) => void | Promise<void>;
  maximumPages?: number;
  requestBytes?: number;
  writers?: number;
  readers?: number;
  /** Shared row-order and verified-metadata cache budget; default 32 MiB. */
  rowCacheBytes?: number;
  backend?: 'opfs' | 'memory';
  workerUrl?: string | URL;
  threadWorkerUrl?: string | URL;
  ioWorkerUrl?: string | URL;
  /** Browser: how long one attempt waits for the engine's thread workers to be ready (100 to 60000 ms). */
  threadArmingMs?: number;
  /** Browser: attempts with fresh workers when some were not ready in time (1 to 5). */
  threadAttempts?: number;
}
export interface QueryOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
  maxRows?: number;
  maxRowsExamined?: number;
  maxBytesRead?: number;
  maxResultBytes?: number;
  sandbox?: boolean;
  bulk?: boolean;
  /** SELECT _data returns unchanged size-prefixed records. */
  records?: boolean;
  /**
   * The reader's own encryption keys (X25519 key and ML-KEM-768 seed, 96 bytes
   * each, at most 16), for this one query. Records encrypted for one of them are
   * read as if they were in the clear; in the others the encrypted fields are NULL.
   */
  readerKeys?: Uint8Array[];
}
export interface SealOptions {
  /** Public keys of 1 to 64 readers: X25519 and ML-KEM-768, 1216 bytes each. */
  readers: Uint8Array[];
  /** SHA-256 of the signer's ML-DSA-65 public key. */
  signerKeyId: Uint8Array;
  /** Signs the given bytes with ML-DSA-65 (empty context). */
  sign: (message: Uint8Array) => Uint8Array | Promise<Uint8Array>;
}
export interface SealedRecord {
  signerKeyId: Uint8Array;
  readers: number;
  /** The bytes the signature covers. */
  signed: Uint8Array;
  signature: Uint8Array;
}
export interface BinarySchema {
  name: string;
  fileIdentifier: string;
  bfbs: Uint8Array;
  indexRules?: string;
  maxRecordBytes?: number;
  /**
   * A newest-N retention policy, stated on purpose: SQL sees only the newest N
   * records of the type. Absent: every stored record is visible (no default bound).
   */
  retainNewest?: number;
  fullText?: boolean;
}
export interface IngestOptions extends QueryOptions {
  /** One opaque signature per input record, in frame order. */
  signatures?: Uint8Array[];
  provider?: string;
  source?: string;
  producer?: string;
  batch?: string;
  timestamp?: number;
}
export class FlatSQL {
  static open(options?: FlatSQLOptions): Promise<FlatSQL>;
  capabilities(): Promise<{unlimitedRelations: boolean}>;
  registerSchema(schema: BinarySchema): Promise<void>;
  /** Frames are [u32 little-endian length][FlatBuffer payload], concatenated. */
  ingest(type: string, frames: Uint8Array, options?: IngestOptions): Promise<Uint8Array>;
  /** Remove records by their original binary payloads; returns an SDS QRP receipt. */
  remove(type: string, frames: Uint8Array, options?: QueryOptions): Promise<Uint8Array>;
  /** QRP request in; chunks of a size-prefixed QRP result stream out. */
  query(request: Uint8Array, options?: QueryOptions): AsyncGenerator<Uint8Array>;
  execute(request: Uint8Array, options?: QueryOptions): Promise<Uint8Array>;
  /**
   * Encrypt a record for its readers. The type is the standard's encrypted type,
   * registered with registerSchema as "EPM_SEALED" with file identifier "#EPM".
   * Returns the size-prefixed encrypted record to ingest or send.
   */
  sealRecord(type: string, record: Uint8Array, options: SealOptions): Promise<Uint8Array>;
  /** The size-prefixed record in the clear, or null when none of the keys opens it. */
  openRecord(type: string, frame: Uint8Array, readerKeys: Uint8Array[]): Promise<Uint8Array | null>;
  /** Who signed an encrypted record, and what to check the signature against. */
  inspectRecord(type: string, frame: Uint8Array): Promise<SealedRecord>;
  surface(options?: QueryOptions): Promise<Uint8Array>;
  setQuota(bytes: number): Promise<void>;
  close(): Promise<void>;
}
