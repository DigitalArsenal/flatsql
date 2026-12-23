// End to end (stack #2418): flatsql_stop(deadlineMs) accounts for every thread
// join and every final serial feed and database checkpoint.
//
// Exercises the real threaded wasm/flatsql.wasm module through a controlled
// slow-sync host (wasm/node-fault.mjs holdSync / setSyncDelayMs) on an actual
// persistent store holding canonical SDS $CAT and $OMM records:
//   1. Bounded stop under held host sync returns FLATSQL_E_BUSY (-6) at the
//      deadline even while final durable checkpoints are in-flight in the host.
//   2. While shutdown is incomplete:
//        - flatsql_init returns FLATSQL_E_BUSY (-6) (fences a new open);
//        - flatsql_start / flatsql_register_type / flatsql_set_quota return
//          FLATSQL_E_STOPPED (-11);
//        - negative/NaN deadlines return FLATSQL_E_ARG (-1);
//        - repeated flatsql_stop returns FLATSQL_E_BUSY (-6), never FLATSQL_OK.
//   3. Releasing slow sync and retrying flatsql_stop completes all durable
//      checkpoints and returns FLATSQL_OK (0); repeated stop is idempotent.
//   4. Zero budget (flatsql_stop(0)) waits without a deadline under slow sync
//      until durable checkpoints complete and returns FLATSQL_OK, after which
//      flatsql_init on the same instance succeeds again.
//   5. FlatSQL.close() under a sync so slow that the stop passes its own 5 s
//      deadline waits for it (stack #3729): no error, every record on reopen.
//   6. Incomplete stop followed by host termination + dropAll power-loss crash
//      preserves every acknowledged CAT and OMM record on reopen (full SQL
//      field readback, _signature, and byte-exact _data), and FlatSQL.close()
//      rejects with FlatSQLError(-6) rather than labeling an incomplete stop OK.
//
// Usage: node scripts/ci-stop-deadline-e2e.mjs
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { performance } from 'node:perf_hooks';
import { FlatcRunner } from 'flatc-wasm/runner';

import { FlatSQL, FlatSQLError } from '../wasm/index.js';
import { createFaultOverlay } from '../wasm/node-fault.mjs';
import { createNodeInstance } from '../wasm/node-host.mjs';

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const pause = () => new Promise((resolve) => setTimeout(resolve, 1));

function join(parts) {
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let at = 0;
  for (const p of parts) {
    out.set(p, at);
    at += p.length;
  }
  return out;
}

function control(entries) {
  return join(entries.map(([tag, value, width]) => {
    let data;
    if (typeof value === 'string') data = encoder.encode(value);
    else if (value instanceof Uint8Array) data = value;
    else {
      data = new Uint8Array(width ?? 4);
      const view = new DataView(data.buffer);
      if (data.length === 8) view.setBigUint64(0, BigInt(value), true);
      else if (data.length === 1) view.setUint8(0, value);
      else view.setUint32(0, value, true);
    }
    const h = new Uint8Array(6);
    const v = new DataView(h.buffer);
    v.setUint16(0, tag, true);
    v.setUint32(2, data.length, true);
    return join([h, data]);
  }));
}

async function compileSchemas() {
  const compiler = await FlatcRunner.init();
  const sdsSchemaDir = new URL('../node_modules/spacedatastandards.org/schema', import.meta.url);
  const dirs = await fs.readdir(sdsSchemaDir, { withFileTypes: true });
  const files = {};
  for (const d of dirs) {
    if (!d.isDirectory()) continue;
    const src = await fs.readFile(new URL(`../node_modules/spacedatastandards.org/schema/${d.name}/main.fbs`, import.meta.url), 'utf8');
    compiler.mountFile(`/schema/${d.name}/main.fbs`, src);
    files[`/schema/${d.name}/main.fbs`] = src;
  }
  compiler.mountFile('/out/.keep', '');
  const bfbs = {};
  for (const code of ['CAT', 'OMM']) {
    const res = compiler.runCommand(['--binary', '--schema', '-o', '/out', `/schema/${code}/main.fbs`]);
    assert.equal(res.code, 0, `${code} bfbs: ${res.stderr}`);
    bfbs[code] = compiler.readFile('/out/main.bfbs');
  }
  const schemaOf = (code) => ({ entry: `/schema/${code}/main.fbs`, files });
  return { compiler, bfbs, schemaOf };
}

function parseQrpPages(compiler, qrpSchema, stream) {
  const out = [];
  for (let at = 0; at < stream.length;) {
    assert.ok(stream.length - at >= 4, 'truncated QRP length prefix');
    const n = new DataView(stream.buffer, stream.byteOffset + at, 4).getUint32(0, true);
    assert.ok(n >= 8 && n <= stream.length - at - 4, `invalid QRP frame length ${n}`);
    const data = stream.slice(at, at + n + 4);
    out.push(JSON.parse(compiler.generateJSON(qrpSchema, { path: 'page.bin', data }, { defaultsJson: true })));
    at += n + 4;
  }
  assert.ok(out.length > 0, 'empty QRP stream');
  return out;
}

function qrpRows(compiler, qrpSchema, stream) {
  return parseQrpPages(compiler, qrpSchema, stream).flatMap((p) => p.ROWS ?? []).map((r) => r.CELLS);
}

// Low-level C ABI wrapper over createNodeInstance so we can call flatsql_stop,
// flatsql_init, flatsql_start, flatsql_register_type, and mailbox ops directly
// on the exact threaded wasm/flatsql.wasm guest.
class RawEngine {
  constructor(host, layout) {
    this.host = host;
    this.layout = layout;
    this.u8 = new Uint8Array(host.memory.buffer);
    this.i32 = new Int32Array(host.memory.buffer);
    this.u64 = new BigUint64Array(host.memory.buffer);
    this.view = new DataView(host.memory.buffer);
  }
  static makeConfig(storePath = '/store') {
    const req = 8 * 1024 * 1024;
    return control([
      [1, storePath], [2, 1, 1], [3, 1], [4, 1], [5, 1], [6, 1], [7, 2], [8, 4],
      [9, req], [10, req], [11, 256 * 1024], [20, 384 * 1024 * 1024, 8],
      [21, 8], [23, 16], [25, 16 * 1024 * 1024, 8], [26, 128 * 1024 * 1024, 8],
      [27, 192 * 1024 * 1024, 8], [48, 32 * 1024 * 1024, 8], [52, 32 * 1024 * 1024, 8],
    ]);
  }
  static makeTypeSpec(name, fileIdentifier, bfbs) {
    return control([
      [1, name], [2, fileIdentifier], [3, bfbs], [4, ''], [5, 16 * 1024 * 1024, 8],
      [6, 4 * 1024 * 1024, 8], [7, 3], [8, 4096], [10, 0], [12, 0, 1], [13, 1, 1],
    ]);
  }
  static async open(wasmBytes, { root, fault }) {
    const host = await createNodeInstance(wasmBytes, { root, fault, maximumPages: 8192 });
    const cfg = RawEngine.makeConfig();
    const pCfg = await host.write(cfg);
    let initRc;
    try { initRc = await host.call('flatsql_init', pCfg, cfg.length); }
    finally { await host.call('flatsql_free', pCfg); }
    assert.equal(initRc, 0, `flatsql_init failed: ${initRc}`);
    const pLayout = await host.call('flatsql_alloc', 640);
    assert.ok(pLayout > 0);
    let layout;
    try {
      assert.equal(await host.call('flatsql_layout', pLayout), 640);
      layout = new DataView((await host.read(pLayout, 640)).buffer);
    } finally {
      await host.call('flatsql_free', pLayout);
    }
    const started = await host.start();
    assert.ok(started > 0, `flatsql_start failed: ${started}`);
    return new RawEngine(host, layout);
  }
  async withBytes(data, fn) {
    const p = await this.host.write(data);
    try { return await fn(p); }
    finally { await this.host.call('flatsql_free', p); }
  }
  async registerType(name, fileIdentifier, bfbs) {
    const spec = RawEngine.makeTypeSpec(name, fileIdentifier, bfbs);
    return this.withBytes(spec, (p) => this.host.call('flatsql_register_type', p, spec.length));
  }
  async initAgain() {
    const cfg = RawEngine.makeConfig();
    return this.withBytes(cfg, (p) => this.host.call('flatsql_init', p, cfg.length));
  }
  #get(off) { return this.layout.getUint32(off, true); }
  #wake(cls) {
    for (let i = 0; i < this.#get(120); ++i) {
      if (this.#get(128 + i * 4) === cls) {
        const bell = this.#get(384 + i * 4) >>> 2;
        Atomics.add(this.i32, bell, 1);
        Atomics.notify(this.i32, bell);
      }
    }
  }
  #enqueue(cls, slot) {
    const i = cls - 1;
    const enq = this.#get(88 + i * 4) >>> 3;
    const mask = BigInt(this.#get(72 + i * 4));
    let pos = Atomics.load(this.u64, enq);
    for (;;) {
      const cell = this.#get(56 + i * 4) + Number(pos & mask) * 16;
      const seq = Atomics.load(this.u64, cell >>> 3);
      if (seq < pos) return false;
      if (seq === pos && Atomics.compareExchange(this.u64, enq, pos, pos + 1n) === pos) {
        this.view.setUint32(cell + 8, slot, true);
        Atomics.store(this.u64, cell >>> 3, pos + 1n);
        return true;
      }
      pos = Atomics.load(this.u64, enq);
    }
  }
  async runMailbox(op, request, { records = false } = {}) {
    const cls = op < 10 ? 1 : 2;
    const pool = cls === 1 ? 0 : 1;
    const first = pool ? this.#get(16) : 0;
    const count = this.#get(16 + pool * 4);
    const base = this.#get(24 + pool * 4);
    const stride = this.#get(32 + pool * 4);
    const capacity = this.#get(40 + pool * 4);
    const ringSize = this.#get(48 + pool * 4);
    let h = 0, slot = 0;
    for (;;) {
      for (let i = 0; i < count; ++i) {
        const a = base + i * stride;
        if (Atomics.compareExchange(this.i32, a >>> 2, 0, 1) === 0) {
          h = a;
          slot = first + i;
          break;
        }
      }
      if (h) break;
      await pause();
    }
    const ring = h + 448 + capacity;
    const state = h >>> 2;
    const parts = [];
    const read = () => {
      const head = Atomics.load(this.u64, (h + 72) >>> 3);
      const tail = Atomics.load(this.u64, (h + 80) >>> 3);
      if (head === tail) return false;
      const n = Number(tail - head);
      const at = Number(head & BigInt(ringSize - 1));
      const take = Math.min(n, 65536);
      const a = Math.min(take, ringSize - at);
      const out = new Uint8Array(take);
      out.set(this.u8.subarray(ring + at, ring + at + a));
      if (a < take) out.set(this.u8.subarray(ring, ring + take - a), a);
      Atomics.store(this.u64, (h + 72) >>> 3, head + BigInt(take));
      Atomics.add(this.i32, (h + 12) >>> 2, 1);
      this.#wake(cls);
      parts.push(out);
      return true;
    };
    try {
      this.u8.fill(0, h + 4, h + 448);
      this.u8.set(request, h + 448);
      this.view.setUint32(h + 16, op, true);
      this.view.setUint32(h + 20, cls, true);
      this.view.setUint32(h + 24, records ? 1 : 0, true);
      this.view.setUint32(h + 28, request.length, true);
      this.view.setBigUint64(h + 64, BigInt(16 * 1024 * 1024), true);
      Atomics.store(this.i32, state, 2);
      while (!this.#enqueue(cls, slot)) await pause();
      this.#wake(cls);
      for (;;) {
        assert.ok(!this.host.faulted(), 'FlatSQL guest faulted during mailbox op');
        if (read()) continue;
        if (Atomics.load(this.i32, state) === 5) {
          const status = this.view.getInt32(h + 88, true);
          if (status < 0) {
            const errLen = Math.min(256, this.view.getUint32(h + 92, true));
            throw new FlatSQLError(status, decoder.decode(this.u8.slice(h + 144, h + 144 + errLen)));
          }
          break;
        }
        await pause();
      }
    } finally {
      if (!this.host.faulted()) Atomics.store(this.i32, state, 0);
    }
    return join(parts);
  }
  async ingest(type, frames, { provider, source, batch, producer, timestamp, signature }) {
    const sigHeader = new Uint8Array(4);
    new DataView(sigHeader.buffer).setUint32(0, 1, true);
    const sigLen = new Uint8Array(2);
    new DataView(sigLen.buffer).setUint16(0, signature.length, true);
    const meta = control([
      [1, type],
      [50, producer],
      [51, control([[1, provider], [2, source], [4, batch]])],
      [55, join([sigHeader, sigLen, signature])],
      [54, timestamp, 8],
    ]);
    const req = await this.withBytes(frames, (f) => this.withBytes(meta, async (m) => {
      const out = await this.host.call('flatsql_alloc', 8);
      assert.ok(out > 0);
      let prepared = 0;
      try {
        const rc = await this.host.call('flatsql_record_request', 1, f, frames.length, m, meta.length, out, out + 4);
        assert.equal(rc, 0, `flatsql_record_request failed: ${rc}`);
        const dv = new DataView((await this.host.read(out, 8)).buffer);
        prepared = dv.getUint32(0, true);
        return await this.host.read(prepared, dv.getUint32(4, true));
      } finally {
        if (prepared) await this.host.call('flatsql_free', prepared);
        await this.host.call('flatsql_free', out);
      }
    }));
    return this.runMailbox(1, req);
  }
  async execute(qrpRequest, options = {}) {
    return this.runMailbox(30, qrpRequest, options);
  }
}

const started = performance.now();
const wasmBytes = new Uint8Array(await fs.readFile(new URL('../wasm/flatsql.wasm', import.meta.url)));
const { compiler, bfbs, schemaOf } = await compileSchemas();
const qrpSchema = schemaOf('QRP');
const catSchema = schemaOf('CAT');
const ommSchema = schemaOf('OMM');

const makeQrp = (sql) => compiler.generateBinary(
  qrpSchema,
  JSON.stringify({ SQL: sql, REPRESENTATION: 'FlatBuffer' }),
  { sizePrefix: true, unknownJson: false, strictJson: true },
);

function makeBatch(id) {
  const catObj = {
    OBJECT_NAME: `ISS-STOP-${id}`,
    OBJECT_ID: `1998-067A-${id}`,
    NORAD_CAT_ID: 25544 + id,
    OBJECT_TYPE: 'PAYLOAD',
    OPS_STATUS_CODE: 'OPERATIONAL',
    LAUNCH_DATE: '1998-11-20',
    LAUNCH_SITE: 'TYMSC',
  };
  const ommObj = {
    CCSDS_OMM_VERS: 3.0,
    CREATION_DATE: '2026-12-21T00:00:00Z',
    ORIGINATOR: 'SDN-STOP-E2E',
    OBJECT_NAME: `ISS-STOP-${id}`,
    OBJECT_ID: `1998-067A-${id}`,
    CENTER_NAME: 'EARTH',
    EPOCH: `2026-12-21T0${id}:00:00Z`,
    MEAN_MOTION: 15.5 + id * 0.01,
    ECCENTRICITY: 0.0005 + id * 0.0001,
    INCLINATION: 51.64,
    RA_OF_ASC_NODE: 120.25 + id,
    ARG_OF_PERICENTER: 45.5 + id,
    MEAN_ANOMALY: 10.25 + id,
    CLASSIFICATION_TYPE: 'U',
    NORAD_CAT_ID: 25544 + id,
    ELEMENT_SET_NO: 999,
    REV_AT_EPOCH: 42000 + id,
    BSTAR: 0.00012,
  };
  return {
    id,
    catObj,
    ommObj,
    catFrame: compiler.generateBinary(catSchema, JSON.stringify(catObj), { sizePrefix: true, unknownJson: false, strictJson: true }),
    ommFrame: compiler.generateBinary(ommSchema, JSON.stringify(ommObj), { sizePrefix: true, unknownJson: false, strictJson: true }),
    catSig: new Uint8Array([0xca, 0x70, id]),
    ommSig: new Uint8Array([0x0a, 0xaa, id]),
  };
}

async function verifyStoreContents(execFn, batches) {
  const catRows = qrpRows(compiler, qrpSchema, await execFn(makeQrp(
    'SELECT OBJECT_NAME, OBJECT_ID, NORAD_CAT_ID, LAUNCH_DATE, LAUNCH_SITE, _signature FROM CAT ORDER BY NORAD_CAT_ID',
  )));
  assert.equal(catRows.length, batches.length, `expected ${batches.length} CAT rows`);
  for (let i = 0; i < batches.length; i += 1) {
    const b = batches[i];
    const r = catRows[i];
    assert.equal(r[0].TEXT_VALUE, b.catObj.OBJECT_NAME);
    assert.equal(r[1].TEXT_VALUE, b.catObj.OBJECT_ID);
    assert.equal(r[2].INT_VALUE, b.catObj.NORAD_CAT_ID);
    assert.equal(r[3].TEXT_VALUE, b.catObj.LAUNCH_DATE);
    assert.equal(r[4].TEXT_VALUE, b.catObj.LAUNCH_SITE);
    assert.deepEqual(r[5].BYTES_VALUE, Array.from(b.catSig));
  }
  const catRaw = await execFn(makeQrp('SELECT _data FROM CAT ORDER BY NORAD_CAT_ID'), { records: true });
  assert.deepEqual(catRaw, join(batches.map((b) => b.catFrame)), 'CAT _data bytes must match verbatim');

  const ommRows = qrpRows(compiler, qrpSchema, await execFn(makeQrp(
    'SELECT OBJECT_NAME, OBJECT_ID, NORAD_CAT_ID, EPOCH, MEAN_MOTION, INCLINATION, BSTAR, _signature FROM OMM ORDER BY NORAD_CAT_ID',
  )));
  assert.equal(ommRows.length, batches.length, `expected ${batches.length} OMM rows`);
  for (let i = 0; i < batches.length; i += 1) {
    const b = batches[i];
    const r = ommRows[i];
    assert.equal(r[0].TEXT_VALUE, b.ommObj.OBJECT_NAME);
    assert.equal(r[1].TEXT_VALUE, b.ommObj.OBJECT_ID);
    assert.equal(r[2].INT_VALUE, b.ommObj.NORAD_CAT_ID);
    assert.equal(r[3].TEXT_VALUE, b.ommObj.EPOCH);
    assert.ok(Math.abs(r[4].FLOAT_VALUE - b.ommObj.MEAN_MOTION) < 1e-12);
    assert.ok(Math.abs(r[5].FLOAT_VALUE - b.ommObj.INCLINATION) < 1e-12);
    assert.ok(Math.abs(r[6].FLOAT_VALUE - b.ommObj.BSTAR) < 1e-12);
    assert.deepEqual(r[7].BYTES_VALUE, Array.from(b.ommSig));
  }
  const ommRaw = await execFn(makeQrp('SELECT _data FROM OMM ORDER BY NORAD_CAT_ID'), { records: true });
  assert.deepEqual(ommRaw, join(batches.map((b) => b.ommFrame)), 'OMM _data bytes must match verbatim');
}

const root = await fs.mkdtemp(path.join(os.tmpdir(), 'flatsql-stop-deadline-e2e-'));
const batch1 = makeBatch(1);
const batch2 = makeBatch(2);
const batch3 = makeBatch(3);

try {
  // ---- Phase 1: Held host sync -> E_BUSY at deadline, fencing, repeated stop, retry to OK ----
  {
    const fault = createFaultOverlay();
    const raw = await RawEngine.open(wasmBytes, { root, fault });
    try {
      assert.equal(await raw.registerType('CAT', '$CAT', bfbs.CAT), 0);
      assert.equal(await raw.registerType('OMM', '$OMM', bfbs.OMM), 0);
      await raw.ingest('CAT', batch1.catFrame, {
        provider: 'celestrak', source: 'satcat', batch: 'b1', producer: 'peer-1', timestamp: 1700000001, signature: batch1.catSig,
      });
      await raw.ingest('OMM', batch1.ommFrame, {
        provider: 'celestrak', source: 'gp', batch: 'b1', producer: 'peer-1', timestamp: 1700000001, signature: batch1.ommSig,
      });
      await verifyStoreContents((req, opts) => raw.execute(req, opts), [batch1]);

      const syncsBeforeStop = fault.stats().syncs;
      fault.holdSync(true);

      const t0 = performance.now();
      const rc1 = await raw.host.call('flatsql_stop', 150);
      const elapsed1 = performance.now() - t0;
      assert.equal(rc1, -6, `expected FLATSQL_E_BUSY (-6) under held sync, got ${rc1}`);
      assert.ok(elapsed1 >= 130 && elapsed1 < 2000, `stop(150) elapsed ${elapsed1.toFixed(1)} ms out of bounds`);
      assert.ok(fault.stats().syncsInFlight >= 1, 'expected an in-progress storage sync during final checkpoints');

      // Fence check while shutdown is incomplete.
      assert.equal(await raw.initAgain(), -6, 'flatsql_init must return FLATSQL_E_BUSY while prior stop is incomplete');
      assert.equal(await raw.host.call('flatsql_start'), -11, 'flatsql_start must return FLATSQL_E_STOPPED while stopping');
      assert.equal(await raw.registerType('CAT', '$CAT', bfbs.CAT), -11, 'flatsql_register_type must return FLATSQL_E_STOPPED while stopping');
      assert.equal(await raw.host.call('flatsql_set_quota', 0), -11, 'flatsql_set_quota must return FLATSQL_E_STOPPED while stopping');
      assert.equal(await raw.host.call('flatsql_stop', -1), -1, 'negative deadline must return FLATSQL_E_ARG');
      assert.equal(await raw.host.call('flatsql_stop', Number.NaN), -1, 'NaN deadline must return FLATSQL_E_ARG');

      // Repeated stop while still held must stay FLATSQL_E_BUSY (never FLATSQL_OK).
      const t1 = performance.now();
      const rc2 = await raw.host.call('flatsql_stop', 100);
      const elapsed2 = performance.now() - t1;
      assert.equal(rc2, -6, `repeated stop while still blocked must return FLATSQL_E_BUSY, got ${rc2}`);
      assert.ok(elapsed2 >= 80 && elapsed2 < 2000, `repeat stop(100) elapsed ${elapsed2.toFixed(1)} ms out of bounds`);

      // Release slow sync with a controlled delay; retry completes cleanly.
      fault.setSyncDelayMs(40);
      fault.holdSync(false);
      const t2 = performance.now();
      const rc3 = await raw.host.call('flatsql_stop', 10000);
      const elapsed3 = performance.now() - t2;
      assert.equal(rc3, 0, `retry stop after releasing sync must return FLATSQL_OK, got ${rc3}`);
      assert.ok(fault.stats().syncs > syncsBeforeStop, 'final durable checkpoints must perform host syncs');
      assert.equal(fault.stats().syncsInFlight, 0, 'no sync may remain in-flight after FLATSQL_OK');

      // Idempotent stop after completion returns FLATSQL_OK immediately.
      const t3 = performance.now();
      assert.equal(await raw.host.call('flatsql_stop', 50), 0, 'post-completion stop must return FLATSQL_OK');
      assert.ok(performance.now() - t3 < 100, 'idempotent stop should return immediately');
      console.log(`PASS phase 1 (held sync): stop(150)->E_BUSY (${elapsed1.toFixed(0)} ms, inFlight>=1), init fenced (-6), repeat stop(100)->E_BUSY (${elapsed2.toFixed(0)} ms), release+retry->OK (${elapsed3.toFixed(0)} ms, syncs ${syncsBeforeStop}->${fault.stats().syncs})`);
    } finally {
      fault.holdSync(false);
      await raw.host.close();
    }

    // Reopen through public FlatSQL API and verify full CAT + OMM readback.
    const db = await FlatSQL.open({ root });
    try {
      await verifyStoreContents((req, opts) => db.execute(req, opts), [batch1]);
    } finally {
      await db.close();
    }
  }

  // ---- Phase 2: Zero budget (deadlineMs == 0) waits without deadline under slow sync, then lifts init fence ----
  {
    const fault = createFaultOverlay();
    const raw = await RawEngine.open(wasmBytes, { root, fault });
    try {
      await raw.ingest('CAT', batch2.catFrame, {
        provider: 'celestrak', source: 'satcat', batch: 'b2', producer: 'peer-1', timestamp: 1700000002, signature: batch2.catSig,
      });
      await raw.ingest('OMM', batch2.ommFrame, {
        provider: 'celestrak', source: 'gp', batch: 'b2', producer: 'peer-1', timestamp: 1700000002, signature: batch2.ommSig,
      });
      await verifyStoreContents((req, opts) => raw.execute(req, opts), [batch1, batch2]);

      const syncsBefore = fault.stats().syncs;
      fault.setSyncDelayMs(120);
      const t0 = performance.now();
      const rc = await raw.host.call('flatsql_stop', 0);
      const elapsed = performance.now() - t0;
      assert.equal(rc, 0, `zero-budget stop must wait for completion and return FLATSQL_OK, got ${rc}`);
      assert.ok(elapsed >= 200, `zero-budget stop returned too quickly (${elapsed.toFixed(0)} ms) to have waited for slow syncs`);
      assert.ok(fault.stats().syncs > syncsBefore);

      // Once stop completed, flatsql_init on the same instance is no longer fenced.
      fault.setSyncDelayMs(0);
      assert.equal(await raw.initAgain(), 0, 'flatsql_init must succeed after completed stop');
      assert.equal(await raw.host.call('flatsql_stop', 0), 0);
      console.log(`PASS phase 2 (zero budget): stop(0) waited ${elapsed.toFixed(0)} ms under 120 ms/sync -> OK, init unfenced -> OK`);
    } finally {
      await raw.host.close();
    }

    const db = await FlatSQL.open({ root });
    try {
      await verifyStoreContents((req, opts) => db.execute(req, opts), [batch1, batch2]);
    } finally {
      await db.close();
    }
  }

  // ---- Phase 3: Public FlatSQL.close() waits for a stop that is slow but ends (stack #3729) ----
  {
    const fault = createFaultOverlay();
    const db = await FlatSQL.open({ root, fault });
    await db.ingest('CAT', batch3.catFrame, {
      provider: 'celestrak', source: 'satcat', batch: 'b3', producer: 'peer-1', timestamp: 1700000003, signatures: [batch3.catSig],
    });
    fault.holdSync(true);
    const release = setTimeout(() => fault.holdSync(false), 7000);
    const t0 = performance.now();
    try {
      await db.close();
    } finally {
      clearTimeout(release);
      fault.holdSync(false);
    }
    const elapsed = performance.now() - t0;
    assert.ok(elapsed >= 6500 && elapsed < 20000, `FlatSQL.close() took ${elapsed.toFixed(0)} ms for a sync held 7 s`);
    assert.equal(fault.stats().syncsInFlight, 0, 'no sync may remain in-flight after close()');
    console.log(`PASS phase 3 (slow close): FlatSQL.close() waited ${elapsed.toFixed(0)} ms for a sync held 7 s`);
  }

  // ---- Phase 4: Public FlatSQL.close() surfaces E_BUSY under stalled sync + dropAll crash recovery preserves all acked rows ----
  {
    const fault = createFaultOverlay();
    const db = await FlatSQL.open({ root, fault });
    await db.ingest('CAT', batch3.catFrame, {
      provider: 'celestrak', source: 'satcat', batch: 'b3', producer: 'peer-1', timestamp: 1700000003, signatures: [batch3.catSig],
    });
    await db.ingest('OMM', batch3.ommFrame, {
      provider: 'celestrak', source: 'gp', batch: 'b3', producer: 'peer-1', timestamp: 1700000003, signatures: [batch3.ommSig],
    });
    await verifyStoreContents((req, opts) => db.execute(req, opts), [batch1, batch2, batch3]);

    fault.holdSync(true);
    const t0 = performance.now();
    let closeError = null;
    try {
      await db.close();
    } catch (error) {
      closeError = error;
    }
    const elapsed = performance.now() - t0;
    assert.ok(closeError instanceof FlatSQLError, `expected FlatSQLError from incomplete close, got ${closeError}`);
    assert.equal(closeError.status, -6, `expected status -6 (FLATSQL_E_BUSY), got ${closeError.status}`);
    assert.ok(elapsed >= 29000 && elapsed < 45000, `FlatSQL.close() bounded stop elapsed ${elapsed.toFixed(0)} ms out of bounds`);

    // Simulate power loss after host terminated the workers following incomplete stop.
    fault.freeze();
    const crash = fault.crash('dropAll');

    // Reopen cleanly with no fault overlay: every acknowledged batch (1, 2, 3) must survive intact.
    const recovered = await FlatSQL.open({ root });
    try {
      await verifyStoreContents((req, opts) => recovered.execute(req, opts), [batch1, batch2, batch3]);
    } finally {
      await recovered.close();
    }
    console.log(`PASS phase 4 (FlatSQL.close + dropAll recovery): close()->FlatSQLError(-6) in ${elapsed.toFixed(0)} ms, crash(dropAll) undone=${crash.pagesUndone} trunc=${crash.filesTruncated}, reopened all 3 CAT+OMM batches verbatim`);
  }

  console.log(`PASS stop-deadline E2E in ${((performance.now() - started) / 1000).toFixed(1)} s`);
} finally {
  await fs.rm(root, { recursive: true, force: true });
}
