// End to end: encrypted records (SDS $FET). The engine encrypts an $EPM for two
// readers, stores it and answers queries with and without a reader's key. The
// other side of every step is Node's own cryptography: it makes the keys, signs,
// checks the signature and opens the record without the engine.
import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { FlatcRunner } from 'flatc-wasm/runner';
import * as flatbuffers from 'flatbuffers';
import { FET } from 'spacedatastandards.org/lib/js/FET/main.js';
import { FlatSQL } from '../wasm/index.js';

const converter = await FlatcRunner.init(), schema = {};
for (const code of ['EPM', 'QRP']) {
  const source = await fs.readFile(new URL(`../node_modules/spacedatastandards.org/schema/${code}/main.fbs`, import.meta.url), 'utf8');
  schema[code] = { entry: `${code}.fbs`, files: { [`${code}.fbs`]: source } };
  converter.mountFile(`/schemas/${code}.fbs`, source);
}
converter.mountFile('/out/.keep', '');
assert.equal(converter.runCommand(['--binary', '--schema', '-o', '/out', '/schemas/EPM.fbs']).code, 0);
const bfbs = converter.readFile('/out/EPM.bfbs');
const binary = (code, value) => converter.generateBinary(schema[code], JSON.stringify(value), { sizePrefix: true, unknownJson: false, strictJson: true });
const rowsOf = stream => {
  const out = [];
  for (let at = 0; at < stream.length;) {
    const n = new DataView(stream.buffer, stream.byteOffset + at, 4).getUint32(0, true);
    out.push(...JSON.parse(converter.generateJSON(schema.QRP, { path: 'page.bin', data: stream.slice(at, at + n + 4) }, { defaultsJson: true })).ROWS ?? []);
    at += n + 4;
  }
  return out.map(row => row.CELLS);
};

// Keys from Node (OpenSSL).
const raw = (key, field) => Buffer.from(key.export({ format: 'jwk' })[field], 'base64url');
const reader = () => {
  const x = crypto.generateKeyPairSync('x25519'), m = crypto.generateKeyPairSync('ml-kem-768');
  return { x, m, open: Uint8Array.from(Buffer.concat([raw(x.publicKey, 'x'), raw(m.publicKey, 'pub')])),
    secret: Uint8Array.from(Buffer.concat([raw(x.privateKey, 'd'), raw(m.privateKey, 'priv')])) };
};
const ann = reader(), bob = reader(), eve = reader();
const signer = crypto.generateKeyPairSync('ml-dsa-65');
const signerKeyId = Uint8Array.from(crypto.createHash('sha256').update(raw(signer.publicKey, 'pub')).digest());
const sign = message => new Uint8Array(crypto.sign(null, message, signer.privateKey));

// What the format says, done by Node alone.
function openWithNode(frame, { x, m }) {
  const b = Buffer.from(frame.subarray(4)), sha = (alg, ...p) => crypto.createHash(alg).update(Buffer.concat(p)).digest();
  const hkdf = (key, info) => Buffer.from(crypto.hkdfSync('sha256', key, Buffer.alloc(0), info, 32));
  assert.equal(b.toString('latin1', b.length - 4), '$FET');
  const trailer = b.readUInt32LE(b.length - 8), signature = b.readUInt32LE(b.length - 12), fetLen = b.readUInt32LE(b.length - 16);
  assert.equal(signature, 3309);
  const record = Buffer.from(b.subarray(0, b.length - trailer)), at = record.length;
  const fetBytes = b.subarray(at, at + fetLen), tag = b.subarray(at + fetLen, at + fetLen + 16);
  const fet = FET.getRootAsFET(new flatbuffers.ByteBuffer(new Uint8Array(fetBytes))).unpack();
  for (const { HEADER: h, WRAPPED_KEY } of fet.READERS) {
    const eph = Buffer.from(h.EPHEMERAL_PUBLIC_KEY), ct = Buffer.from(h.KEM_CIPHERTEXT);
    const ephemeral = crypto.createPublicKey({ key: { kty: 'OKP', crv: 'X25519', x: eph.toString('base64url') }, format: 'jwk' });
    const shared = sha('sha3-256', crypto.decapsulate(m.privateKey, ct), crypto.diffieHellman({ privateKey: x.privateKey, publicKey: ephemeral }),
      eph, raw(x.publicKey, 'x'), Buffer.from('5c2e2f2f5e5c', 'hex'));
    let key;
    try {
      const d = crypto.createDecipheriv('aes-256-gcm', hkdf(shared, 'space-data-network/record/v1'), Buffer.from(h.NONCE_START));
      d.setAAD(Buffer.concat([Buffer.from('sdn-enc-field-v1'), Buffer.from([0, 0, 1])])); d.setAuthTag(Buffer.from(h.AUTH_TAG));
      key = Buffer.concat([d.update(Buffer.from(WRAPPED_KEY)), d.final()]);
    } catch { continue; }
    assert.deepEqual(sha('sha256', Buffer.from('sdn-record-key/1'), key), Buffer.from(fet.KEY_CHECK));
    const hidden = Buffer.concat(fet.SPANS.map(s => record.subarray(s.OFFSET, s.OFFSET + s.LENGTH)));
    for (const s of fet.SPANS) record.fill(0, s.OFFSET, s.OFFSET + s.LENGTH);
    const d = crypto.createDecipheriv('aes-256-gcm', hkdf(key, Buffer.concat([Buffer.from('flatbuffers-buffer-gcm'), Buffer.alloc(4)])), Buffer.alloc(12));
    d.setAAD(Buffer.concat([record, Buffer.from('sdn-record/1'), sha('sha256', fetBytes)])); d.setAuthTag(tag);
    const plain = Buffer.concat([d.update(hidden), d.final()]);
    let from = 0;
    for (const s of fet.SPANS) { plain.copy(record, s.OFFSET, from, from + s.LENGTH); from += s.LENGTH; }
    record.write('$', 4, 'latin1');
    return record;
  }
  return null;
}

const root = await fs.mkdtemp(path.join(os.tmpdir(), 'flatsql-sealed-e2e-'));
let db;
try {
  db = await FlatSQL.open({ root });
  const register = async () => {
    await db.registerSchema({ name: 'EPM', fileIdentifier: '$EPM', bfbs, fullText: true });
    await db.registerSchema({ name: 'EPM_SEALED', fileIdentifier: '#EPM', bfbs, fullText: true });
  };
  await register();
  const profile = binary('EPM', { DN: 'Zoe Quill', LEGAL_NAME: 'Quill Orbital Works', EMAIL: 'zoe@quill.example', JOB_TITLE: 'Flight dynamics',
    ADDRESS: { COUNTRY: 'Switzerland', LOCALITY: 'Bern' }, KEYS: [{ PUBLIC_KEY: 'a1b2c3', ALGORITHM: 'ML-DSA-65' }], MULTIFORMAT_ADDRESS: ['/ipns/zoe'],
    CONTACT_POINTS: [{ KIND: 'SUPPORT', TELEPHONE: '+41 31 555 01 02' }], REVISION_SEQ: 3 });
  const plain = Buffer.from(profile.subarray(4));
  const sealed = await db.sealRecord('EPM_SEALED', profile, { readers: [ann.open, bob.open], signerKeyId, sign });
  const text = Buffer.from(sealed).toString('latin1');
  for (const secret of ['Zoe', 'Quill', 'quill', 'Flight', 'Bern', 'Switzerland', '555']) assert.ok(!text.includes(secret), secret);
  for (const open of ['a1b2c3', '/ipns/zoe', '#EPM', '$FET']) assert.ok(text.includes(open), open);

  // The signature, and the record itself, without the engine.
  const about = await db.inspectRecord('EPM_SEALED', sealed);
  assert.deepEqual([about.readers, about.signerKeyId], [2, signerKeyId]);
  assert.ok(crypto.verify(null, about.signed, signer.publicKey, about.signature));
  assert.deepEqual(openWithNode(sealed, ann), plain);
  assert.deepEqual(openWithNode(sealed, bob), plain);
  assert.equal(openWithNode(sealed, eve), null);
  assert.deepEqual(await db.openRecord('EPM_SEALED', sealed, [bob.secret]), Uint8Array.from(profile));
  assert.equal(await db.openRecord('EPM_SEALED', sealed, [eve.secret]), null);

  // Stored like any record. In the clear stays possible: the plain type.
  assert.equal(rowsOf(await db.ingest('EPM_SEALED', sealed)).length, 1);
  assert.equal(rowsOf(await db.ingest('EPM', binary('EPM', { DN: 'Open Company', REVISION_SEQ: 1 }))).length, 1);
  await db.ingest('EPM', sealed);   // refused in the receipt: neither type takes the other's records
  await db.ingest('EPM_SEALED', profile);
  const ask = async (sql, options) => {
    for (let i = 0; ; i++) {
      try { return rowsOf(await db.execute(binary('QRP', { SQL: sql, REPRESENTATION: 'FlatBuffer' }), options)); }
      catch (error) { if (![-6, -9].includes(error.status) || i > 200) throw error; await new Promise(r => setTimeout(r, 25)); }
    }
  };
  const check = async () => {
    const sql = 'SELECT DN, EMAIL, REVISION_SEQ FROM EPM_SEALED';
    let [row] = await ask(sql);
    assert.deepEqual([row[0].KIND, row[1].KIND, Number(row[2].INT_VALUE ?? row[2].UINT_VALUE)], ['Null', 'Null', 3]);
    for (const { secret } of [ann, bob]) {
      const mine = { readerKeys: [secret] };
      [row] = await ask(sql, mine);
      assert.deepEqual([row[0].TEXT_VALUE, row[1].TEXT_VALUE], ['Zoe Quill', 'zoe@quill.example']);
      assert.equal((await ask("SELECT DN FROM EPM_SEALED WHERE EMAIL = 'zoe@quill.example'", mine)).length, 1);
      assert.equal((await ask("SELECT DN FROM EPM_SEALED WHERE _search MATCH 'orbital'", mine)).length, 1);
      assert.deepEqual(await db.execute(binary('QRP', { SQL: 'SELECT _data FROM EPM_SEALED', REPRESENTATION: 'FlatBuffer' }), { records: true, ...mine }), Uint8Array.from(profile));
    }
    [row] = await ask(sql, { readerKeys: [eve.secret] });
    assert.equal(row[0].KIND, 'Null');
    assert.equal((await ask("SELECT DN FROM EPM_SEALED WHERE EMAIL = 'zoe@quill.example'")).length, 0);
    assert.equal((await ask("SELECT DN FROM EPM_SEALED WHERE _search MATCH 'orbital'")).length, 0);
    assert.deepEqual((await ask('SELECT DN FROM EPM')).map(r => r[0].TEXT_VALUE), ['Open Company']);
    assert.equal((await ask('SELECT _cid FROM EPM_SEALED')).length, 1);
    await assert.rejects(ask(sql, { readerKeys: [ann.secret.subarray(1)] }), TypeError);
  };
  await check();
  await db.close(); db = await FlatSQL.open({ root }); await register();
  await check();
  await db.close(); db = undefined;

  // Nothing on the disk holds the details or a key.
  const files = (await fs.readdir(root, { recursive: true, withFileTypes: true })).filter(f => f.isFile());
  let size = 0, seen = 0;
  for (const f of files) {
    const data = await fs.readFile(path.join(f.parentPath, f.name));
    size += data.length; seen += data.includes('Open Company');
    for (const secret of ['Zoe Quill', 'zoe@quill', 'orbital', 'Orbital Works', Buffer.from(ann.secret), Buffer.from(bob.secret), Buffer.from(ann.secret.subarray(32))])
      assert.ok(!data.includes(secret), `${f.name} holds something encrypted`);
  }
  assert.ok(seen > 0, 'the search sees what is stored in the clear');
  console.log(`Encrypted records verified: ${plain.length} bytes in the clear, ${sealed.length} encrypted for two readers; ${files.length} files (${size} bytes) hold no detail and no key`);
} finally { if (db) await db.close().catch(() => {}); await fs.rm(root, { recursive: true, force: true }); }
