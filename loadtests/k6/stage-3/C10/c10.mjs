// C10: Schema compatibility. The registry and decode parts of the experiment (run.sh calls this; the live part is in run.sh).
//
//   node c10.mjs registry  --repeat R --out DIR [--levels "BACKWARD FULL ..."] [--prefix P]
//       For every change in schemas/changes.json and every level: a throw-away subject <P>-r<R>-<change>-<level> gets
//       the level, base.avsc (and the change's history), then the candidate is TESTED (POST /compatibility ... verbose)
//       and then really REGISTERED (POST /subjects/.../versions), so I see both answers of the registry: the verdict
//       with its reasons, and the HTTP status / error code a producer or a deploy step would get. One line per
//       (change, level) in DIR/registry.tsv, the raw answers in DIR/captures/registry/r<R>/<change>.<level>.json.
//
//   node c10.mjs decode    --repeat R --out DIR [--copies N] [--prefix P]
//       The bypass: for every change a throw-away subject at NONE takes base.avsc, the history and the candidate (the
//       registry checks nothing), so the incompatible bytes really exist with real registry ids. Then I switch the
//       subject back to FULL_TRANSITIVE and test one more harmless version on top (does the history stay poisoned?).
//       Then each reader decodes each writer's records the way packages/schema EventSerde does it: fetch the writer
//       schema BY ID from the registry, reader.createResolver(writer), fromBuffer(body, resolver) per record.
//         old_on_new  reader = base.avsc,   writer = the candidate   (an old consumer meets new data)
//         new_on_old  reader = candidate,   writer = base.avsc       (a new consumer meets old data, e.g. a replay)
//       Per cell: records ok / failed, where it failed (resolver = the whole writer version is unreadable, record =
//       only some records), the first error text, writer fields that no reader field receives (dropped) and reader
//       fields filled from their default (defaulted). One line per cell in DIR/decode.tsv.
//
//   node c10.mjs ci-dirs   --out DIR [--levels "FULL_TRANSITIVE BACKWARD"]
//       Writes one SCHEMAS_DIR per (change, level) for the REAL CI tool (tools/schema-check check --candidate ...):
//       DIR/<change>.<level>/subjects.json with events.raw-value = base (+ history) under that level, plus the .avsc files.
//
//   node c10.mjs live-dir  --out DIR --subject S --files "a.avsc b.avsc"
//       A SCHEMAS_DIR for one ingest-api / consumer-sink of the live part: subjects.json { S: files } (the last file
//       is what the process writes or reads with). Files are relative to the repo's schemas/ or to this folder.
//
//   node c10.mjs register  --subject S --level L --files "events/v1.avsc events/v2.avsc"   (live part setup)
//   node c10.mjs drop      --prefix P          hard-deletes every subject that starts with P (cleanup)
//
// Env: SCHEMA_REGISTRY_URL (default http://localhost:8081). Exit 0 ok, 2 registry unreachable or another error.
// Uses the repo's own registry client (packages/schema/dist, build it first) and the same avsc version as the services.

import { createRequire } from 'node:module';
import { copyFileSync, mkdirSync, readFileSync, writeFileSync, appendFileSync, existsSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';

const HERE = dirname(fileURLToPath(import.meta.url));
const REPO = resolve(HERE, '../../../..');
const SCHEMA_PKG = resolve(REPO, 'packages/schema');
const { RegistryClient, RegistryHttpError, encodeWire, decodeWire } = await import(pathToFileURL(resolve(SCHEMA_PKG, 'dist/index.js')).href);
const avsc = createRequire(resolve(SCHEMA_PKG, 'package.json'))('avsc');

const URL_ = process.env.SCHEMA_REGISTRY_URL || 'http://localhost:8081';
const client = new RegistryClient({ url: URL_, timeoutMs: 10_000 });
const C10 = resolve(HERE, 'schemas');
const manifest = JSON.parse(readFileSync(resolve(C10, 'changes.json'), 'utf8'));
const text = (file) => JSON.stringify(JSON.parse(readFileSync(resolve(C10, file), 'utf8'))); // what the registry gets
const parsed = (file) => JSON.parse(readFileSync(resolve(C10, file), 'utf8'));
const oneLine = (s) => String(s ?? '').replace(/\s+/g, ' ').replace(/\t/g, ' ').trim();

function args(argv) {
  const o = { _: [] };
  for (let i = 0; i < argv.length; i++) {
    if (argv[i].startsWith('--')) o[argv[i].slice(2)] = argv[i + 1]?.startsWith('--') || argv[i + 1] === undefined ? 'true' : argv[++i];
    else o._.push(argv[i]);
  }
  return o;
}

// A subject name the registry accepts and I can find again: lower case, letters, digits and dashes.
const subj = (...parts) => parts.join('-').toLowerCase().replace(/[^a-z0-9.-]/g, '-');

async function cleanSubject(s) {
  await client.deleteSubject(s, true).catch(() => undefined);
}

/** register() that returns the registry's answer instead of throwing on a 4xx. */
async function tryRegister(subject, schema) {
  try {
    const { id } = await client.register(subject, schema);
    return { http: 200, id, error_code: '', message: '' };
  } catch (e) {
    if (e instanceof RegistryHttpError) return { http: e.status, id: '', error_code: e.errorCode ?? '', message: e.message };
    throw e;
  }
}

function appendTsv(file, header, row) {
  if (!existsSync(file)) writeFileSync(file, header.join('\t') + '\n');
  appendFileSync(file, row.map((v) => oneLine(v === undefined ? '' : v)).join('\t') + '\n');
}

// ---------------------------------------------------------------- registry
async function registryPart(o) {
  const levels = (o.levels || manifest.levels.join(' ')).split(/\s+/).filter(Boolean);
  const rep = o.repeat || '1';
  const prefix = o.prefix || 'c10';
  const capDir = resolve(o.out, 'captures/registry', `r${rep}`);
  mkdirSync(capDir, { recursive: true });
  const tsv = resolve(o.out, 'registry.tsv');
  const header = ['repeat', 'change', 'level', 'predicted', 'test_compatible', 'match', 'register_http', 'register_error_code', 'register_id', 'history_ok', 'n_messages', 'first_message'];
  let mismatches = 0;
  for (const c of manifest.changes) {
    for (const level of levels) {
      const s = subj(prefix, `r${rep}`, c.id, level);
      await cleanSubject(s);
      const cap = { subject: s, level, change: c.id, history: [] };
      try {
        await client.setCompatibility(s, level);
        let historyOk = true;
        for (const f of [manifest.base, ...(c.history ?? [])]) {
          const r = await tryRegister(s, text(f));
          cap.history.push({ file: f, ...r });
          if (r.http !== 200) historyOk = false;
        }
        const t = await client.testCompatibility(s, text(c.file));
        const reg = await tryRegister(s, text(c.file));
        cap.test = t;
        cap.register = reg;
        const predicted = c.predicted?.[level];
        const match = predicted === undefined ? 'NA' : predicted === t.compatible ? 'yes' : 'NO';
        if (match === 'NO') mismatches++;
        appendTsv(tsv, header, [rep, c.id, level, predicted ?? 'NA', t.compatible, match, reg.http, reg.error_code, reg.id, historyOk, t.messages.length, t.messages[0] ?? '']);
        console.log(`  ${match === 'NO' ? '!!' : '  '} ${c.id.padEnd(26)} ${level.padEnd(20)} ${t.compatible ? 'accepted' : 'REJECTED'}  register HTTP ${reg.http}${reg.error_code ? ` (${reg.error_code})` : ''}  predicted ${predicted ? 'accepted' : 'rejected'}`);
      } finally {
        writeFileSync(resolve(capDir, `${c.id}.${level}.json`), JSON.stringify(cap, null, 2) + '\n');
        await cleanSubject(s);
      }
    }
  }
  console.log(`  registry part: ${manifest.changes.length} changes x ${levels.length} levels, ${mismatches} verdict(s) differ from the prediction`);
}

// ---------------------------------------------------------------- decode
/** Writer field name -> reader field that receives it (by name or reader alias), as Avro resolution does. */
function fieldMap(readerSchema, writerSchema) {
  const w = new Set(writerSchema.fields.map((f) => f.name));
  const received = new Set();
  const defaulted = [];
  for (const rf of readerSchema.fields) {
    const names = [rf.name, ...(rf.aliases ?? [])].filter((n) => w.has(n));
    if (names.length) received.add(names[0]);
    else defaulted.push(rf.name);
  }
  return { dropped: [...w].filter((n) => !received.has(n)), defaulted };
}

function recordsFor(writerSchema, overrides, copies) {
  const out = [];
  for (const ov of overrides) {
    const r = {};
    for (const f of writerSchema.fields) r[f.name] = f.name in ov ? ov[f.name] : manifest.sample[f.name];
    for (let i = 0; i < copies; i++) out.push(r);
  }
  return out;
}

async function decodeCell(readerFile, writerId, writerRecords) {
  const reader = avsc.Type.forSchema(parsed(readerFile));
  // The writer schema comes from the registry by id, exactly like EventSerde.prefetch() (never from a local file).
  const writer = avsc.Type.forSchema(JSON.parse(await client.getSchemaById(writerId)));
  const bufs = writerRecords.map((r) => encodeWire(writerId, writer.toBuffer(r)));
  let resolver;
  try {
    resolver = reader.createResolver(writer);
  } catch (e) {
    return { ok: 0, failed: bufs.length, stage: 'resolver', error: e.message };
  }
  let ok = 0;
  let failed = 0;
  let error = '';
  for (const b of bufs) {
    try {
      const { body } = decodeWire(b);
      reader.fromBuffer(body, resolver);
      ok++;
    } catch (e) {
      failed++;
      error ||= e.message;
    }
  }
  return { ok, failed, stage: failed ? 'record' : '', error };
}

async function decodePart(o) {
  const rep = o.repeat || '1';
  const prefix = o.prefix || 'c10';
  const copies = Number(o.copies || 100);
  const tsv = resolve(o.out, 'decode.tsv');
  const header = ['repeat', 'change', 'cell', 'reader', 'writer_id', 'records', 'ok', 'failed', 'stage', 'predicted', 'match', 'dropped', 'defaulted', 'bypass_registered', 'next_ok_after_bypass', 'error'];
  const capDir = resolve(o.out, 'captures/decode', `r${rep}`);
  mkdirSync(capDir, { recursive: true });
  let mismatches = 0;
  for (const c of manifest.changes) {
    const s = subj(prefix, `r${rep}`, 'dec', c.id);
    await cleanSubject(s);
    const cap = { subject: s, change: c.id };
    try {
      await client.setCompatibility(s, 'NONE');
      const ids = {};
      for (const f of [manifest.base, ...(c.history ?? []), c.file]) ids[f] = await tryRegister(s, text(f));
      cap.registered = ids;
      const bypass = ids[c.file].http === 200 && ids[manifest.base].http === 200;
      // Back to the project's level, then one more harmless version (the candidate + an optional field): it is checked
      // against EVERY earlier version, the bypassed one included.
      await client.setCompatibility(s, 'FULL_TRANSITIVE');
      const next = parsed(c.file);
      next.fields.push({ name: 'c10_note', type: ['null', 'string'], default: null });
      const nt = await client.testCompatibility(s, JSON.stringify(next));
      cap.next_after_bypass = nt;
      const cells = [
        { cell: 'old_on_new', reader: manifest.base, writer: c.file, recs: c.records, pred: c.old_on_new },
        { cell: 'new_on_old', reader: c.file, writer: manifest.base, recs: [{}], pred: c.new_on_old },
      ];
      cap.cells = [];
      for (const x of cells) {
        if (!bypass) {
          appendTsv(tsv, header, [rep, c.id, x.cell, x.reader, '', 0, 0, 0, 'not_registered', x.pred, 'NA', '', '', false, nt.compatible, 'bypass registration failed']);
          continue;
        }
        const wid = ids[x.writer].id;
        const wSchema = parsed(x.writer);
        const r = await decodeCell(x.reader, wid, recordsFor(wSchema, x.recs, copies));
        const fm = fieldMap(parsed(x.reader), wSchema);
        const got = r.failed === 0 ? 'ok' : r.ok === 0 ? 'fail' : 'partial';
        const match = got === x.pred ? 'yes' : 'NO';
        if (match === 'NO') mismatches++;
        cap.cells.push({ ...x, writer_id: wid, ...r, ...fm });
        appendTsv(tsv, header, [rep, c.id, x.cell, x.reader, wid, r.ok + r.failed, r.ok, r.failed, r.stage, x.pred, match, fm.dropped.join(','), fm.defaulted.join(','), bypass, nt.compatible, r.error]);
        console.log(`  ${match === 'NO' ? '!!' : '  '} ${c.id.padEnd(26)} ${x.cell}  ${got.padEnd(7)} ${r.ok}/${r.ok + r.failed} ok${r.stage ? ` (fails at ${r.stage})` : ''}  predicted ${x.pred}${r.error ? `  - ${oneLine(r.error).slice(0, 90)}` : ''}`);
      }
    } finally {
      writeFileSync(resolve(capDir, `${c.id}.json`), JSON.stringify(cap, null, 2) + '\n');
      await cleanSubject(s);
    }
  }
  console.log(`  decode part: ${manifest.changes.length} changes x 2 cells, ${mismatches} cell(s) differ from the prediction`);
}

// ---------------------------------------------------------------- dirs for the real CI tool and the services
function copySchema(srcRoot, file, dstRoot) {
  const dst = resolve(dstRoot, file);
  mkdirSync(dirname(dst), { recursive: true });
  copyFileSync(resolve(srcRoot, file), dst);
}

function ciDirs(o) {
  const levels = (o.levels || 'FULL_TRANSITIVE BACKWARD').split(/\s+/).filter(Boolean);
  for (const c of manifest.changes) {
    for (const level of levels) {
      const d = resolve(o.out, `${c.id}.${level}`);
      mkdirSync(d, { recursive: true });
      const files = [manifest.base, ...(c.history ?? [])];
      for (const f of [...files, c.file]) copySchema(C10, f, d);
      writeFileSync(resolve(d, 'subjects.json'), JSON.stringify({ subjects: { 'events.raw-value': { files, compatibility: level } } }, null, 2) + '\n');
      console.log(`${c.id}\t${level}\t${d}\t${c.file}\t${c.predicted?.[level] ?? 'NA'}`);
    }
  }
}

function liveDir(o) {
  const files = o.files.split(/\s+/).filter(Boolean);
  mkdirSync(o.out, { recursive: true });
  for (const f of files) copySchema(existsSync(resolve(REPO, 'schemas', f)) ? resolve(REPO, 'schemas') : C10, f, o.out);
  writeFileSync(resolve(o.out, 'subjects.json'), JSON.stringify({ subjects: { [o.subject]: { files, compatibility: 'FULL_TRANSITIVE' } } }, null, 2) + '\n');
}

async function registerFiles(o) {
  const files = o.files.split(/\s+/).filter(Boolean);
  await client.setCompatibility(o.subject, o.level || 'FULL_TRANSITIVE');
  for (const f of files) {
    const root = existsSync(resolve(REPO, 'schemas', f)) ? resolve(REPO, 'schemas') : C10;
    const r = await tryRegister(o.subject, JSON.stringify(JSON.parse(readFileSync(resolve(root, f), 'utf8'))));
    console.log(`${f}\t${r.http}\t${r.id}\t${oneLine(r.message)}`);
    if (r.http !== 200) return 1;
  }
  return 0;
}

async function dropPrefix(o) {
  if (!o.prefix || o.prefix.length < 4) throw new Error('drop needs --prefix (at least 4 characters)');
  const res = await fetch(`${URL_}/subjects`, { signal: AbortSignal.timeout(10_000) });
  const all = await res.json();
  for (const s of all.filter((x) => x.startsWith(o.prefix))) await cleanSubject(s);
}

const o = args(process.argv.slice(2));
const cmd = o._[0];
const run = {
  registry: () => registryPart(o),
  decode: () => decodePart(o),
  'ci-dirs': () => ciDirs(o),
  'live-dir': () => liveDir(o),
  register: () => registerFiles(o),
  drop: () => dropPrefix(o),
}[cmd];
if (!run) {
  console.error('usage: node c10.mjs registry|decode|ci-dirs|live-dir|register|drop [options] (see the top of this file)');
  process.exit(64);
}
Promise.resolve(run()).then(
  (code) => process.exit(typeof code === 'number' ? code : 0),
  (e) => {
    console.error(`c10 error: ${e?.message ?? e}`);
    process.exit(2);
  },
);
