#!/usr/bin/env node
/** Owned SQLite/files harness; never opens a live mesh. No git required.
 * node scripts/benchmark-bridge-observer.mjs --bridge-source=/path/to/bridge.ts --out=/path/result.json
 * Counts/times real flushes and snapshots via build-time observation only. The notifier,
 * capture/fences, SQLite queries, file readers, hashes and return values are unmodified.
 * Observer CPU = process.cpuUsage around each synchronous flush (excludes fixture/writer,
 * baseline subscription, event-loop idle and transport). Coincident process/GC CPU inside
 * the interval is included. Snapshot wall time covers its body, not an earlier lease probe.
 * Rates are normalized from a fixed 12-second workload, not a live per-minute measurement.
 */
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createHash } from 'node:crypto';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';
import { build } from 'esbuild';
const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const args = Object.fromEntries(process.argv.slice(2).map(arg => { const at = arg.indexOf('='); assert(at > 2); return [arg.slice(2, at), arg.slice(at + 1)]; }));
const source = fs.readFileSync(args['bridge-source'] ?? path.join(repo, 'src/mesh/bridge.ts'), 'utf8');
const sha = value => createHash('sha256').update(value).digest('hex');
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-observer-'));
const bundle = path.join(scratch, 'observer.mjs');
const replace = (text, anchor, value) => { assert.equal(text.split(anchor).length, 2, anchor); return text.replace(anchor, value); };
const snapshotAnchor = source.match(/const snapshot = [^\n]+ => \{/)[0];
let instrumented = replace(source, snapshotAnchor, snapshotAnchor + ' const finish = globalThis.__observerSnapshot(); try {');
// Close the snapshot's try/finally at its unique boundary.
instrumented = replace(instrumented, '\n    };\n    // A WAL write', '\n    } finally { finish(); } };\n    // A WAL write');
instrumented = replace(instrumented, 'const flush = (): void => {', 'const flush = (): void => { const finish = globalThis.__observerFlush(); try {');
instrumented = replace(instrumented, '\n    };\n    // A fixed short window', '\n    } finally { finish(); } };\n    // A fixed short window');
await build({ stdin: { contents: 'export { StoreBridgeSide } from "observer-bridge"; export { MeshStore } from "./src/mesh/store.ts"; export { writeHostLease } from "./src/topology/host-leases.ts"; export { writeParticipantFile } from "./src/topology/participant-files.ts";', resolveDir: repo, loader: 'ts' }, outfile: bundle, bundle: true, platform: 'node', format: 'esm', target: 'node24', plugins: [{ name: 'observer', setup(b) { b.onResolve({ filter: /^observer-bridge$/ }, () => ({ path: 'bridge', namespace: 'observer' })); b.onLoad({ filter: /.*/, namespace: 'observer' }, () => ({ contents: instrumented, loader: 'ts', resolveDir: path.join(repo, 'src/mesh') })); } }] });
const { StoreBridgeSide, MeshStore, writeHostLease, writeParticipantFile } = await import(pathToFileURL(bundle).href);
let active;
globalThis.__observerFlush = () => { const current = active; const start = process.cpuUsage(); if (current) current.flushes++; return () => { const cpu = process.cpuUsage(start); if (current) current.cpuMs += (cpu.user + cpu.system) / 1000; }; };
globalThis.__observerSnapshot = () => { const current = active; const start = performance.now(); if (current) current.snapshots++; return () => { if (current) current.snapshotMs += performance.now() - start; }; };
const NOW = Date.now();
const key = (kind, id) => `topology/${kind}/${sha(id)}`;
const rows = [];
try {
  for (const scenario of ['unrelated', 'mirror-renewal', 'mixed']) {
    const root = path.join(scratch, scenario);
    const store = new MeshStore(root, 64 * 1024, 500, { stateBackend: 'sqlite', lockHeldEventMs: 0 });
    const writer = { id: 'observer-writer', name: 'writer', kind: 'agent' };
    const hosts = [], participants = [], ops = [];
    for (let index = 0; index < 518; index++) {
      const id = `session:observer-${String(index).padStart(4, '0')}`;
      const identity = { id, name: `observer-${index}`, kind: 'main', sessionId: `observer-${index}` };
      const remoteHost = index < 180 ? undefined : index < 348 ? 'far' : 'other';
      const host = { format: 1, id, rootId: id, identity, startedAt: NOW - 60_000, updatedAt: NOW, expiresAt: NOW + 600_000,
        incarnationToken: `token-${index}`, ...(remoteHost ? { remoteHost } : {}), description: 'Harness activity metadata. '.repeat(12) };
      hosts.push(host);
      ops.push({ kind: 'put', key: key('hosts', id), value: host });
      const entry = { key: key('participants', id), version: 1, updatedBy: identity, updatedAt: NOW,
        value: { format: 1, id, kind: 'root', rootId: id, ownerHostId: id, ownerIdentityId: id, name: identity.name, label: identity.name,
          status: 'idle', runner: 'pi', transport: 'host', capabilities: ['steer'], sessionId: identity.sessionId,
          startedAt: host.startedAt, updatedAt: NOW, controlProtocol: 'v1', ...(remoteHost ? { remoteHost } : {}), description: 'Harness metadata. '.repeat(12) } };
      participants.push(entry);
      ops.push({ kind: 'put', key: entry.key, value: entry.value });
    }
    for (let index = 0; index < 257; index++) {
      const owner = hosts[index % 180]; const id = `agent:observer-${index}`;
      const value = { ...participants[index % 180].value, id, kind: 'agent', rootId: owner.id, ownerHostId: owner.id, ownerIdentityId: owner.id, name: id };
      ops.push({ kind: 'put', key: key('participants', id), value });
    }
    await store.writeBatch({ identity: writer, ops });
    const lease = (host, step) => writeHostLease(root, { id: host.id, rootId: host.id, identityId: host.id,
      startedAt: host.startedAt, incarnationToken: host.incarnationToken, updatedAt: NOW + step, expiresAt: NOW + 600_000 + step });
    for (const host of hosts) lease(host, 0);
    for (const entry of participants.slice(0, 180)) writeParticipantFile(root, entry);
    const side = new StoreBridgeSide(store, 'far', () => NOW);
    const counts = { scenario, flushes: 0, snapshots: 0, changed: 0, presence: 0, lease: 0, cpuMs: 0, snapshotMs: 0 };
    const failures = [];
    const close = side.subscribeChanges(kind => { if (active && kind !== 'events') { counts.changed++; counts[kind]++; } }, error => failures.push(String(error)));
    await sleep(250);
    active = counts;
    const started = performance.now();
    try {
      // Fixed 60 turns, paced to 200 ms absolute deadlines; bursts exercise real fs.watch.
      for (let step = 1; step <= 60; step++) {
        await store.put({ key: `${step % 2 ? 'actors/registry' : 'followups'}/noise`, value: { step }, identity: writer });
        if (scenario !== 'unrelated') for (const host of hosts.slice(180, 188)) lease(host, step);
        if (scenario === 'mixed' && step % 10 === 0) {
          lease(hosts[0], step * 100);
          writeParticipantFile(root, { ...participants[0], updatedAt: NOW + step, value: { ...participants[0].value, updatedAt: NOW + step, status: step % 20 ? 'running' : 'idle' } });
        }
        await sleep(Math.max(0, started + step * 200 - performance.now()));
      }
      await sleep(150);
    } finally { active = undefined; close(); store.closeState(); }
    assert.deepEqual(failures, []);
    const elapsedMs = performance.now() - started, scale = 60_000 / elapsedMs;
    rows.push({ ...counts, elapsedMs, flushesPerMin: counts.flushes * scale, snapshotsPerMin: counts.snapshots * scale,
      changedPerMin: counts.changed * scale, observerCpuMsPerMin: counts.cpuMs * scale,
      msPerSnapshot: counts.snapshots ? counts.snapshotMs / counts.snapshots : null });
  }
} finally { delete globalThis.__observerFlush; delete globalThis.__observerSnapshot; fs.rmSync(scratch, { recursive: true, force: true }); }
const result = { sourceSha256: sha(source), runtime: process.version, fixture: { hosts: 518, participants: 775, leaseFiles: 518, participantFiles: 180 },
  measurement: 'Real owned SQLite/files + fs.watch, 60 writes paced at 200ms, normalized from ~12s; observer CPU only synchronous flush incl. all capture attempts; setup/writer/transport excluded. No live CPU claim.', rows };
const text = JSON.stringify(result, null, 2) + '\n';
if (args.out) fs.writeFileSync(args.out, text);
console.log(text);
