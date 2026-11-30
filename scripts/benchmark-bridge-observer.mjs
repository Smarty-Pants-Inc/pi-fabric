#!/usr/bin/env node
/** Owned SQLite/files harness; never opens a live mesh. No git required.
 * node scripts/benchmark-bridge-observer.mjs --bridge-source=/path/to/bridge.ts --out=/path/result.json
 * Counts/times real flushes and snapshots via build-time observation only. The notifier,
 * capture/fences, SQLite queries, file readers, hashes and return values are unmodified.
 * Observer CPU = process.cpuUsage around each synchronous flush and native scheduling probe (excludes fixture/writer,
 * baseline subscription, event-loop idle and transport). Coincident process/GC CPU inside
 * the interval is included. Snapshot wall time covers its body, not an earlier lease probe.
 * Rates are normalized from fixed owned workloads, not a live per-minute measurement.
 * --scenario=live-fleet runs a 60s model of fv2-live/lease-churn.md; other scenarios take 12s.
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
const eventsPerMinute = Number(args['events-per-minute'] ?? 0);
assert(Number.isFinite(eventsPerMinute) && eventsPerMinute >= 0 && eventsPerMinute <= 600,
  '--events-per-minute must be 0..600 (at most one event per modeled 100ms window)');
const source = fs.readFileSync(args['bridge-source'] ?? path.join(repo, 'src/mesh/bridge.ts'), 'utf8');
const sha = value => createHash('sha256').update(value).digest('hex');
const scratch = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-observer-'));
const bundle = path.join(scratch, 'observer.mjs');
const replace = (text, anchor, value) => { assert.equal(text.split(anchor).length, 2, anchor); return text.replace(anchor, value); };
const snapshotAnchor = source.match(/const snapshot = [^\n]+ => \{/)[0];
let instrumented = replace(source, snapshotAnchor, snapshotAnchor + ' const finish = globalThis.__observerSnapshot(); try {');
instrumented = replace(instrumented, 'const capture = (): ReturnType<typeof snapshot> | undefined => {',
  'const capture = (): ReturnType<typeof snapshot> | undefined => { globalThis.__observerCapture();');
// Close the snapshot's try/finally at its unique boundary.
instrumented = replace(instrumented, '\n    };\n    // A WAL write', '\n    } finally { finish(); } };\n    // A WAL write');
instrumented = replace(instrumented, 'const flush = (): void => {', 'const flush = (): void => { const finish = globalThis.__observerFlush(); try {');
const flushEnd = source.includes('const nativeLeasePending = (): boolean => {')
  ? '\n    };\n    const nativeLeasePending' : '\n    };\n    // A fixed short window';
instrumented = replace(instrumented, flushEnd, flushEnd.replace('\n    };', '\n    } finally { finish(); } };'));
if (source.includes('const nativeLeasePending = (): boolean => {')) {
  instrumented = replace(instrumented, 'const nativeLeasePending = (): boolean => {',
    'const nativeLeasePending = (): boolean => { const finish = globalThis.__observerNativeProbe(); try {');
  instrumented = replace(instrumented, '\n    };\n    // A fixed short window',
    '\n    } finally { finish(); } };\n    // A fixed short window');
}
// Attribute actual fallback snapshots, not raw notification counts. State/participant
// triggers can overlap; lease attribution applies only after both cheap proofs passed.
// Observation reads only already-captured objects and preserves every fence/result.
if (source.includes('value ??= snapshot(leases);')) {
  instrumented = replace(instrumented, 'const stamps = files();', 'const stamps = files(); let observedStateUnchanged;');
  instrumented = replace(instrumented, 'this.store.stateUnchangedSince(baselineRevision, HELD_STATE_PREFIXES)) {',
    '(observedStateUnchanged = this.store.stateUnchangedSince(baselineRevision, HELD_STATE_PREFIXES))) {');
  instrumented = replace(instrumented, 'value ??= snapshot(leases);', `if (!value) globalThis.__observerSnapshotInputs({
    state: observedStateUnchanged === false,
    participants: !!baselineFiles && stamps.participants !== baselineFiles.participants,
    materialLease: leases !== undefined,
    session: leases !== undefined && [...leases].some(([id, lease]) =>
      JSON.stringify(lease.session) !== JSON.stringify(baseline?.leases.get(id)?.session)),
  }); value ??= snapshot(leases);`);
}
await build({ stdin: { contents: 'export { StoreBridgeSide } from "observer-bridge"; export { MeshStore } from "./src/mesh/store.ts"; export { writeHostLease } from "./src/topology/host-leases.ts"; export { writeParticipantFile } from "./src/topology/participant-files.ts";', resolveDir: repo, loader: 'ts' }, outfile: bundle, bundle: true, platform: 'node', format: 'esm', target: 'node24', plugins: [{ name: 'observer', setup(b) { b.onResolve({ filter: /^observer-bridge$/ }, () => ({ path: 'bridge', namespace: 'observer' })); b.onLoad({ filter: /.*/, namespace: 'observer' }, () => ({ contents: instrumented, loader: 'ts', resolveDir: path.join(repo, 'src/mesh') })); } }] });
const { StoreBridgeSide, MeshStore, writeHostLease, writeParticipantFile } = await import(pathToFileURL(bundle).href);
let active;
globalThis.__observerFlush = () => { const current = active; const start = process.cpuUsage(); if (current) current.flushes++; return () => { const cpu = process.cpuUsage(start); if (current) current.cpuMs += (cpu.user + cpu.system) / 1000; }; };
globalThis.__observerNativeProbe = () => { const current = active; const start = process.cpuUsage(); if (current) current.nativeProbes++; return () => { const cpu = process.cpuUsage(start); if (current) current.cpuMs += (cpu.user + cpu.system) / 1000; }; };
globalThis.__observerSnapshot = () => { const current = active; const start = performance.now(); if (current) current.snapshots++; return () => { if (current) current.snapshotMs += performance.now() - start; }; };
globalThis.__observerCapture = () => { if (active) active.captures++; };
globalThis.__observerSnapshotInputs = inputs => {
  if (!active) return;
  const triggers = active.snapshotTriggers ??= {};
  const names = [inputs.state && 'held-state', inputs.participants && 'participant-files',
    inputs.materialLease && (inputs.session ? 'native-session' : 'other-material-lease')].filter(Boolean);
  const key = names.join('+') || 'initial-or-invalidated';
  triggers[key] = (triggers[key] ?? 0) + 1;
};
const NOW = Date.now();
const key = (kind, id) => `topology/${kind}/${sha(id)}`;
const rows = [];

async function liveFleet() {
  const root = path.join(scratch, 'live-fleet');
  const store = new MeshStore(root, 64 * 1024, 500, { stateBackend: 'sqlite', lockHeldEventMs: 0 });
  const links = ['far', 'link-2', 'link-3', 'link-4', 'link-5', 'link-6', 'link-7', 'link-8'];
  const hosts = [], participants = [], due = [], periods = [];
  let clock = NOW;
  const counts = { scenario: 'live-fleet', flushes: 0, captures: 0, snapshots: 0, changed: 0, presence: 0, lease: 0,
    cpuMs: 0, snapshotMs: 0, mirrorRenewals: 0, nativeRenewals: 0, sessionRenewals: 0,
    participantWrites: 0, participantWindows: 0, stateWrites: 0, eventWrites: 0, eventWakes: 0, nativeProbes: 0 };
  const lease = (index, step) => {
    const host = hosts[index], mirrored = host.remoteHost !== undefined;
    const session = !mirrored && index < 13;
    writeHostLease(root, { id: host.id, rootId: host.id, identityId: host.id,
      startedAt: host.startedAt, incarnationToken: host.incarnationToken,
      updatedAt: NOW + step, expiresAt: NOW + step + (index >= 30 && index < 90 ? 600_000 : 15_000),
      ...(mirrored ? { mirrorLease: 1, mirror: { remoteHost: host.remoteHost,
        observedAt: NOW + step, sourceObservedAt: NOW + step, sourceUpdatedAt: NOW + step,
        sourceExpiresAt: NOW + step + 15_000,
        bridgeProcess: { machineId: 'owned-machine', bootId: 'owned-boot', link: host.remoteHost,
          pid: process.pid, incarnation: `bridge-${host.remoteHost}` } } }
        : { writer: { pid: process.pid, host: 'owned-observer', releaseSha: 'owned-fixture',
          lockProtocol: 3, stateBackend: 'sqlite', startedAt: NOW - 60_000 },
          renewalLateMs: step % 31, renewalMaxLateMs: 35,
          ...(session ? { session: { id: host.id, startedAt: host.startedAt,
            updatedAt: NOW + step, expiresAt: NOW + step + 15_000 } } : {}) }) });
  };
  let close;
  const failures = [];
  try {
    for (let index = 0; index < 350; index++) {
      const id = `session:fleet-${String(index).padStart(4, '0')}`;
      const identity = { id, name: `fleet-${index}`, kind: 'main', sessionId: `fleet-${index}` };
      const remoteHost = index < 90 ? undefined : links[(index - 90) % links.length];
      const host = { format: 1, id, rootId: id, identity, startedAt: NOW - 60_000,
        updatedAt: NOW, expiresAt: NOW + (remoteHost ? 15_000 : index < 30 ? 1_000 : 600_000),
        incarnationToken: `fleet-token-${index}`, ...(remoteHost ? { remoteHost, mirrorLease: 1 } : {}),
        description: 'Owned fleet-shaped activity metadata. '.repeat(12) };
      hosts.push(host);
      const entry = { key: key('participants', id), version: 1, updatedBy: identity, updatedAt: NOW,
        value: { format: 1, id, kind: 'root', rootId: id, ownerHostId: id, ownerIdentityId: id,
          name: identity.name, label: identity.name, status: 'idle', runner: 'pi', transport: 'host',
          capabilities: ['steer'], sessionId: identity.sessionId, startedAt: host.startedAt, updatedAt: NOW,
          controlProtocol: 'v1', ...(remoteHost ? { remoteHost } : {}), description: 'Owned metadata. '.repeat(12) } };
      participants.push(entry);
      // Use real native writer identities, and file-only native participants. A fixture
      // whose native rows have a foreign writer would measure rejected, not live presence.
      await store.writeBatch({ identity, ops: [{ kind: 'put', key: key('hosts', id), value: host },
        ...(remoteHost ? [{ kind: 'put', key: entry.key, value: entry.value }] : [])] });
      if (!remoteHost) writeParticipantFile(root, entry);
      lease(index, 0);
      periods[index] = 4_100 + (index * 379 % 10_800); // 4.1..14.8s, stable staggered phases.
      due[index] = 100 + (index * 613 % periods[index]);
    }
    const side = new StoreBridgeSide(store, 'far', () => clock);
    const admitted = await side.presence(), relays = await side.relayPresence();
    assert.equal(admitted.hosts.length, 90);
    assert.equal(admitted.participants.length, 90);
    assert(!admitted.partial);
    assert.equal(relays.hosts.length, 227); // 260 mirrors minus the 33 on this link.
    assert.equal(relays.participants.length, 227);
    close = side.subscribeChanges(kind => {
      if (active) {
        if (kind === 'events') counts.eventWakes++;
        else { counts.changed++; counts[kind]++; }
      }
    }, error => failures.push(String(error)));
    await sleep(250);
    active = counts;
    const started = performance.now();
    let participantWindow = 0;
    for (let step = 1; step <= 600; step++) {
      const elapsed = step * 100;
      clock = NOW + elapsed;
      for (let index = 0; index < hosts.length; index++) {
        if (index >= 30 && index < 90 || elapsed < due[index]) continue;
        lease(index, elapsed);
        due[index] += periods[index];
        if (index >= 90) counts.mirrorRenewals++;
        else { counts.nativeRenewals++; if (index < 13) counts.sessionRenewals++; }
      }
      if (Math.floor(step * 70 / 600) > Math.floor((step - 1) * 70 / 600)) {
        const writes = participantWindow < 4 ? 5 : 4; // 284 writes in exactly 70 windows/min.
        for (let item = 0; item < writes; item++) {
          const entry = participants[(participantWindow * 4 + item) % 90];
          writeParticipantFile(root, { ...entry, updatedAt: clock,
            value: { ...entry.value, updatedAt: clock, status: participantWindow % 2 ? 'idle' : 'running' } });
          counts.participantWrites++;
        }
        participantWindow++; counts.participantWindows++;
      }
      if (Math.floor(step * 95 / 600) > Math.floor((step - 1) * 95 / 600)) {
        // Live evidence gives WAL-window count, not prefixes: conservatively use material
        // topology writes rather than assuming all 95 windows were unrelated state noise.
        const host = hosts[30 + counts.stateWrites % 60];
        await store.put({ key: key('hosts', host.id), identity: host.identity,
          value: { ...host, description: `${host.description} activity-${step}` } });
        counts.stateWrites++;
      }
      if (Math.floor(step * eventsPerMinute / 600) > Math.floor((step - 1) * eventsPerMinute / 600)) {
        await store.publish({ topic: 'fleet.work.observer-benchmark', kind: 'ask',
          from: hosts[0].identity, to: hosts[1].id, text: `owned-event-${step}` });
        counts.eventWrites++;
      }
      await sleep(Math.max(0, started + elapsed - performance.now()));
    }
    await sleep(1_150); // Drain even a 1 s fixed scan window; do not omit the final pending capture.
    active = undefined;
    assert.deepEqual(failures, []);
    assert.equal(counts.participantWrites, 284);
    assert.equal(counts.participantWindows, 70);
    assert.equal(counts.stateWrites, 95);
    assert.equal(counts.eventWrites, Math.floor(eventsPerMinute));
    const elapsedMs = performance.now() - started, scale = 60_000 / elapsedMs;
    return { ...counts, elapsedMs, flushesPerMin: counts.flushes * scale, capturesPerMin: counts.captures * scale,
      snapshotsPerMin: counts.snapshots * scale, changedPerMin: counts.changed * scale, observerCpuMsPerMin: counts.cpuMs * scale,
      msPerSnapshot: counts.snapshots ? counts.snapshotMs / counts.snapshots : null,
      fixture: { hosts: 350, leaseFiles: 350, mirrorLeases: 260, links, nativeRenewingLeases: 30,
        nativeSessionLeases: 13, nativeTtlOnlyLeases: 17, nativeColdLeases: 60, participantFiles: 90,
        admittedNativeHosts: admitted.hosts.length, admittedNativeParticipants: admitted.participants.length,
        admittedRelayHosts: relays.hosts.length, admittedRelayParticipants: relays.participants.length,
        eventsPerMinute,
        model: '60s; 600 x 100ms windows; mirrors/natives staggered at 4.1..14.8s; session changes remain material; 284 participant writes/70 windows; 95 material state writes; configurable real event publishes mixed into the churn. Churn counts/rates from fv2-ci/lease-churn.md, not a replay of its 11,213 filesystem changes. Event rate is a caller-supplied model, not supplied live evidence.' } };
  } finally { active = undefined; close?.(); store.closeState(); }
}
try {
  for (const scenario of args.scenario ? [args.scenario] : ['unrelated', 'mirror-renewal', 'mixed', 'live-fleet']) {
    assert(['unrelated', 'mirror-renewal', 'mixed', 'live-fleet'].includes(scenario), `Unknown scenario: ${scenario}`);
    if (scenario === 'live-fleet') { rows.push(await liveFleet()); continue; }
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
    const counts = { scenario, flushes: 0, captures: 0, snapshots: 0, changed: 0, presence: 0, lease: 0, cpuMs: 0, snapshotMs: 0 };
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
      await sleep(1_150); // Same final scan drain for every source variant.
    } finally { active = undefined; close(); store.closeState(); }
    assert.deepEqual(failures, []);
    const elapsedMs = performance.now() - started, scale = 60_000 / elapsedMs;
    rows.push({ ...counts, elapsedMs, flushesPerMin: counts.flushes * scale, capturesPerMin: counts.captures * scale,
      snapshotsPerMin: counts.snapshots * scale,
      changedPerMin: counts.changed * scale, observerCpuMsPerMin: counts.cpuMs * scale,
      msPerSnapshot: counts.snapshots ? counts.snapshotMs / counts.snapshots : null });
  }
} finally { delete globalThis.__observerFlush; delete globalThis.__observerSnapshot; delete globalThis.__observerSnapshotInputs; delete globalThis.__observerCapture; delete globalThis.__observerNativeProbe; fs.rmSync(scratch, { recursive: true, force: true }); }
const result = { sourceSha256: sha(source), scriptSha256: sha(fs.readFileSync(fileURLToPath(import.meta.url))),
  runtime: process.version, platform: process.platform, arch: process.arch,
  legacyFixture: { hosts: 518, participants: 775, leaseFiles: 518, participantFiles: 180 },
  measurement: 'Real owned SQLite/files + fs.watch; legacy scenarios 60 writes/200ms (~12s), live-fleet 600 windows/100ms (~60s); rates normalized to a minute. Observer CPU includes synchronous flush incl. all capture attempts plus native scheduling probes; setup/writer/transport excluded. Live-fleet fixture is specified per row. No live CPU claim.', rows };
const text = JSON.stringify(result, null, 2) + '\n';
if (args.out) fs.writeFileSync(args.out, text);
console.log(text);
