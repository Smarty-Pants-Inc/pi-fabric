// Keep reason: renewal elision, expired-renewal skip and event-loop yields of a slow mirror pass.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { build } from "esbuild";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createHash } from "node:crypto";
import { PassThrough } from "node:stream";
import { MeshBridge, RemoteBridgeSide, serveBridgeAgent, StoreBridgeSide, type BridgeHost, type BridgeMirrorOutcome } from "../src/mesh/bridge.js";
import { MeshStore } from "../src/mesh/store.js";
import { hostLeasePath, mirroredOwnerRoutingStatus, readHostLeaseCurrent, writeHostLease } from "../src/topology/host-leases.js";
import { writeParticipantFile } from "../src/topology/participant-files.js";

const LINK = "hub";
const run = promisify(execFile);
const closers: Array<() => void | Promise<void>> = [];
const realRename = fs.renameSync.bind(fs);
/** Per-test rename observers: each fixture records its own lease renames; `slow` delays a mesh's renames. */
const observers = new Set<(to: string) => void>();
afterEach(async () => {
  vi.restoreAllMocks();
  observers.clear();
  for (const close of closers.splice(0).reverse()) await close();
});
const observeRenames = (observer: (to: string) => void): void => {
  if (!vi.isMockFunction(fs.renameSync)) {
    vi.spyOn(fs, "renameSync").mockImplementation((from, to) => {
      realRename(from, to);
      for (const observe of observers) observe(String(to));
    });
  }
  observers.add(observer);
};

const backends = ["sqlite", "file"] as const;
type Backend = typeof backends[number];

const fixture = (backend: Backend, count: number) => {
  let now = 1_800_000_000_000;
  const startedAt = now - 60_000;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), `bridge-slow-pass-${backend}-`));
  const store = new MeshStore(dir, 64 * 1024, 100, { stateBackend: backend });
  closers.push(() => { store.closeState(); fs.rmSync(dir, { recursive: true, force: true }); });
  const side = new StoreBridgeSide(store, LINK, () => now);
  const ids = Array.from({ length: count }, (_, i) => `session:slow-pass-${String(i).padStart(4, "0")}`);
  const tokens = new Map(ids.map(id => [id, "token-1"]));
  /** One complete hub snapshot sampled at `now`: every source version advances on each call. */
  const presence = (remaining = 15_000) => ({
    hosts: ids.map((id): BridgeHost => {
      const identity = { id, name: "main", kind: "main" as const, sessionId: id.slice("session:".length) };
      return { record: { format: 1, id, rootId: id, identity, startedAt, incarnationToken: tokens.get(id)!,
        updatedAt: now, expiresAt: now + remaining }, expiresAt: now + remaining, observedAt: now };
    }),
    participants: ids.map(id => ({ format: 1 as const, id, kind: "root" as const, rootId: id, ownerHostId: id, ownerIdentityId: id,
      name: id, label: id, status: "idle" as const, runner: "pi" as const, transport: "host" as const, capabilities: ["steer" as const],
      sessionId: id.slice("session:".length), startedAt, updatedAt: startedAt, controlProtocol: "v1" as const })),
  });
  const leaseDir = path.join(dir, "host-leases") + path.sep;
  const renames: string[] = [];
  observeRenames(to => { if (to.startsWith(leaseDir) && /^[0-9a-f]{32}\.json$/.test(path.basename(to))) renames.push(to); });
  const leaseRenames = async (run: () => Promise<unknown>): Promise<number> => {
    const before = renames.length;
    await run();
    return renames.length - before;
  };
  const status = (id: string, at = now) => {
    const lease = readHostLeaseCurrent(dir, id);
    return lease ? mirroredOwnerRoutingStatus({ ...lease, remoteHost: LINK }, at) : "missing";
  };
  const pass = (options: { retain?: boolean; observedAt?: number; remaining?: number; partial?: boolean } = {}) =>
    side.mirror({ ...presence(options.remaining), ...(options.partial ? { partial: true } : {}) }, options.observedAt ?? now, true,
      { retain: options.retain === true, report: true }) as Promise<BridgeMirrorOutcome>;
  return { dir, store, side, ids, tokens, presence, pass, leaseRenames, status, renames,
    now: () => now, advance: (ms: number) => { now += ms; } };
};

describe.each(backends)("lease-only renewal skips (%s)", backend => {
  // The rename counts here are the optimization's contract. Its failing case is the same driver on the base
  // revision, which has no `retain` option: there every complete pass 1.25 s apart renames every lease
  // (300 of 300 per pass on both backends, versus 0 and 300 alternately with this change).
  it("elides a low-gain renewal only when asked, keeps the disk sample whole and writes once the gain reaches 2.5 s", async () => {
    const f = fixture(backend, 12);
    expect(await f.leaseRenames(() => f.pass({ retain: true }))).toBe(12); // first install never elides
    const before = f.ids.map(id => JSON.stringify(readHostLeaseCurrent(f.dir, id)));
    f.advance(1_000);
    let outcome: BridgeMirrorOutcome | undefined;
    expect(await f.leaseRenames(async () => { outcome = await f.pass({ retain: true }); })).toBe(0);
    expect(outcome).toMatchObject({ retained: true, elided: 12, renewed: 0, skippedExpired: 0 });
    expect(f.ids.map(id => JSON.stringify(readHostLeaseCurrent(f.dir, id)))).toEqual(before);
    expect(f.ids.every(id => f.status(id) === "live")).toBe(true);
    // The same pass without the hub's opt-in writes every renewal, as before.
    f.advance(500);
    expect(await f.leaseRenames(async () => { outcome = await f.pass(); })).toBe(12);
    expect(outcome).toMatchObject({ retained: false, elided: 0, renewed: 12 });
    // 1 s after that write: elided again. 3 s after it: every lease is written.
    f.advance(1_000);
    expect(await f.leaseRenames(() => f.pass({ retain: true }))).toBe(0);
    f.advance(2_000);
    expect(await f.leaseRenames(async () => { outcome = await f.pass({ retain: true }); })).toBe(12);
    expect(outcome).toMatchObject({ retained: false, elided: 0, renewed: 12 });
  });

  it("never elides a changed token, a partial pass or a lease with under 6 s left", async () => {
    const f = fixture(backend, 6);
    await f.pass({ retain: true });
    f.advance(1_000);
    f.tokens.set(f.ids[0]!, "token-2");
    let outcome: BridgeMirrorOutcome | undefined;
    expect(await f.leaseRenames(async () => { outcome = await f.pass({ retain: true }); })).toBe(1);
    expect(readHostLeaseCurrent(f.dir, f.ids[0]!)?.incarnationToken).toBe("token-2");
    expect(outcome).toMatchObject({ retained: true, elided: 5 });
    f.advance(1_000);
    expect(await f.leaseRenames(() => f.pass({ retain: true, partial: true }))).toBe(6);
    // A 6.5 s source lease leaves 5.5 s one second later: written, not elided.
    const g = fixture(backend, 4);
    await g.pass({ remaining: 6_500 });
    g.advance(1_000);
    expect(await g.leaseRenames(async () => { outcome = await g.pass({ retain: true, remaining: 6_500 }); })).toBe(4);
    expect(outcome).toMatchObject({ retained: false, elided: 0 });
  });

  it("an elided lease keeps its own deadline: live at 14,999 ms and stale at 15,000 ms, never revived", async () => {
    const f = fixture(backend, 3);
    await f.pass();
    const installedAt = f.now();
    f.advance(1_000);
    expect(await f.leaseRenames(() => f.pass({ retain: true }))).toBe(0);
    f.advance(14_999 - 1_000);
    expect(f.ids.map(id => f.status(id))).toEqual(["live", "live", "live"]);
    f.advance(1);
    expect(f.now() - installedAt).toBe(15_000);
    expect(f.ids.map(id => f.status(id))).toEqual(["bridge-stale", "bridge-stale", "bridge-stale"]);
  });

  it("skips an expired renewal-only effect but still writes an expired row change, and revives nothing", async () => {
    const f = fixture(backend, 5);
    await f.pass();
    f.advance(20_000);
    expect(f.ids.every(id => f.status(id) === "bridge-stale")).toBe(true);
    // Sampled 16 s ago (a saturated pass): its translated deadline passed before any effect ran.
    let outcome: BridgeMirrorOutcome | undefined;
    expect(await f.leaseRenames(async () => { outcome = await f.pass({ observedAt: f.now() - 16_000 }); })).toBe(0);
    expect(outcome).toMatchObject({ skippedExpired: 5, renewed: 0, elided: 0 });
    expect(f.ids.every(id => f.status(id) === "bridge-stale")).toBe(true);
    f.tokens.set(f.ids[0]!, "token-2");
    expect(await f.leaseRenames(async () => { outcome = await f.pass({ observedAt: f.now() - 16_000 }); })).toBe(1);
    expect(outcome).toMatchObject({ skippedExpired: 4, renewed: 1 });
    expect(readHostLeaseCurrent(f.dir, f.ids[0]!)?.incarnationToken).toBe("token-2");
    expect(f.ids.every(id => f.status(id) === "bridge-stale")).toBe(true);
    // A fresh sample (a later source version) renews all of them again.
    f.advance(100);
    expect(await f.leaseRenames(() => f.pass())).toBe(5);
    expect(f.ids.every(id => f.status(id) === "live")).toBe(true);
  });

  it("never skips an expired renewal whose write would repair the file's supersession history", async () => {
    const f = fixture(backend, 2);
    await f.pass();
    f.advance(1_000);
    f.tokens.set(f.ids[0]!, "token-2");
    await f.pass();
    const id = f.ids[0]!;
    const repairedHistory = readHostLeaseCurrent(f.dir, id)?.bridgeSupersededTokens;
    expect(repairedHistory).toEqual(["token-1"]);
    // A stale same-token file that lost its history: only the state row and the plan still refuse token-1.
    const { bridgeSupersededTokens: _tokens, bridgeSupersededTokenSeen: _seen, ...stripped } = readHostLeaseCurrent(f.dir, id)!;
    writeHostLease(f.dir, stripped);
    f.advance(20_000);
    expect(f.status(id)).toBe("bridge-stale");
    let outcome: BridgeMirrorOutcome | undefined;
    // An expired sample (a saturated pass): main writes it, and that write merges the history back.
    await f.pass({ observedAt: f.now() - 16_000 }).then(result => { outcome = result; });
    expect(readHostLeaseCurrent(f.dir, id)?.bridgeSupersededTokens).toEqual(repairedHistory);
    expect(f.status(id)).toBe("bridge-stale");
    expect(outcome).toMatchObject({ skippedExpired: 1 });
  });

  it("judges a replayed sample of an elided renewal by its first observation, as if it had been written", async () => {
    const f = fixture(backend, 3);
    await f.pass();
    const installedAt = f.now();
    f.advance(1_000);
    const sampled = f.presence();
    const sampledAt = f.now();
    let outcome = await f.side.mirror(sampled, sampledAt, true, { retain: true, report: true }) as BridgeMirrorOutcome;
    expect(outcome).toMatchObject({ elided: 3 });
    // The same source sample again 5 s later. Had it been written at 1 s, that file would keep its 1 s
    // observation (same source clocks), so the lease would lapse 16 s after the install, not 21 s.
    f.advance(5_000);
    outcome = await f.side.mirror(sampled, f.now(), true, { report: true }) as BridgeMirrorOutcome;
    for (const id of f.ids) {
      const lease = readHostLeaseCurrent(f.dir, id)!;
      expect(lease.mirror!.observedAt).toBe(sampledAt);
      expect(lease.expiresAt).toBe(installedAt + 16_000);
      expect(f.status(id, installedAt + 15_999)).toBe("live");
      expect(f.status(id, installedAt + 16_000)).toBe("bridge-stale");
    }
  });

  it("remembers a distinct sample skipped as expired, so an identical later one is not anchored anew", async () => {
    const f = fixture(backend, 3);
    await f.pass();
    f.advance(4_000);
    const sampled = f.presence();
    const sampledAt = f.now();
    f.advance(16_000); // 20 s after the install: the file and the 4 s sample (due at 19 s) both read stale
    expect(await f.side.mirror(sampled, sampledAt, true, { report: true })).toMatchObject({ skippedExpired: 3, renewed: 0 });
    f.advance(1_000);
    // The same source clocks again at 21 s. Written at 4 s, that sample would still be stale; never live until 36 s.
    expect(await f.side.mirror(sampled, f.now(), true, { report: true })).toMatchObject({ renewed: 0 });
    for (const id of f.ids) expect(f.status(id)).toBe("bridge-stale");
  });

  it("forgets an elided sample whose lease file was reaped elsewhere once a complete pass drops the host", async () => {
    const f = fixture(backend, 3);
    await f.pass();
    f.advance(1_000);
    const sampled = f.presence();
    const sampledAt = f.now();
    expect(await f.side.mirror(sampled, sampledAt, true, { retain: true, report: true })).toMatchObject({ elided: 3 });
    // Another process reaps one elided host's lease file; the next complete pass finds the host gone.
    const gone = f.ids[2]!;
    fs.rmSync(hostLeasePath(f.dir, gone));
    f.advance(1_000);
    const without = f.presence();
    const remaining = { hosts: without.hosts.filter(h => h.record.id !== gone), participants: without.participants.filter(p => p.id !== gone) };
    await f.side.mirror(remaining, f.now(), true, { report: true });
    expect(f.store.get(`topology/hosts/${createHash("sha256").update(gone).digest("hex")}`, { fresh: true })).toBeUndefined();
    // The same source sample for that host again later is a new first install: it keeps its own observation,
    // not the observation of the sample that was elided before the file vanished.
    f.advance(3_000);
    await f.side.mirror(sampled, f.now(), true, { report: true });
    expect(readHostLeaseCurrent(f.dir, gone)?.mirror?.observedAt).toBe(f.now());
  });

  it("never elides a renewal whose token came from the held row, not from the input", async () => {
    const f = fixture(backend, 3);
    await f.pass();
    f.advance(1_000);
    // Tokenless direct input for held roots: the plan keeps the held incarnation, never the input's.
    for (const id of f.ids) f.tokens.set(id, undefined as unknown as string);
    let outcome: BridgeMirrorOutcome | undefined;
    expect(await f.leaseRenames(async () => { outcome = await f.pass({ retain: true }); })).toBe(3);
    expect(outcome).toMatchObject({ retained: false, elided: 0 });
    expect(f.ids.map(id => readHostLeaseCurrent(f.dir, id)?.incarnationToken)).toEqual(["token-1", "token-1", "token-1"]);
  });

  it("reads no lease file inside the state transaction's prepare (ordering data is read before it)", async () => {
    const f = fixture(backend, 6);
    await f.pass();
    f.advance(1_000);
    // One changed row and five unchanged ones: the row commits, the five renew as the batch's tail.
    f.tokens.set(f.ids[0]!, "token-2");
    const leaseDir = path.join(f.dir, "host-leases");
    let inPrepare = false;
    const reads: string[] = [];
    const writeBatch = f.store.writeBatch.bind(f.store);
    vi.spyOn(f.store, "writeBatch").mockImplementation(input => writeBatch({ ...input, ...(input.prepare ? {
      prepare: (...args: Parameters<NonNullable<typeof input.prepare>>) => {
        inPrepare = true;
        try { return input.prepare!(...args); } finally { inPrepare = false; }
      } } : {}) }));
    const realStat = fs.statSync.bind(fs);
    vi.spyOn(fs, "statSync").mockImplementation(((target: fs.PathLike, options?: fs.StatSyncOptions) => {
      if (inPrepare && path.dirname(String(target)) === leaseDir && String(target).endsWith(".json")) reads.push(String(target));
      return realStat(target, options);
    }) as typeof fs.statSync);
    expect(await f.leaseRenames(() => f.pass())).toBe(6);
    expect(f.store.writeBatch).toHaveBeenCalled();
    // What prepare reads anyway, as on the base revision: the file backend plans inside it (no revision view),
    // one stat per lease. sqlite plans before it; its recheck of the plan's lease stamp (hostLeaseDirectoryStamp)
    // is one directory stat, except on Windows, where a replace need not move the directory's mtime, so the
    // stamp stats each lease file. Renewal ordering may add none: before it read the disk deadlines ahead of
    // writeBatch, it added one read per lease here (sqlite 6 and file 12 on Linux).
    const allowed = backend === "file" || process.platform === "win32" ? f.ids.length : 0;
    expect(reads.length).toBeLessThanOrEqual(allowed);
  });
});

describe("slow mirror pass on the agent's one thread", () => {
  let bundle: string;
  beforeAll(async () => {
    bundle = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-slow-pass-build-"));
    fs.symlinkSync(path.resolve("node_modules"), path.join(bundle, "node_modules"), process.platform === "win32" ? "junction" : "dir");
    await build({ entryPoints: { agent: path.resolve("tests/fixtures/bridge-slow-pass-agent.mjs") }, outdir: bundle, bundle: true,
      platform: "node", format: "esm", target: "node24", packages: "external" });
    fs.writeFileSync(path.join(bundle, "package.json"), '{"type":"module"}');
  }, 30_000);
  afterAll(() => { if (bundle) fs.rmSync(bundle, { recursive: true, force: true }); });

  // `release` also delays each lock release's unlink and rmdir: a custody sweep's gates unwind one by one.
  it.each(backends.flatMap(backend => [[backend, "rename"], [backend, "release"]] as const))(
    "serves the read-only lease sample while a slow %s mirror pass is still writing (slow %s)", async (backend, mode) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), `bridge-slow-pass-agent-${backend}-`));
    closers.push(() => fs.rmSync(dir, { recursive: true, force: true }));
    const { stdout } = await run(process.execPath, [path.join(bundle, "agent.js"), dir, backend, "48", "25", mode], { timeout: 80_000 });
    const result = JSON.parse(stdout.trim().split("\n").at(-1)!) as { mirrorOk: boolean; sampleOk: boolean; mirrorMs: number;
      sampleMs: number; sampleBeforeMirrorMs: number; turns: number; maxNoTurnMs: number; releaseOps: number;
      pinnedUnlinks: number; rmdirs: number; releasedRenames: number; releasedRemoves: number };
    console.log("slow-pass ingress", JSON.stringify(result));
    expect(result).toMatchObject({ mirrorOk: true, sampleOk: true });
    // The injected delays are counted, so a release that dodged them cannot pass for a slow one. Each gate's
    // release takes the platform's own path (custody-lock.ts): on Linux the pinned release, one unlink through
    // /proc/self/fd (not the mesh path) plus one rmdir; elsewhere there is no pin, and the gate is released by
    // name, a rename to `<lock>.released.<token>` plus an rmSync of that name.
    if (mode === "release") {
      if (process.platform === "linux") {
        expect(result.rmdirs).toBeGreaterThanOrEqual(48);
        expect(result.pinnedUnlinks).toBe(result.rmdirs);
      } else {
        expect(result.releasedRemoves).toBeGreaterThanOrEqual(48);
        expect(result.releasedRenames).toBeGreaterThanOrEqual(result.releasedRemoves);
      }
      expect(result.releaseOps).toBeGreaterThanOrEqual(result.pinnedUnlinks + result.rmdirs + result.releasedRemoves);
    } else expect(result).toMatchObject({ releaseOps: 0, pinnedUnlinks: 0, rmdirs: 0, releasedRemoves: 0 });
    // The pass stays slow (48 leases, several 25 ms renames each); only the gaps between effects change.
    expect(result.mirrorMs).toBeGreaterThan(2_000);
    expect(result.sampleMs).toBeLessThan(750);
    expect(result.sampleBeforeMirrorMs).toBeGreaterThan(1_000);
    expect(result.maxNoTurnMs).toBeLessThan(750);
  }, 90_000);
});

describe("the hub's recheck after a retained renewal", () => {
  /** A file-only native Main with a long (60 s) lease and no heartbeat: nothing else wakes a pass for ~14 s. */
  const native = async (store: MeshStore, name: string) => {
    const now = Date.now();
    const id = `session:${name}-00000000`;
    const identity = { id, name: "main", kind: "main" as const, sessionId: name };
    const key = (prefix: string) => prefix + createHash("sha256").update(id).digest("hex");
    writeHostLease(store.root, { id, rootId: id, identityId: id, startedAt: now, incarnationToken: `tok-${name}`, updatedAt: now, expiresAt: now + 60_000 });
    writeParticipantFile(store.root, { key: key("topology/participants/"), version: 1, updatedAt: now, updatedBy: identity, value: {
      format: 1, id, kind: "root", rootId: id, ownerHostId: id, ownerIdentityId: id, name, label: name, status: "idle", runner: "pi",
      transport: "host", capabilities: ["steer"], sessionId: name, startedAt: now, updatedAt: now, controlProtocol: "v1" } });
    await store.put({ key: key("topology/hosts/"), identity, value: { format: 1, id, rootId: id, identity, startedAt: now,
      incarnationToken: `tok-${name}`, updatedAt: now, expiresAt: now + 60_000 } });
  };
  const rootId = (name: string) => `session:${name}-00000000`;
  const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

  /** A hub (in-process run loop, notification mode) and an agent over a real RemoteBridgeSide stream. */
  const link = async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-retained-recheck-"));
    const hub = new MeshStore(path.join(dir, "hub"), 64 * 1024, 100);
    const spoke = new MeshStore(path.join(dir, "spoke"), 64 * 1024, 100);
    for (const name of ["hub-a", "hub-b", "hub-c"]) await native(hub, name);
    for (const name of ["spoke-a", "spoke-b"]) await native(spoke, name);
    const input = new PassThrough();
    const output = new PassThrough();
    const serving = serveBridgeAgent(new StoreBridgeSide(spoke, "hub"), input, output);
    const remote = new RemoteBridgeSide(output, input);
    const lines: Array<{ at: number; message: string }> = [];
    const logs: string[] = [];
    const bridge = new MeshBridge({ localName: "hub", remoteName: "spoke", local: new StoreBridgeSide(hub, "spoke"), remote,
      cursorPath: path.join(dir, "cursor.json"), debug: message => lines.push({ at: Date.now(), message }), log: message => logs.push(message) });
    let failure: unknown;
    const running = bridge.run().catch(error => { failure = error; });
    let stopped = false;
    const stop = async () => {
      if (stopped) return;
      stopped = true;
      await bridge.stop();
      await running;
      remote.close(); input.end(); await serving; output.end();
    };
    closers.push(async () => {
      await stop();
      hub.closeState(); spoke.closeState();
      fs.rmSync(dir, { recursive: true, force: true });
    });
    const waitFor = async (what: string, probe: () => boolean, ms = 10_000) => {
      for (const deadline = Date.now() + ms; !probe();) {
        if (failure) throw failure;
        if (Date.now() > deadline) throw new Error(`Timed out awaiting ${what}`);
        await sleep(20);
      }
    };
    const starts = () => lines.filter(line => line.message.startsWith("presence stage op=full-start")).map(line => line.at);
    const acks = () => lines.filter(line => line.message.includes(" op=mirror-ack "));
    await waitFor("the installing pass", () => lines.some(line => line.message.startsWith("presence sync: settled")));
    return { hub, spoke, lines, logs, starts, acks, waitFor, stop, failure: () => failure };
  };
  /** A link whose agent has just retained (elided) the hub's roots: the hub changed ~1 s after the install. */
  const retainedLink = async () => {
    const l = await link();
    await sleep(1_000);
    await native(l.hub, "hub-d");
    await l.waitFor("a retained ACK", () => l.acks().some(line => line.message.includes("retained=true")));
    const retainedAt = l.acks().find(line => line.message.includes("retained=true"))!.at;
    const retainedPassStart = l.starts().filter(at => at <= retainedAt).at(-1)!;
    // The hub's own install runs beside the ACK: wait for it too, so the settled pass is complete.
    await l.waitFor("the retained pass's local install", () => l.lines.some(line =>
      line.at >= retainedPassStart && line.message.startsWith("presence stage op=inbound-install")));
    return { ...l, retainedAt, retainedPassStart };
  };

  it("renews the elided leases within 5 s of the first retained pass, and a second retained pass never delays it", async () => {
    const l = await retainedLink();
    // A second early trigger, while the first recheck is pending: that pass also retains (the hub roots were
    // last written at the install, under 2.5 s earlier), and must not move the recheck later.
    await native(l.hub, "hub-e");
    await l.waitFor("a second retained ACK", () => l.acks().filter(line => line.message.includes("retained=true")).length >= 2);
    expect(l.acks().filter(line => line.message.includes("retained=true"))[1]!.at - l.retainedPassStart).toBeLessThan(2_500);
    const elided = ["hub-a", "hub-b", "hub-c"].map(name => readHostLeaseCurrent(l.spoke.root, rootId(name))!.mirror!.observedAt);
    const recheckStart = () => l.starts().find(at => at - l.retainedPassStart >= 4_000);
    await l.waitFor("the recheck pass", () => recheckStart() !== undefined, 9_000);
    const recheck = recheckStart()!;
    // Await the recheck's own ACK: the renewal must be on the spoke's disk, not merely still live.
    await l.waitFor("the recheck ACK", () => l.acks().some(line => line.at >= recheck));
    console.log("retained recheck", JSON.stringify({ afterRetainedPassStartMs: recheck - l.retainedPassStart }));
    // By the first retained request's start + 5 s (timer slack only), never the ~14 s the 60 s leases alone would give.
    expect(recheck - l.retainedPassStart).toBeLessThanOrEqual(5_500);
    for (const [index, name] of ["hub-a", "hub-b", "hub-c"].entries()) {
      const lease = readHostLeaseCurrent(l.spoke.root, rootId(name))!;
      expect(lease.mirror!.observedAt).toBeGreaterThan(elided[index]!);
      expect(lease.mirror!.observedAt).toBeGreaterThanOrEqual(recheck);
      expect(mirroredOwnerRoutingStatus({ ...lease, remoteHost: "hub" })).toBe("live");
    }
    expect(l.failure()).toBeUndefined();
  }, 30_000);

  it("never elides the hub's own inbound renewals: each pass writes the sample its membership deadlines use", async () => {
    const l = await retainedLink();
    // The retained pass also installed the spoke's roots on the hub, about 1 s after the install pass.
    for (const name of ["spoke-a", "spoke-b"]) {
      expect(readHostLeaseCurrent(l.hub.root, rootId(name))!.mirror!.observedAt).toBeGreaterThanOrEqual(l.retainedPassStart);
    }
    expect(l.failure()).toBeUndefined();
    await l.stop();
    // The hub's line counts no elision of its own; the remote's elisions show as retained ACKs.
    // One line per minute: the retained ACK may not be in the first one if the passes straddle a minute boundary.
    const summaries = l.logs.filter(line => line.startsWith("bridge presence-pass v1"));
    expect(summaries.find(line => / retained=[1-9]\d* failed=0$/.test(line))).toMatch(
      / installMaxMs=\d+ ingressOffered=\d+ renewed=\d+ skippedExpired=\d+ retained=[1-9]\d* failed=0$/);
    expect(summaries.reduce((sum, line) => sum + Number(/ retained=(\d+) /.exec(line)?.[1] ?? 0), 0)).toBeGreaterThanOrEqual(1);
  }, 30_000);

  it("does not spin when only partial passes follow a retained ACK", async () => {
    const l = await retainedLink();
    // A malformed participant row on the hub: every later pass is partial (it can neither elide nor retain).
    const identity = { id: rootId("hub-a"), name: "main", kind: "main" as const, sessionId: "hub-a" };
    await l.hub.put({ key: `topology/participants/${createHash("sha256").update("malformed").digest("hex")}`, identity,
      value: { format: 1, id: "malformed" } });
    await l.waitFor("a partial pass", () => l.lines.some(line => line.message.includes("partial=true")));
    // Past the retained recheck: count the passes started over the next 2 s.
    await sleep(Math.max(0, l.retainedPassStart + 6_000 - Date.now()));
    const from = Date.now();
    await sleep(2_000);
    const passes = l.starts().filter(at => at >= from).length;
    console.log("partial passes after an overdue recheck", JSON.stringify({ passesIn2s: passes }));
    expect(passes).toBeLessThanOrEqual(2);
    expect(l.failure()).toBeUndefined();
  }, 30_000);
});
