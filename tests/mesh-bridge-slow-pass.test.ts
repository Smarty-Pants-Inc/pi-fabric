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
import { mirroredOwnerRoutingStatus, readHostLeaseCurrent, writeHostLease } from "../src/topology/host-leases.js";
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

  it.each(backends)("serves the read-only lease sample while a slow %s mirror pass is still writing", async backend => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), `bridge-slow-pass-agent-${backend}-`));
    closers.push(() => fs.rmSync(dir, { recursive: true, force: true }));
    const { stdout } = await run(process.execPath, [path.join(bundle, "agent.js"), dir, backend, "48", "25"], { timeout: 80_000 });
    const result = JSON.parse(stdout.trim().split("\n").at(-1)!) as { mirrorOk: boolean; sampleOk: boolean; mirrorMs: number;
      sampleMs: number; sampleBeforeMirrorMs: number; turns: number; maxNoTurnMs: number };
    console.log("slow-pass ingress", JSON.stringify(result));
    expect(result).toMatchObject({ mirrorOk: true, sampleOk: true });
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

  it("runs the next pass within 5 s of a pass whose ACK retained a lease, with nothing else due", async () => {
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
    const bridge = new MeshBridge({ localName: "hub", remoteName: "spoke", local: new StoreBridgeSide(hub, "spoke"), remote,
      cursorPath: path.join(dir, "cursor.json"), debug: message => lines.push({ at: Date.now(), message }) });
    let failure: unknown;
    const running = bridge.run().catch(error => { failure = error; });
    closers.push(async () => {
      await bridge.stop();
      await running;
      remote.close(); input.end(); await serving; output.end();
      hub.closeState(); spoke.closeState();
      fs.rmSync(dir, { recursive: true, force: true });
    });
    const waitFor = async (what: string, probe: () => boolean, ms = 10_000) => {
      for (const deadline = Date.now() + ms; !probe();) {
        if (failure) throw failure;
        if (Date.now() > deadline) throw new Error(`Timed out awaiting ${what}`);
        await new Promise(resolve => setTimeout(resolve, 20));
      }
    };
    const starts = () => lines.filter(line => line.message.startsWith("presence stage op=full-start")).map(line => line.at);
    await waitFor("the installing pass", () => lines.some(line => line.message.startsWith("presence sync: settled")));
    await new Promise(resolve => setTimeout(resolve, 1_000));
    // A membership change ~1 s later: the hub's other roots renew by ~1 s each, so the agent elides them.
    await native(hub, "hub-d");
    await waitFor("a retained ACK", () => lines.some(line => / op=mirror-ack .*retained=true/.test(line.message)));
    const retainedAt = lines.find(line => / op=mirror-ack .*retained=true/.test(line.message))!.at;
    const retainedPassStart = starts().filter(at => at <= retainedAt).at(-1)!;
    await waitFor("the recheck pass", () => starts().some(at => at > retainedAt && at - retainedPassStart > 1_000), 9_000);
    const recheck = starts().find(at => at > retainedAt && at - retainedPassStart > 1_000)!;
    console.log("retained recheck", JSON.stringify({ afterRetainedPassStartMs: recheck - retainedPassStart }));
    // By the request's start + 5 s (timer slack only), never the ~14 s the 60 s leases alone would give.
    expect(recheck - retainedPassStart).toBeLessThanOrEqual(5_500);
    // The recheck renewed the elided leases: every hub root is still live on the spoke.
    for (const name of ["hub-a", "hub-b", "hub-c"]) {
      const lease = readHostLeaseCurrent(spoke.root, `session:${name}-00000000`)!;
      expect(mirroredOwnerRoutingStatus({ ...lease, remoteHost: "hub" })).toBe("live");
    }
    expect(failure).toBeUndefined();
  }, 30_000);
});
