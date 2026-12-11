import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { buildSync } from "esbuild";
import { expect, it, vi } from "vitest";
import { MeshStore } from "../src/mesh/store.js";
import { hostLeasePath, MIRROR_FRESH_MS, mirroredOwnerRoutingStatus, readHostLease, writeHostLease } from "../src/topology/host-leases.js";
import { writeParticipantFile } from "../src/topology/participant-files.js";

// The hub and both spokes run in separate Node processes, using the production bridge
// loops, stdio RPC, SQLite fence and filesystem watches. The idle run only records reads.
const program = String.raw`
  import { spawn } from "node:child_process";
  import { once } from "node:events";
  import fs from "node:fs";
  import path from "node:path";
  import { setTimeout as sleep } from "node:timers/promises";
  import { MeshBridge, RemoteBridgeSide, StoreBridgeSide, serveBridgeAgent } from "./src/mesh/bridge.js";
  import { MeshStore } from "./src/mesh/store.js";

  const [base, role, scenario] = process.argv.slice(2);
  const store = new MeshStore(path.join(base, role), 64 * 1024, 100, { stateBackend: "sqlite" });
  if (role !== "hub") {
    const side = new StoreBridgeSide(store, "hub");
    const presence = side.presence.bind(side);
    if (scenario === "idle") {
      side.presence = () => {
        fs.appendFileSync(path.join(base, role + ".samples"), Date.now() + "\n");
        return presence();
      };
    } else if (role === "spoke-b") {
      side.presence = async () => {
        // Equal latency on both builds: a pass that starts at expiry cannot commit in time.
        if (fs.existsSync(path.join(base, "delay-spoke-b"))) await sleep(2500);
        return presence();
      };
    }
    await serveBridgeAgent(side, process.stdin, process.stdout);
    store.closeState();
  } else {
    const children = [];
    let stopping = false;
    const shutdown = async (code = 0) => {
      if (stopping) return;
      stopping = true;
      await Promise.all(children.map(async child => {
        if (child.exitCode !== null || child.signalCode !== null) return;
        const closed = once(child, "close");
        child.kill();
        await closed;
      }));
      // Do not invoke product mirror withdrawal in a local test.
      store.closeState();
      process.exit(code);
    };
    process.on("SIGTERM", () => void shutdown());
    process.on("disconnect", () => void shutdown());
    const link = peer => {
      const child = spawn(process.execPath, [process.argv[1], base, peer, scenario], { stdio: ["pipe", "pipe", "inherit"] });
      children.push(child);
      child.on("error", error => { console.error(error); void shutdown(1); });
      child.on("close", (code, signal) => {
        if (!stopping) { console.error(peer + " closed: " + (signal ?? code)); void shutdown(1); }
      });
      const remote = new RemoteBridgeSide(child.stdout, child.stdin, 5000);
      const bridge = new MeshBridge({ localName: "hub", remoteName: peer,
        local: new StoreBridgeSide(store, peer), remote, cursorPath: path.join(base, peer + ".json") });
      void bridge.run().catch(error => { if (!stopping) { console.error(error); void shutdown(1); } });
    };
    process.once("message", () => link("spoke-b"));
    link("spoke-a");
  }
`;

const seedNative = async (store: MeshStore, name: string, ttl = 60_000) => {
  const id = `session:${name}-00000000`;
  const identity = { id, name, kind: "main" as const };
  const hash = createHash("sha256").update(id).digest("hex");
  const hostKey = `topology/hosts/${hash}`, participantKey = `topology/participants/${hash}`;
  const startedAt = Date.now(), incarnationToken = `${name}-generation`;
  const initial = { id, rootId: id, identityId: id, startedAt, incarnationToken,
    updatedAt: startedAt, expiresAt: startedAt + ttl };
  const { identityId: _identityId, ...host } = initial;
  await store.put({ key: hostKey, identity, value: { ...host, format: 1, identity } });
  writeHostLease(store.root, initial);
  writeParticipantFile(store.root, { key: participantKey, version: 1, updatedAt: startedAt, updatedBy: identity, value: {
    format: 1, id, kind: "root", rootId: id, ownerHostId: id, ownerIdentityId: id, ownerIncarnation: incarnationToken,
    name, status: "idle", runner: "pi", transport: "host", capabilities: ["followUp"], startedAt,
    updatedAt: startedAt, controlProtocol: "v1",
  } });
  return { id, initial, hostKey, participantKey, file: hostLeasePath(store.root, id) };
};

const fixture = async (scenario: "renewal" | "idle", run: (f: {
  base: string; hub: MeshStore; a: MeshStore; b: MeshStore;
  start: () => { alive: () => void; startB: () => void };
}) => Promise<void>) => {
  const base = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-relay-lease-wake-"));
  const open = (name: string) => new MeshStore(path.join(base, name), 64 * 1024, 100, { stateBackend: "sqlite" });
  const hub = open("hub"), a = open("spoke-a"), b = open("spoke-b");
  let stop: (() => Promise<void>) | undefined;
  const start = () => {
    const childFile = path.join(base, "bridge.mjs");
    buildSync({ stdin: { contents: program, resolveDir: process.cwd() }, outfile: childFile,
      bundle: true, platform: "node", format: "esm", packages: "external" });
    const child = spawn(process.execPath, [childFile, base, "hub", scenario], { stdio: ["ignore", "ignore", "pipe", "ipc"] });
    let diagnostics = "";
    child.stderr!.on("data", chunk => { diagnostics = (diagnostics + String(chunk)).slice(-4_096); });
    const closed = once(child, "close");
    void closed.catch(() => undefined);
    stop = async () => {
      child.kill();
      const kill = setTimeout(() => child.kill("SIGKILL"), 3_000);
      try { await closed; } finally { clearTimeout(kill); }
    };
    const alive = () => expect(child.exitCode ?? child.signalCode, diagnostics).toBeNull();
    return { alive, startB: () => { child.send("start-spoke-b"); } };
  };
  try { await run({ base, hub, a, b, start }); } finally {
    try { await stop?.(); } finally {
      for (const store of [hub, a, b]) store.closeState();
      fs.rmSync(base, { recursive: true, force: true });
    }
  }
};

it.skipIf(process.platform === "win32")("keeps a spoke's relayed owner live past the old deadline on an upstream lease-only renewal", async () => {
  await fixture("renewal", async ({ base, hub, a, b, start }) => {
    const { id, initial, hostKey, participantKey } = await seedNative(a, "source");
    const hostRow = () => hub.get(hostKey, { fresh: true });
    const participantRow = () => hub.get(participantKey, { fresh: true });
    const hubLease = () => readHostLease(hub.root, id);
    const spokeLease = () => readHostLease(b.root, id);
    const { alive, startB } = start();
    await vi.waitFor(() => { alive(); expect(hubLease()?.mirror?.remoteHost).toBe("spoke-a"); }, { timeout: 5_000 });
    startB();
    await vi.waitFor(() => { alive(); expect(spokeLease()?.mirror?.remoteHost).toBe("spoke-a"); }, { timeout: 5_000 });
    // Let startup hints settle before introducing transport latency. The only new mesh
    // input is A's native lease file; no publish, topology write, test-driven sync or
    // B-side renewal can carry this wake.
    await sleep(2_000);
    const before = spokeLease()!, priorHub = hubLease()!;
    const heldHost = hostRow(), heldParticipant = participantRow(), hubHead = hub.latestSequence();
    expect(b.get(participantKey, { fresh: true })?.value).toMatchObject({ id, remoteHost: "spoke-a", bridgeVia: "hub" });
    expect(mirroredOwnerRoutingStatus({ ...before, remoteHost: "spoke-a" })).toBe("live");
    fs.writeFileSync(path.join(base, "delay-spoke-b"), ""); // Outside all watched mesh roots.
    const renewedAt = Date.now();
    writeHostLease(a.root, { ...initial, updatedAt: renewedAt, expiresAt: renewedAt + 60_000 });
    await vi.waitFor(() => {
      alive();
      expect(hubLease()?.mirror?.sourceUpdatedAt).toBe(renewedAt);
      expect(hubLease()!.expiresAt).toBeGreaterThan(priorHub.expiresAt);
    }, { timeout: 11_000 });
    const renewedHub = hubLease()!;
    // Inspect just past the entire initial observation's lifetime, while B's late fallback
    // reply would still be in flight. The fixed path must already have installed A's renewal.
    const checkAt = Math.max(before.expiresAt, priorHub.expiresAt) + 250;
    await sleep(Math.max(0, checkAt - Date.now()));
    alive();
    expect(hostRow()).toEqual(heldHost);
    expect(participantRow()).toEqual(heldParticipant);
    expect(hub.latestSequence()).toBe(hubHead);
    const after = spokeLease()!;
    expect(Date.now()).toBeGreaterThan(priorHub.mirror!.observedAt + MIRROR_FRESH_MS);
    expect(mirroredOwnerRoutingStatus({ ...after, remoteHost: "spoke-a" }),
      `spoke B after its original lease elapsed (current deadline remaining: ${after.expiresAt - Date.now()} ms)`).toBe("live");
    expect(after.mirror!.observedAt).toBeLessThan(before.expiresAt);
    expect(after.mirror!.sourceExpiresAt).toBe(renewedHub.expiresAt); // No fresh grant beyond the hub sample.
  });
}, 30_000);

it.skipIf(process.platform === "win32")("bounds idle samples with an unchanged native owner on both spokes", async () => {
  await fixture("idle", async ({ base, hub, a, b, start }) => {
    const source = await seedNative(a, "source", 90_000);
    const witness = await seedNative(b, "witness", 90_000);
    const { alive, startB } = start();
    await vi.waitFor(() => { alive(); expect(readHostLease(hub.root, source.id)?.mirror?.remoteHost).toBe("spoke-a"); }, { timeout: 5_000 });
    startB();
    await vi.waitFor(() => {
      alive();
      expect(b.get(source.participantKey, { fresh: true })?.value).toMatchObject({ remoteHost: "spoke-a", bridgeVia: "hub" });
      expect(a.get(witness.participantKey, { fresh: true })?.value).toMatchObject({ remoteHost: "spoke-b", bridgeVia: "hub" });
    }, { timeout: 5_000 });
    await sleep(2_000); // Exclude the initial topology fan-out.
    const nativeFiles = () => [source.file, witness.file].map(file => {
      const { ino, mtimeMs } = fs.statSync(file);
      return { ino, mtimeMs, bytes: fs.readFileSync(file, "utf8") };
    });
    const hubRows = () => [source, witness].flatMap(({ hostKey, participantKey }) =>
      [hub.get(hostKey, { fresh: true }), hub.get(participantKey, { fresh: true })]);
    const heads = () => [hub, a, b].map(store => store.latestSequence());
    const unchanged = () => ({ files: nativeFiles(), rows: hubRows(), heads: heads() });
    const before = unchanged();
    const idleMs = 26_000, startAt = Date.now();
    await sleep(idleMs);
    alive();
    expect(unchanged()).toEqual(before);
    const counts = ["spoke-a", "spoke-b"].map(role => fs.readFileSync(path.join(base, role + ".samples"), "utf8")
      .trim().split("\n").map(Number).filter(time => time >= startAt && time < startAt + idleMs).length);
    // The base needs at most two deadline-driven samples per link in this window.
    // Leave room for one extra, but not a five-second feedback loop.
    console.log(`idle presence samples in ${idleMs} ms: A=${counts[0]} B=${counts[1]}`);
    expect(Math.min(...counts)).toBeGreaterThan(0);
    expect(Math.max(...counts)).toBeLessThanOrEqual(3);
  });
}, 40_000);
