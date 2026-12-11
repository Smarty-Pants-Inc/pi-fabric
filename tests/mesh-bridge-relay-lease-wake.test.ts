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
import { MIRROR_FRESH_MS, mirroredOwnerRoutingStatus, readHostLease, writeHostLease } from "../src/topology/host-leases.js";
import { writeParticipantFile } from "../src/topology/participant-files.js";

// The hub and both spokes run in separate Node processes, using the production bridge
// loops, stdio RPC, SQLite fence and filesystem watches. Only B's reply latency is staged.
const program = String.raw`
  import { spawn } from "node:child_process";
  import { once } from "node:events";
  import fs from "node:fs";
  import path from "node:path";
  import { setTimeout as sleep } from "node:timers/promises";
  import { MeshBridge, RemoteBridgeSide, StoreBridgeSide, serveBridgeAgent } from "./src/mesh/bridge.js";
  import { MeshStore } from "./src/mesh/store.js";

  const [base, role] = process.argv.slice(2);
  const store = new MeshStore(path.join(base, role), 64 * 1024, 100, { stateBackend: "sqlite" });
  if (role !== "hub") {
    const side = new StoreBridgeSide(store, "hub");
    if (role === "spoke-b") {
      const presence = side.presence.bind(side);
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
      const child = spawn(process.execPath, [process.argv[1], base, peer], { stdio: ["pipe", "pipe", "inherit"] });
      children.push(child);
      child.on("error", error => { console.error(error); void shutdown(1); });
      const remote = new RemoteBridgeSide(child.stdout, child.stdin, 5000);
      const bridge = new MeshBridge({ localName: "hub", remoteName: peer,
        local: new StoreBridgeSide(store, peer), remote, cursorPath: path.join(base, peer + ".json") });
      void bridge.run().catch(error => { if (!stopping) { console.error(error); void shutdown(1); } });
    };
    process.once("message", () => link("spoke-b"));
    link("spoke-a");
  }
`;

it.skipIf(process.platform === "win32")("keeps a spoke's relayed owner live past the old deadline on an upstream lease-only renewal", async () => {
  const base = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-relay-lease-wake-"));
  const open = (name: string) => new MeshStore(path.join(base, name), 64 * 1024, 100, { stateBackend: "sqlite" });
  const hub = open("hub"), a = open("spoke-a"), b = open("spoke-b");
  const id = "session:source-00000000";
  const identity = { id, name: "source", kind: "main" as const };
  const hash = createHash("sha256").update(id).digest("hex");
  const hostKey = `topology/hosts/${hash}`, participantKey = `topology/participants/${hash}`;
  const hostRow = () => hub.get(hostKey, { fresh: true });
  const participantRow = () => hub.get(participantKey, { fresh: true });
  const hubLease = () => readHostLease(hub.root, id);
  const spokeLease = () => readHostLease(b.root, id);
  const childFile = path.join(base, "bridge.mjs");
  let stop: (() => Promise<void>) | undefined;
  try {
    const startedAt = Date.now(), incarnationToken = "source-generation";
    const initial = { id, rootId: id, startedAt, incarnationToken, updatedAt: startedAt, expiresAt: startedAt + 60_000 };
    await a.put({ key: hostKey, identity, value: { ...initial, format: 1, identity } });
    writeHostLease(a.root, { ...initial, identityId: id });
    writeParticipantFile(a.root, { key: participantKey, version: 1, updatedAt: startedAt, updatedBy: identity, value: {
      format: 1, id, kind: "root", rootId: id, ownerHostId: id, ownerIdentityId: id, ownerIncarnation: incarnationToken,
      name: "source", status: "idle", runner: "pi", transport: "host", capabilities: ["followUp"], startedAt,
      updatedAt: startedAt, controlProtocol: "v1",
    } });
    buildSync({ stdin: { contents: program, resolveDir: process.cwd() }, outfile: childFile,
      bundle: true, platform: "node", format: "esm", packages: "external" });
    const child = spawn(process.execPath, [childFile, base, "hub"], { stdio: ["ignore", "ignore", "pipe", "ipc"] });
    let diagnostics = "";
    child.stderr!.on("data", chunk => { diagnostics = (diagnostics + String(chunk)).slice(-4_096); });
    const closed = once(child, "close");
    void closed.catch(() => undefined);
    stop = async () => {
      child.kill();
      const kill = setTimeout(() => child.kill("SIGKILL"), 3_000);
      try { await closed; } finally { clearTimeout(kill); }
    };
    const alive = () => expect(child.exitCode, diagnostics).toBeNull();
    await vi.waitFor(() => { alive(); expect(hubLease()?.mirror?.remoteHost).toBe("spoke-a"); }, { timeout: 5_000 });
    child.send("start-spoke-b");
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
    writeHostLease(a.root, { ...initial, identityId: id, updatedAt: renewedAt, expiresAt: renewedAt + 60_000 });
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
  } finally {
    try { await stop?.(); } finally {
      for (const store of [hub, a, b]) store.closeState();
      fs.rmSync(base, { recursive: true, force: true });
    }
  }
}, 30_000);
