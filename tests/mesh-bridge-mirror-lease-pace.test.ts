import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import { afterEach, describe, expect, it, vi } from "vitest";
import { BRIDGE_LEASE_MS, MeshBridge, RemoteBridgeSide, serveBridgeAgent, StoreBridgeSide } from "../src/mesh/bridge.js";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";
import { hostLeasePath, readHostLease } from "../src/topology/host-leases.js";

// Keep reason: every mirror-lease replace wakes every Main on the host. A pass that samples a source
// renewal already on disk must not replace the file; real stream RPC, two private stores, real lease files.
const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
  vi.restoreAllMocks();
});
const key = (kind: string, id: string) => `topology/${kind}/${createHash("sha256").update(id).digest("hex")}`;
const setup = async (sourceTtlMs: number) => {
  let wall = Date.now();
  vi.spyOn(Date, "now").mockImplementation(() => wall);
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-mirror-lease-pace-"));
  cleanups.push(() => fs.rmSync(root, { force: true, recursive: true }));
  const hub = new MeshStore(path.join(root, "hub"), 65536, 256);
  const far = new MeshStore(path.join(root, "far"), 65536, 256);
  cleanups.push(() => { hub.closeState(); far.closeState(); });
  const id = "session:lane-00000000";
  const lane: MeshIdentity = { id, name: "lane", kind: "main", sessionId: "lane" };
  const startedAt = wall;
  const renew = () => far.put({ key: key("hosts", id), identity: lane,
    value: { format: 1, id, rootId: id, identity: lane, startedAt, updatedAt: wall, expiresAt: wall + sourceTtlMs } });
  await renew();
  await far.put({ key: key("participants", id), identity: lane,
    value: { format: 1, id, rootId: id, kind: "root", ownerHostId: id, ownerIdentityId: id,
      name: "lane", label: "lane", status: "idle", runner: "pi", transport: "host", capabilities: [],
      startedAt, updatedAt: wall, controlProtocol: "v1" } });
  const local = new StoreBridgeSide(hub, "far"), agent = new StoreBridgeSide(far, "hub");
  const input = new PassThrough(), output = new PassThrough();
  const serving = serveBridgeAgent(agent, input, output);
  const remote = new RemoteBridgeSide(output, input);
  cleanups.push(async () => { remote.close(); input.end(); await serving; output.end(); });
  await remote.hello();
  const bridge = new MeshBridge({ localName: "hub", remoteName: "far", local, remote,
    cursorPath: path.join(root, "cursor.json"), stopMs: 100 });
  cleanups.push(() => bridge.stop());
  await bridge.start();
  const file = hostLeasePath(hub.root, id);
  return { bridge, renew, now: () => wall, advance: (ms: number) => { wall += ms; },
    lease: () => readHostLease(hub.root, id)!, inode: () => fs.statSync(file).ino };
};

describe("a mirror lease is replaced when its source renews, not on every pass", () => {
  it("keeps the lease file across passes that sample the same source renewal", async () => {
    const f = await setup(10_000);
    const sampledAt = f.now(), first = f.lease(), inode = f.inode();
    expect(first.mirror).toMatchObject({ observedAt: sampledAt, sourceUpdatedAt: sampledAt, sourceExpiresAt: sampledAt + 10_000 });
    expect(first.expiresAt).toBe(sampledAt + 10_000);
    for (let pass = 0; pass < 3; pass += 1) {
      f.advance(1_400);
      await f.bridge.syncPresence();
    }
    // Same translated deadline, same file: no replace, so no wake.
    expect(f.inode()).toBe(inode);
    expect(f.lease()).toEqual(first);
  });

  it("replaces the lease once the source renews", async () => {
    const f = await setup(10_000);
    const inode = f.inode();
    f.advance(1_400);
    await f.bridge.syncPresence();
    expect(f.inode()).toBe(inode);
    f.advance(1_400);
    await f.renew();
    await f.bridge.syncPresence();
    expect(f.inode()).not.toBe(inode);
    expect(f.lease().mirror).toMatchObject({ observedAt: f.now(), sourceObservedAt: f.now(), sourceUpdatedAt: f.now(),
      sourceExpiresAt: f.now() + 10_000 });
    expect(f.lease().expiresAt).toBe(f.now() + 10_000);
  });

  it("still renews a capped projection of a long source lease that has no heartbeat", async () => {
    const f = await setup(120_000);
    const sampledAt = f.now();
    expect(f.lease().expiresAt).toBe(sampledAt + BRIDGE_LEASE_MS);
    f.advance(5_000);
    await f.bridge.syncPresence();
    // The source did not renew, but the capped deadline moved: the lease must follow it.
    expect(f.lease().mirror).toMatchObject({ observedAt: f.now(), sourceUpdatedAt: sampledAt });
    expect(f.lease().expiresAt).toBe(f.now() + BRIDGE_LEASE_MS);
  });
});
