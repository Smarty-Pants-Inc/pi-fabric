import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { BridgeChange } from "../src/mesh/change-notifier.js";
import type { MeshStateEntry } from "../src/mesh/store.js";

// Only scheduling is replaced: every capture, state fence, lease read, mirror repair and
// held publication below uses the real SQLite MeshStore and real files in an owned temp root.
const observation = vi.hoisted(() => ({
  notify: new Map<string, (kind: BridgeChange) => void>(),
  inputs: [] as string[],
}));
vi.mock("../src/mesh/change-notifier.js", () => ({
  watchBridgeStore: (root: string, changed: (kind: BridgeChange) => void) => {
    observation.notify.set(root, changed);
    return () => { observation.notify.delete(root); };
  },
}));
vi.mock("../src/topology/host-leases.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../src/topology/host-leases.js")>();
  return { ...actual, readHostLeases: vi.fn(actual.readHostLeases) };
});
// Observe the exact canonical bytes passed to SHA-256 without exporting a private snapshot
// API or reproducing its implementation. Hashing itself is unchanged (including chained calls).
vi.mock("node:crypto", async (importOriginal) => {
  const actual = await importOriginal<typeof import("node:crypto")>();
  return { ...actual, createHash: (...args: Parameters<typeof actual.createHash>) => {
    const hash = actual.createHash(...args);
    const update = hash.update.bind(hash);
    hash.update = (data, encoding) => {
      if (typeof data === "string" && data.startsWith("{\"mirrored\":")) {
        const value = JSON.parse(data);
        if (Array.isArray(value.mirrored) && Array.isArray(value.relays) && (value.native || value.topology)) {
          observation.inputs.push(data);
        }
      }
      return update(data, encoding);
    };
    return hash;
  } };
});

const { MeshBridge, StoreBridgeSide, bridgeSnapshotWork } = await import("../src/mesh/bridge.js");
const { MeshStore } = await import("../src/mesh/store.js");
const { SqliteStateBackend } = await import("../src/mesh/state-backend.js");
const { SqliteStateStore } = await import("../src/mesh/state-sqlite.js");
const { hostLeasePath, readHostLease, readHostLeases, writeHostLease } = await import("../src/topology/host-leases.js");
const { meshDirectoryStamp } = await import("../src/topology/publication-generation.js");
const { writeParticipantFile } = await import("../src/topology/participant-files.js");
import type { BridgePresence } from "../src/mesh/bridge.js";

const NOW = 1_800_000_000_000;
const PREFIXES = ["topology/hosts/", "topology/participants/", "topology/handoffs/"] as const;
const key = (kind: string, id: string) => `topology/${kind}/${createHash("sha256").update(id).digest("hex")}`;
const roots: string[] = [];
const cleanup: Array<() => void> = [];
afterEach(() => {
  vi.restoreAllMocks();
  for (const close of cleanup.splice(0).reverse()) close();
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
  observation.notify.clear();
  observation.inputs.length = 0;
  vi.mocked(readHostLeases).mockClear();
});
// Pure scheduler wait: full observer scans now coalesce for 1 s, not 100 ms.
// All capture contents, attempt counts, fences and authority assertions stay unchanged.
const turn = () => new Promise<void>(resolve => setTimeout(resolve, 1_020));
const claimed = (name: string): BridgePresence => {
  const id = `session:${name}-00000000`;
  const identity = { id, name, kind: "main" as const, sessionId: `${name}-00000000` };
  return {
    hosts: [{ record: { format: 1, id, rootId: id, identity, startedAt: NOW - 10_000,
      incarnationToken: `${name}-token`, updatedAt: NOW, expiresAt: NOW + 120_000 }, expiresAt: NOW + 120_000, observedAt: NOW }],
    participants: [{ format: 1, id, kind: "root", rootId: id, ownerHostId: id, ownerIdentityId: id,
      name, label: name, status: "idle", runner: "pi", transport: "host", capabilities: ["steer"],
      sessionId: identity.sessionId, startedAt: NOW - 10_000, updatedAt: NOW, controlProtocol: "v1" }],
    reserved: [],
  };
};
const fixture = async (stateBackend: "sqlite" | "file" = "sqlite") => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-snapshot-reuse-"));
  roots.push(root);
  const store = new MeshStore(root, 64 * 1024, 100, { stateBackend });
  let now = NOW;
  cleanup.push(() => store.closeState());
  const native = claimed("native"), direct = claimed("direct"), relay = claimed("relay");
  const host = { ...native.hosts[0]!.record, expiresAt: NOW + 1_000 };
  const participant = native.participants[0]!;
  const identity = host.identity;
  await store.writeBatch({ identity, ops: [
    { kind: "put", key: key("hosts", host.id), value: host },
    { kind: "put", key: key("participants", participant.id), value: participant },
    { kind: "put", key: key("handoffs", "session:moved-00000000"), value: { format: 1,
      id: "session:moved-00000000", sessionId: "moved-00000000", name: "moved", link: "far",
      handedOffAt: NOW - 1_000, operator: "operator", hub: "hub" } },
    // Malformed native rows reserve their attributable ids and keep the snapshot partial.
    { kind: "put", key: key("hosts", "session:invalid-00000000"), value: { id: "session:invalid-00000000" } },
  ] });
  const renew = (expiresAt: number) => writeHostLease(root, { id: host.id, rootId: host.rootId,
    identityId: identity.id, startedAt: host.startedAt,
    ...(host.incarnationToken !== undefined ? { incarnationToken: host.incarnationToken } : {}),
    updatedAt: NOW + expiresAt - (NOW + 60_000), expiresAt });
  renew(NOW + 60_000);
  const side = new StoreBridgeSide(store, "far", () => now);
  const upstream = new StoreBridgeSide(store, "other", () => now);
  await side.mirror(direct);
  await upstream.mirror(relay);
  const changes: BridgeChange[] = [], failures: Error[] = [];
  const subscribe = (log?: (message: string) => void) => {
    const unsubscribe = side.subscribeChanges(kind => changes.push(kind), error => failures.push(error), log);
    cleanup.push(unsubscribe);
    expect(observation.notify.has(root)).toBe(true);
    return unsubscribe;
  };
  const fire = async () => {
    observation.notify.get(root)!("presence");
    await turn();
    expect(failures).toEqual([]);
  };
  return { root, store, side, upstream, native, direct, relay, host, participant, identity, renew, changes, failures, subscribe, fire,
    advance: (ms: number) => (now += ms) };
};
type Fixture = Awaited<ReturnType<typeof fixture>>;
const frames = () => {
  expect(observation.inputs.length % 2).toBe(0);
  return Array.from({ length: observation.inputs.length / 2 }, (_, index) => ({
    content: observation.inputs[index * 2]!, topology: observation.inputs[index * 2 + 1]!,
  }));
};
const clearInputs = () => { observation.inputs.length = 0; vi.mocked(readHostLeases).mockClear(); };
const measure = (f: Fixture) => {
  let fenced = false;
  const reads: Array<{ prefix: string; fresh: boolean; fenced: boolean }> = [];
  const leaseReads: boolean[] = [];
  const readLeases = vi.mocked(readHostLeases).getMockImplementation()!;
  vi.mocked(readHostLeases).mockImplementation((...args) => {
    leaseReads.push(fenced);
    return readLeases(...args);
  });
  const original = SqliteStateBackend.prototype.listAll;
  vi.spyOn(SqliteStateBackend.prototype, "listAll").mockImplementation(function (this: InstanceType<typeof SqliteStateBackend>, prefix = "", options = {}) {
    if (this.root === f.root) reads.push({ prefix, fresh: options.fresh === true, fenced });
    return original.call(this, prefix, options);
  });
  // listAllShared can materialize a complete SQLite snapshot instead of the three ranges.
  const shared = vi.spyOn(SqliteStateBackend.prototype, "listAllShared");
  const fence = f.store.withStateWriteFence.bind(f.store);
  const fences = vi.spyOn(f.store, "withStateWriteFence").mockImplementation(operation => fence(() => {
    fenced = true;
    try { return operation(); } finally { fenced = false; }
  }));
  const revisions = vi.spyOn(f.store, "stateRevision");
  const proofs = vi.spyOn(f.store, "stateUnchangedSince");
  const expectAttempts = (inside: boolean[], leasesInside = inside) => {
    expect(shared).not.toHaveBeenCalled();
    expect(reads).toHaveLength(inside.length * PREFIXES.length);
    for (const prefix of PREFIXES) expect(reads.filter(read => read.prefix === prefix)).toEqual(
      inside.map(inFence => ({ prefix, fresh: true, fenced: inFence })),
    );
    expect(vi.mocked(readHostLeases).mock.calls).toEqual(leasesInside.map(() => [f.root]));
    expect(leaseReads).toEqual(leasesInside);
    expect(frames()).toHaveLength(inside.length);
  };
  return { fences, revisions, proofs, reads, leaseReads, expectAttempts };
};

// Keep: trust-boundary/freshness fences, and the recorded snapshot CPU/read amplification
// incident. Gate mechanisms/counts, not noisy elapsed-time thresholds.
describe("SQLite bridge snapshot reuse is capture-local", () => {
  // catch: https://github.com/Smarty-Pants-Inc/smarty-dev/issues/21667
  it("skips full snapshots after unrelated state writes but emits each real presence change once", async () => {
    const f = await fixture();
    f.subscribe();
    clearInputs();
    const reads = vi.spyOn(f.store, "listAll");
    for (const prefix of ["actors/registry/", "followups/", "other/"]) {
      await f.store.put({ key: `${prefix}noise`, value: { count: 1 }, identity: f.identity });
      await f.fire();
    }
    expect(frames()).toEqual([]);
    expect(reads).not.toHaveBeenCalled();
    expect(readHostLeases).not.toHaveBeenCalled();
    expect(f.changes).toEqual([]);
    await f.store.put({ key: key("hosts", f.host.id), identity: f.identity,
      value: { ...f.host, identity: { ...f.identity, name: "renamed" } } });
    await f.fire();
    expect(f.changes.splice(0)).toEqual(["presence"]);
    await f.store.put({ key: key("participants", f.participant.id), identity: f.identity,
      value: { ...f.participant, status: "running" } });
    await f.fire();
    expect(f.changes.splice(0)).toEqual(["presence"]);
    expect(frames()).toHaveLength(2);
    await f.fire();
    expect(frames()).toHaveLength(2);
    expect(f.changes).toEqual([]);
  });
  it.each(["unchanged", "renewal"] as const)("fences the %s no-snapshot path against a relevant commit after its optimistic proof", async mode => {
    const f = await fixture();
    f.subscribe();
    clearInputs();
    if (mode === "renewal") f.renew(NOW + 90_000);
    const writer = await SqliteStateStore.open(f.root, 64 * 1024, 100);
    cleanup.push(() => writer.close());
    const m = measure(f);
    const fence = m.fences.getMockImplementation()!;
    let pending: Promise<unknown> | undefined;
    m.fences.mockImplementation(operation => {
      pending ??= writer.put({ key: key("participants", f.participant.id), identity: f.identity,
        value: { ...f.participant, status: "running" } });
      return fence(operation);
    });
    await f.fire();
    await pending;
    expect(f.changes).toEqual(["presence"]);
    expect(JSON.parse(frames().at(-1)!.content).native.participants[0].status).toBe("running");
    expect(m.proofs.mock.results.map(result => result.value)).toEqual([true, false, false, true]);
    expect(m.fences).toHaveBeenCalledTimes(2);
    m.expectAttempts([false], mode === "renewal" ? [false, false] : [false]);
  });

  // catch: https://github.com/Smarty-Pants-Inc/smarty-dev/issues/21667
  it("emits a lease wake for another link's live mirror renewal only after the SQLite fence", async () => {
    const f = await fixture();
    const id = f.relay.hosts[0]!.record.id;
    const lease = readHostLease(f.root, id)!;
    const bridgeProcess = { machineId: "hub-machine", bootId: "hub-boot", link: "other", pid: 1234, incarnation: "bridge-token" };
    writeHostLease(f.root, { ...lease, mirror: { ...lease.mirror!, bridgeProcess } });
    f.subscribe();
    clearInputs();
    const m = measure(f);
    const previous = readHostLease(f.root, id)!;
    f.advance(5_000);
    writeHostLease(f.root, { ...previous, updatedAt: previous.updatedAt + 5_000, expiresAt: previous.expiresAt + 5_000,
      mirror: { ...previous.mirror!, observedAt: previous.mirror!.observedAt + 5_000,
        sourceObservedAt: previous.mirror!.sourceObservedAt + 5_000,
        sourceUpdatedAt: previous.mirror!.sourceUpdatedAt + 5_000,
        sourceExpiresAt: previous.mirror!.sourceExpiresAt + 5_000 } });
    const fence = m.fences.getMockImplementation()!;
    m.fences.mockReturnValue(false);
    vi.useFakeTimers();
    try {
      observation.notify.get(f.root)!("presence");
      await vi.advanceTimersByTimeAsync(1_000);
      expect(m.fences).toHaveBeenCalledTimes(3);
      expect(f.changes).toEqual([]); // A rejected capture neither notifies nor settles the renewal.
      m.fences.mockImplementation(fence);
      await vi.advanceTimersByTimeAsync(100);
      expect(f.changes.splice(0)).toEqual(["lease"]);
      observation.notify.get(f.root)!("presence"); // Identical receipt, no extra wake or scan.
      await vi.advanceTimersByTimeAsync(1_000);
      expect(f.changes).toEqual([]);
      m.expectAttempts([], [false, false, false, false]);
      expect(m.fences).toHaveBeenCalledTimes(5);
    } finally { vi.useRealTimers(); }
  });

  it.each(["sqlite", "file"] as const)("wakes for a lapsed relay only when a matching native renewal is live (%s)", async backend => {
    const f = await fixture(backend);
    const source = f.relay.hosts[0]!;
    const resampledAt = f.advance(16_000);
    expect((await f.side.relayPresence()).hosts).toEqual([]);
    f.subscribe();
    // Extending the projection of the same native lease does not become a renewal,
    // even if the older observation had already expired at the last capture.
    await f.upstream.renewMirroredLeases([{ ...source, observedAt: resampledAt }], resampledAt);
    await f.fire();
    expect((await f.side.relayPresence()).hosts).toMatchObject([{ record: { id: source.record.id } }]);
    expect(f.changes).toEqual([]);
    const prior = readHostLease(f.root, source.record.id)!;
    const now = f.advance(16_000);
    // Later timestamps are not authority when the lease belongs to a different incarnation.
    writeHostLease(f.root, { ...prior, incarnationToken: "replaced-owner", expiresAt: now + 15_000,
      mirror: { remoteHost: "other", observedAt: now, sourceUpdatedAt: now, sourceObservedAt: now, sourceExpiresAt: now + 60_000 } });
    await f.fire();
    expect(f.changes).toEqual([]);
    expect((await f.side.relayPresence()).hosts).toEqual([]);
    writeHostLease(f.root, prior);
    await f.upstream.renewMirroredLeases([{ record: { ...source.record, updatedAt: now },
      observedAt: now, expiresAt: source.expiresAt }], now);
    await f.fire();
    expect(f.changes).toEqual(["lease"]);
    expect((await f.side.relayPresence()).hosts).toMatchObject([{ record: { id: source.record.id } }]);
  });

  it("flushes a burst of fenced relay renewals at one fixed deadline, without idle repeats", async () => {
    const f = await fixture();
    const far = new MeshStore(path.join(f.root, "far"), 64 * 1024, 100, { stateBackend: "file" });
    cleanup.push(() => far.closeState());
    const remote = new StoreBridgeSide(far, "hub");
    const mirror = vi.spyOn(remote, "mirror");
    const sampleTimes: number[] = [];
    const presence = f.side.presence.bind(f.side);
    vi.spyOn(f.side, "presence").mockImplementation(() => { sampleTimes.push(Date.now()); return presence(); });
    const bridge = new MeshBridge({ localName: "hub", remoteName: "far", local: f.side, remote,
      cursorPath: path.join(f.root, "cursor.json") });
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "Date"] });
    vi.setSystemTime(NOW);
    const running = bridge.run();
    void running.catch(() => undefined);
    try {
      await vi.waitFor(() => expect(mirror).toHaveBeenCalledTimes(1));
      const source = f.relay.hosts[0]!;
      for (let tick = 1; tick <= 3; tick++) {
        await vi.advanceTimersByTimeAsync(NOW + tick * 1_000 - Date.now());
        const now = f.advance(1_000);
        await f.upstream.renewMirroredLeases([{ record: { ...source.record, updatedAt: now },
          observedAt: now, expiresAt: source.expiresAt }], now);
        observation.notify.get(f.root)!("presence");
      }
      const untilFlush = sampleTimes[0]! + 5_000 - Date.now();
      f.advance(untilFlush - 1);
      await vi.advanceTimersByTimeAsync(untilFlush - 1);
      expect(sampleTimes).toHaveLength(1);
      f.advance(1);
      await vi.advanceTimersByTimeAsync(1);
      await vi.waitFor(() => expect(mirror).toHaveBeenCalledTimes(2));
      expect(sampleTimes[1]! - sampleTimes[0]!).toBe(5_000);
      expect(mirror.mock.calls[1]?.[0].hosts).toEqual(expect.arrayContaining([
        expect.objectContaining({ record: expect.objectContaining({ id: source.record.id, updatedAt: NOW + 3_000 }) }),
      ]));
      observation.notify.get(f.root)!("presence"); // No change to export.
      f.advance(5_000);
      await vi.advanceTimersByTimeAsync(5_000);
      expect(mirror).toHaveBeenCalledTimes(2);
    } finally {
      vi.useRealTimers();
      await bridge.stop();
      await running;
    }
  });

  // catch: https://github.com/Smarty-Pants-Inc/smarty-dev/issues/21667
  it("reuses a full snapshot for a native renewal but still emits lease and catches shortening", async () => {
    const f = await fixture();
    f.subscribe();
    clearInputs();
    const m = measure(f);
    f.renew(NOW + 90_000);
    const lease = readHostLease(f.root, f.host.id)!;
    writeHostLease(f.root, { ...lease, renewalLateMs: 12, renewalMaxLateMs: 35 });
    await f.fire();
    expect(frames()).toEqual([]);
    expect(f.changes.splice(0)).toEqual(["lease"]); // Drives the existing half-lease/traffic flush.
    m.expectAttempts([], [false]);
    f.renew(NOW + 80_000); // Still above the last FULL snapshot's 60 s expiry, below the renewal.
    await f.fire();
    expect(frames()).toHaveLength(1);
    expect(f.changes.splice(0)).toEqual(["presence"]);
    expect(JSON.parse(frames().at(-1)!.content).native.hosts[0].expiresAt).toBe(NOW + 80_000);
    f.renew(NOW + 100_000);
    await f.fire();
    expect(f.changes.splice(0)).toEqual(["lease"]);
    await f.store.put({ key: key("participants", f.participant.id), identity: f.identity,
      value: Object.fromEntries(Object.entries(f.participant).reverse()) });
    await f.fire(); // A full rehash after a cheap receipt is not a second renewal event.
    expect(f.changes).toEqual([]);
    expect(JSON.parse(frames().at(-1)!.content).native.hosts[0].expiresAt).toBe(NOW + 100_000);
  });

  it("observes new and removed native handoff evidence and a native revival", async () => {
    const f = await fixture();
    f.subscribe();
    const id = "session:moved-00000000";
    writeHostLease(f.root, { id, rootId: id, identityId: id, updatedAt: NOW, expiresAt: NOW + 60_000,
      session: { id, startedAt: NOW - 1_000, updatedAt: NOW, expiresAt: NOW + 15_000 } });
    await f.fire();
    expect(f.changes.splice(0)).toEqual(["presence"]);
    expect(JSON.parse(frames().at(-1)!.content).native.reserved).toContain(id);
    fs.unlinkSync(hostLeasePath(f.root, id));
    await f.fire();
    expect(f.changes.splice(0)).toEqual(["presence"]);
    expect(JSON.parse(frames().at(-1)!.content).native.reserved).not.toContain(id);
    await f.store.put({ key: key("hosts", f.host.id), identity: f.identity,
      value: { ...f.host, expiresAt: NOW - 1 } });
    f.renew(NOW - 1);
    await f.fire();
    expect(f.changes.splice(0)).toEqual(["presence"]);
    expect(JSON.parse(frames().at(-1)!.content).native.hosts).toEqual([]);
    clearInputs();
    f.renew(NOW + 90_000);
    await f.fire();
    expect(frames()).toHaveLength(1); // Revival is material, not just another TTL extension.
    expect(f.changes).toEqual(["presence"]);
    expect(JSON.parse(frames().at(-1)!.content).native.hosts[0].record.id).toBe(f.host.id);
  });

  it.each(["identityId", "incarnationToken", "startedAt", "remoteHost", "bridgeProcess", "session", "history"] as const)(
    "keeps a mirror renewal's %s change material", async field => {
      const f = await fixture();
      f.subscribe();
      clearInputs();
      const lease = readHostLease(f.root, f.relay.hosts[0]!.record.id)!;
      const replacement = { ...lease, updatedAt: lease.updatedAt + 1_000, expiresAt: lease.expiresAt + 1_000 };
      if (field === "identityId") replacement.identityId = "session:replacement-00000000";
      else if (field === "incarnationToken") replacement.incarnationToken = "replacement-token";
      else if (field === "startedAt") replacement.startedAt = NOW + 1;
      else if (field === "remoteHost") replacement.mirror = { ...lease.mirror!, remoteHost: "different-link" };
      else if (field === "bridgeProcess") replacement.mirror = { ...lease.mirror!, bridgeProcess: {
        machineId: "machine", bootId: "boot", link: "other", pid: 1234, incarnation: "new-process" } };
      else if (field === "session") replacement.session = { id: lease.id, startedAt: NOW, updatedAt: NOW, expiresAt: NOW + 60_000 };
      else replacement.bridgeSupersededTokens = ["older-token"];
      writeHostLease(f.root, replacement);
      await f.fire();
      expect(frames()).toHaveLength(1);
    },
  );

  it.each(["identityId", "incarnationToken"] as const)("does not hide a mirror lease replacement's %s or native handoff evidence", async field => {
    const f = await fixture();
    f.subscribe();
    clearInputs();
    const id = f.direct.hosts[0]!.record.id;
    const lease = readHostLease(f.root, id)!;
    writeHostLease(f.root, { ...lease, [field]: field === "identityId" ? "session:replacement-00000000" : "replacement-token" });
    await f.fire();
    expect(frames()).toHaveLength(1);
    expect(f.changes.splice(0)).toEqual(["presence"]);
    // A newly native lease can void a handoff even at a previously mirrored id.
    const handoffId = "session:moved-00000000";
    const handoff = f.store.get(key("handoffs", handoffId), { fresh: true })!;
    await f.store.writeBatch({ identity: f.identity, ops: [
      { kind: "delete", key: handoff.key },
      { kind: "put", key: key("handoffs", id), value: { ...handoff.value as object, id, sessionId: id.slice(8) } },
    ] });
    await f.fire();
    expect(JSON.parse(frames().at(-1)!.content).native.reserved).not.toContain(id);
    f.changes.length = 0;
    clearInputs();
    writeHostLease(f.root, { ...lease, incarnationToken: "replacement-token",
      session: { id, startedAt: NOW - 1_000, updatedAt: NOW, expiresAt: NOW + 60_000 } });
    await f.fire();
    expect(frames()).toHaveLength(1);
    expect(JSON.parse(frames().at(-1)!.content).native.reserved).toContain(id);
    expect(f.changes).toEqual(["presence"]);
    expect(f.failures).toEqual([]);
  });

  it("reads each fresh backend prefix and scans leases once for all three projections", async () => {
    const f = await fixture();
    clearInputs();
    const m = measure(f);
    f.subscribe();
    const initial = frames()[0]!;
    expect(JSON.parse(initial.content).native).toMatchObject({ partial: true, droppedCount: 1,
      hosts: [{ record: { id: f.host.id, expiresAt: NOW + 60_000 }, expiresAt: NOW + 60_000 }],
      participants: [f.participant] });
    expect(JSON.parse(initial.content).mirrored).toHaveLength(2);
    expect(JSON.parse(initial.content).relays).toHaveLength(2);
    expect(f.changes).toEqual([]);
    m.expectAttempts([false]);
    expect(m.fences).toHaveBeenCalledTimes(1);
    expect(m.proofs.mock.results.map(result => result.value)).toEqual([true]);
    expect(m.revisions).toHaveBeenCalledTimes(1);
  });

  it("reuses untouched inputs and re-reads changed inputs, retaining unchanged/lease/presence classification", async () => {
    const f = await fixture();
    f.subscribe();
    const initial = frames().at(-1)!;
    clearInputs();
    const m = measure(f);
    await f.fire();
    expect(frames()).toEqual([]); // No changed inputs: not even the digest is recomputed.
    expect(f.changes).toEqual([]);
    // A new SQLite version with reordered JSON properties is semantically unchanged.
    await f.store.put({ key: key("participants", f.participant.id), identity: f.identity,
      value: Object.fromEntries(Object.entries(f.participant).reverse()) });
    await f.fire();
    expect(frames().at(-1)).toEqual(initial);
    expect(f.changes).toEqual([]);
    const beforeRenewal = frames();
    f.renew(NOW + 90_000);
    await f.fire();
    expect(frames()).toEqual(beforeRenewal); // Native TTL receipts no longer rescan topology.
    expect(f.changes.splice(0)).toEqual(["lease"]);
    f.renew(NOW + 70_000);
    await f.fire();
    expect(f.changes.splice(0)).toEqual(["presence"]); // Shortening must not be batched as renewal.
    await f.store.put({ key: key("participants", f.participant.id), identity: f.identity,
      value: { ...f.participant, status: "running" } });
    await f.fire();
    expect(JSON.parse(frames().at(-1)!.content).native.participants[0].status).toBe("running");
    expect(f.changes.splice(0)).toEqual(["presence"]);
    const handoffKey = key("handoffs", "session:moved-00000000");
    const handoff = f.store.get(handoffKey, { fresh: true })!;
    await f.store.put({ key: handoffKey, identity: f.identity, value: { ...handoff.value as object, link: "elsewhere" } });
    await f.fire();
    expect(JSON.parse(frames().at(-1)!.content).native.reserved).toEqual(expect.arrayContaining([
      "session:moved-00000000", "moved-00000000", "moved",
    ]));
    expect(f.changes.splice(0)).toEqual(["presence"]);
    const relayParticipant = f.relay.participants[0]!;
    await f.store.put({ key: key("participants", relayParticipant.id), identity: f.relay.hosts[0]!.record.identity,
      value: { ...relayParticipant, remoteHost: "other", status: "running" } });
    await f.fire();
    expect(JSON.parse(frames().at(-1)!.content).relays).toEqual(expect.arrayContaining([
      expect.objectContaining({ value: expect.objectContaining({ id: relayParticipant.id, status: "running" }) }),
    ]));
    expect(f.changes.splice(0)).toEqual(["presence"]);
    m.expectAttempts(Array<boolean>(5).fill(false), Array<boolean>(6).fill(false));
  });

  // fs-r5-bridgecost (C): within one database lineage a SQLite row's version names its content, so a full snapshot
  // re-serializes only rows whose version changed. A no-op or lease-renewal-only wake serializes no row at all, and
  // every hashed text is still the canonical key-sorted JSON that contentDigest hashed before.
  it("serializes only changed rows, none for renewals, and hashes the same canonical bytes", async () => {
    const work = () => { const at = bridgeSnapshotWork.rowObjectsSerialized; return () => bridgeSnapshotWork.rowObjectsSerialized - at; };
    const objects = (value: unknown): number => typeof value !== "object" || value === null ? 0
      : 1 + (Array.isArray(value) ? value : Object.values(value)).reduce<number>((sum, member) => sum + objects(member), 0);
    const f = await fixture();
    let since = work();
    f.subscribe();
    const initial = frames().at(-1)!;
    expect(since()).toBeGreaterThan(0);
    clearInputs();
    since = work();
    await f.fire();
    expect(since()).toBe(0);
    expect(frames()).toEqual([]);
    // A new version of one row with identical content: a full snapshot that serializes that row alone, and
    // hashes exactly the bytes of the first snapshot.
    const relayParticipant = f.relay.participants[0]!;
    const relayKey = key("participants", relayParticipant.id);
    const current = f.store.get(relayKey, { fresh: true })!;
    await f.store.put({ key: relayKey, identity: current.updatedBy, value: Object.fromEntries(Object.entries(current.value as object).reverse()) });
    since = work();
    await f.fire();
    expect(since()).toBe(objects(current.value) + objects(current.updatedBy));
    expect(frames().at(-1)).toEqual(initial);
    expect(f.changes).toEqual([]);
    // Lease renewal only: no snapshot after the row rewrite, no row serialized, the lease wake still emitted.
    f.renew(NOW + 90_000);
    since = work();
    await f.fire();
    expect(since()).toBe(0);
    expect(frames()).toHaveLength(1);
    expect(f.changes.splice(0)).toEqual(["lease"]);
    // Changed content: only that row again, and the digest moves.
    const running = { ...(current.value as object), status: "running" };
    await f.store.put({ key: relayKey, identity: current.updatedBy, value: running });
    since = work();
    await f.fire();
    expect(since()).toBe(objects(running) + objects(current.updatedBy));
    expect(frames().at(-1)).not.toEqual(initial);
    expect(JSON.parse(frames().at(-1)!.content).relays).toEqual(expect.arrayContaining([
      expect.objectContaining({ value: expect.objectContaining({ id: relayParticipant.id, status: "running" }) }),
    ]));
    expect(f.changes.splice(0)).toEqual(["presence"]);
    // The hashed texts are canonical: re-serializing them with the original key-sorting replacer is the identity.
    const sorted = (_key: string, item: unknown) => typeof item === "object" && item !== null && !Array.isArray(item)
      ? Object.fromEntries(Object.entries(item).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)) : item;
    for (const frame of [initial, ...frames()]) {
      for (const text of [frame.content, frame.topology]) expect(JSON.stringify(JSON.parse(text), sorted)).toBe(text);
    }
  });

  it("debounces renewMirroredLeases without hiding native lease changes or leaving retries", async () => {
    const f = await fixture();
    const unsubscribe = f.subscribe();
    clearInputs();
    vi.useFakeTimers();
    try {
      const notify = observation.notify.get(f.root)!;
      const source = f.direct.hosts[0]!;
      // The installed mirror was observed at NOW. A slightly newer local clock lets each
      // valid source sample advance its exact file version while every callback stays in-window.
      const renewalSide = new StoreBridgeSide(f.store, "far", () => NOW + 1_000);
      for (let step = 1; step <= 3; step += 1) {
        const observedAt = NOW + step * 100;
        await renewalSide.renewMirroredLeases([{
          record: { ...source.record, updatedAt: observedAt },
          expiresAt: observedAt + 20_000,
          observedAt,
        }], observedAt);
        notify("presence");
        await vi.advanceTimersByTimeAsync(20); // A separate event-loop turn, still before 100 ms.
        expect(frames()).toEqual([]);
      }
      expect(readHostLease(f.root, source.record.id)?.mirror).toMatchObject({
        remoteHost: "far", observedAt: NOW + 300, sourceObservedAt: NOW + 300,
        sourceUpdatedAt: NOW + 300, sourceExpiresAt: NOW + 20_300,
      });

      vi.mocked(readHostLeases).mockClear();
      const m = measure(f);
      await vi.advanceTimersByTimeAsync(940); // Finish the fixed 1 s scan window, not the event window.
      expect(frames()).toHaveLength(0);
      expect(f.changes).toEqual([]); // Mirror-only renewal fields are not presence changes.
      m.expectAttempts([], [false]); // A lease-content check, no state scan or digest.
      expect(m.reads).toEqual([]);
      expect(m.leaseReads).toEqual([false]);
      expect(vi.getTimerCount()).toBe(0);

      // A real native lease extension is still visible in the next independent burst.
      f.renew(NOW + 90_000);
      notify("presence");
      await vi.advanceTimersByTimeAsync(999); // Scan latency only; event wakes still use 100 ms.
      expect(frames()).toHaveLength(0);
      await vi.advanceTimersByTimeAsync(1);
      expect(frames()).toHaveLength(0);
      expect(f.changes.splice(0)).toEqual(["lease"]);
      m.expectAttempts([], [false, false]);

      // Unsubscribe cancels a newly queued notification; it cannot turn into retries or scans.
      const settledFrames = frames();
      notify("presence");
      await vi.advanceTimersByTimeAsync(50);
      expect(vi.getTimerCount()).toBe(1);
      unsubscribe();
      expect(vi.getTimerCount()).toBe(0);
      await vi.advanceTimersByTimeAsync(1_500); // Past the cancelled 1 s scan deadline.
      expect(frames()).toEqual(settledFrames);
      expect(f.changes).toEqual([]);
      expect(f.failures).toEqual([]);
      m.expectAttempts([], [false, false]);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      unsubscribe();
      vi.useRealTimers();
    }
  });

  // catch: https://github.com/Smarty-Pants-Inc/smarty-dev/issues/21667
  it("bounds full scans with a fixed 1 s deadline while events still wake on the leading edge", async () => {
    const f = await fixture();
    const unsubscribe = f.subscribe();
    clearInputs();
    vi.useFakeTimers();
    try {
      const notify = observation.notify.get(f.root)!;
      for (let index = 0; index < 10; index++) {
        await f.store.put({ key: key("participants", f.participant.id), identity: f.identity,
          value: { ...f.participant, status: `activity-${index}` } });
        notify("presence");
        notify("events");
        await vi.advanceTimersByTimeAsync(0);
        // A state-only hint is not a lease change (pi-fabric#2053, Astra P1).
        // Wake traffic without a manufactured lease or an early full snapshot.
        expect(f.changes.splice(0)).toEqual(["events"]);
        await vi.advanceTimersByTimeAsync(index === 9 ? 99 : 100);
        expect(frames()).toEqual([]);
      }
      await vi.advanceTimersByTimeAsync(1); // First hint's deadline, not last hint + 1 s.
      expect(frames()).toHaveLength(1);
      expect(JSON.parse(frames()[0]!.content).native.participants[0].status).toBe("activity-9");
      expect(f.changes.splice(0)).toEqual(["presence"]);
      expect(vi.getTimerCount()).toBe(0);
      notify("presence"); // At most one later trailing capture, then no idle polling.
      await vi.advanceTimersByTimeAsync(1_000);
      expect(frames()).toHaveLength(1); // Unchanged inputs still reuse the fenced baseline.
      await vi.advanceTimersByTimeAsync(5_000);
      expect(frames()).toHaveLength(1);
      expect(vi.getTimerCount()).toBe(0);
      expect(f.failures).toEqual([]);
    } finally { unsubscribe(); vi.useRealTimers(); }
  });

  it("rejects obsolete SQLite captures and accepts a third only after an out-of-fence resnapshot", async () => {
    const f = await fixture();
    f.subscribe();
    const baseline = frames().at(-1)!;
    // A second real SQLite connection commits exactly between observation and validation.
    // Its lower-level put has no MeshStore async-open yield before the synchronous transaction.
    const writer = await SqliteStateStore.open(f.root, 64 * 1024, 100);
    cleanup.push(() => writer.close());
    const pending: Array<Promise<unknown>> = [];
    const setStatus = (status: string) => {
      pending.push(writer.put({ key: key("participants", f.participant.id), identity: f.identity,
        value: { ...f.participant, status } }));
      // Writes are uncontended and commit synchronously before returning their promise.
      expect(writer.get(key("participants", f.participant.id), { fresh: true })!.value).toMatchObject({ status });
    };
    setStatus("obsolete-0");
    clearInputs();
    const m = measure(f);
    const fence = m.fences.getMockImplementation()!;
    let entered = 0;
    m.fences.mockImplementation(operation => {
      entered += 1;
      if (entered <= 2) setStatus(entered === 1 ? "obsolete-1" : "idle");
      return fence(operation);
    });
    await f.fire();
    await Promise.all(pending);
    expect(frames().map(frame => JSON.parse(frame.content).native.participants[0].status))
      .toEqual(["obsolete-0", "obsolete-1", "idle"]);
    expect(frames().at(-1)).toEqual(baseline);
    expect(f.changes).toEqual([]); // Discarded captures cannot become the subscriber's baseline.
    expect(m.proofs.mock.results.map(result => result.value)).toEqual([false, false, false, false, false, true]);
    expect(m.revisions).toHaveBeenCalledTimes(3);
    expect(m.fences).toHaveBeenCalledTimes(3);
    m.expectAttempts([false, false, false]);
  });

  it("bounds repeated SQLite churn without ever taking a full snapshot inside the fence", async () => {
    const f = await fixture();
    f.subscribe();
    clearInputs();
    const m = measure(f);
    m.proofs.mockReturnValue(false);
    await f.fire();
    expect(m.revisions).toHaveBeenCalledTimes(3);
    expect(m.fences).toHaveBeenCalledTimes(3);
    expect(m.proofs.mock.results.map(result => result.value)).toEqual(Array(6).fill(false));
    m.expectAttempts(Array(3).fill(false));
    expect(f.failures).toEqual([]);
  });

  it.each(["participants", "host-leases"] as const)("rejects directory-only %s churn even when the state revision still proves unchanged", async directory => {
    const f = await fixture();
    let fileEntry: MeshStateEntry | undefined;
    if (directory === "participants") {
      fileEntry = f.store.get(key("participants", f.participant.id), { fresh: true })!;
      await f.store.delete({ key: fileEntry.key });
      writeParticipantFile(f.root, fileEntry);
    }
    f.subscribe();
    const baseline = frames().at(-1)!;
    const revision = f.store.stateRevision();
    const mutate = (step: number) => {
      if (fileEntry) writeParticipantFile(f.root, { ...fileEntry,
        value: { ...f.participant, status: step < 2 ? `obsolete-${step}` : "idle" } });
      else f.renew(NOW + 70_000 + step * 10_000);
    };
    mutate(0);
    clearInputs();
    const m = measure(f);
    const fence = m.fences.getMockImplementation()!;
    let entered = 0;
    m.fences.mockImplementation(operation => {
      entered += 1;
      if (entered <= 2) {
        const stamp = meshDirectoryStamp(f.root, directory);
        mutate(entered);
        expect(meshDirectoryStamp(f.root, directory)).not.toBe(stamp);
      }
      return fence(operation);
    });
    await f.fire();
    expect(f.store.stateRevision()).toBe(revision);
    expect(m.proofs.mock.results.map(result => result.value)).toEqual(Array(6).fill(true));
    expect(m.fences).toHaveBeenCalledTimes(3);
    if (fileEntry) {
      expect(frames().map(frame => JSON.parse(frame.content).native.participants[0].status))
        .toEqual(["obsolete-0", "obsolete-1", "idle"]);
      expect(frames().at(-1)).toEqual(baseline);
      expect(f.changes).toEqual([]);
    } else {
      expect(frames()).toEqual([]); // Three rejected/accepted lease receipts, never a full scan.
      expect(f.changes).toEqual(["lease"]);
      // The accepted third receipt, not either rejected renewal, is the shortening baseline.
      f.renew(NOW + 85_000);
      await f.fire();
      expect(f.changes).toEqual(["lease", "presence"]);
      expect(JSON.parse(frames().at(-1)!.content).native.hosts[0].expiresAt).toBe(NOW + 85_000);
    }
    m.expectAttempts(fileEntry ? [false, false, false] : [false],
      fileEntry ? [false, false, false] : [false, false, false, false]);
  });

  it("retries a deferred capture to convergence and resets its backoff after success", async () => {
    const f = await fixture();
    const logs: string[] = [];
    f.subscribe(line => logs.push(line));
    const prove = f.store.stateUnchangedSince.bind(f.store);
    const m = measure(f);
    m.proofs.mockReturnValue(false);
    vi.useFakeTimers();
    try {
      observation.notify.get(f.root)!("presence");
      await vi.advanceTimersByTimeAsync(1_000); // New scan window; three failed proofs, then unchanged 100 ms retry.
      expect(m.proofs).toHaveBeenCalledTimes(6);
      expect(vi.getTimerCount()).toBe(1);
      await f.store.put({ key: key("participants", f.participant.id), identity: f.identity,
        value: { ...f.participant, status: "running" } });
      m.proofs.mockImplementation(prove); // Successful real proofs, not a false claim that changed rows are unchanged.
      await vi.advanceTimersByTimeAsync(100);
      expect(f.changes).toEqual(["presence"]);
      expect(JSON.parse(frames().at(-1)!.content).native.participants[0].status).toBe("running");
      expect(logs).toEqual(["bridge far: capture deferred: retry 100ms"]);
      // A fresh failure after success must again use the minimum 100 ms retry.
      m.proofs.mockReturnValue(false);
      observation.notify.get(f.root)!("presence");
      await vi.advanceTimersByTimeAsync(1_000); // Only the notification scan window changed, not retry backoff.
      expect(vi.getTimerCount()).toBe(1);
      expect(m.proofs).toHaveBeenCalledTimes(14);
      await vi.advanceTimersByTimeAsync(100);
      expect(m.proofs).toHaveBeenCalledTimes(20);
    } finally { vi.useRealTimers(); }
  });

  it.each(["quiet window", "unsubscribe"] as const)("reports first capture deferral, repeat count at 600 s, and tally on %s", async end => {
    const f = await fixture();
    const logs: string[] = [];
    const unsubscribe = f.subscribe(line => logs.push(line));
    const prove = f.store.stateUnchangedSince.bind(f.store);
    const m = measure(f);
    vi.useFakeTimers();
    try {
      const notifyAndScan = async () => {
        observation.notify.get(f.root)!("presence");
        await vi.advanceTimersByTimeAsync(1_000); // Pure scan timing; retry cadence below remains 100/200 ms.
      };
      await notifyAndScan(); // zero deferrals: the healthy capture is silent
      expect(logs).toEqual([]);
      m.proofs.mockReturnValue(false);
      await notifyAndScan();
      await vi.advanceTimersByTimeAsync(100); // retry is another deferred capture
      expect(logs).toEqual(["bridge far: capture deferred: retry 100ms"]);
      vi.setSystemTime(Date.now() + 600_000);
      await vi.advanceTimersByTimeAsync(200);
      expect(logs[1]).toBe("bridge far: capture deferred; repeated 2 times since last report");
      m.proofs.mockImplementation(prove);
      await vi.advanceTimersByTimeAsync(400);
      expect(logs).toHaveLength(2);
      if (end === "quiet window") await vi.advanceTimersByTimeAsync(60_000);
      else unsubscribe();
      expect(logs).toHaveLength(3);
      expect(logs[2]).toBe("bridge far: capture deferred; ended after 3 occurrences (0 since last report)" +
        (end === "unsubscribe" ? "; unsubscribe" : ""));
      expect(vi.getTimerCount()).toBe(0);
    } finally { unsubscribe(); vi.useRealTimers(); }
  });

  it("summarises 20 deferred captures even when every retry succeeds", async () => {
    const f = await fixture();
    const writer = await SqliteStateStore.open(f.root, 64 * 1024, 100);
    cleanup.push(() => writer.close());
    const logs: string[] = [];
    const unsubscribe = f.subscribe(line => logs.push(line));
    vi.useFakeTimers();
    try {
      const fence = f.store.withStateWriteFence.bind(f.store);
      const writes: Array<Promise<unknown>> = [];
      let churn = false, commits = 0;
      // Real SQLite commits invalidate the observed revision just before validation.
      // Stop churn before each retry so it can accept and notify the presence change.
      const fences = vi.spyOn(f.store, "withStateWriteFence").mockImplementation(operation => {
        if (churn) writes.push(writer.put({ key: key("participants", f.participant.id), identity: f.identity,
          value: { ...f.participant, status: ++commits % 2 ? "running" : "idle" } }));
        return fence(operation);
      });
      for (let i = 0; i < 20; i++) {
        fences.mockClear();
        churn = true;
        observation.notify.get(f.root)!("presence");
        await vi.advanceTimersByTimeAsync(1_000);
        await Promise.all(writes.splice(0));
        expect(fences.mock.results.map(result => result.value)).toEqual([false, false, false]);
        churn = false;
        await vi.advanceTimersByTimeAsync(100);
        expect(fences.mock.results.map(result => result.value)).toEqual([false, false, false, true]);
      }
      expect(f.failures).toEqual([]);
      expect(f.changes).toEqual(Array(20).fill("presence"));
      expect(logs, "deferral lines before quiet").toHaveLength(1);
      expect(logs[0]).toBe("bridge far: capture deferred: retry 100ms");
      await vi.advanceTimersByTimeAsync(59_999);
      expect(logs).toHaveLength(1);
      await vi.advanceTimersByTimeAsync(1);
      expect(logs).toEqual([
        "bridge far: capture deferred: retry 100ms",
        "bridge far: capture deferred; ended after 20 occurrences (19 since last report)",
      ]);
      expect(fences).toHaveBeenCalledTimes(4); // The journal timer never scans the store.
      expect(vi.getTimerCount()).toBe(0);
    } finally { unsubscribe(); vi.useRealTimers(); }
  });

  it.each(["hosts", "participants", "lease"] as const)("detects externally removed mirror %s and repairs real held authority", async removed => {
    const f = await fixture();
    f.subscribe();
    const baseline = frames().at(-1)!;
    const id = f.direct.hosts[0]!.record.id;
    expect(f.side.holds(id, f.direct.hosts[0]!.record.identity)).toBe(true);
    if (removed === "lease") fs.unlinkSync(hostLeasePath(f.root, id));
    else await f.store.delete({ key: key(removed, id) });
    clearInputs();
    await f.fire();
    expect(f.changes.splice(0)).toEqual(["presence"]);
    const missing = frames().at(-1)!;
    expect(JSON.parse(missing.content).native).toEqual(JSON.parse(baseline.content).native);
    expect(missing.content).not.toBe(baseline.content);
    await f.side.mirror(f.direct);
    expect(f.store.get(key("hosts", id), { fresh: true })!.value).toMatchObject({ id, remoteHost: "far" });
    expect(f.store.get(key("participants", id), { fresh: true })!.value).toMatchObject({ id, remoteHost: "far" });
    expect(readHostLease(f.root, id)).toMatchObject({ id, mirrorLease: 1, mirror: { remoteHost: "far" } });
    await f.fire();
    expect(frames().at(-1)).toEqual(baseline);
    expect(f.changes.splice(0)).toEqual(["presence"]);
    expect(f.side.holds(id, f.direct.hosts[0]!.record.identity)).toBe(true);
    await f.side.publish({ topic: "fleet.work.snapshot", kind: "ask", from: f.direct.hosts[0]!.record.identity,
      to: f.host.id, text: "repaired", data: { bridge: { from: "far", id: `repair-${removed}` } } }, [id]);
    expect(f.store.read({ limit: 10 }).map(event => event.text)).toEqual(["repaired"]);
    // A remote can still never replace the native's reserved identity on this link.
    await f.side.mirror({ hosts: [...f.direct.hosts, ...f.native.hosts], participants: [...f.direct.participants, ...f.native.participants] });
    expect(f.store.get(key("hosts", f.host.id), { fresh: true })!.value).toEqual(f.host);
    expect(f.side.holds(f.host.id, f.identity)).toBe(false);
  });
});
