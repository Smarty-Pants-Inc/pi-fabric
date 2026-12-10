import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { LifecycleBroker } from "../src/lifecycle/broker.js";
import {
  FABRIC_PARTICIPANT_LIFECYCLE_TOPIC,
  type FabricLifecycleEvent,
  type FabricLifecycleSubscription,
} from "../src/lifecycle/types.js";
import { MeshStore, type MeshBatchOperation, type MeshIdentity } from "../src/mesh/store.js";
import { ParticipantDirectory } from "../src/topology/participant-directory.js";
import { removeHostLease } from "../src/topology/host-leases.js";
import type {
  FabricParticipantInfo,
  FabricParticipantSource,
} from "../src/topology/types.js";

const roots: string[] = [];
const brokers: LifecycleBroker[] = [];

const targetIdentity: MeshIdentity = {
  id: "session:target",
  name: "main",
  kind: "main",
  sessionId: "target",
};

const sourceIdentity: MeshIdentity = {
  id: "session:source",
  name: "Peer source",
  kind: "main",
  sessionId: "source",
};

const participant = (
  identity: MeshIdentity,
  local: boolean,
): FabricParticipantInfo => ({
  format: 1,
  id: identity.id,
  kind: identity.kind === "main" ? "root" : identity.kind,
  rootId: identity.id,
  ownerHostId: identity.id,
  ownerIdentityId: identity.id,
  name: identity.name,
  status: "idle",
  runner: "pi",
  transport: "host",
  capabilities: ["steer", "followUp", "fabric"],
  ...(identity.sessionId ? { sessionId: identity.sessionId } : {}),
  startedAt: 1,
  updatedAt: 1,
  controlProtocol: "v1",
  local,
  stale: false,
});

const participants = (localId: string): FabricParticipantSource => {
  const records = [
    participant(targetIdentity, targetIdentity.id === localId),
    participant(sourceIdentity, sourceIdentity.id === localId),
  ];
  return {
    list: () => records,
    get: (id) => records.find((record) => record.id === id),
    self: () => records[0]!,
    peers: () => [],
    async refresh() {},
    scheduleRefresh() {},
  };
};

const source = {
  id: sourceIdentity.id,
  name: sourceIdentity.name,
  kind: "root" as const,
  rootId: sourceIdentity.id,
  runner: "pi" as const,
  ownerHostId: sourceIdentity.id,
  ownerIdentityId: sourceIdentity.id,
};

const waitFor = async (predicate: () => boolean, timeoutMs = 2_000): Promise<void> => {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("Timed out waiting for lifecycle delivery");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
};

afterEach(async () => {
  await Promise.all(brokers.splice(0).map((broker) => broker.close()));
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

describe("LifecycleBroker", () => {
  it.each(["file", "sqlite"] as const)("rechecks strict admission after operations, before durable subscription commit (%s)", async stateBackend => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-lifecycle-admission-")); roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100, { stateBackend });
    const broker = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 }, vi.fn());
    brokers.push(broker);
    const request = { from: source.id, events: ["pi.agent_settled" as const], to: targetIdentity.id,
      delivery: "followUp" as const, triggerTurn: false };
    const subscription = await broker.subscribe(request);
    const original = mesh.writeBatch.bind(mesh);
    const arm = (ops: MeshBatchOperation[]): MeshBatchOperation[] => ops.map(op => op.kind === "put"
      ? { ...op, value: (now: number) => { broker.pause(true); return typeof op.value === "function" ? op.value(now) : op.value; } }
      : { ...op, condition: current => { broker.pause(true); return op.condition?.(current) ?? true; } });
    const batch = vi.spyOn(mesh, "writeBatch").mockImplementation(input => original({ ...input, ops: arm(input.ops),
      prepare: (view, files) => arm(input.prepare?.(view, files) ?? []) }));
    try {
      await expect(broker.subscribe(request)).rejects.toThrow("admission is held");
      expect(broker.list().map(row => row.id)).toEqual([subscription.id]);
      broker.resume();
      await expect(broker.unsubscribe(subscription.id)).rejects.toThrow("admission is held");
      expect(broker.list().map(row => row.id)).toEqual([subscription.id]);
    } finally { batch.mockRestore(); broker.resume(); await broker.close(); mesh.closeState(); }
  });

  it("3864 retains an awaited delivery receipt without advancing a cursor after lease loss", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-lifecycle-lease-")); roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    let leased = true;
    const deliver = vi.fn(async () => { await Promise.resolve(); leased = false; });
    const broker = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100, canConsumeMesh: () => leased }, deliver);
    brokers.push(broker);
    const sub = await broker.subscribe({ from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false });
    broker.start();
    await mesh.publish({ topic: FABRIC_PARTICIPANT_LIFECYCLE_TOPIC, kind: "pi.agent_settled", from: sourceIdentity,
      data: { version: 1, event: "pi.agent_settled", source, occurredAt: 42 } });
    await waitFor(() => deliver.mock.calls.length === 1);
    await new Promise(resolve => setTimeout(resolve, 80));
    expect(broker.list()[0]?.afterSequence).toBe(sub.afterSequence);
    leased = true;
    broker.resume(); // the real lease grant path resumes the gated broker
    await waitFor(() => broker.list()[0]?.afterSequence === mesh.latestSequence());
    expect(deliver).toHaveBeenCalledOnce();
  });
  it.each([false, true])("3864 fences the cursor/once receipt under the commit lock after lease loss (once=%s)", async once => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-lifecycle-commit-lease-")); roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    let leased = true;
    const deliver = vi.fn();
    const broker = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100, canConsumeMesh: () => leased }, deliver);
    brokers.push(broker);
    const sub = await broker.subscribe({ from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false, once });
    const write = mesh.writeBatch.bind(mesh);
    const waiting = vi.spyOn(mesh, "writeBatch").mockImplementation(async input => {
      // Renewal fails while cursor persistence is waiting for its mesh lock.
      leased = false;
      return write(input);
    });
    broker.start();
    await mesh.publish({ topic: FABRIC_PARTICIPANT_LIFECYCLE_TOPIC, kind: "pi.agent_settled", from: sourceIdentity,
      data: { version: 1, event: "pi.agent_settled", source, occurredAt: 42 } });
    await waitFor(() => deliver.mock.calls.length === 1);
    await new Promise(resolve => setTimeout(resolve, 80));
    expect(broker.list()).toHaveLength(1);
    expect(broker.list()[0]?.afterSequence).toBe(sub.afterSequence);
    waiting.mockRestore(); leased = true;
    broker.resume(); // the real lease grant path resumes the gated broker
    await waitFor(() => once ? broker.list().length === 0 : broker.list()[0]?.afterSequence === mesh.latestSequence());
    expect(deliver).toHaveBeenCalledOnce();
  });

  it.each([["file", false], ["file", true], ["sqlite", false], ["sqlite", true]] as const)(
    "blocks release on an unconfirmed delivered cursor/once deletion without replay (%s, once=%s)", async (stateBackend, once) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-")); roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100, { stateBackend });
    const deliveries = vi.fn();
    const broker = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 }, deliveries);
    brokers.push(broker);
    const sub = await broker.subscribe({ from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false, once });
    const storage = once ? vi.spyOn(mesh, "delete") : vi.spyOn(mesh, "put");
    storage.mockRejectedValue(new Error("delivered receipt fsync failed"));
    broker.start();
    await mesh.publish({ topic: FABRIC_PARTICIPANT_LIFECYCLE_TOPIC, kind: "pi.agent_settled", from: sourceIdentity,
      data: { version: 1, event: "pi.agent_settled", source, occurredAt: 42 } });
    await waitFor(() => deliveries.mock.calls.length > 0);
    broker.pause();
    await expect(broker.checkpointForRelease()).rejects.toThrow(/unconfirmed|receipt|fsync/i);
    expect(deliveries).toHaveBeenCalledTimes(1);
    broker.resume(); await new Promise(resolve => setTimeout(resolve, 80)); broker.pause();
    expect(deliveries).toHaveBeenCalledTimes(1);
    // Retrying persistence must not re-execute the accepted activation.
    storage.mockRestore();
    await broker.checkpointForRelease();
    expect(once ? broker.list().length : broker.list()[0]?.afterSequence).toBe(once ? 0 : mesh.latestSequence());
    await broker.close();
    const successor = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 }, deliveries);
    brokers.push(successor); successor.start();
    await new Promise(resolve => setTimeout(resolve, 80));
    expect(deliveries).toHaveBeenCalledTimes(1);
    if (once) expect(successor.list().find(s => s.id === sub.id)).toBeUndefined();
    else expect(successor.list()[0]?.id).toBe(sub.id);
    await successor.close(); mesh.closeState();
  });


  it("confirms a visible delivered cursor after its put threw without re-executing delivery", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-")); roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    const deliveries = vi.fn();
    const broker = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 }, deliveries); brokers.push(broker);
    await broker.subscribe({ from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false, once: false });
    const put = mesh.put.bind(mesh);
    const storage = vi.spyOn(mesh, "put").mockImplementation(async input => {
      await put(input); throw Error("visible cursor has unconfirmed write receipt");
    });
    broker.start();
    await mesh.publish({ topic: FABRIC_PARTICIPANT_LIFECYCLE_TOPIC, kind: "pi.agent_settled", from: sourceIdentity,
      data: { version: 1, event: "pi.agent_settled", source, occurredAt: 42 } });
    await waitFor(() => deliveries.mock.calls.length === 1); broker.pause();
    await expect(broker.checkpointForRelease()).rejects.toThrow(/unconfirmed write receipt/);
    expect(broker.list()[0]?.afterSequence).toBe(mesh.latestSequence());
    storage.mockRestore();
    await broker.checkpointForRelease(); // repairs only the same exact accepted receipt
    broker.resume(); await new Promise(resolve => setTimeout(resolve, 80)); broker.pause();
    expect(deliveries).toHaveBeenCalledTimes(1);
  });

  it("retains a once-delete obligation that became visible before its write failed", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-")); roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    const deliveries = vi.fn();
    const broker = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 }, deliveries); brokers.push(broker);
    await broker.subscribe({ from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false, once: true });
    const remove = mesh.delete.bind(mesh);
    const storage = vi.spyOn(mesh, "delete").mockImplementation(async input => {
      await remove(input); throw Error("indeterminate deletion receipt");
    });
    broker.start();
    await mesh.publish({ topic: FABRIC_PARTICIPANT_LIFECYCLE_TOPIC, kind: "pi.agent_settled", from: sourceIdentity,
      data: { version: 1, event: "pi.agent_settled", source, occurredAt: 42 } });
    await waitFor(() => deliveries.mock.calls.length === 1); broker.pause();
    await expect(broker.checkpointForRelease()).rejects.toThrow(/once deletion receipt.*unconfirmed/);
    expect(broker.list()).toEqual([]); // visible absence is not a confirmed durable write
    storage.mockRestore();
    await expect(broker.checkpointForRelease()).rejects.toThrow(/unconfirmed/);
    expect(deliveries).toHaveBeenCalledTimes(1);
  });

  // smarty-dev#557: every host read the whole directory for every subscription on every poll,
  // about a quarter of a core per idle Pi on the fleet mesh.
  it("reads the directory only for subscriptions behind the log whose target this host publishes", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
    roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    const here = new ParticipantDirectory(mesh, {
      enabled: true, hostId: targetIdentity.id, rootId: targetIdentity.id, identity: targetIdentity,
      heartbeatMs: 60_000, leaseMs: 60_000,
    });
    here.registerSource(() => [here.root({
      id: targetIdentity.id, name: "Main", kind: "main", status: "idle", runner: "pi", transport: "host",
      updatedAt: 1, pendingMessages: false, local: true,
    })]);
    expect(here.publishes(targetIdentity.id)).toBe(false);          // nothing published yet
    await here.refresh();
    expect([here.publishes(targetIdentity.id), here.publishes("main"), here.publishes(sourceIdentity.id)])
      .toEqual([true, true, false]);
    const subscribe = (id: string, to: string, afterSequence: number) => mesh.put({
      key: `topology/subscriptions/${id}`, identity: targetIdentity, value: {
        format: 1, id, from: source.id, events: ["pi.agent_settled"], to, delivery: "followUp",
        triggerTurn: false, once: false, afterSequence, createdAt: 1, updatedAt: 1, createdBy: targetIdentity,
      } satisfies FabricLifecycleSubscription,
    });
    await mesh.publish({ topic: "unrelated", from: sourceIdentity, text: "one" });
    await subscribe("elsewhere", sourceIdentity.id, 0);            // behind, but another host's target
    await subscribe("here", targetIdentity.id, mesh.latestSequence()); // this host's, caught up
    const gets = vi.spyOn(here, "get");
    const lists = vi.spyOn(here, "list");
    const broker = new LifecycleBroker(mesh, targetIdentity, here,
      { enabled: true, pollMs: 20, maxReadEvents: 100 }, () => {});
    brokers.push(broker);
    broker.start();
    await new Promise((resolve) => setTimeout(resolve, 200));      // about ten polls
    expect(gets).not.toHaveBeenCalled();
    expect(lists).not.toHaveBeenCalled();
    // A new event puts this host's subscription behind: it is read and drained, the other is not.
    const reads = vi.spyOn(mesh, "read");
    await mesh.publish({ topic: "unrelated", from: sourceIdentity, text: "two" });
    await waitFor(() => reads.mock.calls.length > 0);
    // One project directory build per drain (upstream ee2b27b8) serves the lookup;
    // any individual lookup is for this host's target only.
    expect(lists.mock.calls.length + gets.mock.calls.length).toBeGreaterThan(0);
    expect(gets.mock.calls.every(([id]) => id === targetIdentity.id)).toBe(true);
    expect((mesh.get("topology/subscriptions/elsewhere")?.value as FabricLifecycleSubscription).afterSequence)
      .toBe(0);
  });

  it.each(["file", "sqlite"] as const)("delivers only new matching source events and removes one-shot subscriptions (%s)", async stateBackend => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
    roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100, { stateBackend });
    const directory = participants(targetIdentity.id);
    const deliveries: Array<{
      subscription: FabricLifecycleSubscription;
      event: FabricLifecycleEvent;
    }> = [];
    const target = new LifecycleBroker(
      mesh,
      targetIdentity,
      directory,
      { enabled: true, pollMs: 20, maxReadEvents: 100 },
      (subscription, event) => {
        deliveries.push({ subscription, event });
      },
    );
    const publisher = new LifecycleBroker(
      mesh,
      sourceIdentity,
      participants(sourceIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 },
      () => {},
    );
    brokers.push(target, publisher);

    await mesh.publish({
      topic: FABRIC_PARTICIPANT_LIFECYCLE_TOPIC,
      kind: "pi.agent_settled",
      from: sourceIdentity,
      data: {
        version: 1,
        event: "pi.agent_settled",
        source,
        occurredAt: 1,
      },
    });
    const subscription = await target.subscribe({
      from: source.id,
      events: ["pi.agent_settled"],
      to: targetIdentity.id,
      delivery: "followUp",
      triggerTurn: false,
      once: true,
    });
    target.start();
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(deliveries).toEqual([]);

    await publisher.publish({ source, event: "pi.turn_end", data: { turnIndex: 1 } });
    await publisher.publish({
      source: { ...source, ownerHostId: "host:forged" },
      event: "pi.agent_settled",
    });
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(deliveries).toEqual([]);

    await publisher.publish({
      source,
      event: "pi.agent_settled",
      occurredAt: 42,
      data: { privateTranscript: undefined, idle: true },
    });
    await waitFor(() => deliveries.length === 1);

    expect(deliveries[0]).toMatchObject({
      subscription: {
        id: subscription.id,
        from: source.id,
        to: targetIdentity.id,
        triggerTurn: false,
      },
      event: {
        event: "pi.agent_settled",
        source: { id: source.id, kind: "root" },
        occurredAt: 42,
        data: { idle: true },
      },
    });
    await waitFor(() => target.list().length === 0);
    await target.close(); await publisher.close(); mesh.closeState();
  });

  // smarty-dev#557: the target's host saved the cursor after every new mesh event, a whole
  // shared-state write each, although almost none of those events matched.
  it("saves a cursor for a delivery or a decided skip, and otherwise only once a page ahead", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
    roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    const delivered: FabricLifecycleEvent[] = [];
    const directory = participants(targetIdentity.id);
    const target = new LifecycleBroker(mesh, targetIdentity, directory,
      { enabled: true, pollMs: 20, maxReadEvents: 5 }, (_subscription, event) => { delivered.push(event); });
    const publisher = new LifecycleBroker(mesh, sourceIdentity, participants(sourceIdentity.id),
      { enabled: true, pollMs: 60_000, maxReadEvents: 5 }, () => {});
    brokers.push(target, publisher);
    const { id } = await target.subscribe({
      from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false, once: false,
    });
    const saved = () => mesh.get(`topology/subscriptions/${id}`)!;
    const cursor = () => (saved().value as FabricLifecycleSubscription).afterSequence;
    const unrelated = () => mesh.publish({ topic: "unrelated", from: sourceIdentity, text: "noise" });
    const version = saved().version;
    const reads = vi.spyOn(mesh, "read");
    target.start();
    for (let index = 0; index < 3; index++) await unrelated();
    await waitFor(() => reads.mock.calls.length > 0);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(saved().version).toBe(version);                         // passed unmatched events: not saved
    const gets = vi.spyOn(directory, "get");
    const settled = reads.mock.calls.length;
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(reads.mock.calls.length).toBe(settled);                 // caught up in memory: no more reads,
    expect(gets).not.toHaveBeenCalled();                           // and no directory reads either
    await unrelated();
    await unrelated();                                             // five unsaved: a page ahead
    await waitFor(() => cursor() === mesh.latestSequence());
    await publisher.publish({ source, event: "pi.agent_settled" });
    await waitFor(() => delivered.length === 1);
    await waitFor(() => cursor() === mesh.latestSequence());       // a delivery: saved at once
    expect((saved().value as FabricLifecycleSubscription).lastEventId).toBe(delivered[0]!.id);
    await publisher.publish({ source: { ...source, ownerHostId: "host:forged" }, event: "pi.agent_settled" });
    await waitFor(() => cursor() === mesh.latestSequence());       // skipped for good: saved at once
    expect(delivered).toHaveLength(1);
  });

  it.each(["file", "sqlite"] as const)("scans unsaved events again after a restart without delivering anything twice (%s)", async stateBackend => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
    roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100, { stateBackend });
    const delivered: string[] = [];
    const broker = () => {
      const value = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
        { enabled: true, pollMs: 20, maxReadEvents: 100 }, (_subscription, event) => { delivered.push(event.id); });
      brokers.push(value);
      return value;
    };
    const publisher = new LifecycleBroker(mesh, sourceIdentity, participants(sourceIdentity.id),
      { enabled: true, pollMs: 60_000, maxReadEvents: 100 }, () => {});
    brokers.push(publisher);
    const first = broker();
    const { id } = await first.subscribe({
      from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false, once: false,
    });
    first.start();
    await publisher.publish({ source, event: "pi.agent_settled" });
    await waitFor(() => delivered.length === 1);
    await publisher.publish({ source, event: "pi.turn_end" });   // not subscribed: stays unsaved
    await mesh.publish({ topic: "unrelated", from: sourceIdentity, text: "noise" });
    await new Promise((resolve) => setTimeout(resolve, 100));
    await first.close();
    const savedCursor = (mesh.get(`topology/subscriptions/${id}`)!.value as FabricLifecycleSubscription).afterSequence;
    expect(savedCursor).toBeLessThan(mesh.latestSequence());
    const second = broker();
    second.start();
    await new Promise((resolve) => setTimeout(resolve, 150));
    expect(delivered).toHaveLength(1);
    await publisher.publish({ source, event: "pi.agent_settled" });
    await waitFor(() => delivered.length === 2);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(new Set(delivered).size).toBe(2);
    await second.close(); await publisher.close(); mesh.closeState();
  });

  // A publisher writes the sequence counter under the lock BEFORE it appends the event (and, with
  // the event archive on, syncs the archive in between). mesh.latestSequence() counts that
  // reservation. A drain that ran in that window found no event to read and moved the cursor onto
  // the reserved sequence, so the event was never delivered once it was appended.
  describe.skipIf(process.platform === "win32")("a sequence that is reserved but not appended yet", () => {
    const settled = (occurredAt: number) => ({ topic: FABRIC_PARTICIPANT_LIFECYCLE_TOPIC, kind: "pi.agent_settled",
      from: sourceIdentity, data: { version: 1, event: "pi.agent_settled", source, occurredAt } });
    // One delivered event, then a second publisher (another process) held between its reservation and its append.
    const reserve = async () => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
      roots.push(root);
      const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100, { stateBackend: "file" });
      const delivered: FabricLifecycleEvent[] = [];
      const broker = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
        { enabled: true, pollMs: 20, maxReadEvents: 100 }, (_subscription, event) => { delivered.push(event); });
      brokers.push(broker);
      const { id } = await broker.subscribe({
        from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
        delivery: "followUp", triggerTurn: false, once: false,
      });
      broker.start();
      const first = await mesh.publish(settled(1));
      await waitFor(() => delivered.length === 1);
      const pause = path.join(root, "pause");
      const child = spawn(process.execPath,
        [path.resolve("tests/fixtures/mesh-sync-reserve-pause.mjs"), mesh.root, JSON.stringify(settled(2))],
        { cwd: process.cwd(), stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, PI_FABRIC_TEST_PAUSE_AFTER_RESERVE: pause } });
      const output = { stdout: "", stderr: "" };
      child.stdout.on("data", chunk => { output.stdout += String(chunk); });
      child.stderr.on("data", chunk => { output.stderr += String(chunk); });
      const exited = new Promise<number | null>(resolve => child.once("close", code => resolve(code)));
      const stop = async () => {
        if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
        await exited; await broker.close(); mesh.closeState();
      };
      try {
        await waitFor(() => {
          if (child.exitCode !== null) throw new Error(`publisher exited early: ${output.stderr}`);
          return fs.existsSync(`${pause}.reserved`);
        }, 20_000);
        // The window: the counter already holds the next sequence, the log does not hold its event.
        expect(mesh.latestSequence()).toBe(first.sequence + 1);
        expect(mesh.lastEventSequence()).toBe(first.sequence);
        expect(mesh.read({ after: first.sequence })).toEqual([]);
      } catch (error) { await stop(); throw error; }
      // Drain passes, as any wake starts them (a lease renewal, a state commit).
      const drain = async (count: number) => {
        const passes = vi.spyOn(mesh, "stateToken");
        for (let pass = 1; pass <= count; pass += 1) {
          broker.resume();
          await waitFor(() => passes.mock.calls.length >= pass);
          await new Promise(resolve => setTimeout(resolve, 20));
        }
        passes.mockRestore();
      };
      const cursor = () => (mesh.get(`topology/subscriptions/${id}`, { fresh: true })!.value as FabricLifecycleSubscription).afterSequence;
      return { mesh, broker, delivered, first, child, exited, output, drain, cursor, stop, release: () => fs.writeFileSync(`${pause}.go`, "") };
    };

    it("is delivered when a drain ran between the reservation and the append", async () => {
      const race = await reserve();
      try {
        await race.drain(3);
        expect(race.child.exitCode, "the publisher is still paused before its append").toBeNull();
        race.release();
        expect(await race.exited, race.output.stderr).toBe(0);
        const appended = JSON.parse(race.output.stdout) as { id: string; sequence: number };
        expect(appended.sequence).toBe(race.first.sequence + 1);
        race.broker.resume();
        await waitFor(() => race.delivered.length === 2);
        expect(race.delivered[1]!.id).toBe(appended.id);
        await waitFor(() => race.cursor() === appended.sequence);
      } finally { await race.stop(); }
    }, 30_000);

    // The publisher died before its append: the reserved sequence stays a gap. The broker must
    // not read the log again on every wake while it waits for an event that never comes.
    it("costs at most one event read when its publisher dies before the append, and the next event is delivered", async () => {
      const race = await reserve();
      try {
        race.child.kill("SIGKILL");
        await race.exited;
        const reads = vi.spyOn(race.mesh, "read");
        await race.drain(5);
        expect(reads.mock.calls.length).toBeLessThanOrEqual(1);
        reads.mockRestore();
        const next = await race.mesh.publish(settled(3));
        expect(next.sequence).toBe(race.first.sequence + 2);
        race.broker.resume();
        await waitFor(() => race.delivered.length === 2);
        expect(race.delivered[1]!.id).toBe(next.id);
      } finally { await race.stop(); }
    }, 30_000);
  });

  // The store reads the log's last sequence from a bounded window at its end (maxEventBytes + 1).
  // A last line that window cannot hold (a store with a larger limit wrote it, or an append was cut
  // short) decodes to nothing there. That is not an empty log: read as "sequence 0" it parked a
  // subscription that had a complete event to read, and it cut the archive read short so the page
  // came from the retained live suffix instead, passing over archived events (pi-fabric#2106).
  describe("a log whose last line does not fit this store's tail window", () => {
    const settled = (occurredAt: number) => ({ topic: FABRIC_PARTICIPANT_LIFECYCLE_TOPIC, kind: "pi.agent_settled",
      from: sourceIdentity, data: { version: 1, event: "pi.agent_settled", source, occurredAt } });
    // A subscription at sequence 0 and one matching event; `tail` then makes the last line too long for a 64 KiB store.
    const pending = async (tail: (root: string) => Promise<void>, archive = false) => {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
      roots.push(root);
      const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100, { stateBackend: "file" });
      const delivered: FabricLifecycleEvent[] = [];
      const broker = new LifecycleBroker(mesh, targetIdentity, participants(targetIdentity.id),
        { enabled: true, pollMs: 20, maxReadEvents: 100 }, (_subscription, event) => { delivered.push(event); });
      brokers.push(broker);
      const { id } = await broker.subscribe({
        from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
        delivery: "followUp", triggerTurn: false, once: false,
      });
      const cursor = () => (mesh.get(`topology/subscriptions/${id}`, { fresh: true })!.value as FabricLifecycleSubscription).afterSequence;
      if (archive) {
        const dir = path.join(root, "archive");
        fs.mkdirSync(dir, { mode: 0o700 });
        fs.writeFileSync(path.join(mesh.root, "event-archive.json"), JSON.stringify({ version: 1, dir }));
      }
      await tail(mesh.root);
      // Wakes, as a lease renewal or a state commit starts them; nothing is appended meanwhile.
      const drain = async () => {
        broker.start();
        for (let wake = 0; wake < 5; wake += 1) {
          broker.resume();
          await new Promise(resolve => setTimeout(resolve, 30));
        }
      };
      return { mesh, delivered, drain, cursor };
    };
    const wide = (root: string, options: { maxEventLogBytes?: number; retainedEventLogBytes?: number } = {}) =>
      new MeshStore(root, 256 * 1024, 100, { stateBackend: "file", ...options });
    const other = (bytes: number) => ({ topic: "ops.other", from: sourceIdentity, text: "x".repeat(bytes) });

    it("delivers the event before a line longer than this store's limit", async () => {
      let first: { id: string; sequence: number } | undefined;
      const { mesh, delivered, drain } = await pending(async root => {
        const writer = wide(root);
        try {
          first = await writer.publish(settled(1));
          await writer.publish(other(72 * 1024));
        } finally { writer.closeState(); }
      });
      try {
        expect(mesh.read({ after: 0 }).map(event => event.sequence)).toEqual([first!.sequence]);
        await drain();
        expect(delivered.map(event => event.id)).toEqual([first!.id]);
        // The long line is an appended event: the last sequence, though this store's reads pass over it.
        expect(mesh.lastEventSequence()).toBe(first!.sequence + 1);
      } finally { mesh.closeState(); }
    });

    it("delivers the event before a long torn append", async () => {
      let first: { id: string; sequence: number } | undefined;
      const { mesh, delivered, drain } = await pending(async root => {
        const writer = wide(root);
        try { first = await writer.publish(settled(1)); } finally { writer.closeState(); }
        // A writer that died inside its append: most of a line, no newline.
        fs.appendFileSync(path.join(root, "events.jsonl"),
          `{"id":"torn","sequence":${first!.sequence + 1},"topic":"ops.other","text":"${"x".repeat(70 * 1024)}`);
      });
      try {
        expect(mesh.read({ after: 0 }).map(event => event.sequence)).toEqual([first!.sequence]);
        await drain();
        expect(delivered.map(event => event.id)).toEqual([first!.id]);
        expect(mesh.lastEventSequence()).toBe(first!.sequence);
      } finally { mesh.closeState(); }
    });

    // A write cut at its last byte leaves a whole JSON line without its newline. Its publisher was
    // told the publish failed, and the next publish truncates it: it is not an event.
    it.each([["short", 0], ["longer than this store's limit", 72 * 1024]] as const)(
      "neither delivers nor passes a %s last line that has no newline yet", async (_name, padding) => {
        let first: { id: string; sequence: number } | undefined;
        const { mesh, delivered, drain, cursor } = await pending(async root => {
          const writer = wide(root);
          try { first = await writer.publish(settled(1)); } finally { writer.closeState(); }
          fs.appendFileSync(path.join(root, "events.jsonl"), JSON.stringify({ ...settled(2), id: "cut",
            sequence: first!.sequence + 1, text: "x".repeat(padding), createdAt: Date.now() }));
        });
        try {
          await drain();
          expect(delivered.map(event => event.id)).toEqual([first!.id]);
          expect(mesh.lastEventSequence()).toBe(first!.sequence);
          expect(cursor()).toBe(first!.sequence);
        } finally { mesh.closeState(); }
      });

    it("delivers an archived event that compaction took out of the live log", async () => {
      let first: { id: string; sequence: number } | undefined;
      const { mesh, delivered, drain } = await pending(async root => {
        // The smallest live log a 256 KiB store keeps: 22 mid-size events push the first one out of it.
        const writer = wide(root, { maxEventLogBytes: 288 * 1024, retainedEventLogBytes: 256 * 1024 + 1 });
        try {
          first = await writer.publish(settled(1));
          for (let index = 0; index < 22; index += 1) await writer.publish(other(16_000));
          await writer.publish(other(72 * 1024));
        } finally { writer.closeState(); }
      }, true);
      try {
        expect(mesh.oldestSequence(), "the live log no longer holds the first event").toBeGreaterThan(first!.sequence);
        expect(mesh.read({ after: 0, limit: 1 }).map(event => event.id)).toEqual([first!.id]);
        await drain();
        expect(delivered.map(event => event.id)).toEqual([first!.id]);
      } finally { mesh.closeState(); }
    });
  });

  // review/astra on #49: with the runtime read cache, a publisher's cached listing must not
  // hide a subscription another host created a moment ago; the event would be lost for good.
  it("delivers an event emitted right after another host subscribes, despite the read cache", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
    roots.push(root);
    const meshRoot = path.join(root, "mesh");
    // Two hosts: separate stores on one mesh root; the publisher's store caches reads for 60 s.
    const targetMesh = new MeshStore(meshRoot, 64 * 1024, 100);
    const publisherMesh = new MeshStore(meshRoot, 64 * 1024, 100, { readCacheMs: 60_000 });
    const deliveries: FabricLifecycleEvent[] = [];
    const target = new LifecycleBroker(targetMesh, targetIdentity, participants(targetIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 }, (_subscription, event) => { deliveries.push(event); });
    // A long poll interval: nothing but the fresh read can refresh the publisher's cached view.
    const publisher = new LifecycleBroker(publisherMesh, sourceIdentity, participants(sourceIdentity.id),
      { enabled: true, pollMs: 60_000, maxReadEvents: 100 }, () => {});
    brokers.push(target, publisher);
    target.start();
    await targetMesh.put({ key: "unrelated/key", value: 1, identity: targetIdentity });   // the state file exists
    // The publisher reads (and caches) the state while nobody subscribes.
    await publisher.publish({ source, event: "pi.agent_settled", occurredAt: 1 });
    expect(publisherMesh.listAll("topology/subscriptions/")).toEqual([]);
    await target.subscribe({
      from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false, once: false,
    });
    expect(publisherMesh.listAll("topology/subscriptions/")).toEqual([]);   // its cached view is stale
    await publisher.publish({ source, event: "pi.agent_settled", occurredAt: 2 });
    await waitFor(() => deliveries.length === 1);
    expect(deliveries[0]).toMatchObject({ event: "pi.agent_settled", occurredAt: 2 });
  });

  // review/astra on #49: the receiving side skips an event whose source is not the current
  // owner, for good. A cached view where the source's lease had lapsed must not decide that.
  it.each(["files", "legacy state"])("delivers an event from a source whose lease was renewed after the receiver's cached read (%s)", async mode => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
    roots.push(root);
    const meshRoot = path.join(root, "mesh");
    const targetMesh = new MeshStore(meshRoot, 64 * 1024, 100, { readCacheMs: 60_000 });
    const sourceMesh = new MeshStore(meshRoot, 64 * 1024, 100);
    const directory = (mesh: MeshStore, identity: MeshIdentity, leaseMs: number) => {
      const value = new ParticipantDirectory(mesh, {
        enabled: true, hostId: identity.id, rootId: identity.id, identity: { ...identity, kind: "actor" },
        heartbeatMs: 100, leaseMs,
      });
      value.registerSource(() => [{
        format: 1, id: identity.id, kind: "root", rootId: identity.id, ownerHostId: identity.id,
        ownerIdentityId: identity.id, name: identity.name, status: "idle", runner: "pi", transport: "host",
        capabilities: ["steer", "followUp", "fabric"], startedAt: 1, updatedAt: 2, pendingMessages: false,
        controlProtocol: "v1",
      }]);
      return value;
    };
    const sourceDirectory = directory(sourceMesh, sourceIdentity, 1_000);
    const targetDirectory = directory(targetMesh, targetIdentity, 60_000);   // the receiver stays live
    await sourceDirectory.refresh();                           // the source's lease: 1 s
    await targetDirectory.refresh();
    if (mode === "legacy state") {
      // Explicitly model a live pre-capability receiver. This must force source state renewal.
      for (const entry of targetMesh.listAll("topology/hosts/")) {
        if (entry.updatedBy.id === targetIdentity.id) await targetMesh.put({ key: entry.key, identity: targetIdentity,
          value: { ...(entry.value as Record<string, unknown>), livenessLeaseFiles: undefined } });
      }
    }
    const deliveries: FabricLifecycleEvent[] = [];
    const target = new LifecycleBroker(targetMesh, targetIdentity, targetDirectory,
      { enabled: true, pollMs: 20, maxReadEvents: 100 }, (_subscription, event) => { deliveries.push(event); });
    const publisher = new LifecycleBroker(sourceMesh, sourceIdentity, sourceDirectory,
      { enabled: true, pollMs: 60_000, maxReadEvents: 100 }, () => {});
    brokers.push(target, publisher);
    await target.subscribe({
      from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false, once: false,
    });
    await new Promise((resolve) => setTimeout(resolve, 1_100));  // the cached lease has lapsed
    expect(targetDirectory.get(source.id)).toBeUndefined();   // the receiver's cached view
    const stateBefore = fs.readFileSync(path.join(meshRoot, "state.json"), "utf8");
    await sourceDirectory.refresh();                           // the source renews ...
    if (mode === "legacy state") {
      // Older writers only renew state; retain coverage of the receiver's fresh-read guard.
      removeHostLease(meshRoot, source.id);
      expect(targetDirectory.get(source.id)).toBeUndefined(); // still the stale cached view
    } else {
      // New writers renew the file, with no state commit. Cached identity is safe; lease is fresh.
      expect(fs.readFileSync(path.join(meshRoot, "state.json"), "utf8")).toBe(stateBefore);
      expect(targetDirectory.get(source.id)?.stale).toBe(false);
    }
    await publisher.publish({ source, event: "pi.agent_settled", occurredAt: 7 });   // ... and publishes
    target.start();
    await waitFor(() => deliveries.length === 1);
    expect(deliveries[0]).toMatchObject({ event: "pi.agent_settled", occurredAt: 7 });
  });

  // review/astra on #49, F2: after a handoff inside the cache window, an event from the former
  // owner must not be delivered (it would end a once subscription before the new owner's event).
  it("skips an event from a former owner after a handoff, and delivers the new owner's", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
    roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    const former = participant(sourceIdentity, false);
    const current = { ...former, ownerHostId: "host:new", ownerIdentityId: "host:new" };
    const target = participant(targetIdentity, true);
    // The cached view still names the former owner; the current mesh state names the new one.
    const handedOff: FabricParticipantSource = {
      list: () => [target, current],
      get: (id, _now, options) => id === target.id ? target : id === source.id ? (options?.fresh ? current : former) : undefined,
      self: () => target,
      peers: () => [],
      async refresh() {},
      scheduleRefresh() {},
    };
    const deliveries: FabricLifecycleEvent[] = [];
    const receiver = new LifecycleBroker(mesh, targetIdentity, handedOff,
      { enabled: true, pollMs: 20, maxReadEvents: 100 }, (_subscription, event) => { deliveries.push(event); });
    const publisher = new LifecycleBroker(mesh, sourceIdentity, participants(sourceIdentity.id),
      { enabled: true, pollMs: 60_000, maxReadEvents: 100 }, () => {});
    brokers.push(receiver, publisher);
    await receiver.subscribe({
      from: source.id, events: ["pi.agent_settled"], to: targetIdentity.id,
      delivery: "followUp", triggerTurn: false, once: true,
    });
    await publisher.publish({ source, event: "pi.agent_settled", occurredAt: 1 });           // former owner
    await publisher.publish({ source: { ...source, ownerHostId: "host:new", ownerIdentityId: "host:new" },
      event: "pi.agent_settled", occurredAt: 2 });                                            // new owner
    receiver.start();
    await waitFor(() => deliveries.length === 1);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect(deliveries.map((event) => event.occurredAt)).toEqual([2]);
    await waitFor(() => receiver.list().length === 0);       // the once subscription ended on it
  });

  it("delivers attributed component state transitions", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
    roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    const deliveries: FabricLifecycleEvent[] = [];
    const target = new LifecycleBroker(
      mesh,
      targetIdentity,
      participants(targetIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 },
      (_subscription, event) => { deliveries.push(event); },
    );
    const publisher = new LifecycleBroker(
      mesh,
      sourceIdentity,
      participants(sourceIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 },
      () => {},
    );
    brokers.push(target, publisher);
    await target.subscribe({
      from: source.id,
      events: ["component.state"],
      to: targetIdentity.id,
      delivery: "followUp",
      triggerTurn: false,
    });
    target.start();
    await publisher.publish({
      source,
      event: "component.state",
      data: { id: "indexer", state: "active", revision: 2 },
    });
    await waitFor(() => deliveries.length === 1);
    expect(deliveries[0]).toMatchObject({
      event: "component.state",
      data: { id: "indexer", state: "active", revision: 2 },
    });
  });

  it("persists cursors across broker restarts without redelivering old events", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-"));
    roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    const directory = participants(targetIdentity.id);
    const delivered: string[] = [];
    const publisher = new LifecycleBroker(
      mesh,
      sourceIdentity,
      participants(sourceIdentity.id),
      { enabled: true, pollMs: 20, maxReadEvents: 100 },
      () => {},
    );
    const first = new LifecycleBroker(
      mesh,
      targetIdentity,
      directory,
      { enabled: true, pollMs: 20, maxReadEvents: 100 },
      (_subscription, event) => {
        delivered.push(event.id);
      },
    );
    brokers.push(publisher, first);
    const subscription = await first.subscribe({
      from: source.id,
      events: ["pi.agent_settled"],
      to: targetIdentity.id,
      delivery: "followUp",
      triggerTurn: true,
    });
    first.start();
    await publisher.publish({ source, event: "pi.agent_settled" });
    await waitFor(() => delivered.length === 1);
    await first.close();

    const replacement = new LifecycleBroker(
      mesh,
      targetIdentity,
      directory,
      { enabled: true, pollMs: 20, maxReadEvents: 100 },
      (_record, event) => {
        delivered.push(event.id);
      },
    );
    brokers.push(replacement);
    replacement.start();
    await new Promise((resolve) => setTimeout(resolve, 60));
    expect(delivered).toHaveLength(1);

    await publisher.publish({ source, event: "pi.agent_settled" });
    await waitFor(() => delivered.length === 2);
    await expect(replacement.unsubscribe(subscription.id)).resolves.toEqual({ removed: true });
  });

  // Each get() rebuilds the whole project directory from mesh state. Historical
  // mesh state reaches megabytes, so a per-subscription lookup turns every poll
  // into O(subscriptions x entries) work on the main thread.
  it("rebuilds the project directory once per drain cycle, not per subscription", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-lifecycle-lookup-"));
    roots.push(root);
    const mesh = new MeshStore(path.join(root, "mesh"), 64 * 1024, 100);
    const records = [participant(targetIdentity, true), participant(sourceIdentity, false)];
    const list = vi.fn(() => records);
    const get = vi.fn((id: string) => records.find((record) => record.id === id));
    const directory: FabricParticipantSource = {
      list,
      get,
      self: () => records[0]!,
      peers: () => [],
      async refresh() {},
      scheduleRefresh() {},
    };
    const target = new LifecycleBroker(
      mesh,
      targetIdentity,
      directory,
      { enabled: true, pollMs: 20, maxReadEvents: 100 },
      () => {},
    );
    brokers.push(target);

    const kinds = ["pi.agent_settled", "pi.agent_end", "pi.turn_end"] as const;
    for (const kind of kinds) {
      await target.subscribe({
        from: source.id,
        events: [kind],
        to: targetIdentity.id,
        delivery: "followUp",
        triggerTurn: false,
      });
    }

    // Subscription creation resolves both endpoints once. After that, a drain
    // cycle resolves every target from a single directory build; only an id the
    // projection omits (for example the "main" alias) pays an individual lookup.
    const beforeDrain = get.mock.calls.length;
    // Fork (smarty-dev#557): caught-up subscriptions skip the directory entirely,
    // so put them behind the log before the drain is observed.
    await mesh.publish({ topic: "unrelated", from: sourceIdentity, text: "behind" });
    target.start();
    await waitFor(() => list.mock.calls.length > 0);
    const duringDrain = get.mock.calls.slice(beforeDrain).map((call) => call[0]);
    expect(duringDrain).not.toContain(targetIdentity.id);
  });
});
