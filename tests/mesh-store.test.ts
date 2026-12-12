import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import childProcess from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MESH_ARCHIVE_CONFIG, MeshArchive } from "../src/mesh/archive.js";
import { meshLockQueueDirectory } from "../src/mesh/lock-queue.js";
import { MeshLock } from "../src/mesh/mesh-lock.js";
import {
  MeshBatchConflictError,
  MeshStore,
  type MeshIdentity,
  type MeshStateEntry,
  type MeshStoreOptions,
} from "../src/mesh/store.js";
import { expectSyncDurableOrRefused, meshSyncRefusedOnThisPlatform } from "./helpers/mesh-sync-platform.js";

const roots: string[] = [];
const identity: MeshIdentity = {
  id: "session:test",
  name: "main",
  kind: "main",
  sessionId: "test",
};

const mockNativePlatform = (platform: "darwin" | "win32", start: string) => {
  vi.spyOn(process, "platform", "get").mockReturnValue(platform);
  vi.stubEnv("SystemRoot", "C:\\Windows");
  const read = fs.readFileSync.bind(fs);
  vi.spyOn(fs, "readFileSync").mockImplementation(((file: fs.PathOrFileDescriptor, ...args: unknown[]) => {
    if (String(file).startsWith("/proc/")) throw Object.assign(new Error("no procfs"), { code: "ENOENT" });
    return (read as (...args: unknown[]) => unknown)(file, ...args);
  }) as typeof fs.readFileSync);
  return vi.spyOn(childProcess, "execFile").mockImplementation(((...args: unknown[]) => {
    const done = args[args.length - 1] as (error: Error | null, stdout: string, stderr: string) => void;
    done(null, start + "\n", "");
    return {} as childProcess.ChildProcess;
  }) as typeof childProcess.execFile);
};
const createStore = (options?: MeshStoreOptions, Store: typeof MeshStore = MeshStore): MeshStore => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-"));
  roots.push(root);
  return new Store(root, 64 * 1024, 100, options);
};
const createArchivedStore = (): { store: MeshStore; archiveDir: string } => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-archive-"));
  roots.push(root);
  const archiveDir = path.join(root, "event-archive");
  fs.mkdirSync(archiveDir, { recursive: true, mode: 0o700 });
  fs.writeFileSync(path.join(root, MESH_ARCHIVE_CONFIG), JSON.stringify({ version: 1, dir: archiveDir }));
  return { store: new MeshStore(root, 64 * 1024, 100), archiveDir };
};

// A real child death bypasses rollback catches at either side of the live append.
const crashPublisher = async (store: MeshStore, packet: Parameters<MeshStore["publish"]>[0], fence = "PI_FABRIC_TEST_CRASH_AFTER_ARCHIVE_BEGIN"): Promise<void> => {
  const child = spawn(process.execPath, [path.resolve("tests/fixtures/mesh-archive-before-live-crash.mjs"), store.root, JSON.stringify(packet)], {
    cwd: process.cwd(), stdio: ["ignore", "pipe", "pipe"],
    env: { ...process.env, [fence]: "1" },
  });
  let stderr = "", timedOut = false;
  child.stderr.on("data", chunk => { stderr += chunk; });
  child.stdout.resume();
  const closed = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve, reject) => {
    child.once("error", reject);
    child.once("close", (code, signal) => resolve({ code, signal }));
  });
  const timer = setTimeout(() => { timedOut = true; child.kill("SIGKILL"); }, 10_000);
  try {
    const result = await closed;
    expect(timedOut, stderr).toBe(false);
    expect(stderr.replace(/^hosted-only \(outside-temp deletion reporting\): push and let CI run it\r?\n/gm, "")).toBe("");
    expect(result.code).not.toBe(0);
    if (process.platform !== "win32") expect(result.signal).toBe("SIGKILL");
  } finally {
    clearTimeout(timer);
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await closed.catch(() => undefined);
  }
};

// A simulated native platform must not inherit the process-wide own-PID promise
// from earlier real publication tests (notably on native Windows CI). Reload both
// the reader and its importing store; production own-PID memoization is unchanged.
const createSimulatedNativeStore = async (): Promise<MeshStore> => {
  vi.resetModules();
  const { MeshStore: Store } = await import("../src/mesh/store.js");
  return createStore({ lockProtocol: 2, lockTimeoutMs: 100 }, Store);
};

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllEnvs();
  vi.useRealTimers();
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

describe("MeshStore", () => {
  it("#4383 traces only successful commits with changed keys and the originating caller", async () => {
    const store = createStore();
    const trace = path.join(store.root, "trace.jsonl");
    vi.stubEnv("PI_FABRIC_COMMIT_TRACE", trace);
    await store.put({ key: "authority/owner", value: { epoch: 1 }, identity });
    await store.writeBatch({ identity, ops: [
      { kind: "put", key: "authority/owner", value: { epoch: 2 } },
      { kind: "put", key: "authority/receipt", value: { accepted: true } },
      { kind: "delete", key: "missing" },
    ] });
    await store.delete({ key: "authority/receipt" });
    await store.delete({ key: "missing" });
    await expect(store.put({ key: "authority/owner", value: {}, identity, ifVersion: 0 })).rejects.toThrow();
    const commits = fs.readFileSync(trace, "utf8").trim().split("\n").map(line => JSON.parse(line));
    expect(commits.map(commit => commit.keys)).toEqual([
      ["authority/owner"], ["authority/owner", "authority/receipt"], ["authority/receipt"],
    ]);
    for (const commit of commits) {
      expect(commit.pid).toBe(process.pid);
      expect(commit.statePath).toBe(path.join(store.root, "state.json"));
      expect(commit.bytes).toBeGreaterThan(0);
      expect(commit.caller.join("\n")).toContain("mesh-store.test.ts");
      expect(JSON.stringify(commit)).not.toContain("accepted"); // no stored values
    }
    vi.stubEnv("PI_FABRIC_COMMIT_TRACE", path.join(store.root, "missing", "trace"));
    await expect(store.put({ key: "authority/owner", value: { epoch: 3 }, identity })).resolves.toMatchObject({ value: { epoch: 3 } });
  });

  it("#4383 identical explicit authority writes still commit and advance their CAS fence immediately", async () => {
    const store = createStore();
    const trace = path.join(store.root, "trace.jsonl");
    vi.stubEnv("PI_FABRIC_COMMIT_TRACE", trace);
    const first = await store.put({ key: "authority/owner", value: { epoch: 1 }, identity });
    const second = await store.put({ key: first.key, value: first.value, identity, ifVersion: first.version });
    expect(second.version).toBeGreaterThan(first.version);
    await expect(store.put({ key: first.key, value: { epoch: 2 }, identity, ifVersion: first.version })).rejects.toThrow();
    expect(fs.readFileSync(trace, "utf8").trim().split("\n")).toHaveLength(2);
  });

  it("publishes durable ordered events and reads from a cursor", async () => {
    const store = createStore();
    const initialOffset = store.latestOffset();
    const first = await store.publish({ topic: "team.auth", from: identity, text: "one" });
    const second = await store.publish({
      topic: "team.auth",
      from: identity,
      to: "reviewer",
      text: "two",
      data: { task: 2 },
    });

    expect(first.sequence).toBe(1);
    expect(second.sequence).toBe(2);
    expect(store.read({ after: first.sequence })).toMatchObject([
      { sequence: 2, to: "reviewer", text: "two", data: { task: 2 } },
    ]);
    expect(store.read({ topic: "team.auth", to: "reviewer" })).toHaveLength(1);
    const firstTail = store.tail(initialOffset, 1);
    expect(firstTail.events).toMatchObject([{ sequence: 1, text: "one" }]);
    const secondTail = store.tail(firstTail.nextOffset, 10);
    expect(secondTail.events).toMatchObject([{ sequence: 2, text: "two" }]);
    expect(secondTail.nextOffset).toBe(store.latestOffset());
  });

  it("does not read an event archive while recovering a new dedupe key", async () => {
    const { store } = createArchivedStore();
    const seed = await store.publish({ topic: "mesh.dedupe", from: identity, text: "seed" });
    const archive = MeshArchive.fromRoot(store.root)!;
    // Bulk catch-up avoids thousands of durable publishes. Only the last event
    // stays live: even a short retained log must not fall back to the archive.
    const archived = Array.from({ length: 4_200 }, (_, index) => ({
      ...seed,
      id: `archived-${index + 2}`,
      sequence: index + 2,
      text: `archived-${index + 2}`,
    }));
    archive.catchUp(archived.map(event => ({ event, line: JSON.stringify(event) })));
    const last = archived.at(-1)!;
    fs.writeFileSync(path.join(store.root, "events.jsonl"), `${JSON.stringify(last)}\n`);
    fs.writeFileSync(path.join(store.root, "sequence"), `${last.sequence}\n`);
    expect(archive.readAfter(0, last.sequence, () => true, 1)[0]?.id).toBe(seed.id);
    const dedupeKey = "new-dedupe-key";
    const receipt = path.join(store.root, "event-receipts", createHash("sha256").update(dedupeKey).digest("hex") + ".json");
    expect(fs.existsSync(receipt)).toBe(false);

    const readAfter = vi.spyOn(MeshArchive.prototype, "readAfter");
    const read = vi.spyOn(store, "read");
    const liveRead = vi.spyOn(fs, "readFileSync");
    const directoryRead = vi.spyOn(fs, "readdirSync");
    const published = await store.publish({ topic: "mesh.dedupe", from: identity, dedupeKey, text: "new" });

    expect(published.sequence).toBe(last.sequence + 1);
    expect(readAfter).not.toHaveBeenCalled();
    expect(read).not.toHaveBeenCalled(); // A new key has no intent and performs no history read.
    expect(liveRead.mock.calls.some(([file]) => file === path.join(store.root, "events.jsonl"))).toBe(false);
    // One bounded receipt-directory enumeration enforces capacity, never searches event history.
    expect(directoryRead.mock.calls.filter(([directory]) => directory === path.join(store.root, "event-receipts"))).toHaveLength(1);
  });

  it("recovers an invalidated intent by one direct archive lookup, never a history scan", async () => {
    const { store, archiveDir } = createArchivedStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "old-compactor", text: "once" };
    const base = path.join(store.root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    const rename = fs.renameSync.bind(fs);
    const crash = vi.spyOn(fs, "renameSync").mockImplementation((source, target) => {
      if (target === base + ".json") throw new Error("before receipt");
      rename(source, target);
    });
    await expect(store.publish(packet)).rejects.toThrow("before receipt");
    crash.mockRestore();
    const event = store.read()[0]!;
    // A pre-intent compactor drops this committed line and changes the offset's identity.
    const later = { ...event, id: "later", sequence: event.sequence + 1 };
    delete later.dedupeKey;
    MeshArchive.fromRoot(store.root)!.catchUp([{ event: later, line: JSON.stringify(later) }]);
    fs.writeFileSync(path.join(store.root, "events.jsonl"), JSON.stringify(later) + "\n");
    fs.writeFileSync(path.join(store.root, "sequence"), String(later.sequence));
    const scan = vi.spyOn(MeshArchive.prototype, "readAfter");
    const lookup = vi.spyOn(MeshArchive.prototype, "lookupEntry");
    const reads = vi.spyOn(fs, "readFileSync");
    const dirs = vi.spyOn(fs, "readdirSync");
    expect(await store.publish(packet)).toEqual(event);
    expect(lookup).toHaveBeenCalledExactlyOnceWith(event.sequence);
    expect(scan).not.toHaveBeenCalled();
    expect(reads.mock.calls.some(([file]) => String(file).startsWith(archiveDir) && String(file).endsWith(".jsonl"))).toBe(false);
    expect(dirs.mock.calls.map(([directory]) => String(directory))).toEqual([meshLockQueueDirectory(store.root)]);
    expect(fs.existsSync(base + ".pending.json")).toBe(false);
    expect(await store.publish(packet)).toEqual(event);
    expect(store.latestSequence()).toBe(later.sequence);
  });

  it.each(["missing", "corrupt", "unreadable", "missing-segment", "short-segment", "missing-root", "missing-config", "null-index", "oversized-index"])("fails closed for an invalidated intent when its archive is %s", async damage => {
    const { store, archiveDir } = createArchivedStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "unavailable-" + damage, text: "once" };
    const event = await store.publish(packet);
    const base = path.join(store.root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    fs.rmSync(base + ".json");
    fs.writeFileSync(base + ".pending.json", JSON.stringify({ dedupeKey: packet.dedupeKey, reservedSequence: event.sequence, eventId: event.id, liveOffset: 0, archiveDir }));
    fs.writeFileSync(path.join(store.root, "events.jsonl"), "");
    const index = path.join(archiveDir, "sequence-index", "0", event.sequence + ".json");
    const entry = JSON.parse(fs.readFileSync(index, "utf8"));
    if (damage === "missing") fs.rmSync(index);
    if (damage === "corrupt") fs.writeFileSync(index, "invalid");
    if (damage === "null-index") fs.writeFileSync(index, "null");
    if (damage === "oversized-index") fs.writeFileSync(index, " ".repeat(4097));
    if (damage === "unreadable") { fs.rmSync(index); fs.mkdirSync(index); }
    if (damage === "missing-segment") fs.rmSync(path.join(archiveDir, entry.file));
    if (damage === "short-segment") fs.truncateSync(path.join(archiveDir, entry.file), 10);
    if (damage === "missing-root") fs.rmSync(archiveDir, { recursive: true, force: true });
    if (damage === "missing-config") fs.rmSync(path.join(store.root, MESH_ARCHIVE_CONFIG));
    await expect(store.publish(packet)).rejects.toMatchObject({ name: "MeshDedupeRecoveryError", retryable: true });
    expect(fs.existsSync(base + ".pending.json")).toBe(true);
    expect(fs.existsSync(base + ".json")).toBe(false);
    expect(fs.statSync(path.join(store.root, "events.jsonl")).size).toBe(0);
    expect(store.latestSequence()).toBe(event.sequence);
  });

  it("settles indexed archive evidence before ordinary recovery can roll it back, without sealing scans", async () => {
    const { store } = createArchivedStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "archive-commit-crash", text: "once" };
    const crash = vi.spyOn(MeshArchive.prototype, "commit").mockImplementationOnce(() => { throw new Error("before archive commit"); });
    await expect(store.publish(packet)).rejects.toThrow("before archive commit");
    crash.mockRestore();
    const event = store.read()[0]!;
    // An older rewrite can remove the live anchor; the synced indexed archive is still proof.
    fs.writeFileSync(path.join(store.root, "events.jsonl"), "");
    const directories = vi.spyOn(fs, "readdirSync");
    const scans = vi.spyOn(MeshArchive.prototype, "readAfter");
    expect(await store.publish(packet)).toEqual(event);
    expect(directories.mock.calls.map(([directory]) => String(directory))).toEqual([meshLockQueueDirectory(store.root)]);
    expect(scans).not.toHaveBeenCalled();
    const archive = MeshArchive.fromRoot(store.root)!;
    expect(archive.pending()).toBeUndefined();
    expect(archive.head()?.id).toBe(event.id);
    expect(archive.lookup(event.sequence)).toEqual(event);
  });

  it.each(["retry-first", "unrelated-first", "overtaken-archive"] as const)("completes a real archive-before-live process death with normal cursor delivery (%s)", async ordering => {
    const { store, archiveDir } = createArchivedStore();
    const seed = await store.publish({ topic: "mesh.dedupe", from: identity, text: "seed" });
    expect(seed.sequence).toBe(1);
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "process-death-before-live", text: "once" };
    const live = path.join(store.root, "events.jsonl");
    const seedBytes = fs.readFileSync(live, "utf8");
    let cursor = store.latestOffset();
    await crashPublisher(store, packet);
    const archive = MeshArchive.fromRoot(store.root)!;
    const orphan = archive.lookupEntry(2)!;
    expect(orphan).toMatchObject({ committed: false, event: { sequence: 2, dedupeKey: packet.dedupeKey } });
    expect(archive.pending()?.id).toBe(orphan.event.id);
    expect(fs.readFileSync(live, "utf8")).toBe(seedBytes); // No rollback catch ran, and nothing went live.
    const base = path.join(store.root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    expect(fs.existsSync(base + ".pending.json")).toBe(true);
    expect(fs.existsSync(base + ".json")).toBe(false);
    const restarted = new MeshStore(store.root, store.maxEventBytes, store.maxReadEvents);
    let unrelated;
    const delivered = [];
    if (ordering === "unrelated-first") {
      unrelated = await restarted.publish({ topic: packet.topic, from: identity, text: "unrelated" });
      expect(archive.lookup(2)).toBeUndefined(); // Ordinary recovery aborted the reservation: the gap stays a gap.
    } else if (ordering === "overtaken-archive") {
      // A mixed-version writer can leave the positive reservation but overwrite PENDING
      // and advance both heads. Its live line and archive append never filled sequence 2.
      unrelated = { ...seed, id: "later-mixed-writer", sequence: 3, text: "unrelated" };
      const pending = archive.begin({ event: unrelated, line: JSON.stringify(unrelated) });
      fs.appendFileSync(live, JSON.stringify(unrelated) + "\n");
      fs.writeFileSync(path.join(store.root, "sequence"), "3");
      archive.commit(pending);
      expect(archive.pending()).toBeUndefined();
      expect(archive.lookupEntry(2)?.committed).toBe(false);
    }
    if (unrelated) {
      expect(restarted.read({ after: 1 })).toEqual([unrelated]);
      // Exact archived bytes remain visible even if an old writer left a false marker.
      expect(restarted.nextEventAfter(1)).toEqual(ordering === "overtaken-archive" ? orphan.event : unrelated);
      const beforeRetry = restarted.tail(cursor, 100);
      delivered.push(...beforeRetry.events);
      cursor = beforeRetry.nextOffset; // A normal consumer has already passed the reserved sequence.
    }
    const scans = vi.spyOn(MeshArchive.prototype, "readAfter");
    const history = vi.spyOn(restarted, "read");
    const reads = vi.spyOn(fs, "readFileSync");
    const recovered = await restarted.publish(packet);
    expect(scans).not.toHaveBeenCalled();
    expect(history).not.toHaveBeenCalled();
    expect(reads.mock.calls.some(([file]) => String(file).startsWith(archiveDir) && String(file).endsWith(".jsonl"))).toBe(false);
    scans.mockRestore(); history.mockRestore(); reads.mockRestore();
    if (ordering === "retry-first") {
      expect(recovered).toEqual(orphan.event);
      expect(fs.readFileSync(live, "utf8")).toBe(seedBytes + orphan.line + "\n"); // Exact bytes and sequence restored.
      unrelated = await restarted.publish({ topic: packet.topic, from: identity, text: "unrelated" });
    } else if (ordering === "unrelated-first") {
      expect(recovered.sequence).toBe(4);
      expect(recovered.id).not.toBe(orphan.event.id);
      expect(archive.lookup(2)).toBeUndefined();
    } else {
      // This never-live case is indistinguishable from old recovery + compaction.
      // Receipt the original event; no live-tail replay behind sequence 3.
      expect(recovered).toEqual(orphan.event);
      expect(archive.lookupEntry(2)?.committed).toBe(true);
      expect(fs.readFileSync(live, "utf8")).toBe(seedBytes + JSON.stringify(unrelated) + "\n");
      expect(restarted.latestSequence()).toBe(3);
    }
    expect(await restarted.publish({ ...packet, text: "retry again" })).toEqual(recovered);
    expect(JSON.parse(fs.readFileSync(base + ".json", "utf8"))).toEqual(recovered);
    expect(fs.existsSync(base + ".pending.json")).toBe(false);
    for (const after of [0, 1]) {
      const events = restarted.read({ after });
      const overtaken = ordering === "overtaken-archive";
      expect(events.filter(event => event.dedupeKey === packet.dedupeKey)).toEqual(overtaken ? [] : [recovered]);
      expect(events.map(event => event.sequence)).toEqual(ordering === "retry-first" ? (after === 0 ? [1, 2, 3] : [2, 3]) : overtaken ? (after === 0 ? [1, 3] : [3]) : (after === 0 ? [1, 3, 4] : [3, 4]));
    }
    const tail = restarted.tail(cursor, 100);
    delivered.push(...tail.events);
    expect(delivered.filter(event => event.dedupeKey === packet.dedupeKey)).toEqual(ordering === "overtaken-archive" ? [] : [recovered]);
    expect(restarted.tail(tail.nextOffset, 100).events).toEqual([]);
    const archived = archive.readAfter(1, restarted.latestSequence(), () => true, 100);
    expect(archived.filter(event => event.dedupeKey === packet.dedupeKey)).toEqual([recovered]);
    const normal = [];
    for (let after = 1; ;) {
      const next = restarted.nextEventAfter(after);
      if (!next) break;
      normal.push(next);
      after = next.sequence;
    }
    expect(normal.filter(event => event.dedupeKey === packet.dedupeKey)).toEqual([recovered]);
    if (ordering === "overtaken-archive") {
      // After compaction, the archive cursor delivers the retained ambiguous identity once.
      const compacting = new MeshStore(store.root, store.maxEventBytes, 100, { maxEventLogBytes: 70_000, retainedEventLogBytes: 65_537 });
      for (let index = 0; index < 5; index++) await compacting.publish({ topic: packet.topic, from: identity, text: "x".repeat(20_000) });
      expect(compacting.oldestSequence()).toBeGreaterThan(recovered.sequence);
      expect(compacting.read({ after: 1 }).filter(event => event.dedupeKey === packet.dedupeKey)).toEqual([recovered]);
    }
  }, 30_000);

  it("delivers a real live-append-before-commit death despite false and pending markers", async () => {
    const { store } = createArchivedStore();
    await store.publish({ topic: "mesh.dedupe", from: identity, text: "seed" });
    const cursor = store.latestOffset();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "process-death-before-commit", text: "once" };
    await crashPublisher(store, packet, "PI_FABRIC_TEST_CRASH_BEFORE_ARCHIVE_COMMIT");
    const archive = MeshArchive.fromRoot(store.root)!;
    const original = archive.lookupEntry(2)!;
    expect(original.committed).toBe(false);
    expect(archive.pending()?.id).toBe(original.event.id);
    const restarted = new MeshStore(store.root, store.maxEventBytes, store.maxReadEvents);
    expect(restarted.nextEventAfter(1)).toEqual(original.event);
    expect(archive.readAfter(1, 2, () => true, 100)).toEqual([original.event]);
    const delivered = restarted.tail(cursor, 100);
    expect(delivered.events).toEqual([original.event]);
    const abort = vi.spyOn(MeshArchive.prototype, "abort");
    const scans = vi.spyOn(MeshArchive.prototype, "readAfter");
    expect(await restarted.publish(packet)).toEqual(original.event);
    expect(await restarted.publish(packet)).toEqual(original.event);
    expect(abort).not.toHaveBeenCalled();
    expect(scans).not.toHaveBeenCalled();
    expect(archive.lookupEntry(2)?.committed).toBe(true);
    expect(restarted.latestSequence()).toBe(2);
    expect(restarted.tail(delivered.nextOffset, 100).events).toEqual([]);
  }, 30_000);

  it("abandons a positively different archived identity without aborting that event", async () => {
    const { store, archiveDir } = createArchivedStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "different-archive-identity", text: "once" };
    const existing = await store.publish(packet);
    const base = path.join(store.root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    fs.rmSync(base + ".json");
    fs.writeFileSync(base + ".pending.json", JSON.stringify({ dedupeKey: packet.dedupeKey, reservedSequence: existing.sequence, eventId: "absent-reservation", liveOffset: 0, archiveDir }));
    fs.writeFileSync(path.join(store.root, "events.jsonl"), "");
    const archive = MeshArchive.fromRoot(store.root)!;
    const abort = vi.spyOn(MeshArchive.prototype, "abort");
    const scans = vi.spyOn(MeshArchive.prototype, "readAfter");
    const recovered = await store.publish(packet);
    expect(recovered.sequence).toBe(2);
    expect(recovered.id).not.toBe(existing.id);
    expect(archive.lookup(1)).toEqual(existing);
    expect(abort).not.toHaveBeenCalled();
    expect(scans).not.toHaveBeenCalled();
    expect(await store.publish(packet)).toEqual(recovered);
  });

  it("publishes when a direct archive reservation proves that the intent never appended", async () => {
    const { store } = createArchivedStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "provably-absent", text: "once" };
    const before = vi.spyOn(MeshArchive.prototype, "begin").mockImplementationOnce(() => { throw new Error("before archive append"); });
    await expect(store.publish(packet)).rejects.toThrow("before archive append");
    before.mockRestore();
    expect(MeshArchive.fromRoot(store.root)!.lookup(1)).toBeUndefined();
    const event = await store.publish(packet);
    expect(event.sequence).toBe(2);
    expect(await store.publish(packet)).toEqual(event);
    expect(store.read()).toEqual([event]);
  });

  it("does not recover a legacy append that has no intent (the documented migration residual)", async () => {
    const { store } = createArchivedStore();
    const seed = await store.publish({ topic: "mesh.dedupe", from: identity, text: "seed" });
    const older = Array.from({ length: 4_200 }, (_, index) => ({ ...seed, id: `older-${index}`, sequence: index + 2 }));
    const dedupeKey = "crashed-dedupe-key";
    const crashed = { ...seed, id: "crashed-event", sequence: older.at(-1)!.sequence + 1, dedupeKey, text: "crashed" };
    const newer = Array.from({ length: 4_095 }, (_, index) => ({
      ...seed,
      id: `newer-${index}`,
      sequence: crashed.sequence + index + 1,
    }));
    const live = path.join(store.root, "events.jsonl");
    fs.appendFileSync(live, [...older, crashed, ...newer].map(event => `${JSON.stringify(event)}\n`).join(""));
    fs.writeFileSync(path.join(store.root, "sequence"), `${newer.at(-1)!.sequence}\n`);
    const receipt = path.join(store.root, "event-receipts", createHash("sha256").update(dedupeKey).digest("hex") + ".json");
    expect(fs.existsSync(receipt)).toBe(false); // Append completed, but its receipt write crashed.
    const before = fs.readFileSync(live, "utf8");
    const read = vi.spyOn(store, "read");

    const recovered = await store.publish({ topic: "mesh.dedupe", from: identity, dedupeKey, text: "retry" });

    expect(read).not.toHaveBeenCalled();
    expect(recovered.id).not.toBe(crashed.id); // No intent exists for this legacy event.
    expect(recovered.sequence).toBe(newer.at(-1)!.sequence + 1);
    expect(JSON.parse(fs.readFileSync(receipt, "utf8"))).toEqual(recovered);
    expect(await store.publish({ topic: "mesh.dedupe", from: identity, dedupeKey, text: "retry again" })).toEqual(recovered);
    expect(fs.readFileSync(live, "utf8")).not.toBe(before); // The migration residual permits one duplicate.
  });

  it.each([false, true])("recovers a durable intent before append (archive=%s) without publishing twice", async archived => {
    const store = archived ? createArchivedStore().store : createStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "intent-before-append", text: "once" };
    const live = path.join(store.root, "events.jsonl");
    const append = fs.appendFileSync.bind(fs);
    const crash = vi.spyOn(fs, "appendFileSync").mockImplementation(((file: fs.PathOrFileDescriptor, ...rest: unknown[]) => {
      if (file === live) throw new Error("crash before append");
      return (append as (...args: unknown[]) => void)(file, ...rest);
    }) as typeof fs.appendFileSync);
    await expect(store.publish(packet)).rejects.toThrow("crash before append");
    crash.mockRestore();
    const base = path.join(store.root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    const intent = JSON.parse(fs.readFileSync(base + ".pending.json", "utf8"));
    expect(intent).toMatchObject({ dedupeKey: packet.dedupeKey, reservedSequence: 1, liveOffset: 0 });
    const restarted = new MeshStore(store.root, store.maxEventBytes, store.maxReadEvents);
    const event = await restarted.publish(packet);
    expect(event.id).not.toBe(intent.eventId);
    expect(event.sequence).toBe(2); // An abandoned reservation remains a gap.
    expect(await restarted.publish(packet)).toEqual(event);
    expect(restarted.read({ topic: packet.topic })).toEqual([event]);
    expect(fs.existsSync(base + ".pending.json")).toBe(false);
  });

  it.each([false, true])("recovers the exact event after append before receipt (archive=%s)", async archived => {
    const store = archived ? createArchivedStore().store : createStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "intent-after-append", text: "once" };
    const base = path.join(store.root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    const rename = fs.renameSync.bind(fs);
    const crash = vi.spyOn(fs, "renameSync").mockImplementation((source, target) => {
      if (target === base + ".json") throw new Error("crash before receipt");
      rename(source, target);
    });
    await expect(store.publish(packet)).rejects.toThrow("crash before receipt");
    crash.mockRestore();
    const live = path.join(store.root, "events.jsonl");
    const event = JSON.parse(fs.readFileSync(live, "utf8"));
    const before = fs.readFileSync(live, "utf8");
    expect(fs.existsSync(base + ".pending.json")).toBe(true);
    const readAfter = vi.spyOn(MeshArchive.prototype, "readAfter");
    const restarted = new MeshStore(store.root, store.maxEventBytes, store.maxReadEvents);
    const history = vi.spyOn(restarted, "read");
    expect(await restarted.publish(packet)).toEqual(event);
    expect(await restarted.publish(packet)).toEqual(event);
    expect(history).not.toHaveBeenCalled();
    expect(readAfter).not.toHaveBeenCalled();
    expect(fs.readFileSync(live, "utf8")).toBe(before);
    expect(JSON.parse(fs.readFileSync(base + ".json", "utf8"))).toEqual(event);
    expect(fs.existsSync(base + ".pending.json")).toBe(false);
  });

  it("directly recovers an intent with more than 4096 newer events without reading their history", async () => {
    const store = createStore({ maxEventLogBytes: 32 * 1024 * 1024 });
    const seed = await store.publish({ topic: "mesh.dedupe", from: identity });
    const live = path.join(store.root, "events.jsonl");
    const offset = fs.statSync(live).size;
    const dedupeKey = "far-back-intent";
    const event = { ...seed, id: "pending-event", sequence: 2, dedupeKey };
    const newer = Array.from({ length: 10_000 }, (_, index) => ({ ...seed, id: `newer-${index}`, sequence: index + 3 }));
    fs.appendFileSync(live, [event, ...newer].map(e => `${JSON.stringify(e)}\n`).join(""));
    fs.writeFileSync(path.join(store.root, "sequence"), "10002");
    const pending = path.join(store.root, "event-receipts", createHash("sha256").update(dedupeKey).digest("hex") + ".pending.json");
    fs.mkdirSync(path.dirname(pending));
    fs.writeFileSync(pending, JSON.stringify({ dedupeKey, reservedSequence: 2, eventId: event.id, liveOffset: offset }));
    const history = vi.spyOn(store, "read");
    const readSync = vi.spyOn(fs, "readSync");
    expect(await store.publish({ topic: event.topic, from: identity, dedupeKey })).toEqual(event);
    expect(history).not.toHaveBeenCalled();
    expect(readSync.mock.calls.some(call => (call as readonly unknown[])[4] === offset)).toBe(true); // A direct seek.
    expect(fs.statSync(live).size).toBeGreaterThan(offset);
  });

  it.each([false, true])("compaction settles a crashed intent before dropping its event (archive=%s)", async archived => {
    const root = archived ? createArchivedStore().store.root : createStore().root;
    const store = new MeshStore(root, 1024, 100, { maxEventLogBytes: 2800, retainedEventLogBytes: 1025 });
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "compact-crash", text: "first" };
    const base = path.join(root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    const rename = fs.renameSync.bind(fs);
    const crash = vi.spyOn(fs, "renameSync").mockImplementation((source, target) => {
      if (target === base + ".json") throw new Error("receipt unavailable");
      rename(source, target);
    });
    await expect(store.publish(packet)).rejects.toThrow("receipt unavailable");
    crash.mockRestore();
    const event = JSON.parse(fs.readFileSync(path.join(root, "events.jsonl"), "utf8"));
    for (let index = 0; index < 7; index++) await store.publish({ topic: packet.topic, from: identity, text: "x".repeat(500) });
    expect(store.oldestSequence()).toBeGreaterThan(event.sequence);
    expect(fs.existsSync(base + ".pending.json")).toBe(false);
    expect(JSON.parse(fs.readFileSync(base + ".json", "utf8"))).toEqual(event);
    expect(await new MeshStore(root, 1024, 100).publish(packet)).toEqual(event);
  });

  it.skipIf(process.platform === "win32")("does not append until the intent's final durability barrier succeeds", async () => {
    const store = createStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "intent-barrier", text: "once" };
    const base = path.join(store.root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    const rename = fs.renameSync.bind(fs), sync = fs.fsyncSync.bind(fs);
    let renamed = false;
    const renameSpy = vi.spyOn(fs, "renameSync").mockImplementation((source, target) => {
      rename(source, target);
      if (target === base + ".pending.json") renamed = true;
    });
    const barrier = vi.spyOn(fs, "fsyncSync").mockImplementation(fd => {
      if (renamed) { renamed = false; throw new Error("intent namespace barrier"); }
      sync(fd);
    });
    await expect(store.publish(packet)).rejects.toThrow("intent namespace barrier");
    barrier.mockRestore(); renameSpy.mockRestore();
    expect(store.read()).toEqual([]);
    expect(fs.existsSync(base + ".pending.json")).toBe(true);
    const event = await store.publish(packet);
    expect(await store.publish(packet)).toEqual(event);
    expect(store.read()).toEqual([event]);
  });

  it.skipIf(process.platform === "win32")("re-confirms a visible receipt after its final barrier failed and clears its intent", async () => {
    const store = createStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "receipt-barrier", text: "once" };
    const base = path.join(store.root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    const rename = fs.renameSync.bind(fs), sync = fs.fsyncSync.bind(fs);
    let renamed = false;
    const renameSpy = vi.spyOn(fs, "renameSync").mockImplementation((source, target) => {
      rename(source, target);
      if (target === base + ".json") renamed = true;
    });
    const barrier = vi.spyOn(fs, "fsyncSync").mockImplementation(fd => {
      if (renamed) { renamed = false; throw new Error("receipt namespace barrier"); }
      sync(fd);
    });
    await expect(store.publish(packet)).rejects.toThrow("receipt namespace barrier");
    barrier.mockRestore(); renameSpy.mockRestore();
    const event = JSON.parse(fs.readFileSync(base + ".json", "utf8"));
    expect(fs.existsSync(base + ".pending.json")).toBe(true);
    const restarted = new MeshStore(store.root, store.maxEventBytes, store.maxReadEvents);
    expect(await restarted.publish(packet)).toEqual(event);
    expect(fs.existsSync(base + ".pending.json")).toBe(false);
    expect(restarted.read()).toEqual([event]);
  });

  it("drops a torn append's intent and publishes one complete event on retry", async () => {
    const store = createStore();
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "partial-append", text: "once" };
    const live = path.join(store.root, "events.jsonl");
    const append = fs.appendFileSync.bind(fs);
    const crash = vi.spyOn(fs, "appendFileSync").mockImplementation(((file: fs.PathOrFileDescriptor, ...rest: unknown[]) => {
      if (file === live) {
        append(file, String(rest[0]).slice(0, 40));
        throw new Error("partial append");
      }
      return (append as (...args: unknown[]) => void)(file, ...rest);
    }) as typeof fs.appendFileSync);
    await expect(store.publish(packet)).rejects.toThrow("partial append");
    crash.mockRestore();
    const event = await store.publish(packet);
    expect(event.sequence).toBe(2);
    expect(await store.publish(packet)).toEqual(event);
    expect(store.read()).toEqual([event]);
  });

  it("compaction drops an intent whose append never happened before rewriting offsets", async () => {
    const root = createStore().root;
    const store = new MeshStore(root, 1024, 100, { maxEventLogBytes: 2800, retainedEventLogBytes: 1025 });
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "unappended-compaction", text: "once" };
    const live = path.join(root, "events.jsonl");
    const append = fs.appendFileSync.bind(fs);
    const crash = vi.spyOn(fs, "appendFileSync").mockImplementation(((file: fs.PathOrFileDescriptor, ...rest: unknown[]) => {
      if (file === live) throw new Error("before append");
      return (append as (...args: unknown[]) => void)(file, ...rest);
    }) as typeof fs.appendFileSync);
    await expect(store.publish(packet)).rejects.toThrow("before append");
    crash.mockRestore();
    const base = path.join(root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    for (let index = 0; index < 7; index++) await store.publish({ topic: packet.topic, from: identity, text: "x".repeat(500) });
    expect(fs.existsSync(base + ".pending.json")).toBe(false);
    expect(fs.existsSync(base + ".json")).toBe(false);
    const event = await store.publish(packet);
    expect(await store.publish(packet)).toEqual(event);
    expect(store.read().filter(e => e.dedupeKey === packet.dedupeKey)).toEqual([event]);
  });

  it("does not compact if settlement cannot durably write its receipt", async () => {
    const store = createStore({ maxEventLogBytes: 70_000, retainedEventLogBytes: 65_537 });
    const packet = { topic: "mesh.dedupe", from: identity, dedupeKey: "blocked-settlement", text: "first" };
    const base = path.join(store.root, "event-receipts", createHash("sha256").update(packet.dedupeKey).digest("hex"));
    const rename = fs.renameSync.bind(fs);
    const crash = vi.spyOn(fs, "renameSync").mockImplementation((source, target) => {
      if (target === base + ".json") throw new Error("receipt unavailable");
      rename(source, target);
    });
    try {
      await expect(store.publish(packet)).rejects.toThrow("receipt unavailable");
      await store.publish({ topic: packet.topic, from: identity, text: "x".repeat(40_000) });
      await expect(store.publish({ topic: packet.topic, from: identity, text: "y".repeat(40_000) })).rejects.toThrow("receipt unavailable");
      expect(store.oldestSequence()).toBe(1);
      expect(fs.existsSync(base + ".pending.json")).toBe(true);
    } finally { crash.mockRestore(); }
    expect((await store.publish(packet)).sequence).toBe(1);
  });

  it("captures a coherent tail cursor without using reserved or partial sequences", async () => {
    const store = createStore();
    expect(store.latestCursor()).toEqual({ cursor: 0, last: { sequence: 0, id: "" } });
    const event = await store.publish({ topic: "team.auth", from: identity, text: "complete" });
    const cursor = store.latestOffset();
    fs.writeFileSync(path.join(store.root, "sequence"), "999");
    fs.appendFileSync(path.join(store.root, "events.jsonl"), '{"sequence":999,"id":"partial"');
    expect(store.latestCursor()).toEqual({ cursor, last: { sequence: event.sequence, id: event.id } });
    expect(store.tail(cursor).events).toEqual([]);
  });

  it("does not anchor beyond the captured file offset when an append follows the size read", async () => {
    const store = createStore();
    const first = await store.publish({ topic: "team.auth", from: identity, text: "first" });
    const cursor = store.latestOffset();
    const second = await store.publish({ topic: "team.auth", from: identity, text: "unread" });
    const live = path.join(store.root, "events.jsonl");
    const bytes = fs.readFileSync(live);
    const unread = bytes.subarray(cursor);
    fs.writeFileSync(live, bytes.subarray(0, cursor));
    // The sequence reservation (and, with an archive, its durable append) can already
    // name second. Startup must use the first line's same-handle boundary instead.
    const fstat = fs.fstatSync.bind(fs);
    let appended = false;
    const stat = vi.spyOn(fs, "fstatSync").mockImplementation(((...args: Parameters<typeof fs.fstatSync>) => {
      const snapshot = fstat(...args);
      if (!appended) { appended = true; fs.appendFileSync(live, unread); }
      return snapshot;
    }) as typeof fs.fstatSync);
    let boundary: ReturnType<MeshStore["latestCursor"]>;
    try { boundary = store.latestCursor(); } finally { stat.mockRestore(); }
    expect(appended).toBe(true);
    expect(boundary).toEqual({ cursor, last: { sequence: first.sequence, id: first.id } });
    expect(store.tail(boundary.cursor).events.map((event) => event.id)).toEqual([second.id]);
  });

  it("reads only a bounded last line to anchor an existing live tail", () => {
    const store = createStore();
    const live = path.join(store.root, "events.jsonl");
    const prefix = JSON.stringify({ sequence: 1, id: "old", text: "x".repeat(500) }) + "\n";
    const last = JSON.stringify({ sequence: 2, id: "last" }) + "\n";
    fs.writeFileSync(live, prefix.repeat(400) + last);
    const reads = vi.spyOn(fs, "readSync");
    const boundary = store.latestCursor();
    const bytesRead = reads.mock.results.reduce((sum, result) => sum + Number(result.value), 0);
    reads.mockRestore();
    expect(boundary.last).toEqual({ sequence: 2, id: "last" });
    expect(boundary.cursor).toBe(fs.statSync(live).size);
    expect(bytesRead).toBeLessThanOrEqual(store.maxEventBytes + 3);
  });

  it("repairs an interrupted append without reusing sequence numbers", async () => {
    const store = createStore();
    await store.publish({ topic: "team.auth", from: identity, text: "one" });
    fs.writeFileSync(path.join(store.root, "sequence"), "0");
    fs.appendFileSync(path.join(store.root, "events.jsonl"), '{"sequence":999');

    const second = await store.publish({ topic: "team.auth", from: identity, text: "two" });
    expect(second.sequence).toBe(2);
    expect(store.read()).toMatchObject([
      { sequence: 1, text: "one" },
      { sequence: 2, text: "two" },
    ]);
  });

  // A store with a larger maxEventBytes died mid-append: the cut line it left is longer than the
  // window (maxEventBytes + 1) a smaller-limit store on the same root reads from the end.
  const cutLongAppend = async (): Promise<{ root: string; live: string; complete: number }> => {
    const writer = createStore();
    for (let index = 1; index <= 20; index++) await writer.publish({ topic: "team.auth", from: identity, text: `small ${index}` });
    const live = path.join(writer.root, "events.jsonl");
    const complete = fs.statSync(live).size;
    const append = fs.appendFileSync.bind(fs);
    const crash = vi.spyOn(fs, "appendFileSync").mockImplementation(((file: fs.PathOrFileDescriptor, ...rest: unknown[]) => {
      if (file === live) {
        append(file, String(rest[0]).slice(0, 8_000));
        throw new Error("cut append");
      }
      return (append as (...args: unknown[]) => void)(file, ...rest);
    }) as typeof fs.appendFileSync);
    try {
      await expect(writer.publish({ topic: "team.auth", from: identity, text: "x".repeat(16_000) })).rejects.toThrow("cut append");
    } finally { crash.mockRestore(); }
    expect(fs.statSync(live).size).toBe(complete + 8_000);
    return { root: writer.root, live, complete };
  };

  it("repairs a cut append longer than its own event limit without dropping the committed log", async () => {
    const { root, live } = await cutLongAppend();
    const store = new MeshStore(root, 1024, 100);
    const next = await store.publish({ topic: "team.auth", from: identity, text: "after the repair" });
    const committed = [...Array.from({ length: 20 }, (_, index) => index + 1), 22];
    expect(next.sequence).toBe(22);
    expect(fs.readFileSync(live, "utf8").split("\n").filter(Boolean).map(line => (JSON.parse(line) as { sequence: number }).sequence)).toEqual(committed);
    expect(store.read({ after: 0, limit: 100 }).map(event => event.sequence)).toEqual(committed);
  });

  it("reports the committed sequence behind a cut append longer than its own event limit", async () => {
    const { root, live, complete } = await cutLongAppend();
    await expectSyncDurableOrRefused(new MeshStore(root, 1024, 100).sync(), { through: 20 });
    expect(fs.statSync(live).size).toBe(complete + 8_000);
  });

  // One readSync may return fewer bytes than asked. Only the read is injected: a read of the live
  // log that asks for a whole window (the 1024-byte store's maxEventBytes + 1) gets its first byte
  // alone. The file then goes on (`continues`), ends there (`ends`), or the read throws (`fails`).
  const shortWindowReads = (live: string, then: "continues" | "ends" | "fails", at?: number) => {
    const read = fs.readSync.bind(fs) as (...args: unknown[]) => number;
    const inode = fs.statSync(live).ino;
    const ended = new Set<number>();
    let injected = 0;
    const spy = vi.spyOn(fs, "readSync").mockImplementation(((...args: unknown[]) => {
      const [descriptor, buffer, offset, length, position] = args as [number, Buffer, number, number, number];
      if (fs.fstatSync(descriptor).ino !== inode) return read(...args);
      if (ended.has(position)) return 0;
      if (offset !== 0 || length !== 1025 || (at !== undefined && position !== at)) return read(...args);
      injected++;
      if (then === "fails") throw Object.assign(new Error("EIO: i/o error, read"), { code: "EIO" });
      if (then === "ends") ended.add(position + 1);
      return read(descriptor, buffer, 0, 1, position);
    }) as typeof fs.readSync);
    return { injected: () => injected, restore: () => spy.mockRestore() };
  };

  it("reads every repair window in full when a read returns fewer bytes than asked", async () => {
    const { root, live, complete } = await cutLongAppend();
    const prefix = fs.readFileSync(live).subarray(0, complete);
    const store = new MeshStore(root, 1024, 100);
    const reads = shortWindowReads(live, "continues");
    try {
      await expectSyncDurableOrRefused(store.sync(), { through: 20 });
      expect((await store.publish({ topic: "team.auth", from: identity, text: "after the repair" })).sequence).toBe(22);
    } finally { reads.restore(); }
    // The cut append spans seven whole windows and the eighth holds the last committed newline.
    expect(reads.injected()).toBeGreaterThanOrEqual(8);
    const after = fs.readFileSync(live);
    expect(after.subarray(0, complete).equals(prefix)).toBe(true);
    expect(after.toString("utf8").split("\n").filter(Boolean).map(line => (JSON.parse(line) as { sequence: number }).sequence))
      .toEqual([...Array.from({ length: 20 }, (_, index) => index + 1), 22]);
  });

  it.each([
    ["ends", "FABRIC_MESH_EVENT_LOG_SHORT_READ"],
    ["fails", "EIO"],
  ] as const)("cuts nothing and reports no sequence when a repair window read %s", async (then, code) => {
    const { root, live, complete } = await cutLongAppend();
    const torn = fs.readFileSync(live);
    // The window that holds the last committed newline: only the backward scan reads there.
    let boundary = torn.length;
    while (boundary >= complete) boundary -= 1025;
    const store = new MeshStore(root, 1024, 100);
    const reads = shortWindowReads(live, then, boundary);
    try {
      await expect(store.publish({ topic: "team.auth", from: identity, text: "after the repair" })).rejects.toMatchObject({ code });
      // The repair refuses to cut. The unlocked read has no answer when the file ends early; a read that throws is an error.
      if (then === "ends") await expectSyncDurableOrRefused(store.sync(), { through: undefined });
      else await expect(store.sync()).rejects.toMatchObject({ code: meshSyncRefusedOnThisPlatform() ? "FABRIC_MESH_EVENTS_NOT_DURABLE" : code });
    } finally { reads.restore(); }
    expect(reads.injected()).toBe(meshSyncRefusedOnThisPlatform() ? 1 : 2);
    expect(fs.readFileSync(live).equals(torn)).toBe(true);
  });

  // sync() reads the log without the lock. Another store's repair may cut the torn suffix in place
  // between this reader's size sample and its read. Nothing is injected into the read: the hook only
  // times a real truncate of the real file, to the offset the repair cuts at.
  it.skipIf(meshSyncRefusedOnThisPlatform())("reports an unknown sequence when the log shrinks under a sync, and the reader keeps its cursor", async () => {
    const { root, live, complete } = await cutLongAppend();
    const store = new MeshStore(root, 1024, 100);
    const inode = fs.statSync(live).ino;
    const fstat = fs.fstatSync.bind(fs) as (...args: unknown[]) => fs.Stats;
    let cuts = 0;
    const sample = vi.spyOn(fs, "fstatSync").mockImplementation(((...args: unknown[]) => {
      const stat = fstat(...args);
      if (stat.ino === inode && stat.size > complete) { cuts++; fs.truncateSync(live, complete); }
      return stat;
    }) as typeof fs.fstatSync);
    // A reader that moves its cursor only to `through`, as the sync contract says.
    let cursor = 0;
    const wake = async (): Promise<number[]> => {
      const { through } = await store.sync();
      if (through === undefined) return [];
      const delivered = store.read({ after: cursor, limit: 100 }).filter(event => event.sequence <= through).map(event => event.sequence);
      cursor = through;
      return delivered;
    };
    try {
      expect(await wake()).toEqual([]);
      expect(cuts).toBe(1);
      expect(cursor).toBe(0);
      expect(fs.statSync(live).size).toBe(complete);
      expect(await wake()).toEqual(Array.from({ length: 20 }, (_, index) => index + 1));
      expect(cursor).toBe(20);
    } finally { sample.mockRestore(); }
    expect(cuts).toBe(1);
  });

  it("invalidates cached state when another store replaces the file", async () => {
    const writer = createStore();
    const reader = new MeshStore(writer.root, 64 * 1024, 100);
    await writer.put({ key: "shared/value", value: { revision: 1 }, identity });
    expect(reader.get("shared/value")?.value).toEqual({ revision: 1 });

    await writer.put({ key: "shared/value", value: { revision: 2 }, identity });
    expect(reader.get("shared/value")?.value).toEqual({ revision: 2 });
  });

  it("recovers the newest complete state when snapshots are concatenated", async () => {
    const store = createStore();
    await store.put({ key: "shared/value", value: { revision: 1 }, identity });
    const statePath = path.join(store.root, "state.json");
    const first = fs.readFileSync(statePath, "utf8");
    await store.put({ key: "shared/value", value: { revision: 2 }, identity });
    const second = fs.readFileSync(statePath, "utf8");
    fs.writeFileSync(statePath, `${first}\n${second}`);

    expect(store.get("shared/value")?.value).toEqual({ revision: 2 });

    await store.put({ key: "shared/other", value: true, identity });
    const normalized = JSON.parse(fs.readFileSync(statePath, "utf8")) as {
      entries: Record<string, MeshStateEntry>;
    };
    expect(normalized.entries["shared/value"]?.value).toEqual({ revision: 2 });
    expect(normalized.entries["shared/other"]?.value).toBe(true);
  });

  it("recovers state with complete non-state JSON records appended", async () => {
    const store = createStore();
    await store.put({ key: "shared/value", value: { revision: 1 }, identity });
    const statePath = path.join(store.root, "state.json");
    fs.appendFileSync(statePath, '\n{"tick":1}\n{"tick":2}\n');

    expect(store.get("shared/value")?.value).toEqual({ revision: 1 });
  });

  it("treats an empty state file as a missing table", () => {
    const store = createStore();
    const statePath = path.join(store.root, "state.json");
    fs.mkdirSync(store.root, { recursive: true });
    fs.writeFileSync(statePath, "");

    expect(store.listAll()).toEqual([]);
    expect(store.get("shared/value")).toBeUndefined();
    expect(fs.readFileSync(statePath, "utf8")).toBe("");
  });

  // smarty-dev#251 (dev1 load P0): runtime stores reuse a recent parse instead of re-reading
  // the shared state on every change by another process.
  it("reuses a recent parse for reads, sees its own writes at once, and writes against the file", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-cache-"));
    const reader = new MeshStore(root, 64 * 1024, 100, { readCacheMs: 400 });
    const other = new MeshStore(root, 64 * 1024, 100);
    try {
      await reader.put({ key: "cache/own", value: 1, identity });
      expect(reader.get("cache/own")?.value).toBe(1);                   // its own write, at once
      const theirs = await other.put({ key: "cache/theirs", value: 1, identity });
      const parses = vi.spyOn(fs, "readFileSync");
      for (let index = 0; index < 20; index++) reader.listAll("cache/");
      expect(parses.mock.calls.filter(([file]) => String(file).endsWith("state.json"))).toHaveLength(0);
      parses.mockRestore();
      expect(reader.get("cache/theirs")).toBeUndefined();               // within the window: the recent parse
      expect(reader.get("cache/theirs", { fresh: true })?.version).toBe(theirs.version);   // fresh: the file
      expect(reader.listAll("cache/", { fresh: true }).map((entry) => entry.key)).toEqual(["cache/own", "cache/theirs"]);
      // A write still reads the file under the lock: a stale view cannot pass a version check.
      await expect(reader.put({ key: "cache/theirs", value: 2, identity, ifVersion: 0 })).rejects.toThrow("compare-and-swap failed");
      expect(reader.get("cache/theirs")?.version).toBe(theirs.version);  // a failed write drops the cache
      await other.put({ key: "cache/later", value: 1, identity });
      await new Promise((resolve) => setTimeout(resolve, 450));
      expect(reader.get("cache/later")?.value).toBe(1);                 // after the window: re-read
    } finally {
      fs.rmSync(root, { recursive: true, force: true });
    }
  });

  it("keeps re-reading on every change by default", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-cache-"));
    const reader = new MeshStore(root, 64 * 1024, 100);
    const other = new MeshStore(root, 64 * 1024, 100);
    try {
      reader.listAll();
      await other.put({ key: "cache/now", value: 1, identity });
      expect(reader.get("cache/now")?.value).toBe(1);
    } finally {
      fs.rmSync(root, { recursive: true, force: true });
    }
  });

  it("keeps at most 1,000 tombstones by default, and an evicted key still conflicts on a stale version", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-tombstones-"));
    const store = new MeshStore(root, 64 * 1024, 100);
    try {
      const first = await store.put({ key: "gone/0", value: 0, identity });
      await store.delete({ key: "gone/0" });
      for (let index = 1; index <= 1_050; index++) {
        await store.writeBatch({ identity, ops: [{ kind: "put", key: `gone/${index}`, value: index }, { kind: "delete", key: `gone/${index}` }] });
      }
      const state = JSON.parse(fs.readFileSync(path.join(root, "state.json"), "utf8"));
      expect(state.tombstoneOrder).toHaveLength(1_000);
      expect(Object.keys(state.versions)).toHaveLength(1_000);
      expect(state.versions["gone/0"]).toBeUndefined();                  // evicted
      await expect(store.put({ key: "gone/0", value: 1, identity, ifVersion: first.version })).rejects.toThrow("compare-and-swap failed");
      const again = await store.put({ key: "gone/0", value: 2, identity, ifVersion: 0 });
      expect(again.version).toBeGreaterThan(first.version + 1);          // above every earlier revision
    } finally {
      fs.rmSync(root, { recursive: true, force: true });
    }
  }, 60_000);

  it("reports the cursor just past each event, so a reader can resume at any event", async () => {
    const store = createStore();
    const from = identity;
    for (const text of ["a", "b", "c"]) await store.publish({ topic: "t", from, text });
    const page = store.tail(0, 10);
    expect(page.events.map((event) => event.text)).toEqual(["a", "b", "c"]);
    expect(page.cursors).toHaveLength(3);
    expect(page.cursors![2]).toBe(page.nextOffset);
    expect(store.tail(page.cursors![0]!, 10).events.map((event) => event.text)).toEqual(["b", "c"]);
    expect(store.tail(page.cursors![1]!, 10).events.map((event) => event.text)).toEqual(["c"]);
  });

  it("keeps unreadable state as a write barrier while serving an empty table", async () => {
    const store = createStore();
    const statePath = path.join(store.root, "state.json");
    fs.mkdirSync(store.root, { recursive: true });
    fs.writeFileSync(statePath, "{");

    expect(store.listAll()).toEqual([]);
    expect(store.get("shared/value")).toBeUndefined();
    expect(fs.readFileSync(statePath, "utf8")).toBe("{");
    await expect(store.put({ key: "shared/value", value: { revision: 1 }, identity })).rejects.toThrow("invalid state format");
    expect(fs.readFileSync(statePath, "utf8")).toBe("{");
  });

  it("supports complete internal prefix scans independently of public read limits", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-scan-"));
    roots.push(root);
    const store = new MeshStore(root, 64 * 1024, 1);
    await store.put({ key: "topology/a", value: 1, identity });
    await store.put({ key: "topology/b", value: 2, identity });

    expect(store.list("topology/", 100)).toHaveLength(1);
    expect(store.listAll("topology/").map((entry) => entry.key)).toEqual([
      "topology/a",
      "topology/b",
    ]);
  });

  it("supports compare-and-swap shared state", async () => {
    const store = createStore();
    const created = await store.put({
      key: "tasks/task-1",
      value: { status: "ready" },
      identity,
      ifVersion: 0,
    });
    expect(created.version).toBe(1);

    await expect(
      store.put({
        key: "tasks/task-1",
        value: { status: "claimed" },
        identity,
        ifVersion: 0,
      }),
    ).rejects.toThrow("compare-and-swap failed");

    const claimed = await store.put({
      key: "tasks/task-1",
      value: { status: "claimed", owner: "worker" },
      identity,
      ifVersion: created.version,
    });
    expect(claimed.version).toBe(2);
    expect(store.get("tasks/task-1")?.value).toEqual({ status: "claimed", owner: "worker" });
    expect(store.list("tasks/")).toHaveLength(1);

    expect(await store.delete({ key: "tasks/task-1", ifVersion: claimed.version })).toEqual({
      deleted: true, version: 3,
    });
    const recreated = await store.put({
      key: "tasks/task-1",
      value: { status: "ready-again" },
      identity,
    });
    expect(recreated.version).toBe(4);
    await expect(
      store.put({
        key: "tasks/task-1",
        value: { status: "stale-owner" },
        identity,
        ifVersion: created.version,
      }),
    ).rejects.toThrow("compare-and-swap failed");
    expect(() => store.get("tasks/__proto__")).toThrow("Invalid Fabric mesh key");
  });

  // smarty-dev#557: every read({ after }) parsed the whole log from its first byte; on the fleet
  // that is 43 MB for each drain of a lifecycle subscription.
  describe("reads after a sequence", () => {
    const bytesRead = <T>(run: () => T): { value: T; bytes: number } => {
      const reads = vi.spyOn(fs, "readSync");
      try {
        const value = run();
        return { value, bytes: reads.mock.results.reduce((sum, result) => sum + (result.value as number), 0) };
      } finally {
        reads.mockRestore();
      }
    };
    const sequences = (events: Array<{ sequence: number }>) => events.map((event) => event.sequence);

    it("start where the last read ended and return what a full scan returns", async () => {
      const store = createStore();
      for (let index = 1; index <= 200; index++) {
        await store.publish({ topic: index % 2 ? "odd" : "even", from: identity, text: "x".repeat(500) });
      }
      const size = fs.statSync(path.join(store.root, "events.jsonl")).size;
      expect(sequences(store.read({ after: 0 }))).toEqual(Array.from({ length: 100 }, (_, i) => i + 1));
      const second = bytesRead(() => store.read({ after: 100 }));
      expect(sequences(second.value)).toEqual(Array.from({ length: 100 }, (_, i) => i + 101));
      expect(second.bytes).toBeLessThan(size * 0.6);                      // from the middle, not the start
      await store.publish({ topic: "odd", from: identity, text: "new" });
      const next = bytesRead(() => store.read({ after: 200 }));
      expect(sequences(next.value)).toEqual([201]);
      expect(next.bytes).toBeLessThan(2_000);                             // only the new line
      const reference = new MeshStore(store.root, 64 * 1024, 100);         // no hint: a full scan
      for (const input of [{ after: 200 }, { after: 50, limit: 3 }, { after: 150, topic: "even", limit: 5 }, { after: 199 }]) {
        expect(sequences(store.read(input))).toEqual(sequences(reference.read(input)));
      }
    });

    // A host's lifecycle subscriptions all sit at one cursor when a new event arrives; with one
    // remembered point, the first read moved it and every other reader scanned the whole log.
    it("serve several readers at one cursor, and a reader a few events behind", async () => {
      const store = createStore();
      for (let index = 1; index <= 200; index++) await store.publish({ topic: "t", from: identity, text: "x".repeat(500) });
      expect(sequences(store.read({ after: 100 })).at(-1)).toBe(200);
      await store.publish({ topic: "t", from: identity, text: "new" });
      for (let reader = 0; reader < 3; reader++) {
        const next = bytesRead(() => store.read({ after: 200 }));
        expect(sequences(next.value)).toEqual([201]);
        expect(next.bytes).toBeLessThan(2_000);
      }
      const behind = bytesRead(() => store.read({ after: 190 }));
      expect(sequences(behind.value)).toEqual(Array.from({ length: 11 }, (_, i) => i + 191));
      expect(behind.bytes).toBeLessThan(15_000);
    });

    it("scan the whole log again after a rotation, even when an old offset falls on a line boundary", async () => {
      const meshRoot = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-rotated-"));
      roots.push(meshRoot);
      const store = new MeshStore(meshRoot, 512, 100, { maxEventLogBytes: 3_000, retainedEventLogBytes: 1_200 });
      // Lines of one length, so the old offset is also a line boundary in the rotated log.
      const publish = (sequence: number) =>
        store.publish({ topic: "t", from: identity, text: "x".repeat(120 - String(sequence).length) });
      for (let sequence = 1; sequence <= 3; sequence++) await publish(sequence);
      expect(sequences(store.read({ after: 0 }))).toEqual([1, 2, 3]);
      for (let sequence = 4; sequence <= 40; sequence++) await publish(sequence);
      expect(fs.readFileSync(path.join(meshRoot, "generation"), "utf8").trim()).not.toBe("0");
      const expected = sequences(new MeshStore(meshRoot, 512, 100).read({ after: 3 }));
      expect(expected.at(-1)).toBe(40);
      expect(sequences(store.read({ after: 3 }))).toEqual(expected);
    });

    it("scan the whole log again when the remembered offset no longer ends a line", async () => {
      const store = createStore();
      await store.publish({ topic: "t", from: identity, text: "a" });
      for (let index = 2; index <= 5; index++) await store.publish({ topic: "t", from: identity, text: "x".repeat(400) });
      expect(sequences(store.read({ after: 0 }))).toEqual([1, 2, 3, 4, 5]);
      await store.publish({ topic: "t", from: identity, text: "x".repeat(400) });
      await store.publish({ topic: "t", from: identity, text: "x".repeat(400) });
      // Rewritten in place without its short first line: the same file, every line moved.
      const log = path.join(store.root, "events.jsonl");
      const content = fs.readFileSync(log);
      fs.writeFileSync(log, content.subarray(content.indexOf(0x0a) + 1));
      expect(sequences(store.read({ after: 5 }))).toEqual([6, 7]);
    });
  });

  it("reports the oldest sequence still in the log", async () => {
    const meshRoot = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-oldest-"));
    roots.push(meshRoot);
    const store = new MeshStore(meshRoot, 512, 100, { maxEventLogBytes: 2_000, retainedEventLogBytes: 800 });
    expect(store.oldestSequence()).toBeUndefined();                       // no log yet
    await store.publish({ topic: "t", from: identity, text: "first" });
    expect(store.oldestSequence()).toBe(1);
    for (let index = 0; index < 30; index++) await store.publish({ topic: "t", from: identity, text: `event-${index}` });
    expect(store.oldestSequence()).toBe(store.read({ after: 0, limit: 100 })[0]!.sequence);
    expect(store.oldestSequence()).toBeGreaterThan(1);                     // rotated
  });

  it("prepares multi-owner batches from one locked snapshot, including tombstone recreation", async () => {
    const store = createStore();
    const first = await store.put({ key: "batch/live", value: { kept: true }, identity });
    const gone = await store.put({ key: "batch/gone", value: 1, identity });
    const tombstone = await store.delete({ key: gone.key, ifVersion: gone.version });
    const other: MeshIdentity = { id: "session:other", name: "other", kind: "main" };
    const after = vi.fn();
    const lock = path.join(store.root, ".lock");
    const results = await store.writeBatch({ identity, ops: [], prepare: (view) => {
      expect(fs.existsSync(lock)).toBe(true);
      expect(view.version(gone.key)).toBe(tombstone.version);
      expect(view.get(gone.key)).toBeUndefined();
      expect(view.listAll("batch/")).toEqual([first]);
      // Copies cannot change this transaction's protected snapshot.
      (view.get(first.key)!.value as { kept: boolean }).kept = false;
      view.listAll("batch/")[0]!.updatedBy.id = "tampered";
      return [
        { kind: "put", key: gone.key, value: 2, identity: other, ifVersion: view.version(gone.key) },
        { kind: "put", key: "batch/new", value: 3, ifVersion: view.version("batch/new") },
      ];
    }, afterCommit: (view) => {
      expect(fs.existsSync(lock)).toBe(true);
      expect(view.get(gone.key)!.updatedBy).toEqual(other);
      expect(view.get("batch/new")!.updatedBy).toEqual(identity);
      // The canonical file is already committed when the ownership-bound effect runs.
      expect(new MeshStore(store.root, 64 * 1024, 100).get(gone.key)!.value).toBe(2);
      after();
    } });
    expect(results.map(r => r.applied)).toEqual([true, true]);
    expect(store.get(first.key)).toEqual(first);
    expect(after).toHaveBeenCalledTimes(1);
    expect(fs.existsSync(lock)).toBe(false);
  });

  it("runs no-op effects under one lock/read without a state commit", async () => {
    const store = createStore();
    await store.put({ key: "batch/live", value: 1, identity });
    const canonical = path.join(store.root, "state.json");
    const reads = vi.spyOn(fs, "readFileSync");
    const writes = vi.spyOn(fs, "renameSync");
    const effect = vi.fn(view => {
      expect(fs.existsSync(path.join(store.root, ".lock"))).toBe(true);
      expect(view.get("batch/live")!.value).toBe(1);
    });
    expect(await store.writeBatch({ identity, ops: [], prepare: () => [], afterCommit: effect })).toEqual([]);
    expect(reads.mock.calls.filter(([p]) => String(p) === canonical)).toHaveLength(1);
    expect(writes.mock.calls.filter(([, p]) => String(p) === canonical)).toHaveLength(0);
    expect(effect).toHaveBeenCalledTimes(1);
  });

  it("validates prepared keys and keeps failed batches from committing or running effects", async () => {
    const store = createStore();
    const entry = await store.put({ key: "batch/live", value: 1, identity });
    const effect = vi.fn();
    await expect(store.writeBatch({ identity, ops: [], prepare: () => [
      { kind: "put", key: "batch/new", value: 2 },
      { kind: "delete", key: entry.key, ifVersion: entry.version + 1 },
    ], afterCommit: effect })).rejects.toBeInstanceOf(MeshBatchConflictError);
    expect(store.get("batch/new")).toBeUndefined();
    await expect(store.writeBatch({ identity, ops: [], prepare: () => [
      { kind: "put", key: "", value: 2 },
    ], afterCommit: effect })).rejects.toThrow("Invalid Fabric mesh key");
    expect(store.get(entry.key)).toEqual(entry);
    expect(effect).not.toHaveBeenCalled();
    expect(fs.existsSync(path.join(store.root, ".lock"))).toBe(false);
  });

  it("skips a batch delete whose condition fails at commit, seeing earlier ops of the batch", async () => {
    const store = createStore();
    await store.put({ key: "owner/live", value: { alive: true }, identity });
    await store.put({ key: "owner/gone", value: { alive: false }, identity });
    await store.put({ key: "child/of-live", value: 1, identity });
    await store.put({ key: "child/of-gone", value: 1, identity });
    const ownerGone = (key: string) => (current: (key: string) => { value: unknown } | undefined) =>
      !(current(key)?.value as { alive?: boolean } | undefined)?.alive;
    const results = await store.writeBatch({ identity, ops: [
      { kind: "delete", key: "owner/gone", condition: ownerGone("owner/gone") },
      { kind: "delete", key: "child/of-gone", condition: ownerGone("owner/gone") },   // owner deleted above: absent
      { kind: "delete", key: "child/of-live", condition: ownerGone("owner/live") },
    ] });
    expect(results.map((result) => result.applied)).toEqual([true, true, false]);
    expect(store.get("child/of-live")).toBeDefined();
    expect(store.get("owner/gone")).toBeUndefined();
  });

  it("compacts oversized event logs and resets stale tail cursors", async () => {
    const meshRoot = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-bounded-"));
    roots.push(meshRoot);
    const maxEventLogBytes = 2_000;
    const store = new MeshStore(meshRoot, 512, 100, {
      maxEventLogBytes,
      retainedEventLogBytes: 800,
    });
    await store.publish({ topic: "team.auth", from: identity, text: "event-0" });
    await store.publish({ topic: "team.auth", from: identity, text: "event-1" });
    const staleCursor = store.latestOffset();
    for (let index = 2; index < 30; index += 1) {
      await store.publish({ topic: "team.auth", from: identity, text: `event-${index}` });
    }

    const tail = store.tail(staleCursor, 100);
    const recent = store.read({ limit: 3 });

    expect(fs.statSync(path.join(meshRoot, "events.jsonl")).size).toBeLessThanOrEqual(
      maxEventLogBytes,
    );
    expect(tail.events.length).toBeGreaterThan(0);
    expect(tail.events.at(-1)?.text).toBe("event-29");
    expect(recent.map((event) => event.text)).toEqual(["event-27", "event-28", "event-29"]);
    expect(tail.nextOffset).toBe(store.latestOffset());
  });

  it("caps deleted-key version tombstones", async () => {
    const meshRoot = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-mesh-state-"));
    roots.push(meshRoot);
    const store = new MeshStore(meshRoot, 64 * 1024, 100, { maxStateTombstones: 2 });
    for (const key of ["state/a", "state/b", "state/c"]) {
      await store.put({ key, value: { ready: true }, identity });
      await store.delete({ key });
    }

    const state = JSON.parse(fs.readFileSync(path.join(meshRoot, "state.json"), "utf8")) as {
      versions: Record<string, number>;
      tombstoneOrder: string[];
    };
    const recreated = await store.put({ key: "state/a", value: { ready: false }, identity });

    expect(state.tombstoneOrder).toEqual(["state/b", "state/c"]);
    expect(state.versions["state/a"]).toBeUndefined();
    expect(recreated.version).toBe(7);
  });
});

// smarty-dev#1043 (review/astra F1 on #84): the dashboard polls this stamp twice a second, so it
// must see another process's write from the file's metadata alone, without reading the state.
describe("MeshStore.stateStamp", () => {
  it("changes after another store writes the state, without reading or parsing it", async () => {
    const reader = createStore({ readCacheMs: 60_000 });
    const writer = new MeshStore(reader.root, 64 * 1024, 100);
    expect(reader.stateStamp()).toBeUndefined();                        // no state file yet
    await writer.put({ key: "a", value: 1, identity });
    expect(reader.get("a")?.value).toBe(1);                              // the reader's cache is warm
    const before = reader.stateStamp();
    expect(before).toBeDefined();
    await writer.put({ key: "a", value: "a much longer value", identity });
    const read = vi.spyOn(fs, "readFileSync");
    const parse = vi.spyOn(JSON, "parse");
    try {
      const after = reader.stateStamp();
      expect(after).toBeDefined();
      expect(after).not.toBe(before);
      expect(read).not.toHaveBeenCalled();
      expect(parse).not.toHaveBeenCalled();
    } finally {
      read.mockRestore();
      parse.mockRestore();
    }
    expect(reader.stateStamp()).toBe(reader.stateStamp());              // stable while unchanged
  });
});

describe("MeshStore.writeBatch", () => {
  it("applies puts and deletes in one write, with per-operation compare-and-swap", async () => {
    const store = createStore();
    const a = await store.put({ key: "k/a", value: 1, identity });
    const b = await store.put({ key: "k/b", value: 2, identity });
    const renames = vi.spyOn(fs, "renameSync");
    const results = await store.writeBatch({ identity, ops: [
      { kind: "put", key: "k/a", value: 10, ifVersion: a.version },
      { kind: "put", key: "k/b", value: 20, ifVersion: b.version + 5, onConflict: "skip" },
      { kind: "delete", key: "k/missing" },
      { kind: "put", key: "k/lease", value: (now: number) => ({ stampedAt: now }) },
    ] });
    const stateWrites = renames.mock.calls.filter(([, target]) => String(target).endsWith("state.json")).length;
    renames.mockRestore();
    expect(stateWrites).toBe(1);
    expect(results.map((r) => r.applied)).toEqual([true, false, false, true]);
    expect(store.get("k/a")?.value).toBe(10);
    expect(store.get("k/b")?.value).toBe(2);                              // skipped
    expect(typeof (store.get("k/lease")?.value as { stampedAt: number }).stampedAt).toBe("number");
  });

  it("deletes in a batch with a tombstone successor, and recreates only on the current version", async () => {
    const store = createStore();
    const put = await store.put({ identity, key: "batch/k", value: 1 });
    // As delete(): a batch delete consumes the key's successor revision (0.94 clock).
    const [deleted] = await store.writeBatch({ identity, ops: [{ kind: "delete", key: "batch/k", ifVersion: put.version }] });
    expect(deleted).toEqual({ key: "batch/k", applied: true, version: put.version + 1 });
    expect(store.get("batch/k")).toBeUndefined();
    // A stale compare-and-swap against the deleted key conflicts; the tombstone version wins.
    await expect(store.writeBatch({ identity, ops: [{ kind: "put", key: "batch/k", value: 2, ifVersion: put.version }] }))
      .rejects.toThrow(/expected version/);
    const [recreated] = await store.writeBatch({ identity, ops: [{ kind: "put", key: "batch/k", value: 3, ifVersion: deleted!.version }] });
    expect(recreated).toEqual({ key: "batch/k", applied: true, version: deleted!.version + 1 });
    expect(store.get("batch/k")?.value).toBe(3);
  });

  it("keeps state that another writer wrote between two batches", async () => {
    const a = createStore();
    const dir = a.root;
    const b = new MeshStore(dir, 64 * 1024, 100);
    await a.writeBatch({ identity, ops: [{ kind: "put", key: "batch/a", value: "a1" }] });
    await b.put({ identity, key: "batch/b", value: "b1" });
    await a.writeBatch({ identity, ops: [{ kind: "put", key: "batch/a", value: "a2" }, { kind: "delete", key: "batch/none" }] });
    const fresh = new MeshStore(dir, 64 * 1024, 100);
    expect(fresh.get("batch/a")?.value).toBe("a2");
    expect(fresh.get("batch/b")?.value).toBe("b1");
  });

  it("writes nothing when an operation aborts on conflict, or when nothing applies", async () => {
    const store = createStore();
    const a = await store.put({ key: "k/a", value: 1, identity });
    await expect(store.writeBatch({ identity, ops: [
      { kind: "put", key: "k/new", value: 1 },
      { kind: "put", key: "k/a", value: 2, ifVersion: a.version + 1, onConflict: (current) => (current ? "abort" : "skip") },
    ] })).rejects.toBeInstanceOf(MeshBatchConflictError);
    expect(store.get("k/new")).toBeUndefined();                          // all or nothing
    const statePath = path.join(store.root, "state.json");
    const before = fs.statSync(statePath);
    await store.writeBatch({ identity, ops: [{ kind: "delete", key: "k/missing" }] });
    const after = fs.statSync(statePath);
    expect([after.ino, after.mtimeMs]).toEqual([before.ino, before.mtimeMs]);
  });
});

describe("MeshStore lock recovery", () => {

  const holdLock = (store: MeshStore, owner?: string): string => {
    const lockPath = path.join(store.root, ".lock");
    fs.mkdirSync(lockPath, { mode: 0o700 });
    if (owner !== undefined) fs.writeFileSync(path.join(lockPath, "owner"), owner);
    return lockPath;
  };

  it.each(["write", "opened"] as const)("a paused native recoverer cannot detach a default-v1 %s initializer that publishes and enters first", async (phase) => {
    const store = createStore();
    const lock = path.join(store.root, ".lock");
    const ownerPath = path.join(lock, "owner");
    const children: Array<{ closed: Promise<number | null>; output: () => { stdout: string; stderr: string } }> = [];
    const start = (role: "initializer" | "recoverer") => {
      const child = spawn(process.execPath, [path.resolve("tests/fixtures/mesh-paused-recovery.mjs"), store.root, role, phase], {
        cwd: process.cwd(), stdio: ["ignore", "pipe", "pipe"],
      });
      let stdout = "", stderr = "";
      child.stdout.on("data", chunk => { stdout += chunk; });
      child.stderr.on("data", chunk => { stderr += chunk; });
      const closed = new Promise<number | null>((resolve, reject) => { child.once("error", reject); child.once("close", resolve); });
      closed.catch(() => undefined);
      const captured = { closed, output: () => ({ stdout, stderr }) };
      children.push(captured);
      return captured;
    };
    const signal = (name: string) => fs.writeFileSync(path.join(store.root, name), "");
    const ready = async (name: string) => {
      await vi.waitFor(() => expect(fs.existsSync(path.join(store.root, name))).toBe(true), { timeout: 10_000, interval: 20 });
    };
    const initializer = start("initializer");
    try {
      await ready("initializer.ready");
      // Force the original recovery syscall seam despite advisory FIFO admission. A
      // removed/expired receipt (or an old-release initializer) must not weaken exclusion.
      for (const name of fs.readdirSync(meshLockQueueDirectory(store.root))) fs.unlinkSync(path.join(meshLockQueueDirectory(store.root), name));
      expect(fs.existsSync(ownerPath)).toBe(phase === "opened");
      if (phase === "opened") expect(fs.readFileSync(ownerPath, "utf8")).toBe("");
      const past = new Date(Date.now() - 60_000);
      fs.utimesSync(lock, past, past);
      const recoverer = start("recoverer");
      await ready("recoverer.ready");
      signal("initializer.go");
      await ready("initializer.entered"); // actual acquisition validation succeeded; operation remains live
      const held = JSON.parse(fs.readFileSync(path.join(store.root, "initializer.entered"), "utf8")) as { owner: string; ino: string; dev: string };
      expect(held.owner.trim().split("\n")).toHaveLength(3); // default wire did not change
      signal("recoverer.go");
      expect(await recoverer.closed, recoverer.output().stderr).toBe(0);
      // Still inside the initializer's synchronous critical section. Baseline detaches
      // this inode and enters a second operation; neither action is permitted.
      expect(fs.existsSync(lock), recoverer.output().stdout).toBe(true);
      expect(fs.readFileSync(ownerPath, "utf8")).toBe(held.owner);
      const current = fs.lstatSync(lock, { bigint: true });
      expect([current.dev, current.ino]).toEqual([BigInt(held.dev), BigInt(held.ino)]);
      expect(JSON.parse(recoverer.output().stdout.trim())).toMatchObject({ ran: false, timeout: true, boundary: phase === "write" ? "last-comparison-before-detach" : "refused-before-detach" });
      expect(fs.readdirSync(store.root).filter(name => name.startsWith(".lock.dead."))).toEqual([]);
    } finally {
      signal("initializer.go");
      signal("recoverer.go");
      signal("initializer.release");
      // Join EVERY captured native child's actual close before afterEach removes the root,
      // including the deliberately failing baseline ordering.
      const exits = await Promise.all(children.map(async child => ({ code: await child.closed, ...child.output() })));
      for (const exit of exits) expect(exit.code, exit.stderr).toBe(0);
    }
    expect(JSON.parse(initializer.output().stdout.trim())).toMatchObject({ ran: true });
    expect(fs.existsSync(lock)).toBe(false);
  }, 30_000);

  it("a rejected default-v1 initializer cleans its own receipt in a recovery-first empty successor while still alive", { timeout: 30_000 }, async ({ signal }) => {
    const store = createStore({ lockTimeoutMs: 150 });
    const lock = path.join(store.root, ".lock");
    const ownerPath = path.join(lock, "owner");
    const finished = path.join(store.root, "initializer.finished");
    const send = (name: string) => fs.writeFileSync(path.join(store.root, name), "");
    const children: Array<{ child: ReturnType<typeof spawn>; closed: Promise<number | null>; output: () => { stdout: string; stderr: string } }> = [];
    let originalDirectory: fs.Dir | undefined;
    function start(role: "initializer" | "successor") {
      const child = spawn(process.execPath, [path.resolve("tests/fixtures/mesh-paused-recovery.mjs"), store.root, role, "write", "recovery-first"], {
        cwd: process.cwd(), stdio: ["ignore", "pipe", "pipe"],
      });
      let stdout = "", stderr = "";
      child.stdout.on("data", chunk => { stdout += chunk; });
      child.stderr.on("data", chunk => { stderr += chunk; });
      const closed = new Promise<number | null>((resolve, reject) => { child.once("error", reject); child.once("close", resolve); });
      closed.catch(() => undefined);
      const owned = { child, closed, output: () => ({ stdout, stderr }) };
      children.push(owned);
      return owned;
    }
    const abort = () => { for (const { child } of children) child.kill("SIGKILL"); };
    signal.addEventListener("abort", abort, { once: true });
    const initializer = start("initializer");
    const ready = async (name: string) => {
      // Let the test timeout own cancellation. No synchronous wait on the test
      // event loop, and no independent fixture clock racing the parent's clock.
      const watcher = fs.watch(store.root);
      const closed = new Promise<void>(resolve => watcher.once("close", resolve));
      let cancel!: () => void;
      try {
        await new Promise<void>((resolve, reject) => {
          const check = () => {
            if (fs.existsSync(path.join(store.root, name))) resolve();
            else if (name === "initializer.finished" && fs.existsSync(path.join(store.root, "initializer.entered"))) {
              reject(new Error(`Initializer entered a replacement instead of rejecting it: ${fs.readFileSync(path.join(store.root, "initializer.entered"), "utf8")}`));
            }
          };
          cancel = () => reject(signal.reason);
          watcher.on("change", check);
          watcher.once("error", reject);
          signal.addEventListener("abort", cancel, { once: true });
          void initializer.closed.then(() => { check(); reject(new Error(initializer.output().stderr || "Initializer exited before handshake")); }, reject);
          check();
          if (signal.aborted) cancel();
        });
      } finally { signal.removeEventListener("abort", cancel); watcher.close(); await closed; }
    };
    try {
      await ready("initializer.ready");
      // Keep the removed directory's identity allocated until both publications
      // finish. Otherwise the filesystem may reuse its inode for the successor,
      // accidentally exercising identity ABA instead of the intended rejection.
      originalDirectory = fs.opendirSync(lock);
      const original = fs.lstatSync(lock, { bigint: true });
      expect(fs.existsSync(ownerPath)).toBe(false);
      const past = new Date(Date.now() - 60_000);
      fs.utimesSync(lock, past, past);
      const successor = start("successor");
      await ready("initializer.finished");
      expect(await successor.closed, successor.output().stderr).toBe(0);
      const recovered = JSON.parse(successor.output().stdout.trim());
      expect(recovered).toMatchObject({ ran: false, code: "FABRIC_MESH_LOCK_OWNERSHIP_LOST" });
      expect([BigInt(recovered.replacement.dev), BigInt(recovered.replacement.ino)]).not.toEqual([original.dev, original.ino]);
      expect(JSON.parse(fs.readFileSync(finished, "utf8"))).toMatchObject({ ran: false, code: "FABRIC_MESH_LOCK_OWNERSHIP_LOST" });
      expect(fs.existsSync(lock)).toBe(false);
      expect(initializer.child.exitCode).toBeNull();
      expect(process.kill(initializer.child.pid!, 0)).toBe(true);
      const healthy = vi.fn(() => "progress");
      await expect(store.exclusive(healthy)).resolves.toBe("progress");
      expect(healthy).toHaveBeenCalledOnce();
      expect(fs.existsSync(lock)).toBe(false);
      expect(fs.readdirSync(store.root).filter(name => name.startsWith(".lock.released."))).toEqual([]);
    } finally {
      try {
        send("initializer.go");
        send("initializer.release");
        const exits = await Promise.all(children.map(async owned => ({ code: await owned.closed, ...owned.output() })));
        for (const exit of exits) expect(exit.code, exit.stderr).toBe(0);
      } finally {
        signal.removeEventListener("abort", abort);
        originalDirectory?.closeSync();
      }
    }
    expect(JSON.parse(initializer.output().stdout.trim())).toMatchObject({ ran: false, code: "FABRIC_MESH_LOCK_OWNERSHIP_LOST" });
  });

  it("pre-entry cleanup preserves a changed full receipt even when its token still matches", async () => {
    const store = createStore();
    const lock = path.join(store.root, ".lock");
    const ownerPath = path.join(lock, "owner");
    const write = fs.writeFileSync.bind(fs);
    let receipt: string | undefined;
    vi.spyOn(fs, "writeFileSync").mockImplementation((file, data, options) => {
      if (String(file) === ownerPath) {
        const fields = String(data).split("\n");
        fields[2] = String(Number(fields[2]) + 1); // same token and live PID, different full receipt
        receipt = fields.join("\n");
        return write(file, receipt, options);
      }
      return write(file, data, options);
    });
    const operation = vi.fn();
    await expect(store.exclusive(operation)).rejects.toMatchObject({ code: "FABRIC_MESH_LOCK_OWNERSHIP_LOST" });
    expect(operation).not.toHaveBeenCalled();
    expect(receipt).toBeDefined();
    expect(fs.readFileSync(ownerPath, "utf8")).toBe(receipt);
    expect(fs.readdirSync(store.root).filter(name => name.startsWith(".lock.released."))).toEqual([]);
  });

  it.each([["write", 1], ["opened", 1], ["write", 2], ["rename", 2]] as const)("a paused native %s publication (protocol %s) preserves exclusion against live owners or successors", async (phase, lockProtocol) => {
    const store = createStore({ lockTimeoutMs: 1_000, ...(lockProtocol === 2 ? { lockProtocol } : {}) });
    const lock = path.join(store.root, ".lock");
    const ownerPath = path.join(lock, "owner");
    const ready = path.join(store.root, "paused.ready");
    const go = path.join(store.root, "paused.go");
    const resumed = path.join(store.root, "paused.resumed");
    const entered = path.join(store.root, "paused.entered");
    const release = path.join(store.root, "paused.release");
    const windowsOpened = process.platform === "win32" && phase === "opened";
    const child = spawn(process.execPath, [path.resolve("tests/fixtures/mesh-paused-publication.mjs"), store.root, phase, String(lockProtocol)], {
      cwd: process.cwd(), stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "", stderr = "";
    child.stdout.on("data", chunk => { stdout += chunk; });
    child.stderr.on("data", chunk => { stderr += chunk; });
    const closed = new Promise<number | null>((resolve, reject) => { child.once("error", reject); child.once("close", resolve); });
    closed.catch(() => undefined);
    try {
      await vi.waitFor(() => expect(fs.existsSync(ready)).toBe(true), { timeout: 10_000, interval: 20 });
      if (phase !== "rename") {
        if (lockProtocol === 2) fs.mkdirSync(lock);
        fs.writeFileSync(path.join(lock, "legacy-leftover"), "orphan\n");
        const past = new Date(Date.now() - 30_001);
        fs.utimesSync(lock, past, past);
        // This unrecorded directory is nonempty (or has an opened/torn owner).
        // Atomic empty-directory recovery must refuse it in BOTH protocols.
        await expect(store.exclusive(() => { throw new Error("must not recover an unrecorded initializer"); }))
          .rejects.toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
        expect(fs.existsSync(lock)).toBe(true);
        if (windowsOpened) {
          // Windows cannot replace a directory while this native child's owner fd
          // is open. Only this exact rename's EPERM/EBUSY is the expected outcome.
          const directory = fs.lstatSync(lock, { bigint: true });
          expect(fs.readFileSync(ownerPath, "utf8")).toBe("");
          let renameError: unknown;
          try { fs.renameSync(lock, `${lock}.test-detached`); }
          catch (error) { renameError = error; }
          expect(renameError).toBeDefined();
          expect(["EPERM", "EBUSY"]).toContain((renameError as NodeJS.ErrnoException).code);
          expect(fs.existsSync(`${lock}.test-detached`)).toBe(false);
          expect(fs.readFileSync(ownerPath, "utf8")).toBe("");
          const current = fs.lstatSync(lock, { bigint: true });
          expect([current.dev, current.ino]).toEqual([directory.dev, directory.ino]);
        } else {
          // Preserve round 4's opposite-order namespace-replacement defense as an
          // adversarial fixture action, NOT a production ownerless-recovery policy.
          fs.renameSync(lock, `${lock}.test-detached`);
        }
      }
      if (windowsOpened) {
        fs.writeFileSync(go, "");
        await vi.waitFor(() => expect(fs.existsSync(entered)).toBe(true), { timeout: 10_000, interval: 20 });
        const held = JSON.parse(fs.readFileSync(entered, "utf8")) as { owner: string; ino: string; dev: string };
        expect(held.owner.trim().split("\n")).toHaveLength(3);
        expect(held.owner.split("\n")[1]).toBe(String(child.pid));
        const operation = vi.fn();
        await expect(store.exclusive(operation)).rejects.toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
        expect(operation).not.toHaveBeenCalled();
        expect(fs.readFileSync(ownerPath, "utf8")).toBe(held.owner);
        const current = fs.lstatSync(lock, { bigint: true });
        expect([current.dev, current.ino]).toEqual([BigInt(held.dev), BigInt(held.ino)]);
        expect(fs.existsSync(`${lock}.test-detached`)).toBe(false);
      } else {
        await store.exclusive(() => {
          const owner = fs.readFileSync(ownerPath, "utf8");
          const inode = fs.statSync(lock).ino;
          fs.writeFileSync(go, "");
          const deadline = Date.now() + 5_000;
          // Only this fixture's child can advance the paused syscall. Keep the actual
          // successor's synchronous critical section live until that resume settles.
          while (!fs.existsSync(resumed) && Date.now() < deadline) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10);
          expect(fs.existsSync(resumed)).toBe(true);
          expect(fs.readFileSync(ownerPath, "utf8")).toBe(owner);
          expect(fs.statSync(lock).ino).toBe(inode);
        });
      }
    } finally {
      fs.writeFileSync(go, "");
      fs.writeFileSync(release, "");
      expect(await closed, stderr).toBe(0); // real close, before root teardown
    }
    expect(JSON.parse(stdout.trim())).toMatchObject(windowsOpened
      ? { ran: true, refused: false, timeout: false, ownershipLost: false }
      : lockProtocol === 1
        ? { ran: false, refused: phase === "write", timeout: false, ownershipLost: true }
        : phase === "write"
          ? { ran: true, refused: false, timeout: false, ownershipLost: false }
          : { ran: false, refused: true, timeout: true, ownershipLost: false });
    if (windowsOpened) expect(fs.existsSync(lock)).toBe(false);
    const fences = fs.readdirSync(store.root).filter(name => name.startsWith(".lock.dead."));
    expect(fences).toHaveLength(0);
    expect(fs.readdirSync(store.root).some(name => name.startsWith(".lock.pending."))).toBe(false);
  });

  // smarty-dev#8777: the release is fd-pinned (fence-lock.ts releaseFenceLock): it unlinks its own owner through
  // the held directory, then rmdirs the name only while it is still that directory. An interruption between the
  // two leaves an EMPTY canonical (recovered after the ownerless grace), and a resumed rmdir fails closed on a
  // recorded successor (ENOTEMPTY), so it never cleans one.
  it.runIf(process.platform === "linux").each([1, 2] as const)("interrupted pinned release (protocol %s) never cleans a live successor on resume", async (lockProtocol) => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100, lockProtocol });
    const other = new MeshStore(store.root, 64 * 1024, 100, { lockTimeoutMs: 100, lockProtocol });
    const lock = path.join(store.root, ".lock");
    const ownerPath = path.join(lock, "owner");
    const rmdir = fs.rmdirSync.bind(fs);
    let interrupted = false;
    vi.spyOn(fs, "rmdirSync").mockImplementation((file: fs.PathLike) => {
      if (!interrupted && String(file) === lock) {
        interrupted = true; // the owner is already unlinked: the release stops before its rmdir
        const past = new Date(Date.now() - 30_001);
        fs.utimesSync(lock, past, past);
        throw new Error("simulated interrupted cleanup");
      }
      return rmdir(file);
    });
    await store.exclusive(() => "released");
    expect(interrupted).toBe(true);
    let successorUnchanged = false;
    await other.exclusive(() => {
      const successor = fs.readFileSync(ownerPath, "utf8");
      const inode = fs.statSync(lock).ino;
      expect(() => rmdir(lock)).toThrow(/ENOTEMPTY/); // resume the exact old cleanup
      successorUnchanged = fs.existsSync(ownerPath) &&
        fs.readFileSync(ownerPath, "utf8") === successor && fs.statSync(lock).ino === inode;
    });
    expect(successorUnchanged).toBe(true);
  });

  // Non-Linux keeps main's release (rename the whole lock away, then remove it recursively).
  it.skipIf(process.platform === "linux").each([1, 2] as const)("interrupted release (protocol %s) never exposes an ownerless canonical or cleans a live successor on resume", async (lockProtocol) => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100, lockProtocol });
    const other = new MeshStore(store.root, 64 * 1024, 100, { lockTimeoutMs: 100, lockProtocol });
    const lock = path.join(store.root, ".lock");
    const ownerPath = path.join(lock, "owner");
    const remove = fs.rmSync.bind(fs);
    let cleanupPath: string | undefined;
    let ownerlessCanonical = false;
    vi.spyOn(fs, "rmSync").mockImplementation((file, options) => {
      const name = String(file);
      if (!cleanupPath && (name === lock || name.startsWith(`${lock}.released.`))) {
        cleanupPath = name;
        fs.unlinkSync(path.join(name, "owner")); // recursive removal interrupted after unlink
        ownerlessCanonical = fs.existsSync(lock) && !fs.existsSync(ownerPath);
        if (fs.existsSync(lock)) {
          const past = new Date(Date.now() - 30_001);
          fs.utimesSync(lock, past, past);
        }
        throw new Error("simulated interrupted cleanup");
      }
      return remove(file, options);
    });
    await store.exclusive(() => "released");
    expect(cleanupPath).toBeDefined();
    let successorUnchanged = false;
    await other.exclusive(() => {
      const successor = fs.readFileSync(ownerPath, "utf8");
      const inode = fs.statSync(lock).ino;
      remove(cleanupPath!, { recursive: true, force: true }); // resume exact old cleanup
      successorUnchanged = fs.existsSync(ownerPath) &&
        fs.readFileSync(ownerPath, "utf8") === successor && fs.statSync(lock).ino === inode;
    });
    expect(ownerlessCanonical).toBe(false);
    expect(successorUnchanged).toBe(true);
    expect(fs.existsSync(cleanupPath!)).toBe(false);
  });

  it("bounded lock backoff keeps the uncontended first attempt immediate", async () => {
    vi.useFakeTimers();
    const store = createStore();
    const timers = vi.spyOn(globalThis, "setTimeout");
    const operation = vi.fn(() => "done");
    const result = store.exclusive(operation);
    expect(operation).toHaveBeenCalledOnce();
    expect(timers).not.toHaveBeenCalled();
    await expect(result).resolves.toBe("done");
  });

  it("the FIFO head uses a prompt capped polling cadence", async () => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 2_000 });
    const lockPath = holdLock(store, `other\n${process.pid}\n${Date.now()}\n`);
    vi.spyOn(Math, "random").mockReturnValue(0.5);
    const timers = vi.spyOn(globalThis, "setTimeout");
    const operation = vi.fn(() => "done");
    const result = store.exclusive(operation);
    expect(operation).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1_000);
    // One fixed relative budget timer (budget + 1 ms) precedes the unchanged polling cadence.
    const [budget, ...waits] = timers.mock.calls.map(([, wait]) => Number(wait));
    expect(budget).toBe(2_001);
    expect(waits.slice(0, 6)).toEqual([10, 10, 10, 10, 10, 10]);
    expect(waits.length).toBeLessThanOrEqual(101); // only the head probes at this cadence
    expect(waits.every((wait) => wait >= 0 && wait <= 250)).toBe(true);
    expect(fs.readFileSync(path.join(lockPath, "owner"), "utf8")).toContain(`${process.pid}\n`);
    fs.rmSync(lockPath, { recursive: true });
    await vi.advanceTimersByTimeAsync(250);
    await expect(result).resolves.toBe("done");
    expect(operation).toHaveBeenCalledOnce();
    expect(vi.getTimerCount()).toBe(0);
  });

  it("FIFO admission falls back to bounded full jitter, preserving diagnostics", async () => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100 });
    const lockPath = holdLock(store, `other\n${process.pid}\n${Date.now() - 60_000}\n`);
    vi.spyOn(Math, "random").mockReturnValue(0.999);
    const timers = vi.spyOn(globalThis, "setTimeout");
    const operation = vi.fn();
    const result = store.exclusive(operation).catch((error: unknown) => error as Error & { code: string });
    await vi.advanceTimersByTimeAsync(100);
    const error = await result;
    expect(error).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    expect((error as Error).message).toMatch(/after 11 attempts, largest gap between attempts 19 ms$/);
    // One fixed relative budget timer (budget + 1 ms) precedes the unchanged bounded retry cadence.
    expect(timers.mock.calls.map(([, wait]) => Number(wait))).toEqual([101, ...Array(8).fill(10), 19, 1]);
    expect(operation).not.toHaveBeenCalled();
    expect(fs.existsSync(lockPath)).toBe(true); // a live holder is never swept, even beyond stale age
    expect(vi.getTimerCount()).toBe(0);

    // A zero draw yields through a timer (native timers have a 1ms floor),
    // and still cannot extend the absolute deadline.
    vi.mocked(Math.random).mockReturnValue(0);
    timers.mockClear();
    const second = store.exclusive(operation).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    await second;
    expect(timers.mock.calls[0]?.[1]).toBe(101);
    expect(timers.mock.calls.slice(1, 9).every(([, wait]) => wait === 10)).toBe(true);
    expect(timers.mock.calls.slice(9).every(([, wait]) => wait === 0)).toBe(true);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("reclaims a recent dead holder immediately without spending the stale window", async () => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100 });
    holdLock(store, `recent-dead\n999999999\n${Date.now()}\n`);
    const waits = vi.spyOn(globalThis, "setTimeout");
    const operation = vi.fn(() => "recovered");
    const result = store.exclusive(operation);
    await expect(result).resolves.toBe("recovered");
    expect(operation).toHaveBeenCalledOnce();
    expect(waits).not.toHaveBeenCalled();
    const fences = fs.readdirSync(store.root).filter((name) => name.startsWith(".lock.dead."));
    expect(fences).toHaveLength(1);
    expect(fs.readFileSync(path.join(store.root, fences[0]!, "owner"), "utf8")).toContain("recent-dead\n");
  });

  it("immediately recovers the complete default-v1 receipt of a joined native dead holder", async () => {
    const store = createStore({ lockTimeoutMs: 100 });
    const lock = path.join(store.root, ".lock");
    const child = spawn(process.execPath, ["-e", `
      const fs = require("node:fs"), path = require("node:path");
      fs.mkdirSync(process.argv[1]);
      fs.writeFileSync(path.join(process.argv[1], "owner"), "native-dead\\n" + process.pid + "\\n" + Date.now() + "\\n");
    `, lock], { stdio: ["ignore", "ignore", "pipe"] });
    let stderr = "";
    child.stderr.on("data", chunk => { stderr += chunk; });
    const closed = new Promise<number | null>((resolve, reject) => { child.once("error", reject); child.once("close", resolve); });
    expect(await closed, stderr).toBe(0); // actual native holder exit before recovery
    const receipt = fs.readFileSync(path.join(lock, "owner"), "utf8");
    const operation = vi.fn(() => "recovered");
    await expect(store.exclusive(operation)).resolves.toBe("recovered");
    expect(operation).toHaveBeenCalledOnce();
    const fences = fs.readdirSync(store.root).filter(name => name.startsWith(".lock.dead."));
    expect(fences).toHaveLength(1);
    expect(fs.readFileSync(path.join(store.root, fences[0]!, "owner"), "utf8")).toBe(receipt);
  });

  it("a paused stale cleaner cannot remove or rename over a successor held by another cleaner", async () => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100 });
    const other = new MeshStore(store.root, 64 * 1024, 100, { lockTimeoutMs: 100 });
    const lock = holdLock(store, `old-unique-token\n999999999\n${Date.now() - 60_000}\n`);
    const ownerPath = path.join(lock, "owner");
    const rename = fs.renameSync.bind(fs);
    const remove = fs.rmSync.bind(fs);
    let armed = true;
    let competitor: Promise<void> | undefined;
    let refused: unknown;
    const pause = (resume: () => void) => {
      armed = false;
      competitor = other.exclusive(() => {
        const successor = fs.readFileSync(ownerPath, "utf8");
        const inode = fs.statSync(lock).ino;
        try { resume(); } catch (error) { refused = error; }
        expect(fs.readFileSync(ownerPath, "utf8")).toBe(successor);
        expect(fs.statSync(lock).ino).toBe(inode);
        expect(successor).not.toContain("old-unique-token");
      });
      void competitor.catch(() => undefined);
      if (refused) throw refused;
    };
    // Intercept both the fixed atomic rename and HEAD's unsafe canonical recursive rm.
    // The second cleaner runs synchronously and resumes the paused action while holding
    // its successor, making this an actual filesystem fence test, not a guessed delay.
    vi.spyOn(fs, "renameSync").mockImplementation((from, to) => {
      if (armed && String(from) === lock && String(to).startsWith(`${lock}.dead.`)) return pause(() => rename(from, to));
      return rename(from, to);
    });
    vi.spyOn(fs, "rmSync").mockImplementation((file, options) => {
      if (armed && String(file) === lock) return pause(() => remove(file, options));
      return remove(file, options);
    });
    const operation = vi.fn();
    const result = store.exclusive(operation);
    await vi.advanceTimersByTimeAsync(100);
    expect(armed).toBe(false);
    expect(competitor).toBeDefined();
    await competitor;
    await result;
    expect(operation).toHaveBeenCalledOnce();
    expect(refused).toBeDefined();
    expect(fs.readdirSync(store.root).filter((name) => name.startsWith(".lock.dead."))).toHaveLength(1);
  });

  it.each(["darwin", "win32"] as const)("isolates simulated %s publication after a cached native read", async (platform) => {
    // First use the real host reader, as the earlier protocol-2 cases do in CI.
    vi.resetModules();
    const real = await import("../src/core/atomic-write.js");
    const nativeOwn = real.ownProcessIncarnation();
    await nativeOwn;
    expect(real.ownProcessIncarnation()).toBe(nativeOwn);

    // Prime the exact same platform/SystemRoot key even on Linux, so every host
    // reproduces the native Windows collision rather than relying on CI ordering.
    const previous = platform === "darwin" ? "Wed Sep 30 12:00:00 2026" : "639263664000000000";
    const start = platform === "darwin" ? "Thu Oct  1 12:00:00 2026" : "639264528000000000";
    const command = mockNativePlatform(platform, previous);
    vi.resetModules();
    const cached = await import("../src/core/atomic-write.js");
    const own = cached.ownProcessIncarnation();
    expect(await own).toBe(`${platform}:${previous}`);
    command.mockImplementation(((...args: unknown[]) => {
      const done = args[args.length - 1] as (error: Error | null, stdout: string, stderr: string) => void;
      done(null, start + "\n", "");
      return {} as childProcess.ChildProcess;
    }) as typeof childProcess.execFile);
    expect(cached.ownProcessIncarnation()).toBe(own);
    expect(await cached.ownProcessIncarnation()).toBe(`${platform}:${previous}`);

    const store = await createSimulatedNativeStore();
    for (let publication = 0; publication < 2; publication++) {
      await store.exclusive(() => {
        expect(fs.readFileSync(path.join(store.root, ".lock", "owner"), "utf8").split("\n")[3]).toBe(`${platform}:${start}`);
      });
    }
    expect(command).toHaveBeenCalledTimes(2); // one old read, one memoized isolated read
  });

  it.each(["darwin", "win32"] as const)("publishes native %s incarnation and recovers a reused PID", async (platform) => {
    vi.useFakeTimers({ now: Date.now() });
    const start = platform === "darwin" ? "Thu Oct  1 12:00:00 2026" : "639264528000000000";
    mockNativePlatform(platform, start);
    const store = await createSimulatedNativeStore();
    await store.exclusive(() => {
      expect(fs.readFileSync(path.join(store.root, ".lock", "owner"), "utf8").split("\n")[3]).toBe(`${platform}:${start}`);
    });
    holdLock(store, `reused\n${process.pid}\n${Date.now()}\n${platform === "darwin" ? "darwin:Wed Sep 30 12:00:00 2026" : "win32:639263664000000000"}\n`);
    const operation = vi.fn();
    const pending = store.exclusive(operation).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    await pending;
    expect(operation).toHaveBeenCalledOnce();
  });

  it.each(["darwin", "win32"] as const)("protects old live, unknown and torn %s incarnations and recovers dead holders", async (platform) => {
    vi.useFakeTimers({ now: Date.now() });
    const start = platform === "darwin" ? "Thu Oct  1 12:00:00 2026" : "639264528000000000";
    const native = mockNativePlatform(platform, start);
    const store = await createSimulatedNativeStore();
    const owner = `live\n${process.pid}\n${Date.now() - 60_000}\n${platform}:${start}\n`;
    const lock = holdLock(store, owner);
    for (const scenario of ["live", "unknown", "torn", "legacy"] as const) {
      if (scenario === "unknown") native.mockImplementation(() => { throw new Error("identity unreadable"); });
      if (scenario === "torn") fs.writeFileSync(path.join(lock, "owner"), owner.slice(0, -2));
      if (scenario === "legacy") fs.writeFileSync(path.join(lock, "owner"), `live\n${process.pid}\n${Date.now() - 60_000}\n`);
      const operation = vi.fn();
      const pending = store.exclusive(operation).catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(100);
      expect(await pending).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
      expect(operation).not.toHaveBeenCalled();
      expect(fs.existsSync(lock)).toBe(true);
    }
    fs.writeFileSync(path.join(lock, "owner"), `dead\n999999999\n${Date.now()}\n${platform}:${start}\n`);
    const operation = vi.fn();
    await store.exclusive(operation);
    expect(operation).toHaveBeenCalledOnce();
  });

  it.skipIf(process.platform !== "linux" || !fs.existsSync(`/proc/${process.pid}/stat`))("publishes Linux start time and distinguishes a reused PID from its live incarnation", async () => {
    const store = createStore({ lockProtocol: 2 });
    const stat = fs.readFileSync(`/proc/${process.pid}/stat`, "utf8");
    const startTime = stat.slice(stat.lastIndexOf(")") + 2).trim().split(/\s+/)[19]!;
    await store.exclusive(() => {
      const owner = fs.readFileSync(path.join(store.root, ".lock", "owner"), "utf8").trim().split("\n");
      expect(owner).toHaveLength(4);
      expect(owner[3]).toBe(startTime);
    });
    holdLock(store, `reused-pid\n${process.pid}\n${Date.now()}\n${BigInt(startTime) + 1n}\n`);
    const operation = vi.fn();
    await store.exclusive(operation);
    expect(operation).toHaveBeenCalledOnce();
  });

  it.skipIf(process.platform !== "linux" || !fs.existsSync(`/proc/${process.pid}/stat`))("keeps a matching live incarnation and fails closed when start time is unavailable", async () => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100 });
    const procPath = `/proc/${process.pid}/stat`;
    const stat = fs.readFileSync(procPath, "utf8");
    const startTime = stat.slice(stat.lastIndexOf(")") + 2).trim().split(/\s+/)[19]!;
    const lock = holdLock(store, `live\n${process.pid}\n${Date.now() - 60_000}\n${startTime}\n`);
    const first = store.exclusive(() => { throw new Error("must not acquire"); }).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    expect(await first).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    fs.writeFileSync(path.join(lock, "owner"), `unknown-incarnation\n${process.pid}\n${Date.now() - 60_000}\n${BigInt(startTime) + 1n}\n`);
    const read = fs.readFileSync.bind(fs);
    vi.spyOn(fs, "readFileSync").mockImplementation(((file: fs.PathOrFileDescriptor, ...args: unknown[]) => {
      if (String(file) === procPath) throw Object.assign(new Error("unreadable"), { code: "EACCES" });
      return (read as (...args: unknown[]) => unknown)(file, ...args);
    }) as typeof fs.readFileSync);
    const second = store.exclusive(() => { throw new Error("must not acquire"); }).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    expect(await second).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    expect(fs.existsSync(lock)).toBe(true);
  });

  it.skipIf(process.platform !== "linux" || !fs.existsSync(`/proc/${process.pid}/stat`))("does not infer PID reuse from a torn fourth owner line", async () => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100 });
    const stat = fs.readFileSync(`/proc/${process.pid}/stat`, "utf8");
    const startTime = stat.slice(stat.lastIndexOf(")") + 2).trim().split(/\s+/)[19]!;
    const partial = startTime.slice(0, -1) || "0";
    const owner = `writing\n${process.pid}\n${Date.now() - 60_000}\n${partial}`;
    const lock = holdLock(store, owner);
    const result = store.exclusive(() => { throw new Error("must not acquire"); }).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    expect(await result).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    expect(fs.readFileSync(path.join(lock, "owner"), "utf8")).toBe(owner);
  });

  it("does not mistake a permission-denied live holder for a dead one", async () => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100 });
    const lock = holdLock(store, `protected\n${process.pid}\n${Date.now() - 60_000}\n`);
    vi.spyOn(process, "kill").mockImplementation(() => { throw Object.assign(new Error("denied"), { code: "EPERM" }); });
    const result = store.exclusive(() => { throw new Error("must not acquire"); }).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    expect(await result).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    expect(fs.existsSync(lock)).toBe(true);
  });

  it.each(["EACCES", "EIO", undefined])("fails closed when the PID death probe fails with %s instead of ESRCH", async (code) => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100 });
    const owner = `unknown\n999999999\n${Date.now() - 60_000}\n`;
    const lock = holdLock(store, owner);
    vi.spyOn(process, "kill").mockImplementation(() => { throw Object.assign(new Error("unknown probe failure"), { code }); });
    const operation = vi.fn();
    const pending = store.exclusive(operation).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    expect(await pending).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    expect(operation).not.toHaveBeenCalled();
    expect(fs.readFileSync(path.join(lock, "owner"), "utf8")).toBe(owner);
  });

  it("keeps fresh corrupt records and protects live PIDs even in stale malformed records", async () => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockTimeoutMs: 100 });
    const lock = holdLock(store, "not-a-valid-owner");
    const first = store.exclusive(() => { throw new Error("must not acquire"); }).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    expect(await first).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    fs.writeFileSync(path.join(lock, "owner"), `malformed\n${process.pid}\ninvalid-time\n`);
    const old = new Date(Date.now() - 60_000);
    fs.utimesSync(lock, old, old);
    const second = store.exclusive(() => { throw new Error("must not acquire"); }).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    expect(await second).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    expect(fs.existsSync(lock)).toBe(true);
  });

  it("sweeps a stale lock whose owner process is dead", async () => {
    const store = createStore();
    const lockPath = holdLock(store, `crashed\n999999999\n${Date.now() - 60_000}\n`);

    const event = await store.publish({ topic: "team.auth", from: identity, text: "recovered" });

    expect(event.sequence).toBe(1);
    expect(fs.existsSync(lockPath)).toBe(false);
  });

  // Data-safety / recorded-catch regression: smarty-dev#18483, mkdir + wx open left a zero-byte owner.
  it.each([1, 2] as const)("retains and recovers old empty/torn/corrupt receipts (protocol %s)", async (lockProtocol) => {
    vi.useFakeTimers({ now: Date.now() });
    const store = createStore({ lockProtocol, lockTimeoutMs: 100, staleLockMs: 100 });
    const receipts = ["", "not-a-valid-owner", "writing\n999999999", "writing\n999999999\n",
      "writing\n999999999\n100", "writing\n999999999\ninvalid-time\n"];
    for (const owner of receipts) {
      const lock = holdLock(store, owner);
      const past = new Date(Date.now() - 60_000);
      fs.utimesSync(lock, past, past);
      const before = fs.lstatSync(lock);
      const identity = fs.lstatSync(lock, { bigint: true });
      vi.setSystemTime(Math.ceil(Math.max(before.ctimeMs, before.mtimeMs)) + 101);
      const operation = vi.fn();
      const pending = store.exclusive(operation).catch((error: unknown) => error);
      await vi.advanceTimersByTimeAsync(100);
      await pending;
      expect(operation, JSON.stringify(owner)).toHaveBeenCalledOnce();
      expect(fs.existsSync(lock)).toBe(false);
      const receipt = `${lock}.dead.${createHash("sha256").update(`${identity.dev}:${identity.ino}:empty-owner`).digest("hex")}`;
      const after = fs.lstatSync(receipt, { bigint: true });
      expect([after.dev, after.ino, after.mtimeNs]).toEqual([identity.dev, identity.ino, identity.mtimeNs]);
      expect(fs.readdirSync(receipt)).toEqual(["owner"]);
      expect(fs.readFileSync(path.join(receipt, "owner"), "utf8")).toBe(owner);
    }
  });

  it.each([1, 2] as const)("reclaims a zero-byte owner strictly after the directory grace (protocol %s)", async (lockProtocol) => {
    vi.useFakeTimers({ now: Date.now() });
    const store = createStore({ lockProtocol, lockTimeoutMs: 100, staleLockMs: 100 });
    const lock = holdLock(store, "");
    const created = new Date(Date.now());
    fs.utimesSync(lock, created, created);
    const directory = fs.lstatSync(lock);
    vi.setSystemTime(Math.max(directory.ctimeMs, directory.mtimeMs));
    const operation = vi.fn();
    const pending = store.exclusive(operation).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    expect(await pending).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    expect(operation).not.toHaveBeenCalled();
    expect(fs.readFileSync(path.join(lock, "owner"), "utf8")).toBe("");
    await vi.advanceTimersByTimeAsync(1);
    await store.exclusive(operation);
    expect(operation).toHaveBeenCalledOnce();
    expect(fs.existsSync(lock)).toBe(false);
    const receipts = fs.readdirSync(store.root).filter(name => name.startsWith(".lock.dead."));
    expect(receipts).toHaveLength(1);
    expect(fs.readFileSync(path.join(store.root, receipts[0]!, "owner"), "utf8")).toBe("");
  });

  it.each([1, 2] as const)("keeps an owner completed late inside the grace (protocol %s)", async (lockProtocol) => {
    vi.useFakeTimers({ now: Date.now() });
    const store = createStore({ lockProtocol, lockTimeoutMs: 300, staleLockMs: 100 });
    const lock = holdLock(store, "");
    const directory = fs.lstatSync(lock);
    const live = `late-writer\n${process.pid}\n${Date.now()}\n`;
    setTimeout(() => fs.writeFileSync(path.join(lock, "owner"), live), 90);
    const operation = vi.fn();
    const pending = store.exclusive(operation).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(300);
    expect(await pending).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    expect(operation).not.toHaveBeenCalled();
    expect(fs.readFileSync(path.join(lock, "owner"), "utf8")).toBe(live);
    expect(fs.lstatSync(lock).ino).toBe(directory.ino);
    expect(fs.readdirSync(store.root).some(name => name.startsWith(".lock.dead."))).toBe(false);
  });

  it.each(["successor", "completed-owner", "refreshed-directory"] as const)("refuses an empty-owner recovery after judgment changes: %s", async (change) => {
    vi.useFakeTimers({ now: Date.now() });
    const store = createStore({ staleLockMs: 100 });
    const lock = holdLock(store, "");
    const ownerPath = path.join(lock, "owner");
    const past = new Date(Date.now() - 60_000);
    fs.utimesSync(lock, past, past);
    vi.setSystemTime(Math.ceil(fs.lstatSync(lock).ctimeMs) + 101);
    const successor = `successor\n${process.pid}\n${Date.now()}\n`;
    const read = fs.readFileSync.bind(fs);
    let swapped = false;
    vi.spyOn(fs, "readFileSync").mockImplementation(((file: fs.PathOrFileDescriptor, ...args: unknown[]) => {
      const bytes = (read as (...args: unknown[]) => unknown)(file, ...args);
      if (!swapped && String(file) === ownerPath) {
        swapped = true;
        if (change === "successor") {
          fs.renameSync(lock, `${lock}.fixture-original`);
          fs.mkdirSync(lock);
        }
        if (change === "refreshed-directory") fs.utimesSync(lock, new Date(), new Date());
        else fs.writeFileSync(ownerPath, successor);
      }
      return bytes;
    }) as typeof fs.readFileSync);
    const recovery = new MeshLock(store.root, { staleLockMs: 100 }, () => {});
    expect(await recovery.clearStaleLock(ownerPath, Date.now() + 1_000)).toBe(false);
    expect(swapped).toBe(true);
    expect(read(ownerPath, "utf8")).toBe(change === "refreshed-directory" ? "" : successor);
    expect(fs.readdirSync(store.root).some(name => name.startsWith(".lock.dead."))).toBe(false);
  });

  it("a paused empty-owner rename cannot move the successor over the first recoverer's kept receipt", async () => {
    vi.useFakeTimers({ now: Date.now() });
    const store = createStore({ staleLockMs: 100 });
    const lock = holdLock(store, "");
    const ownerPath = path.join(lock, "owner");
    const past = new Date(Date.now() - 60_000);
    fs.utimesSync(lock, past, past);
    const judged = fs.lstatSync(lock, { bigint: true });
    vi.setSystemTime(Math.ceil(fs.lstatSync(lock).ctimeMs) + 101);
    const receipt = `${lock}.dead.${createHash("sha256").update(`${judged.dev}:${judged.ino}:empty-owner`).digest("hex")}`;
    const successor = `successor\n${process.pid}\n${Date.now()}\n`;
    const rename = fs.renameSync.bind(fs);
    let paused = false;
    let successorInode = 0n;
    vi.spyOn(fs, "renameSync").mockImplementation((from, to) => {
      if (!paused && String(from) === lock && String(to) === receipt) {
        paused = true;
        // A fellow recoverer completes the same judgment while this one is paused at its syscall.
        rename(lock, receipt);
        fs.mkdirSync(lock);
        fs.writeFileSync(ownerPath, successor);
        successorInode = fs.lstatSync(lock, { bigint: true }).ino;
      }
      return rename(from, to); // native ENOTEMPTY/EEXIST against the retained nonempty receipt
    });
    const recovery = new MeshLock(store.root, { staleLockMs: 100 }, () => {});
    expect(await recovery.clearStaleLock(ownerPath, Date.now() + 1_000)).toBe(false);
    expect(paused).toBe(true);
    expect(fs.readFileSync(ownerPath, "utf8")).toBe(successor);
    expect(fs.lstatSync(lock, { bigint: true }).ino).toBe(successorInode);
    expect(fs.readFileSync(path.join(receipt, "owner"), "utf8")).toBe("");
    expect(fs.lstatSync(receipt, { bigint: true }).ino).toBe(judged.ino);
  });

  it.each([1, 2] as const)("recovers an empty ownerless lock strictly after its grace (protocol %s)", async (lockProtocol) => {
    vi.useFakeTimers({ now: 1_000_000 });
    const store = createStore({ lockProtocol, lockTimeoutMs: 100, staleLockMs: 100 });
    const lock = holdLock(store);
    const created = new Date(Date.now());
    fs.utimesSync(lock, created, created);
    const operation = vi.fn();
    const pending = store.exclusive(operation).catch((error: unknown) => error);
    await vi.advanceTimersByTimeAsync(100);
    expect(await pending).toMatchObject({ code: "FABRIC_MESH_LOCK_TIMEOUT" });
    expect(operation).not.toHaveBeenCalled();
    expect(fs.readdirSync(lock)).toEqual([]);
    expect(fs.readdirSync(store.root).some(name => name.startsWith(".lock.dead."))).toBe(false);
    await vi.advanceTimersByTimeAsync(1);
    await store.exclusive(operation);
    expect(operation).toHaveBeenCalledTimes(1);
    expect(fs.existsSync(lock)).toBe(false);
    const fences = fs.readdirSync(store.root).filter(name => name.startsWith(".lock.dead."));
    expect(fences).toHaveLength(1);
    expect(fs.readFileSync(path.join(store.root, fences[0]!, ".recovery-fence"), "utf8")).toBe("1\n");
  });

  it.each([1, 2] as const)("reuses a retained ownerless recovery receipt after inode reuse (protocol %s)", async (lockProtocol) => {
    const store = createStore({ lockProtocol, lockTimeoutMs: 100 });
    const lock = holdLock(store);
    const past = new Date(Date.now() - 60_000);
    fs.utimesSync(lock, past, past);
    const stat = fs.lstatSync(lock, { bigint: true });
    const fence = `${lock}.dead.${createHash("sha256").update(`${stat.dev}:${stat.ino}:`).digest("hex")}`;
    fs.mkdirSync(fence);
    fs.writeFileSync(path.join(fence, ".recovery-fence"), "1\n");
    const operation = vi.fn();
    await store.exclusive(operation);
    expect(operation).toHaveBeenCalledTimes(1);
    expect(fs.existsSync(lock)).toBe(false);
    expect(fs.readdirSync(store.root).filter(name => name.startsWith(".lock.dead."))).toHaveLength(1);
    expect(fs.readFileSync(path.join(fence, ".recovery-fence"), "utf8")).toBe("1\n");
  });

  it("never sweeps a lock owned by a live process and times out instead", async () => {
    const store = createStore({ lockTimeoutMs: 300 });
    const lockPath = holdLock(store, `other\n${process.pid}\n${Date.now() - 60_000}\n`);

    await expect(
      store.publish({ topic: "team.auth", from: identity, text: "blocked" }),
    ).rejects.toThrow(`Timed out waiting for the Fabric mesh lock held by pid ${process.pid} (alive`);
    expect(fs.existsSync(lockPath)).toBe(true);
    expect(fs.readFileSync(path.join(lockPath, "owner"), "utf8")).toContain(`${process.pid}\n`);
  });

  // The count and the largest gap tell a starved waiter (large gap) from one that kept
  // losing the race (many attempts, small gaps) (smarty-dev#816).
  it("reports the attempt count and the largest gap between attempts on a lock timeout", async () => {
    const store = createStore({ lockTimeoutMs: 400 });
    holdLock(store, `other\n${process.pid}\n${Date.now()}\n`);
    // Starve the waiter's event loop once for 200 ms while it retries.
    setTimeout(() => {
      const until = Date.now() + 200;
      while (Date.now() < until) { /* busy */ }
    }, 50);

    const error = await store
      .publish({ topic: "team.auth", from: identity, text: "blocked" })
      .then(() => undefined, (caught: unknown) => caught as Error);
    const match = /after (\d+) attempts, largest gap between attempts (\d+) ms$/.exec(error?.message ?? "");
    expect(match, error?.message).not.toBeNull();
    expect(Number(match![1])).toBeGreaterThan(2);
    expect(Number(match![2])).toBeGreaterThanOrEqual(190);
  });

  // A stopped holder keeps the lock (taking it over could let the holder commit stale
  // state on resume); the timeout must name it so it can be restarted (smarty-dev#266).
  it.skipIf(process.platform !== "linux")(
    "names a signal-stopped holder in the timeout and does not take its lock",
    async () => {
      const holder = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], { stdio: "ignore" });
      const closed = new Promise<void>((resolve) => holder.once("close", () => resolve()));
      try {
        await new Promise((resolve) => holder.once("spawn", resolve));
        process.kill(holder.pid!, "SIGSTOP");
        await new Promise((resolve) => setTimeout(resolve, 100));
        const store = createStore({ lockTimeoutMs: 300 });
        const lockPath = holdLock(store, `stopped\n${holder.pid}\n${Date.now() - 60_000}\n`);

        await expect(
          store.publish({ topic: "team.auth", from: identity, text: "blocked" }),
        ).rejects.toThrow(new RegExp(`held by pid ${holder.pid} \\(alive${fs.existsSync(`/proc/${holder.pid}/stat`) ? ", state T stopped" : ""}\\) for \\d+ s`));
        expect(fs.readFileSync(path.join(lockPath, "owner"), "utf8")).toContain(`${holder.pid}\n`);
      } finally {
        try { process.kill(holder.pid!, "SIGCONT"); } catch {}
        holder.kill("SIGKILL");
        await closed;
      }
    },
  );

  it("waits out a fresh ownerless lock instead of sweeping an in-flight acquisition", async () => {
    const store = createStore({ lockTimeoutMs: 300 });
    const lockPath = holdLock(store);

    await expect(
      store.publish({ topic: "team.auth", from: identity, text: "blocked" }),
    ).rejects.toThrow("Timed out waiting for the Fabric mesh lock (lock directory has no owner record)");
    expect(fs.existsSync(lockPath)).toBe(true);
  });
});
