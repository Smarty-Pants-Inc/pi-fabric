import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MeshStore, type MeshEvent, type MeshIdentity, type MeshPublishInput } from "../src/mesh/store.js";
import { MeshArchive, MESH_ARCHIVE_CONFIG } from "../src/mesh/archive.js";
import { MeshLock } from "../src/mesh/mesh-lock.js";
import { KEYED_GROUP_MAX_ADMIT_MS, KEYED_GROUP_MAX_EVENTS } from "../src/mesh/event-log.js";
import { FabricIdempotencyKeyReusedError } from "../src/mesh/control-idempotency.js";
import { sqliteHoldsPath, type SqliteHoldLine } from "../src/mesh/sqlite-holds.js";

// Keyed group commit: keyed archived publishes of one store that queue behind `.lock` commit in one
// hold, stage by stage, and share each directory barrier and the live barrier. Each event keeps its
// own sequence, files, file barriers and error; a fresh retry of any key stays exactly once.
// How many queued publishes one hold admits depends on the host: admission stops after
// KEYED_GROUP_MAX_ADMIT_MS, so a loaded host splits a group. These tests assert each event and each
// hold, whatever the grouping, and never that a group fitted in one hold.
const roots: string[] = [];
const from: MeshIdentity = { id: "session:group", name: "group", kind: "main" };
const linux = process.platform === "linux";

// Independent qualification (ext4/XFS with one mnt_id): only there is the shard preparation eligible.
const prefixCapable = (directory: string): boolean => {
  if (!linux) return false;
  const fd = fs.openSync(directory, fs.constants.O_RDONLY);
  try {
    const kind = fs.statfsSync(`/proc/self/fd/${fd}`, { bigint: true }).type;
    return (kind === 0xef53n || kind === 0x58465342n) &&
      [...fs.readFileSync(`/proc/self/fdinfo/${fd}`, "utf8").matchAll(/^mnt_id:\s*(\d+)\s*$/gm)].length === 1;
  } catch { return false; } finally { fs.closeSync(fd); }
};
const capable = prefixCapable(os.tmpdir());

const setup = async (options: ConstructorParameters<typeof MeshStore>[3] = {}) => {
  const base = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "keyed-group-"))); roots.push(base);
  // The live hub's layout: mesh root and archive are siblings below one common directory.
  const root = path.join(base, "mesh"), archiveDir = path.join(base, "archive");
  fs.mkdirSync(root, { mode: 0o700 }); fs.mkdirSync(archiveDir, { mode: 0o700 });
  fs.writeFileSync(path.join(root, MESH_ARCHIVE_CONFIG), JSON.stringify({ version: 1, dir: archiveDir }));
  const store = new MeshStore(root, 64 * 1024, 500, { lockTimeoutMs: 20_000, ...options });
  const seed = await store.publish({ topic: "mesh.group", from, text: "seed" });
  // Warm and settled: HEAD, shard 0 and the topic segment exist; directory ctimes are old (CTIME_SETTLED_NS).
  await new Promise(resolve => setTimeout(resolve, 250));
  return { base, root, archiveDir, store, seed };
};
const receiptPath = (root: string, key: string, suffix = ".json") =>
  path.join(root, "event-receipts", createHash("sha256").update(key).digest("hex") + suffix);
const live = (root: string): MeshEvent[] =>
  fs.readFileSync(path.join(root, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line) as MeshEvent);
type Settled = { event: MeshEvent } | { error: unknown };
const settle = (promise: Promise<MeshEvent>): Promise<Settled> => promise.then(event => ({ event }), (error: unknown) => ({ error }));
/** Start every publish while another holder keeps `.lock`, so all of them queue behind it, then release.
 * Outcomes are taken at once: a publish may fail before the release (its off-lock preparation). */
const queuedBehindLock = async (root: string, start: () => Array<Promise<MeshEvent>>, onRelease?: () => void): Promise<Settled[]> => {
  let started: Array<Promise<Settled>> = [];
  await new MeshLock(root, { lockTimeoutMs: 20_000 }, () => undefined).withLockAcrossAwait(async () => {
    started = start().map(settle);
    await new Promise(resolve => setTimeout(resolve, 100));
    onRelease?.();
  });
  return Promise.all(started);
};
const eventOf = (settled: Settled): MeshEvent => {
  if ("error" in settled) throw settled.error;
  return settled.event;
};
/** A publish's outcome, comparable in one assertion: the event's identity, or the error's code and message. */
const outcome = (settled: Settled) => "error" in settled
  ? { code: (settled.error as { code?: string })?.code, message: String((settled.error as Error)?.message ?? settled.error) }
  : { id: settled.event.id, sequence: settled.event.sequence };
const identity = (event: MeshEvent) => ({ id: event.id, sequence: event.sequence });

type BarrierCall = { path: string; op: string; hold: string; directory: boolean; at: number };
/** Every fsync/fdatasync under `.lock`, by path and by hold (the lock owner's token), with the wall
 * time it began. A hold's acquisition time is its owner record's mtime: the record is written when
 * `.lock` is taken, before the hold's work starts. `inject` may throw to fail a recorded call. */
const spyBarriers = (root: string, inject?: (call: BarrierCall) => void) => {
  // `free`: the calls made while nobody held `.lock` (hold ""), never injected.
  const calls: BarrierCall[] = [], free: BarrierCall[] = [], acquired = new Map<string, number>();
  let armed = false;
  const owner = path.join(root, ".lock", "owner");
  for (const op of ["fsyncSync", "fdatasyncSync"] as const) {
    const original = fs[op].bind(fs);
    vi.spyOn(fs, op).mockImplementation((fd: number) => {
      if (armed) {
        let hold = "", target = "";
        try { hold = fs.readFileSync(owner, "utf8").split("\n")[0] ?? ""; } catch { /* not held */ }
        try { target = fs.readlinkSync(`/proc/self/fd/${fd}`); } catch { /* unknown */ }
        const call = { path: target, op, hold, directory: fs.fstatSync(fd).isDirectory(), at: Date.now() };
        if (hold) {
          if (!acquired.has(hold)) acquired.set(hold, fs.statSync(owner).mtimeMs);
          calls.push(call);
          inject?.(call);
        } else free.push(call);
      }
      original(fd);
    });
  }
  return { calls, free, acquired, arm: () => { armed = true; }, disarm: () => { armed = false; } };
};

// Wall clock against an mtime: room for clock slew only (a coarse mtime errs early, never late).
const CLOCK_SLACK_MS = 10;
type Hold = { hold: string; calls: BarrierCall[]; sequences: number[]; admittedAfterMs: number };
/** The group holds in order. A hold admits its members first, each writing a negative anchor temp file
 * named by its sequence in the shard, then pays one shard barrier: the anchors before that barrier are
 * the hold's members, and the barrier begins once admission has stopped. */
const holdsOf = (barriers: ReturnType<typeof spyBarriers>, shard: string): Hold[] =>
  [...new Set(barriers.calls.map(call => call.hold))].map(hold => {
    const calls = barriers.calls.filter(call => call.hold === hold);
    const barrier = calls.findIndex(call => call.directory && call.path === shard);
    expect(barrier).toBeGreaterThan(0);
    const sequences = calls.slice(0, barrier).flatMap(call => {
      const anchor = /^(\d+)\.json\..*\.tmp$/.exec(path.basename(call.path));
      return !call.directory && path.dirname(call.path) === shard && anchor ? [Number(anchor[1])] : [];
    });
    return { hold, calls, sequences, admittedAfterMs: calls[barrier]!.at - barriers.acquired.get(hold)! };
  });
/** The fairness cap, whatever the host's speed: a hold admits 1..KEYED_GROUP_MAX_EVENTS members, and
 * one that stopped short while a publish was still queued (the holds before index `queued`: by default
 * every hold but the last, when all were queued before the first and none retries) stopped only after
 * KEYED_GROUP_MAX_ADMIT_MS of admission. */
const expectCap = (holds: Hold[], queued = holds.length - 1): void => {
  for (const [index, hold] of holds.entries()) {
    expect(hold.sequences.length).toBeGreaterThanOrEqual(1);
    expect(hold.sequences.length).toBeLessThanOrEqual(KEYED_GROUP_MAX_EVENTS);
    if (hold.sequences.length < KEYED_GROUP_MAX_EVENTS && index < queued) {
      expect(hold.admittedAfterMs).toBeGreaterThanOrEqual(KEYED_GROUP_MAX_ADMIT_MS - CLOCK_SLACK_MS);
    }
  }
};

afterEach(() => {
  vi.restoreAllMocks();
  delete process.env.PI_FABRIC_KEYED_GROUP_COMMIT;
  // Every deletion is a freshly allocated private directory owned by this test.
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

describe.skipIf(!linux)("keyed group commit", () => {
  it.each([1, 2, 8])("%i queued keyed publishes commit once each, in order, sharing each hold's directory and live barriers", async k => {
    const { root, archiveDir, store, seed } = await setup();
    const barriers = spyBarriers(root);
    const packets = Array.from({ length: k }, (_, index) => ({ topic: "mesh.group", from, dedupeKey: `group-${k}-${index}`, text: `event ${index}` }));
    const settled = await queuedBehindLock(root, () => packets.map(packet => store.publish(packet)), barriers.arm);
    const events = settled.map(eventOf);
    // FIFO: consecutive sequences in call order, right after the seed.
    expect(events.map(event => event.sequence)).toEqual(packets.map((_, index) => seed.sequence + 1 + index));
    expect(live(root)).toEqual([seed, ...events]);
    const archive = new MeshArchive(archiveDir, root);
    for (const [index, event] of events.entries()) {
      expect(event.dedupeKey).toBe(packets[index]!.dedupeKey);
      expect(archive.lookup(event.sequence)).toEqual(event);
      expect(JSON.parse(fs.readFileSync(receiptPath(root, event.dedupeKey!), "utf8"))).toEqual(event);
      expect(fs.existsSync(receiptPath(root, event.dedupeKey!, ".pending.json"))).toBe(false);
    }
    expect(archive.pending()).toBeUndefined();
    // Holds in order (one, unless admission ran past its cap), each a FIFO run of the queued events.
    const shard = path.join(archiveDir, "sequence-index", "0"), receipts = path.join(root, "event-receipts");
    const holds = holdsOf(barriers, shard);
    expectCap(holds);
    expect(holds.flatMap(hold => hold.sequences)).toEqual(events.map(event => event.sequence));
    for (const [index, hold] of holds.entries()) {
      const m = hold.sequences.length;
      const count = (predicate: (call: BarrierCall) => boolean) => hold.calls.filter(predicate).length;
      // Per event: its own file barriers (anchor, intent, address, receipt temp files) and segment fdatasync.
      expect(count(call => !call.directory && call.path.endsWith(".tmp"))).toBe(4 * m);
      expect(count(call => call.op === "fdatasyncSync" && call.path.endsWith(".jsonl"))).toBe(m);
      // Shared: one anchor shard barrier (+ each event's own address barrier), three `event-receipts`
      // barriers (intents, receipts, unlinks) and one live-log barrier for the whole hold.
      expect(count(call => call.directory && call.path === shard)).toBe(1 + m);
      expect(count(call => call.directory && call.path === receipts)).toBe(3);
      expect(count(call => !call.directory && call.path === path.join(root, "events.jsonl"))).toBe(1);
      if (capable && index === 0) {
        // Warm, settled, prepared: nothing else under the lock but the live namespace (mesh root): 6m + 6.
        // Only the first hold is known settled: a later one starts right after it changed these directories.
        expect(count(call => call.directory && call.path === root)).toBe(1);
        expect(hold.calls.length).toBe(6 * m + 6);
      }
    }
    // Retries stay exactly once.
    for (const [index, packet] of packets.entries()) expect(await store.publish({ ...packet, text: "again" })).toEqual(events[index]);
    store.closeState();
  }, 30_000);

  it("attributes a slow group's archive and shared directory barriers, writing metrics after release", async () => {
    const { root, archiveDir, store, seed } = await setup();
    const metrics = sqliteHoldsPath(root);
    const rows = (): SqliteHoldLine[] => fs.existsSync(metrics)
      ? fs.readFileSync(metrics, "utf8").trim().split("\n").filter(Boolean).map(line => JSON.parse(line) as SqliteHoldLine)
      : [];
    vi.stubEnv("PI_FABRIC_SQLITE_HOLD_MS", "0.000001");
    try {
      const fast = await store.publish({ topic: "mesh.group", from, dedupeKey: "fast-group-phase" });
      expect(rows().filter(row => row.tag === "keyed-group-commit")).toHaveLength(0);
      const shard = path.join(archiveDir, "sequence-index", "0");
      const sleep = new Int32Array(new SharedArrayBuffer(4));
      let shardStalls = 0, archiveStalls = 0;
      const barriers = spyBarriers(root, call => {
        if (call.directory && call.path === shard && !shardStalls) {
          shardStalls++;
          Atomics.wait(sleep, 0, 0, 1100);
        }
        if (call.op === "fdatasyncSync" && call.path.startsWith(archiveDir + path.sep) && !archiveStalls) {
          archiveStalls++;
          Atomics.wait(sleep, 0, 0, 1100);
        }
      });
      const heldDuringMetrics: boolean[] = [];
      const write = fs.writeSync.bind(fs);
      vi.spyOn(fs, "writeSync").mockImplementation((...args: unknown[]) => {
        if (Buffer.isBuffer(args[1]) && args[1].includes('"tag":"keyed-group-commit"')) {
          heldDuringMetrics.push(fs.existsSync(path.join(root, ".lock")));
        }
        return Reflect.apply(write, fs, args) as number;
      });
      const packets = [0, 1].map(i => ({ topic: "mesh.group", from, dedupeKey: `slow-group-phase-${i}` }));
      const events = (await queuedBehindLock(root, () => packets.map(packet => store.publish(packet)), barriers.arm)).map(eventOf);
      expect(live(root)).toEqual([seed, fast, ...events]);
      expect([shardStalls, archiveStalls]).toEqual([1, 1]);
      expect(heldDuringMetrics).toEqual([false]);
      const grouped = rows().filter(row => row.tag === "keyed-group-commit");
      expect(grouped).toHaveLength(1);
      expect(grouped[0]).toMatchObject({ outcome: "close", commitMs: 0, rollbackMs: 0 });
      expect(grouped[0]!.holdMs).toBeGreaterThanOrEqual(2200);
      const phases = new Map(grouped[0]!.phases.map(phase => [phase.tag, phase]));
      for (const tag of ["group-anchor-dir-sync", "archive-segment-sync"]) {
        expect(phases.get(`app:${tag}`)?.totalMs).toBeGreaterThanOrEqual(1100);
      }
      for (const tag of ["group-intent-dir-sync", "group-live-sync", "group-receipt-dir-sync", "group-unlink-dir-sync"]) {
        expect(phases.get(`app:${tag}`)?.count).toBe(1);
      }
      expect(JSON.stringify(grouped)).not.toMatch(/slow-group-phase|fast-group-phase/);
    } finally {
      vi.unstubAllEnvs();
      store.closeState();
    }
  }, 15_000);

  it("isolates per-event errors: refused, oversized, aborted and conflicting events fail alone", async () => {
    const { root, archiveDir, store, seed } = await setup();
    const prior = await store.publish({ topic: "mesh.group", from, dedupeKey: "fingerprinted", dedupeFingerprint: "a".repeat(64), text: "prior" });
    const aborted = new AbortController();
    const packets: MeshPublishInput[] = [
      { topic: "mesh.group", from, dedupeKey: "good-1", text: "good 1" },
      { topic: "mesh.group", from, dedupeKey: "refused", text: "refused", admit: () => { throw new Error("refused by admission"); } },
      { topic: "mesh.group", from, dedupeKey: "oversized", text: "x".repeat(70 * 1024) },
      { topic: "mesh.group", from, dedupeKey: "aborted", text: "aborted", signal: aborted.signal },
      { topic: "mesh.group", from, dedupeKey: "fingerprinted", dedupeFingerprint: "b".repeat(64), text: "conflict" },
      { topic: "mesh.group", from, dedupeKey: "good-1", text: "same key, queued in the same hold" },
      { topic: "mesh.group", from, dedupeKey: "good-2", text: "good 2" },
    ];
    const settled = await queuedBehindLock(root, () => packets.map(packet => store.publish(packet)), () => aborted.abort());
    const good1 = eventOf(settled[0]!);
    expect(good1.sequence).toBe(prior.sequence + 1);
    expect((settled[1] as { error: Error }).error.message).toBe("refused by admission");
    expect(String((settled[2] as { error: Error }).error.message)).toMatch(/exceeds/);
    expect((settled[3] as { error: Error }).error.name).toBe("AbortError");
    expect((settled[4] as { error: Error }).error).toBeInstanceOf(FabricIdempotencyKeyReusedError);
    // The same key commits once: the later publish sees the first one's receipt.
    expect(eventOf(settled[5]!)).toEqual(good1);
    // Refusals before reservation leave no gap: the next good event takes the next sequence.
    const good2 = eventOf(settled[6]!);
    expect(good2.sequence).toBe(good1.sequence + 1);
    expect(live(root)).toEqual([seed, prior, good1, good2]);
    for (const key of ["refused", "oversized", "aborted"]) {
      expect(fs.existsSync(receiptPath(root, key))).toBe(false);
      expect(fs.existsSync(receiptPath(root, key, ".pending.json"))).toBe(false);
    }
    expect(new MeshArchive(archiveDir, root).lookup(good2.sequence)).toEqual(good2);
    store.closeState();
  }, 30_000);

  it("a failed shared barrier fails the members that owed it; each fresh retry is exactly once", async () => {
    const { root, archiveDir, store, seed } = await setup();
    const receipts = path.join(root, "event-receipts"), shard = path.join(archiveDir, "sequence-index", "0");
    let failed: string | undefined;
    const barriers = spyBarriers(root, call => {
      // The first hold's shared `event-receipts` barrier after its intents (the crash fence), once.
      if (!failed && call.directory && call.path === receipts && fs.readdirSync(receipts).some(name => name.endsWith(".pending.json"))) {
        failed = call.hold;
        throw Object.assign(new Error("EIO: injected intent barrier failure"), { code: "EIO" });
      }
    });
    const packets = [0, 1, 2].map(index => ({ topic: "mesh.group", from, dedupeKey: `barrier-${index}`, text: `event ${index}` }));
    const settled = await queuedBehindLock(root, () => packets.map(packet => store.publish(packet)), barriers.arm);
    const holds = holdsOf(barriers, shard);
    expectCap(holds);
    expect(failed).toBe(holds[0]!.hold);
    // Every member of that hold owed the barrier and fails; any member a later hold admitted commits.
    const owed = holds[0]!.sequences.length;
    expect(holds[0]!.sequences).toEqual(packets.slice(0, owed).map((_, index) => seed.sequence + 1 + index));
    for (const result of settled.slice(0, owed)) expect((result as { error: { code: string } }).error.code).toBe("EIO");
    const later = settled.slice(owed).map(eventOf);
    expect(later.map(event => event.sequence)).toEqual(later.map((_, index) => seed.sequence + owed + 1 + index));
    // Nothing of the failed hold was appended; each intent was left as a single publish leaves it here.
    expect(live(root)).toEqual([seed, ...later]);
    vi.restoreAllMocks();
    const restarted = new MeshStore(root, 64 * 1024, 500);
    const retried = [];
    for (const packet of packets) retried.push(await restarted.publish(packet));
    expect(retried.slice(owed)).toEqual(later);
    expect(live(root)).toEqual([seed, ...later, ...retried.slice(0, owed)]);
    const archive = new MeshArchive(archiveDir, root);
    for (const event of retried) {
      expect(archive.lookup(event.sequence)).toEqual(event);
      expect(fs.existsSync(receiptPath(root, event.dedupeKey!, ".pending.json"))).toBe(false);
    }
    // The abandoned reservations stay gaps that never resolve.
    for (let sequence = seed.sequence + 1; sequence <= seed.sequence + owed; sequence++) expect(archive.lookup(sequence)).toBeUndefined();
    store.closeState(); restarted.closeState();
  }, 30_000);

  it("a member that fails in the archive stage fails alone; the members after it retry and commit", async () => {
    const { root, archiveDir, store, seed } = await setup();
    const shard = path.join(archiveDir, "sequence-index", "0");
    let datasyncs = 0, failed: string | undefined;
    const barriers = spyBarriers(root, call => {
      // The second member's segment fdatasync fails (begin cuts its line back and throws).
      if (call.op === "fdatasyncSync" && call.path.endsWith(".jsonl") && ++datasyncs === 2) {
        failed = call.hold;
        throw Object.assign(new Error("EIO: injected segment failure"), { code: "EIO" });
      }
    });
    const packets = [0, 1, 2].map(index => ({ topic: "mesh.group", from, dedupeKey: `archive-${index}`, text: `event ${index}` }));
    const settled = await queuedBehindLock(root, () => packets.map(packet => store.publish(packet)), barriers.arm);
    const first = eventOf(settled[0]!);
    expect((settled[1] as { error: { code: string } }).error.code).toBe("EIO");
    const third = eventOf(settled[2]!);
    expect(first.sequence).toBe(seed.sequence + 1);
    const holds = holdsOf(barriers, shard);
    // The third publish was queued until a hold first admitted it, at sequence seed + 3 either way.
    expectCap(holds, holds.findIndex(hold => hold.sequences.includes(seed.sequence + 3)));
    const failing = holds.find(hold => hold.hold === failed)!;
    expect(failing.sequences).toContain(seed.sequence + 2);
    if (failing.sequences.includes(seed.sequence + 3)) {
      // The third shared the failed member's hold: it settled its own unappended reservation and
      // committed again in a later hold, after the failed one's gap.
      expect(third.sequence).toBeGreaterThan(seed.sequence + 3);
    } else {
      // A later hold admitted the third: it commits there, right after the failed member's gap.
      expect(third.sequence).toBe(seed.sequence + 3);
    }
    expect(live(root)).toEqual([seed, first, third]);
    const archive = new MeshArchive(archiveDir, root);
    for (let sequence = seed.sequence + 2; sequence < third.sequence; sequence++) expect(archive.lookup(sequence)).toBeUndefined();
    expect(archive.lookup(third.sequence)).toEqual(third);
    expect(archive.pending()).toBeUndefined();
    vi.restoreAllMocks();
    // The failed member's own retry is exactly once.
    const retried = await store.publish(packets[1]!);
    expect(retried.sequence).toBe(third.sequence + 1);
    expect(await store.publish(packets[1]!)).toEqual(retried);
    expect(live(root)).toEqual([seed, first, third, retried]);
    for (const key of packets.map(packet => packet.dedupeKey)) expect(fs.existsSync(receiptPath(root, key, ".pending.json"))).toBe(false);
    store.closeState();
  }, 30_000);

  it("caps a hold at KEYED_GROUP_MAX_EVENTS in FIFO order", async () => {
    const { root, archiveDir, store, seed } = await setup();
    const barriers = spyBarriers(root);
    const total = 2 * KEYED_GROUP_MAX_EVENTS + 1;
    const packets = Array.from({ length: total }, (_, index) => ({ topic: "mesh.group", from, dedupeKey: `cap-${index}`, text: `event ${index}` }));
    const events = (await queuedBehindLock(root, () => packets.map(packet => store.publish(packet)), barriers.arm)).map(eventOf);
    expect(events.map(event => event.sequence)).toEqual(packets.map((_, index) => seed.sequence + 1 + index));
    expect(live(root)).toEqual([seed, ...events]);
    // Holds in order, each at most the cap and a FIFO run of the queue: 8, 8, 1 when admission is fast;
    // a hold stops short of 8 only once admission has run KEYED_GROUP_MAX_ADMIT_MS.
    const holds = holdsOf(barriers, path.join(archiveDir, "sequence-index", "0"));
    expectCap(holds);
    expect(holds.length).toBeGreaterThanOrEqual(Math.ceil(total / KEYED_GROUP_MAX_EVENTS));
    expect(holds.flatMap(hold => hold.sequences)).toEqual(events.map(event => event.sequence));
    for (const hold of holds) {
      // One live-log barrier per hold, one segment fdatasync per member.
      expect(hold.calls.filter(call => !call.directory && call.path === path.join(root, "events.jsonl")).length).toBe(1);
      expect(hold.calls.filter(call => call.op === "fdatasyncSync").length).toBe(hold.sequences.length);
    }
    store.closeState();
  }, 30_000);

  it("at receipt capacity, an exact retry queued ahead of a new key keeps its original event, never a duplicate", async () => {
    // The store holds its cap of 32 distinct keys. An exact retry of the oldest key and a new key share a
    // hold: the retry answers from the oldest receipt, then the new key's admission defers
    // and a bounded eviction slice removes that receipt. As a single publish, the retry returns its original
    // event and the new key commits next.
    const cap = 32;
    const { root, archiveDir, store, seed } = await setup({ maxDedupeReceipts: cap });
    const packet = (key: string) => ({ topic: "mesh.group", from, dedupeKey: key, text: key });
    const original = await store.publish(packet("oldest"));
    for (let index = 2; index <= cap; index++) await store.publish(packet(`fill-${index}`));
    const barriers = spyBarriers(root);
    const [replay, fresh] = await queuedBehindLock(root, () => [store.publish(packet("oldest")), store.publish(packet("new"))], barriers.arm);
    barriers.disarm();
    // A caller retries an error. Before the fix the retry failed with ENOENT, and its caller's retry
    // appended the key again under a new sequence.
    const callerRetry = "error" in replay! ? outcome(await settle(store.publish(packet("oldest")))) : undefined;
    expect({ replay: outcome(replay!), callerRetry }).toEqual({ replay: identity(original), callerRetry: undefined });
    const event = eventOf(fresh!);
    expect(event.sequence).toBe(seed.sequence + cap + 1);
    // Every key exactly once, in order; the oldest receipt was evicted, as a single publish evicts it.
    expect(live(root).map(row => row.dedupeKey)).toEqual([undefined, "oldest", ...Array.from({ length: cap - 1 }, (_, index) => `fill-${index + 2}`), "new"]);
    expect(fs.existsSync(receiptPath(root, "oldest"))).toBe(false);
    expect(JSON.parse(fs.readFileSync(receiptPath(root, "new"), "utf8"))).toEqual(event);
    // One hold anchored the new key. The replayed receipt is fsynced exactly once, before its eviction: by the
    // replay after its own release, or, if the eviction slice (a hold of its own, which anchors nothing) came
    // first, under that slice before it removes the receipt and pays the receipt-directory barrier.
    const shard = path.join(archiveDir, "sequence-index", "0");
    const anchoring = new Set(barriers.calls.filter(call => call.directory && call.path === shard).map(call => call.hold));
    const holds = holdsOf({ ...barriers, calls: barriers.calls.filter(call => anchoring.has(call.hold)) }, shard);
    expect(holds.map(hold => hold.sequences)).toEqual([[event.sequence]]);
    const oldest = receiptPath(root, "oldest");
    const confirmed = [...barriers.calls, ...barriers.free].filter(call => call.path === oldest);
    expect(confirmed.map(call => call.op)).toEqual(["fsyncSync"]);
    if (confirmed[0]!.hold) {
      expect(anchoring.has(confirmed[0]!.hold)).toBe(false);
      const slice = barriers.calls.filter(call => call.hold === confirmed[0]!.hold);
      expect(slice.indexOf(confirmed[0]!)).toBeLessThan(slice.findIndex(call => call.directory && call.path === path.dirname(oldest)));
    }
    expect(await store.publish(packet("new"))).toEqual(event);
    store.closeState();
  }, 60_000);

  it("an exact retry whose receipt the same hold's compaction expires keeps its original event", async () => {
    // The hold's later member grows the live log past its cap; the compaction after it expires the
    // receipt the retry answered from. As a single publish, the retry returns its original event.
    const { root, archiveDir, store } = await setup({ maxEventLogBytes: 64 * 1024 + 2, dedupeReceiptTtlMs: 200 });
    const packet = (key: string, text = key) => ({ topic: "mesh.group", from, dedupeKey: key, text });
    const original = await store.publish(packet("expiring"));
    await store.publish({ topic: "mesh.group", from, text: "f".repeat(40_000) });
    await new Promise(resolve => setTimeout(resolve, 300)); // Past the receipt TTL.
    const [replay, grown] = await queuedBehindLock(root, () => [store.publish(packet("expiring")), store.publish(packet("grown", "g".repeat(30_000)))]);
    const callerRetry = "error" in replay! ? outcome(await settle(store.publish(packet("expiring")))) : undefined;
    expect({ replay: outcome(replay!), callerRetry }).toEqual({ replay: identity(original), callerRetry: undefined });
    const event = eventOf(grown!);
    // Compacted, and the expired receipt is gone, as a single publish's compaction removes it.
    expect(fs.statSync(path.join(root, "events.jsonl")).size).toBeLessThan(64 * 1024);
    expect(fs.existsSync(receiptPath(root, "expiring"))).toBe(false);
    const archive = new MeshArchive(archiveDir, root);
    expect(archive.lookup(original.sequence)).toEqual(original);
    expect(archive.lookup(event.sequence)).toEqual(event);
    expect(archive.head()?.sequence).toBe(event.sequence);
    store.closeState();
  }, 30_000);

  it.skipIf(process.getuid?.() === 0)("an unreadable archive does not block a receipt replay; a new key still fails closed", async () => {
    const { root, archiveDir, store, seed } = await setup();
    const packet = (key: string) => ({ topic: "mesh.group", from, dedupeKey: key, text: key });
    const oldest = await store.publish(packet("oldest")), other = await store.publish(packet("other"));
    // Search permission removed from the archive directory: its HEAD.json cannot be read.
    fs.chmodSync(archiveDir, 0o600);
    let outcomes: ReturnType<typeof outcome>[];
    try {
      expect(() => fs.readFileSync(path.join(archiveDir, "HEAD.json"))).toThrow(expect.objectContaining({ code: "EACCES" }));
      // Alone, then queued together in one hold.
      const alone = [await settle(store.publish(packet("oldest"))), await settle(store.publish(packet("new")))];
      const queued = await queuedBehindLock(root, () => ["oldest", "new", "other"].map(key => store.publish(packet(key))));
      outcomes = [...alone, ...queued].map(outcome);
    } finally { fs.chmodSync(archiveDir, 0o700); }
    const refused = { code: "EACCES", message: expect.stringContaining(archiveDir) };
    expect(outcomes).toEqual([identity(oldest), refused, identity(oldest), refused, identity(other)]);
    expect(live(root)).toEqual([seed, oldest, other]);
    expect(fs.existsSync(receiptPath(root, "new"))).toBe(false);
    expect(fs.existsSync(receiptPath(root, "new", ".pending.json"))).toBe(false);
    // Readable again: the new key commits next, exactly once.
    const fresh = await store.publish(packet("new"));
    expect(fresh.sequence).toBe(other.sequence + 1);
    expect(await store.publish(packet("new"))).toEqual(fresh);
    expect(live(root)).toEqual([seed, oldest, other, fresh]);
    store.closeState();
  }, 30_000);

  it.skipIf(!capable)("a failed shard preparation never blocks a receipt replay; a fresh write queued behind it fails closed", async () => {
    const { root, archiveDir, store, seed } = await setup();
    const packet = (key: string) => ({ topic: "mesh.group", from, dedupeKey: key, text: key });
    const first = await store.publish(packet("first")), second = await store.publish(packet("second"));
    // EIO on the hold's off-lock fsync of `sequence-index` (the shard's parent): its preparation fails.
    // Each fresh write's own preflight still reads the archive and succeeds.
    const sequenceIndex = path.join(archiveDir, "sequence-index"), fsync = fs.fsyncSync.bind(fs);
    let failing = true, injected = 0;
    vi.spyOn(fs, "fsyncSync").mockImplementation((fd: number) => {
      let target = "";
      try { target = fs.readlinkSync(`/proc/self/fd/${fd}`); } catch { /* unknown */ }
      if (failing && target === sequenceIndex) {
        injected++;
        throw Object.assign(new Error("EIO: injected shard preparation failure"), { code: "EIO" });
      }
      fsync(fd);
    });
    const queued = await queuedBehindLock(root, () => ["first", "fresh", "second"].map(key => store.publish(packet(key))));
    failing = false;
    expect(injected).toBeGreaterThanOrEqual(1);
    expect(queued.map(outcome)).toEqual([identity(first), { code: "EIO", message: expect.stringContaining("injected") }, identity(second)]);
    // Nothing of the fresh write was reserved or written.
    expect(live(root)).toEqual([seed, first, second]);
    expect(fs.existsSync(path.join(sequenceIndex, "0", `${second.sequence + 1}.json`))).toBe(false);
    expect(fs.existsSync(receiptPath(root, "fresh", ".pending.json"))).toBe(false);
    vi.restoreAllMocks();
    const fresh = await store.publish(packet("fresh"));
    expect(fresh.sequence).toBe(second.sequence + 1);
    expect(live(root)).toEqual([seed, first, second, fresh]);
    store.closeState();
  }, 30_000);

  it("fenced publishes, and all publishes with PI_FABRIC_KEYED_GROUP_COMMIT=0, commit alone", async () => {
    const { root, store, seed } = await setup();
    const barriers = spyBarriers(root);
    const fenced = [0, 1, 2].map(index => ({ topic: "mesh.group", from, dedupeKey: `fenced-${index}`, text: `fenced ${index}`,
      fence: <T>(commit: () => T): T => commit() }));
    const first = (await queuedBehindLock(root, () => fenced.map(packet => store.publish(packet)), barriers.arm)).map(eventOf);
    process.env.PI_FABRIC_KEYED_GROUP_COMMIT = "0";
    barriers.disarm(); // Not the off-lock preparations made while the other holder keeps `.lock`.
    const plain = [0, 1, 2].map(index => ({ topic: "mesh.group", from, dedupeKey: `off-${index}`, text: `off ${index}` }));
    const second = (await queuedBehindLock(root, () => plain.map(packet => store.publish(packet)), barriers.arm)).map(eventOf);
    expect(live(root)).toEqual([seed, ...first, ...second]);
    // Six holds, each with its own live-log barrier and its own `event-receipts` barriers.
    const holds = [...new Set(barriers.calls.map(call => call.hold))];
    expect(holds.length).toBe(6);
    for (const hold of holds) {
      expect(barriers.calls.filter(call => call.hold === hold && !call.directory && call.path === path.join(root, "events.jsonl")).length).toBe(1);
      expect(barriers.calls.filter(call => call.hold === hold && call.directory && call.path === path.join(root, "event-receipts")).length).toBe(3);
    }
    store.closeState();
  }, 30_000);
});
