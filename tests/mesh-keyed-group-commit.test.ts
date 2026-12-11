import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";
import { afterEach, describe, expect, it, vi } from "vitest";
import { MeshStore, type MeshEvent, type MeshIdentity, type MeshPublishInput } from "../src/mesh/store.js";
import { MeshArchive, MESH_ARCHIVE_CONFIG } from "../src/mesh/archive.js";
import { MeshLock } from "../src/mesh/mesh-lock.js";
import { KEYED_GROUP_MAX_EVENTS } from "../src/mesh/event-log.js";
import { FabricIdempotencyKeyReusedError } from "../src/mesh/control-idempotency.js";

// Keyed group commit: keyed archived publishes of one store that queue behind `.lock` commit in one
// hold, stage by stage, and share each directory barrier and the live barrier. Each event keeps its
// own sequence, files, file barriers and error; a fresh retry of any key stays exactly once.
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
/** Start every publish while another holder keeps `.lock`, so all of them queue behind it, then release. */
const queuedBehindLock = async (root: string, start: () => Array<Promise<MeshEvent>>, onRelease?: () => void): Promise<Settled[]> => {
  let started: Array<Promise<MeshEvent>> = [];
  await new MeshLock(root, { lockTimeoutMs: 20_000 }, () => undefined).withLockAcrossAwait(async () => {
    started = start();
    await new Promise(resolve => setTimeout(resolve, 100));
    onRelease?.();
  });
  return Promise.all(started.map(promise => promise.then(event => ({ event }), (error: unknown) => ({ error }))));
};
const eventOf = (settled: Settled): MeshEvent => {
  if ("error" in settled) throw settled.error;
  return settled.event;
};

/** Every fsync/fdatasync under `.lock`, by path and by hold (the lock owner's token). */
const spyBarriers = (root: string) => {
  const calls: Array<{ path: string; op: string; hold: string; directory: boolean }> = [];
  let armed = false;
  const owner = path.join(root, ".lock", "owner");
  for (const op of ["fsyncSync", "fdatasyncSync"] as const) {
    const original = fs[op].bind(fs);
    vi.spyOn(fs, op).mockImplementation((fd: number) => {
      if (armed) {
        let hold = "";
        try { hold = fs.readFileSync(owner, "utf8").split("\n")[0] ?? ""; } catch { /* not held */ }
        if (hold) {
          let target = "";
          try { target = fs.readlinkSync(`/proc/self/fd/${fd}`); } catch { /* unknown */ }
          calls.push({ path: target, op, hold, directory: fs.fstatSync(fd).isDirectory() });
        }
      }
      original(fd);
    });
  }
  return { calls, arm: () => { armed = true; }, disarm: () => { armed = false; } };
};

afterEach(() => {
  vi.restoreAllMocks();
  delete process.env.PI_FABRIC_KEYED_GROUP_COMMIT;
  // Every deletion is a freshly allocated private directory owned by this test.
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

describe.skipIf(!linux)("keyed group commit", () => {
  it.each([1, 2, 8])("%i queued keyed publishes share one hold and its directory and live barriers", async k => {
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
    // One hold for the group.
    expect(new Set(barriers.calls.map(call => call.hold)).size).toBe(1);
    const count = (predicate: (call: typeof barriers.calls[number]) => boolean) => barriers.calls.filter(predicate).length;
    const shard = path.join(archiveDir, "sequence-index", "0"), receipts = path.join(root, "event-receipts");
    // Per event: its own file barriers (anchor, intent, address, receipt temp files) and segment fdatasync.
    expect(count(call => !call.directory && call.path.endsWith(".tmp"))).toBe(4 * k);
    expect(count(call => call.op === "fdatasyncSync" && call.path.endsWith(".jsonl"))).toBe(k);
    // Shared: one anchor shard barrier (+ each event's own address barrier), three `event-receipts`
    // barriers (intents, receipts, unlinks) and one live-log barrier for the whole group.
    expect(count(call => call.directory && call.path === shard)).toBe(1 + k);
    expect(count(call => call.directory && call.path === receipts)).toBe(3);
    expect(count(call => !call.directory && call.path === path.join(root, "events.jsonl"))).toBe(1);
    if (capable) {
      // Warm, settled, prepared: nothing else under the lock but the live namespace (mesh root): 6k + 6.
      expect(count(call => call.directory && call.path === root)).toBe(1);
      expect(barriers.calls.length).toBe(6 * k + 6);
    }
    // Retries stay exactly once.
    for (const [index, packet] of packets.entries()) expect(await store.publish({ ...packet, text: "again" })).toEqual(events[index]);
    store.closeState();
  }, 30_000);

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
    const receipts = path.join(root, "event-receipts");
    const original = fs.fsyncSync.bind(fs);
    let failed = false;
    vi.spyOn(fs, "fsyncSync").mockImplementation((fd: number) => {
      // The intents' shared `event-receipts` barrier (the crash fence), once.
      if (!failed && fs.existsSync(path.join(root, ".lock", "owner")) && fs.fstatSync(fd).isDirectory() &&
          fs.readlinkSync(`/proc/self/fd/${fd}`) === receipts && fs.readdirSync(receipts).some(name => name.endsWith(".pending.json"))) {
        failed = true;
        throw Object.assign(new Error("EIO: injected intent barrier failure"), { code: "EIO" });
      }
      original(fd);
    });
    const packets = [0, 1, 2].map(index => ({ topic: "mesh.group", from, dedupeKey: `barrier-${index}`, text: `event ${index}` }));
    const settled = await queuedBehindLock(root, () => packets.map(packet => store.publish(packet)));
    expect(failed).toBe(true);
    for (const result of settled) expect((result as { error: { code: string } }).error.code).toBe("EIO");
    // Nothing was appended; each intent was left as a single publish leaves it at this point.
    expect(live(root)).toEqual([seed]);
    vi.restoreAllMocks();
    const restarted = new MeshStore(root, 64 * 1024, 500);
    const retried = [];
    for (const packet of packets) retried.push(await restarted.publish(packet));
    expect(live(root)).toEqual([seed, ...retried]);
    const archive = new MeshArchive(archiveDir, root);
    for (const event of retried) {
      expect(archive.lookup(event.sequence)).toEqual(event);
      expect(fs.existsSync(receiptPath(root, event.dedupeKey!, ".pending.json"))).toBe(false);
    }
    // The abandoned reservations stay gaps that never resolve.
    for (let sequence = seed.sequence + 1; sequence < retried[0]!.sequence; sequence++) expect(archive.lookup(sequence)).toBeUndefined();
    store.closeState(); restarted.closeState();
  }, 30_000);

  it("a member that fails in the archive stage fails alone; the members after it retry and commit", async () => {
    const { root, archiveDir, store, seed } = await setup();
    const original = fs.fdatasyncSync.bind(fs);
    let datasyncs = 0;
    vi.spyOn(fs, "fdatasyncSync").mockImplementation((fd: number) => {
      // The second member's segment fdatasync fails (begin cuts its line back and throws).
      if (fs.readlinkSync(`/proc/self/fd/${fd}`).endsWith(".jsonl") && fs.existsSync(path.join(root, ".lock", "owner")) && ++datasyncs === 2) {
        throw Object.assign(new Error("EIO: injected segment failure"), { code: "EIO" });
      }
      original(fd);
    });
    const packets = [0, 1, 2].map(index => ({ topic: "mesh.group", from, dedupeKey: `archive-${index}`, text: `event ${index}` }));
    const settled = await queuedBehindLock(root, () => packets.map(packet => store.publish(packet)));
    const first = eventOf(settled[0]!);
    expect((settled[1] as { error: { code: string } }).error.code).toBe("EIO");
    const third = eventOf(settled[2]!);
    expect(first.sequence).toBe(seed.sequence + 1);
    // The third settled its own unappended reservation and committed again, after the failed one's gap.
    expect(third.sequence).toBeGreaterThan(seed.sequence + 3);
    expect(live(root)).toEqual([seed, first, third]);
    const archive = new MeshArchive(archiveDir, root);
    expect(archive.lookup(seed.sequence + 2)).toBeUndefined();
    expect(archive.lookup(seed.sequence + 3)).toBeUndefined();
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
    const { root, store, seed } = await setup();
    const barriers = spyBarriers(root);
    const total = 2 * KEYED_GROUP_MAX_EVENTS + 1;
    const packets = Array.from({ length: total }, (_, index) => ({ topic: "mesh.group", from, dedupeKey: `cap-${index}`, text: `event ${index}` }));
    const events = (await queuedBehindLock(root, () => packets.map(packet => store.publish(packet)), barriers.arm)).map(eventOf);
    expect(events.map(event => event.sequence)).toEqual(packets.map((_, index) => seed.sequence + 1 + index));
    // Holds in order: 8, 8, 1 events (one live-log barrier each).
    const liveSyncs = barriers.calls.filter(call => !call.directory && call.path === path.join(root, "events.jsonl"));
    expect(liveSyncs.length).toBe(3);
    const holds = [...new Set(barriers.calls.map(call => call.hold))];
    expect(holds.length).toBe(3);
    expect(holds.map(hold => barriers.calls.filter(call => call.hold === hold && call.op === "fdatasyncSync").length))
      .toEqual([KEYED_GROUP_MAX_EVENTS, KEYED_GROUP_MAX_EVENTS, 1]);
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
