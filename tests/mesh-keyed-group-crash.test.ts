import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { afterAll, afterEach, beforeAll, describe, expect, it, onTestFailed } from "vitest";
import { MeshStore, type MeshEvent, type MeshIdentity } from "../src/mesh/store.js";
import { MeshArchive, MESH_ARCHIVE_CONFIG } from "../src/mesh/archive.js";
import { KEYED_GROUP_MAX_ADMIT_MS } from "../src/mesh/event-log.js";

// Keep reason: data safety. Keyed publishers queue behind a held `.lock` and commit in group holds; the
// child is SIGKILLed at each stage boundary of the first hold, before and after each barrier the group
// shares (anchor shard, intent fence, live log, receipts, unlinks) and inside the per-event archive
// stage. That hold admits all k unless admission runs past KEYED_GROUP_MAX_ADMIT_MS (a loaded host); the
// cut and the expected state follow the members it admitted. A fresh store then retries every key: each
// is exactly once, an event that went live keeps its identity, an abandoned reservation stays a gap.
// Process death keeps the page cache: replay, not power loss.
// Raw evidence: the child writes each case's trace (every boundary it passed, where it died, the hold's
// members) outside the case's disposable fixture directory, in this run's temporary root. Teardown removes
// that root, so a failed case writes a copy into a new directory beside the root (exclusive creates only:
// nothing there is replaced or deleted). PI_FABRIC_KEYED_GROUP_CRASH_EVIDENCE=<directory> keeps every
// case's trace, in a new directory below that one.
const roots: string[] = [];
const keepEvery = process.env.PI_FABRIC_KEYED_GROUP_CRASH_EVIDENCE;
let traces = "", kept: string | undefined;
const keep = (trace: string): void => {
  if (!fs.existsSync(trace)) return;
  if (!kept) {
    const base = keepEvery ? path.resolve(keepEvery) : path.dirname(os.tmpdir());
    fs.mkdirSync(base, { recursive: true });
    kept = fs.mkdtempSync(path.join(base, "keyed-group-crash-traces-"));
  }
  fs.writeFileSync(path.join(kept, path.basename(trace)), fs.readFileSync(trace), { flag: "wx" });
};
const from: MeshIdentity = { id: "session:group-crash", name: "group-crash", kind: "main" };
const fixture = path.resolve("tests/fixtures/mesh-keyed-group-crash.mjs");
const run = async (root: string, packets: object[], cut: string, trace: string) => {
  const child = spawn(process.execPath, [fixture, root, JSON.stringify(packets), cut, trace], { stdio: ["ignore", "ignore", "pipe"] });
  let stderr = "";
  child.stderr.on("data", bytes => { stderr += String(bytes); });
  const closed = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve, reject) => {
    child.once("error", reject); child.once("close", (code, signal) => resolve({ code, signal }));
  });
  const deadline = setTimeout(() => { child.kill("SIGKILL"); }, 25_000);
  try { return { ...await closed, stderr }; } finally { clearTimeout(deadline); }
};
const receipt = (root: string, key: string, suffix = ".json") =>
  path.join(root, "event-receipts", createHash("sha256").update(key).digest("hex") + suffix);
const liveEvents = (root: string): MeshEvent[] =>
  fs.readFileSync(path.join(root, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line) as MeshEvent);

beforeAll(() => { traces = fs.mkdtempSync(path.join(os.tmpdir(), "keyed-group-crash-traces-")); });
afterEach(() => {
  // Every deletion is a freshly allocated private directory owned by this test (never a trace).
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});
afterAll(() => { if (kept) console.warn(`keyed group crash traces kept in ${kept}`); });

const cuts = ["anchor-renamed", "anchor-barrier", "intent-renamed", "intent-barrier", "address-1-renamed", "address-1-barrier",
  "first-live", "last-live", "live-barrier", "receipt-renamed", "receipt-barrier", "unlinked", "unlink-barrier"] as const;
// Raw state the death leaves among the hold's m members, by cut: how many events are live, and which
// group files exist.
const stateAt = (cut: typeof cuts[number], m: number) => {
  const order = cuts.indexOf(cut);
  return {
    live: order >= cuts.indexOf("last-live") ? m : order >= cuts.indexOf("first-live") ? 1 : 0,
    intents: order >= cuts.indexOf("intent-renamed") && order < cuts.indexOf("unlinked") ? m : 0,
    receipts: order >= cuts.indexOf("receipt-renamed") ? m : 0,
  };
};
// Wall clock against an mtime: room for clock slew only (a coarse mtime errs early, never late).
const CLOCK_SLACK_MS = 10;

describe.skipIf(process.platform !== "linux")("keyed group commit: SIGKILL at each stage boundary, fresh retry", () => {
  const cases = [1, 2, 8].flatMap(k => cuts.filter(cut => k > 1 || cut !== "first-live").map(cut => [k, cut] as const));
  it.each(cases)("group of %i, %s", async (k, cut) => {
    const base = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "keyed-group-crash-"))); roots.push(base);
    const root = path.join(base, "mesh"), archiveDir = path.join(base, "archive");
    fs.mkdirSync(root, { mode: 0o700 }); fs.mkdirSync(archiveDir, { mode: 0o700 });
    fs.writeFileSync(path.join(root, MESH_ARCHIVE_CONFIG), JSON.stringify({ version: 1, dir: archiveDir }));
    const seeding = new MeshStore(root, 64 * 1024, 100);
    const seed = await seeding.publish({ topic: "mesh.group", from, text: "seed" });
    seeding.closeState();
    await new Promise(resolve => setTimeout(resolve, 250)); // Warm and settled.
    const packets = Array.from({ length: k }, (_, index) => ({ topic: "mesh.group", from, dedupeKey: `kill-${cut}-${index}`, text: `event ${index}` }));

    const trace = path.join(traces, `group-${k}-${cut}.json`);
    onTestFailed(() => keep(trace));
    const crashed = await run(root, packets, cut, trace);
    expect(crashed, crashed.stderr).toMatchObject({ code: null, signal: "SIGKILL" });
    const record = JSON.parse(fs.readFileSync(trace, "utf8")) as { cut: string; members: number; admittedAfterMs?: number };
    expect(record.cut).toBe(cut);
    // The first hold admitted m of the k queued publishes (k is within the count cap): all of them, unless
    // its admission ran past the time cap.
    const m = record.members;
    expect(m).toBeGreaterThanOrEqual(1);
    expect(m).toBeLessThanOrEqual(k);
    if (m < k) expect(record.admittedAfterMs).toBeGreaterThanOrEqual(KEYED_GROUP_MAX_ADMIT_MS - CLOCK_SLACK_MS);

    // The state the death left, read raw.
    const expected = stateAt(cut, m);
    const before = liveEvents(root);
    expect(before[0]).toEqual(seed);
    expect(before.length - 1).toBe(expected.live);
    const shard = path.join(archiveDir, "sequence-index", "0");
    for (const [index, packet] of packets.entries()) {
      const sequence = seed.sequence + 1 + index;
      if (index >= m) {
        // Still queued for a later hold: nothing reserved, written or renamed.
        expect(fs.existsSync(path.join(shard, `${sequence}.json`))).toBe(false);
        expect(fs.existsSync(receipt(root, packet.dedupeKey, ".pending.json"))).toBe(false);
        expect(fs.existsSync(receipt(root, packet.dedupeKey))).toBe(false);
        continue;
      }
      const indexed = JSON.parse(fs.readFileSync(path.join(shard, `${sequence}.json`), "utf8"));
      // A negative anchor before any intent; an address only after the archive line is synced.
      if (index >= expected.live && !(cut.startsWith("address-1") && index === 0)) expect(indexed).toEqual({ sequence, absent: true });
      else expect(indexed).toMatchObject({ sequence, committed: false });
      expect(fs.existsSync(receipt(root, packet.dedupeKey, ".pending.json"))).toBe(expected.intents > 0);
      expect(fs.existsSync(receipt(root, packet.dedupeKey))).toBe(expected.receipts > 0);
    }
    // What a retry must keep: every event that went live, and an archived line whose address is durable.
    const kept = new Map(before.slice(1).map(event => [event.dedupeKey!, event]));
    const archived = new MeshArchive(archiveDir, root).lookupEntry(seed.sequence + 1);
    if (archived && !kept.has(archived.event.dedupeKey!)) kept.set(archived.event.dedupeKey!, archived.event);

    // Fresh process state: a new store retries every key, exactly once.
    const restarted = new MeshStore(root, 64 * 1024, 100);
    const accepted: MeshEvent[] = [];
    for (const packet of packets) accepted.push(await restarted.publish(packet));
    const other = await restarted.publish({ topic: "mesh.group", from, dedupeKey: `after-${cut}`, text: "next" });
    for (const [index, packet] of packets.entries()) {
      expect(await restarted.publish({ ...packet, text: "retry again" })).toEqual(accepted[index]);
      // An event that went live (or whose synced line has a durable address) keeps its identity; any
      // other was never published and takes a new sequence.
      const original = kept.get(packet.dedupeKey);
      if (original) expect(accepted[index]).toEqual(original);
      else expect(accepted[index]!.sequence).toBeGreaterThan(seed.sequence + m);
    }
    const events = liveEvents(root);
    for (const packet of packets) expect(events.filter(event => event.dedupeKey === packet.dedupeKey)).toHaveLength(1);
    expect(events.map(event => event.sequence)).toEqual([...new Set(events.map(event => event.sequence))].sort((a, b) => a - b));
    expect(events).toEqual([seed, ...[...accepted, other].sort((a, b) => a.sequence - b.sequence)]);
    const archive = new MeshArchive(archiveDir, root);
    for (const event of [...accepted, other]) {
      expect(archive.lookup(event.sequence)).toEqual(event);
      expect(JSON.parse(fs.readFileSync(receipt(root, event.dedupeKey!), "utf8"))).toEqual(event);
      expect(fs.existsSync(receipt(root, event.dedupeKey!, ".pending.json"))).toBe(false);
    }
    // Abandoned reservations never resolve.
    for (let sequence = seed.sequence + 1; sequence <= seed.sequence + m; sequence++) {
      if (!events.some(event => event.sequence === sequence)) expect(archive.lookup(sequence)).toBeUndefined();
    }
    expect(archive.pending()).toBeUndefined();
    expect(other.sequence).toBe(Math.max(...events.map(event => event.sequence)));
    restarted.closeState();
    if (keepEvery) keep(trace);
  }, 40_000);
});
