import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { afterEach, beforeAll, describe, expect, it } from "vitest";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";
import { MeshArchive, MESH_ARCHIVE_CONFIG } from "../src/mesh/archive.js";
import { createCrashEvidenceDirectory } from "./helpers/crash-evidence.js";

// Keep reason: data safety. A real keyed publisher is SIGKILLed at each point around the archive
// sequence-index barriers whose ancestry a warm publish now pays before `.lock` (the off-lock shard
// preparation, each locked index rename, each fresh shard-leaf barrier, the live append), then a
// fresh store retries the same key. Process death keeps the page cache: replay, not power loss.
const roots: string[] = [];
const from: MeshIdentity = { id: "session:shard-crash", name: "shard-crash", kind: "main" };
const fixture = path.resolve("tests/fixtures/mesh-shard-ancestry-crash.mjs");
// Independent environment qualification (ext4/XFS with one mnt_id): only there is the shard
// preparation eligible, so only there do the off-lock cuts exist.
const prefixCapable = (directory: string): boolean => {
  if (process.platform !== "linux") return false;
  const fd = fs.openSync(directory, fs.constants.O_RDONLY);
  try {
    const kind = fs.statfsSync(`/proc/self/fd/${fd}`, { bigint: true }).type;
    return (kind === 0xef53n || kind === 0x58465342n) &&
      [...fs.readFileSync(`/proc/self/fdinfo/${fd}`, "utf8").matchAll(/^mnt_id:\s*(\d+)\s*$/gm)].length === 1;
  } catch { return false; } finally { fs.closeSync(fd); }
};
const run = async (root: string, packet: object, cut: string, traceFile: string) => {
  const child = spawn(process.execPath, [fixture, root, JSON.stringify(packet), cut, traceFile], { stdio: ["ignore", "ignore", "pipe"] });
  let stderr = "";
  child.stderr.on("data", bytes => { stderr += String(bytes); });
  const closed = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve, reject) => {
    child.once("error", reject); child.once("close", (code, signal) => resolve({ code, signal }));
  });
  const deadline = setTimeout(() => { child.kill("SIGKILL"); }, 20_000);
  try { return { ...await closed, stderr }; } finally { clearTimeout(deadline); }
};
const receipt = (root: string, key: string, suffix = ".json") =>
  path.join(root, "event-receipts", createHash("sha256").update(key).digest("hex") + suffix);
const liveEvents = (root: string) => fs.readFileSync(path.join(root, "events.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));

afterEach(() => {
  // Every deletion is a freshly allocated private directory owned by this test.
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

const capable = prefixCapable(os.tmpdir());
const cuts = ["preparing", "prepared", "rename-1", "leaf-1", "rename-2", "leaf-2", "before-live"] as const;
describe.skipIf(process.platform === "win32")("keyed publish shard ancestry: SIGKILL at each barrier point, fresh retry", () => {
  let traces: string;
  beforeAll(() => {
    traces = createCrashEvidenceDirectory("shard-ancestry", "PI_TEST_SHARD_ANCESTRY_CRASH_EVIDENCE");
  });

  it.each(cuts.filter(cut => capable || !cut.startsWith("prep")))("%s", async cut => {
    const base = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "shard-ancestry-crash-"))); roots.push(base);
    // The live hub's layout: mesh root and archive are siblings below one common directory.
    const root = path.join(base, "mesh"), archiveDir = path.join(base, "archive");
    fs.mkdirSync(root, { mode: 0o700 }); fs.mkdirSync(archiveDir, { mode: 0o700 });
    fs.writeFileSync(path.join(root, MESH_ARCHIVE_CONFIG), JSON.stringify({ version: 1, dir: archiveDir }));
    const seeding = new MeshStore(root, 64 * 1024, 100);
    const seed = await seeding.publish({ topic: "mesh.shard", from, text: "seed" });
    seeding.closeState();
    expect(seed.sequence).toBe(1); // Warm: HEAD, shard 0 and the topic segment exist before the measured publish.
    await new Promise(resolve => setTimeout(resolve, 250)); // Settled directory ctimes (CTIME_SETTLED_NS).
    const leaf = path.join(archiveDir, "sequence-index", "0"), index = path.join(leaf, "2.json");
    const packet = { topic: "mesh.shard", from, dedupeKey: `kill-${cut}`, text: "once" };

    // Keep every attempt, including a test retry at the same cut.
    const traceFile = path.join(fs.mkdtempSync(path.join(traces, `${cut}-`)), "cut.json");
    const crashed = await run(root, packet, cut, traceFile);
    expect(crashed, crashed.stderr).toMatchObject({ code: null, signal: "SIGKILL" });
    const trace = JSON.parse(fs.readFileSync(traceFile, "utf8")) as { cut: string; at: string; common: string; trace: string[] };
    expect(trace.cut).toBe(cut);
    expect(trace.common).toBe(base);

    // The state the death left, read raw.
    expect(liveEvents(root)).toEqual([seed]);
    expect(fs.existsSync(receipt(root, packet.dedupeKey))).toBe(false);
    const intent = fs.existsSync(receipt(root, packet.dedupeKey, ".pending.json"));
    const indexed = fs.existsSync(index) ? JSON.parse(fs.readFileSync(index, "utf8")) : undefined;
    const archive = new MeshArchive(archiveDir, root);
    let archived: ReturnType<MeshArchive["lookupEntry"]>;
    if (cut === "preparing" || cut === "prepared") {
      expect(indexed).toBeUndefined(); expect(intent).toBe(false);
    } else if (cut === "rename-1" || cut === "leaf-1") {
      expect(indexed).toEqual({ sequence: 2, absent: true }); expect(intent).toBe(false); // negative anchor before any intent
    } else {
      expect(indexed).toMatchObject({ sequence: 2, committed: false, file: expect.any(String) });
      expect(intent).toBe(true);
      archived = archive.lookupEntry(2);
      expect(archived).toMatchObject({ committed: false, event: { sequence: 2, dedupeKey: packet.dedupeKey } });
    }
    if (capable) {
      // The eligible warm path really ran: shard parents paid off-lock, only the leaf under the lock.
      const at = (entry: string) => trace.trace.indexOf(entry);
      expect(at(`free-dir:${path.join(archiveDir, "sequence-index")}`)).toBeGreaterThanOrEqual(0);
      if (cut !== "preparing") expect(at(`free-dir:${archiveDir}`)).toBeGreaterThan(at(`free-dir:${path.join(archiveDir, "sequence-index")}`));
      // The common directory (settled) is fsynced once before the lock: by the receipt preparation.
      expect(trace.trace.filter(entry => entry === `free-dir:${base}`)).toHaveLength(1);
      if (cut === "before-live") {
        const firstRename = at(`rename:${index}`), secondRename = trace.trace.lastIndexOf(`rename:${index}`);
        const intentLeaf = trace.trace.indexOf(`held-dir:${path.join(root, "event-receipts")}`, firstRename);
        expect(trace.trace.slice(firstRename + 1, intentLeaf)).toEqual([`held-dir:${leaf}`]);
        expect(trace.trace.slice(secondRename + 1)).toEqual([`held-dir:${leaf}`]);
      }
    }

    // Fresh process state: a new store retries the same key exactly once.
    const restarted = new MeshStore(root, 64 * 1024, 100);
    const accepted = await restarted.publish(packet);
    expect(await restarted.publish({ ...packet, text: "retry again" })).toEqual(accepted);
    if (archived) expect(accepted).toEqual(archived.event); // The synced address is the identity that goes live.
    else expect(accepted.sequence).toBe(cut.startsWith("prep") ? 2 : 3); // A negative reservation stays a gap.
    const events = liveEvents(root);
    expect(events.filter(event => event.dedupeKey === packet.dedupeKey)).toEqual([accepted]);
    expect(new Set(events.map(event => event.sequence)).size).toBe(events.length);
    expect(events.map(event => event.sequence)).toEqual([...events.map(event => event.sequence)].sort((a, b) => a - b));
    expect(new MeshArchive(archiveDir, root).lookup(accepted.sequence)).toEqual(accepted);
    if (accepted.sequence !== 2) expect(new MeshArchive(archiveDir, root).lookup(2)).toBeUndefined();
    expect(JSON.parse(fs.readFileSync(receipt(root, packet.dedupeKey), "utf8"))).toEqual(accepted);
    expect(fs.existsSync(receipt(root, packet.dedupeKey, ".pending.json"))).toBe(false);
    // Another publisher after recovery keeps the order and does not reuse a sequence.
    const next = await restarted.publish({ topic: "mesh.shard", from, dedupeKey: `after-${cut}`, text: "next" });
    expect(next.sequence).toBe(accepted.sequence + 1);
    expect(new MeshArchive(archiveDir, root).lookup(next.sequence)).toEqual(next);
    restarted.closeState();
  }, 40_000);
});
