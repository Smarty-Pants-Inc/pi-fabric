import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { writeFileAtomic } from "../src/core/atomic-write.js";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";
import { StoreBridgeSide } from "../src/mesh/bridge.js";
import { MeshArchive, MESH_ARCHIVE_CONFIG } from "../src/mesh/archive.js";
import { ctimeSettled, prepareReceiptNamespace, receiptDirectoryBarrier } from "../src/mesh/receipt-namespace.js";
import * as receiptNamespace from "../src/mesh/receipt-namespace.js";

// Independent before-code checks, #14179. Keep reason: data safety / real bridge-SQL boundary.
// No power-loss simulation: real forwarded OS barriers plus deterministic namespace mutations/EIO.
const roots: string[] = [], stores: MeshStore[] = [];
const chain = (leaf: string, stop = path.parse(path.resolve(leaf)).root): string[] => {
  const result: string[] = [];
  for (let p = path.resolve(leaf); ; p = path.dirname(p)) {
    result.push(p);
    if (p === stop) return result;
    if (path.dirname(p) === p) throw new Error("stop is not an ancestor");
  }
};
const commonDirectory = (a: string, b: string) => chain(a).find(p => chain(b).includes(p))!;
const sorted = (values: string[]) => [...values].sort();
// Qualify the fixture independently of the production fast-path outcome. Unsupported
// Linux filesystems/proc capability owe full chains too; ext/XFS MUST exercise reuse.
const linuxPrefixCapable = (directory: string): boolean => {
  if (process.platform !== "linux") return false;
  const fd = fs.openSync(directory, fs.constants.O_RDONLY);
  try {
    const kind = fs.statfsSync(`/proc/self/fd/${fd}`, { bigint: true }).type;
    return (kind === 0xef53n || kind === 0x58465342n) &&
      [...fs.readFileSync(`/proc/self/fdinfo/${fd}`, "utf8").matchAll(/^mnt_id:\s*(\d+)\s*$/gm)].length === 1;
  } catch (error) {
    if (["ENOENT", "ENOTDIR", "ENOSYS", "ENOTSUP", "EOPNOTSUPP", "EACCES"].includes(String((error as NodeJS.ErrnoException).code))) return false;
    throw error;
  } finally { fs.closeSync(fd); }
};
const sender: MeshIdentity = { id: "session:prefix-check", name: "prefix-check", kind: "main" };
const command = (key: string) => ({ topic: "fabric.control.command", kind: "steer", from: sender,
  to: "session:inert-target", text: "fixture", data: { bridge: { from: "wire", id: key }, version: 1,
    commandId: key, targetId: "actor:inert-target", operation: "steer", message: "fixture" } });
type Fixture = Awaited<ReturnType<typeof fixture>>;
async function fixture(layout: "sibling" | "inside" | "alias" = "sibling", warm = true) {
  const base = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "prefix-check-"))); roots.push(base);
  const common = path.join(base, "common"), root = path.join(common, "mesh");
  const branch = path.join(common, "nonshared"), physical = path.join(branch, "archive");
  let archive = layout === "inside" ? path.join(root, "archive") : physical;
  fs.mkdirSync(root, { recursive: true }); fs.mkdirSync(archive, { recursive: true });
  if (layout === "alias") {
    fs.mkdirSync(path.join(common, "aliases"));
    archive = path.join(common, "aliases", "archive"); fs.symlinkSync(physical, archive, "dir");
  }
  fs.writeFileSync(path.join(root, MESH_ARCHIVE_CONFIG), JSON.stringify({ version: 1, dir: archive }));
  const store = new MeshStore(root, 65536, 1000, { stateBackend: "sqlite", canWakeResidents: () => false });
  stores.push(store); expect(store.stateBackend).toBe("sqlite");
  const side = new StoreBridgeSide(store, "prefix-peer"), now = Date.now();
  await side.mirror({ hosts: [{ record: { format: 1, id: sender.id, rootId: sender.id, identity: sender,
    startedAt: now, updatedAt: now, expiresAt: now + 600000 }, expiresAt: now + 600000 }], participants: [] });
  expect(side.holds(sender.id, sender)).toBe(true);
  if (warm) {
    // Same topic: archive day/segment/bootstrap excluded from warm publication, not silently counted away.
    await store.publish({ topic: "fabric.control.command", from: sender, text: "seed" });
    expect(prepareReceiptNamespace(path.join(root, "event-receipts"))).toBeDefined();
    // Directory ctimes only prove "unchanged" once settled (receipt-namespace CTIME_SETTLED_NS):
    // measure the steady state of a warm archive, not the instant after its directories changed.
    await new Promise(resolve => setTimeout(resolve, 250));
  }
  const leaf = path.join(archive, "sequence-index", "0");
  return { base, common, root, branch, physical, archive, leaf, store, side, sequence: warm ? 2 : 1 };
}
interface Barrier { file: string; directory: boolean; held: boolean; phase: number; operation: string; kind: string }
function observe(f: Fixture, hooks: {
  renameIndex?: (phase: number) => void;
  sync?: (b: Barrier, fd: number) => void;
  afterSync?: (b: Barrier, fd: number) => void;
  close?: (file: string) => void;
  append?: (file: string) => void;
} = {}) {
  const descriptors = new Map<number, string>(), barriers: Barrier[] = [], events: string[] = [];
  const open = fs.openSync.bind(fs), close = fs.closeSync.bind(fs), sync = fs.fsyncSync.bind(fs);
  const data = fs.fdatasyncSync.bind(fs), rename = fs.renameSync.bind(fs), append = fs.appendFileSync.bind(fs);
  let phase = -1;
  vi.spyOn(fs, "openSync").mockImplementation((file, flags, mode) => {
    const fd = open(file, flags, mode); descriptors.set(fd, String(file));
    if (!fs.fstatSync(fd).isDirectory()) events.push(`open:${String(file)}`);
    return fd;
  });
  vi.spyOn(fs, "closeSync").mockImplementation(fd => {
    const file = descriptors.get(fd) ?? "unknown";
    close(fd); descriptors.delete(fd); hooks.close?.(file);
  });
  vi.spyOn(fs, "renameSync").mockImplementation((from, to) => {
    rename(from, to); events.push(`rename:${String(to)}`);
    if (String(to) === path.join(f.leaf, `${f.sequence}.json`)) {
      const entry = JSON.parse(fs.readFileSync(to, "utf8"));
      phase = entry.absent ? 0 : entry.committed === false ? 1 : 2;
      hooks.renameIndex?.(phase);
    }
  });
  const barrier = (fd: number, kind: string) => {
    const stack = new Error().stack ?? "";
    const b: Barrier = { file: descriptors.get(fd) ?? "unknown", directory: fs.fstatSync(fd).isDirectory(),
      held: fs.existsSync(path.join(f.root, ".lock")), phase, kind,
      operation: stack.includes("writeIndex") ? "index" : stack.includes("confirmEventFile") ? "live" : "other" };
    hooks.sync?.(b, fd); (kind === "fsync" ? sync : data)(fd);
    barriers.push(b); events.push(`${kind}:${b.file}`); hooks.afterSync?.(b, fd);
  };
  vi.spyOn(fs, "fsyncSync").mockImplementation(fd => barrier(fd, "fsync"));
  vi.spyOn(fs, "fdatasyncSync").mockImplementation(fd => barrier(fd, "fdatasync"));
  vi.spyOn(fs, "appendFileSync").mockImplementation(((file, ...args) => {
    hooks.append?.(String(file));
    (append as (...args: unknown[]) => void)(file, ...args); events.push(`append:${String(file)}`);
  }) as typeof fs.appendFileSync);
  return { barriers, events };
}
const indexDirs = (observed: ReturnType<typeof observe>, phase: number) => observed.barriers
  .filter(b => b.directory && b.held && b.operation === "index" && b.phase === phase).map(b => b.file);
const liveDirs = (observed: ReturnType<typeof observe>) => observed.barriers
  .filter(b => b.directory && b.operation === "live").map(b => b.file);
const eio = () => Object.assign(new Error("owed-fsync-EIO"), { code: "EIO" });
const liveEvents = (f: Fixture) => fs.readFileSync(path.join(f.root, "events.jsonl"), "utf8").trim().split("\n")
  .map(line => JSON.parse(line));
async function retryExactlyOnce(f: Fixture, key: string) {
  const accepted = await f.side.publish(command(key), [sender.id]);
  const repeated = await f.side.publish(command(key), [sender.id]);
  expect(repeated).toEqual(accepted);
  const matches = liveEvents(f).filter(event => event.data?.commandId === key);
  expect(matches).toHaveLength(1);
  expect(new MeshArchive(f.archive, f.root).lookup(accepted.sequence)).toEqual(matches[0]);
  return matches[0];
}
afterEach(() => {
  vi.restoreAllMocks();
  for (const store of stores.splice(0)) store.closeState();
  // Only fresh fixture roots under the runner's inner allowed TMPDIR, never real meshes/worktrees.
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});

describe.skipIf(process.platform === "win32")("prepared archive prefix: independent acceptance", () => {
  it.each((["sibling", "inside"] as const).flatMap(layout =>
    (process.platform === "linux" ? ["native", "darwin-simulated"] as const : ["native"] as const)
      .map(gate => ({ layout, gate }))))("exact warm namespace sets ($layout, $gate)", async ({ layout, gate }) => {
    const f = await fixture(layout);
    const reduced = gate === "native" && linuxPrefixCapable(f.root);
    let gateCalls = 0;
    if (gate === "darwin-simulated") {
      const prepare = receiptNamespace.prepareKeyedPublishNamespace;
      const platform = Object.getOwnPropertyDescriptor(process, "platform")!;
      vi.spyOn(receiptNamespace, "prepareKeyedPublishNamespace").mockImplementation(root => {
        // Only this synchronous source gate sees Darwin. Restore before backend,
        // bootstrap, host identity or async publication work; no foreign commands.
        Object.defineProperty(process, "platform", { ...platform, value: "darwin" });
        try {
          const prepared = prepare(root);
          expect(prepared.receiptNamespace).toBeDefined();
          expect(prepared.prefixScope).toBeUndefined();
          gateCalls++;
          return prepared;
        } finally { Object.defineProperty(process, "platform", platform); }
      });
    }
    // Verify real driver transaction, not merely a mocked fence callback.
    const sqlite = process.getBuiltinModule("node:sqlite") as typeof import("node:sqlite");
    const exec = sqlite.DatabaseSync.prototype.exec, transactions = new Set<object>();
    let begins = 0, appendedInSql = false;
    vi.spyOn(sqlite.DatabaseSync.prototype, "exec").mockImplementation(function (this: object, sql) {
      exec.call(this as import("node:sqlite").DatabaseSync, sql);
      if (sql.trim() === "BEGIN IMMEDIATE") { transactions.add(this); begins++; }
      if (/^(ROLLBACK|COMMIT)$/.test(sql.trim())) transactions.delete(this);
    });
    // The shard preparation shares the common directory with the receipt preparation: settled and
    // unchanged since before the receipt barrier fsynced it, it is not fsynced a second time.
    const shared = commonDirectory(f.leaf, f.root);
    const sharedSettled = reduced && ctimeSettled(fs.lstatSync(shared, { bigint: true }).ctimeNs, BigInt(Date.now()) * 1_000_000n);
    const measured = observe(f, { append: file => {
      if (file === path.join(f.root, "events.jsonl")) appendedInSql = transactions.size > 0;
    } });
    const result = await f.side.publish(command("warm"), [sender.id]);
    expect(result.sequence).toBe(2); expect(begins).toBeGreaterThan(0); expect(appendedInSql).toBe(true);
    if (gate === "darwin-simulated") { expect(gateCalls).toBe(1); expect(process.platform).toBe("linux"); }
    expect(transactions.size).toBe(0); expect(fs.existsSync(path.join(f.root, ".lock"))).toBe(false);
    const common = commonDirectory(f.leaf, f.root);
    // Eligible: the shard's parents (common..sequence-index) are paid off-lock before `.lock`; each
    // locked index transition owes its fresh shard leaf plus only a parent whose link moved since.
    const shardParents = chain(path.dirname(f.leaf), common);
    const expected = reduced ? [f.leaf] : chain(f.leaf);
    // Inside MeshRoot, .lock and the counter change the root and begin()'s PENDING.json the archive
    // root before the address install: that link is unprovable by ctime and is freshly paid.
    const owedAt = (phase: number) => reduced && layout === "inside" && phase === 1 ? [f.root] : [];
    const expectedLive = reduced ? [f.root] : chain(f.root);
    const held = measured.barriers.filter(b => b.held), files = held.filter(b => !b.directory && b.kind === "fsync");
    expect(files).toHaveLength(5); expect(held.filter(b => b.kind === "fdatasync")).toHaveLength(1);
    expect(files.filter(b => b.file.startsWith(path.join(f.leaf, "2.json.")))).toHaveLength(2);
    expect(files.filter(b => b.file.includes("event-receipts"))).toHaveLength(2);
    expect(files.filter(b => b.file === path.join(f.root, "events.jsonl"))).toHaveLength(1);
    expect(held.filter(b => b.directory && b.file === path.join(f.root, "event-receipts"))).toHaveLength(3);
    expect(new MeshArchive(f.archive, f.root).lookup(2)).toEqual(liveEvents(f).at(-1));
    const renames = measured.events.flatMap((e, i) => e === `rename:${path.join(f.leaf, "2.json")}` ? [i] : []);
    const intent = measured.events.findIndex(e => e.startsWith("rename:") && e.endsWith(".pending.json"));
    const appendAt = measured.events.indexOf(`append:${path.join(f.root, "events.jsonl")}`);
    const receipt = measured.events.findIndex(e => e.startsWith(`rename:${path.join(f.root, "event-receipts")}`) && !e.endsWith(".pending.json"));
    expect(renames).toHaveLength(2);
    expect(renames[0]).toBeLessThan(intent); expect(intent).toBeLessThan(renames[1]!);
    expect(renames[1]).toBeLessThan(appendAt); expect(appendAt).toBeLessThan(receipt);
    const dataAt = measured.events.findIndex(e => e.startsWith("fdatasync:"));
    expect(intent).toBeLessThan(dataAt); expect(dataAt).toBeLessThan(renames[1]!);
    for (let p = 0; p < 2; p++) {
      const beforeRename = measured.events.slice(p ? renames[p - 1]! + 1 : 0, renames[p]);
      expect(beforeRename.filter(e => e.startsWith(`fsync:${path.join(f.leaf, "2.json.")}`))).toHaveLength(1);
    }
    for (let phase = 0; phase < 2; phase++) for (const directory of expected) {
      expect(indexDirs(measured, phase)).toContain(directory); // Safety remains meaningful on baseline.
    }
    const offLock = measured.barriers.filter(b => b.directory && !b.held).map(b => b.file);
    expect(offLock).toEqual([...chain(path.join(f.root, "event-receipts")),
      ...(reduced ? shardParents.filter(directory => !(sharedSettled && directory === shared)) : [])]);
    if (reduced) expect(offLock.filter(directory => directory === shared)).toHaveLength(sharedSettled ? 1 : 2);
    // Every borrowed shard link was paid before any index rename of this publish.
    if (reduced) for (const directory of shardParents) {
      const paid = measured.events.indexOf(`fsync:${directory}`, measured.events.indexOf(`fsync:${path.join(f.root, "event-receipts")}`) + 1);
      expect(paid).toBeGreaterThanOrEqual(0); expect(paid).toBeLessThan(renames[0]!);
    }
    const expectedHeld = 2 * expected.length + owedAt(0).length + owedAt(1).length + expectedLive.length + 3;
    console.log("PREFIX_ACCOUNTING " + JSON.stringify({ layout, gate, host: process.platform, reduced, common, expectedIndex: expected,
      shardParents, fullIndex: chain(f.leaf), expectedHeld, baselineFormula: 3 * chain(f.leaf).length + chain(f.root).length + 3,
      actualHeld: held.filter(b => b.directory).length, actualIndex: [0, 1].map(p => indexDirs(measured, p)),
      live: liveDirs(measured), offLock, offLockCount: offLock.length, files: files.length,
      data: held.filter(b => b.kind === "fdatasync").length }));
    // Linux eligible: omit ONLY ancestors above common. Darwin/other denial:
    // both durable index chains AND the complete live chain. The advisory third rewrite is gone.
    for (let phase = 0; phase < 2; phase++) expect(sorted(indexDirs(measured, phase))).toEqual(sorted([...expected, ...owedAt(phase)]));
    expect(liveDirs(measured)).toEqual(expectedLive);
    expect(held.filter(b => b.directory)).toHaveLength(expectedHeld);
  });

  it.each([0, 1])("stable positive: all owed paths and live binding survive durable phase %s", async phase => {
    const f = await fixture(), measured = observe(f);
    await retryExactlyOnce(f, `stable-${phase}`);
    // The leaf is always fresh under the lock; each parent link is paid either off-lock before the
    // first index rename (prepared shard) or under the lock at this phase (original barrier).
    const firstRename = measured.events.findIndex(e => e.startsWith(`rename:${path.join(f.leaf, `${f.sequence}.json`)}`));
    const offLock = measured.barriers.filter(b => b.directory && !b.held).map(b => b.file);
    expect(indexDirs(measured, phase)).toContain(f.leaf);
    for (const directory of chain(path.dirname(f.leaf), commonDirectory(f.leaf, f.root))) {
      const before = measured.events.slice(0, firstRename).includes(`fsync:${directory}`) && offLock.includes(directory);
      expect(before || indexDirs(measured, phase).includes(directory), directory).toBe(true);
    }
    expect(liveDirs(measured)).toContain(f.root);
  });

  it.each(["ancestor", "archive", "index-root", "shard"] as const)(
    "same-inode $0 ABA after off-lock shard preparation owes its parent under the lock; EIO refuses ACK", async move => {
      const f = await fixture();
      const target = move === "ancestor" ? f.branch : move === "archive" ? f.archive
        : move === "index-root" ? path.dirname(f.leaf) : f.leaf;
      const owed = path.dirname(target), before = fs.statSync(target);
      // After this publish's off-lock preparation and `.lock`, before its first index rename.
      const fence = f.store.withStateWriteFence.bind(f.store); let mutated = false, faults = 0;
      vi.spyOn(f.store, "withStateWriteFence").mockImplementation(operation => {
        if (!mutated) {
          mutated = true; fs.renameSync(target, `${target}-away`); fs.renameSync(`${target}-away`, target);
          expect(fs.statSync(target).ino).toBe(before.ino); // identity alone cannot see it.
        }
        return fence(operation);
      });
      const measured = observe(f, { sync: b => {
        if (mutated && faults === 0 && b.directory && b.held && b.operation === "index" && b.file === owed) { faults++; throw eio(); }
      } });
      let acknowledged = false;
      await expect(f.side.publish(command(`moved-${move}`), [sender.id]).then(r => { acknowledged = true; return r; }))
        .rejects.toThrow("owed-fsync-EIO");
      expect(mutated).toBe(true); expect(faults).toBe(1); expect(acknowledged).toBe(false);
      expect(fs.existsSync(path.join(f.root, ".lock"))).toBe(false);
      const prior = liveEvents(f).find(event => event.data?.commandId === `moved-${move}`);
      expect(prior).toBeUndefined(); // The reservation's barrier refused before the intent, archive and live append.
      vi.restoreAllMocks();
      const retried = observe(f);
      await retryExactlyOnce(f, `moved-${move}`);
      expect(retried.barriers.some(b => b.directory && b.operation === "index" && b.held && b.file === f.leaf)).toBe(true);
      console.log("SHARD_ABA " + JSON.stringify({ move, owed, faults, forwarded: measured.barriers.length }));
    });

  it("an unchanged but recently changed directory proves no link: its links are paid under the lock", async () => {
    const f = await fixture();
    if (!linuxPrefixCapable(f.root)) return; // Only the eligible path has a ctime proof to deny.
    // sequence-index changed just before this publish: its ctime then stands still, but a
    // same-tick second change could too, so it may not vouch for either of its links.
    const indexRoot = path.dirname(f.leaf), scratchEntry = path.join(indexRoot, "recent");
    fs.mkdirSync(scratchEntry); fs.rmdirSync(scratchEntry);
    const measured = observe(f);
    await retryExactlyOnce(f, "recent");
    // Phase 0: archive root -> sequence-index still stands on the settled archive root; the shard
    // link (both ends recent) is paid. Phase 1: begin()'s PENDING.json moved the archive root too.
    expect(sorted(indexDirs(measured, 0))).toEqual(sorted([f.leaf, indexRoot]));
    expect(sorted(indexDirs(measured, 1))).toEqual(sorted([f.leaf, indexRoot, f.archive]));
  });

  it("the common directory is fsynced once before the lock, twice when it changed within its settle time", async () => {
    const f = await fixture();
    if (!linuxPrefixCapable(f.root)) return; // Only the eligible path prepares the shard ancestry.
    const shared = commonDirectory(f.leaf, f.root), offLock = (measured: ReturnType<typeof observe>) =>
      measured.barriers.filter(b => b.directory && !b.held && b.file === shared).length;
    // One fresh publish each (a repeat would also confirm its receipt's full chain after release).
    const settled = observe(f);
    await f.side.publish(command("shared-settled"), [sender.id]);
    expect(offLock(settled)).toBe(1); // the receipt preparation's barrier holds it for the shard preparation
    vi.restoreAllMocks();
    await new Promise(resolve => setTimeout(resolve, 250));
    // A change just before the receipt preparation: its fsync may not hold a same-tick second change,
    // so the shard preparation fsyncs the common directory again after reading its time.
    const scratchEntry = path.join(shared, "recent");
    fs.mkdirSync(scratchEntry); fs.rmdirSync(scratchEntry);
    const recent = observe(f);
    await f.side.publish(command("shared-recent"), [sender.id]);
    expect(offLock(recent)).toBe(2);
    vi.restoreAllMocks();
    for (const key of ["shared-settled", "shared-recent"]) await retryExactlyOnce(f, key);
  });

  it("a whole-second ctime settles only after one second plus a tick, a nanosecond ctime after 200 ms", () => {
    const second = 1_765_000_000_000_000_000n, readAt = second + 500_000_000n;
    expect(ctimeSettled(readAt - 200_000_001n, readAt)).toBe(true);
    expect(ctimeSettled(readAt - 199_999_999n, readAt)).toBe(false);
    // ext2, ext3/ext4 with 128-byte inodes: a same-second change after the read keeps this value.
    expect(ctimeSettled(second, second + 1_500_000_000n)).toBe(false);
    expect(ctimeSettled(second, second + 2_000_000_000n)).toBe(false);
    expect(ctimeSettled(second, second + 2_000_000_001n)).toBe(true);
  });

  it.each([
    { age: "recent", ms: 250, owed: true },
    { age: "old", ms: 2_500, owed: false },
  ])("second-granular sequence-index ctime ($age): only one over 2 s old vouches for its links", async ({ ms, owed }) => {
    const f = await fixture();
    if (!linuxPrefixCapable(f.root)) return; // Only the eligible path has a ctime proof.
    // Model a one-second-granular filesystem: sequence-index reports a whole-second ctime that a
    // same-second change leaves equal. `recent` is 250 ms to 1.25 s old when read, which the
    // nanosecond settle (200 ms) would accept; a same-inode shard move under the lock then hides.
    const indexRoot = path.dirname(f.leaf), lstat = fs.lstatSync.bind(fs);
    let frozen: bigint | undefined;
    vi.spyOn(fs, "lstatSync").mockImplementation(((file: fs.PathLike, options?: fs.StatSyncOptions) => {
      const stat = lstat(file, options as never) as fs.Stats | fs.BigIntStats | undefined;
      if (options?.bigint && String(file) === indexRoot && stat) {
        frozen ??= BigInt(Date.now() - ms) / 1_000n * 1_000_000_000n; // whole seconds, in ns
        (stat as fs.BigIntStats).ctimeNs = frozen;
      }
      return stat;
    }) as typeof fs.lstatSync);
    const fence = f.store.withStateWriteFence.bind(f.store), before = fs.statSync(f.leaf);
    let moved = false;
    if (owed) vi.spyOn(f.store, "withStateWriteFence").mockImplementation(operation => {
      if (!moved) {
        moved = true; fs.renameSync(f.leaf, `${f.leaf}-away`); fs.renameSync(`${f.leaf}-away`, f.leaf);
        expect(fs.statSync(f.leaf).ino).toBe(before.ino);
      }
      return fence(operation);
    });
    const measured = observe(f);
    await retryExactlyOnce(f, `coarse-${ms}`);
    expect(frozen! % 1_000_000_000n).toBe(0n); expect(moved).toBe(owed);
    expect(Date.now() - Number(frozen! / 1_000_000n)).toBeGreaterThanOrEqual(ms);
    // recent: the moved shard link is paid under the lock at both phases (phase 1 also owes the
    // archive root, which begin() changed). old: a settled whole second still proves every link.
    expect(sorted(indexDirs(measured, 0))).toEqual(sorted(owed ? [f.leaf, indexRoot] : [f.leaf]));
    expect(sorted(indexDirs(measured, 1))).toEqual(sorted(owed ? [f.leaf, indexRoot, f.archive] : [f.leaf]));
  });

  it.each(["rollover", "overtaken"] as const)("shard %s under the lock keeps the original full suffix barrier", async kind => {
    const f = await fixture();
    // rollover: HEAD already ends shard 0, so the expected shard 1 does not exist off-lock.
    // overtaken: the prepared shard 0 is not the shard the locked counter selects.
    if (kind === "rollover") {
      fs.writeFileSync(path.join(f.root, "sequence"), "1022");
      expect((await f.store.publish({ topic: "fabric.control.command", from: sender, text: "fill" })).sequence).toBe(1023);
    } else fs.writeFileSync(path.join(f.root, "sequence"), "1023");
    const next = { ...f, leaf: path.join(f.archive, "sequence-index", "1"), sequence: 1024 };
    const measured = observe(next);
    expect((await f.side.publish(command(kind), [sender.id])).sequence).toBe(1024);
    const common = commonDirectory(next.leaf, f.root);
    for (const phase of [0, 1]) for (const directory of chain(next.leaf, common)) {
      expect(indexDirs(measured, phase), `${kind} phase ${phase}`).toContain(directory);
    }
    const offLock = measured.barriers.filter(b => b.directory && !b.held).map(b => b.file);
    expect(offLock.includes(path.join(f.archive, "sequence-index"))).toBe(kind === "overtaken" && linuxPrefixCapable(f.root));
    expect(new MeshArchive(f.archive, f.root).lookup(1024)).toEqual(liveEvents(f).at(-1));
  });

  it.each([0, 1].flatMap(phase => ["archive", "ancestor"].map(move => ({ phase, move }))))(
    "same-inode nonshared $move ABA at phase $phase still owes its parent; EIO refuses ACK", async ({ phase, move }) => {
      const f = await fixture(), target = move === "archive" ? f.archive : f.branch;
      const owed = path.dirname(target), before = fs.statSync(target);
      let mutated = false, faults = 0;
      const measured = observe(f, { renameIndex: p => {
        if (p !== phase || mutated) return;
        mutated = true; fs.renameSync(target, `${target}-away`); fs.renameSync(`${target}-away`, target);
        expect(fs.statSync(target).ino).toBe(before.ino); // unchanged inode is deliberately NOT a receipt.
      }, sync: b => {
        if (mutated && faults === 0 && b.directory && b.operation === "index" && b.phase === phase && b.file === owed) {
          faults++; throw eio();
        }
      } });
      let acknowledged = false;
      await expect(f.side.publish(command("aba"), [sender.id]).then(r => { acknowledged = true; return r; })).rejects.toThrow("owed-fsync-EIO");
      expect(mutated).toBe(true); expect(faults).toBe(1); expect(acknowledged).toBe(false);
      expect(fs.existsSync(path.join(f.root, ".lock"))).toBe(false);
      const prior = liveEvents(f).find(event => event.data?.commandId === "aba");
      const recovered = await retryExactlyOnce(f, "aba");
      if (prior) expect(recovered.id).toBe(prior.id);
      console.log("PREFIX_ABA " + JSON.stringify({ phase, move, owed, faults, forwarded: measured.barriers.length }));
    });

  it("visible changed prepared receipt namespace denies prefix reuse on real single publish", async () => {
    const f = await fixture(), receipts = path.join(f.root, "event-receipts");
    const fence = f.store.withStateWriteFence.bind(f.store); let changed = false;
    vi.spyOn(f.store, "withStateWriteFence").mockImplementation(operation => {
      if (!changed) { changed = true; fs.renameSync(receipts, `${receipts}-old`); fs.mkdirSync(receipts); }
      return fence(operation);
    });
    const measured = observe(f); await f.side.publish(command("changed"), [sender.id]);
    expect(changed).toBe(true);
    for (const phase of [0, 1]) expect(sorted(indexDirs(measured, phase))).toEqual(sorted(chain(f.leaf)));
    expect(liveDirs(measured)).toEqual(chain(f.root));
  });

  it("symlink archive fallback preserves physical AND alias namespace parent fences", async () => {
    const f = await fixture("alias"), measured = observe(f);
    await f.side.publish(command("alias"), [sender.id]);
    const expected = [...new Set([...chain(path.join(f.physical, "sequence-index", "0")), ...chain(path.dirname(f.archive))])];
    for (const phase of [0, 1]) expect(sorted(indexDirs(measured, phase))).toEqual(sorted(expected));
  });

  it("prepared receipt batch keeps full durable index/live fences without single-publish prefix reuse", async () => {
    const f = await fixture(), measured = observe(f);
    await f.side.publishBatch([{ event: command("batch"), held: [sender.id] }]);
    for (const phase of [0, 1]) expect(sorted(indexDirs(measured, phase))).toEqual(sorted(chain(f.leaf)));
    // Archive-coupled keyed confirmation under lock, then unconditional #finishBatch live confirmation.
    expect(liveDirs(measured)).toEqual([...chain(f.root), ...chain(f.root)]);
  });

  it("cold unknown-creator index, direct rollback/recovery and generic atomic write remain full", async () => {
    const f = await fixture("sibling", false), archive = new MeshArchive(f.archive, f.root);
    fs.mkdirSync(f.leaf, { recursive: true }); // unknown creator, no preparation (existence is not a receipt).
    const measured = observe(f);
    archive.reserveLookup(1);
    expect(measured.barriers.filter(b => b.directory).map(b => b.file)).toEqual(chain(f.leaf));
    measured.barriers.length = 0;
    const event = { id: "direct", sequence: 1, topic: "direct", kind: "event" as const, from: sender,
      createdAt: Date.now(), dedupeKey: "direct" };
    const pending = archive.begin({ event, line: JSON.stringify(event) });
    archive.rollback(pending);
    expect(measured.barriers.filter(b => b.directory && b.operation === "index").map(b => b.file))
      .toEqual([...chain(f.leaf), ...chain(f.leaf)]);
    expect(archive.lookup(1)).toBeUndefined();
    measured.barriers.length = 0;
    writeFileAtomic(path.join(f.leaf, "generic"), "durable", { durable: true });
    expect(measured.barriers.filter(b => b.directory).map(b => b.file)).toEqual(chain(f.leaf));
    measured.barriers.length = 0;
    const receipts = path.join(f.root, "event-receipts"); fs.mkdirSync(receipts);
    receiptDirectoryBarrier(undefined)(receipts);
    expect(measured.barriers.filter(b => b.directory).map(b => b.file)).toEqual(chain(receipts));
    // Actual reboot-recovery promotion path, not a made-up optimized archive helper.
    archive.begin({ event, line: JSON.stringify(event) });
    fs.writeFileSync(path.join(f.archive, "BOOT"), "earlier-boot");
    const recovery = archive.recover(0, archive.prepareRecovery(0));
    expect(recovery.rebooted).toBe(true); expect(recovery.promote.map(e => e.event.id)).toEqual([event.id]);
    measured.barriers.length = 0;
    archive.recovered(recovery.promote.at(-1), recovery.promote);
    expect(measured.barriers.filter(b => b.directory && b.operation === "index").map(b => b.file)).toEqual(chain(f.leaf));
    expect(archive.lookup(1)).toEqual(event);
  });

  it("cold bootstrap is separately visible, and new directory links precede index file use", async () => {
    const f = await fixture("sibling", false), measured = observe(f);
    await f.side.publish(command("cold"), [sender.id]);
    expect(measured.barriers.filter(b => b.directory && !b.held).map(b => b.file))
      .toEqual(chain(path.join(f.root, "event-receipts")));
    // Full first unknown chain, including newly created group and its containing namespace.
    for (const directory of chain(f.leaf)) expect(indexDirs(measured, 0)).toContain(directory);
    const firstUse = measured.events.findIndex(e => e.startsWith(`open:${path.join(f.leaf, "1.json.")}`));
    expect(firstUse).toBeGreaterThan(0);
    for (const directory of [path.dirname(f.leaf), f.leaf, f.archive]) {
      const at = measured.events.indexOf(`fsync:${directory}`);
      expect(at).toBeGreaterThanOrEqual(0); expect(at).toBeLessThan(firstUse);
    }
    expect(measured.barriers.some(b => b.kind === "fdatasync")).toBe(true);
    console.log("PREFIX_COLD " + JSON.stringify({ barriers: measured.barriers, events: measured.events }));
  });

  it("off-lock preparation EIO refuses before live append, with a valid stable retry", async () => {
    const f = await fixture(); let faults = 0;
    observe(f, { sync: b => {
      if (!b.held && b.directory && b.file === f.root && faults === 0) { faults++; throw eio(); }
    } });
    await expect(f.side.publish(command("preparation"), [sender.id])).rejects.toThrow("owed-fsync-EIO");
    expect(faults).toBe(1); expect(liveEvents(f)).toHaveLength(1);
    expect(fs.existsSync(path.join(f.root, ".lock"))).toBe(false);
    await retryExactlyOnce(f, "preparation");
  });

  it("unkeyed durable publication keeps full live namespace fence", async () => {
    const f = await fixture(), measured = observe(f);
    await f.store.publish({ topic: "fabric.control.command", from: sender, text: "unkeyed", durable: true });
    expect(liveDirs(measured)).toEqual(chain(f.root));
    expect(measured.barriers.filter(b => b.operation === "index" && b.directory)).toHaveLength(0); // advisory unkeyed sidecar.
  });

  it("actual live replacement after file fsync refuses opened-inode binding, retry keeps id/exactonce", async () => {
    const f = await fixture(), live = path.join(f.root, "events.jsonl"); let replaced = false;
    observe(f, { afterSync: b => {
      if (b.file !== live || b.directory || replaced) return;
      replaced = true; const bytes = fs.readFileSync(live); fs.renameSync(live, `${live}-old`); fs.writeFileSync(live, bytes);
    } });
    await expect(f.side.publish(command("binding"), [sender.id])).rejects.toThrow(/inode changed/);
    expect(replaced).toBe(true);
    const prior = liveEvents(f).find(event => event.data?.commandId === "binding"); expect(prior).toBeDefined();
    expect((await retryExactlyOnce(f, "binding")).id).toBe(prior.id);
  });

  it.each(["index-file", "index-leaf", "live-file", "live-leaf", "close"] as const)(
    "real publication propagates %s EIO once, no ACK; valid retry reconciles", async cut => {
      const f = await fixture(); let faults = 0;
      observe(f, { sync: b => {
        const hit = cut === "index-file" ? !b.directory && b.operation === "index"
          : cut === "index-leaf" ? b.directory && b.operation === "index" && b.file === f.leaf
          : cut === "live-file" ? !b.directory && b.file === path.join(f.root, "events.jsonl")
          : cut === "live-leaf" ? b.directory && b.operation === "live" && b.file === f.root : false;
        if (hit && faults === 0) { faults++; throw eio(); }
      }, close: file => {
        if (cut === "close" && file.startsWith(path.join(f.leaf, "2.json.")) && faults === 0) { faults++; throw eio(); }
      } });
      let ack = false;
      await expect(f.side.publish(command(cut), [sender.id]).then(r => { ack = true; return r; })).rejects.toThrow("owed-fsync-EIO");
      expect(ack).toBe(false); expect(faults).toBe(1);
      expect(fs.existsSync(path.join(f.root, ".lock"))).toBe(false);
      await retryExactlyOnce(f, cut);
    });
});
