import fs from "node:fs";
import os from "node:os";
import { createHash } from "node:crypto";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { pinRoot } from "../src/core/pid-namespace.js";
import { MeshStore } from "../src/mesh/store.js";
import { MESH_ARCHIVE_CONFIG } from "../src/mesh/archive.js";
import { journalCursorOf } from "../src/mesh/read-journal.js";
import { wideFileIdentities } from "./helpers/wide-file-identities.js";

const roots: string[] = [];
const root = () => {
  const value = fs.mkdtempSync(path.join(os.tmpdir(), "mesh-wide-inode-"));
  roots.push(value);
  return value;
};
beforeEach(wideFileIdentities);
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  for (const value of roots.splice(0)) fs.rmSync(value, { recursive: true, force: true });
});

describe("mesh identities with Windows-sized file IDs", () => {
  it("models distinct files that number stats cannot distinguish", () => {
    const a = root(), b = root();
    expect(Number(1n << 62n)).toBe(Number((1n << 62n) + 1n));
    // Native Windows keeps its real IDs for the native removal helper; the model runs elsewhere.
    if (process.platform !== "win32") expect(fs.lstatSync(a).ino).toBe(fs.lstatSync(b).ino);
    expect(fs.lstatSync(a, { bigint: true }).ino).not.toBe(fs.lstatSync(b, { bigint: true }).ino);
  });

  it("a pinned root rejects its replacement even when number inodes alias", () => {
    const name = root(), moved = `${name}-moved`;
    const pin = pinRoot(name);
    try {
      expect(pin.unchanged()).toBe(true);
      fs.renameSync(name, moved); roots.push(moved);
      fs.mkdirSync(name);
      expect(pin.unchanged()).toBe(false);
    } finally { pin.close(); }
  });

  it("an initializer never enters a replacement directory with an aliased number inode", async () => {
    const name = root(), lock = path.join(name, ".lock"), owner = path.join(lock, "owner");
    const mesh = new MeshStore(name, 65536, 100, { lockTimeoutMs: 100 });
    const write = fs.writeFileSync.bind(fs);
    let replaced = false;
    vi.spyOn(fs, "writeFileSync").mockImplementation((file, data, options) => {
      if (!replaced && file === owner) {
        replaced = true;
        fs.renameSync(lock, `${lock}.original`);
        fs.mkdirSync(lock);
      }
      return write(file, data, options);
    });
    const operation = vi.fn();
    await expect(mesh.exclusive(operation)).rejects.toMatchObject({ code: "FABRIC_MESH_LOCK_OWNERSHIP_LOST" });
    expect(replaced).toBe(true);
    expect(operation).not.toHaveBeenCalled();
  });

  it("receipt cleanup retains an identical-byte replacement intent with an aliased number inode", async () => {
    const name = root(), mesh = new MeshStore(name, 65536, 100);
    const packet = { topic: "mesh.wide", from: { id: "wide", name: "wide", kind: "main" as const }, dedupeKey: "wide-intent" };
    const sameFile = (fd: number, file: string): boolean => {
      try {
        const opened = fs.fstatSync(fd, { bigint: true }), named = fs.lstatSync(file, { bigint: true });
        return opened.dev === named.dev && opened.ino === named.ino;
      } catch { return false; }
    };
    const sync = fs.fsyncSync.bind(fs);
    const failedBarrier = vi.spyOn(fs, "fsyncSync").mockImplementation(fd => {
      if (sameFile(fd, path.join(name, "events.jsonl"))) throw new Error("stranded live append");
      sync(fd);
    });
    await expect(mesh.publish(packet)).rejects.toThrow("stranded live append");
    failedBarrier.mockRestore();
    const committed = mesh.read()[0]!;
    const receipt = path.join(name, "event-receipts", `${createHash("sha256").update(packet.dedupeKey).digest("hex")}.json`);
    const intent = receipt.replace(/\.json$/, ".pending.json");
    const text = fs.readFileSync(intent, "utf8");
    const before = fs.lstatSync(intent, { bigint: true });
    fs.writeFileSync(receipt, JSON.stringify(committed));
    const close = fs.closeSync.bind(fs);
    let swapped = false;
    vi.spyOn(fs, "closeSync").mockImplementation(fd => {
      const checked = !swapped && sameFile(fd, receipt) && fs.existsSync(path.join(name, ".lock"));
      close(fd);
      if (checked) {
        fs.renameSync(intent, `${intent}.checked`);
        fs.writeFileSync(intent, text);
        swapped = true;
      }
    });
    expect(await mesh.publish(packet)).toEqual(committed);
    expect(swapped).toBe(true);
    expect(fs.readFileSync(intent, "utf8")).toBe(text);
    expect(fs.lstatSync(intent, { bigint: true }).ino).not.toBe(before.ino);
    expect(mesh.read()).toEqual([committed]);
  });

  it("journal cursors retain the same exact identity as their journal file", () => {
    const name = root(), journal = path.join(name, "state.read-journal.jsonl");
    fs.writeFileSync(journal, "record\n");
    const stat = fs.statSync(journal, { bigint: true });
    expect(journalCursorOf(name)).toEqual({ inode: `${stat.dev}:${stat.ino}`, offset: 7 });
  });

  it("schedule reads do not return a replaced inode's cached bytes", async () => {
    const name = root(), file = path.join(name, "schedules.json");
    const mesh = new MeshStore(name, 65536, 100);
    await mesh.schedule({ topic: "wide.schedules", from: { id: "wide", name: "wide", kind: "main" }, text: "old", dueAt: Date.now() + 60_000 });
    // Fixed, equal mtimes/lengths make inode precision the deciding observation.
    const time = new Date(1_700_000_000_000);
    fs.utimesSync(file, time, time);
    expect(mesh.scheduled().map(entry => entry.text)).toEqual(["old"]);
    const replacement = fs.readFileSync(file, "utf8").replace('"text":"old"', '"text":"new"');
    expect(replacement).not.toContain('"text":"old"');
    fs.renameSync(file, `${file}.original`);
    fs.writeFileSync(file, replacement);
    fs.utimesSync(file, time, time);
    expect(mesh.scheduled().map(entry => entry.text)).toEqual(["new"]);
  });

  it.each(["sync", "recovery"] as const)("%s reads do not reuse line hints from an aliased replacement inode", async mode => {
    const name = root(), live = path.join(name, "events.jsonl");
    const mesh = new MeshStore(name, 65536, 100);
    const line = (sequence: number) => JSON.stringify({ sequence, id: String(sequence), topic: "wide.hints", text: "x".repeat(100) }) + "\n";
    fs.writeFileSync(live, line(1) + line(2) + line(3));
    expect(mesh.read({ after: 1 }).map(event => event.sequence)).toEqual([2, 3]);
    const original = fs.lstatSync(live, { bigint: true });
    fs.renameSync(live, `${live}.original`);
    fs.writeFileSync(live, line(2) + line(3));
    expect(fs.lstatSync(live, { bigint: true }).ino).not.toBe(original.ino);
    if (mode === "sync") expect(mesh.read({ after: 1 }).map(event => event.sequence)).toEqual([2, 3]);
    else {
      const reader = mesh.createRecoveryReader(event => event.id, new AbortController().signal);
      expect(await reader.read(1)).toMatchObject({ ids: ["2", "3"], through: 3, done: true });
    }
  });

  it.each(["sync", "async"] as const)("%s reads recheck archive admission after an aliased live-log replacement", async mode => {
    const name = root(), live = path.join(name, "events.jsonl"), archive = path.join(name, "archive");
    fs.mkdirSync(archive);
    fs.writeFileSync(path.join(name, MESH_ARCHIVE_CONFIG), JSON.stringify({ version: 1, dir: archive }));
    const mesh = new MeshStore(name, 65536, 100);
    const events = [];
    for (let i = 0; i < 3; i++) events.push(await mesh.publish({ topic: "wide.archive", from: { id: "wide", name: "wide", kind: "main" }, text: String(i) }));
    expect(mesh.read({ after: 0 })).toEqual(events); // cache the original oldest-live boundary
    fs.renameSync(live, `${live}.original`);
    fs.writeFileSync(live, JSON.stringify(events[2]) + "\n");
    expect(mode === "sync" ? mesh.read({ after: 0 }) : await mesh.readAsync({ after: 0 })).toEqual(events);
  });

  it("recovery refuses cached bytes after an aliased source replacement", async () => {
    const name = root(), live = path.join(name, "events.jsonl");
    const mesh = new MeshStore(name, 65536, 100);
    const bytes = Array.from({ length: 10_001 }, (_, i) => JSON.stringify({ sequence: i + 1, id: String(i + 1), topic: "wide.recovery" }) + "\n").join("");
    fs.writeFileSync(live, bytes);
    const reader = mesh.createRecoveryReader(event => event.id, new AbortController().signal);
    expect(await reader.read(0)).toMatchObject({ through: 10_000, done: false });
    fs.renameSync(live, `${live}.original`);
    fs.writeFileSync(live, bytes.replace('"id":"10001"', '"id":"other"'));
    expect(fs.readFileSync(live, "utf8")).toContain('"id":"other"');
    await expect(reader.read(10_000)).rejects.toMatchObject({ cause: { message: "Mesh recovery source changed during read" } });
  });

  it.each([1, 2] as const)("protocol %s gives distinct corrupt-lock inodes distinct retained recovery fences", async lockProtocol => {
    vi.useFakeTimers({ now: Date.now() });
    const name = root(), lock = path.join(name, ".lock");
    const mesh = new MeshStore(name, 65536, 100, { lockProtocol, lockTimeoutMs: 100, staleLockMs: 100 });
    for (const owner of ["", "not-a-valid-owner"]) {
      fs.mkdirSync(lock);
      fs.writeFileSync(path.join(lock, "owner"), owner);
      const stat = fs.lstatSync(lock);
      vi.setSystemTime(Math.ceil(Math.max(stat.ctimeMs, stat.mtimeMs)) + 101);
      const operation = vi.fn();
      const result = mesh.exclusive(operation).catch(error => error);
      await vi.advanceTimersByTimeAsync(100);
      await result;
      expect(operation).toHaveBeenCalledOnce();
    }
    const receipts = fs.readdirSync(name).filter(entry => entry.startsWith(".lock.dead."));
    expect(receipts).toHaveLength(2);
    expect(receipts.map(entry => fs.readFileSync(path.join(name, entry, "owner"), "utf8")).sort()).toEqual(["", "not-a-valid-owner"]);
  });
});
