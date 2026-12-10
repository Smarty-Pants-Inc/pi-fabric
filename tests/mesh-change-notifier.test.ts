import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { afterEach, describe, expect, it, vi } from "vitest";
import { watchBridgeStore, type BridgeChange } from "../src/mesh/change-notifier.js";

// The notifier's cost per filesystem event, and the notifications it must keep. Real directory
// watches on a scratch root: no fake watcher stands between the writes and the callback.
const cleanups: Array<() => void> = [];
afterEach(() => {
  vi.restoreAllMocks();
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});
const settle = () => sleep(140);
const until = async (check: () => boolean, timeoutMs = 3_000) => {
  const deadline = performance.now() + timeoutMs;
  while (!check() && performance.now() < deadline) await sleep(5);
  expect(check()).toBe(true);
};
const CHILDREN = ["host-leases", "participants"] as const;
// Windows reports a file created, removed or renamed inside a child directory to the root watch
// too, as a change under the child directory's own name: its last write-time moved
// (ReadDirectoryChangesW, FILE_NOTIFY_CHANGE_LAST_WRITE). Node documents that a moved directory's
// own watch emits nothing there, so the root watch is the only place a replaced child directory
// shows up, and it keeps its rebind check and its notification for that name.
const windows = process.platform === "win32";
const fixture = (children: readonly string[] = CHILDREN) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "fabric-change-notifier-"));
  cleanups.push(() => fs.rmSync(root, { force: true, recursive: true }));
  for (const child of children) fs.mkdirSync(path.join(root, child));
  const changes: BridgeChange[] = [];
  const failures: Error[] = [];
  cleanups.push(watchBridgeStore(root, kind => changes.push(kind), error => failures.push(error)));
  return { root, changes, failures };
};
/** The store's own replace: stage beside the target, then rename over it. */
const replace = (file: string, text: string): void => {
  const staging = `${file}.${process.pid}.${Math.random().toString(16).slice(2)}.tmp`;
  fs.writeFileSync(staging, text);
  fs.renameSync(staging, file);
};
/** Each replace must be followed by its own notification: none may ride on an earlier one. */
const expectNotified = async (changes: BridgeChange[], file: string): Promise<void> => {
  await settle();
  changes.length = 0;
  replace(file, `${performance.now()}`);
  await until(() => changes.includes("presence"));
};

describe("mesh change notifier", () => {
  it("notifies every lease and participant replace without a stat of the directory", async () => {
    const f = fixture();
    const rootEvents: string[] = [];
    if (windows) {
      const probe = fs.watch(f.root, (event, name) => rootEvents.push(`${event} ${name}`));
      cleanups.push(() => probe.close());
    }
    const stats = vi.spyOn(fs, "statSync");
    const directories = new Set(CHILDREN.map(child => path.join(f.root, child)));
    const directoryStats = () => stats.mock.calls.filter(([target]) => directories.has(String(target))).length;
    for (const child of CHILDREN) {
      for (let index = 0; index < 20; index++) {
        const before = f.changes.length;
        replace(path.join(f.root, child, `${index % 4}.json`), `${index}`);
        await until(() => f.changes.length > before);
      }
    }
    await settle();
    expect(f.changes.filter(kind => kind === "presence").length).toBeGreaterThanOrEqual(40);
    if (windows) expect(rootEvents).toContain("change host-leases");
    else expect(directoryStats()).toBe(0);
    expect(f.failures).toEqual([]);
  });

  it("drops staging, lock and gate names that no consumer reads", async () => {
    const f = fixture();
    await settle();
    f.changes.length = 0;
    for (const child of CHILDREN) {
      for (const name of ["a.json.123.0f0f.tmp", ".unlease-0f0f.tmp", "a.lock", "a.dead", ".additions"]) {
        fs.writeFileSync(path.join(f.root, child, name), "staged");
        fs.rmSync(path.join(f.root, child, name));
      }
    }
    await settle();
    if (!windows) expect(f.changes).toEqual([]);
    await expectNotified(f.changes, path.join(f.root, "host-leases", "a.json"));
    expect(f.failures).toEqual([]);
  });

  it("follows a child directory that was moved aside and created again", async () => {
    const f = fixture();
    for (const child of CHILDREN) {
      const directory = path.join(f.root, child);
      await expectNotified(f.changes, path.join(directory, "a.json"));
      await settle();
      f.changes.length = 0;
      const aside = path.join(f.root, `${child}.aside`);
      fs.renameSync(directory, aside);
      fs.mkdirSync(directory);
      // The replacement itself is a presence change: consumers re-read the snapshot.
      await until(() => f.changes.includes("presence"));
      // A write in the NEW directory is seen only if the watch moved to it.
      await expectNotified(f.changes, path.join(directory, "b.json"));
      await settle();
      f.changes.length = 0;
      replace(path.join(aside, "a.json"), "old directory");
      await settle();
      expect(f.changes).toEqual([]);
    }
    expect(f.failures).toEqual([]);
  });

  it("picks up a child directory created after the watch started", async () => {
    const f = fixture([]);
    for (const child of CHILDREN) {
      await settle();
      f.changes.length = 0;
      fs.mkdirSync(path.join(f.root, child));
      await until(() => f.changes.includes("presence"));
      await expectNotified(f.changes, path.join(f.root, child, "a.json"));
    }
    expect(f.failures).toEqual([]);
  });

  it("keeps the root notifications", async () => {
    const f = fixture();
    for (const [name, kind] of [["events.jsonl", "events"], ["generation", "events"], ["state.json", "presence"]] as const) {
      await settle();
      f.changes.length = 0;
      replace(path.join(f.root, name), name);
      await until(() => f.changes.includes(kind));
    }
    expect(f.failures).toEqual([]);
  });

  // Windows refuses to rename a directory while a handle is open below it (EPERM), and the
  // notifier's two child watches are such handles: the root cannot be moved aside there.
  it.skipIf(windows)("fails when the root is replaced", async () => {
    const f = fixture();
    const aside = `${f.root}.aside`;
    cleanups.push(() => fs.rmSync(aside, { force: true, recursive: true }));
    fs.renameSync(f.root, aside);
    fs.mkdirSync(f.root);
    await until(() => f.failures.length === 1);
    expect(f.failures[0]!.message).toContain("mesh root was removed or replaced");
  });
});
