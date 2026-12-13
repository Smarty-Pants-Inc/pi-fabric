import { spawnSync } from "node:child_process";
import fs, { rmSync } from "node:fs";
import { rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { expect, it, onTestFinished, vi } from "vitest";
import { sweepStaleTestTemp } from "../scripts/test-temp.js";

const scratch = () => fs.mkdtempSync(join(tmpdir(), "history-"));
const cleanup = { recursive: true, force: true };

it.each([
  "session.jsonl", "followups.json.partial", "followups.json~", "journal-peer.json", "journal-first.json.bak",
  "peer.delivered", "peer.json.delivered", "main-followups/peer.json", "main-followups/journal.json.delivered",
  "main-followups/routes/peer.json", "main-followups/successors/peer.json", "main-followups/rotations/peer.json.tmp",
  "main-restart.json", "main-delivery.json", "follow-ups/peer.json", "terminal-notices/peer.json",
  "main-followups/peer", "main-followups/routes/peer", "main-delivery/peer", "main-delivery/routes/peer",
])(
  "keeps the original tree around a torn %s through each teardown removal API", name => onTestFinished(async () => {
    const root = scratch();
    const file = join(root, "nested", name);
    fs.mkdirSync(dirname(file), { recursive: true });
    fs.writeFileSync(file, "!");
    const inode = fs.statSync(file).ino;
    const sibling = join(root, "context");
    fs.writeFileSync(sibling, "same fixture");
    rmSync(root, cleanup);
    await rm(pathToFileURL(root), cleanup);
    await new Promise<void>((resolve, reject) => fs.rm(Buffer.from(root), cleanup, error => error ? reject(error) : resolve()));
    // Node 24 still accepts recursive rmdir. The Node 26 types removed these overloads.
    const recursive = { recursive: true };
    (fs.rmdirSync as typeof fs.rmSync)(root, recursive);
    await (fs.promises.rmdir as typeof fs.promises.rm)(pathToFileURL(root), recursive);
    await new Promise<void>((resolve, reject) => (fs.rmdir as typeof fs.rm)(Buffer.from(root), recursive,
      error => error ? reject(error) : resolve()));
    expect(fs.statSync(file).ino).toBe(inode);
    expect(fs.readFileSync(file, "utf8")).toBe("!");
    expect(fs.readFileSync(sibling, "utf8")).toBe("same fixture");
  }));

it.each(["sync", "promise", "callback"])("pins the original inode and delegates a live %s removal", async api => {
  const root = scratch();
  const file = join(root, "events.jsonl");
  fs.writeFileSync(file, "sentinel");
  const { dev, ino } = fs.statSync(file, { bigint: true });
  if (api === "sync") rmSync(root, cleanup);
  else if (api === "promise") await rm(pathToFileURL(root), cleanup);
  else await new Promise<void>((resolve, reject) => fs.rm(Buffer.from(root), cleanup, error => error ? reject(error) : resolve()));
  expect(fs.existsSync(root)).toBe(false);
  const retained = fs.readdirSync(tmpdir()).filter(name => name.startsWith("kept-"))
    .map(name => join(tmpdir(), name, basename(root), basename(file))).filter(path => fs.existsSync(path));
  expect(retained).toHaveLength(1);
  expect(fs.statSync(retained[0]!, { bigint: true })).toMatchObject({ dev, ino });
  expect(fs.readFileSync(retained[0]!, "utf8")).toBe("sentinel");
});

it("records a trace-named link without traversing it when retiring a routed run", () => {
  const root = scratch();
  const runs = join(root, "pi-fabric-runs-closed");
  const link = join(runs, "link", "route-session.jsonl");
  const file = join(runs, "live", "route-session.jsonl");
  fs.mkdirSync(dirname(link), { recursive: true });
  fs.mkdirSync(dirname(file));
  fs.writeFileSync(file, "");
  const { dev, ino } = fs.lstatSync(file, { bigint: true });
  if (process.platform === "win32") fs.symlinkSync(dirname(file), link, "junction");
  else fs.symlinkSync("../live/route-session.jsonl", link);
  const target = fs.readlinkSync(link);
  rmSync(root, cleanup);
  expect(fs.existsSync(root)).toBe(false);
  const sourceName = join(basename(root), "pi-fabric-runs-closed", "link", "route-session.jsonl");
  const archives = fs.readdirSync(tmpdir()).filter(name => name.startsWith("kept-"))
    .map(name => join(tmpdir(), name)).filter(dir => fs.existsSync(join(dir, basename(root))));
  expect(archives).toHaveLength(1);
  const kept = archives[0]!;
  expect(fs.lstatSync(join(kept, sourceName), { throwIfNoEntry: false })).toBeUndefined();
  expect(fs.lstatSync(join(kept, basename(root), "pi-fabric-runs-closed", "live", basename(file)), { bigint: true })).toMatchObject({ dev, ino });
  const links = fs.readFileSync(join(kept, ".links.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
  expect(links).toContainEqual(expect.objectContaining({ sourceName, target }));
});

it("refuses cleanup when a trace link cannot be read", () => {
  const root = scratch();
  const link = join(root, "route-session.jsonl");
  fs.symlinkSync(scratch(), link, process.platform === "win32" ? "junction" : "dir");
  const read = vi.spyOn(fs, "readlinkSync").mockImplementationOnce(() => { throw new Error("unreadable link"); });
  try { expect(() => rmSync(root, cleanup)).toThrow(/cannot retain/); }
  finally { read.mockRestore(); }
  expect(fs.lstatSync(link).isSymbolicLink()).toBe(true);
});

it("cleans database sidecars and unrelated JSON files without retaining them as traces", () => {
  const root = scratch();
  for (const name of ["state.db", "state.db-journal", "state.db-wal", "state.db-shm", "state.json-journal",
    "restart-cache.json", "delivery-report.json"]) fs.writeFileSync(join(root, name), "scratch");
  rmSync(root, cleanup);
  expect(fs.existsSync(root)).toBe(false);
});

it("preserves a Pi session through a harness close with asynchronous removal retries", async () => {
  const { SessionManager } = await import("@earendil-works/pi-coding-agent");
  const { fauxAssistantMessage } = await import("@earendil-works/pi-ai");
  const root = scratch();
  const state = {
    root,
    close: async () => fs.promises.rm(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }),
  };
  const manager = SessionManager.create(state.root, join(state.root, "sessions"));
  manager.appendMessage({ role: "user", content: "synthetic request", timestamp: Date.now() });
  manager.appendMessage(fauxAssistantMessage("synthetic reply"));
  const file = manager.getSessionFile()!;
  const before = fs.readFileSync(file);
  onTestFinished(async () => {
    await state.close();
    expect(fs.readFileSync(file)).toEqual(before);
    expect(SessionManager.open(file).getEntries()).toEqual(manager.getEntries());
  });
});

it("keeps guard inspection out of product directory-read counters", () => {
  const released = join(scratch(), ".lock.released.fixture");
  fs.mkdirSync(released);
  fs.writeFileSync(join(released, "owner"), "sentinel");
  const stats = vi.spyOn(fs, "lstatSync");
  const reads = vi.spyOn(fs, "readdirSync");
  try {
    rmSync(released, cleanup);
    expect(fs.existsSync(released)).toBe(false);
    expect(reads).not.toHaveBeenCalled();
    expect(stats).not.toHaveBeenCalled();
  } finally { reads.mockRestore(); stats.mockRestore(); }
});

it("refuses uncertain cleanup before delegating and still removes ordinary scratch", async () => {
  const root = scratch();
  const file = join(root, "session.jsonl");
  fs.writeFileSync(file, "");
  // Exercise a real ambiguous directory entry, not a mock of the product's lstat.
  fs.writeFileSync(join(root, "ambiguous-\uFFFD"), "sentinel");
  await expect(rm(root, cleanup)).rejects.toThrow(/Refusing recursive cleanup/);
  expect(fs.statSync(file).size).toBe(0);
  const ordinary = scratch();
  fs.writeFileSync(join(ordinary, "scratch.txt"), "scratch");
  rmSync(ordinary, cleanup);
  expect(fs.existsSync(ordinary)).toBe(false);
});

it("does not clear the active journal if its original inode cannot be retained", () => {
  const journal = join(scratch(), "followups.json");
  fs.writeFileSync(journal, "pending");
  const linking = vi.spyOn(fs, "linkSync").mockImplementationOnce(() => { throw new Error("no hard links"); });
  try { expect(() => rmSync(journal, { force: true })).toThrow(/cannot retain/); }
  finally { linking.mockRestore(); }
  // A later live call must neither clear it nor silently claim that it did.
  expect(() => rmSync(journal, { force: true })).toThrow(/prior guard refusal/);
  expect(fs.readFileSync(journal, "utf8")).toBe("pending");
});

it("keeps journal revisions when an atomic update and confirmation retire their original names", () => {
  const root = scratch();
  const journal = join(root, "followups.json");
  fs.writeFileSync(journal, "first");
  fs.writeFileSync(`${journal}.tmp`, "second");
  fs.renameSync(`${journal}.tmp`, journal);
  expect(fs.readFileSync(journal, "utf8")).toBe("second");
  rmSync(journal, { force: true });
  expect(fs.existsSync(journal)).toBe(false);
  rmSync(root, cleanup);
  const directories = fs.readdirSync(tmpdir()).filter(name => name.startsWith("kept-"))
    .map(name => join(tmpdir(), name, basename(root))).filter(path => fs.existsSync(path));
  expect(directories).toHaveLength(1);
  const versions = fs.readdirSync(directories[0]!).map(name => join(directories[0]!, name));
  expect(versions.map(file => fs.readFileSync(file, "utf8")).sort()).toEqual(["first", "second"]);
});

it.each(["normal", "throw", "kill"])("keeps child traces through %s, owner cleanup and stale sweep", mode => {
  const base = scratch();
  const helper = new URL("../scripts/test-temp.ts", import.meta.url).href;
  const child = spawnSync(process.execPath, ["--input-type=module", "-e", `
    import fs from "node:fs";
    import { join } from "node:path";
    import { launcherTestTemp, cleanupIsolatedTestTemp } from ${JSON.stringify(helper)};
    const root = launcherTestTemp().TMPDIR;
    const fixture = fs.mkdtempSync(join(root, "fixture-"));
    fs.writeFileSync(join(fixture, "session.jsonl"), 'sentinel A');
    fs.writeFileSync(join(fixture, "followups.json"), 'sentinel B');
    fs.writeSync(1, fixture);
    process.once("exit", () => {
      fs.unlinkSync(join(fixture, "followups.json"));
      fs.rmSync(fixture, { recursive: true, force: true });
      cleanupIsolatedTestTemp();
    });
    if (process.argv[1] === "kill") process.kill(process.pid, "SIGKILL");
    if (process.argv[1] === "throw") throw new Error("synthetic failure");
  `, mode], { env: { ...process.env, TMPDIR: base, TMP: base, TEMP: base, RUNNER_TEMP: "" }, encoding: "utf8", timeout: 10_000 });
  expect(child.error).toBeUndefined();
  if (mode === "kill") {
    if (process.platform === "win32") expect(child.status).not.toBe(0);
    else expect(child.signal).toBe("SIGKILL");
  } else {
    expect(child.status, child.stderr).toBe(mode === "throw" ? 1 : 0);
    expect(child.stderr).toContain("TEST_TRACE_KEPT:");
    if (mode === "throw") expect(child.stderr).toContain("synthetic failure");
  }
  sweepStaleTestTemp(base, () => null);
  expect(fs.readFileSync(join(child.stdout, "session.jsonl"), "utf8")).toBe("sentinel A");
  expect(fs.readFileSync(join(child.stdout, "followups.json"), "utf8")).toBe("sentinel B");
});

it("does not delegate a live removal if another trace arrives while pinning", async () => {
  const root = scratch();
  const first = join(root, "session.jsonl");
  const late = join(root, "followups.json");
  fs.writeFileSync(first, "sentinel");
  const link = fs.linkSync;
  const linking = vi.spyOn(fs, "linkSync").mockImplementationOnce((source, destination) => {
    link(source, destination);
    fs.writeFileSync(late, "late sentinel");
  });
  try { await expect(rm(root, cleanup)).rejects.toThrow(/Refusing recursive cleanup/); }
  finally { linking.mockRestore(); }
  expect(fs.readFileSync(first, "utf8")).toBe("sentinel");
  expect(fs.readFileSync(late, "utf8")).toBe("late sentinel");
});

it("reuses the same linked inode across repeated retirements without merging distinct writers", () => {
  const root = scratch();
  const file = join(root, "events.jsonl");
  const source = join(root, "sentinel");
  fs.writeFileSync(source, "same bytes");
  const first = fs.statSync(source, { bigint: true }).ino;
  for (let i = 0; i < 4; i++) {
    fs.linkSync(source, file);
    fs.unlinkSync(file);
    expect(fs.existsSync(file)).toBe(false);
  }
  fs.writeFileSync(file, "same bytes");
  const second = fs.statSync(file, { bigint: true }).ino;
  expect(second).not.toBe(first);
  fs.linkSync(file, join(root, "events.jsonl.alias"));
  rmSync(root, cleanup);
  expect(fs.existsSync(root)).toBe(false);
  const folders = fs.readdirSync(tmpdir()).filter(name => name.startsWith("kept-"))
    .map(name => join(tmpdir(), name, basename(root))).filter(path => fs.existsSync(path));
  expect(folders).toHaveLength(1);
  const inodes = fs.readdirSync(folders[0]!).map(name => fs.statSync(join(folders[0]!, name), { bigint: true }).ino);
  expect(inodes.sort()).toEqual([first, second].sort());
});

it("stores identical verified copies once on a volume without hard links", () => {
  const root = scratch();
  for (const name of ["a", "b", "c"]) fs.writeFileSync(join(root, `${name}.jsonl`), name === "c" ? "second" : "first");
  const link = vi.spyOn(fs, "linkSync").mockImplementation(() => { throw Object.assign(new Error("no links"), { code: "EXDEV" }); });
  const copies = vi.spyOn(fs, "copyFileSync");
  try {
    rmSync(root, cleanup);
    expect(fs.existsSync(root)).toBe(false);
    expect(copies.mock.calls.map(([, target]) => fs.readFileSync(target, "utf8")).sort()).toEqual(["first", "second"]);
    expect(copies.mock.calls.every(([, , flags]) => flags === fs.constants.COPYFILE_EXCL)).toBe(true);
  } finally { link.mockRestore(); copies.mockRestore(); }
});

it.each(["copy", "mismatch", "volatile", "collision"])("verifies a create-only fallback before native removal: %s", async mode => {
  const root = scratch();
  const file = join(root, "session.jsonl");
  // Distinct bytes force a fresh exclusive copy in every fault-injection case.
  const sentinel = Buffer.concat([Buffer.from([0xff, 0]), Buffer.from(mode)]);
  fs.writeFileSync(file, sentinel);
  const copy = fs.copyFileSync;
  const link = vi.spyOn(fs, "linkSync").mockImplementationOnce(() => { throw Object.assign(new Error("no links"), { code: "EXDEV" }); });
  let saved = "";
  const copying = vi.spyOn(fs, "copyFileSync").mockImplementationOnce((source, destination, flags) => {
    saved = String(destination);
    if (mode === "collision") fs.writeFileSync(saved, "existing");
    copy(source, destination, flags);
    if (mode === "mismatch") fs.writeFileSync(saved, "wrong");
    if (mode === "volatile") { fs.appendFileSync(file, "!"); fs.appendFileSync(saved, "!"); }
  });
  try {
    if (mode === "copy") {
      await rm(root, { ...cleanup, maxRetries: 20, retryDelay: 100 });
      expect(fs.existsSync(root)).toBe(false);
      expect(fs.readFileSync(saved)).toEqual(sentinel);
    } else {
      await expect(rm(root, cleanup)).rejects.toThrow(/Refusing recursive cleanup/);
      await expect(rm(root, cleanup)).rejects.toThrow(/prior guard refusal/);
      expect(fs.readFileSync(file).subarray(0, sentinel.length)).toEqual(sentinel);
      if (mode === "collision") expect(fs.readFileSync(saved, "utf8")).toBe("existing");
    }
  } finally { copying.mockRestore(); link.mockRestore(); }
});

it("retains child pin manifests and opaque pins through a live parent removal", () => {
  const root = scratch();
  const child = join("child", "kept-first");
  const nested = join(child, "worker", "kept-second");
  const records = [join(child, "sentinel.jsonl"), join(child, ".pins"), join(nested, ".pins"), join(nested, "opaque")]
    .map((name, index) => {
      const path = join(root, name);
      fs.mkdirSync(dirname(path), { recursive: true });
      const bytes = Buffer.from([0xff, 0, index]);
      fs.writeFileSync(path, bytes, { flag: "wx" });
      const { dev, ino } = fs.lstatSync(path, { bigint: true });
      return { name, dev, ino, bytes };
    });
  rmSync(root, cleanup);
  expect(fs.existsSync(root)).toBe(false);
  const archives = fs.readdirSync(tmpdir()).filter(name => name.startsWith("kept-"))
    .map(name => join(tmpdir(), name, basename(root))).filter(path => fs.existsSync(path));
  expect(archives).toHaveLength(1);
  for (const { name, dev, ino, bytes } of records) {
    const saved = join(archives[0]!, name);
    expect(fs.lstatSync(saved, { bigint: true, throwIfNoEntry: false }), name).toMatchObject({ dev, ino });
    expect(fs.readFileSync(saved)).toEqual(bytes);
  }
});
