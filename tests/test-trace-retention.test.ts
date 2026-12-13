import { spawnSync } from "node:child_process";
import fs, { rmSync } from "node:fs";
import { rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { expect, it, vi } from "vitest";
import { removeAfterPinning } from "../scripts/test-traces.js";
import { sweepStaleTestTemp } from "../scripts/test-temp.js";

const scratch = () => fs.mkdtempSync(join(tmpdir(), "history-"));
const cleanup = { recursive: true, force: true };

it.each([
  "session.jsonl", "followups.json.partial", "followups.json~", "journal-peer.json", "journal-first.json.bak",
  "peer.delivered", "peer.json.delivered", "main-followups/peer.json", "main-followups/journal.json.delivered",
  "main-followups/routes/peer.json", "main-followups/successors/peer.json", "main-followups/rotations/peer.json.tmp",
  "main-restart.json", "main-delivery.json", "follow-ups/peer.json", "terminal-notices/peer.json",
])(
  "keeps the original tree around a torn %s through each recursive removal API", async name => {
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
  await state.close();
  expect(fs.readFileSync(file)).toEqual(before);
  expect(SessionManager.open(file).getEntries()).toEqual(manager.getEntries());
});

it("keeps guard inspection out of product directory-read counters", () => {
  const released = join(scratch(), ".lock.released.fixture");
  fs.mkdirSync(released);
  fs.writeFileSync(join(released, "owner"), "sentinel");
  const reads = vi.spyOn(fs, "readdirSync");
  try {
    rmSync(released, cleanup);
    expect(fs.existsSync(released)).toBe(false);
    expect(reads).not.toHaveBeenCalled();
  } finally { reads.mockRestore(); }
});

it("refuses uncertain cleanup before delegating and still removes ordinary scratch", async () => {
  const root = scratch();
  const file = join(root, "session.jsonl");
  fs.writeFileSync(file, "");
  const listing = vi.spyOn(fs, "lstatSync").mockImplementationOnce(() => { throw new Error("unreadable"); });
  try { await expect(rm(root, cleanup)).rejects.toThrow(/Refusing recursive cleanup/); }
  finally { listing.mockRestore(); }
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
  // A later cleanup in this same attempt must not get a second chance to clear it.
  rmSync(journal, { force: true });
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
  const versions = fs.readdirSync(tmpdir()).filter(name => name.startsWith("kept-"))
    .map(name => join(tmpdir(), name, basename(root), basename(journal))).filter(file => fs.existsSync(file));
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
    process.once("exit", () => fs.unlinkSync(join(fixture, "followups.json")));
    try {
      if (process.argv[1] === "kill") process.kill(process.pid, "SIGKILL");
      if (process.argv[1] === "throw") throw new Error("synthetic failure");
    } finally {
      fs.rmSync(fixture, { recursive: true, force: true });
      cleanupIsolatedTestTemp();
    }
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

it("does not delegate a marked removal if another trace arrives while pinning", async () => {
  const root = scratch();
  const first = join(root, "session.jsonl");
  const late = join(root, "followups.json");
  fs.writeFileSync(first, "sentinel");
  const link = fs.linkSync;
  const linking = vi.spyOn(fs, "linkSync").mockImplementationOnce((source, destination) => {
    link(source, destination);
    fs.writeFileSync(late, "late sentinel");
  });
  try { await expect(rm(root, removeAfterPinning)).rejects.toThrow(/Refusing recursive cleanup/); }
  finally { linking.mockRestore(); }
  expect(fs.readFileSync(first, "utf8")).toBe("sentinel");
  expect(fs.readFileSync(late, "utf8")).toBe("late sentinel");
});

it.each(["copy", "mismatch", "volatile", "collision"])("verifies a create-only fallback before native removal: %s", async mode => {
  const root = scratch();
  const file = join(root, "session.jsonl");
  const sentinel = Buffer.from([0xff, 0]);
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
      await rm(root, { ...removeAfterPinning, maxRetries: 20, retryDelay: 100 });
      expect(fs.existsSync(root)).toBe(false);
      expect(fs.readFileSync(saved)).toEqual(sentinel);
    } else {
      await expect(rm(root, removeAfterPinning)).rejects.toThrow(/Refusing recursive cleanup/);
      rmSync(root, cleanup);
      expect(fs.readFileSync(file).subarray(0, 2)).toEqual(sentinel);
      if (mode === "collision") expect(fs.readFileSync(saved, "utf8")).toBe("existing");
    }
  } finally { copying.mockRestore(); link.mockRestore(); }
});
