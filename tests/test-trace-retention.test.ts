import { spawnSync } from "node:child_process";
import fs, { rmSync } from "node:fs";
import { rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { pathToFileURL } from "node:url";
import { expect, it, vi } from "vitest";
import { sweepStaleTestTemp } from "../scripts/test-temp.js";

const scratch = () => fs.mkdtempSync(join(tmpdir(), "history-"));
const cleanup = { recursive: true, force: true };

it.each(["session.jsonl", "followups.json.partial", "followups.json~", "journal-peer.json", "peer.json.delivered", "main-followups/peer.json"])(
  "keeps the original tree around a torn %s through each recursive removal API", async name => {
    const root = scratch();
    const file = join(root, "nested", name);
    fs.mkdirSync(dirname(file), { recursive: true });
    fs.writeFileSync(file, "{");
    const inode = fs.statSync(file).ino;
    const sibling = join(root, "context");
    fs.writeFileSync(sibling, "same fixture");
    rmSync(root, cleanup);
    await rm(pathToFileURL(root), cleanup);
    await new Promise<void>((resolve, reject) => fs.rm(Buffer.from(root), cleanup, error => error ? reject(error) : resolve()));
    expect(fs.statSync(file).ino).toBe(inode);
    expect(fs.readFileSync(file, "utf8")).toBe("{");
    expect(fs.readFileSync(sibling, "utf8")).toBe("same fixture");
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

it("refuses uncertain cleanup before delegating and still removes ordinary scratch", async () => {
  const root = scratch();
  const file = join(root, "session.jsonl");
  fs.writeFileSync(file, "");
  const listing = vi.spyOn(fs, "readdirSync").mockImplementationOnce(() => { throw new Error("unreadable"); });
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
    fs.writeFileSync(join(fixture, "session.jsonl"), '{"type":"session"}\\n');
    fs.writeFileSync(join(fixture, "followups.json"), '{"items":[');
    fs.writeSync(1, fixture);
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
  expect(fs.readFileSync(join(child.stdout, "session.jsonl"), "utf8")).toBe('{"type":"session"}\n');
  expect(fs.readFileSync(join(child.stdout, "followups.json"), "utf8")).toBe('{"items":[');
});
