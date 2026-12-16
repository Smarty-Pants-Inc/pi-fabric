// test-reason: the stderr relay must keep a chunk whose append failed and write it once the file can be opened again,
// before end of input (the next chunk) and at end of input; only the real relay process against a file another
// real process holds shows that, and the failure is the operating system's, not an injected one.
import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { WORKER_STDERR_SCRIPT_RELAY } from "../src/agents/worker-stderr.js";

// The Windows relay is a real `node -e` process. Its per-chunk append can fail while the file is busy (Windows: the
// run directory is being renamed); the diagnostic bytes must still land, in order, once the file can be opened again.
//
// The contention is real and comes from another real process holding the file:
//   Linux:   the file is a copy of a program that is running; opening a running image for write fails with ETXTBSY
//            until that process exits.
//   Windows: a PowerShell process holds the file with FileShare.Read (no write sharing, so an append fails; reads still work for the
//            assertions); an open for append fails with a sharing violation (EBUSY)
//            until that process exits.
// Linux never fails an open because a directory is renamed (the old path is simply ENOENT), so the rename itself cannot
// be reproduced there; the held file is the same failing open. macOS has neither case, so the guard is skipped there.
const supported = process.platform === "linux" || process.platform === "win32";
const BUSY = new Set(["ETXTBSY", "EBUSY", "EPERM"]);
const TIMEOUT_MS = 30_000;
const WAIT_MS = 15_000;
// Larger than any pipe buffer: its write only completes once the relay has read everything before it, so the relay
// has attempted (and failed) every earlier chunk by then. No sleep decides that.
const FILLER = ("f".repeat(1023) + "\n").repeat(1024);

const until = async (what: string, done: () => boolean): Promise<void> => {
  const deadline = Date.now() + WAIT_MS;
  while (!done()) {
    if (Date.now() > deadline) throw new Error("timed out waiting for " + what);
    await new Promise(resolve => setTimeout(resolve, 5));
  }
};
const exited = (child: ChildProcess): Promise<void> => child.exitCode !== null || child.signalCode !== null
  ? Promise.resolve() : new Promise(resolve => child.once("exit", () => resolve()));
const write = (child: ChildProcess, data: string): Promise<void> => new Promise(resolve => child.stdin!.write(data, () => resolve()));

/** Another real process that holds `file`: opening it for append fails until release(). Proves the failure first. */
const hold = async (file: string): Promise<{ code: string; release: () => Promise<void> }> => {
  let holder: ChildProcess;
  if (process.platform === "win32") {
    holder = spawn("powershell.exe", ["-NoProfile", "-NonInteractive", "-Command",
      "$f=[IO.File]::Open($env:HOLD_FILE,'OpenOrCreate','ReadWrite','Read');[Console]::Out.WriteLine('held');[Console]::Out.Flush();[Console]::In.ReadLine()|Out-Null"],
    { stdio: ["pipe", "pipe", "inherit"], env: { ...process.env, HOLD_FILE: file }, windowsHide: true });
    await new Promise<void>((resolve, reject) => {
      holder.once("error", reject);
      holder.once("exit", () => reject(new Error("the holder exited before it held the file")));
      holder.stdout!.once("data", () => resolve());
    });
  } else {
    fs.copyFileSync("/bin/sh", file);
    fs.chmodSync(file, 0o755);
    // spawn is emitted once the program is running, which is what makes its image busy.
    holder = spawn(file, ["-c", "read held"], { argv0: "sh", stdio: ["pipe", "ignore", "ignore"] });
    await new Promise<void>((resolve, reject) => { holder.once("error", reject); holder.once("spawn", () => resolve()); });
  }
  let code = "";
  try { fs.appendFileSync(file, ""); } catch (error) { code = (error as NodeJS.ErrnoException).code ?? String(error); }
  if (!BUSY.has(code)) { holder.kill("SIGKILL"); throw new Error("the file is not busy while held: " + (code || "open succeeded")); }
  return {
    code,
    release: async () => {
      if (process.platform === "win32") holder.stdin!.end("\n"); else holder.kill("SIGKILL");
      await exited(holder);
      fs.appendFileSync(file, ""); // free again: throws if the holder still has it
    },
  };
};

const startRelay = (file: string, limit: number): ChildProcess => spawn(process.execPath, ["-e", WORKER_STDERR_SCRIPT_RELAY], {
  stdio: ["pipe", "ignore", "ignore"],
  env: { ...process.env, FABRIC_STDERR_RELAY_FILE: file, FABRIC_STDERR_RELAY_LIMIT: String(limit) },
});

// A failing case keeps its directory (the relay file and the held program) as evidence; only a passing one removes it.
const scratch = (): { root: string; file: string } => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "worker-stderr-relay-"));
  return { root, file: path.join(root, "worker-stderr.log") };
};
const appended = (file: string, base: number): string => fs.existsSync(file) ? fs.readFileSync(file).subarray(base).toString("utf8") : "";

describe("worker stderr script relay", () => {
  it("appends every chunk in order", async () => {
    const { root, file } = scratch();
    const child = startRelay(file, 1024);
    for (const chunk of ["one\n", "two\n"]) await write(child, chunk);
    child.stdin!.end();
    await exited(child);
    expect(fs.readFileSync(file, "utf8")).toBe("one\ntwo\n");
    fs.rmSync(root, { recursive: true, force: true });
  }, TIMEOUT_MS);

  it.skipIf(!supported)("appends a chunk that met a file held by another process once the file is free, before end of input", async () => {
    const { root, file } = scratch();
    const first = "held-first\n";
    const last = "after-release\n";
    const held = await hold(file);
    const base = fs.statSync(file).size;
    const child = startRelay(file, first.length + FILLER.length + last.length);
    try {
      await write(child, first);
      await write(child, FILLER); // returns after the relay read past `first`: it met the busy file
      expect(appended(file, base), "nothing can land while the file is held (" + held.code + ")").toBe("");
      await held.release();
      await write(child, last);
      // The input is still open: the bytes it could not write must come out with the next chunk, not at the end.
      await until("the held chunk to land before end of input", () => appended(file, base).endsWith(last));
      expect(child.exitCode).toBeNull();
      expect(appended(file, base)).toBe(first + FILLER + last);
      child.stdin!.end();
      await exited(child);
      expect(appended(file, base)).toBe(first + FILLER + last);
    } finally { child.kill("SIGKILL"); await held.release().catch(() => undefined); }
    fs.rmSync(root, { recursive: true, force: true });
  }, TIMEOUT_MS);

  it.skipIf(!supported)("appends a chunk that met a file held by another process at end of input", async () => {
    const { root, file } = scratch();
    const only = "held-until-the-end\n";
    const held = await hold(file);
    const base = fs.statSync(file).size;
    // The budget is exactly `only`: the relay discards the filler, so nothing but end of input can write the held chunk.
    const child = startRelay(file, only.length);
    try {
      await write(child, only);
      await write(child, FILLER); // returns after the relay read past `only`: it met the busy file
      expect(appended(file, base), "nothing can land while the file is held (" + held.code + ")").toBe("");
      await held.release();
      child.stdin!.end();
      await exited(child);
      expect(appended(file, base)).toBe(only);
    } finally { child.kill("SIGKILL"); await held.release().catch(() => undefined); }
    fs.rmSync(root, { recursive: true, force: true });
  }, TIMEOUT_MS);
});
