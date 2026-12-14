// test-reason: the stderr relay must keep a chunk whose append failed and write it on the next append;
// only the real relay process with an injected append failure shows the retained chunk.
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WORKER_STDERR_SCRIPT_RELAY } from "../src/agents/worker-stderr.js";

// The Windows relay is a real `node -e` process. Its per-chunk append can fail while the run directory is being
// renamed; the diagnostic bytes must still land, in order, once the file can be opened again.
const roots: string[] = [];
afterEach(() => { for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true }); });

const relay = async (chunks: string[], preload?: string): Promise<string> => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "worker-stderr-relay-"));
  roots.push(root);
  const file = path.join(root, "worker-stderr.log");
  const child = spawn(process.execPath, [...(preload ? ["-r", path.resolve(preload)] : []), "-e", WORKER_STDERR_SCRIPT_RELAY], {
    stdio: ["pipe", "ignore", "ignore"],
    env: { ...process.env, FABRIC_STDERR_RELAY_FILE: file, FABRIC_STDERR_RELAY_LIMIT: String(1024) },
  });
  const exited = new Promise<void>(resolve => child.once("exit", () => resolve()));
  for (const chunk of chunks) await new Promise<void>(resolve => child.stdin!.write(chunk, () => resolve()));
  child.stdin!.end();
  await exited;
  return fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "";
};

describe("worker stderr script relay", () => {
  it("appends every chunk in order", async () => {
    expect(await relay(["one\n", "two\n"])).toBe("one\ntwo\n");
  });

  it("keeps a chunk whose open failed busy and appends it before the next one", async () => {
    expect(await relay(["one\n", "two\n"], "tests/fixtures/fail-first-append.cjs")).toBe("one\ntwo\n");
  });

  it("keeps a final chunk whose open failed busy", async () => {
    expect(await relay(["only\n"], "tests/fixtures/fail-first-append.cjs")).toBe("only\n");
  });
});
