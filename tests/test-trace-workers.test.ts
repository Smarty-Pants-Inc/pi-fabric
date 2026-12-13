import { spawnSync } from "node:child_process";
import fs from "node:fs";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { Worker } from "node:worker_threads";
import { expect, it } from "vitest";

// Plain byte sentinels only. CommonJS eval workers do not run Node's --import preload.
const workerSource = `
  const fs = require('node:fs');
  const { workerData: { root, mode }, parentPort } = require('node:worker_threads');
  const { join } = require('node:path');
  if (!process[Symbol.for('pi-fabric.test-deletion-guard')]) throw new Error('Worker guard missing');
  const nested = join(root, 'nested');
  fs.mkdirSync(nested);
  const files = ['session.jsonl', 'followups.json', 'followups.json.delivered'];
  const ids = files.map((name, index) => {
    const file = join(nested, name);
    fs.writeFileSync(file, mode === 'partial' && !index ? Buffer.alloc(0) : Buffer.from([0xff, index]));
    const { dev, ino } = fs.statSync(file, { bigint: true });
    return { name, dev, ino };
  });
  parentPort.postMessage(ids);
  if (mode === 'exit') process.exit(23);
  if (mode === 'throw') throw new Error('stopped before cleanup');
  const options = { recursive: true, force: true };
  if (mode === 'refusal') {
    const link = fs.linkSync;
    fs.linkSync = () => { throw new Error('unavailable'); };
    require('node:assert/strict').throws(() => fs.rmSync(root, options), /cannot retain/);
    fs.linkSync = link;
    require('node:assert/strict').throws(() => fs.rmSync(root, options), /prior guard refusal/);
  } else if (mode === 'cleanup' || mode === 'partial') process.once('exit', () => fs.rmSync(root, options));
  else fs.rmSync(root, options);
`;

type Identity = { name: string; dev: bigint; ino: bigint };
const verify = (root: string, ids: Identity[], partial = false) => {
  expect(ids).toHaveLength(3);
  for (const [index, { name, dev, ino }] of ids.entries()) {
    const file = join(root, "nested", name);
    expect(fs.statSync(file, { bigint: true })).toMatchObject({ dev, ino });
    expect(fs.readFileSync(file)).toEqual(partial && !index ? Buffer.alloc(0) : Buffer.from([0xff, index]));
  }
};

it.each(["cleanup", "remove", "throw", "exit", "partial", "refusal"])("protects nested Worker sentinels through %s", async mode => {
  expect(Reflect.has(process, Symbol.for("pi-fabric.test-deletion-guard"))).toBe(true);
  const root = fs.mkdtempSync(join(tmpdir(), "thread-traces-"));
  const worker = new Worker(workerSource, { eval: true, workerData: { root, mode }, execArgv: [] });
  let ids: Identity[] = [];
  let failure: Error | undefined;
  worker.on("message", data => { ids = data; });
  worker.on("error", error => { failure = error as Error; });
  const status = await new Promise<number>(resolve => worker.once("exit", resolve));
  expect(failure?.message).toBe(mode === "throw" ? "stopped before cleanup" : undefined);
  expect(status).toBe(mode === "exit" ? 23 : mode === "throw" ? 1 : 0);
  if (mode !== "remove") return verify(root, ids, mode === "partial");
  expect(fs.existsSync(root)).toBe(false);
  const kept = fs.readdirSync(tmpdir()).filter(name => name.startsWith("kept-"))
    .map(name => join(tmpdir(), name, basename(root))).filter(file => fs.existsSync(file));
  expect(kept).toHaveLength(1);
  verify(kept[0]!, ids);
});

it("preserves test-owned names in an eval Worker inside a guarded Node child", () => {
  const root = fs.mkdtempSync(join(tmpdir(), "child-thread-traces-"));
  const result = spawnSync(process.execPath, ["--expose-gc", "-e", `
    const { Worker } = require('node:worker_threads');
    if (!process[Symbol.for('pi-fabric.test-deletion-guard')]) throw new Error('Child guard missing');
    const worker = new Worker(${JSON.stringify(workerSource)}, { eval: true, workerData: { root: process.argv[1], mode: 'cleanup' } });
    worker.once('message', ids => process.stdout.write(JSON.stringify(ids, (_, v) => typeof v === 'bigint' ? String(v) : v)));
  `, root], { encoding: "utf8", timeout: 10_000 });
  expect(result.status, result.stderr).toBe(0);
  verify(root, JSON.parse(result.stdout, (key, value) => key === "dev" || key === "ino" ? BigInt(value) : value));
});
