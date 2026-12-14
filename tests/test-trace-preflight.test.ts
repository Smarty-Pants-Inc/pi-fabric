import { spawnSync } from "node:child_process";
import fs from "node:fs";
import { tmpdir } from "node:os";
import { basename, join, resolve } from "node:path";
import { Worker } from "node:worker_threads";
import { expect, it } from "vitest";

// Inert bytes only. Check the actual mutation, not just a preload argument.
const check = `
  const fs = require('node:fs');
  const { join, basename } = require('node:path');
  const root = fs.realpathSync(require('node:os').tmpdir());
  const guard = process[Symbol.for('pi-fabric.test-deletion-guard')];
  if (!guard || guard.root !== root) throw new Error('Missing private trace guard');
  const dir = fs.mkdtempSync(join(root, 'preflight-'));
  const file = join(dir, 'sentinel.jsonl');
  fs.writeFileSync(file, '!', {flag: 'wx'});
  const {dev, ino} = fs.lstatSync(file, {bigint: true});
  fs.rmSync(dir, { recursive: true });
  if (fs.existsSync(dir)) throw new Error('Live removal suppressed');
  const pinned = fs.readdirSync(root).some(name => {
    if (!name.startsWith('kept-')) return false;
    const stat = fs.lstatSync(join(root, name, basename(dir), basename(file)), {bigint: true, throwIfNoEntry: false});
    return stat?.dev === dev && stat.ino === ino;
  });
  if (!pinned) throw new Error('Missing original inode');
`;

it("pins inert sentinels in Vitest, Node, Worker and Bun before review", async () => {
  const root = fs.realpathSync(tmpdir());
  const dir = fs.mkdtempSync(join(root, "preflight-"));
  const file = join(dir, "sentinel.jsonl");
  fs.writeFileSync(file, "!", { flag: "wx" });
  const { dev, ino } = fs.lstatSync(file, { bigint: true });
  fs.rmSync(dir, { recursive: true });
  expect(fs.existsSync(dir)).toBe(false);
  const kept = fs.readdirSync(root).filter(name => name.startsWith("kept-"))
    .map(name => join(root, name, basename(dir), basename(file))).find(name => fs.existsSync(name));
  expect(fs.lstatSync(kept!, { bigint: true })).toMatchObject({ dev, ino });
  const node = spawnSync(process.execPath, ["-e", check], { encoding: "utf8", timeout: 10_000 });
  expect(node.status, node.stderr).toBe(0);
  const worker = new Worker(check, { eval: true, execArgv: [] });
  expect(await new Promise<number>((done, fail) => {
    worker.once("error", fail);
    worker.once("exit", done);
  })).toBe(0);
  const fixture = fs.mkdtempSync(join(root, "bun-"));
  const bun = spawnSync("bun", ["--preload", resolve("tests/bun-trace-guard.mjs"), "-e", check], {
    env: { ...process.env, TMPDIR: fixture, TMP: fixture, TEMP: fixture }, encoding: "utf8", timeout: 10_000,
  });
  expect(bun.status, bun.stderr).toBe(0);
}, 30_000);
