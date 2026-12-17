import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { PassThrough } from "node:stream";
import { performance } from "node:perf_hooks";
import { syncBuiltinESMExports } from "node:module";
import { afterEach, expect, it, vi } from "vitest";
import { MeshBridge, RemoteBridgeSide, StoreBridgeSide, serveBridgeAgent } from "../src/mesh/bridge.js";
import { MESH_ARCHIVE_CONFIG, archiveFileName } from "../src/mesh/archive.js";
import { MeshStore, type MeshEvent } from "../src/mesh/store.js";

// Data-safety/performance regression: a quiet link's old destination mark must not
// monopolize the transport thread while searching mostly unrelated archived history.
const roots: string[] = [];
afterEach(() => {
  vi.restoreAllMocks();
  for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true });
});
const scratch = () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "bridge-recovery-scan-"));
  roots.push(root);
  return root;
};

const fixture = (count: number, days: number) => {
  const root = scratch(), archive = path.join(root, "history");
  const mark = 1_000_000;
  const from = { id: "fixture-writer", name: "writer", kind: "main" as const };
  let last!: MeshEvent;
  const expected: string[] = [];
  let archiveBytes = 0;
  for (let day = 0, index = 0; day < days; day++) {
    const directory = path.join(archive, "2026", "01", String(day + 1).padStart(2, "0"));
    fs.mkdirSync(directory, { recursive: true });
    const topics = new Map<string, MeshEvent[]>();
    const end = Math.floor(count * (day + 1) / days);
    while (index < end) {
      index++;
      const recovered = index === Math.floor(count / 3) || index === count - 1;
      const topic = `fixture.chatter.${index % 3}`;
      last = { id: `fixture-${index}`, sequence: mark + index, createdAt: Date.UTC(2026, 0, day + 1),
        topic, kind: "chatter", from, text: "unrelated event history", ...(recovered ? index === count - 1
          ? { id: `bridge-relay-receipt:spoke:original-${index}`, verification: "bridge" as const }
          : { data: { bridge: { from: "spoke", id: `original-${index}` } } } : {}) };
      if (recovered) expected.push(`original-${index}`);
      const rows = topics.get(topic) ?? [];
      rows.push(last);
      topics.set(topic, rows);
    }
    const files: Record<string, unknown> = {};
    for (const [topic, rows] of topics) {
      const name = archiveFileName(topic);
      const text = rows.map(row => JSON.stringify(row) + "\n").join("");
      archiveBytes += Buffer.byteLength(text);
      fs.writeFileSync(path.join(directory, name), text);
      files[name] = { lines: rows.length, firstSequence: rows[0]!.sequence, lastSequence: rows.at(-1)!.sequence, sha256: "fixture" };
    }
    fs.writeFileSync(path.join(directory, "SEAL.json"), JSON.stringify({ files }));
  }
  // Retention leaves only the head live, forcing the real archived-read path.
  fs.writeFileSync(path.join(root, "events.jsonl"), JSON.stringify(last) + "\n");
  fs.writeFileSync(path.join(root, "sequence"), String(last.sequence));
  fs.writeFileSync(path.join(root, MESH_ARCHIVE_CONFIG), JSON.stringify({ version: 1, dir: archive }));
  return { store: new MeshStore(root, 64 * 1024, 500), mark, head: last.sequence, expected, archiveBytes };
};

// Count native bytes, not requested buffer sizes or logical event telemetry.
// Avoid retaining mocks/results and keep async wrappers on their handles only:
// closed handles are not retained by the meter.
const archiveReadMeter = (root: string) => {
  const archive = path.join(root, "history") + path.sep;
  const isArchive = (file: unknown) => typeof file === "string" && file.startsWith(archive) && file.endsWith(".jsonl");
  const descriptors = new Set<number>();
  const native = { readFileSync: fs.readFileSync, readSync: fs.readSync,
    openSync: fs.openSync, closeSync: fs.closeSync, open: fs.promises.open };
  let insideFullRead = false;
  const meter = { archiveReads: 0, archiveReadBytes: 0, restore: () => {
    fs.readFileSync = native.readFileSync;
    fs.readSync = native.readSync;
    fs.openSync = native.openSync;
    fs.closeSync = native.closeSync;
    fs.promises.open = native.open;
    syncBuiltinESMExports();
  } };
  const record = (bytes: number) => { meter.archiveReads++; meter.archiveReadBytes += bytes; };
  fs.openSync = (...args) => {
    const fd = native.openSync(...args);
    if (isArchive(args[0])) descriptors.add(fd);
    else descriptors.delete(fd);
    return fd;
  };
  fs.closeSync = fd => { native.closeSync(fd); descriptors.delete(fd); };
  fs.readSync = ((...args: Parameters<typeof fs.readSync>) => {
    const bytes = native.readSync(...args);
    if (!insideFullRead && descriptors.has(args[0])) record(bytes);
    return bytes;
  }) as typeof fs.readSync;
  fs.readFileSync = ((...args: Parameters<typeof fs.readFileSync>) => {
    const parent = insideFullRead;
    insideFullRead = true;
    try {
      const result = native.readFileSync(...args);
      // A full-file call may delegate to readSync: count only the outer call.
      if (!parent && (isArchive(args[0]) || typeof args[0] === "number" && descriptors.has(args[0]))) {
        record(Buffer.byteLength(result));
      }
      return result;
    } finally { insideFullRead = parent; }
  }) as typeof fs.readFileSync;
  fs.promises.open = async (...args) => {
    const handle = await native.open(...args);
    if (isArchive(args[0])) {
      const read = handle.read;
      handle.read = (async (...readArgs: Parameters<typeof read>) => {
        const result = await Reflect.apply(read, handle, readArgs) as Awaited<ReturnType<typeof read>>;
        record(result.bytesRead);
        return result;
      }) as typeof handle.read;
    }
    return handle;
  };
  syncBuiltinESMExports();
  return meter;
};

// GitHub-hosted quarantine through 2026-12-23; auto-expires after that UTC date. Re-extended Dec 17:
// a public repository has no self-hosted pool; the hosted failure is rooted on a real hosted run by then.
// https://github.com/Smarty-Pants-Inc/smarty-dev/issues/20555
it.skipIf(
  process.env.RUNNER_ENVIRONMENT === "github-hosted" && Date.now() < Date.parse("2026-12-24T00:00:00Z")
)("recovers 770k old-mark positions across archived days within startup and slice budgets", async () => {
  const f = fixture(770_000, 15);
  const meter = archiveReadMeter(f.store.root);
  const ids: string[] = [];
  let cursor = f.mark, pages = 0, turns = 0, maxSliceMs = 0;
  let elapsedMs = 0;
  const started = performance.now();
  let previous = started, finished = false;
  // A check-phase heartbeat measures thread occupancy, not promise/microtask latency.
  const heartbeat = () => {
    const now = performance.now();
    maxSliceMs = Math.max(maxSliceMs, now - previous);
    previous = now;
    turns++;
    if (!finished) setImmediate(heartbeat);
  };
  setImmediate(heartbeat);
  try {
    const side = new StoreBridgeSide(f.store, "spoke");
    for (;;) {
      const page = await side.bridgedIds(cursor);
      pages++;
      ids.push(...page.ids);
      expect(page.through).toBeGreaterThan(cursor);
      cursor = page.through;
      if (page.done) break;
    }
  } finally {
    // Include the last synchronous interval even if EOF resolves in a microtask,
    // then drain the already-queued heartbeat before recording or restoring IO.
    maxSliceMs = Math.max(maxSliceMs, performance.now() - previous);
    finished = true;
    await new Promise<void>(resolve => setImmediate(resolve));
    elapsedMs = performance.now() - started;
    meter.restore();
  }
  // A fixed allowance for bounded read-ahead/boundary probes, never per page.
  // The fixture has 45 archive files; 10% generously exceeds 64 KiB per file.
  const archiveReadBudgetBytes = Math.floor(f.archiveBytes * 1.10);
  const { archiveReads, archiveReadBytes } = meter;
  console.log(JSON.stringify({ recoveryScale: { positions: 770_000, days: 15, pages, turns, archiveReads, archiveReadBytes,
    expectedArchiveBytes: f.archiveBytes, archiveReadBudgetBytes, elapsedMs, maxSliceMs } }));
  expect(cursor).toBe(f.head);
  expect(ids).toEqual(f.expected);
  expect.soft(archiveReadBytes).toBeLessThanOrEqual(archiveReadBudgetBytes);
  expect.soft(maxSliceMs).toBeLessThan(250);
  expect.soft(elapsedMs).toBeLessThanOrEqual(5_000);
  expect(turns).toBeGreaterThan(1);
}, 300_000);

it("returns advancing empty ID pages and yields transport callbacks before EOF", async () => {
  const f = fixture(30_003, 3);
  const toAgent = new PassThrough(), fromAgent = new PassThrough();
  const side = new StoreBridgeSide(f.store, "spoke");
  const serving = serveBridgeAgent(side, toAgent, fromAgent);
  const remote = new RemoteBridgeSide(fromAgent, toAgent, 1_000);
  try {
    const first = await remote.bridgedIds(f.mark);
    expect(first.done).toBe(false);
    expect(first.ids).toEqual([]);
    expect(first.through).toBeGreaterThan(f.mark);
    expect(first.through).toBeLessThan(f.head);
    // Old protocol-2 callers already accept short pages, including empty IDs.
    const seen = new Set(first.ids);
    let cursor = first.through;
    for (;;) {
      const page = await remote.bridgedIds(cursor);
      page.ids.forEach(id => seen.add(id));
      if (page.done) break;
      expect(page.through).toBeGreaterThan(cursor);
      cursor = page.through;
    }
    expect([...seen]).toEqual(f.expected);
  } finally {
    remote.close();
    toAgent.end();
    await serving;
  }
});

const recoveringBridge = (f: ReturnType<typeof fixture>, budgetMs = 60_000) => {
  const remote = new StoreBridgeSide(new MeshStore(scratch(), 64 * 1024, 500), "hub");
  const local = new StoreBridgeSide(f.store, "spoke");
  const cursorPath = path.join(scratch(), "cursor.json");
  const saved = JSON.stringify({ format: 1, local: "hub", remote: "spoke",
    toLocal: { after: 0, mark: f.mark }, toRemote: { after: f.head, mark: 0 } });
  fs.writeFileSync(cursorPath, saved);
  const logs: string[] = [];
  const bridge = new MeshBridge({ localName: "hub", remoteName: "spoke", local, remote, cursorPath,
    startDeadlineMs: budgetMs, log: line => logs.push(line) });
  return { bridge, local, logs, cursorPath, saved };
};

it("cancels recovery between pages without changing saved recovery coordinates", async () => {
  const f = fixture(30_003, 3), b = recoveringBridge(f);
  const read = b.local.bridgedIds.bind(b.local);
  let stop: Promise<void> | undefined;
  const spy = vi.spyOn(b.local, "bridgedIds").mockImplementation(async after => {
    const page = await read(after);
    setImmediate(() => { stop = b.bridge.stop(); });
    return page;
  });
  const started = performance.now();
  await expect(b.bridge.start()).rejects.toThrow(/cancelled|fenced/);
  await stop;
  expect(performance.now() - started).toBeLessThan(5_000);
  expect(spy).toHaveBeenCalledTimes(1);
  expect(fs.readFileSync(b.cursorPath, "utf8")).toBe(b.saved);
  expect(b.logs.join("\n")).toMatch(/recovery \(toLocal\): .*completed=false cancelled=true/);
});

it("checks the startup budget inside recovery, without granting readiness or rebasing the mark", async () => {
  const f = fixture(30_003, 3), b = recoveringBridge(f, 20);
  const read = b.local.bridgedIds.bind(b.local);
  vi.spyOn(b.local, "bridgedIds").mockImplementation(async after => {
    await new Promise(resolve => setTimeout(resolve, 25));
    return read(after);
  });
  try {
    await expect(b.bridge.start()).rejects.toThrow(/startup budget/);
    expect(fs.readFileSync(b.cursorPath, "utf8")).toBe(b.saved);
    expect(b.logs.join("\n")).toMatch(/completed=false cancelled=true/);
  } finally { await b.bridge.stop(); }
});

it("logs the complete archived bridge/relay recovery cost and leaves the destination mark unchanged", async () => {
  const f = fixture(30_003, 3), b = recoveringBridge(f);
  try {
    await b.bridge.start();
    expect(b.logs.join("\n")).toMatch(/recovery \(toLocal\): mark=1000000 horizon=1030003 pages=4 inspectedEvents=30003 eventBytes=\d+ maxSliceMs=\d+ matchingIds=2 elapsedMs=\d+ completed=true cancelled=false/);
    expect(JSON.parse(fs.readFileSync(b.cursorPath, "utf8")).toLocal.mark).toBe(f.mark);
  } finally { await b.bridge.stop(); }
});
