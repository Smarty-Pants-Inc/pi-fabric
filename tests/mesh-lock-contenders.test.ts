import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { buildSync } from "esbuild";
import { expect, it } from "vitest";
import { importMeshState } from "../src/mesh/backend-migration.js";
import { MeshStore } from "../src/mesh/store.js";
// Data-safety probe for L01/L02: real CAS claims plus the FILE control/event carrier, not FIFO order.
const CHILD = `
const { MeshStore, isMeshLockTimeout } = await import(process.argv[1]);
const [root, stateBackend, writer] = process.argv.slice(2);
const store = new MeshStore(root, 65536, 1000, { stateBackend, lockTimeoutMs: 9000 });
const from = { id: writer, name: writer, kind: "agent" };
const report = { pid: process.pid, claimed: [], published: [], conflicts: [], waits: [], timeout: null };
let phase, key;
async function timed(operation) {
  const started = performance.now();
  try { return await operation(); } finally { report.waits.push(performance.now() - started); }
}
store.get("warm", { fresh: true });
const go = new Promise(resolve => process.stdin.once("data", resolve));
process.stdout.write("ready\\n");
await go;
process.stdin.pause();
try {
  for (let round = 0; round < 4; round++) for (const suffix of [writer + "/" + round, "race/" + round]) {
    key = "claim/" + suffix;
    const value = { key, writer, payload: "BEGIN:λ:" + key + ":" + "x".repeat(256) + ":END" };
    phase = "claim";
    try { await timed(() => store.put({ key, value, identity: from, ifVersion: 0 })); }
    catch (error) {
      if (suffix.startsWith("race/") && error.message.startsWith("Mesh compare-and-swap failed for " + key + ": expected version 0, found ") && /found [1-9][0-9]*$/.test(error.message)) {
        report.conflicts.push(key); continue;
      }
      throw error;
    }
    report.claimed.push(value);
    phase = "publish";
    const event = await timed(() => store.publish({ topic: "fabric.control", kind: "claim", from, data: value }));
    report.published.push({ key, id: event.id });
  }
} catch (error) {
  if (!isMeshLockTimeout(error) || error.foreignCode) throw error;
  report.timeout = { phase, key, code: error.code, name: error.name };
} finally { store.closeState(); }
process.stdout.write(JSON.stringify(report) + "\\n");
`;
type Claim = { key: string; writer: string; payload: string };
type Report = { pid: number; claimed: Claim[]; published: { key: string; id: string }[];
  conflicts: string[]; waits: number[]; timeout: null | { phase: string; key: string; code: string; name: string } };

function childResultSucceeded(code: number | null, stderr: string): boolean {
  return code === 0 && stderr
    .replace(/^hosted-only \(outside-temp deletion reporting\): push and let CI run it\r?\n/gm, "")
    .replace(/^\[pi-fabric\] FABRIC_MESH_STATE_ACL_ADVISORY: [^\r\n]*(?:\r?\n|$)/gm, "") === "";
}

it("child result gate ignores only mesh ACL advisory lines and the exact deletion guard announcement", () => {
  const advisory = "[pi-fabric] FABRIC_MESH_STATE_ACL_ADVISORY: ";
  const guard = "hosted-only (outside-temp deletion reporting): push and let CI run it";
  expect(childResultSucceeded(0, guard + "\n")).toBe(true);
  expect(childResultSucceeded(0, guard + "\r\n")).toBe(true);
  expect(childResultSucceeded(0, guard + "\n" + advisory + "read-only state\n")).toBe(true);
  expect(childResultSucceeded(0, advisory + "read-only state\n" + guard + "\n")).toBe(true);
  expect(childResultSucceeded(0, guard + "\nother diagnostic\n")).toBe(false);
  expect(childResultSucceeded(0, guard + "\n \t\n")).toBe(false);
  expect(childResultSucceeded(0, "other " + guard + "\n")).toBe(false);
  expect(childResultSucceeded(0, guard + " other\n")).toBe(false);
  expect(childResultSucceeded(0, guard)).toBe(false);
  expect(childResultSucceeded(1, guard + "\n")).toBe(false);
  expect(childResultSucceeded(null, guard + "\n")).toBe(false);
  expect(childResultSucceeded(0, advisory + "read-only state\n")).toBe(true);
  expect(childResultSucceeded(0, advisory + "one\r\n" + advisory + "two")).toBe(true);
  expect(childResultSucceeded(0, advisory + "read-only state\nother diagnostic")).toBe(false);
  expect(childResultSucceeded(0, advisory + "read-only state\n \t\n")).toBe(false);
  expect(childResultSucceeded(0, "other " + advisory + "read-only state")).toBe(false);
  expect(childResultSucceeded(1, advisory + "read-only state\n")).toBe(false);
});

it.each(["file", "sqlite"] as const)("16 real %s-state contenders preserve CAS claims and FILE publications", async stateBackend => {
  const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "mesh-contenders-"));
  const root = path.join(scratch, "mesh");
  const module = path.join(scratch, "child.mjs");
  const children: ReturnType<typeof spawn>[] = [], exits: Promise<void>[] = [];
  let store: MeshStore | undefined;
  try {
    fs.mkdirSync(root);
    if (stateBackend === "sqlite") await importMeshState(root);
    store = new MeshStore(root, 65536, 1000, { stateBackend });
    await store.put({ key: "warm", value: true, identity: { id: "setup", name: "setup", kind: "agent" } });
    store.closeState(); store = undefined;
    buildSync({ stdin: { contents: 'export { MeshStore } from "./src/mesh/store.ts"; export { isMeshLockTimeout } from "./src/core/atomic-write.ts";',
      resolveDir: process.cwd() }, bundle: true, platform: "node", format: "esm", outfile: module });
    const ready: Promise<void>[] = [];
    const reports = Array.from({ length: 16 }, (_, index) => {
      const child = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", "--input-type=module", "-e", CHILD,
        pathToFileURL(module).href, root, stateBackend, "writer-" + index], { stdio: ["pipe", "pipe", "pipe"], timeout: 45000,
        env: { ...process.env, PI_FABRIC_MESH_STATE_BACKEND: stateBackend, PI_FABRIC_LOCK_STATS: "1", PI_CODING_AGENT_DIR: scratch } });
      children.push(child);
      let stdout = "", stderr = "";
      ready.push(new Promise<void>((resolve, reject) => {
        child.stdout!.on("data", chunk => { stdout += chunk; if (stdout.startsWith("ready\n")) resolve(); });
        child.once("error", reject); child.once("close", () => reject(new Error("exited before barrier: " + stderr)));
      }));
      child.stderr!.on("data", chunk => { stderr += chunk; });
      exits.push(new Promise(resolve => child.once("close", () => resolve())));
      return new Promise<Report>((resolve, reject) => {
        child.once("error", reject);
        child.once("close", code => childResultSucceeded(code, stderr) ? resolve(JSON.parse(stdout.trim().split("\n").at(-1)!))
          : reject(new Error("child " + index + " exit " + code + ": " + stderr)));
      });
    });
    const completed = Promise.all(reports); void completed.catch(() => undefined);
    await Promise.all(ready); // All sixteen processes are live before any begins its workload.
    children.forEach(child => child.stdin!.end("go\n"));
    const results = await completed;
    expect(new Set(results.map(result => result.pid)).size).toBe(16);
    store = new MeshStore(root, 65536, 1000, { stateBackend });
    const claims = results.flatMap(result => result.claimed), published = results.flatMap(result => result.published);
    expect(claims.length).toBeGreaterThan(0);
    expect(new Set(claims.map(claim => claim.key)).size).toBe(claims.length);
    const entries = store.listAll("claim/", { fresh: true });
    expect(entries.map(entry => entry.value)).toEqual(claims.sort((a, b) => a.key.localeCompare(b.key)));
    for (const entry of entries) expect(entry.version).toBeGreaterThan(0);
    const events = store.read({ topic: "fabric.control", limit: 1000 });
    expect(events.map(event => event.id).sort()).toEqual(published.map(event => event.id).sort());
    expect(new Set(events.map(event => event.id)).size).toBe(events.length);
    for (const event of events) expect(event.data).toEqual(claims.find(claim => claim.key === (event.data as Claim).key));
    for (const result of results) {
      if (!result.timeout) expect(result.claimed.length + result.conflicts.length).toBe(8);
      for (const claim of result.claimed) if (!result.published.some(event => event.key === claim.key))
        expect(result.timeout).toMatchObject({ phase: "publish", key: claim.key });
    }
    const stats = fs.readdirSync(path.join(root, "lock-stats")).filter(name => name.endsWith(".json"))
      .map(name => JSON.parse(fs.readFileSync(path.join(root, "lock-stats", name), "utf8"))).filter(stat => results.some(result => result.pid === stat.pid));
    expect(stats).toHaveLength(16);
    const maxWaitMs = Math.max(...stats.flatMap(stat => stat.minutes.flatMap((minute: { classes: Record<string, { waitMaxMs: number }> }) => Object.values(minute.classes).map(bucket => bucket.waitMaxMs))));
    const maxOperationMs = Math.max(...results.flatMap(result => result.waits));
    console.log(JSON.stringify({ stateBackend, processes: 16, claims: claims.length, publications: events.length, timeouts: results.filter(result => result.timeout).length, maxWaitMs, maxOperationMs, budgetMs: 10000 }));
    expect(maxWaitMs, "FIFO KEEP trigger: acquisition exceeded 10s").toBeLessThanOrEqual(10000);
    expect(maxOperationMs, "FIFO KEEP trigger: operation exceeded 10s").toBeLessThanOrEqual(10000);
  } finally {
    children.forEach(child => { if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL"); });
    await Promise.all(exits); store?.closeState(); fs.rmSync(scratch, { recursive: true, force: true });
  }
}, 60000);

const FILE_FIFO_REAL_1S_CHILD = `
const fs = await import("node:fs");
const path = await import("node:path");
const { MeshStore, isMeshLockTimeout, meshLockQueueDirectory } = await import(process.argv[1]);
const [root, writer, pauseMarker] = process.argv.slice(2);
const store = new MeshStore(root, 65536, 1000, { stateBackend: "file", lockTimeoutMs: 1000 });
const sleepCell = new Int32Array(new SharedArrayBuffer(4));
const ticketPattern = /^\\d{24}-\\d+-[a-f0-9-]+$/;
const queueDir = meshLockQueueDirectory(root);
fs.mkdirSync(path.dirname(queueDir), { recursive: true, mode: 0o700 });
fs.mkdirSync(queueDir, { recursive: true, mode: 0o700 });
const report = { pid: process.pid, writer, completed: 0, typedTimeouts: 0, intervals: [], timeouts: [] };
let watchedTicket = null;
const ownTickets = () => {
  try {
    return fs.readdirSync(queueDir).filter(name => ticketPattern.test(name) && name.split("-")[1] === String(process.pid)).sort();
  } catch { return []; }
};
// The queue directory carries the real FIFO order: each ticket name starts with its hrtime.
// A waiting attempt lives in the directory for its whole wait, so a directory watch sees its ticket.
const queueWatcher = fs.watch(queueDir, { persistent: false }, () => {
  const own = ownTickets();
  if (own.length > 0) watchedTicket = own.at(-1);
});
const go = new Promise(resolve => process.stdin.once("data", resolve));
process.stdout.write("ready " + process.pid + "\\n");
await go;
process.stdin.pause();
try {
  for (let i = 0; i < 100; i++) {
    const id = writer + "/" + i;
    const arrivedAt = process.hrtime.bigint();
    watchedTicket = null;
    try {
      await store.exclusive(() => {
        const start = process.hrtime.bigint();
        // While the lock is held, .lock/owner names our token and our own receipt (if the queue
        // still counts us) plus every waiter's receipt are readable from the queue directory.
        const ownerToken = fs.readFileSync(root + "/.lock/owner", "utf8").split("\\n")[0];
        const queueAtStart = fs.readdirSync(queueDir).filter(name => ticketPattern.test(name)).sort();
        const ownTicket = queueAtStart.find(name => name.endsWith("-" + process.pid + "-" + ownerToken)) ?? null;
        // Pause one holder once roughly 300 commits (20 writers x 15) are done.
        if (pauseMarker && writer === "writer-0" && i === 15) {
          // Publish the pid atomically: the parent never reads a created-but-empty marker.
          fs.writeFileSync(pauseMarker + ".tmp", String(process.pid), { flag: "wx" });
          fs.renameSync(pauseMarker + ".tmp", pauseMarker);
          process.kill(process.pid, "SIGSTOP");
        }
        Atomics.wait(sleepCell, 0, 0, i % 5 + 1);
        fs.appendFileSync(root + "/committed", id + "\\n");
        report.intervals.push({ id, arrivedAt: arrivedAt.toString(), start: start.toString(), end: process.hrtime.bigint().toString(),
          ticket: ownTicket ?? watchedTicket, bypassed: ownTicket === null, queueAtStart });
      }, 1000);
      report.completed++;
    } catch (error) {
      if (!isMeshLockTimeout(error)) throw error;
      report.typedTimeouts++;
      report.timeouts.push({ id, arrivedAt: arrivedAt.toString(), timedOutAt: process.hrtime.bigint().toString(),
        ticket: watchedTicket, code: error.code, name: error.name });
    }
  }
} finally {
  queueWatcher.close();
  store.closeState();
  process.stdout.write(JSON.stringify(report) + "\\n");
}
`;

async function runFileFifoReal1s(pauseHolder: boolean): Promise<void> {
  const BUDGET_MS = 1000;
  const MIN_HOLD_OVERLAP_MS = 750;
  const PAUSE_MS = 1200;
  type FifoReport = { pid: number; writer: string; completed: number; typedTimeouts: number;
    intervals: { id: string; arrivedAt: string; start: string; end: string; ticket: string | null; bypassed: boolean;
      queueAtStart: string[] }[];
    timeouts: { id: string; arrivedAt: string; timedOutAt: string; ticket: string | null; code?: string; name?: string }[] };
  const scratch = fs.mkdtempSync(path.join(os.tmpdir(), "mesh-file-fifo-real-1s-"));
  const root = path.join(scratch, "mesh"), module = path.join(scratch, "child.mjs");
  const pauseMarker = pauseHolder ? path.join(scratch, "pause-holder") : undefined;
  const children: ReturnType<typeof spawn>[] = [], exits: Promise<void>[] = [], ready: Promise<number>[] = [];
  try {
    fs.mkdirSync(root);
    buildSync({ stdin: { contents: 'export { MeshStore } from "./src/mesh/store.ts"; export { isMeshLockTimeout } from "./src/core/atomic-write.ts"; export { meshLockQueueDirectory } from "./src/mesh/lock-queue.ts";',
      resolveDir: process.cwd() }, bundle: true, platform: "node", format: "esm", outfile: module });
    const reports = Array.from({ length: 20 }, (_, index) => {
      const child = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", "--input-type=module", "-e", FILE_FIFO_REAL_1S_CHILD,
        pathToFileURL(module).href, root, "writer-" + index, ...(pauseMarker ? [pauseMarker] : [])], { stdio: ["pipe", "pipe", "pipe"], timeout: 45000, killSignal: "SIGKILL",
        env: { ...process.env, PI_FABRIC_MESH_STATE_BACKEND: "file", PI_CODING_AGENT_DIR: scratch } });
      children.push(child);
      let stdout = "", stderr = "";
      ready.push(new Promise<number>((resolve, reject) => {
        child.stdout!.on("data", chunk => { stdout += chunk; const match = /^ready (\d+)\n/.exec(stdout); if (match) resolve(Number(match[1])); });
        child.once("error", reject); child.once("close", () => reject(new Error("exited before barrier: " + stderr)));
      }));
      child.stderr!.on("data", chunk => { stderr += chunk; });
      exits.push(new Promise(resolve => child.once("close", () => resolve())));
      return new Promise<FifoReport>((resolve, reject) => {
        child.once("error", reject);
        child.once("close", code => {
          try {
            if (!childResultSucceeded(code, stderr)) throw new Error("child " + index + " exit " + code + ": " + stderr + stdout);
            resolve(JSON.parse(stdout.trim().split("\n").at(-1)!));
          } catch (error) { reject(error); }
        });
      });
    });
    const completed = Promise.all(reports); void completed.catch(() => undefined);
    const pids = await Promise.all(ready);
    expect(new Set(pids).size).toBe(20);
    expect(pids).toEqual(children.map(child => child.pid));
    children.forEach(child => child.stdin!.end("go\n"));
    if (pauseMarker) {
      const waitStart = performance.now();
      while (!fs.existsSync(pauseMarker)) {
        if (performance.now() - waitStart > 30000) throw new Error("paused holder did not reach its hold");
        await new Promise(resolve => setTimeout(resolve, 5));
      }
      const stoppedPid = Number(fs.readFileSync(pauseMarker, "utf8"));
      expect(pids).toContain(stoppedPid);
      expect(Number(fs.readFileSync(path.join(root, ".lock", "owner"), "utf8").split("\n")[1])).toBe(stoppedPid);
      // Time the pause from the holder's observed stop (state T), not from the marker.
      const stopStart = performance.now();
      const stopState = () => { try { return fs.readFileSync(`/proc/${stoppedPid}/stat`, "utf8").split(") ")[1]?.[0]; } catch { return undefined; } };
      while (stopState() !== "T") {
        if (performance.now() - stopStart > 5000) throw new Error("paused holder did not stop");
        await new Promise(resolve => setTimeout(resolve, 5));
      }
      const pauseStart = performance.now();
      while (performance.now() - pauseStart < PAUSE_MS) await new Promise(resolve => setTimeout(resolve, 10));
      process.kill(stoppedPid, "SIGCONT");
    }
    const results = await completed;
    expect(results.map(result => result.pid)).toEqual(pids);
    expect(results.map(result => result.writer)).toEqual(Array.from({ length: 20 }, (_, i) => "writer-" + i));
    const emitted = results.flatMap(result => [
      ...result.intervals.map(interval => interval.id),
      ...result.timeouts.map(timeout => timeout.id),
    ]).sort();
    const expected = results.flatMap(result => Array.from({ length: 100 }, (_, i) => result.writer + "/" + i)).sort();
    expect(emitted).toEqual(expected);
    for (const result of results) {
      expect(result.completed, result.writer + " completed + timed out").toBe(result.intervals.length);
      expect(result.typedTimeouts, result.writer + " typed timeouts recorded").toBe(result.timeouts.length);
      expect(result.completed + result.typedTimeouts, result.writer + " attempted all 100").toBe(100);
      const ids = result.intervals.map(interval => Number(interval.id.split("/").at(-1)));
      expect(ids).toEqual([...ids].sort((a, b) => a - b));
    }
    const committed = fs.existsSync(path.join(root, "committed"))
      ? fs.readFileSync(path.join(root, "committed"), "utf8").trim().split("\n").filter(Boolean) : [];
    const intervals = results.flatMap(result => result.intervals)
      .map(interval => ({ id: interval.id, start: BigInt(interval.start), end: BigInt(interval.end),
        arrivedAt: BigInt(interval.arrivedAt), ticket: interval.ticket, bypassed: interval.bypassed,
        queueAtStart: interval.queueAtStart }));
    expect(committed).toHaveLength(intervals.length);
    expect(new Set(committed).size).toBe(intervals.length);
    expect([...committed].sort()).toEqual(intervals.map(interval => interval.id).sort());
    const ordered = [...intervals].sort((a, b) => a.start < b.start ? -1 : a.start > b.start ? 1 : 0);
    for (let i = 0; i < ordered.length; i++) {
      const interval = ordered[i]!;
      const previous = ordered[i - 1];
      expect(interval.end).toBeGreaterThan(interval.start);
      if (previous) expect(interval.start, "overlapping critical sections: " + previous.id + " / " + interval.id)
        .toBeGreaterThanOrEqual(previous.end);
    }
    const timeouts = results.flatMap(result => result.timeouts)
      .map(timeout => ({ ...timeout, arrivedAt: BigInt(timeout.arrivedAt), timedOutAt: BigInt(timeout.timedOutAt) }));
    // Ticket names start with the host-monotonic hrtime that ordered them in the queue; a timed-out
    // waiter's own ticket is its observable admission start (created before the budget deadline is fixed).
    const ticketOrder = (ticket: string): bigint => BigInt(ticket.slice(0, 24));
    // A timeout blames the lock only when a later ticket passed a waiter that was still protected in the
    // queue, or when holds inside its real 1s admission budget cover clearly less than that budget; a
    // paused holder makes holds cover the whole budget. When no ticket queue exists (a non-FIFO source),
    // arrival order and the wait itself stand in so loss of FIFO admission is still caught.
    const lostTime: string[] = [];
    for (const timeout of timeouts) {
      const overtakenBy = intervals.filter(interval => {
        if (timeout.ticket !== null) {
          // An acquisition that already left the queue (fallback or bypass) is not a FIFO ticket passing.
          if (interval.bypassed || interval.ticket === null) return false;
          if (ticketOrder(interval.ticket) <= ticketOrder(timeout.ticket)) return false;
          // Protected means the waiter's receipt was still in the queue when the later ticket acquired.
          return interval.queueAtStart.includes(timeout.ticket);
        }
        return interval.arrivedAt > timeout.arrivedAt && interval.start < timeout.timedOutAt;
      });
      // The budget is fixed after setup and never extended; cap held overlap at the admission deadline,
      // not at the later catch-handler timestamp.
      const budgetStart = timeout.ticket !== null ? ticketOrder(timeout.ticket) : timeout.arrivedAt;
      const budgetEnd = budgetStart + BigInt(BUDGET_MS) * 1_000_000n;
      const coverageEnd = timeout.timedOutAt < budgetEnd ? timeout.timedOutAt : budgetEnd;
      let overlapNs = 0n;
      for (const interval of intervals) {
        const start = interval.start > budgetStart ? interval.start : budgetStart;
        const end = interval.end < coverageEnd ? interval.end : coverageEnd;
        if (end > start) overlapNs += end - start;
      }
      const overlapMs = Number(overlapNs / 1_000_000n);
      const waitedMs = Number((timeout.timedOutAt - timeout.arrivedAt) / 1_000_000n);
      if (overtakenBy.length > 0) {
        const later = timeout.ticket !== null ? "later ticket(s)" : "later arrival(s)";
        lostTime.push(`${timeout.id} timed out after ${waitedMs}ms and was overtaken by ${later} ` +
          overtakenBy.slice(0, 3).map(interval => `${interval.id}@${Number((interval.start - budgetStart) / 1_000_000n)}ms`).join(", "));
      } else if (overlapMs < MIN_HOLD_OVERLAP_MS) {
        lostTime.push(`${timeout.id} timed out after ${waitedMs}ms with only ${overlapMs}ms of ${BUDGET_MS}ms budget spent inside holds`);
      }
    }
    if (pauseHolder) expect(timeouts.length, "paused holder forces queued waiters to exhaust their budget").toBeGreaterThan(0);
    console.log(JSON.stringify({ pauseHolder, processes: 20, attempts: 2000, completed: intervals.length, timeouts: timeouts.length,
      bypassedAcquisitions: intervals.filter(interval => interval.bypassed).length,
      timeoutsWithTicket: timeouts.filter(timeout => timeout.ticket !== null).length,
      budgetMs: BUDGET_MS, minHoldOverlapMs: MIN_HOLD_OVERLAP_MS, lostTime }));
    expect(lostTime, "lock lost time, not runner pauses").toEqual([]);
  } finally {
    children.forEach(child => { if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL"); });
    await Promise.all(exits); fs.rmSync(scratch, { recursive: true, force: true });
  }
}

it("FILE FIFO real 1s regression: 20 processes each commit 100 exclusive acquisitions under the real 1s budget",
  () => runFileFifoReal1s(false), 60000);

// SIGSTOP/SIGCONT and /proc are Linux-only here; the ordinary 20 x 100 case above runs everywhere.
it.skipIf(process.platform !== "linux")("FILE FIFO real 1s regression: a paused holder is not lock unfairness",
  () => runFileFifoReal1s(true), 60000);
