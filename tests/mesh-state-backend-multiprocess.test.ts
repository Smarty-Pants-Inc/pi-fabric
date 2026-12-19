import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { isHostedOnlyAllowed } from "../scripts/hosted-only.mjs";
import { isMeshLockTimeout } from "../src/core/atomic-write.js";
import { importMeshState } from "../src/mesh/backend-migration.js";
import { MeshStateBusyError } from "../src/mesh/state-backend.js";
import { MeshStore } from "../src/mesh/store.js";
import { closeNatsStateBackend } from "../src/mesh/state-backend-nats.js";
import { itFor, natsMonitorUrl, natsServerUrl, prepareNatsRoot, prepareNatsStream, reportNatsSkip } from "./helpers/nats-state-server.js";

// Four processes write one sqlite-backed (or, on a real nats-server, one NATS-backed: smarty-dev#7504) mesh root
// concurrently (smarty-dev#6477 L2a). Each child
// counts every attempt to create the mesh `.lock` (mkdir/mkdtemp of `.lock*` in the root) and the
// parent watches the root too: state writes on sqlite must never take it.
const CHILD = `
import { createJiti } from "jiti";
import { pathToFileURL } from "node:url";
import fs from "node:fs";
import path from "node:path";
const [root, countText, kind] = process.argv.slice(1);
const count = Number(countText);
let lockAttempts = 0;
const isLock = (target) => path.basename(String(target)).startsWith(".lock") && path.dirname(path.resolve(String(target))) === path.resolve(root);
for (const name of ["mkdirSync", "mkdtempSync", "renameSync"]) {
  const original = fs[name];
  fs[name] = function (...args) { if (isLock(args[0]) || (name === "renameSync" && isLock(args[1]))) lockAttempts += 1; return original.apply(this, args); };
}
const jiti = createJiti(pathToFileURL(process.cwd() + "/index.js").href);
const { MeshStore } = await jiti.import("./src/mesh/store.ts");
if (kind === "nats") {
  const { openNatsStateBackend, natsStreamName } = await jiti.import("./src/mesh/state-backend-nats.ts");
  const { captureNatsConsumer, waitForNatsConsumerReady } = await jiti.import("./tests/helpers/nats-consumer-ready.ts");
  const { consumer } = await captureNatsConsumer(process.env.NATS_SERVER_URL, natsStreamName(root), () =>
    openNatsStateBackend({ root, servers: [process.env.NATS_SERVER_URL], monitoringUrl: process.env.NATS_MONITOR_URL }));
  await waitForNatsConsumerReady(process.env.NATS_SERVER_URL, natsStreamName(root), consumer);
}
const store = new MeshStore(root, 64 * 1024, 1000, { stateBackend: kind });
if (store.stateBackend !== kind) throw new Error("not " + kind + ": " + JSON.stringify(store.stateDiagnostics()));
const identity = { id: "child-" + process.pid, name: "child", kind: "agent" };
let conflicts = 0;
for (let step = 0; step < count; step += 1) {
  // An atomic read-modify-write in one transaction, and a compare-and-swap retry loop.
  await store.writeBatch({ identity, ops: [], prepare: (view) => [{ kind: "put", key: "counter", value: (view.get("counter")?.value ?? 0) + 1 }] });
  for (;;) {
    const current = store.get("cas");
    try { await store.put({ key: "cas", value: (current?.value ?? 0) + 1, identity, ifVersion: current?.version ?? 0 }); break; }
    catch (error) { if (!/compare-and-swap|version/i.test(String(error?.message))) throw error; conflicts += 1; }
  }
  await store.put({ key: "own/" + process.pid, value: step, identity });
}
store.closeState();
process.stdout.write(JSON.stringify({ lockAttempts, conflicts }) + "\\n");
`;

interface ChildResult { code: number | null; stdout: string; stderr: string }

// node:sqlite prints "ExperimentalWarning: SQLite is an experimental feature" on Node 22 (CI's
// runner Node); production does not suppress it, so only these test children silence that one
// warning class. Local children must emit the guard notice and nothing else.
const guardStderr = isHostedOnlyAllowed(process.env) ? "" :
  "hosted-only (outside-temp deletion reporting): push and let CI run it\n";

const runChild = (root: string, count: number, kind: "sqlite" | "nats" = "sqlite"): Promise<ChildResult> => new Promise((resolve, reject) => {
  const child = spawn(process.execPath, ["--disable-warning=ExperimentalWarning", "--input-type=module", "-e", CHILD, root, String(count), kind],
    { cwd: process.cwd(), stdio: ["ignore", "pipe", "pipe"], env: { ...process.env, PI_FABRIC_MESH_STATE_BACKEND: "",
      ...(natsServerUrl ? { NATS_SERVER_URL: natsServerUrl } : {}), ...(natsMonitorUrl ? { NATS_MONITOR_URL: natsMonitorUrl } : {}) } });
  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (chunk) => { stdout += chunk; });
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  child.once("error", reject);
  child.once("close", (code) => resolve({ code, stdout, stderr }));
});

const roots: string[] = [];
afterEach(() => { for (const root of roots.splice(0)) fs.rmSync(root, { recursive: true, force: true }); });

describe.each(["sqlite", "nats"] as const)("%s state backend across processes", (kind) => {
  if (kind === "nats") reportNatsSkip();
  itFor(kind)("four writers commit every update and none takes the mesh .lock", async () => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-state-backend-mp-"));
    roots.push(root);
    // sqlite mode opens only an imported root (smarty-dev#6477): the harness imports the fresh root first.
    // nats: prepare the shared stream before spawning writers, without leaving an idle parent consumer.
    // Each child retains its actual SDK receiver and follows its current identity/NEXT, never another child's LIST entry.
    // No setup publishes or write retries.
    if (kind === "sqlite") await importMeshState(root);
    else await prepareNatsStream(root);
    const seen: string[] = [];
    const watcher = fs.watch(root, (_event, name) => { if (name) seen.push(String(name)); });
    const count = 40;
    let results: ChildResult[];
    try {
      results = await Promise.all(Array.from({ length: 4 }, () => runChild(root, count, kind)));
      await new Promise(resolve => setTimeout(resolve, 50));
    } finally { watcher.close(); }
    for (const result of results) {
      expect(result.stderr).toBe(guardStderr);
      expect(result.code).toBe(0);
      expect(JSON.parse(result.stdout.trim())).toMatchObject({ lockAttempts: 0 });
    }
    expect(seen.filter(name => name.startsWith(".lock"))).toEqual([]);
    // The import left only the moved marker; no writer wrote state.json (nats: no local state file at all).
    if (kind === "sqlite") expect(JSON.parse(fs.readFileSync(path.join(root, "state.json"), "utf8"))).toMatchObject({ format: "sqlite", movedTo: "state.db", epoch: 1 });
    else expect(fs.readdirSync(root).filter(name => name.startsWith("state"))).toEqual([]);
    // nats: a fresh process view replays the stream from the server.
    if (kind === "nats") await prepareNatsRoot(root);
    const store = new MeshStore(root, 64 * 1024, 1_000, { stateBackend: kind });
    try {
      expect(store.get("counter")?.value).toBe(4 * count);
      expect(store.get("cas")?.value).toBe(4 * count);
      expect(store.listAll("own/").map(entry => entry.value)).toEqual([count - 1, count - 1, count - 1, count - 1]);
    } finally { store.closeState(); closeNatsStateBackend(root); }
  }, 120_000);
});

// pi-fabric#626 review round 1: another process holds BEGIN IMMEDIATE on a fresh root's state.db,
// so this store's first write cannot initialise the database. The withTryLock budget must bound
// that first open (schema, WAL setup, busy wait), not the store's much longer lockTimeoutMs.
const HOLDER = `
const { DatabaseSync } = await import("node:sqlite");
const db = new DatabaseSync(process.argv[1]);
if (process.argv[2] === "wal") db.exec("PRAGMA journal_mode = WAL");
db.exec("BEGIN IMMEDIATE");
process.stdout.write("held\\n");
// Keep the connection reachable until the parent kills us. A live timer alone
// lets GC close the database and release the transaction after reporting held.
setInterval(() => db.isOpen, 1_000);
`;

const holdState = (root: string, mode: "wal" | "delete"): Promise<() => Promise<void>> => new Promise((resolve, reject) => {
  const child = spawn(process.execPath, ["--no-warnings", "--input-type=module", "-e", HOLDER, path.join(root, "state.db"), mode],
    { stdio: ["ignore", "pipe", "pipe"] });
  const exited = new Promise<void>((done) => child.once("close", () => done()));
  let stderr = "";
  child.stderr.on("data", (chunk) => { stderr += chunk; });
  child.once("error", reject);
  child.once("close", (code) => reject(new Error(`holder exited ${code}: ${stderr}`)));
  child.stdout.on("data", (chunk) => {
    if (String(chunk).includes("held")) resolve(async () => { child.kill("SIGKILL"); await exited; });
  });
});

const firstOpenIdentity = { id: "first-open", name: "first-open", kind: "agent" as const };

describe("sqlite state backend first open under a foreign BEGIN IMMEDIATE", () => {
  const budgetMs = 50;
  it.each(["wal", "delete"] as const)("a bounded try returns the timeout within its budget (holder journal %s)", async (mode) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), "pi-fabric-state-backend-first-open-"));
    roots.push(root);
    const release = await holdState(root, mode);
    const lockTimeoutMs = 5_000;
    const store = new MeshStore(root, 64 * 1024, 1_000, { stateBackend: "sqlite", lockTimeoutMs });
    // Structural bound: the try ends on its own budget, far short of the store's lock timeout
    // (a millisecond margin over budgetMs flaked at 401 ms on a loaded CI runner).
    const bound = lockTimeoutMs / 2;
    try {
      // The try starts the first open; an ordinary writer joins it and must keep its own budget.
      const started = performance.now();
      const tried = store.withTryLock(() => store.put({ key: "k", value: "try", identity: firstOpenIdentity }), budgetMs)
        .then(() => undefined, (error: unknown) => ({ error, waited: performance.now() - started }));
      const ordinary = store.put({ key: "k", value: "ordinary", identity: firstOpenIdentity });
      const outcome = await tried;
      expect(outcome?.error).toBeInstanceOf(MeshStateBusyError);
      expect(isMeshLockTimeout(outcome?.error)).toBe(true);
      expect(outcome!.waited).toBeLessThan(bound);
      // Now the ordinary writer's open is in flight: a bounded try that joins it keeps its own budget.
      const joinStarted = performance.now();
      const joined = await store.withTryLock(() => store.put({ key: "j", value: "try", identity: firstOpenIdentity }), budgetMs)
        .then(() => undefined, (error: unknown) => ({ error, waited: performance.now() - joinStarted }));
      expect(joined?.error).toBeInstanceOf(MeshStateBusyError);
      expect(joined!.waited).toBeLessThan(bound);
      expect(store.stateDiagnostics().busyTimeouts).toBe(2);
      await release();
      expect((await ordinary).value).toBe("ordinary");
      expect((await store.put({ key: "k", value: "after", identity: firstOpenIdentity })).value).toBe("after");
    } finally {
      await release();
      store.closeState();
    }
  }, 30_000);
});
