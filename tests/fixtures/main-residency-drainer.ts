import assert from "node:assert/strict";
import fs from "node:fs";
import { setImmediate } from "node:timers/promises";
import { CompletionJournal } from "../../src/agents/completion-journal.js";
import { MainAgentController } from "../../src/main-agent.js";
import { MeshStore } from "../../src/mesh/store.js";
import { ResidencyClient } from "../../src/residency/client.js";
import type { ResidentHostConfig } from "../../src/residency/protocol.js";

const [configPath, key, ready, release] = process.argv.slice(2) as [string, string, string, string];
const config = JSON.parse(fs.readFileSync(configPath, "utf8")) as ResidentHostConfig;
const mesh = new MeshStore(config.meshRoot, config.mesh.maxEventBytes, config.mesh.maxReadEvents, { stateBackend: "file" });
const main = new MainAgentController({ on() {}, sendMessage() {} } as never, config.rootId, true, config.cwd, config.sessionId);
let deliveries = 0;
const deliver = main.deliverAgent.bind(main);
main.deliverAgent = (request) => { deliveries++; return deliver(request); };
const client = new ResidencyClient({ config, mesh, participants: {} as never, mainAgent: main });

// Hold only the first snapshot, after the real list has returned and released any read lock.
// The parent releases both processes only once both have observed the same live row.
let selectedVersion: number | undefined;
const list = mesh.listAllShared.bind(mesh);
mesh.listAllShared = (prefix, options) => {
  const rows = list(prefix, options);
  if (selectedVersion === undefined) {
    selectedVersion = rows.find(row => row.key === key)?.version;
    assert.ok(selectedVersion, "startup did not select the delivery");
    fs.writeFileSync(ready, "");
    const wait = new Int32Array(new SharedArrayBuffer(4));
    const deadline = Date.now() + 8_000;
    while (!fs.existsSync(release)) {
      assert.ok(Date.now() < deadline, "snapshot release timed out");
      Atomics.wait(wait, 0, 0, 10);
    }
  }
  return rows;
};

// Count the client's one-second failure backoff, not the filesystem-triggered drains.
let retriesScheduled = 0;
let retriesRun = 0;
let didRetry!: () => void;
const retried = new Promise<void>(resolve => { didRetry = resolve; });
const timeout = globalThis.setTimeout;
globalThis.setTimeout = ((callback: (...args: unknown[]) => void, ms?: number, ...args: unknown[]) => {
  if (ms !== 1_000) return timeout(callback, ms, ...args);
  retriesScheduled++;
  return timeout(() => { retriesRun++; callback(...args); didRetry(); }, ms);
}) as typeof setTimeout;
let didDrain!: () => void;
const firstPass = new Promise<void>(resolve => { didDrain = resolve; });
const drain = CompletionJournal.prototype.drain;
CompletionJournal.prototype.drain = async function (...args) {
  await drain.apply(this, args);
  didDrain();
};

// The client intentionally unrefs all of its watches and timers.
const deadline = timeout(() => { throw new Error("drainer did not finish"); }, 9_000);
try {
  client.start();
  await firstPass;
  await setImmediate(); // Let startup settle and schedule any backoff.
  if (retriesScheduled) await retried;
} finally {
  clearTimeout(deadline);
  await client.close();
  globalThis.setTimeout = timeout;
  CompletionJournal.prototype.drain = drain;
}
console.log(JSON.stringify({ pid: process.pid, selectedVersion, deliveries, retriesScheduled, retriesRun }));
