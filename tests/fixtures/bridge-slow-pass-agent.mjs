// Bundled and run natively by tests/mesh-bridge-slow-pass.test.ts (vitest's module runner adds event-loop
// turns of its own, which would hide the starvation). One agent-side StoreBridgeSide behind the worker's own
// MessagePort transport (serveBridgeAgentOnPort), so each request arrives as an event-loop message as in production:
// a renewal pass of N leases with every rename under the mesh delayed synchronously by DELAY ms, and the
// hub's read-only lease sample sent once the pass is inside that work. With MODE `release`, the unlink and
// rmdir of a lock release are delayed as well: a custody sweep unwinds 2 such operations per gate. Prints
// one JSON line that counts the delayed release operations (pinned unlinks and rmdirs).
import fs from "node:fs";
import path from "node:path";
import { MessageChannel } from "node:worker_threads";
import { serveBridgeAgentOnPort } from "../../src/mesh/bridge-agent.ts";
import { StoreBridgeSide } from "../../src/mesh/bridge.ts";
import { MeshStore } from "../../src/mesh/store.ts";

const [dir, backend, countArg, delayArg, mode = "rename"] = process.argv.slice(2);
const count = Number(countArg), delayMs = Number(delayArg);
const store = new MeshStore(path.join(dir, "mesh"), 4 * 1024 * 1024, 2000, { stateBackend: backend });
// As the agent worker constructs it (bridge-agent-worker.ts): a long-running CLI process.
const side = new StoreBridgeSide(store, "hub", Date.now, true);
const startedAt = Date.now() - 60_000;
const presence = (now) => {
  const ids = Array.from({ length: count }, (_, i) => `session:slow-pass-${String(i).padStart(4, "0")}`);
  return {
    hosts: ids.map(id => ({ record: { format: 1, id, rootId: id, identity: { id, name: "main", kind: "main", sessionId: id.slice(8) },
      startedAt, incarnationToken: "token-1", updatedAt: now, expiresAt: now + 15_000 }, expiresAt: now + 15_000, observedAt: now })),
    participants: ids.map(id => ({ format: 1, id, kind: "root", rootId: id, ownerHostId: id, ownerIdentityId: id, name: id, label: id,
      status: "idle", runner: "pi", transport: "host", capabilities: ["steer"], sessionId: id.slice(8), startedAt, updatedAt: startedAt,
      controlProtocol: "v1" })),
  };
};
await side.mirror(presence(Date.now()), Date.now());
await new Promise(resolve => setTimeout(resolve, 1_100)); // every source version advances in the next pass

const { port1, port2 } = new MessageChannel();
const serving = serveBridgeAgentOnPort(side, port1);
const send = request => port2.postMessage({ line: JSON.stringify(request), receivedAt: Date.now() });
const replies = new Map();
port2.on("message", line => {
  const reply = JSON.parse(line);
  if (typeof reply.id === "number") replies.set(reply.id, { at: performance.now(), ok: reply.ok });
});
const realRename = fs.renameSync, realUnlink = fs.unlinkSync, realRmdir = fs.rmdirSync;
const blocker = new Int32Array(new SharedArrayBuffer(4));
let renames = 0, releaseOps = 0, pinnedUnlinks = 0, rmdirs = 0, sampledAt;
fs.renameSync = (from, to) => {
  realRename(from, to);
  if (!String(to).startsWith(dir)) return;
  Atomics.wait(blocker, 0, 0, delayMs);
  if (++renames === 12) {
    sampledAt = performance.now();
    send({ id: 2, op: "ingressLeases" });
  }
};
if (mode === "release") {
  // A Linux lock release unlinks its owner file through the pinned /proc/self/fd/<fd> path, not the mesh path:
  // delay (and count) those too, or the unlink half of a release would go unproven.
  const PINNED = "/proc/self/fd/";
  const slow = (real, kind) => (target, ...rest) => {
    const text = String(target);
    const pinned = text.startsWith(PINNED);
    try { return real(target, ...rest); }
    finally {
      if (pinned || text.startsWith(dir)) {
        releaseOps += 1;
        if (pinned) pinnedUnlinks += 1;
        else if (kind === "rmdir") rmdirs += 1;
        Atomics.wait(blocker, 0, 0, delayMs);
      }
    }
  };
  fs.unlinkSync = slow(realUnlink, "unlink");
  fs.rmdirSync = slow(realRmdir, "rmdir");
}
let turns = 0, running = true, last = performance.now(), maxNoTurnMs = 0;
const tick = () => {
  if (!running) return;
  const now = performance.now();
  maxNoTurnMs = Math.max(maxNoTurnMs, now - last);
  last = now;
  turns += 1;
  setImmediate(tick);
};
setImmediate(tick);
const sentAt = performance.now();
send({ id: 1, op: "mirror", args: presence(Date.now()) });
while (!(replies.has(1) && replies.has(2)) && performance.now() - sentAt < 60_000) await new Promise(resolve => setTimeout(resolve, 10));
running = false;
fs.renameSync = realRename;
fs.unlinkSync = realUnlink;
fs.rmdirSync = realRmdir;
port2.postMessage({ end: true });
await serving; // closes the store and the port
port2.close();
const mirror = replies.get(1), sample = replies.get(2);
process.stdout.write(`${JSON.stringify({ backend, count, delayMs, mode, releaseOps, pinnedUnlinks, rmdirs, mirrorOk: mirror?.ok, sampleOk: sample?.ok,
  mirrorMs: mirror && Math.round(mirror.at - sentAt), sampleMs: sample && sampledAt !== undefined ? Math.round(sample.at - sampledAt) : null,
  sampleBeforeMirrorMs: mirror && sample ? Math.round(mirror.at - sample.at) : null, turns, maxNoTurnMs: Math.round(maxNoTurnMs) })}\n`);
