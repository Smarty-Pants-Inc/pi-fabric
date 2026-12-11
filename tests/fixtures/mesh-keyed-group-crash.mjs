// Real isolated keyed publishers that queue behind a held `.lock` and commit in group holds, SIGKILLed
// at one named stage boundary of the FIRST group hold. That hold admits all k queued publishes unless
// its admission runs past KEYED_GROUP_MAX_ADMIT_MS (a loaded host); the cut is counted over the members
// it admitted, which the trace file reports with how long admission ran. Loaded from source; it only
// touches the private fixture directory its parent test made and the trace file it names. No network or
// live mesh. Process death keeps the page cache: this is not a power cut.
// argv: <mesh root> <packets json array> <cut> <trace file>
import fs from "node:fs";
import path from "node:path";
import { createJiti } from "jiti";

const [root, packetsJson, cut, traceFile] = process.argv.slice(2);
if (!root || !path.isAbsolute(root) || !packetsJson || !cut || !traceFile || !path.isAbsolute(traceFile)) throw new Error("invalid fixture arguments");
const packets = JSON.parse(packetsJson);
const k = packets.length;
const jiti = createJiti(import.meta.url);
const { MeshStore } = await jiti.import("../../src/mesh/store.ts");
const { MeshArchive } = await jiti.import("../../src/mesh/archive.ts");
const { MeshLock } = await jiti.import("../../src/mesh/mesh-lock.ts");
const archive = MeshArchive.fromRoot(root);
const indexRoot = path.join(archive.dir, "sequence-index");
const receipts = path.join(root, "event-receipts");
const live = path.join(root, "events.jsonl");

const open = fs.openSync.bind(fs), sync = fs.fsyncSync.bind(fs), rename = fs.renameSync.bind(fs);
const append = fs.appendFileSync.bind(fs), remove = fs.rmSync.bind(fs);
const descriptors = new Map();
const trace = [];
let armed = false;
const counts = { index: 0, intent: 0, receipt: 0, live: 0, unlink: 0 };
let after = ""; // the last counted step, for the barrier that follows it
// The first hold's members (its anchors before its shard barrier), and when that barrier began after
// `.lock` was taken (the owner record is written at acquisition, before the hold's work).
let members = 0, admittedAfterMs;
const die = at => {
  // Write raw evidence directly into the retained trace directory before killing the child.
  fs.writeFileSync(traceFile, JSON.stringify({ cut, at, members, admittedAfterMs, trace }), { flag: "wx" });
  process.kill(process.pid, "SIGKILL");
  throw new Error("SIGKILL unexpectedly returned");
};
const step = (name, at) => {
  trace.push(at);
  after = name;
  if (cut === name) die(at);
};
fs.openSync = (file, ...rest) => {
  const fd = open(file, ...rest);
  descriptors.set(fd, String(file));
  return fd;
};
fs.renameSync = (from, to) => {
  rename(from, to);
  if (!armed) return;
  const target = String(to);
  if (path.dirname(path.dirname(target)) === indexRoot && target.endsWith(".json")) {
    // Anchors until the hold's shard barrier, then each member's address in turn.
    counts.index++;
    if (members && counts.index === members + 1) step("address-1-renamed", `rename:${target}`);
    else trace.push(`rename:${target}`);
  } else if (target.endsWith(".pending.json")) {
    if (++counts.intent === members) step("intent-renamed", `rename:${target}`);
  } else if (path.dirname(target) === receipts && target.endsWith(".json")) {
    if (++counts.receipt === members) step("receipt-renamed", `rename:${target}`);
  }
};
fs.fsyncSync = fd => {
  const file = descriptors.get(fd) ?? `fd:${fd}`;
  if (armed && !members && counts.index > 0 && path.dirname(file) === indexRoot && fs.fstatSync(fd).isDirectory()) {
    // The hold's shard barrier begins once admission has stopped: every admitted member's anchor is
    // renamed (the last rename is the step right before this barrier) and none is durable by name yet.
    members = counts.index;
    try { admittedAfterMs = Date.now() - fs.statSync(path.join(root, ".lock", "owner")).mtimeMs; } catch { /* unknown */ }
    step("anchor-renamed", `before-dir:${file}`);
    sync(fd);
    step("anchor-barrier", `dir:${file}`);
    return;
  }
  sync(fd);
  if (!armed) return;
  if (fs.fstatSync(fd).isDirectory()) {
    if (after === "address-1-renamed" && path.dirname(file) === indexRoot) step("address-1-barrier", `dir:${file}`);
    else if (after === "intent-renamed" && file === receipts) step("intent-barrier", `dir:${file}`);
    else if (after === "receipt-renamed" && file === receipts) step("receipt-barrier", `dir:${file}`);
    else if (after === "unlinked" && file === receipts) {
      step("unlink-barrier", `dir:${file}`);
      armed = false; // The first hold is complete: any later hold is not traced.
    }
  } else if (file === live && after === "last-live") step("live-barrier", `fsync:${file}`);
};
fs.appendFileSync = (file, ...rest) => {
  const result = append(file, ...rest);
  if (armed && String(file) === live) {
    counts.live++;
    // With one member admitted, its append is both the first and the last.
    if (counts.live === 1 && k > 1) step("first-live", `append:${file}`);
    if (counts.live === members) step("last-live", `append:${file}`);
  }
  return result;
};
fs.rmSync = (file, ...rest) => {
  const result = remove(file, ...rest);
  if (armed && String(file).endsWith(".pending.json") && ++counts.unlink === members) step("unlinked", `unlink:${file}`);
  return result;
};
const store = new MeshStore(root, 64 * 1024, 100, { lockTimeoutMs: 20_000 });
let started = [];
await new MeshLock(root, { lockTimeoutMs: 20_000 }, () => undefined).withLockAcrossAwait(async () => {
  started = packets.map(packet => store.publish(packet));
  await new Promise(resolve => setTimeout(resolve, 100));
  armed = true; // Only the group hold that follows is traced.
});
await Promise.allSettled(started);
throw new Error(`Group crash point ${cut} was not reached (first hold: ${members} of ${k} members)`);
