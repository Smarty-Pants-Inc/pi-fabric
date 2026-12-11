// Real isolated keyed publishers that queue behind a held `.lock` and commit as one group, SIGKILLed at
// one named stage boundary of that group hold. Loaded from source; it only touches the private fixture
// directory its parent test made. No network or live mesh. Process death keeps the page cache: this is
// not a power cut.
// argv: <mesh root> <packets json array> <cut>
import fs from "node:fs";
import path from "node:path";
import { createJiti } from "jiti";

const [root, packetsJson, cut] = process.argv.slice(2);
if (!root || !path.isAbsolute(root) || !packetsJson || !cut) throw new Error("invalid fixture arguments");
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
const die = at => {
  // Evidence only, beside (not inside) the mesh root and archive.
  fs.writeFileSync(path.join(path.dirname(root), "cut.json"), JSON.stringify({ cut, at, trace }));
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
    counts.index++;
    if (counts.index === k) step("anchor-renamed", `rename:${target}`);
    else if (counts.index === k + 1) step("address-1-renamed", `rename:${target}`);
    else trace.push(`rename:${target}`);
  } else if (target.endsWith(".pending.json")) {
    if (++counts.intent === k) step("intent-renamed", `rename:${target}`);
  } else if (path.dirname(target) === receipts && target.endsWith(".json")) {
    if (++counts.receipt === k) step("receipt-renamed", `rename:${target}`);
  }
};
fs.fsyncSync = fd => {
  sync(fd);
  if (!armed) return;
  const file = descriptors.get(fd) ?? `fd:${fd}`;
  if (fs.fstatSync(fd).isDirectory()) {
    if (after === "anchor-renamed" && path.dirname(file) === indexRoot) step("anchor-barrier", `dir:${file}`);
    else if (after === "address-1-renamed" && path.dirname(file) === indexRoot) step("address-1-barrier", `dir:${file}`);
    else if (after === "intent-renamed" && file === receipts) step("intent-barrier", `dir:${file}`);
    else if (after === "receipt-renamed" && file === receipts) step("receipt-barrier", `dir:${file}`);
    else if (after === "unlinked" && file === receipts) step("unlink-barrier", `dir:${file}`);
  } else if (file === live && after === "last-live") step("live-barrier", `fsync:${file}`);
};
fs.appendFileSync = (file, ...rest) => {
  const result = append(file, ...rest);
  if (armed && String(file) === live) {
    counts.live++;
    if (counts.live === 1 && k > 1) step("first-live", `append:${file}`);
    if (counts.live === k) step("last-live", `append:${file}`);
  }
  return result;
};
fs.rmSync = (file, ...rest) => {
  const result = remove(file, ...rest);
  if (armed && String(file).endsWith(".pending.json") && ++counts.unlink === k) step("unlinked", `unlink:${file}`);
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
throw new Error(`Group crash point ${cut} was not reached`);
