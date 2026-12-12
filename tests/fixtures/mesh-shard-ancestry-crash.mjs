// Real isolated keyed publisher, SIGKILLed at one named point around the archive sequence-index
// barriers. Loaded from source; it only touches the private scratch and trace paths its parent test made.
// No network or live mesh. Process death keeps the kernel page cache: this is not a power cut.
import fs from "node:fs";
import path from "node:path";
import { createJiti } from "jiti";

const [root, packet, cut, traceFile] = process.argv.slice(2);
if (!root || !path.isAbsolute(root) || !packet || !cut || !traceFile || !path.isAbsolute(traceFile)) throw new Error("invalid fixture arguments");
const jiti = createJiti(import.meta.url);
const { MeshStore } = await jiti.import("../../src/mesh/store.ts");
const { MeshArchive } = await jiti.import("../../src/mesh/archive.ts");
const archive = MeshArchive.fromRoot(root);
const indexRoot = path.join(archive.dir, "sequence-index");
const live = path.join(root, "events.jsonl");
let common = root;
while (!(archive.dir + path.sep).startsWith(common + path.sep)) common = path.dirname(common);

const open = fs.openSync.bind(fs), sync = fs.fsyncSync.bind(fs), rename = fs.renameSync.bind(fs);
const append = fs.appendFileSync.bind(fs);
const descriptors = new Map();
const trace = [];
const held = () => fs.existsSync(path.join(root, ".lock"));
let renames = 0, afterRename = false, indexRootPrepared = false;
const die = at => {
  // Write the raw cut and barrier trace before death, outside the disposable scratch tree.
  fs.writeFileSync(traceFile, JSON.stringify({ cut, at, common, trace }));
  process.kill(process.pid, "SIGKILL");
  throw new Error("SIGKILL unexpectedly returned");
};
fs.openSync = (file, ...rest) => {
  const fd = open(file, ...rest);
  descriptors.set(fd, String(file));
  return fd;
};
fs.renameSync = (from, to) => {
  rename(from, to);
  const target = String(to);
  if (held() && path.dirname(path.dirname(target)) === indexRoot && target.endsWith(".json")) {
    renames++; afterRename = true; trace.push(`rename:${target}`);
    if (cut === `rename-${renames}`) die(`rename:${target}`);
  }
};
fs.fsyncSync = fd => {
  sync(fd);
  if (!fs.fstatSync(fd).isDirectory()) return;
  const file = descriptors.get(fd) ?? `fd:${fd}`, lock = held();
  trace.push(`${lock ? "held" : "free"}-dir:${file}`);
  if (!lock && file === indexRoot) {
    indexRootPrepared = true;
    if (cut === "preparing") die(`preparing:${file}`); // First shard-parent barrier paid, the rest not yet.
  }
  // The shard preparation's last fsync: the archive root (the common directory is the receipt
  // preparation's, which the shard preparation does not repeat while it provably holds).
  if (!lock && indexRootPrepared && file === archive.dir && cut === "prepared") die(`prepared:${file}`);
  if (lock && afterRename) {
    afterRename = false; // The first directory barrier after an index rename is its shard leaf.
    if (cut === `leaf-${renames}`) die(`leaf:${file}`);
  }
};
fs.appendFileSync = (file, ...rest) => {
  if (String(file) === live && cut === "before-live") die("before-live");
  return append(file, ...rest);
};
const store = new MeshStore(root, 64 * 1024, 100);
await store.publish(JSON.parse(packet));
throw new Error(`Publication crash point ${cut} was not reached`);
