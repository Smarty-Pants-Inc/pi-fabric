import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { MeshStore } from "../../src/mesh/store.js";
import { hostLeasePath, readHostLeaseCurrent, writeHostLeaseVersionIf } from "../../src/topology/host-leases.js";
import { writeParticipantFile } from "../../src/topology/participant-files.js";
import { mark } from "./bridge-ingress-head-of-line-stage.mjs";

const [dir] = process.argv.slice(2);
const seedStep = step => mark(`writer-seed:${step}`);
seedStep("open-hub");
const hub = new MeshStore(path.join(dir, "hub"), 262_144, 500, { stateBackend: "sqlite" });
seedStep("open-spoke");
const spoke = new MeshStore(path.join(dir, "spoke"), 262_144, 500, { stateBackend: "file" });
const ttl = 15_000;
const key = (kind, id) => `topology/${kind}/${createHash("sha256").update(id).digest("hex")}`;
const startedAt = Date.now();
function participant(id, name, identity, version, status, updatedAt = startedAt) {
  return { key: key("participants", id), version, updatedAt, updatedBy: identity,
    value: { format: 1, id, kind: "root", rootId: id, ownerHostId: id, ownerIdentityId: id, name, label: name,
      status, runner: "pi", transport: "host", capabilities: ["steer"],
      startedAt, updatedAt, controlProtocol: "v1" } };
}
async function seed(store, name) {
  const id = `session:${name}`;
  const identity = { id, name, kind: "main", sessionId: name };
  const owner = { id, rootId: id, identity, startedAt, incarnationToken: "initial" };
  // The separate file, not the state row, must be the source of renewal.
  seedStep(`put-host:${name}`);
  await store.put({ key: key("hosts", id), identity, value: { ...owner, format: 1, updatedAt: startedAt, expiresAt: startedAt } });
  seedStep(`write-participant:${name}`);
  writeParticipantFile(store.root, participant(id, name, identity, 1, "idle"));
  return owner;
}
const hubOwner = await seed(hub, "ingress-hub");
const owners = [];
for (let i = 0; i < 32; i++) owners.push(await seed(spoke, `ingress-spoke-${i}`));
async function renew(store, records, updatedAt, traceSeed) {
  for (const { id, startedAt, incarnationToken } of records) {
    if (traceSeed) seedStep(`write-first-lease:${id}`);
    await store.leaseCustody(hostLeasePath(store.root, id), () => {
      if (!writeHostLeaseVersionIf(store.root, readHostLeaseCurrent(store.root, id), { id, rootId: id, identityId: id,
        startedAt, incarnationToken, updatedAt, expiresAt: updatedAt + ttl })) throw new Error("Unexpected native CAS refusal");
    });
  }
}
async function beat(traceSeed = false) {
  const at = Date.now();
  await renew(spoke, [...owners, ...late], at, traceSeed);
  await renew(hub, [hubOwner], at, traceSeed);
  if (traceSeed) seedStep("write-first-beat");
  fs.appendFileSync(path.join(dir, "writer.jsonl"), `${JSON.stringify({ at, writtenAt: Date.now(), owners: owners.length })}\n`);
}
function take(name) {
  try { fs.unlinkSync(path.join(dir, name)); return true; }
  catch (error) { if (error.code === "ENOENT") return false; throw error; }
}
async function publish(store, from, to, text) {
  await store.publish({ topic: "fabric.control.command", kind: "steer", from, to: to.id, text,
    data: { version: 1, commandId: text, replyTo: from.id, targetId: to.id, operation: "steer" } });
}
// A root that joins the spoke while its outbound ACK is held: the hub's lease-only sample sees new membership.
const late = [];
// Hub membership churn (one root's status flips each second), as Mains change state on a busy hub.
let churnAt, churnVersion = 1;
await beat(true);
let next;
seedStep("write-ready");
fs.writeFileSync(path.join(dir, "writer-ready"), "");
let tickerBusy = false;
const timer = setInterval(async () => {
  if (tickerBusy) return;
  tickerBusy = true;
  try {
    if (take("start-beats")) next = Date.now();
    if (next !== undefined && Date.now() >= next) { await beat(); next += 5_000; }
    if (take("start-churn")) {
      churnAt = Date.now();
      late.push(await seed(spoke, "ingress-spoke-late"));
      await renew(spoke, late, Date.now());
      seedStep("late-root");
    }
    if (churnAt !== undefined && Date.now() >= churnAt) {
      churnVersion += 1;
      writeParticipantFile(hub.root, participant(hubOwner.id, "ingress-hub", hubOwner.identity, churnVersion,
        churnVersion % 2 ? "idle" : "busy", Date.now()));
      churnAt += 1_000;
    }
    // A malformed hub participant row: every later hub pass is partial (it reconciles no omission).
    if (take("make-partial")) {
      await hub.put({ key: key("participants", "malformed"), identity: hubOwner.identity, value: { format: 1, id: "malformed" } });
      seedStep("partial-row");
    }
    if (take("publish-out")) await publish(hub, hubOwner.identity, owners[0].identity, "fixture-out");
    if (take("publish-in")) await publish(spoke, owners[0].identity, hubOwner.identity, "fixture-in");
  } catch (error) { clearInterval(timer); console.error(error); process.exitCode = 1; }
  finally { tickerBusy = false; }
}, 20);
process.once("SIGTERM", () => { clearInterval(timer); hub.closeState(); spoke.closeState(); });
