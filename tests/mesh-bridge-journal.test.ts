import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { describe, expect, it } from "vitest";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";
import { writeHostLease } from "../src/topology/host-leases.js";
import { writeParticipantFile } from "../src/topology/participant-files.js";
import type { FabricParticipantRecord } from "../src/topology/types.js";

const cli = path.resolve(import.meta.dirname, "../bin/mesh-bridge");
const hash = (id: string) => createHash("sha256").update(id).digest("hex");
const hostKey = (id: string) => `topology/hosts/${hash(id)}`;
const participantKey = (id: string) => `topology/participants/${hash(id)}`;
const topic = (i: number) => `fleet.work.journal.${i}`;
const marker = "scratch reply body must not appear in the journal";
const workWarning = /^mesh-bridge: toLocal: dropped fleet\.work\.journal\.[0-9]+(?: |:).*not allowed/;
const overflow = "work refusals for other topics";

async function native(store: MeshStore, name: string) {
  const now = Date.now();
  const identity: MeshIdentity = { id: `session:${name}-00000000`, name, kind: "main", sessionId: `${name}-00000000` };
  const host = { format: 1, id: identity.id, rootId: identity.id, identity, startedAt: now, updatedAt: now, expiresAt: now + 180_000 };
  await store.put({ key: hostKey(identity.id), identity, value: host });
  writeHostLease(store.root, { id: host.id, rootId: host.rootId, identityId: identity.id,
    startedAt: now, updatedAt: now, expiresAt: host.expiresAt });
  const participant: FabricParticipantRecord = { format: 1, id: identity.id, kind: "root", rootId: identity.id,
    ownerHostId: identity.id, ownerIdentityId: identity.id, ownerIncarnation: `journal:${identity.id}`,
    name, label: name, status: "idle", runner: "pi", transport: "host", capabilities: ["steer", "followUp"],
    sessionId: `${name}-00000000`, startedAt: now, updatedAt: now, controlProtocol: "v1" };
  await store.put({ key: participantKey(identity.id), identity, value: participant });
  return { identity, participant };
}

function fixture() {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "bj-"));
  const home = path.join(root, "h"), runtime = path.join(root, "x");
  for (const dir of [home, runtime]) fs.mkdirSync(dir, { mode: 0o700 });
  const env = { PATH: process.env.PATH, HOME: home, XDG_RUNTIME_DIR: runtime, TMPDIR: root,
    NODE_OPTIONS: process.env.NODE_OPTIONS, // Keep the test harness's deletion guard in both binaries.
    PI_FABRIC_MESH_STATE_BACKEND: "file" };
  const open = (name: string) => new MeshStore(path.join(root, name), 256 * 1024, 500, { stateBackend: "file" });
  const hub = open("hub"), source = open("source"), target = open("target");
  const stops: Array<() => Promise<void>> = [];

  function start(peer: "source" | "target") {
    const cursor = path.join(root, `${peer}.json`);
    const child = spawn(process.execPath, [cli, "run", "--mesh", hub.root, "--name", "hub", "--remote", peer,
      "--cursor", cursor, "--log-level", "debug", "--", process.execPath, cli, "agent", "--mesh",
      (peer === "source" ? source : target).root, "--peer", "hub"], { cwd: root, env, stdio: ["ignore", "ignore", "pipe"] });
    let log = "", spawnError: Error | undefined;
    child.stderr!.setEncoding("utf8").on("data", (chunk: string) => { log += chunk; });
    const closed = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>(resolve => {
      child.once("error", error => { spawnError = error; });
      child.once("close", (code, signal) => resolve({ code, signal }));
    });
    const stop = async () => {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
      const kill = setTimeout(() => child.kill("SIGKILL"), 7_000);
      try {
        const exit = await closed;
        expect(exit, `${peer} exit:\n${log}`).toEqual({ code: 0, signal: null });
        expect(log).not.toContain(marker);
        expect(log).not.toContain("TEST_DELETION_REPORT");
      } finally { clearTimeout(kill); }
    };
    const waitFor = async (description: string, condition: () => boolean, timeoutMs = 12_000) => {
      const until = Date.now() + timeoutMs;
      while (child.exitCode === null && child.signalCode === null && !spawnError) {
        if (condition()) return;
        if (Date.now() >= until) break;
        await sleep(50);
      }
      throw new Error(`${peer} did not reach ${description}:\n${spawnError ?? ""}\n${log}`);
    };
    const through = () => {
      try { return (JSON.parse(fs.readFileSync(cursor, "utf8")) as { toLocal: { after: number } }).toLocal.after; }
      catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return -1;
        throw error;
      }
    };
    stops.push(stop);
    return { stop, waitFor, through, log: () => log, lines: () => log.trimEnd().split("\n") };
  }

  return { hub, source, target, start, async close() {
    try {
      const exits = await Promise.allSettled(stops.map(stop => stop()));
      const failed = exits.find(result => result.status === "rejected");
      if (failed) throw failed.reason;
    } finally {
      for (const store of [hub, source, target]) store.closeState();
      fs.rmSync(root, { recursive: true, force: true });
    }
  } };
}

async function workLink(f: ReturnType<typeof fixture>) {
  const [sender, recipient] = await Promise.all([native(f.source, "source"), native(f.target, "target")]);
  const to = recipient.identity.id;
  const target = f.start("target"), source = f.start("source");
  const origin = (id: string) => (f.hub.get(hostKey(id), { fresh: true })?.value as { remoteHost?: string } | undefined)?.remoteHost;
  await target.waitFor("target link and mirror", () => target.log().includes("linked hub <-> target") && origin(to) === "target");
  await source.waitFor("source link and mirror", () => source.log().includes("linked hub <-> source") && origin(sender.identity.id) === "source");
  return { ...source, warnings: () => source.lines().filter(line => workWarning.test(line)),
    publish: (i: number, address = to) => f.source.publish({ topic: topic(i), kind: "answer", from: sender.identity, to: address, text: marker }) };
}

async function undelivered(f: ReturnType<typeof fixture>, count: number) {
  for (let i = 1; i <= count; i++) {
    for (const store of [f.hub, f.target]) expect(await store.readAsync({ topic: topic(i), after: 0, limit: 1 })).toEqual([]);
  }
}

// Node sends a forced termination on Windows; these cases exercise graceful SIGTERM.
describe.skipIf(process.platform === "win32")("bridge journal over real stdio links", () => {
  it("keeps 31 first work warnings and emits no end lines for those singleton refusals", async () => {
    const f = fixture();
    try {
      const source = await workLink(f);
      for (let i = 1; i < 31; i++) await source.publish(i);
      const last = await source.publish(31);
      await source.waitFor("all 31 refusals checkpointed", () => source.through() >= last.sequence);
      await undelivered(f, 31);
      expect(source.warnings()).toHaveLength(31);
      await source.stop();
      expect(source.warnings().filter(line => line.includes("; ended after "))).toHaveLength(0);
      expect(source.warnings()).toHaveLength(31);
    } finally { await f.close(); }
  });

  it("flushes repeated work refusals and the trailing miss on a clean stop", async () => {
    const f = fixture();
    try {
      const source = await workLink(f);
      for (let i = 0; i < 3; i++) await source.publish(1);
      const miss = await source.publish(1, "nobody");
      await source.waitFor("three refusals and a miss checkpointed", () => source.through() >= miss.sequence);
      await undelivered(f, 1);
      expect(source.warnings()).toHaveLength(1);
      const summaries = () => source.lines().filter(line => line.includes("events not addressed across"));
      expect(summaries()).toEqual([]);
      await source.stop();
      expect(summaries()).toEqual([expect.stringContaining("misses: toLocal/filter/recipient-not-addressed=1")]);
      expect(source.warnings().slice(1)).toEqual([
        `mesh-bridge: toLocal: dropped ${topic(1)}: not allowed; ended after 3 occurrences (2 since last report); shutdown`,
      ]);
    } finally { await f.close(); }
  });

  it.each(["full sync", "shutdown"] as const)("keeps one partial-presence episode through 1, 2, 1 drops until %s", async end => {
    const f = fixture();
    try {
      const first = await native(f.source, "first"), second = await native(f.source, "second");
      const source = f.start("source");
      await source.waitFor("complete initial sync", () => source.log().includes("linked hub <-> source") &&
        source.log().includes("partial=false dropped=0"));
      const change = async (record: typeof first, conflict: boolean, expected: number) => {
        const key = participantKey(record.identity.id);
        const state = f.source.get(key)!;
        const updatedAt = Math.max(Date.now(), state.updatedAt + 1);
        const start = source.log().length;
        writeParticipantFile(f.source.root, { key, version: 1, updatedAt, updatedBy: record.identity,
          value: { ...record.participant, name: conflict ? "conflicting copy" : record.participant.name, updatedAt } });
        await source.waitFor(`sync with ${expected} drops`, () => source.log().slice(start).includes(`partial=${expected > 0} dropped=${expected}\n`));
      };
      const warnings = () => source.lines().filter(line => line.startsWith("mesh-bridge: presence: "));
      const firstWarning = "mesh-bridge: presence: 1 dropped records; this sync is partial, omissions held; reasons: conflicting-copy:topology/participants=1";
      await change(first, true, 1);
      await change(second, true, 2);
      await change(second, false, 1);
      expect(warnings()).toEqual([firstWarning]);
      if (end === "full sync") {
        await change(first, false, 0);
        await source.waitFor("episode ended on full sync", () => warnings().some(line => line.includes("; ended after ")));
      }
      await source.stop();
      const total = source.lines().filter(line => line.includes("partial=true dropped=")).length;
      expect(total).toBeGreaterThanOrEqual(3);
      expect(warnings()).toEqual([firstWarning, `${firstWarning}; ended after ${total} occurrences (${total - 1} since last report)` +
        (end === "shutdown" ? "; shutdown" : "")]);
    } finally { await f.close(); }
  }, 30_000);

  it("counts 40 work topics with no per-event INFO for overflow, even with no further traffic", async () => {
    const f = fixture();
    try {
      const source = await workLink(f);
      for (let i = 1; i <= 40; i++) await source.publish(i);
      for (let i = 33; i < 40; i++) await source.publish(i);
      const last = await source.publish(40);
      await source.waitFor("all 48 refusals checkpointed", () => source.through() >= last.sequence);
      await undelivered(f, 40);
      expect(source.warnings().filter(line => /journal\.(3[3-9]|40)(?: |:)/.test(line))).toHaveLength(0);
      expect(source.warnings()).toHaveLength(32);
      const summaries = () => source.lines().filter(line => line.includes(overflow));
      await source.waitFor("timed overflow summary with no follow-up input", () => summaries().length > 0, 72_000);
      expect(summaries()).toEqual([`mesh-bridge: bridge: ${overflow} (toLocal=16)`]);

      await source.publish(33);
      await source.publish(40);
      const miss = await source.publish(40, "nobody");
      await source.waitFor("second overflow burst and trailing miss checkpointed", () => source.through() >= miss.sequence);
      await source.stop();
      expect(source.warnings()).toHaveLength(32);
      expect(summaries()).toEqual([
        `mesh-bridge: bridge: ${overflow} (toLocal=16)`,
        expect.stringContaining(`; ${overflow} (toLocal=2)`),
      ]);
      expect(summaries()[1]).toContain("misses: toLocal/filter/recipient-not-addressed=1");
    } finally { await f.close(); }
  }, 100_000);
});
