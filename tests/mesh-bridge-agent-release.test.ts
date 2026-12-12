import { spawn, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { MeshStore, type MeshIdentity } from "../src/mesh/store.js";
import { writeHostLease } from "../src/topology/host-leases.js";

const project = path.resolve(import.meta.dirname, "..");
const hubRelease = "a".repeat(40);
const otherRelease = "b".repeat(40);
const topic = "fleet.work.release-check.1";
const alarmSender: MeshIdentity = { id: "bridge:hub", name: "mesh-bridge", kind: "main" };
// Optional compiled pre-routing generation, used as the actual agent in the refusal case.
const legacyDist = process.env.PI_TEST_BRIDGE_RELEASE_LEGACY_DIST;
const mismatch = {
  install: otherRelease, agentRelease: otherRelease, comparison: "mismatch",
  warning: `remote agent release ${otherRelease} differs from hub release ${hubRelease}`,
};
const unknownWarning = `remote agent release unknown (not reported); cannot compare with hub release ${hubRelease}`;

function retainedEvidenceRoot(): string {
  const cleanupRoot = fs.realpathSync(os.tmpdir());
  const base = path.resolve(process.env.PI_TEST_BRIDGE_RELEASE_EVIDENCE ?? path.dirname(cleanupRoot));
  const check = (dir: string) => {
    if (dir === cleanupRoot || dir.startsWith(cleanupRoot + path.sep)) {
      throw new Error("PI_TEST_BRIDGE_RELEASE_EVIDENCE must be outside the Vitest cleanup root");
    }
  };
  check(base);
  fs.mkdirSync(base, { recursive: true, mode: 0o700 });
  const realBase = fs.realpathSync(base);
  check(realBase);
  return fs.mkdtempSync(path.join(realBase, "bridge-release-evidence-"));
}

function retainMeshFiles(root: string, evidence: string): void {
  // The event logs omit participant and lease transitions recorded in each peer's state journal.
  const traces = ["hub", "agent"].flatMap(peer => [`${peer}/events.jsonl`, `${peer}/state.read-journal.jsonl`]);
  for (const file of [...traces, "cursor.json", "cursor.json.status.json", "cursor.json.last-stall-reason"]) {
    const source = path.join(root, file);
    if (!fs.existsSync(source)) continue;
    const dest = path.join(evidence, file);
    fs.mkdirSync(path.dirname(dest), { recursive: true });
    // Evidence outside the deletion guard must be create-only, never an overwrite.
    fs.writeFileSync(dest, fs.readFileSync(source), { flag: "wx" });
  }
}
const key = (table: string, id: string) => `topology/${table}/${createHash("sha256").update(id).digest("hex")}`;

async function nativeRoot(store: MeshStore, name: string): Promise<MeshIdentity> {
  const sessionId = randomUUID();
  const identity: MeshIdentity = { id: `session:${sessionId}`, name, kind: "main", sessionId };
  const now = Date.now();
  const lease = { id: identity.id, rootId: identity.id, startedAt: now, updatedAt: now, expiresAt: now + 60_000 };
  await store.put({ key: key("hosts", identity.id), identity, value: { format: 1, ...lease, identity } });
  writeHostLease(store.root, { ...lease, identityId: identity.id });
  await store.put({ key: key("participants", identity.id), identity, value: {
    format: 1, id: identity.id, kind: "root", rootId: identity.id, ownerHostId: identity.id, ownerIdentityId: identity.id,
    ownerIncarnation: `test:${identity.id}`, name, label: name, status: "idle", runner: "pi", transport: "host",
    capabilities: ["steer", "followUp"], sessionId, startedAt: now, updatedAt: now, controlProtocol: "v1",
  } });
  return identity;
}

// Use the built CLI for both ends over real stdio, with the test harness's Node deletion guard
// and private scratch mesh roots. Keep evidence outside both fixture and global teardown.
describe.skipIf(process.platform === "win32")("bridge agent release over a real link", () => {
  let scratch: string, evidence: string;
  const bin = (release: string) => path.join(scratch, "releases", release, "bin", "mesh-bridge");
  beforeAll(() => {
    evidence = retainedEvidenceRoot();
    console.info(`Bridge release evidence: ${evidence}`);
    scratch = fs.mkdtempSync(path.join(os.tmpdir(), "mar-"));
    fs.symlinkSync(path.join(project, "node_modules"), path.join(scratch, "node_modules"));
    for (const release of [hubRelease, otherRelease, "unversioned", ...(legacyDist ? ["legacy"] : [])]) {
      const root = path.dirname(path.dirname(bin(release)));
      fs.mkdirSync(path.dirname(bin(release)), { recursive: true });
      fs.copyFileSync(path.join(project, "bin", "mesh-bridge"), bin(release));
      fs.writeFileSync(path.join(root, "package.json"), '{"type":"module"}');
      fs.cpSync(release === "legacy" ? legacyDist! : path.join(project, "dist"), path.join(root, "dist"), { recursive: true });
    }
  });
  afterAll(() => { if (scratch) fs.rmSync(scratch, { recursive: true, force: true }); });

  it.each([
    { scenario: "different release", ...mismatch, target: "hub" },
    { scenario: "same release", install: hubRelease, agentRelease: hubRelease, comparison: "match", target: "hub" },
    { scenario: "agent without an advertised release", install: "unversioned", agentRelease: null, comparison: "unknown",
      warning: unknownWarning, target: "hub" },
    { scenario: "release drift addressed to a spoke Main", ...mismatch, target: "spoke" },
    ...(legacyDist ? [{ scenario: "release alarm refused by a legacy spoke", install: "legacy", agentRelease: null, comparison: "unknown",
      warning: unknownWarning, target: "legacy-spoke" }] : []),
  ])("forwards traffic and reports $scenario", async ({ install, agentRelease, comparison, warning, target }) => {
    const root = fs.mkdtempSync(path.join(scratch, "link-"));
    const output = fs.mkdtempSync(path.join(evidence, `${target}-${comparison}-`));
    try {
      const runtime = path.join(root, "runtime");
      fs.mkdirSync(runtime, { mode: 0o700 });
      const open = (name: string) => new MeshStore(path.join(root, name), 256 * 1024, 500, { stateBackend: "file" });
      const hub = open("hub"), agent = open("agent");
      try {
        const owner = await nativeRoot(hub, "owner");
        const sender = await nativeRoot(agent, "sender");
        const to = target === "hub" ? owner.id : sender.id;
        const cursor = path.join(root, "cursor.json");
        const env = { PATH: process.env.PATH, HOME: root, XDG_RUNTIME_DIR: runtime, TMPDIR: root, NODE_OPTIONS: process.env.NODE_OPTIONS,
          PI_FABRIC_MESH_STATE_BACKEND: "file", PI_FABRIC_MESH_ALARM_TO: to };
        const child = spawn(process.execPath, [bin(hubRelease), "run", "--mesh", hub.root, "--name", "hub", "--remote", "remote",
          "--cursor", cursor, "--", process.execPath, bin(install), "agent", "--mesh", agent.root, "--peer", "hub"],
        { cwd: root, env, stdio: ["ignore", "pipe", "pipe"] });
        let stderr = "", stdout = "", spawnError: Error | undefined;
        child.stdout!.setEncoding("utf8").on("data", (chunk: string) => { stdout += chunk; });
        child.stderr!.setEncoding("utf8").on("data", (chunk: string) => { stderr += chunk; });
        child.once("error", error => { spawnError = error; });
        const closed = new Promise(resolve => child.once("close", (code, signal) => resolve({ code, signal })));
        try {
          const ready = () => {
            if (spawnError || child.exitCode !== null || child.signalCode !== null) throw new Error(`Bridge exited: ${spawnError ?? stderr}`);
            expect(stderr).toContain("linked hub <-> remote");
          };
          await vi.waitFor(ready, { timeout: 10_000 });
          fs.writeFileSync(path.join(output, "cursor.at-link.json"), fs.readFileSync(cursor), { flag: "wx" });
          const status = spawnSync(process.execPath, [bin(hubRelease), "status", "--cursor", cursor],
            { cwd: root, env, encoding: "utf8", timeout: 3_000 });
          fs.writeFileSync(path.join(output, "status.stdout.json"), status.stdout ?? "");
          fs.writeFileSync(path.join(output, "status.stderr.log"), status.stderr ?? "");
          expect(status.error).toBeUndefined();
          expect(status.status, status.stderr).toBe(0);
          const expectedStatus = { v: 1, host: "hub", peer: "remote", agentProtocol: 2,
            agentRelease, hubRelease, releaseComparison: comparison, observedAt: expect.any(String) };
          expect(JSON.parse(status.stdout)).toMatchObject(expectedStatus);
          const sent = await agent.publish({ topic, kind: "progress", from: sender, to: owner.id, text: "link works" });
          await vi.waitFor(() => {
            ready();
            expect(hub.read({ topic })).toMatchObject([{ to: owner.id, text: "link works", verification: "bridge",
              data: { bridge: { id: sent.id } } }]);
          }, { timeout: 10_000 });
          const releaseAlarms = (mesh: MeshStore) => mesh.read({ topic: "ops.owner" }).filter(event => event.kind === "bridge.release.alarm");
          const releaseAlarm = { from: alarmSender, to, text: warning, data: expectedStatus };
          if (warning) await vi.waitFor(() => {
            expect(stderr.split("\n").filter(line => line.startsWith("mesh-bridge: WARN "))).toEqual([`mesh-bridge: WARN hub <-> remote: ${warning}`]);
            expect(releaseAlarms(hub)).toMatchObject([releaseAlarm]);
          }, { timeout: 2_000 });
          else {
            expect(stderr).not.toContain("mesh-bridge: WARN ");
            expect(releaseAlarms(hub)).toEqual([]);
          }
          if (target !== "hub") {
            // This known alarm follows the release alarm on the same sender, topic and route.
            const control = await hub.publish({ topic: "ops.owner", kind: "bridge.delivery-age.alarm", from: alarmSender, to });
            await vi.waitFor(() => {
              ready();
              expect(agent.read({ topic: "ops.owner" }).filter(event => event.kind === control.kind)).toMatchObject([
                { from: alarmSender, to, verification: "bridge", data: { bridge: { id: control.id } } },
              ]);
            }, { timeout: 10_000 });
            if (target === "spoke") expect(releaseAlarms(agent)).toMatchObject([{ ...releaseAlarm, verification: "bridge",
              data: { ...expectedStatus, bridge: { from: "hub", id: releaseAlarms(hub)[0]!.id } } }]);
            else {
              expect(stderr).toContain("Bridge agent: Bridge topic is not allowed: ops.owner");
              expect(releaseAlarms(agent)).toEqual([]);
            }
          }
        } finally {
          child.kill("SIGTERM");
          const kill = setTimeout(() => child.kill("SIGKILL"), 7_000);
          try {
            const exit = await closed;
            fs.writeFileSync(path.join(output, "link.stdout.log"), stdout);
            fs.writeFileSync(path.join(output, "link.stderr.log"), stderr);
            fs.writeFileSync(path.join(output, "link-exit.json"), JSON.stringify({ exit, spawnError: spawnError?.message }) + "\n");
            expect(exit, stderr).toEqual({ code: 0, signal: null });
          } finally { clearTimeout(kill); }
          expect(stderr).not.toContain("TEST_DELETION_REPORT");
        }
      } finally {
        hub.closeState();
        agent.closeState();
      }
    } finally {
      retainMeshFiles(root, output);
    }
  }, 45_000);
});
