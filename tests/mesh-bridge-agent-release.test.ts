import { execFileSync, spawn } from "node:child_process";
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
// and private scratch mesh roots. Only the installation directory changes between cases.
describe.skipIf(process.platform === "win32")("bridge agent release over a real link", () => {
  let scratch: string;
  const bin = (release: string) => path.join(scratch, "releases", release, "bin", "mesh-bridge");
  beforeAll(() => {
    scratch = fs.mkdtempSync(path.join(os.tmpdir(), "mar-"));
    fs.symlinkSync(path.join(project, "node_modules"), path.join(scratch, "node_modules"));
    for (const release of [hubRelease, otherRelease, "unversioned"]) {
      const root = path.dirname(path.dirname(bin(release)));
      fs.mkdirSync(path.dirname(bin(release)), { recursive: true });
      fs.copyFileSync(path.join(project, "bin", "mesh-bridge"), bin(release));
      fs.writeFileSync(path.join(root, "package.json"), '{"type":"module"}');
      fs.cpSync(path.join(project, "dist"), path.join(root, "dist"), { recursive: true });
    }
  });
  afterAll(() => { if (scratch) fs.rmSync(scratch, { recursive: true, force: true }); });

  it.each([
    { scenario: "different release", install: otherRelease, agentRelease: otherRelease, comparison: "mismatch",
      warning: `remote agent release ${otherRelease} differs from hub release ${hubRelease}` },
    { scenario: "same release", install: hubRelease, agentRelease: hubRelease, comparison: "match", warning: undefined },
    { scenario: "agent without an advertised release", install: "unversioned", agentRelease: null, comparison: "unknown",
      warning: `remote agent release unknown (not reported); cannot compare with hub release ${hubRelease}` },
  ])("forwards traffic and reports $scenario", async ({ install, agentRelease, comparison, warning }) => {
    const root = fs.mkdtempSync(path.join(scratch, "link-"));
    const runtime = path.join(root, "runtime");
    fs.mkdirSync(runtime, { mode: 0o700 });
    const open = (name: string) => new MeshStore(path.join(root, name), 256 * 1024, 500, { stateBackend: "file" });
    const hub = open("hub"), agent = open("agent");
    try {
      const owner = await nativeRoot(hub, "owner");
      const sender = await nativeRoot(agent, "sender");
      const cursor = path.join(root, "cursor.json");
      const env = { PATH: process.env.PATH, HOME: root, XDG_RUNTIME_DIR: runtime, TMPDIR: root, NODE_OPTIONS: process.env.NODE_OPTIONS,
        PI_FABRIC_MESH_STATE_BACKEND: "file", PI_FABRIC_MESH_ALARM_TO: owner.id };
      const child = spawn(process.execPath, [bin(hubRelease), "run", "--mesh", hub.root, "--name", "hub", "--remote", "remote",
        "--cursor", cursor, "--", process.execPath, bin(install), "agent", "--mesh", agent.root, "--peer", "hub"],
      { cwd: root, env, stdio: ["ignore", "ignore", "pipe"] });
      let stderr = "", spawnError: Error | undefined;
      child.stderr!.setEncoding("utf8").on("data", (chunk: string) => { stderr += chunk; });
      child.once("error", error => { spawnError = error; });
      const closed = new Promise(resolve => child.once("close", (code, signal) => resolve({ code, signal })));
      try {
        const ready = () => {
          if (spawnError || child.exitCode !== null || child.signalCode !== null) throw new Error(`Bridge exited: ${spawnError ?? stderr}`);
          expect(stderr).toContain("linked hub <-> remote");
        };
        await vi.waitFor(ready, { timeout: 10_000 });
        const sent = await agent.publish({ topic, kind: "progress", from: sender, to: owner.id, text: "link works" });
        await vi.waitFor(() => {
          ready();
          expect(hub.read({ topic })).toMatchObject([{ to: owner.id, text: "link works", verification: "bridge",
            data: { bridge: { id: sent.id } } }]);
        }, { timeout: 10_000 });
        const expectedStatus = { v: 1, host: "hub", peer: "remote", agentProtocol: 2,
          agentRelease, hubRelease, releaseComparison: comparison, observedAt: expect.any(String) };
        const diagnostics = () => ({
          warnings: stderr.split("\n").filter(line => line.startsWith("mesh-bridge: WARN ")),
          alarms: hub.read({ topic: "ops.owner" }).filter(event => event.kind === "bridge.release.alarm"),
        });
        if (warning) await vi.waitFor(() => expect(diagnostics()).toMatchObject({
          warnings: [`mesh-bridge: WARN hub <-> remote: ${warning}`], alarms: [{ to: owner.id, text: warning, data: expectedStatus }],
        }), { timeout: 2_000 });
        else expect(diagnostics()).toEqual({ warnings: [], alarms: [] });
        const status = execFileSync(process.execPath, [bin(hubRelease), "status", "--cursor", cursor], { cwd: root, env, encoding: "utf8" });
        expect(JSON.parse(status)).toMatchObject(expectedStatus);
      } finally {
        child.kill("SIGTERM");
        const kill = setTimeout(() => child.kill("SIGKILL"), 7_000);
        try { expect(await closed, stderr).toEqual({ code: 0, signal: null }); }
        finally { clearTimeout(kill); }
        expect(stderr).not.toContain("TEST_DELETION_REPORT");
      }
    } finally {
      hub.closeState();
      agent.closeState();
    }
  }, 25_000);
});
