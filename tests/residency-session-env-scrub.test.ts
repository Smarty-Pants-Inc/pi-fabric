// test-reason: a residency launcher started from a principal's Pi must not carry that principal's session identity in its native environment (restart gates read /proc/<pid>/environ); only real launcher and host processes prove it.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { describe, expect, it } from "vitest";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { MeshStore } from "../src/mesh/store.js";
import type { FabricMainAgentTarget } from "../src/main-agent.js";
import { ResidencyClient } from "../src/residency/client.js";
import { residentRoot, type ResidentHostConfig, type ResidentHostOwner } from "../src/residency/protocol.js";
import { requestResidentWake, residentStartupReady } from "../src/residency/wake.js";
import { canonicalResidentWakeConfig } from "../src/residency/wake-index.js";
import { sealResidentLaunchBinaries } from "../src/residency/launch-config.js";
import { ParticipantDirectory } from "../src/topology/participant-directory.js";
import { launchLog, same, stopAllOwned, type LaunchLog } from "./helpers/owned-processes.js";

const launcherPath = path.resolve("dist/residency/launcher.js");
const hostPath = path.resolve("dist/residency/host.js");
const delay = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));
async function until(predicate: () => boolean, ms = 30_000) {
  const deadline = Date.now() + ms;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("resident session-environment deadline");
    await delay(20);
  }
}

// What the spawning principal's Pi carries: its launcher's session, its native Pi session,
// Fabric's role binding, its Herdr pane and its agent name (smarty-dev#25866).
const principal = {
  SESSION: `session:${randomUUID()}`,
  SESSION_FILE: path.join(os.tmpdir(), `${randomUUID()}.jsonl`),
  PI_SESSION_ID: randomUUID(),
  PI_SESSION_FILE: path.join(os.tmpdir(), `${randomUUID()}.jsonl`),
  PI_FABRIC_SESSION_ID: randomUUID(),
  PI_FABRIC_ROLE_SESSION: randomUUID(),
  PI_FABRIC_ROLE_PROJECT: "/principal/project",
  HERDR_PANE_ID: "w1A9:p4",
  HERDR_ENV: "1",
  HERDR_SOCKET_PATH: "/principal/herdr.sock",
  SMARTY_AGENT: "org-principal",
};
const ORDINARY = "FABRIC_RESIDENT_ENV_PROBE";

const environ = (pid: number): Map<string, string> => new Map(fs.readFileSync(`/proc/${pid}/environ`, "utf8")
  .split("\0").filter(Boolean).map(entry => [entry.slice(0, entry.indexOf("=")), entry.slice(entry.indexOf("=") + 1)]));
const principalNames = (env: Map<string, string>): string[] => [...env.keys()].filter(key => key in principal);

const fixture = (name: string) => {
  const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), `resident-env-${name}-`)));
  const ownership = launchLog(root);
  // A real resident host behind the launcher's ordinary script-runtime child path.
  const piBinary = path.join(root, "fake-pi.mjs");
  fs.writeFileSync(piBinary, `import {runResidentHostFromConfigPath} from ${JSON.stringify(pathToFileURL(hostPath).href)};\nawait runResidentHostFromConfigPath(process.env.PI_FABRIC_RESIDENT_CONFIG);\n`);
  const meshRoot = path.join(root, "mesh");
  const rootId = `session:env-${name}`;
  const config: ResidentHostConfig = { format: 1, rootId, sessionId: `env-${name}`, cwd: root,
    projectRoot: root, meshRoot, actorRoot: path.join(root, "actors"), residencyRoot: residentRoot(meshRoot, rootId),
    fullCodeMode: true, agents: { ...DEFAULT_FABRIC_CONFIG.agents, budgetUsd: 0 },
    mesh: { ...DEFAULT_FABRIC_CONFIG.mesh, residentIdleExitMs: 600_000 }, retention: DEFAULT_FABRIC_CONFIG.retention,
    workerPath: path.resolve("dist/worker.js"), fabricExtensionPath: path.resolve("dist/index.js"), piBinary,
    claudeBinary: "claude", vedaBinary: "veda",
    piModels: { available: [{ provider: "fixture", id: "visible" }], aliases: {}, defaultModel: "fixture/visible" } };
  fs.mkdirSync(config.residencyRoot, { recursive: true });
  const configPath = path.join(config.residencyRoot, "config.json");
  fs.writeFileSync(configPath, JSON.stringify(config));
  return { root, ownership, config, configPath };
};

/** The test runner plays the principal's Pi: its own environment carries the principal's identity. */
async function asPrincipal<T>(ownership: LaunchLog, run: () => Promise<T>): Promise<T> {
  const saved = new Map<string, string | undefined>();
  const set = { ...principal, ...ownership.env, [ORDINARY]: "kept" };
  for (const [key, value] of Object.entries(set)) { saved.set(key, process.env[key]); process.env[key] = value; }
  try { return await run(); }
  finally {
    for (const [key, value] of saved) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}

const assertScrubbed = (launcherPid: number, owner: ResidentHostOwner): void => {
  const launcher = environ(launcherPid);
  const host = environ(owner.pid);
  // Neither the launcher nor its resident child carries the principal's session identity...
  expect({ launcher: principalNames(launcher), host: principalNames(host) }).toEqual({ launcher: [], host: [] });
  // ...while the ordinary environment still flows, and the child carries only its own residency identity.
  expect(launcher.get(ORDINARY)).toBe("kept");
  expect(host.get(ORDINARY)).toBe("kept");
  expect(JSON.parse(host.get("PI_FABRIC_RESIDENT_LAUNCHER") ?? "{}")).toMatchObject({ pid: launcherPid });
};

const cleanup = async (root: string, ownership: LaunchLog): Promise<void> => {
  const live = () => ownership.owned().filter(record => same(record) && (() => {
    try { const stat = fs.readFileSync(`/proc/${record.pid}/stat`, "utf8"); return stat.slice(stat.lastIndexOf(")") + 2).split(" ")[0] !== "Z"; }
    catch { return false; }
  })());
  await stopAllOwned(live(), 2_000, 5_000);
  await until(() => live().length === 0);
  fs.rmSync(root, { recursive: true, force: true });
};

describe.skipIf(process.platform !== "linux" || !fs.existsSync(hostPath))("resident launch from a principal's session environment", () => {
  it("the client-started launcher and its resident host drop the principal's session identity and still serve", async () => {
    const { root, ownership, config } = fixture("client");
    const mesh = new MeshStore(config.meshRoot, 64 * 1024, 100);
    const participants = new ParticipantDirectory(mesh, { enabled: true, hostId: config.rootId, rootId: config.rootId,
      identity: { id: config.rootId, name: "Main", kind: "main", sessionId: config.sessionId } });
    let client: ResidencyClient | undefined;
    try {
      await asPrincipal(ownership, async () => {
        client = new ResidencyClient({ config, mesh, participants, mainAgent: { local: false } as FabricMainAgentTarget,
          hostPath: launcherPath, startupTimeoutMs: 30_000, commandTimeoutMs: 10_000 });
        // The residency starts and serves a real request.
        const actor = await client.createActor({ name: "env-scrub", instructions: "wait", residency: "durable", model: "fixture/visible" });
        expect(actor.name).toBe("env-scrub");
      });
      const owner = JSON.parse(fs.readFileSync(path.join(config.residencyRoot, "owner.json"), "utf8")) as ResidentHostOwner;
      const launcher = ownership.owned().filter(record => record.argv[0] === launcherPath && same(record));
      expect(launcher).toHaveLength(1);
      assertScrubbed(launcher[0]!.pid, owner);
    } finally {
      await client?.close();
      await cleanup(root, ownership);
      await participants.close(); mesh.closeState();
    }
  }, 60_000);

  it("the delivery-woken launcher and its resident host drop the principal's session identity and still start", async () => {
    const { root, ownership, config: selected, configPath } = fixture("wake");
    // A retained wake snapshot is the launch-sealed config a real host publishes.
    const config = { ...selected, ...sealResidentLaunchBinaries(selected, path.resolve(".")) };
    fs.writeFileSync(configPath, JSON.stringify(config));
    fs.writeFileSync(path.join(config.residencyRoot, "wake-routes.json"), JSON.stringify({ format: 1, rootId: config.rootId,
      hostId: `host:${randomUUID()}`, configJson: canonicalResidentWakeConfig(config), actors: [] }));
    try {
      await asPrincipal(ownership, () => requestResidentWake(config.residencyRoot, { id: `direct:${randomUUID()}` }, undefined, undefined,
        { allowed: () => true, exclusive: async callback => callback() }));
      expect(residentStartupReady(config.residencyRoot)).toBe(true);
      const owner = JSON.parse(fs.readFileSync(path.join(config.residencyRoot, "owner.json"), "utf8")) as ResidentHostOwner;
      const launcher = ownership.owned().filter(record => record.argv[0] === launcherPath && record.argv.includes("--wake") && same(record));
      expect(launcher).toHaveLength(1);
      assertScrubbed(launcher[0]!.pid, owner);
    } finally {
      await cleanup(root, ownership);
    }
  }, 60_000);

  it("a launcher that itself inherited the principal's identity still starts its resident host without it", async () => {
    const { root, ownership, config, configPath } = fixture("direct");
    try {
      // An older client spawned this launcher with the principal's whole environment.
      const launcher = spawn(process.execPath, [launcherPath, "--config", configPath], { detached: true, stdio: "ignore",
        env: { ...process.env, ...principal, ...ownership.env, [ORDINARY]: "kept" } });
      launcher.unref();
      await until(() => residentStartupReady(config.residencyRoot));
      const owner = JSON.parse(fs.readFileSync(path.join(config.residencyRoot, "owner.json"), "utf8")) as ResidentHostOwner;
      expect(principalNames(environ(launcher.pid!)).sort()).toEqual(Object.keys(principal).sort());
      const host = environ(owner.pid);
      expect(principalNames(host)).toEqual([]);
      expect(host.get(ORDINARY)).toBe("kept");
      expect(JSON.parse(host.get("PI_FABRIC_RESIDENT_LAUNCHER") ?? "{}")).toMatchObject({ pid: launcher.pid });
    } finally {
      await cleanup(root, ownership);
    }
  }, 60_000);
});
