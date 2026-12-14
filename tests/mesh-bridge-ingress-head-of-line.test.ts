import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import readline from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { build } from "esbuild";
import { afterAll, beforeAll, expect, it } from "vitest";
import { readHostLease, type FabricHostLease } from "../src/topology/host-leases.js";

const fixture = (part: string) => path.resolve(`tests/fixtures/bridge-ingress-head-of-line-${part}.mjs`);
const ownerIds = Array.from({ length: 32 }, (_, i) => `session:ingress-spoke-${i}`);
const holdMs = 25_000;
let bundle: string;

beforeAll(async () => {
  bundle = fs.mkdtempSync(path.join(os.tmpdir(), "ingress-head-of-line-build-"));
  fs.symlinkSync(path.resolve("node_modules"), path.join(bundle, "node_modules"), process.platform === "win32" ? "junction" : "dir");
  const injections: Record<string, Array<[string, string]>> = {
    "state-file.ts": [["    // Only bridge batches with a prepare callback", `    if (timing?.operation === "bridge-presence-mirror") await stage("mirror-file-write");\n    // Only bridge batches with a prepare callback`]],
    "event-log.ts": [["    // Freeze ordinary payload/principal bytes once, even if archive validation retries.", `    await stage("traffic-publish");\n    // Freeze ordinary payload/principal bytes once, even if archive validation retries.`]],
    "bridge-agent.ts": [["        reply(response);", `        if (response.notification === "change" && response.kind === "lease") mark("agent:stdio-lease-hint");\n        reply(response);`]],
    "bridge.ts": [
      ["        if (!pending) return;\n        this.#pending.delete(response.id as number);", `        if (!pending) return;\n        mark("hub:reply:" + response.id);\n        this.#pending.delete(response.id as number);`],
      ["      this.output.write(`${JSON.stringify({ id, op,", `      mark("hub:send:" + op + ":" + id);\n      this.output.write(\`\${JSON.stringify({ id, op,`],
    ],
  };
  await build({ entryPoints: { "mesh-bridge": fixture("cli"), "native-writer": fixture("writer"),
    "mesh/bridge-agent-worker": path.resolve("src/mesh/bridge-agent-worker.ts") },
    outdir: bundle, bundle: true, platform: "node", format: "esm", target: "node24", packages: "external",
    plugins: [{ name: "ingress-stage", setup(builder) {
      builder.onLoad({ filter: /[\\/]mesh[\\/](?:state-file|event-log|bridge-agent|bridge)\.ts$/ }, args => {
        let contents = fs.readFileSync(args.path, "utf8");
        for (const [anchor, replacement] of injections[path.basename(args.path)]!) {
          if (contents.split(anchor).length !== 2) throw new Error(`Missing or ambiguous stage anchor: ${anchor}`);
          contents = contents.replace(anchor, replacement);
        }
        return { contents: `import { stage, mark } from ${JSON.stringify(fixture("stage"))};\n${contents}`,
          loader: "ts", resolveDir: path.dirname(args.path) };
      });
    } }] });
  fs.writeFileSync(path.join(bundle, "package.json"), '{"type":"module"}');
}, 30_000);
afterAll(() => { if (bundle) fs.rmSync(bundle, { recursive: true, force: true }); });

type Stamp = { at: number; stage: string };
const evidenceDir = process.env.FABRIC_INGRESS_EVIDENCE;
const count = (stages: Stamp[], pattern: RegExp, after = 0, before = Infinity) =>
  stages.filter(({ stage, at }) => at >= after && at <= before && pattern.test(stage)).length;
// `churn` and `partial` hold the outbound mirror ACK as `mirror` does. Under `churn` the hub's own membership changes
// every second and a root joins the spoke; under `partial` every hub pass is partial. Neither may stop ingress renewal.
type Arm = "control" | "mirror" | "traffic" | "churn" | "partial";
const measureArm = async (arm: Arm) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), `ingress-${arm}-`));
  const hub = path.join(dir, "hub"), spoke = path.join(dir, "spoke");
  const children: Array<{ child: ChildProcess; done: Promise<void> }> = [];
  const stages: Stamp[] = [];
  const print = (message: string) => {
    if (evidenceDir) fs.appendFileSync(path.join(evidenceDir, `${arm}.log`), `${message}\n`);
  };
  const evidence = (data: object) => print(JSON.stringify(data));
  const touch = (name: string) => fs.writeFileSync(path.join(dir, name), "");
  const exists = (name: string) => fs.existsSync(path.join(dir, name));
  const mark = (stage: string) => { const row = { at: Date.now(), stage }; stages.push(row); evidence(row); return row.at; };
  const inheritedEnv = () => Object.fromEntries(Object.entries(process.env)
    .filter(([key]) => !/^(PI_FABRIC_|FABRIC_|PI_)/i.test(key)));
  const start = (name: string, args: string[]) => {
    const child = spawn(process.execPath, [path.join(bundle, `${name}.js`), ...args], {
      cwd: dir, stdio: ["ignore", "ignore", "pipe"],
      // Inherit the platform environment (Windows children need more than PATH and SystemRoot, e.g. for the
      // state store's ACL probe), but not this process's Fabric settings; the overrides isolate the store.
      env: { ...inheritedEnv(), HOME: dir, USERPROFILE: dir, XDG_RUNTIME_DIR: dir, FIXTURE_STAGE_DIR: dir },
    });
    const stderr = child.stderr!;
    let stderrTail = "";
    stderr.setEncoding("utf8").on("data", (chunk: string) => { stderrTail = (stderrTail + chunk).slice(-4096); });
    readline.createInterface({ input: stderr }).on("line", line => {
      const stageAt = line.indexOf("fixture-stage ");
      if (stageAt >= 0) stages.push(JSON.parse(line.slice(stageAt + "fixture-stage ".length)) as Stamp);
      print(`${Date.now()} ${name}: ${line}`);
    });
    const done = new Promise<void>(resolve => { child.once("close", () => resolve()); });
    children.push({ child, done });
    return { child, stderrTail: () => stderrTail.trimEnd() };
  };
  const until = async <T>(what: string, probe: () => T | undefined | false, ms = 12_000): Promise<T> => {
    const deadline = Date.now() + ms;
    for (;;) {
      for (const { child } of children) if (child.exitCode !== null || child.signalCode !== null) {
        throw new Error(`Child exited awaiting ${what}: exit=${child.exitCode}, signal=${child.signalCode}`);
      }
      const value = probe();
      if (value !== undefined && value !== false) return value;
      if (Date.now() >= deadline) throw new Error(`Timed out awaiting ${what}`);
      await delay(25);
    }
  };
  const reads = (root: string) => ownerIds.map(id => readHostLease(root, id));
  const live = (): FabricHostLease[] | undefined => {
    const rows = reads(hub);
    return rows.every(row => row?.mirror?.remoteHost === "spoke" && row.expiresAt > Date.now()) ? rows as FabricHostLease[] : undefined;
  };
  const eventCount = (root: string, text: string) => {
    try { return fs.readFileSync(path.join(root, "events.jsonl"), "utf8").split("\n").filter(row => row.includes(`"text":"${text}"`)).length; }
    catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return 0; throw error; }
  };
  const gate = arm === "traffic" ? "traffic-publish" : "mirror-file-write";
  const found = (stage: string) => stages.find(row => row.stage === stage);
  try {
    const writer = start("native-writer", [dir]);
    try {
      await until("native writer seed", () => exists("writer-ready"));
    } catch (cause) {
      const progress = stages.filter(row => row.stage.startsWith("writer-seed:")).at(-1);
      throw new Error(`Native writer did not reach writer-ready: exit=${writer.child.exitCode}, signal=${writer.child.signalCode}; ` +
        `last seed step=${progress?.stage ?? "(none)"}\nstderr tail:\n${writer.stderrTail() || "(empty)"}`, { cause });
    }
    expect(fs.existsSync(path.join(hub, "state.db"))).toBe(true);
    expect(fs.existsSync(path.join(spoke, "state.json"))).toBe(true);
    expect(fs.existsSync(path.join(spoke, "state.db"))).toBe(false);
    start("mesh-bridge", ["run", "--mesh", hub, "--name", "hub", "--remote", "spoke", "--cursor", path.join(dir, "cursor.json"),
      "--call-timeout-ms", "120000", "--log-level", "debug", "--", process.execPath, path.join(bundle, "mesh-bridge.js"),
      "agent", "--mesh", spoke, "--peer", "hub", "--log-level", "debug"]);
    await until("warm mirrored leases and subscribed pass", () => live() && readHostLease(spoke, "session:ingress-hub")?.mirror &&
      stages.filter(row => row.stage.startsWith("hub:send:mirror:") &&
        found(`hub:reply:${row.stage.split(":").at(-1)}`)).length >= 2);
    const warm = live()!;
    const idleAt = mark("driver:idle-start");
    await delay(2_000);
    const idleSamples = count(stages, /^hub:send:(presence|ingressLeases):/, idleAt);
    evidence({ idleSamples, idleMs: Date.now() - idleAt });
    expect(idleSamples).toBe(0);
    if (arm === "partial") {
      touch("make-partial");
      const partialAt = (await until("partial hub row", () => found("writer-seed:partial-row"))).at;
      // Let the pass that row starts finish unheld, so the gate below holds a later one.
      await until("a partial pass's mirror ACK", () => stages.some(row => row.at >= partialAt &&
        row.stage.startsWith("hub:send:mirror:") && found(`hub:reply:${row.stage.split(":").at(-1)}`)));
    }
    touch(`arm-${gate}`);
    if (arm === "traffic") touch("publish-out");
    touch("start-beats");
    const entered = await until(gate, () => found(`${gate}:entered`));
    const initial = arm === "traffic" ? live()! : await until("matching hub install", () => {
      const rows = live();
      return rows && rows.every((row, i) => row.updatedAt > warm[i]!.updatedAt) ? rows : undefined;
    });
    const heldAt = mark("driver:hold-start");
    expect(initial).toHaveLength(ownerIds.length);
    if (arm === "churn") touch("start-churn");
    if (arm === "control") touch("release");
    // This inbound command should arrive once, even while either outbound RPC is parked.
    touch("publish-in");
    if (arm !== "traffic") touch("publish-out");
    const firstAdvances: Array<number | undefined> = [];
    const minSlack = Array<number>(ownerIds.length).fill(Infinity);
    const last = initial.slice();
    const relevant = (row?: FabricHostLease) => row?.mirror?.sourceUpdatedAt;
    while (Date.now() < heldAt + holdMs) {
      const now = Date.now();
      reads(hub).forEach((row, i) => {
        const prev = last[i]!;
        if (row && relevant(row) !== relevant(prev)) {
          firstAdvances[i] ??= now;
          minSlack[i] = Math.min(minSlack[i]!, prev.expiresAt - now);
        }
        if (!row || (now >= prev.expiresAt && relevant(row) === relevant(prev))) minSlack[i] = Math.min(minSlack[i]!, prev.expiresAt - now);
        if (row) last[i] = row;
      });
      await delay(50);
    }
    const endHold = mark("driver:hold-end");
    const atRelease = reads(hub);
    const lateAtRelease = readHostLease(hub, "session:ingress-spoke-late");
    const native = reads(spoke);
    const beats = fs.readFileSync(path.join(dir, "writer.jsonl"), "utf8").trim().split("\n")
      .map(line => JSON.parse(line) as { at: number; writtenAt: number; owners: number });
    const nBeats = beats.filter(({ at, writtenAt }) => at >= heldAt && writtenAt <= endHold);
    const hints = count(stages, /^agent:stdio-lease-hint$/, heldAt, endHold);
    const advances = firstAdvances.filter(at => at !== undefined);
    const lapsed = minSlack.filter(slack => slack <= 0).length;
    const during = eventCount(hub, "fixture-in");
    const report = { arm, holdMs: endHold - heldAt, enteredAt: entered.at, heldAt, endHold, idleSamples, nBeats, hints,
      freshAtEnd: atRelease.filter(row => row && row.expiresAt > endHold).length, lapsed,
      advanced: advances.length, beforeDeadline: firstAdvances.filter((at, i) => at !== undefined && at < initial[i]!.expiresAt).length,
      maxFirstAdvanceMs: advances.length ? Math.max(...advances.map(at => at! - heldAt)) : null,
      earliestDeadlineMs: Math.min(...initial.map(row => row.expiresAt - heldAt)), minSlackMs: Math.min(...minSlack),
      fullSamples: count(stages, /^hub:send:presence:/, heldAt, endHold),
      ingressSamples: count(stages, /^hub:send:ingressLeases:/, heldAt, endHold), inboundEventsDuringHold: during };
    evidence(report);
    console.log("bridge ingress evidence", JSON.stringify(report));
    expect(nBeats.length).toBeGreaterThanOrEqual(4);
    expect(nBeats.every(beat => beat.owners === ownerIds.length)).toBe(true);
    expect(native.every((row, i) => row && row.expiresAt > endHold && row.updatedAt > initial[i]!.updatedAt)).toBe(true);
    expect(hints).toBeGreaterThanOrEqual(3);
    if (arm !== "control") {
      expect(found(`${gate}:released`)).toBeUndefined();
      touch("release");
    }
    const released = await until("one barrier release", () => found(`${gate}:released`));
    const recoveryCheckAt = Date.now();
    const recovered = await until("fresh mirror after release", () => {
      const rows = live();
      return rows?.every((row, i) => row.updatedAt > initial[i]!.updatedAt) ? rows : undefined;
    });
    evidence({ releaseToFreshCheckMs: Date.now() - released.at, recoveryWaitMs: Date.now() - recoveryCheckAt, minSourceVersion: Math.min(...recovered.map(row => row.updatedAt)) });
    await until("both traffic publications", () => eventCount(hub, "fixture-in") === 1 && eventCount(spoke, "fixture-out") === 1);
    await delay(500);
    expect(eventCount(hub, "fixture-in")).toBe(1);
    expect(eventCount(spoke, "fixture-out")).toBe(1);
    expect(count(stages, /^hub:send:hello:/)).toBe(2);
    expect(report.advanced).toBe(ownerIds.length);
    expect(report.beforeDeadline).toBe(ownerIds.length);
    expect(report.freshAtEnd).toBe(ownerIds.length);
    expect(report.lapsed).toBe(0);
    if (arm === "churn") {
      // Installed during the hold from the ingress sample itself, and still live at its end.
      expect(found("writer-seed:late-root")).toBeDefined();
      expect(lateAtRelease?.mirror?.remoteHost).toBe("spoke");
      expect(lateAtRelease!.expiresAt).toBeGreaterThan(endHold);
    }
    if (arm !== "control" && arm !== "traffic") {
      expect(report.fullSamples).toBe(0);
      expect(report.ingressSamples).toBeGreaterThan(0);
      expect(report.inboundEventsDuringHold).toBe(1);
      let inFlight: string | undefined;
      for (const { at, stage } of stages) {
        if (at < heldAt || at > endHold) continue;
        if (stage.startsWith("hub:send:ingressLeases:")) {
          expect(inFlight).toBeUndefined();
          inFlight = stage.split(":").at(-1);
        } else if (stage === `hub:reply:${inFlight}`) inFlight = undefined;
      }
    }
  } finally {
    touch("release");
    children.reverse();
    for (const { child } of children) child.kill("SIGTERM");
    for (const { child, done } of children) {
      const stopped = await Promise.race([done.then(() => true), delay(6_000, false, { ref: false })]);
      if (!stopped) { child.kill("SIGKILL"); await done; }
    }
    fs.rmSync(dir, { recursive: true, force: true, maxRetries: 6, retryDelay: 100 });
  }
};

it.concurrent.each(["control", "traffic", "mirror", "churn", "partial"] as const)(
  "keeps all established ingress leases live through the %s arm", measureArm, 75_000,
);
