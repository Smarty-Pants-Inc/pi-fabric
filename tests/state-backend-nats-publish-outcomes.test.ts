// Real JetStream conformance, both NATS_STATE_PROFILEs. No manufactured ACKs, errors or deliveries.
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { EventEmitter, once } from "node:events";
import fs from "node:fs";
import { createConnection, createServer, type AddressInfo, type Socket } from "node:net";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { afterEach, describe, expect, vi } from "vitest";
import { closeNatsStateBackend, MeshStateNatsOutcomeUnknownError, NatsStateBackend, natsStreamName, openNatsStateBackend } from "../src/mesh/state-backend-nats.js";
import { connectJetStream } from "../src/mesh/state-backend-nats-client.js";
import { MeshStore } from "../src/mesh/store.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { MeshProvider } from "../src/providers/mesh-provider.js";
import type { FabricInvocationContext } from "../src/protocol.js";
import { ResidentHost } from "../src/residency/host.js";
import { RESIDENT_HOST_FORMAT, residentDeliveryPrefix, type ResidentHostConfig } from "../src/residency/protocol.js";
import { SchemaController } from "../src/schema/controller.js";
import { ParticipantDirectory } from "../src/topology/participant-directory.js";
import { RootInbox } from "../src/topology/root-inbox.js";
import { StateStore, STATE_TOPIC } from "../src/state/store.js";
import { captureNatsConsumer, waitForNatsConsumerReady } from "./helpers/nats-consumer-ready.js";
import { itFor, natsMonitorUrl, natsServerUrl, prepareNatsRoot, prepareNatsStream, reportNatsSkip } from "./helpers/nats-state-server.js";
import { NatsWireFaults, parseJsAck } from "./helpers/nats-wire-faults.js";

const identity = { id: "writer", name: "writer", kind: "agent" as const };
const invocation = (cwd: string, signal?: AbortSignal): FabricInvocationContext => ({
  cwd, signal, parentToolCallId: "call", nestedToolCallId: "nested", update() {},
  extensionContext: { cwd, hasUI: false } as FabricInvocationContext["extensionContext"],
});
const it = itFor("nats");
const cleanup: (() => void | Promise<void>)[] = [];
afterEach(async () => { for (const close of cleanup.splice(0).reverse()) await close(); });

// Only the writer connects through the gate. Hold the first publish or its projection, or lose its reply.
async function fixture(fault: "request" | "delivery" | "ack" | "stall" | "both", ackIndex = 0, match?: string) {
  const root = fs.mkdtempSync(path.join(process.env.FABRIC_NATS_PUBLISH_ROOT!, "mesh-"));
  const stream = natsStreamName(root);
  const subject = `${stream}.state`;
  await prepareNatsStream(root);
  const server = new URL(natsServerUrl!);
  const sockets = new Set<Socket>();
  const events = new EventEmitter();
  const sends: Buffer[] = [];
  const replies: string[] = [];
  const wait = (name: string) => once(events, name, { signal: AbortSignal.timeout(10_000) });
  const listener = createServer(client => {
    const upstream = createConnection({ host: server.hostname, port: Number(server.port) });
    for (const socket of [client, upstream]) {
      sockets.add(socket);
      socket.on("error", () => socket.destroy());
      socket.on("close", () => { client.destroy(); upstream.destroy(); });
    }
    NatsWireFaults.pipe(client, upstream, true, (frame, release) => {
      if (frame.subject !== subject || (match && !frame.body.includes(match))) return true;
      sends.push(frame.body);
      replies.push(frame.reply!);
      if (sends.length <= ackIndex) return true;
      events.emit("request", release);
      return fault !== "stall" && (fault !== "request" || sends.length !== ackIndex + 1);
    });
    NatsWireFaults.pipe(upstream, client, false, (frame, release) => {
      if (frame.subject === replies[ackIndex]) {
        events.emit("ack", JSON.parse(frame.body.toString()));
        if (fault === "ack" || fault === "both") return false;
      }
      const delivery = frame.reply && parseJsAck(frame.reply);
      if ((fault === "delivery" || fault === "both") && delivery && delivery.stream === stream &&
          delivery.streamSequence > ackIndex && (!match || frame.body.includes(match))) {
        events.emit("delivery", release);
        return false;
      }
      return true;
    });
  });
  listener.listen(0, "127.0.0.1");
  await once(listener, "listening");
  const url = `nats://127.0.0.1:${(listener.address() as AddressInfo).port}`;
  cleanup.push(async () => {
    closeNatsStateBackend(root);
    for (const socket of sockets) socket.destroy();
    await new Promise<void>(done => listener.close(() => done()));
  });
  const port = await connectJetStream([natsServerUrl!]);
  cleanup.push(() => port.close());
  const open = async (lockTimeoutMs: number, writeSignal?: AbortSignal) => {
    const { consumer } = await captureNatsConsumer(natsServerUrl!, stream, () => openNatsStateBackend({ root,
      servers: [url], monitoringUrl: natsMonitorUrl!, lockTimeoutMs }));
    await waitForNatsConsumerReady(natsServerUrl!, stream, consumer);
    const store = new MeshStore(root, 64 * 1024, 1000, { stateBackend: "nats", ...(writeSignal ? { writeSignal } : {}) });
    cleanup.push(() => store.closeState());
    return store;
  };
  const recover = async (seq: number) => {
    closeNatsStateBackend(root);
    expect(await port.lastSequence(stream)).toBe(seq);
    return prepareNatsRoot(root);
  };
  return { wait, open, recover, sends, url, port, subject, stream, root };
}

describe("NATS mesh publish proof", () => {
  reportNatsSkip();
  for (const race of ["exact", "wrong content", "wrong slot", "conflict"] as const) {
    it(`lost reply with ${race}: only exact bytes at base + 1 can commit`, async () => {
      const f = await fixture("request");
      const store = await f.open(4_000);
      const sent = f.wait("request");
      let prepares = 0, effects = 0;
      const result = store.writeBatch({ identity, ops: [], prepare: () => {
        prepares++;
        return [{ kind: "put", key: "counter", value: 43 }];
      }, afterCommit: () => effects++, commitOutbox: () => effects++ }).catch(error => error);
      const [release] = await sent;
      const record = JSON.parse(f.sends[0]!.toString());
      // Another connection wins before the identical retry. Same id and same key/version do not prove content.
      const publish = (id: string, base: number, value: number) => {
        const changes = [{ ...record.changes[0], put: { ...record.changes[0].put, value } }];
        return f.port.publish(f.subject, Buffer.from(JSON.stringify({ ...record, id, base, changes })),
          { msgID: id, expectLastSequence: base });
      };
      if (race === "conflict" || race === "wrong slot") await publish("other", 0, 97);
      if (race !== "conflict") await publish(record.id, race === "wrong slot" ? 1 : 0, race === "wrong content" ? 98 : 43);
      const outcome = await result;
      const reply = f.wait("ack");
      release(); // The original can still arrive, with its original CAS.
      await reply;
      expect.soft(f.sends.length).toBe(2);
      expect.soft(f.sends[0]?.equals(f.sends[1]!)).toBe(true);
      expect.soft(prepares).toBe(1);
      expect.soft(effects).toBe(race === "exact" ? 2 : 0);
      if (race === "exact") expect(outcome).toMatchObject([{ applied: true, version: 1 }]);
      else expect(outcome).toBeInstanceOf(MeshStateNatsOutcomeUnknownError);
      const model = await f.recover(race === "wrong slot" ? 2 : 1);
      expect(model.get("counter")?.value).toBe(race === "conflict" ? 97 : race === "wrong content" ? 98 : 43);
    }, 30_000);
  }

  it("a put confirmed after a later change returns its own entry, not the later writer's", async () => {
    const f = await fixture("ack");
    const store = await f.open(4_000);
    const ack = f.wait("ack");
    const write = store.put({ key: "counter", value: 43, identity });
    await ack;
    const record = JSON.parse(f.sends[0]!.toString());
    record.id = "later";
    record.base = 1;
    record.highWater = record.changes[0].put.version = 2;
    record.changes[0].put.value = 81;
    await f.port.publish(f.subject, Buffer.from(JSON.stringify(record)), { msgID: record.id, expectLastSequence: 1 });
    const own = await write;
    expect(store.get("counter")).toMatchObject({ value: 81, version: 2 });
    expect(own).toMatchObject({ value: 43, version: 1 });
  }, 30_000);

  it("uses the applied slot when an ACK continuation crosses the deadline", async () => {
    const { port, stream, subject } = await fixture("ack");
    const { value: backend, consumer } = await captureNatsConsumer(natsServerUrl!, stream, () => NatsStateBackend.open({
      port, stream, subject, snapshotSubject: `${stream}.snapshot`, maxEventBytes: 64 * 1024, lockTimeoutMs: 400,
    }));
    cleanup.push(() => backend.close());
    await waitForNatsConsumerReady(natsServerUrl!, stream, consumer);
    const applied = new Promise<void>(resolve => backend.subscribeStateChanges(resolve));
    const publish = port.publish;
    let crossed = false;
    port.publish = async (...args) => {
      const ack = await publish(...args);
      await applied;
      // Suspend only this worker after both real observations, before its ACK continuation and timers.
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 410);
      crossed = true;
      return ack;
    };
    const result = await backend.put({ key: "deadline", value: 43, identity }).catch(error => error);
    expect(crossed).toBe(true);
    expect(backend.get("deadline")?.value).toBe(43);
    expect(result).toMatchObject({ value: 43, version: 1 });
  }, 30_000);

  for (const projected of [true, false]) {
    it(`at the final ACK timeout, exact projection=${projected} decides the outcome`, async () => {
      const f = await fixture(projected ? "ack" : "both");
      const store = await f.open(400);
      const ack = f.wait("ack");
      const effects: string[] = [];
      const write = store.writeBatch({ identity, ops: [{ kind: "put", key: "deadline", value: 43 }],
        afterCommit: () => effects.push("after"), commitOutbox: () => effects.push("outbox") }).catch(error => error);
      expect((await ack)[0].seq).toBe(1);
      const result = await write;
      expect(f.sends).toHaveLength(1);
      expect(store.get("deadline")?.value).toBe(projected ? 43 : undefined);
      expect.soft(effects).toEqual(projected ? ["after", "outbox"] : []);
      if (projected) expect(result).toMatchObject([{ applied: true, version: 1 }]);
      else expect(result).toBeInstanceOf(MeshStateNatsOutcomeUnknownError);
    }, 30_000);
  }

  it("the projector has only the remainder of the original budget after an ACK timeout", async () => {
    const f = await fixture("both");
    const store = await f.open(1_500);
    const held = f.wait("delivery"), ack = f.wait("ack");
    const start = performance.now();
    const write = store.put({ key: "counter", value: 43, identity }).catch(error => error);
    const [release] = await held;
    expect((await ack)[0].seq).toBe(1);
    const outcome = await write;
    expect(performance.now() - start).toBeLessThan(2_000);
    release();
    expect(f.sends).toHaveLength(2);
    expect(outcome).toBeInstanceOf(MeshStateNatsOutcomeUnknownError);
    expect((await f.recover(1)).get("counter")?.version).toBe(1);
  }, 30_000);

  for (const interruption of ["abort", "abort-send", "budget", "late"] as const) {
    it(`${interruption}: stop waiting, no commit effects or second send, one batch on recovery`, async () => {
      const late = interruption === "late" || interruption === "abort-send";
      const abort = interruption.startsWith("abort");
      const f = await fixture(late ? "stall" : "delivery");
      const controller = new AbortController();
      const budget = abort ? 3_000 : 400;
      const store = await f.open(budget, controller.signal);
      const held = f.wait(late ? "request" : "delivery"), ack = f.wait("ack");
      let effects = 0;
      const start = performance.now();
      const result = store.writeBatch({ identity, ops: [{ kind: "put", key: "counter", value: 43 }],
        afterCommit: () => effects++, commitOutbox: () => effects++ }).catch(error => error);
      const [release] = await held;
      if (!late) expect((await ack)[0].seq).toBe(1);
      if (abort) controller.abort();
      const outcome = await result;
      const elapsed = performance.now() - start;
      if (late) {
        if (!abort) await delay(Math.max(1, budget - elapsed + 10));
        expect(await f.port.lastSequence(f.stream)).toBe(0);
      }
      release();
      if (late) expect((await ack)[0].seq).toBe(1);
      const model = await f.recover(1);
      expect(model.get("counter")).toMatchObject({ value: 43, version: 1 });
      expect(f.sends).toHaveLength(1);
      expect(effects).toBe(0);
      expect.soft(elapsed).toBeLessThan(abort ? 1_000 : budget + 300);
      expect(outcome).toBeInstanceOf(MeshStateNatsOutcomeUnknownError);
    }, 30_000);
  }

  it("does not publish a transition rejection or roll back on an uncertain head write", async () => {
    const f = await fixture("both");
    const store = await f.open(400);
    const result = await new StateStore(store).transition({ label: "pending", to: "next", summary: "proposal" }, identity).catch(error => error);
    expect.soft(store.read({ topic: STATE_TOPIC }).map(e => e.kind)).toEqual(["transition"]);
    expect((await f.recover(1)).get("state/current")?.version).toBe(1);
    expect(result).toBeInstanceOf(MeshStateNatsOutcomeUnknownError);
  }, 30_000);

  it("a cancelled provider put cannot issue another publish", async () => {
    const f = await fixture("stall");
    const store = await f.open(2_500);
    const directory = new ParticipantDirectory(store, { enabled: false, hostId: identity.id, rootId: identity.id, identity });
    const provider = new MeshProvider(store, identity, directory);
    const controller = new AbortController();
    const held = f.wait("request"), ack = f.wait("ack");
    const result = provider.invoke("put", { key: "counter", value: 43 }, invocation(f.root, controller.signal)).catch(error => error);
    const [release] = await held;
    controller.abort();
    expect(await result).toBeInstanceOf(MeshStateNatsOutcomeUnknownError);
    release();
    await ack;
    expect(f.sends).toHaveLength(1);
    expect((await f.recover(1)).get("counter")?.version).toBe(1);
  }, 30_000);

  it("a dirty inbox flush after a lost reply does not write the same receipts twice", async () => {
    const f = await fixture("both");
    const store = await f.open(400);
    const held = f.wait("delivery");
    const inbox = new RootInbox(store, identity, () => [identity.id]);
    await inbox.consume([], ["receipt"]);
    expect(store.get(inbox.key)).toBeUndefined();
    const [release] = await held;
    const projected = new Promise<void>(resolve => store.subscribeStateChanges(resolve));
    release();
    await projected;
    await inbox.close();
    expect(f.sends).toHaveLength(1);
    expect((await f.recover(1)).get(inbox.key)?.version).toBe(1);
  }, 30_000);

  for (const step of ["verify", "workspace"] as const) {
    it(`a missing ${step} reply is not a license to compensate a schema write`, async () => {
      const f = await fixture("both", step === "verify" ? 2 : 4);
      const store = await f.open(400);
      const cwd = fs.mkdtempSync(path.join(os.tmpdir(), "publish-sentinel-"));
      const context = invocation(cwd);
      const schema = new SchemaController(cwd, { ...DEFAULT_FABRIC_CONFIG.schema, mode: "enforce" }, store, identity);
      const file = "sentinel.txt";
      fs.writeFileSync(path.join(cwd, file), "before");
      const evidence = [{ kind: "file_exists" as const, path: file }];
      const proposal = await schema.hypothesize({ label: "probe", summary: "edit sentinel", evidence }, context);
      const hypothesisId = String(proposal.hypothesisId);
      const verify = schema.verify(hypothesisId, context);
      if (step === "verify") {
        await expect(verify).rejects.toBeInstanceOf(MeshStateNatsOutcomeUnknownError);
        await schema.endInvocation(context.parentToolCallId);
        expect(f.sends).toHaveLength(3);
        return;
      }
      const certificate = String((await verify).certificate);
      const commit = schema.commit({ certificate, hypothesisId, operations: [{ kind: "edit", path: file,
        oldText: "before", newText: "after", expectedSha256: `sha256:${createHash("sha256").update("before").digest("hex")}` }],
        postconditions: evidence }, context);
      const result = await commit.catch(error => error);
      await schema.endInvocation(context.parentToolCallId);
      expect.soft(fs.readFileSync(path.join(cwd, file), "utf8")).toBe("after");
      expect.soft(f.sends.length).toBe(5);
      expect(result).toBeInstanceOf(MeshStateNatsOutcomeUnknownError);
      expect((await f.recover(5)).get("schema/workspace")?.value).toMatchObject({ lastOutcome: "committed" });
    }, 30_000);
  }

  // An excluded target (Git-ignored, or under a directory the non-Git walk skips) is outside the
  // workspace fingerprint, so only a per-path post-operation proof can tell a newer edit from ours.
  for (const variant of ["current", "superseded", "foreign", "wrong bytes", "vacant", "drifted",
    "vacant ignored", "drifted ignored", "drifted build", "drifted dist", "unproven ignored"] as const) {
    it(`restarts after SIGKILL with a ${variant} workspace slot and retains the resolved journal`, async () => {
      const [slot, excluded] = variant.split(" ") as [string, "ignored" | "build" | "dist" | undefined];
      const applied = slot === "current" || slot === "superseded";
      const f = await fixture(applied ? "delivery" : "stall", 4);
      const cwd = fs.mkdtempSync(path.join(os.tmpdir(), "publish-sentinel-"));
      const target = path.join(cwd, "sentinel.txt");
      fs.writeFileSync(target, "before");
      const extra = excluded === "ignored" ? "ignored.txt" : excluded ? `${excluded}/out.txt` : undefined;
      if (excluded === "ignored") {
        execFileSync("git", ["init", "-q", cwd], { stdio: "ignore" });
        fs.writeFileSync(path.join(cwd, ".gitignore"), "ignored.txt\n");
      } else if (excluded) fs.mkdirSync(path.join(cwd, excluded));
      const extraPath = extra ? path.join(cwd, extra) : undefined;
      const held = f.wait(applied ? "delivery" : "request");
      const child = spawn(process.execPath, ["--input-type=module", "-e", `
        import { createJiti } from 'jiti';
        import { pathToFileURL } from 'node:url';
        const jiti = createJiti(pathToFileURL(process.cwd() + '/index.js').href);
        const { publish } = await jiti.import('./tests/fixtures/nats-schema-publish.ts');
        await publish(...process.argv.slice(1));
        process.exit(1);
      `, f.root, f.url, cwd, ...(extra ? [extra] : [])], { stdio: "ignore" });
      const exit = once(child, "exit");
      try { await held; } finally { child.kill("SIGKILL"); }
      expect(await exit).toEqual([null, "SIGKILL"]);
      expect(f.sends).toHaveLength(5);
      const original = JSON.parse(f.sends[4]!.toString());
      expect(original.changes[0].key).toBe("schema/workspace");
      const file = path.join(f.root, "schema-transactions", `${original.changes[0].put.value.lastTransactionId}.json`);
      const journal = () => JSON.parse(fs.readFileSync(file, "utf8"));
      expect(journal().status).toBe("confirming");
      expect(fs.readFileSync(target, "utf8")).toBe("after");
      if (extraPath) expect(fs.readFileSync(extraPath, "utf8")).toBe("after");
      expect(await f.port.lastSequence(f.stream)).toBe(applied ? 5 : 4);
      await prepareNatsRoot(f.root);
      const mesh = new MeshStore(f.root, 64 * 1024, 1000, { stateBackend: "nats" });
      cleanup.push(() => mesh.closeState());
      if (slot === "superseded" || slot === "foreign") {
        await mesh.put({ key: slot === "superseded" ? "schema/workspace" : "other", value: { generation: 2 }, identity });
      } else if (slot === "wrong bytes") {
        // Same ID, slot and transaction id, but not the committed bytes in the journal.
        original.changes[0].put.value.generation++;
        const projected = new Promise<void>(resolve => mesh.subscribeStateChanges(resolve));
        await f.port.publish(f.subject, Buffer.from(JSON.stringify(original)), { msgID: original.id, expectLastSequence: 4 });
        await projected;
      } else if (slot === "drifted") fs.writeFileSync(extraPath ?? target, "newer");
      else if (slot === "unproven") {
        // A journal without per-path proof cannot license a rollback, even of unchanged files.
        const { after, ...unproven } = journal();
        expect(after).toHaveLength(2);
        fs.writeFileSync(file, JSON.stringify(unproven));
      }
      const quarantined = slot === "drifted" || slot === "unproven";
      const restarted = new SchemaController(cwd, DEFAULT_FABRIC_CONFIG.schema, mesh, identity);
      await restarted.recovery;
      expect.soft(journal().status).toBe(applied ? "committed" : quarantined ? "quarantined" : "rolled_back");
      expect.soft(journal().resolution).toBe(applied ? "applied" : "not-applied");
      expect(journal().before).toHaveLength(extra ? 2 : 1);
      if (quarantined) expect.soft(journal().error).toContain(slot === "unproven" ? "no post-operation proof" : `${extra ?? "sentinel.txt"} changed`);
      // A quarantined transaction restores nothing: the newer edit and our applied write both stay.
      expect.soft(fs.readFileSync(target, "utf8")).toBe(applied ? "after" : quarantined ? (extra ? "after" : "newer") : "before");
      if (extraPath) {
        expect.soft(fs.existsSync(extraPath) ? fs.readFileSync(extraPath, "utf8") : null)
          .toBe(applied ? "after" : slot === "drifted" ? "newer" : quarantined ? "after" : null);
      }
      if (slot === "vacant") {
        // A late original must now lose its CAS, not commit after we restored before-images.
        await expect(f.port.publish(f.subject, f.sends[4]!, { msgID: original.id, expectLastSequence: 4 }))
          .rejects.toMatchObject({ code: "FABRIC_MESH_NATS_WRONG_LAST_SEQUENCE" });
      }
    }, 30_000);
  }

  for (const route of ["fixed", "lost", "applied"] as const) {
    it(`retains resident delivery custody across an uncertain ${route} route and restart`, async () => {
      const f = await fixture(route === "applied" ? "both" : "stall", 0, '"message":"custody"');
      await f.open(400);
      const rootId = "session:resident";
      const config: ResidentHostConfig = {
        format: RESIDENT_HOST_FORMAT, rootId, sessionId: "resident", cwd: f.root, projectRoot: f.root,
        meshRoot: f.root, actorRoot: path.join(f.root, "actors"), residencyRoot: path.join(f.root, "resident"),
        fullCodeMode: true, agents: DEFAULT_FABRIC_CONFIG.agents, mesh: { ...DEFAULT_FABRIC_CONFIG.mesh, enabled: false, stateBackend: "nats" },
        retention: DEFAULT_FABRIC_CONFIG.retention, workerPath: "unused", fabricExtensionPath: "unused",
        piBinary: "unused", claudeBinary: "unused", vedaBinary: "unused",
      };
      fs.mkdirSync(config.residencyRoot);
      fs.writeFileSync(path.join(config.residencyRoot, "config.json"), JSON.stringify(config));
      const start = async () => {
        const host = new ResidentHost(config);
        cleanup.push(() => host.close());
        await host.start();
        return host;
      };
      const host = await start();
      const held = f.wait(route === "applied" ? "delivery" : "request");
      // Today's callers pass fixed strings. Supply the legacy selector only at this synchronous
      // boundary to exercise the state-chosen route without changing production actor ownership.
      if (route !== "fixed") Object.defineProperty(config, "rootId", { configurable: true, value: () => rootId });
      try {
        host.actors.onDeliver({ actor: { id: "actor:probe", name: "probe" } as Parameters<typeof host.actors.onDeliver>[0]["actor"],
          message: { id: "probe", actorId: "actor:probe", actorName: "probe", direction: "out", source: "actor", createdAt: Date.now(), text: "custody" },
          delivery: "steer", triggerTurn: true });
      } finally { Object.defineProperty(config, "rootId", { configurable: true, value: rootId }); }
      await held;
      const change = JSON.parse(f.sends[0]!.toString()).changes[0];
      const record = route === "fixed" ? change.put.value : change.put.value.payload;
      expect(record.message).toBe("custody");
      await host.close(); // joins publication, with the gate still closed
      const file = path.join(config.residencyRoot, "delivery-outbox", `${record.id}.json`);
      expect.soft(fs.existsSync(file)).toBe(true);
      const model = await f.recover(await f.port.lastSequence(f.stream));
      expect(!!model.get(change.key)).toBe(route === "applied");
      const reopened = await start();
      const key = `${residentDeliveryPrefix(rootId)}${record.id}`;
      await vi.waitFor(() => {
        expect(reopened.mesh.listAll("residency/deliveries/").map(entry => entry.key)).toEqual([key]);
        expect(fs.existsSync(file)).toBe(false);
        if (route !== "fixed") expect(reopened.mesh.get(change.key)).toBeUndefined();
      }, { timeout: 3_000 });
      expect(reopened.mesh.get(key)?.value).not.toHaveProperty("pendingRoute");
      const last = await f.port.lastSequence(f.stream);
      let puts = 0;
      for (let seq = 1; seq <= last; seq++) {
        const stored = await f.port.getMessage(f.stream, seq);
        const batch = JSON.parse(Buffer.from(stored!.data).toString());
        if (batch.changes.some((item: { key: string }) => item.key.startsWith("residency/deliveries/"))) puts++;
      }
      expect(puts).toBe(1);
    }, 30_000);
  }

  it("killing the writer mid-wait leaves exactly one recoverable commit", async () => {
    const f = await fixture("delivery");
    const held = f.wait("delivery"), ack = f.wait("ack");
    const child = spawn(process.execPath, ["--input-type=module", "-e", `
      import { createJiti } from 'jiti';
      import { pathToFileURL } from 'node:url';
      const jiti = createJiti(pathToFileURL(process.cwd() + '/index.js').href);
      const { openNatsStateBackend } = await jiti.import('./src/mesh/state-backend-nats.ts');
      const [root, url] = process.argv.slice(1);
      const backend = await openNatsStateBackend({ root, servers: [url], monitoringUrl: process.env.NATS_MONITOR_URL });
      await backend.put({ identity: ${JSON.stringify(identity)}, key: 'counter', value: 43 });
      process.exit(1);
    `, f.root, f.url], { stdio: "ignore" });
    const exit = once(child, "exit");
    try {
      await held;
      expect((await ack)[0].seq).toBe(1);
    } finally { child.kill("SIGKILL"); }
    expect(await exit).toEqual([null, "SIGKILL"]);
    expect(f.sends).toHaveLength(1);
    expect((await f.recover(1)).get("counter")).toMatchObject({ value: 43, version: 1 });
  }, 30_000);
});
