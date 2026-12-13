// Real JetStream conformance, both NATS_STATE_PROFILEs. No manufactured ACKs, errors or deliveries.
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { EventEmitter, once } from "node:events";
import fs from "node:fs";
import { createConnection, createServer, type AddressInfo, type Socket } from "node:net";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { afterEach, describe, expect } from "vitest";
import { closeNatsStateBackend, MeshStateNatsOutcomeUnknownError, natsStreamName, openNatsStateBackend } from "../src/mesh/state-backend-nats.js";
import { connectJetStream } from "../src/mesh/state-backend-nats-client.js";
import { MeshStore } from "../src/mesh/store.js";
import { DEFAULT_FABRIC_CONFIG } from "../src/config.js";
import { MeshProvider } from "../src/providers/mesh-provider.js";
import type { FabricInvocationContext } from "../src/protocol.js";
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
async function fixture(fault: "request" | "delivery" | "ack" | "stall" | "both", ackIndex = 0) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "mesh-publish-"));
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
      if (frame.subject !== subject) return true;
      sends.push(frame.body);
      replies.push(frame.reply!);
      events.emit("request", release);
      return fault !== "stall" && (fault !== "request" || sends.length !== 1);
    });
    NatsWireFaults.pipe(upstream, client, false, (frame, release) => {
      if (frame.subject === replies[ackIndex]) {
        events.emit("ack", JSON.parse(frame.body.toString()));
        if (fault === "ack" || fault === "both") return false;
      }
      if ((fault === "delivery" || fault === "both") && frame.reply && parseJsAck(frame.reply)?.stream === stream) {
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
    const f = await fixture("ack");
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
    const f = await fixture("ack");
    const store = await f.open(400);
    const inbox = new RootInbox(store, identity, () => [identity.id]);
    await inbox.consume([], ["receipt"]);
    await inbox.close();
    expect(f.sends).toHaveLength(1);
    expect((await f.recover(1)).get(inbox.key)?.version).toBe(1);
  }, 30_000);

  for (const step of ["verify", "workspace"] as const) {
    it(`a missing ${step} reply is not a license to compensate a schema write`, async () => {
      const f = await fixture("ack", step === "verify" ? 2 : 4);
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
