// Real nats-server (NATS_BIN, official 2.14.7) R3 proof for fix A (smarty-dev#13112): after a committed publish, an
// identical same-ID retry with the SAME stale expected last sequence is a duplicate ACK at the original sequence (the
// clustered dedupe map answers before the expected-sequence check); a non-duplicate with a wrong expectation still
// fails the CAS. Owned cluster helper, puts only: no product delete or purge. Runs in the dedicated nats-* CI job.
import { connect } from "@nats-io/transport-node";
import { JetStreamApiError, jetstreamManager } from "@nats-io/jetstream";
import { afterEach, expect, it } from "vitest";
import { MeshStateNatsOutcomeUnknownError, NatsStateBackend, NatsWrongLastSequenceError, type JetStreamPort } from "../src/mesh/state-backend-nats.js";
import { connectJetStream } from "../src/mesh/state-backend-nats-client.js";
import { startNatsElectionCluster, stopNatsElectionCluster, type NatsElectionCluster } from "./helpers/nats-election-cluster.js";
import { captureNatsConsumer, waitForNatsConsumerReady, waitForNatsStreamReady } from "./helpers/nats-consumer-ready.js";

const binary = process.env.NATS_BIN;
let cluster: NatsElectionCluster | undefined;
afterEach(async () => { if (cluster) { const owned = cluster; cluster = undefined; await stopNatsElectionCluster(owned); } });

it.skipIf(!binary)("an identical same-ID retry after a committed R3 publish is a duplicate ACK at the original sequence", async () => {
  cluster = await startNatsElectionCluster(binary!);
  const stream = "NATSFLAKE_PUBLISH_DEDUPE";
  const subject = `${stream}.state`;
  const port = await connectJetStream([cluster.seedUrl], { replicas: 3 });
  const nc = await connect({ servers: [cluster.seedUrl], ignoreClusterUpdates: true });
  try {
    await port.ensureStream(stream, [subject], { maxMsgSize: 1024 * 1024, replicas: 3 });
    // INFO's current replica flag is Raft state, not data-subject routing interest. routez `subs=1` exposes
    // route subscriptions (https://nats-io.github.io/docs/nats_server/monitoring.html#route-information);
    // nats-server v2.14.7 installs them under the same route-client lock used by the monitor
    // (https://github.com/nats-io/nats-server/blob/v2.14.7/server/route.go#L1655-L1709 and
    // https://github.com/nats-io/nats-server/blob/v2.14.7/server/monitor.go#L875-L905). nats.js wraps
    // publish NoResponders as JetStreamNotEnabled, so guard setup on routed interest; this is not a claim
    // about the cause of any natural baseline incident.
    await waitForNatsStreamReady(cluster.seedUrl, stream, { monitorUrl: cluster.seedMonitorUrl });
    const manager = await jetstreamManager(nc);
    expect((await manager.streams.info(stream)).config.duplicate_window).toBeGreaterThan(5_000 * 1e6);
    const bytes = new TextEncoder().encode("batch-one");
    const first = await port.publish(subject, bytes, { expectLastSequence: 0, msgID: "stable-batch", timeoutMs: 1_000 });
    expect(first).toEqual({ seq: 1, duplicate: false });
    // The lost-ACK retry: same bytes, same id, same (now stale) expected last sequence.
    const retry = await port.publish(subject, bytes, { expectLastSequence: 0, msgID: "stable-batch", timeoutMs: 1_000 });
    expect(retry).toEqual({ seq: 1, duplicate: true });
    expect((await manager.streams.info(stream)).state).toMatchObject({ last_seq: 1, messages: 1 });
    // A different id with a wrong expectation is not a duplicate: the CAS still refuses it.
    await expect(port.publish(subject, bytes, { expectLastSequence: 0, msgID: "other-batch", timeoutMs: 1_000 }))
      .rejects.toBeInstanceOf(NatsWrongLastSequenceError);
    expect((await manager.streams.info(stream)).state).toMatchObject({ last_seq: 1, messages: 1 });
  } finally {
    await nc.drain();
    await port.close();
  }
}, 60_000);

// With no quorum the leader can reserve a message ID but cannot commit it. Keep the client on
// that leader so the actual native timeout and the reply to the retry are both observable.
it.skipIf(!binary || process.platform === "win32").each(["restore", "expire", "wrong content", "abort"])(
  "reconciles an in-flight R3 publish without sending again (%s)", async scenario => {
    cluster = await startNatsElectionCluster(binary!);
    const stream = "NATS_PENDING_PUBLISH";
    const subject = `${stream}.state`;
    const seed = await connectJetStream([cluster.seedUrl], { replicas: 3 });
    try { await seed.ensureStream(stream, [subject, `${stream}.snapshot`], { maxMsgSize: 1024 * 1024 }); }
    finally { await seed.close(); }
    await waitForNatsStreamReady(cluster.seedUrl, stream);
    const nc = await connect({ servers: [cluster.seedUrl], ignoreClusterUpdates: true });
    let port: JetStreamPort | undefined;
    let backend: NatsStateBackend | undefined;
    try {
      const manager = await jetstreamManager(nc);
      const leader = (await manager.streams.info(stream)).cluster?.leader;
      const host = cluster.nodes.find(node => node.name === leader);
      if (!host) throw new Error("no stream leader among owned nodes");
      const peers = cluster.nodes.filter(node => node !== host);
      expect(peers).toHaveLength(2);
      const direct = await connectJetStream([host.clientUrl], { replicas: 3 });
      port = direct;
      const opened = await captureNatsConsumer(host.clientUrl, stream, () => NatsStateBackend.open({ port: direct,
        stream, subject, snapshotSubject: `${stream}.snapshot`, maxEventBytes: 1024 * 1024, lockTimeoutMs: scenario === "expire" ? 2_000 : 5_000 }));
      backend = opened.value;
      await waitForNatsConsumerReady(host.clientUrl, stream, opened.consumer);

      const controller = new AbortController();
      const publish = direct.publish;
      const ids: string[] = [];
      const errors: (string | number)[] = [];
      direct.publish = async (topic, data, options) => {
        ids.push(options.msgID);
        // Reserve the same ID with a different operation. The second (unaltered) frame still sees a native
        // 10158; only the body stored by the real leader distinguishes these two outcomes.
        if (scenario === "wrong content" && ids.length === 1) {
          const other = JSON.parse(Buffer.from(data).toString());
          other.changes[0].put.value = 44;
          data = Buffer.from(JSON.stringify(other));
        }
        try { return await publish(topic, data, options); }
        catch (error) {
          errors.push(error instanceof JetStreamApiError ? error.code : (error as Error).name);
          if (scenario !== "expire" && error instanceof JetStreamApiError && error.code === 10158) {
            if (scenario === "abort") setImmediate(() => controller.abort());
            else for (const peer of peers) expect(peer.child.kill("SIGCONT")).toBe(true);
          }
          throw error;
        }
      };
      for (const peer of peers) expect(peer.child.kill("SIGSTOP")).toBe(true);
      const start = performance.now();
      const write = backend.put({ key: "ns/x", value: 43, signal: controller.signal,
        identity: { id: "writer", name: "writer", kind: "agent" } });
      if (scenario === "restore") await expect(write).resolves.toMatchObject({ value: 43, version: 1 });
      else await expect(write).rejects.toBeInstanceOf(MeshStateNatsOutcomeUnknownError);
      if (scenario === "abort") {
        expect(controller.signal.aborted).toBe(true);
        expect(performance.now() - start).toBeLessThan(3_000);
        const applied = new Promise<void>(resolve => opened.value.subscribeStateChanges(resolve));
        for (const peer of peers) expect(peer.child.kill("SIGCONT")).toBe(true);
        await applied;
      }
      if (scenario === "expire") expect(backend.get("ns/x")).toBeUndefined();
      else {
        expect(backend.get("ns/x")).toMatchObject({ value: scenario === "wrong content" ? 44 : 43, version: 1 });
        expect(backend.diagnostics().nats).toMatchObject({ appliedSeq: 1, casRetries: 0 });
        expect((await manager.streams.info(stream)).state).toMatchObject({ last_seq: 1, messages: 1 });
      }
      expect(errors).toEqual(["TimeoutError", 10158]);
      expect(ids).toHaveLength(2);
      expect(ids[1]).toBe(ids[0]);
    } finally {
      for (const node of cluster.nodes) node.child.kill("SIGCONT");
      if (backend) backend.close(); else await port?.close();
      await nc.drain();
    }
  }, 60_000);
