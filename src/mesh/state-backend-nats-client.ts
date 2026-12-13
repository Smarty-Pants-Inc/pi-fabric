// The real JetStreamPort of the NATS mesh state backend (smarty-dev#7504): the official nats.js v3 client
// (@nats-io/transport-node, @nats-io/jetstream). Loaded only by `openNatsStateBackend` (a lazy entry point), so the
// startup graph never includes it.
import { randomUUID } from "node:crypto";
import { connect } from "@nats-io/transport-node";
import {
  DeliverPolicy, JetStreamApiError, StorageType, jetstream, jetstreamManager,
} from "@nats-io/jetstream";
import {
  assertNatsPlacementTimeout, assertNatsReplicas, DEFAULT_NATS_PLACEMENT_TIMEOUT_MS, guardNatsPort, MeshStateNatsBusyError,
  MeshStateNatsRefusedError, MeshStateNatsUnavailableError, natsConnectOptions, NatsWrongLastSequenceError, redactNatsError,
  type JetStreamPort, type NatsStreamMessage, type NatsTlsFiles,
} from "./state-backend-nats.js";
import { selectNatsSyncAlways } from "./nats-monitor-config.js";

/** NATS JetStream API error codes used here. */
const WRONG_LAST_SEQUENCE = 10071;
const DUPLICATE_MESSAGE_IN_PROGRESS = 10158;
const STREAM_NOT_FOUND = 10059;
// JSClusterNoPeersErrF: HTTP 400, "no suitable peers for placement", including an offline peer.
const CLUSTER_NO_PEERS = 10005;
// @nats-io/nats-core 3.4 names NoRespondersError "NoResponders". JetStream wraps a RequestError (whose
// cause is that transport error) in JetStreamNotEnabled; only those known wrappers may pass through classification.
const TRANSIENT = new Set(["TimeoutError", "NoResponders", "ConnectionError", "RequestError", "ClosedConnectionError"]);
const PERMANENT_TRANSPORT = new Set(["AuthorizationError", "UserAuthenticationExpiredError", "PermissionViolationError", "AuthenticationError", "PermissionError", "ProtocolError"]);
const OPAQUE_WRAPPERS = new Set(["JetStreamNotEnabled", "RequestError"]);
const READ_RETRY_ATTEMPTS = 3;
const STREAM_ADD_ATTEMPTS = 3;
const READ_RETRY_DELAY_MS = 100;
// The official JetStream API request timeout remains 5s. Read exhaustion is ~15.2s; stream creation is bounded to
// three identical add requests plus INFO reconciliation (~30.6s worst case). Placement faults instead share one
// wall-clock budget from CREATE's start, including backoff, pending requests, leader readiness and first consumer.
// Only that initial ordered-consumer get is raced at 1s per attempt: a timed-out name is abandoned, and its late
// successful reply is deleted rather than consumed or left as a second ephemeral placement.
const STREAM_LEADER_TIMEOUT_MS = 10_000;
const STREAM_LEADER_POLL_MS = 100;
const CONSUMER_CREATE_ATTEMPT_TIMEOUT_MS = 1_000;
const CONSUMER_INITIAL_INACTIVE_THRESHOLD_MS = 10_000;
// ponytail: a first NEXT can be lost while R1 route interest propagates (measured 518ms). The native
// two-missed-heartbeat monitor rechecks INFO and re-pulls the same consumer; 1s heartbeats normally detect
// silence in 2–3s, leaving room for a healthy INFO inside the unchanged default 5s projector wait. The
// native 15s default cannot; actual INFO/transport failures must still fail the unchanged waiter.
const CONSUMER_IDLE_HEARTBEAT_MS = 1_000;
const sleep = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));
type Bounded<T> = { kind: "value"; value: T } | { kind: "error"; error: unknown } | { kind: "deadline" };
// ponytail: reuse the existing leader-wait request race for placement, not another retry framework.
const untilDeadline = async <T>(request: () => Promise<T>, deadline: number): Promise<Bounded<T>> => {
  const remaining = deadline - Date.now();
  if (remaining <= 0) return { kind: "deadline" };
  let timer: ReturnType<typeof setTimeout> | undefined;
  return Promise.race<Bounded<T>>([
    Promise.resolve().then(async (): Promise<Bounded<T>> => {
      if (Date.now() >= deadline) return { kind: "deadline" };
      try {
        const value = await request();
        return Date.now() < deadline ? { kind: "value", value } : { kind: "deadline" };
      } catch (error) {
        return Date.now() < deadline ? { kind: "error", error } : { kind: "deadline" };
      }
    }),
    new Promise<{ kind: "deadline" }>(resolve => {
      timer = setTimeout(() => resolve({ kind: "deadline" }), remaining);
    }),
  ]).finally(() => { if (timer !== undefined) clearTimeout(timer); });
};
const apiCode = (error: unknown): number | undefined => {
  if (!(error instanceof JetStreamApiError)) return undefined;
  try { return error.apiError().err_code; } catch { return error.code; }
};
const isTransientReadError = (error: unknown): boolean => {
  let current: unknown = error;
  const seen = new Set<object>();
  let transport = false;
  for (let depth = 0; depth < 8; depth++) {
    if (!(current instanceof Error)) return false;
    if (seen.has(current) || PERMANENT_TRANSPORT.has(current.name)) return false;
    seen.add(current);
    const cause = (current as Error & { cause?: unknown }).cause;
    if (current instanceof JetStreamApiError) {
      try {
        const api = current.apiError();
        if (api.err_code === 10039) return false; // JetStreamNotEnabledForAccount is permanent, not election transience.
        if (api.code !== 503) return false; // Non-503 JetStream API errors are permanent.
        transport = true;
      } catch { return false; } // malformed API errors are not retried
    } else if (TRANSIENT.has(current.name) && current.name !== "RequestError") {
      transport = true;
    } else if (!OPAQUE_WRAPPERS.has(current.name) && current.name !== "JetStreamApiError" && !TRANSIENT.has(current.name)) {
      return false;
    }
    if (cause === undefined || cause === null) return transport;
    current = cause;
  }
  return false; // The chain did not end within the fixed inspection bound.
};
// Timeout rotation must still respect the classifier's permanent-error veto and bounded wrapper inspection.
const isTransientTimeout = (error: unknown): boolean => {
  if (!isTransientReadError(error)) return false;
  let current = error;
  for (let depth = 0; depth < 8 && current instanceof Error; depth++) {
    if (current.name === "TimeoutError") return true;
    current = (current as Error & { cause?: unknown }).cause;
  }
  return false;
};
type NatsReadBudget = NonNullable<Parameters<JetStreamPort["getMessage"]>[2]>;
const retryTransientRead = async <T>(operation: () => Promise<T>, attempts = READ_RETRY_ATTEMPTS,
  budget?: NatsReadBudget): Promise<T> => {
  if (budget !== undefined) {
    const active = () => Date.now() < budget.deadline && budget.active?.() !== false;
    const expired = () => new MeshStateNatsBusyError("the initial projector read budget expired or was retired");
    for (let attempt = 1; ; attempt++) {
      if (!active()) throw expired();
      const outcome = await untilDeadline(() => {
        // untilDeadline defers the request: recheck authority in the actual SDK invocation closure too.
        if (!active()) throw expired();
        return operation();
      }, budget.deadline);
      if (!active() || outcome.kind === "deadline") throw expired();
      if (outcome.kind === "value") return outcome.value;
      if (!isTransientReadError(outcome.error) || attempt >= attempts) throw outcome.error;
      if (!active()) throw expired();
      const pause = await untilDeadline(() => {
        if (!active()) throw expired();
        return sleep(READ_RETRY_DELAY_MS);
      }, budget.deadline);
      if (!active() || pause.kind === "deadline") throw expired();
      if (pause.kind === "error") throw pause.error;
    }
  }
  for (let attempt = 1; ; attempt++) {
    try { return await operation(); }
    catch (error) {
      if (!isTransientReadError(error) || attempt >= attempts) throw error;
      await new Promise<void>(resolve => setTimeout(resolve, READ_RETRY_DELAY_MS));
    }
  }
};

export interface ConnectJetStreamOptions {
  /** `http(s)://host:8222`: read `/varz` for `sync_always`. Host-provided only. */
  monitoringUrl?: string;
  /** Set: every connection must be TLS (these files, or the system CAs for `{}`). */
  tls?: NatsTlsFiles;
  /** The stream's replicas (positive integer, smarty-dev#11373). Omitted: the agent-layer fabric.json mesh.nats.replicas. */
  replicas?: number;
  /** One placement budget in milliseconds (default 30 000), including pending retries and leader readiness.
   * Exhausted: MeshStateNatsUnavailableError; replicas are never lowered. */
  placementTimeoutMs?: number;
}

/**
 * smarty-dev#11373: omitted replicas come only from the agent layer (`<agentDir>/fabric.json` mesh.nats.replicas, default
 * 1 when the file or value is absent; unreadable, malformed or invalid is refused), read read-only at first use, not
 * the full merged config. Dynamic imports keep this client's lazy graph unchanged; the agent dir is the host's
 * getAgentDir convention (PI_CODING_AGENT_DIR, else ~/.pi/agent) through its local mirror.
 */
const configuredReplicas = async (): Promise<number> => {
  const [{ loadAgentNatsReplicas }, { resolveAgentDir }] = await Promise.all([import("../config.js"), import("../core/agent-dir.js")]);
  return assertNatsReplicas(loadAgentNatsReplicas(resolveAgentDir()), "mesh.nats.replicas");
};

export const connectJetStream = async (servers: string[], options: ConnectJetStreamOptions = {}): Promise<JetStreamPort> => {
  if (servers.length === 0) throw new Error("NATS mesh state: no servers configured");
  const placementTimeoutMs = options.placementTimeoutMs === undefined ? DEFAULT_NATS_PLACEMENT_TIMEOUT_MS
    : assertNatsPlacementTimeout(options.placementTimeoutMs, "placementTimeoutMs");
  // Decided before any connection: an explicit value is validated, an omitted one is the agent layer's.
  const replicas = options.replicas === undefined ? await configuredReplicas() : assertNatsReplicas(options.replicas, "replicas");
  // smarty-dev#9663 item 2: a client or fetch error may quote a server URL; never pass its credentials on.
  let nc: Awaited<ReturnType<typeof connect>> | undefined;
  let jsm: Awaited<ReturnType<typeof jetstreamManager>>;
  try {
    nc = await connect(natsConnectOptions(servers, options.tls));
    jsm = await retryTransientRead(() => jetstreamManager(nc!));
  } catch (error) {
    await nc?.drain().catch(() => undefined);
    throw redactNatsError(error);
  }
  const js = jetstream(nc);
  // SDK-local status fanout only: status() does not subscribe/request on NATS or create a timer. This loop lives
  // until this port's existing connection closes; it never reconnects, resets, or changes native recovery policy.
  let connectionBinding: object | undefined;
  try {
    const statuses = nc.status();
    connectionBinding = {};
    void (async () => {
      for await (const status of statuses) {
        if (status.type === "reconnect") connectionBinding = {};
        else if (status.type === "disconnect" || status.type === "reconnecting" || status.type === "staleConnection" ||
          status.type === "forceReconnect" || status.type === "close") connectionBinding = undefined;
      }
      connectionBinding = undefined;
    })().catch(() => { connectionBinding = undefined; });
  } catch { /* Older/injected clients without local status evidence cannot certify observations. */ }
  // Every ensure grants only its first consumer the existing readiness deadline. Freshness alone grants 10059
  // tolerance (#12900); observing an existing stream never does, even though its initial get is also bounded.
  const streamReadiness = new Map<string, { deadline: number; fresh: boolean }>();
  const bootstrapConsumer = async <T>(stream: string, request: () => Promise<T>, deadline: number,
    fresh: boolean, rotateName: () => void): Promise<T> => {
    let notFound: unknown;
    let lastError: unknown;
    let transientFailures = 0;
    const unavailable = () => new MeshStateNatsUnavailableError(notFound === undefined
      ? `stream ${stream} consumer was not created within the open's stream readiness budget; retry the open`
      : `stream ${stream} consumer could not be created within the open's stream readiness budget: JetStream err_code ` +
        `${STREAM_NOT_FOUND} (stream not found right after its creation, cluster metadata still propagating); retry the open`,
      { consumerBootstrap: true, ...(notFound === undefined ? {} : { natsErrCode: STREAM_NOT_FOUND }),
        ...(lastError === undefined ? {} : { cause: notFound ?? lastError }) });
    for (;;) {
      const bounded = await untilDeadline(request, Math.min(deadline, Date.now() + CONSUMER_CREATE_ATTEMPT_TIMEOUT_MS));
      // The shorter attempt race may expire without exhausting the shared budget. Never rotate at the overall
      // deadline (including a placement budget shorter than 1s), and never use a late abandoned get's consumer.
      const outcome = bounded.kind === "deadline" && Date.now() < deadline
        ? { kind: "attempt-timeout" as const } : bounded;
      if (outcome.kind === "deadline" || Date.now() >= deadline) {
        // The request may still create a server-side consumer after its client-side race expires.
        // Retire that exact name too; otherwise an open that ultimately fails can leak a consumer.
        rotateName();
        throw unavailable();
      }
      if (outcome.kind === "value") return outcome.value;
      if (outcome.kind === "attempt-timeout") rotateName();
      else {
        lastError = outcome.error;
        if (fresh && apiCode(outcome.error) === STREAM_NOT_FOUND) notFound = outcome.error;
        else if (isTransientTimeout(outcome.error)) rotateName();
        else if (!isTransientReadError(outcome.error) || ++transientFailures >= READ_RETRY_ATTEMPTS) throw outcome.error;
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0) throw unavailable();
      await sleep(Math.min(STREAM_LEADER_POLL_MS, remaining));
    }
  };
  // ponytail: nats-auth scoped roles subscribe only to their own _INBOX (roleTemplate), not to
  // $JS.EVENT.ADVISORY.STREAM.LEADER_ELECTED.<stream>. The leader event is therefore unusable with the configured
  // credentials. Keep this 10s-bounded info wait until advisory access is explicitly granted (#1067 round 4 exception);
  // do not widen auth permissions merely to replace the wait with an event.
  const waitForStreamLeader = async (stream: string, requiredReplicas: number, current?: Awaited<ReturnType<typeof jsm.streams.info>>,
    budget?: { deadline: number; unavailable?: () => Error }) => {
    if (requiredReplicas === 1) return current;
    const deadline = budget?.deadline ?? Date.now() + STREAM_LEADER_TIMEOUT_MS;
    const noLeader = budget?.unavailable ?? (() => new MeshStateNatsBusyError(`stream ${stream} had no elected leader after ${STREAM_LEADER_TIMEOUT_MS}ms`));
    let info = current;
    if (info?.cluster?.leader) return info;
    for (;;) {
      const outcome = await untilDeadline(() => jsm.streams.info(stream), deadline);
      if (outcome.kind === "deadline") throw noLeader();
      if (outcome.kind === "error") {
        // The stream was created or observed already; INFO can briefly miss it while cluster state catches up.
        // Only this readiness wait treats 10059 as not ready: ordinary reads must still report a missing stream.
        if (apiCode(outcome.error) !== STREAM_NOT_FOUND && !isTransientReadError(outcome.error)) throw outcome.error;
      } else {
        info = outcome.value;
        if (Date.now() < deadline && info.cluster?.leader) return info;
      }
      const afterRequest = deadline - Date.now();
      if (afterRequest <= 0) throw noLeader();
      await sleep(Math.min(STREAM_LEADER_POLL_MS, afterRequest));
    }
  };
  return guardNatsPort({
    server: async () => {
      let syncAlways: boolean | undefined;
      if (options.monitoringUrl) {
        const monitoringUrl = options.monitoringUrl;
        // One unchanged 5s budget for /varz and /jsz, including response bodies (#13112). Both are always read:
        // an explicit false from either vetoes.
        const signal = AbortSignal.timeout(5_000);
        let onAbort!: () => void;
        const aborted = new Promise<never>((_, reject) => {
          onAbort = () => reject(signal.reason ?? new Error("NATS monitor request aborted"));
          if (signal.aborted) onAbort(); else signal.addEventListener("abort", onAbort, { once: true });
        });
        const monitor = async (endpoint: string): Promise<unknown> => {
          const response = await Promise.race([fetch(new URL(endpoint, monitoringUrl), { signal }), aborted]);
          if (!response.ok) throw new Error(`NATS monitor ${endpoint} returned HTTP ${response.status}`);
          const body: unknown = await Promise.race([response.json(), aborted]);
          if (body === null || typeof body !== "object" || Array.isArray(body)) throw new Error(`NATS monitor ${endpoint} did not return a JSON object`);
          return body;
        };
        try {
          const varz = await monitor("/varz");
          syncAlways = selectNatsSyncAlways(varz, await monitor("/jsz?raft=true"));
        } catch (error) { throw redactNatsError(error); }
        finally { signal.removeEventListener("abort", onAbort); }
      }
      return { version: nc.info?.version ?? "0.0.0", syncAlways,
        ...(typeof nc.info?.max_payload === "number" ? { maxPayload: nc.info.max_payload } : {}),
        authRequired: nc.info?.auth_required === true };
    },
    ensureStream: async (stream, subjects, { maxMsgSize, replicas: requested }) => {
      streamReadiness.delete(stream); // A later ensure replaces the deadline and never inherits old freshness.
      const configured = requested === undefined ? replicas : assertNatsReplicas(requested, "replicas");
      let info;
      try { info = await retryTransientRead(() => jsm.streams.info(stream)); }
      catch (error) { if (apiCode(error) !== STREAM_NOT_FOUND) throw error; }
      if (!info) {
        // The stream itself refuses a larger message (pi-fabric#907): the server enforces the cap, not only the client.
        const config = { name: stream, subjects, storage: StorageType.File, num_replicas: configured, max_msg_size: maxMsgSize };
        let created: Awaited<ReturnType<typeof jsm.streams.add>> | undefined;
        const createStart = Date.now();
        let placementFault: unknown;
        let placementDeadline: number | undefined;
        let placementRetries = 0;
        let transientFailures = 0;
        const placementUnavailable = () => new MeshStateNatsUnavailableError(
          `stream ${stream} could not place its ${configured} replicas within ${placementTimeoutMs}ms: ` +
          `JetStream err_code ${CLUSTER_NO_PEERS} (no suitable peers for placement, peer offline or restarting); ` +
          `replicas are never lowered; restore the peers, then retry`,
          { natsErrCode: CLUSTER_NO_PEERS, cause: placementFault });
        const bounded = async <T>(request: () => Promise<T>): Promise<T> => {
          if (placementDeadline === undefined) return request();
          const outcome = await untilDeadline(request, placementDeadline);
          if (outcome.kind === "deadline") throw placementUnavailable();
          if (outcome.kind === "error") throw outcome.error;
          return outcome.value;
        };
        const pause = async (ms: number) => {
          if (placementDeadline === undefined) return sleep(ms);
          const remaining = placementDeadline - Date.now();
          if (remaining <= 0) throw placementUnavailable();
          await sleep(Math.min(ms, remaining));
        };
        for (;;) {
          try {
            created = await bounded(() => jsm.streams.add(config));
            break;
          } catch (error) {
            if (error instanceof MeshStateNatsUnavailableError) throw error;
            if (apiCode(error) === CLUSTER_NO_PEERS) {
              placementFault = error;
              placementDeadline ??= createStart + placementTimeoutMs;
              await pause(Math.min(2_000, 250 * 2 ** Math.min(placementRetries++, 3)));
              continue;
            }
            if (!isTransientReadError(error)) throw error;
            // STREAM.CREATE is idempotent only when its reply was lost and the exact requested config is already
            // present. Reconcile before another identical request, so a stored stream is never mistaken for failure.
            let observed: Awaited<ReturnType<typeof jsm.streams.info>> | undefined;
            try { observed = await bounded(() => jsm.streams.info(stream)); }
            catch (readError) {
              if (readError instanceof MeshStateNatsUnavailableError) throw readError;
              if (apiCode(readError) !== STREAM_NOT_FOUND && !isTransientReadError(readError)) throw readError;
            }
            if (observed) {
              const actualSubjects = [...(observed.config.subjects ?? [])].sort();
              const expectedSubjects = [...subjects].sort();
              if (observed.config.num_replicas !== configured || observed.config.storage !== StorageType.File ||
                  observed.config.max_msg_size !== maxMsgSize || actualSubjects.length !== expectedSubjects.length ||
                  actualSubjects.some((subject, index) => subject !== expectedSubjects[index])) {
                throw new MeshStateNatsRefusedError(`stream ${stream} exists after an ambiguous create but its storage, subjects, replicas, or max_msg_size differ from the requested configuration`);
              }
              info = observed;
              break;
            }
            if (++transientFailures >= STREAM_ADD_ATTEMPTS) throw error;
            await pause(READ_RETRY_DELAY_MS);
          }
        }
        if (!created && !info) throw new Error(`NATS mesh state: stream ${stream} create returned no stream info`);
        const readiness = placementDeadline === undefined ? { deadline: Date.now() + STREAM_LEADER_TIMEOUT_MS }
          : { deadline: placementDeadline, unavailable: placementUnavailable };
        const ready = await waitForStreamLeader(stream, configured, created ?? info, readiness);
        streamReadiness.set(stream, { deadline: readiness.deadline, fresh: true });
        return { created: (ready ?? created ?? info)!.created, lastSeq: ready?.state.last_seq ?? (created ?? info)!.state.last_seq,
          maxMsgSize: ready?.config.max_msg_size ?? (created ?? info)!.config.max_msg_size };
      }
      // smarty-dev#11373: an existing stream with other replicas is refused BEFORE any update (or a later publish or
      // purge): never lowered, never raised automatically. The operator changes the stream or the configuration.
      const observed = typeof info.config.num_replicas === "number" ? info.config.num_replicas : Number.NaN;
      if (observed !== configured) {
        throw new MeshStateNatsRefusedError(`the stream ${stream} has ${observed} replicas but ${configured} are configured ` +
          "(mesh.nats.replicas); it is never changed automatically", { configured, observed });
      }
      const missing = subjects.filter(subject => !(info.config.subjects ?? []).includes(subject));
      if (missing.length > 0) await jsm.streams.update(stream, { subjects: [...(info.config.subjects ?? []), ...missing] });
      const readiness = { deadline: Date.now() + STREAM_LEADER_TIMEOUT_MS };
      const ready = await waitForStreamLeader(stream, configured, info, readiness);
      streamReadiness.set(stream, { deadline: readiness.deadline, fresh: false });
      return { created: (ready ?? info).created, lastSeq: ready?.state.last_seq ?? info.state.last_seq, maxMsgSize: ready?.config.max_msg_size ?? info.config.max_msg_size };
    },
    streamExists: async (stream) => {
      try { await retryTransientRead(() => jsm.streams.info(stream)); return true; }
      catch (error) { if (apiCode(error) === STREAM_NOT_FOUND) return false; throw error; }
    },
    lastSequence: async (stream) => (await retryTransientRead(() => jsm.streams.info(stream))).state.last_seq,
    firstSequence: async (stream) => (await retryTransientRead(() => jsm.streams.info(stream))).state.first_seq,
    getMessage: async (stream, seq, budget) => {
      const message = await retryTransientRead(() => jsm.streams.getMessage(stream, { seq }), READ_RETRY_ATTEMPTS, budget);
      const msgID = message?.header.get("Nats-Msg-Id");
      return message ? { seq: message.seq, data: message.data, ...(msgID ? { msgID } : {}) } : undefined;
    },
    lastBySubject: async (stream, subject) => {
      const message = await retryTransientRead(() => jsm.streams.getMessage(stream, { last_by_subj: subject }));
      const msgID = message?.header.get("Nats-Msg-Id");
      return message ? { seq: message.seq, data: message.data, ...(msgID ? { msgID } : {}) } : undefined;
    },
    purge: async (stream, beforeSeq) => { await jsm.streams.purge(stream, { seq: beforeSeq }); },
    publish: async (subject, data, { expectLastSequence, msgID, timeoutMs }) => {
      try {
        // The backend bounds each attempt (smarty-dev#13112); omitted, the SDK's 5s default.
        const ack = await js.publish(subject, data, { msgID, expect: { lastSequence: expectLastSequence },
          ...(timeoutMs === undefined ? {} : { timeout: timeoutMs }) });
        return { seq: ack.seq, duplicate: ack.duplicate };
      } catch (error) {
        const code = apiCode(error);
        if (code === WRONG_LAST_SEQUENCE) throw new NatsWrongLastSequenceError(expectLastSequence, (error as Error).message);
        // The cluster reserved this ID but has no committed sequence yet. Do not classify it as a resend signal.
        if (code === DUPLICATE_MESSAGE_IN_PROGRESS && error instanceof Error) throw Object.assign(error, { publishInProgress: true });
        // No answer (the ack may be lost): the backend retries with the same id. Anything else is final.
        // (nats-core's error classes, by name: @nats-io/transport-node does not re-export them.)
        if (error instanceof Error && isTransientReadError(error)) throw Object.assign(error, { transient: true });
        throw error;
      }
    },
    consume: async (stream, afterSeq, onMessage: (message: NatsStreamMessage) => void, onError) => {
      // Taken before the first request: second consumes, resyncs and running consumers get no missing-stream retry.
      const readiness = streamReadiness.get(stream);
      streamReadiness.delete(stream);
      let consumerOptions = {
        name_prefix: randomUUID(),
        inactive_threshold: CONSUMER_INITIAL_INACTIVE_THRESHOLD_MS,
        ...(afterSeq === 0
          ? { deliver_policy: DeliverPolicy.All }
          : { deliver_policy: DeliverPolicy.StartSequence, opt_start_seq: afterSeq + 1 }),
      };
      type PendingConsumerGet = { abandoned: boolean; deleteStarted: boolean; consumer?: Awaited<ReturnType<typeof js.consumers.get>> };
      let pendingGet: PendingConsumerGet | undefined;
      const abandonPendingGet = () => {
        const attempt = pendingGet;
        if (!attempt) return;
        attempt.abandoned = true;
        if (!attempt.consumer || attempt.deleteStarted) return;
        attempt.deleteStarted = true;
        // A timed-out get can ACK after a later name has already become the active consumer.
        // Delete only the handle returned for the exact abandoned request, never a LIST result.
        void Promise.resolve().then(() => attempt.consumer!.delete()).catch(() => undefined);
      };
      const request = () => {
        const attempt: PendingConsumerGet = { abandoned: false, deleteStarted: false };
        pendingGet = attempt;
        const pending = js.consumers.get(stream, consumerOptions);
        void pending.then(consumer => {
          attempt.consumer = consumer;
          if (attempt.abandoned) {
            attempt.deleteStarted = true;
            void Promise.resolve().then(() => consumer.delete()).catch(() => undefined);
          }
        }, () => undefined);
        return pending;
      };
      // Keep the SDK client's default 5s API timeout: its API persists into the running consumer. The race only
      // caps initial get. Each timed-out request may still create its own ephemeral assignment: if it resolves late,
      // delete that exact abandoned handle, never consume it or leave a second placement beside the accepted one.
      // Replace, rather than mutate, its options so an in-flight SDK get retains only its original name.
      const consumer = readiness === undefined ? await retryTransientRead(request, READ_RETRY_ATTEMPTS)
        : await bootstrapConsumer(stream, request, readiness.deadline, readiness.fresh,
          () => { abandonPendingGet(); consumerOptions = { ...consumerOptions, name_prefix: randomUUID() }; });
      const messages = await consumer.consume({ idle_heartbeat: CONSUMER_IDLE_HEARTBEAT_MS });
      let consumerBinding: object | undefined;
      let consumerName: string | undefined;
      let stopped = false;
      let observable = false;
      try {
        const statuses = messages.status(); // Local fanout from the EXISTING ordered consumer; no new subscription.
        observable = true;
        consumerBinding = {};
        void (async () => {
          for await (const status of statuses) {
            if (stopped) break;
            if (status.type === "ordered_consumer_recreated") { consumerName = status.name; consumerBinding = {}; }
            else if (status.type === "heartbeat") consumerBinding ??= {};
            else if (status.type === "reset" || status.type === "consumer_deleted" || status.type === "consumer_not_found" ||
              status.type === "stream_not_found" || status.type === "no_responders" || status.type === "heartbeats_missed") {
              consumerBinding = undefined;
            }
          }
          observable = false;
          consumerBinding = undefined;
        })().catch(() => { observable = false; consumerBinding = undefined; });
      } catch { /* Optional proof only; preserve the original delivery/error path for unsupported ports. */ }
      let boundConnection: object | undefined;
      let boundConsumer: object | undefined;
      let binding: object | undefined;
      void (async () => {
        for await (const message of messages) {
          // Check the actual delivered consumer identity BEFORE the backend applies/notifies. Native status events
          // cover empty resets/reconnects; message identity also prevents a recreated consumer's data racing its hint.
          if (observable && !stopped) {
            try {
              const name = message.info.consumer;
              if (typeof name !== "string" || name.length === 0) consumerBinding = undefined;
              else {
                if (consumerName !== undefined && consumerName !== name) consumerBinding = {};
                consumerName = name;
                consumerBinding ??= {};
              }
            } catch { consumerBinding = undefined; }
          }
          onMessage({ seq: message.seq, data: message.data });
        }
      })().catch(error => onError?.(error))
        .finally(() => { stopped = true; consumerBinding = undefined; });
      return {
        observationBinding: () => {
          if (stopped || !observable || connectionBinding === undefined || consumerBinding === undefined) return undefined;
          if (boundConnection !== connectionBinding || boundConsumer !== consumerBinding) {
            boundConnection = connectionBinding;
            boundConsumer = consumerBinding;
            binding = {};
          }
          return binding;
        },
        stop: async () => { stopped = true; consumerBinding = undefined; await messages.close(); },
      };
    },
    close: async () => { connectionBinding = undefined; await nc.drain(); },
  });
};
