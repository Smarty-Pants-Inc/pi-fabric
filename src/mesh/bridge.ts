import { copyFabricPrincipal, type FabricPrincipal } from "../fabric-provenance.js";
import { createHash } from "node:crypto";
import { AsyncLocalStorage } from "node:async_hooks";
import { isMeshIncarnationPending, isMeshSnapshotRetriesExhausted, isMeshLockTimeout, MeshSnapshotRetriesExhaustedError,
  MESH_INCARNATION_PENDING_CODE, MESH_SNAPSHOT_RETRIES_EXHAUSTED_CODE, MESH_LOCK_TIMEOUT_CODE, meshDeferredSummary } from "../core/atomic-write.js";
import { performance as monotonicClock } from "node:perf_hooks";
import fs from "node:fs";
import path from "node:path";
import type { Readable, Writable } from "node:stream";
import { ownProcessIncarnation, readPhysicalHostIdentity, readFileRetrying, syncDirectoryChain, writeFileAtomic, writeJsonAtomic } from "../core/atomic-write.js";
import { prepareReceiptNamespace, syncPreparedLeaf, type ReceiptNamespace } from "./receipt-namespace.js";
import { type BridgeLeaseProcess, type FabricHostLease, type FabricMirrorLease, MIRROR_FRESH_MS, hostLeaseExpiry, hostLeasePath, hostLiveness, hostLeaseDirectoryStamp, hostMirrorLease, mirroredLeaseStatus, mirroredOwnerRoutingStatus, readHostLease, readHostLeaseCurrent, readHostLeases, removeHostLeaseIf, sameHostLeaseVersion, STATE_LEASE_RENEW_MS, withHostLeaseDirectoryCustody, writeHostLeaseVersionIf } from "../topology/host-leases.js";
import { withHostLeaseFileCustody } from "../topology/host-lease-lock.js";
import { createTurnBudget } from "../core/turn-budget.js";
import { meshDirectoryStamp } from "../topology/publication-generation.js";
import type { FabricHostRecord, FabricParticipantRecord } from "../topology/types.js";
import { ROOT_ID_PREFIX } from "../topology/root-inbox-shared.js";
import { participantFilePresent, readParticipantFiles, withParticipantFileDirectoryCustody } from "../topology/participant-files.js";
import { participantFromEntry } from "../topology/participant-directory.js";
import { FABRIC_MESH_OUTAGE_ALARM_TOPIC, isMeshAlarmTarget, meshCursorGeneration, type MeshBatchOperation, type MeshBatchView, type MeshEvent, type MeshIdentity, type MeshPublishInput, type MeshStateEntry, type MeshStore } from "./store.js";
import { BRIDGE_NOTIFICATION_FENCE_OPERATION, markSqliteBridgeProcess, type StateFenceCallback } from "./sqlite-holds.js";
import { PresenceDropReasons, type PresenceDropCount } from "./presence-drop-reasons.js";
import { CommitOutbox, type CommitOutboxEffect } from "./commit-outbox.js";
import { assertBridgeStateBackend, isMeshRetryableBusy, isMeshStateBusy, isMeshStateWalCap } from "./state-backend.js";
import { MeshLockQueueExpiredError, withInitialMeshLockAdmission, type InitialMeshLockDiagnostics } from "./mesh-lock.js";
import { BridgeDeliveryAgeMonitor, percentile50, type BridgeDeliveryAgeAlarm, type BridgeDrainPhase } from "./bridge-delivery-age.js";
import { BRIDGE_JOURNAL_REPEAT_MS, BridgeRepeatWarning, BridgeTelemetryGate } from "./bridge-journal.js";
import { watchBridgeStore, type BridgeChange } from "./change-notifier.js";
import { BRIDGE_BATCH_MAX_EVENTS } from "./event-log.js";
import { RecoveryReadError, type RecoveryReader, type RecoveryReadCost } from "./recovery-reader.js";
import { BridgeLegacyBaselineAlarmEpisode, supportsLegacyBaselineAlarm, type BridgeLegacyBaselineAlarm } from "./bridge-baseline-alarms.js";
import { controlBodyFingerprint, FABRIC_IDEMPOTENCY_KEY_REUSED, FabricIdempotencyKeyReusedError } from "./control-idempotency.js";
import { HUB_FACTORY_RECIPIENT, isAddressedHubFactoryEvent, isWorkTopic, parseWorkTopic } from "./bridge-topics.js";
export { HUB_FACTORY_RECIPIENT, isWorkTopic, parseWorkTopic } from "./bridge-topics.js";

/**
 * Fabric mesh bridge v1 (smarty-dev#2004). Each host keeps its own mesh; one bridge process on the
 * hub (Dev1) links it to one remote host's mesh over a stdio transport (ssh to a forced command
 * that runs `mesh-bridge agent`). The bridge republishes allow-listed mesh events and mirrors
 * each side's live root presence. Cross-spoke commands use delivery-only hub-link IPC rather
 * than a hub body log; the destination reuses its own existing stdio link and mesh store.
 *
 * Trust: the hub side is trusted; the remote side is not. An event from the remote crosses only
 * when its sender is a live participant native to the remote (and no hub record uses its id), and
 * its recipient is native to the hub, a canonical root held on another link (control/ACK only),
 * or the hub factory's role address `factory` on a work event or owner wake (smarty-dev#9352).
 * The trusted hub re-exports other links' roots and carries their controls one final hop.
 * Unaddressed WAIT/ETA issue records also cross to the factory (smarty-dev#9349), not other
 * broadcasts. Mirrored records never replace a native record. The one
 * exception to "no hub record uses its id" is a hub-written handoff (smarty-dev#9074, below).
 */

/** v2 requires change notifications; v1 remains the explicit pre-capability rollout path. */
export const BRIDGE_PROTOCOL_VERSION = 2;
const LEGACY_BRIDGE_PROTOCOL_VERSION = 1;
export const isBridgeReleaseSha = (value: unknown): value is string => typeof value === "string" && /^[a-f0-9]{40}$/.test(value);
const HOST_PREFIX = "topology/hosts/";
const PARTICIPANT_PREFIX = "topology/participants/";
/** Freshness bound for an observation from one physical bridge peer. */
export const BRIDGE_LEASE_MS = MIRROR_FRESH_MS;
const RELAY_LEASE_FLUSH_MS = BRIDGE_LEASE_MS / 3;
/** A lease-only renewal of an unchanged row that would extend its translated deadline by less than this
 * writes nothing (when the peer asked for it, see `retained`). One sixth of the 15 s freshness. */
const RENEW_MIN_GAIN_MS = MIRROR_FRESH_MS / 6;
/** ...and only while the lease on disk keeps at least this long: the retained recheck below comes
 * within 5 s of the pass, so the next decision is made before that lease lapses. */
const RENEW_MIN_REMAINING_MS = 6_000;
/** After a pass retained a lease, the hub runs the next pass by its request start + this. Never later. */
const RETAINED_RECHECK_MS = BRIDGE_LEASE_MS / 3;
const DEFAULT_PRESENCE_MS = 5_000;
/** A retained source event revalidates after this delay; this is NOT an event/authority TTL. */
const DEFAULT_MEMBERSHIP_RETRY_MS = 1_000;
/** Outbound misses share one bounded trailing sample, never an idle poll.
 * The hold also delays addressed events behind a miss by up to 15 s by default;
 * that head-of-line delay is accepted (an operator override changes the bound). */
const UNADDRESSED_REFRESH_MS = 15_000;

/** Parse an integer millisecond override, clamped to 5,000–150,000 ms (below the
 * 180,000 ms directional stall bound); malformed/unset values keep the default. */
export const parseBridgeUnaddressedRefreshMs = (value: string | undefined): number => {
  if (value === undefined || !/^[+-]?\d+$/.test(value.trim())) return UNADDRESSED_REFRESH_MS;
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) ? Math.max(5_000, Math.min(150_000, parsed)) : UNADDRESSED_REFRESH_MS;
};
/** A missed change notification is only a safety net: its retry backs off to this bound. */
const MEMBERSHIP_RETRY_MAX_MS = 30_000;
/** Retry state is only an observation: re-sample after five maximum backoffs. */
const BRIDGE_BUSY_STREAK_MAX_MS = 5 * MEMBERSHIP_RETRY_MAX_MS;
/** Grace AFTER a mirror's RPC deadline for a late reply before recycling its channel. */
const BRIDGE_MIRROR_PENDING_MAX_MS = 5 * MEMBERSHIP_RETRY_MAX_MS;
/** Transitional mixed-version exception only: remove after all fleet agents support changes. */
const LEGACY_POLL_MS = 250;
// Keep health sampling independent of caller fake timers and wall-clock adjustments.
const setWatchdogTimeout = setTimeout;
const clearWatchdogTimeout = clearTimeout;
/** Commands whose ACK this link relays back to a non-participant hub sender (smarty-dev#9751). */
const MAX_AWAITING_ACKS = 4_096;
type Direction = "toRemote" | "toLocal";
type DirectionWakeReason = "real" | "safety" | "grace" | "sync" | "other";
export const BRIDGE_WATCHDOG_INTERVAL_MS = 15_000;
export const BRIDGE_WATCHDOG_PROBE_TIMEOUT_MS = 5_000;
export const BRIDGE_WATCHDOG_STALL_AFTER_MS = 30_000;
export const BRIDGE_DIRECTION_STALL_AFTER_MS = 180_000;
export const BRIDGE_STALL_ALARM_TOPIC = "fabric.alarm.bridge-stall";

export interface BridgeStallAlarm {
  v: 1;
  host: string;
  peer: string;
  direction: Direction | "both";
  lastOkToRemote: string | null;
  lastOkToLocal: string | null;
  stallId: string;
  reason: string;
  at: string;
}

let lastBridgeStallId = 0n;
const nextBridgeStallId = (): string => {
  const now = process.hrtime.bigint();
  lastBridgeStallId = now > lastBridgeStallId ? now : lastBridgeStallId + 1n;
  return lastBridgeStallId.toString();
};

/** Stable operator handoff alongside the link cursor, normalized to an absolute per-peer path. */
export const bridgeStallReasonPath = (cursorPath: string): string => `${path.resolve(cursorPath)}.last-stall-reason`;
/** How long a carried command's ACK may still be relayed back (smarty-dev#9751). */
const AWAITING_ACK_MS = 15 * 60_000;
/** A relayed ACK goes back only to one session or factory host: never an org, topic or broadcast name. */
const UNICAST_REPLY_TO = /^(?:session|factory-host):[A-Za-z0-9._-]{1,128}$/;
/** The outcome fields a relayed ACK carries (no result payload). */
const RELAYED_ACK_FIELDS = new Set(["version", "commandId", "targetId", "ownerIncarnation", "accepted", "messageId", "error", "errorCode", "notRun"]);
/** A bridge call the remote has not answered by then closes the transport. */
export const DEFAULT_CALL_TIMEOUT_MS = 30_000;
/** stop() waits at most this long for the loop and in-flight directions before closing transport. */
const DEFAULT_STOP_MS = 5_000;
const LOCK_RETRY_MIN_MS = 100;
const LOCK_RETRY_MAX_MS = 2_000;
const BRIDGE_NOTIFICATION_WINDOW_MS = LOCK_RETRY_MIN_MS;
/** Bound full observer scans, independently of the leading-edge/100 ms event wakes. */
const BRIDGE_SCAN_WINDOW_MS = 1_000;
const CAPTURE_DEFERRED_QUIET_MS = 60_000;
// A WAL-cap refusal (FABRIC_MESH_STATE_WAL_CAP) can last until the operator rolls back: log it at most once a minute.
const WAL_CAP_LOG_MS = 60_000;
// A capped WAL stays capped until a reader lets go or the operator rolls back: back off 1 s doubling to 30 s,
// never the 100 ms lock-retry cadence that would hammer a stuck WAL (pi-fabric#694 P1 2).
const WAL_CAP_RETRY_MIN_MS = 1_000;
const WAL_CAP_RETRY_MAX_MS = 30_000;
/** The next wait after a WAL-cap refusal: `min` first, then doubling, at most 30 s. */
export const walCapRetryDelay = (previous: number | undefined, min = WAL_CAP_RETRY_MIN_MS): number =>
  previous === undefined ? min : Math.min(Math.max(previous * 2, min), WAL_CAP_RETRY_MAX_MS);
/**
 * startWithBackoff()'s overall bound (fabric-store review of pi-fabric#1562, P2). The documented unit sets
 * WatchdogSec=90 (docs/mesh-bridge.md), and only run()'s probe pings the watchdog, after a peer round trip with
 * a healthy direction; a start that has not linked must not claim that. So a start still refused as busy at
 * this bound ends with a reason and the CLI exits 1, well before systemd would kill it without one.
 */
export const BRIDGE_START_DEADLINE_MS = 60_000;
/** A waiting start logs again after this long, and whenever the refusal's type changes. */
const START_WAIT_LOG_MS = 60_000;
/** The start bound for this process: two thirds of systemd's WATCHDOG_USEC when that is set, never above
 * BRIDGE_START_DEADLINE_MS (it only shortens), so a shorter watchdog still sees the exit and its reason. */
export const bridgeStartDeadlineMs = (env: NodeJS.ProcessEnv = process.env): number => {
  const usec = Number(env.WATCHDOG_USEC);
  if (!Number.isSafeInteger(usec) || usec <= 0) return BRIDGE_START_DEADLINE_MS;
  return Math.max(1, Math.min(BRIDGE_START_DEADLINE_MS, Math.floor(usec / 1_500)));
};
/** startWithBackoff() met only retryable refusals until its deadline. Not retryable: it ends the link. */
export class BridgeStartDeadlineError extends Error {
  readonly code = "FABRIC_BRIDGE_START_DEADLINE";
  constructor(readonly waitedMs: number, readonly deadlineMs: number, readonly attempts: number, readonly lastError: unknown) {
    super(`Bridge start still refused after ${waitedMs} ms (deadline ${deadlineMs} ms, ${attempts} attempts); last: ` +
      `${lastError instanceof BridgeMirrorDeferredError ? "bridge mirror degraded" : meshBusyLabel(lastError)}: ${meshDeferredSummary(lastError)}`);
    this.name = "BridgeStartDeadlineError";
  }
}
// Legacy RPC keeps the timeout code and adds exactly one wrapper to the constructor's message.
// Require that whole envelope, never a marker embedded in arbitrary timeout, path or WAL text.
const isMeshQueueExpiry = (error: unknown): boolean => {
  try {
    if (error instanceof MeshLockQueueExpiredError) return true;
    if (!isMeshLockTimeout(error)) return false;
    const message = error.message;
    return typeof message === "string" &&
      /^Bridge agent: FABRIC_MESH_LOCK_QUEUE_EXPIRED \(code FABRIC_MESH_LOCK_TIMEOUT\): Fabric mesh lock [\s\S]+ expired in the FIFO queue before its turn, (?:(?:0|[1-9]\d*) waiters ahead|waiter count unavailable), waited (?:0|[1-9]\d*)(?:\.\d+)?(?:e[+-]?\d+)? ms(?![\s\S])/.test(message);
  } catch { return false; }
};
const meshBusyLabel = (error: unknown): string =>
  isMeshQueueExpiry(error) ? "mesh pre-lock queue expiry"
    : isMeshIncarnationPending(error) ? "mesh incarnation pending"
    : isMeshSnapshotRetriesExhausted(error) ? "mesh snapshot retries exhausted"
      : isMeshStateWalCap(error) ? "mesh state WAL cap" : "mesh lock timeout";
// Diagnostic context belongs to one live local-target direction pass, never a wire/global observer.
const bridgeIngressDiagnostics = new AsyncLocalStorage<{ target: BridgeSide; active: boolean;
  report: (diagnostics: InitialMeshLockDiagnostics) => void }>();
const MAX_RPC_LINE_BYTES = 16 * 1024 * 1024;
/** A read page's event bytes stay under this, well inside one frame with its JSON envelope. */
export const BRIDGE_PAGE_BYTES = 8 * 1024 * 1024;
const NAME_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$/;
const RELAY_UNAVAILABLE_CODE = "FABRIC_RELAY_DESTINATION_UNAVAILABLE";
const RELAY_RECEIPT_PREFIX = "bridge-relay-receipt:";
const relayUnavailable = (): Error & { code: string; retryable: true } =>
  Object.assign(new Error("Relay destination unavailable"), { code: RELAY_UNAVAILABLE_CODE, retryable: true as const });

/** A host-only receipt has no payload or bridge stamp and must never be forwarded as a command. */
const isRelayReceipt = (event: Pick<MeshEvent, "id" | "dedupeKey" | "verification">): boolean =>
  event.verification === "bridge" && ((typeof event.id === "string" && event.id.startsWith(RELAY_RECEIPT_PREFIX)) ||
    (typeof event.dedupeKey === "string" && event.dedupeKey.startsWith(RELAY_RECEIPT_PREFIX)));

const keyFor = (prefix: string, id: string): string => prefix + createHash("sha256").update(id).digest("hex");

// Natives' participant files (smarty-dev#2004): their entries, and whether a key has a file at all,
// readable or not (fail closed, security pass S3 on #142).
const participantFileSnapshot = (root: string): { entries: readonly MeshStateEntry[]; keys?: readonly string[]; present: (key: string) => boolean } => {
  const entries = readParticipantFiles(root, { maxAgeMs: 0 });
  let names: Set<string>;
  try {
    names = new Set(fs.readdirSync(path.join(root, "participants")));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") return { entries, present: (key) => participantFilePresent(root, key) };
    names = new Set();
  }
  return { entries, keys: [...names].sort(), present: (key) => key.startsWith(PARTICIPANT_PREFIX) && names.has(`${key.slice(PARTICIPANT_PREFIX.length)}.json`) };
};

/** One lock-free parse of the committed state, for backends without a revision view (file, shadow). The
 * file backend replaces state.json atomically, so every read of this token sees that one commit. Lists are
 * the parsed entries themselves, never copied (a 2.5 MB topology per pass was #13645's catch-up cost):
 * the stale preflight only reads them. Versions cover present keys only (no tombstones): a plan made on
 * this view is never committed. */
const committedStateView = (store: MeshStore): MeshBatchView => {
  const read = { snapshot: store.stateToken({ fresh: true }) };
  return {
    get: (key) => store.get(key, read),
    listAll: (prefix) => store.listAllShared(prefix, read) as MeshStateEntry[],
    version: (key) => store.get(key, read)?.version ?? 0,
  };
};

const isObject = (value: unknown): value is Record<string, unknown> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const isIdempotencyKeyReused = (error: unknown): boolean =>
  isObject(error) && error.code === FABRIC_IDEMPOTENCY_KEY_REUSED;

const isIdentity = (value: unknown): value is MeshIdentity =>
  isObject(value) && typeof value.id === "string" && value.id.length > 0 && typeof value.name === "string" &&
  (value.kind === "main" || value.kind === "actor" || value.kind === "agent");

export const validBridgeName = (name: string): boolean => NAME_PATTERN.test(name);

/** v1 allow-list: control commands and acks, work events, owner wakes, and session-addressed bridge/outage alarms. */
export const isBridgedTopic = (event: Pick<MeshEvent, "topic" | "kind"> & { to?: unknown }): boolean =>
  event.topic === "fabric.control.command" ||
  event.topic === "fabric.control.ack" ||
  isWorkTopic(event.topic) ||
  (event.topic === "ops.owner" && (event.kind === "pr.wake" || event.kind === "inbox.age.alarm")) ||
  (event.topic === "ops.owner" && (event.kind === "bridge.lease.alarm" || event.kind === "bridge.lease.recovered" ||
    event.kind === "bridge.delivery-age.alarm" || event.kind === "bridge.delivery-age.recovered" || event.kind === "bridge.release.alarm" ||
    event.kind === "bridge.legacy-baseline.alarm" || event.kind === "bridge.legacy-baseline.recovered") && isMeshAlarmTarget(event.to)) ||
  (event.topic === BRIDGE_STALL_ALARM_TOPIC && event.kind === "bridge-stall" && isMeshAlarmTarget(event.to)) ||
  (event.topic === FABRIC_MESH_OUTAGE_ALARM_TOPIC && (event.kind === "mesh-outage" || event.kind === "mesh-recovered") &&
    isMeshAlarmTarget(event.to));

/**
 * Whether a remote event belongs on the hub factory's topic: literal `to: factory` on a parsed
 * work topic or allow-listed owner wake, or an unaddressed WAIT/ETA issue record (the kinds
 * setup/factory/mesh_answers.py consumes, smarty-dev#9349). Other broadcasts and explicit
 * recipients retain their existing routing; this exception is only used toward the hub.
 */
export const isHubFactoryEvent = (event: Pick<MeshEvent, "topic" | "kind" | "to">): boolean =>
  isAddressedHubFactoryEvent(event) ||
  (event.to === undefined && (event.kind === "wait" || event.kind === "eta") && parseWorkTopic(event.topic) !== undefined);

/**
 * Two per-link token buckets: `perMinute` events refill each minute, up to `burst` held, and
 * `bytesPerMinute` bytes, up to `byteBurst` held (each defaults to DEFAULT_FACTORY_RATE's).
 */
export interface FactoryRate {
  perMinute: number;
  burst: number;
  bytesPerMinute?: number;
  byteBurst?: number;
}

/**
 * The default per-link bound on the factory exception (pi-fabric#876 review, P1-2, and security
 * pass, (c)): 30 events a minute, burst 60, and 512 KiB a minute, burst 1 MiB, of the events as
 * published. Only events that cross through the factory exception (addressed to its role or
 * unaddressed WAIT/ETA issue records) spend from either bucket; hub-native recipients do not.
 */
export const DEFAULT_FACTORY_RATE: Readonly<Required<FactoryRate>> = Object.freeze({
  perMinute: 30, burst: 60, bytesPerMinute: 512 * 1024, byteBurst: 1024 * 1024,
});

/** At most one factory-rate deferral line per this interval. */
const FACTORY_RATE_LOG_MS = 60_000;

/** At most one "not addressed across" count line per this interval (smarty-dev#9352). */
const UNADDRESSED_LOG_MS = 60_000;
/** The count line names at most this many distinct topics. */
const UNADDRESSED_TOPICS = 10;

/** Origin and cursor-recovery event id; a trusted hub may add one final `via` hop. */
export const bridgeStampOf = (event: Pick<MeshEvent, "data">): { from: string; id: string; via?: string } | undefined => {
  const stamp = isObject(event.data) ? event.data.bridge : undefined;
  return isObject(stamp) && typeof stamp.from === "string" && typeof stamp.id === "string"
    ? { from: stamp.from, id: stamp.id, ...(typeof stamp.via === "string" ? { via: stamp.via } : {}) }
    : undefined;
};

const hasBridgeField = (event: Pick<MeshEvent, "data">): boolean =>
  isObject(event.data) && Object.hasOwn(event.data, "bridge");

const hasHubHop = (event: Pick<MeshEvent, "data">): boolean =>
  isObject(event.data) && isObject(event.data.bridge) && Object.hasOwn(event.data.bridge, "via");

export interface BridgeHost {
  record: FabricHostRecord;
  /** The effective lease expiry on the source (the later of state and file lease). */
  expiresAt: number;
  /** Source clock at the native lease read; absent on older bridge agents. */
  observedAt?: number;
}

/** Minimal attribution retained when admission drops malformed or conflicting presence. */
export interface BridgeDroppedPresence {
  type: "host" | "participant";
  /** False only when local admission dropped this claim because a native/reserved id wins. */
  protected?: boolean;
  id?: string;
  rootId?: string;
  identityId?: string;
  ownerHostId?: string;
  ownerIdentityId?: string;
}

export interface BridgePresence {
  hosts: BridgeHost[];
  /** Root participants of those hosts. */
  participants: FabricParticipantRecord[];
  /** Identifiers for records dropped by admission, when they can be safely attributed. */
  dropped?: BridgeDroppedPresence[];
  /** True when this snapshot is incomplete and must not be used as withdrawal evidence. */
  partial?: boolean;
  /** Number of malformed, conflicting, or otherwise dropped records observed in the raw scan. */
  droppedCount?: number;
  /** Bounded, value-free key-family/reason counts; optional for older bridge peers. */
  droppedReasons?: PresenceDropCount[];
  /**
   * Every id and identity id of native records, live or not: a peer may never claim them. Only a
   * hub handoff in force to this link waives a dead native's own ids (smarty-dev#9074).
   */
  reserved: string[];
}

type BridgeMirrorPresence = Pick<BridgePresence, "hosts" | "participants" | "dropped" | "partial" | "droppedCount" | "droppedReasons">;

const validDroppedCount = (value: unknown): number =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : 0;
const relevantDroppedCount = (value: unknown): number => Array.isArray(value) ? value.length : 0;
const presenceDroppedCount = (presence: BridgeMirrorPresence): number => {
  const raw: unknown = presence;
  if (!isObject(raw)) return 0;
  return Math.max(validDroppedCount(raw.droppedCount), relevantDroppedCount(raw.dropped));
};
const presenceIsPartial = (presence: BridgeMirrorPresence): boolean => {
  const raw: unknown = presence;
  return !isObject(raw) || raw.partial === true || presenceDroppedCount(presence) > 0;
};

const copyMirrorPresence = (presence: BridgeMirrorPresence): BridgeMirrorPresence =>
  JSON.parse(JSON.stringify({ hosts: presence.hosts, participants: presence.participants })) as BridgeMirrorPresence;

const LEGACY_PARTIAL_HOLD_PERIODS = 3;
const LEGACY_PARTIAL_HOLD_MS = BRIDGE_LEASE_MS * LEGACY_PARTIAL_HOLD_PERIODS;
interface LegacyMirrorSnapshot {
  /** The exact complete projection acknowledged by this legacy peer. */
  presence: BridgeMirrorPresence;
  /** First partial omission time per root; kept with the baseline so renewals cannot reset it. */
  firstHeldAtByRoot: Map<string, number>;
}
const copyLegacySnapshot = (presence: BridgeMirrorPresence, firstHeldAtByRoot = new Map<string, number>()): LegacyMirrorSnapshot =>
  ({ presence: copyMirrorPresence(presence), firstHeldAtByRoot: new Map(firstHeldAtByRoot) });

/**
 * Legacy receivers treat every mirror as withdrawal evidence. Hold omitted roots for at most three
 * lease periods from their first partial omission, regardless of later renewals. Three periods
 * (45 s) tolerates short incomplete scans while placing a hard bound on stale authority. A fresh
 * complete scan resets the per-root clock by replacing this snapshot without hold metadata.
 */
const completeLegacyPartial = (presence: BridgeMirrorPresence, previous: LegacyMirrorSnapshot | undefined,
  now: number): LegacyMirrorSnapshot => {
  const hosts = new Map(presence.hosts.filter(({ record }) => isRootAuthorityHost(record) || isNativeNonRootHost(record))
    .map(host => [host.record.id, host]));
  const participants = new Map(presence.participants.filter(isRootAuthorityParticipant).map(participant => [participant.id, participant]));
  const oldHosts = new Map((previous?.presence.hosts ?? []).map(host => [host.record.id, host]));
  const oldParticipants = new Map((previous?.presence.participants ?? []).map(participant => [participant.id, participant]));
  const roots = new Set([...oldHosts.values()].filter(host => isRootAuthorityHost(host.record)).map(host => host.record.id));
  const firstHeldAtByRoot = new Map<string, number>();
  for (const rootId of roots) {
    const oldRootHosts = [...oldHosts.values()].filter(host => host.record.rootId === rootId);
    const oldRootParticipants = [...oldParticipants.values()].filter(participant => participant.rootId === rootId);
    const omittedHosts = oldRootHosts.filter(host => !hosts.has(host.record.id));
    const omittedParticipants = oldRootParticipants.filter(participant => !participants.has(participant.id));
    if (omittedHosts.length === 0 && omittedParticipants.length === 0) continue;
    const firstHeldAt = previous?.firstHeldAtByRoot.get(rootId) ?? now;
    if (now - firstHeldAt >= LEGACY_PARTIAL_HOLD_MS) continue;
    firstHeldAtByRoot.set(rootId, firstHeldAt);
    for (const host of omittedHosts) {
      const expiresAt = now + BRIDGE_LEASE_MS;
      const { observedAt: _observedAt, ...sample } = host;
      hosts.set(host.record.id, { ...sample, record: { ...host.record, expiresAt }, expiresAt });
    }
    for (const participant of omittedParticipants) {
      const owner = hosts.get(participant.ownerHostId);
      const oldOwner = oldHosts.get(participant.ownerHostId);
      const sameOwner = owner && oldOwner && owner.record.startedAt === oldOwner.record.startedAt &&
        owner.record.incarnationToken === oldOwner.record.incarnationToken;
      if (sameOwner) participants.set(participant.id, participant);
    }
  }
  const rootIds = new Set([...hosts.values()].filter(({ record }) => isRootAuthorityHost(record)).map(({ record }) => record.id));
  return { presence: {
    hosts: [...hosts.values()].filter(({ record }) => isRootAuthorityHost(record) ||
      (isNativeNonRootHost(record) && rootIds.has(record.rootId))),
    participants: [...participants.values()].filter(participant => isRootAuthorityParticipant(participant) && rootIds.has(participant.rootId)),
  }, firstHeldAtByRoot };
};

export interface BridgeSkip { id: string; sequence: number; topic: string; bytes: number }

export interface BridgeRead {
  /** Allow-listed events after the cursor, in sequence order. */
  events: MeshEvent[];
  /** Read is retained in the remote worker; neither cursor is advanced. Not delivery evidence. */
  busy?: boolean;
  /** Allow-listed events too large for one frame, passed over (the bridge logs each). */
  skipped?: BridgeSkip[];
  /** The last sequence read (the cursor to resume from). */
  through: number;
  /** Generation-tagged byte offset after the whole page; absent for legacy sequence reads. */
  offset?: number;
}

export interface BridgeHead { through: number; offset?: number }

export interface BridgePublishReceipt { sequence: number; createdAt?: number }

export interface BridgePublish {
  principal?: FabricPrincipal | undefined;
  topic: string;
  kind: string;
  from: MeshIdentity;
  to: string;
  text?: string;
  data: Record<string, unknown> & { bridge: { from: string; id: string; via?: string } };
}

/** One side of the bridge: the local mesh directly, or the remote one through the agent. */
export interface BridgeSide {
  latestSequence(): Promise<number>;
  /** Remote heartbeat read with a non-fatal deadline; a missed probe suspends watchdog notifications only. */
  watchdogHead?(timeoutMs: number): Promise<number>;
  /** Negotiated responsive agent liveness, independent of store/commit progress. */
  watchdogPing?(timeoutMs: number): Promise<{ busy: boolean }>;
  read(after: number): Promise<BridgeRead>;
  /** Install before the first snapshot. Changes are latched during in-flight work.
   * Watch failure is fatal. undefined selects transitional legacy-remote polling only with
   * reported protocolVersion 1; local stores always require watches. Manual step() needs no subscription. */
  subscribeChanges?(changed: BridgeChangeListener, failed: (error: Error) => void, log?: (message: string) => void): (() => void) | undefined | Promise<(() => void) | undefined>;
  /** Reported hello version, required before a remote may use the pre-capability polling path. */
  readonly protocolVersion?: number | undefined;
  /** An open, negotiated traffic lane remains usable despite a retained pending mirror. */
  readonly pendingMirrorTraffic?: boolean;
  /** Optional v1 capability: old peers and sequence-only cursor files remain readable. */
  latestCursor?(): Promise<BridgeHead>;
  tail?(after: number, offset?: number): Promise<BridgeRead>;
  presence(): Promise<BridgePresence>;
  /** Hub-local only: live direct mirrors owned by other links, never re-exported mirrors. */
  relayPresence?(): Promise<Pick<BridgePresence, "hosts" | "participants">>;
  /** Direct origin of a held root on another link, for captured control destinations. */
  relayOrigin?(id: string): string | undefined;
  /** Hub-local only: a structurally attributable projection whose authority is stale; never routing authority. */
  relayStaleOrigin?(id: string): string | undefined;
  /** Publish a bridged event; with `held`, only if this link holds each of those ids at commit. */
  publish(event: BridgePublish, held?: string[]): Promise<{ sequence: number }>;
  /** Internal append receipt with the destination timestamp; older BridgeSide implementations may omit it. */
  publishWithReceipt?(event: BridgePublish, held?: string[]): Promise<BridgePublishReceipt>;
  /** Hub-local only: persist a payload-free successful relay receipt under the sender fence. */
  recordRelay?(event: BridgePublish, held?: string[]): Promise<{ sequence: number }>;
  /** Optional capability: returns a durably committed, ordered prefix (1..256 events). */
  publishBatch?(events: Array<{ event: BridgePublish; held?: string[] }>): Promise<Array<{ sequence: number }>>;
  /** Internal append receipts with destination timestamps; absent on older BridgeSide implementations. */
  publishBatchWithReceipt?(events: Array<{ event: BridgePublish; held?: string[] }>): Promise<BridgePublishReceipt[]>;
  /** Whether this link holds a live mirror answering to the id (the hub side only). */
  holds?(id: string, identity?: MeshIdentity): boolean;
  /** A current canonical host row reserves this recipient outside the link. Negative
   * prefilter only; false says nothing about routing authority or membership absence. */
  excludesRecipient?(id: string): boolean;
  /** Whether this link has a mirror record for the id, even if its lease lapsed (hub only). */
  mirrored?(id: string): boolean;
  /**
   * Replace this side's mirror of the peer's presence. `observedAt` (this side's clock, never a
   * peer's) is when the snapshot was requested; liveness is judged then, not at commit.
   */
  mirror(presence: BridgeMirrorPresence, observedAt?: number): Promise<void | { retained: boolean }>;
  /** Original ids of events the peer bridged into this side after a sequence, one bounded page. */
  bridgedIds(after: number): Promise<BridgedIds>;
  /** End the transport and fail pending calls (a remote side only). */
  close?(error?: Error): void;
  /** End remote stdin cleanly while keeping stdout readable until the peer exits. */
  closeGracefully?(error?: Error): void;
  /** The peer's records this side holds now (the hub side only): the link's current authority. */
  owned?(): Promise<Pick<BridgePresence, "hosts" | "participants">>;
  /** Fence future mirror writes without changing persisted mirrors; stop uses this before leaving. */
  fence?(): Promise<void>;
  /** Explicitly fence writes and delete this link's mirrors for operator/decommission use. */
  withdraw?(): Promise<void>;
}

// Relay-only lease signals are local to the exporting store, not a wire capability.
type BridgeChangeListener = (kind: BridgeChange, relayOnly?: true) => void;

export interface BridgedIds { ids: string[]; through: number; done: boolean }
/** One bridgedIds page holds at most this many ids (about 2 MiB on the wire). */
const BRIDGED_IDS_PAGE = 50_000;

const remoteHostOf = (value: unknown): string | undefined =>
  isObject(value) && typeof value.remoteHost === "string" ? value.remoteHost : undefined;

/** A re-export belongs to its immediate hub link, but routes and ACKs retain its origin. */
const mirrorLinkOf = (value: unknown): string | undefined =>
  remoteHostOf(value) !== undefined && isObject(value) && typeof value.bridgeVia === "string"
    ? value.bridgeVia : remoteHostOf(value);

// Identification is not admission. Presence must carry an identifiable malformed direct
// sample to the receiver's root-wide skip, rather than turn it into omission/withdrawal.
// Keep the unchecked timestamps intact; neither this reader nor a lease may repair them.
const identifiableHostOf = (key: string, value: unknown): FabricHostRecord | undefined => {
  if (!isObject(value) || value.format !== 1 || typeof value.id !== "string") return undefined;
  if (key !== keyFor(HOST_PREFIX, value.id) || typeof value.rootId !== "string" || !isIdentity(value.identity)) return undefined;
  return value as unknown as FabricHostRecord;
};

const finiteHostTimestamps = (record: FabricHostRecord): boolean =>
  Number.isFinite(record.startedAt) && Number.isFinite(record.updatedAt) && Number.isFinite(record.expiresAt);

const PARTICIPANT_KINDS = new Set(["root", "agent", "actor", "provider"]);
const PARTICIPANT_TRANSPORTS = new Set(["auto", "process", "sandbox", "tmux", "screen", "localterm", "herdr", "host", "hosted"]);

const carriesRemoteHost = (value: unknown): value is Record<string, unknown> =>
  isObject(value) && Object.hasOwn(value, "remoteHost") && value.remoteHost !== undefined;

const trustedRelayOf = (value: unknown, bridgeVia?: string): boolean =>
  carriesRemoteHost(value) && typeof value.remoteHost === "string" && value.remoteHost.length > 0 &&
  bridgeVia !== undefined && bridgeVia.length > 0 && value.remoteHost !== bridgeVia && value.bridgeVia === bridgeVia;

function isAdmissibleRecord(kind: "host" | "participant", value: unknown, trustedBridgeVia?: string): boolean {
  if (!isObject(value) || value.format !== 1 || typeof value.id !== "string" || value.id.length === 0) return false;
  // A relayed origin is admissible only when the receiving link's own hub attests the hop.
  if (trustedBridgeVia !== undefined && carriesRemoteHost(value) && !trustedRelayOf(value, trustedBridgeVia)) return false;
  if (kind === "host") {
    return typeof value.rootId === "string" && value.rootId.length > 0 && isIdentity(value.identity) &&
      finiteHostTimestamps(value as unknown as FabricHostRecord);
  }
  // The control protocol governs bridged roots; non-root rows are retained for reservation only.
  const controlProtocolValid = value.controlProtocol === "v1" || value.controlProtocol === "legacy" ||
    (value.kind !== "root" && value.controlProtocol === undefined);
  return typeof value.kind === "string" && PARTICIPANT_KINDS.has(value.kind) &&
    typeof value.rootId === "string" && value.rootId.length > 0 &&
    typeof value.ownerHostId === "string" && value.ownerHostId.length > 0 &&
    typeof value.ownerIdentityId === "string" && value.ownerIdentityId.length > 0 &&
    typeof value.name === "string" && typeof value.status === "string" &&
    typeof value.transport === "string" && PARTICIPANT_TRANSPORTS.has(value.transport) &&
    Array.isArray(value.capabilities) && value.capabilities.every(capability => typeof capability === "string") &&
    typeof value.startedAt === "number" && Number.isFinite(value.startedAt) &&
    typeof value.updatedAt === "number" && Number.isFinite(value.updatedAt) && controlProtocolValid;
}

const hostOf = (key: string, value: unknown, trustedBridgeVia?: string): FabricHostRecord | undefined => {
  const host = identifiableHostOf(key, value);
  return host && isAdmissibleRecord("host", host, trustedBridgeVia) ? host : undefined;
};

const presenceHostOf = (key: string, value: unknown, trustedBridgeVia?: string): FabricHostRecord | undefined =>
  hostOf(key, value, trustedBridgeVia) ?? (!carriesRemoteHost(value) ? identifiableHostOf(key, value) : undefined);

const participantOf = (key: string, value: unknown, trustedBridgeVia?: string): FabricParticipantRecord | undefined => {
  if (!isAdmissibleRecord("participant", value, trustedBridgeVia)) return undefined;
  const participant = value as FabricParticipantRecord;
  if (key !== keyFor(PARTICIPANT_PREFIX, participant.id)) return undefined;
  return participant;
};

/** Reserve ownership, not ancestry. Only a validated native non-root may omit its rootId;
 * malformed claims and other links keep the conservative held-event reservation rules.
 * Liveness is deliberately irrelevant: retained child rows never own their remote parent. */
const reserveBridgeOwnership = (entry: MeshStateEntry, reserved: Set<string>, handoffs: BridgeHandoffScope): void => {
  if (!isObject(entry.value)) return;
  const value = entry.value;
  const host = hostOf(entry.key, value);
  const participant = participantOf(entry.key, value);
  const nativeChild = (host !== undefined && isNativeNonRootHost(host) && entry.updatedBy.id === host.identity.id) ||
    (participant !== undefined && remoteHostOf(participant) === undefined && participant.bridgeVia === undefined &&
      participant.kind !== "root" && isNonRootHostId(participant.ownerHostId, participant.rootId) && participant.id !== participant.rootId &&
      entry.updatedBy.id === participant.ownerIdentityId);
  // Labels are minted per mesh and collide by design; they are never addresses across.
  const fields = ["id", ...(nativeChild ? [] : ["rootId"]), "ownerHostId", "ownerIdentityId", "sessionId", "name"];
  const ids = fields.map(field => value[field]);
  if (isIdentity(value.identity)) ids.push(value.identity.id);
  for (const id of ids) {
    if (typeof id !== "string" || !id) continue;
    // An unparseable record's own id is never waived, as in presence admission.
    if ((!host && !participant && id === value.id) || !handoffs.waived(value, id)) reserved.add(id);
  }
};

/** Fields from participant files that affect mirror admission; heartbeat-only updates do not. */
const participantAuthorityStamp = (files: ReturnType<typeof participantFileSnapshot>): string | undefined => files.keys === undefined
  ? undefined
  : contentDigest({ keys: files.keys, entries: files.entries.map(entry => {
    const participant = participantOf(entry.key, entry.value);
    return participant ? [entry.key, participant.id, participant.rootId, participant.ownerHostId, participant.ownerIdentityId,
      participant.name, participant.sessionId] : [entry.key];
  }) });

/** Fields from lease files that affect collision and incarnation admission, excluding TTL renewals.
 * `relevantIds` undefined (a pass with a handoff row): every lease, as main's in-fence digest consulted
 * every lease once a handoff could be voided, plus each native lease's live/dead judgment at the plan's
 * `judgedAt`. A renewal that keeps a native live moves nothing; one that revives it, or a new native,
 * does (the plan's liveness window covers time passing). */
const hostLeaseAuthorityStamp = (root: string, relevantIds: ReadonlySet<string> | undefined, judgedAt?: number): string =>
  contentDigest([...readHostLeases(root).values()]
    .filter(lease => relevantIds === undefined || relevantIds.has(lease.id) || relevantIds.has(lease.rootId) ||
      relevantIds.has(lease.identityId))
    .map(lease => [lease.id, lease.rootId, lease.identityId, lease.startedAt, lease.incarnationToken,
      lease.bridgeSupersededTokens, lease.bridgeSupersededTokenSeen,
      ...(relevantIds === undefined && judgedAt !== undefined ? [nativeLeaseLive(lease, judgedAt)] : [])])
    .sort((left, right) => String(left[0]).localeCompare(String(right[0]))));

const unrelatedMirrorStateKeys = (view: MeshBatchView, relevantIds: ReadonlySet<string>): ReadonlySet<string> => {
  const ignored = new Set<string>();
  for (const entry of [...view.listAll(HOST_PREFIX), ...view.listAll(PARTICIPANT_PREFIX), ...view.listAll(BRIDGE_HANDOFF_PREFIX)]) {
    const host = hostOf(entry.key, entry.value);
    const participant = participantOf(entry.key, entry.value);
    const handoff = bridgeHandoffOf(entry);
    const relevant = host
      ? [host.id, host.rootId, host.identity.id].some(id => relevantIds.has(id))
      : participant
        ? [participant.id, participant.rootId, participant.ownerHostId, participant.ownerIdentityId].some(id => relevantIds.has(id))
        : handoff ? relevantIds.has(handoff.id) : false;
    if (!relevant) ignored.add(entry.key);
  }
  return ignored;
};

const droppedPresenceOf = (type: BridgeDroppedPresence["type"], value: unknown, protect = true): BridgeDroppedPresence | undefined => {
  if (!isObject(value)) return undefined;
  const identityId = typeof value.identityId === "string" ? value.identityId
    : isObject(value.identity) && typeof value.identity.id === "string" ? value.identity.id : undefined;
  const dropped: BridgeDroppedPresence = {
    type,
    ...(protect ? {} : { protected: false }),
    ...(typeof value.id === "string" ? { id: value.id } : {}),
    ...(typeof value.rootId === "string" ? { rootId: value.rootId } : {}),
    ...(identityId !== undefined ? { identityId } : {}),
    ...(typeof value.ownerHostId === "string" ? { ownerHostId: value.ownerHostId } : {}),
    ...(typeof value.ownerIdentityId === "string" ? { ownerIdentityId: value.ownerIdentityId } : {}),
  };
  return Object.keys(dropped).length > 1 ? dropped : undefined;
};

const uniqueDroppedPresence = (values: readonly unknown[], preserveLocalProtection = false): BridgeDroppedPresence[] => {
  const unique = new Map<string, BridgeDroppedPresence>();
  for (const value of values) {
    if (!isObject(value) || (value.type !== "host" && value.type !== "participant")) continue;
    const dropped = droppedPresenceOf(value.type, value, !(preserveLocalProtection && value.protected === false));
    if (dropped) unique.set(JSON.stringify(dropped), dropped);
  }
  return [...unique.values()];
};

/** A content digest, independent of JSON property order (smarty-dev#5036). */
const contentDigest = (value: unknown): string => createHash("sha256").update(JSON.stringify(value, (_key, item) =>
  isObject(item) ? Object.fromEntries(Object.entries(item).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)) : item,
)).digest("hex");

/** Test seam (fs-r5-bridgecost C): objects of listed SQLite rows the change observer's snapshot digests serialized. */
export const bridgeSnapshotWork = { rowObjectsSerialized: 0 };

/** Whether two JSON.parse results are the same value, member by member and in the same order. */
const sameParsedJson = (left: unknown, right: unknown): boolean => {
  if (left === right) return true;
  if (typeof left !== "object" || typeof right !== "object" || left === null || right === null) return false;
  if (Array.isArray(left)) {
    if (!Array.isArray(right) || left.length !== right.length) return false;
    for (let index = 0; index < left.length; index += 1) if (!sameParsedJson(left[index], right[index])) return false;
    return true;
  }
  if (Array.isArray(right) || Object.getPrototypeOf(left) !== Object.getPrototypeOf(right)) return false;
  const keys = Object.keys(left), others = Object.keys(right);
  if (keys.length !== others.length) return false;
  for (let index = 0; index < keys.length; index += 1) {
    const name = keys[index]!;
    if (name !== others[index] || !sameParsedJson((left as Record<string, unknown>)[name], (right as Record<string, unknown>)[name])) return false;
  }
  return true;
};

/** canonicalJson's cache of finished serializations, by object. */
interface CanonicalMemo { get(value: object): string | undefined; set(value: object, json: string): void }
// An array index orders first, ascending, in any object (Object.fromEntries in contentDigest's replacer).
const arrayIndex = (key: string): boolean => /^(?:0|[1-9]\d*)$/.test(key) && Number(key) < 4294967295;
/**
 * fs-r5-bridgecost: the exact text contentDigest hashes (JSON.stringify with its key-sorting replacer), built
 * once per object: an object `memo` already holds (no toJSON) is not walked again. Same order of toJSON, sort,
 * array-index-first keys, omitted and null members, so the digest of identical content is byte-identical.
 */
const canonicalJson = (value: unknown, memo: CanonicalMemo): string | undefined => {
  const write = (key: string, input: unknown): string | undefined => {
    let item = input;
    if ((typeof item === "object" && item !== null) || typeof item === "function" || typeof item === "bigint") {
      const toJSON = (item as { toJSON?: unknown }).toJSON;
      if (typeof toJSON === "function") item = toJSON.call(item, key);
      else if (typeof item === "object" && item !== null) {
        const known = memo.get(item);
        if (known !== undefined) return known;
      }
    }
    if (item === null) return "null";
    if (typeof item === "string" || typeof item === "number" || typeof item === "boolean") return JSON.stringify(item);
    if (typeof item === "bigint") return JSON.stringify(item); // throws, as JSON.stringify does
    if (typeof item !== "object") return undefined;
    let json: string;
    if (Array.isArray(item)) {
      const parts: string[] = [];
      for (let index = 0; index < item.length; index += 1) parts.push(write(String(index), item[index]) ?? "null");
      json = `[${parts.join(",")}]`;
    } else {
      const entries = Object.entries(item).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
      const indexed = entries.filter(([name]) => arrayIndex(name)).sort(([a], [b]) => Number(a) - Number(b));
      const parts: string[] = [];
      for (const [name, member] of indexed.length > 0 ? [...indexed, ...entries.filter(([name]) => !arrayIndex(name))] : entries) {
        const text = write(name, member);
        if (text !== undefined) parts.push(`${JSON.stringify(name)}:${text}`);
      }
      json = `{${parts.join(",")}}`;
    }
    if (item === input) memo.set(item, json);
    return json;
  };
  return write("", value);
};

// ---------------------------------------------------------------------------------------------
// Handoffs (smarty-dev#9074). A Main moved from the hub to a remote host keeps its session id, so
// its own dead native records on the hub reserve that id and the bridge refuses the moved Main
// forever. A handoff is a hub-side record, written only by the hub's local handoff command
// (bridge-handoff.ts) after it verified the native is dead and retired its records: "native
// identity <id> handed off to link <link>". While it is in force, the ids of that identity (its id,
// session id and name) are not reserved on that one link, so that link may mirror it; every other
// link stays refused, by the handoff itself. A native that answers to the id again, live or not,
// voids it (a live native always wins), and a bridge deletes a void handoff in its next mirror commit.

export const BRIDGE_HANDOFF_PREFIX = "topology/handoffs/";
/** Every state row a held event's ownership check reads (holds(): its records and #reservedNow()). */
const HELD_STATE_PREFIXES = [HOST_PREFIX, PARTICIPANT_PREFIX, BRIDGE_HANDOFF_PREFIX] as const;
/** #mirror: bounded optimistic snapshot/lease-stamp validations before a retryable refusal. */
const MIRROR_PLAN_ATTEMPTS = 3;

// SQLite mirror batches have at most 64 topology operations, 64 outbox rows, and 16 retirements
// (144 total). Each new or changed host row's lease effect stays durable in the same commit; the
// renewals of unchanged rows commit nothing (see #mirror). The file backend retains its
// single-writer batch; both backends apply effects only after releasing snapshot custody.
const MIRROR_STATE_BATCH_SIZE = 64;
const MIRROR_RETIRE_BATCH_SIZE = 16;
/** A mirror plan made before the transaction no longer matches its snapshot: roll back, plan again. */
class MirrorPlanStale extends Error {}
/** #heldFence: pre-check attempts before the full check runs inside the fence. */
const HELD_FENCE_ATTEMPTS = 3;
const HELD_FENCE_STALE = Symbol("held fence stale");
const HOST_LEASE_DIR = "host-leases";
const PARTICIPANT_FILE_DIR = "participants";

export interface BridgeHandoff {
  format: 1;
  /** The handed-off root id (`session:<session id>`), its host and identity id alike. */
  id: string;
  sessionId: string;
  /** The root participant's name when it was handed off, if known. */
  name?: string;
  /** The one bridge link (its remote name) that may present this identity. */
  link: string;
  handedOffAt: number;
  operator: string;
  /** The hub host the handoff command ran on. */
  hub: string;
}

export const bridgeHandoffOf = (entry: Pick<MeshStateEntry, "key" | "value">): BridgeHandoff | undefined => {
  const value = entry.value;
  if (!isObject(value) || value.format !== 1 || typeof value.id !== "string" || !CANONICAL_ID.test(value.id)) return undefined;
  if (entry.key !== keyFor(BRIDGE_HANDOFF_PREFIX, value.id) || value.sessionId !== value.id.slice(ROOT_ID_PREFIX.length)) return undefined;
  if (typeof value.link !== "string" || !validBridgeName(value.link)) return undefined;
  if (typeof value.handedOffAt !== "number" || !Number.isFinite(value.handedOffAt)) return undefined;
  if (typeof value.operator !== "string" || !value.operator || typeof value.hub !== "string") return undefined;
  if (value.name !== undefined && (typeof value.name !== "string" || !value.name)) return undefined;
  return value as unknown as BridgeHandoff;
};

export interface BridgeHandoffScope {
  /** Ids handoffs reserve on this link: those of handoffs to other links, and of void ones. */
  reserved: string[];
  /** Whether a native record's reserved id is waived on this link by a handoff in force. */
  waived(value: unknown, id: string): boolean;
  /** Handoffs a native voided, for removal. */
  voided: MeshStateEntry[];
}

const NO_HANDOFFS: BridgeHandoffScope = { reserved: [], waived: () => false, voided: [] };

/** A lease only a native writes: a mirror's lease carries neither writer census data nor a Main session. */
const nativeLeaseLive = (lease: FabricHostLease, now: number): boolean =>
  (lease.writer !== undefined || lease.session !== undefined) &&
  Math.max(lease.expiresAt, lease.session?.expiresAt ?? -Infinity, lease.reloadUntil ?? -Infinity) >= now;

/** The translated deadline of a sampled lease: its file deadline capped by its own sample's origin.
 * Used on both sides of a renewal comparison, so an inflated disk image is never kept. */
const mirrorLeaseDeadline = (lease: { expiresAt: number; mirror?: FabricMirrorLease }): number => lease.mirror
  ? Math.min(lease.expiresAt, lease.mirror.observedAt + Math.min(BRIDGE_LEASE_MS, lease.mirror.sourceExpiresAt - lease.mirror.sourceObservedAt))
  : lease.expiresAt;

/**
 * Whether a lease-only renewal of an unchanged row (never a row change, first install, recovery, replay
 * or partial pass: the caller decides that) may write nothing, judged on the strict current file.
 * - "expired": the new sample's translated deadline has passed and the file, the same incarnation of the
 *   same link, already reads stale. The write could only produce a lease readers judge stale.
 * - "elide" (only with `elide`): the file is the same incarnation, link, process and history, readers
 *   judge it live, it keeps at least RENEW_MIN_REMAINING_MS, and the new sample would extend its
 *   deadline by less than RENEW_MIN_GAIN_MS without moving any source clock backwards.
 * A skip writes nothing: the older, earlier-expiring sample stays whole. It never makes a lease fresher.
 */
export const renewalSkip = (lease: BridgeLease, onDisk: FabricHostLease | undefined, now: number, elide: boolean,
  extraHistory: readonly BridgeSupersededHistory[] = []): "expired" | "elide" | undefined => {
  const sample = lease.mirror;
  const held = onDisk?.mirror;
  if (!onDisk || !sample || !held || onDisk.writer !== undefined || onDisk.session !== undefined ||
    lease.incarnationToken === undefined || typeof lease.startedAt !== "number" ||
    onDisk.id !== lease.id || onDisk.rootId !== lease.rootId || onDisk.identityId !== lease.identityId ||
    onDisk.startedAt !== lease.startedAt || onDisk.incarnationToken !== lease.incarnationToken ||
    held.remoteHost !== sample.remoteHost) return undefined;
  // Never skip a history repair (#7397), expired or not: the write would merge exactly this. Under the gate,
  // #applyLease also merges the held row's history (`extraHistory`).
  const history = mergeBridgeSupersededHistory([...extraHistory,
    { tokens: lease.bridgeSupersededTokens, seen: lease.bridgeSupersededTokenSeen }, { seen: lease.historySeenFloor },
    { tokens: onDisk.bridgeSupersededTokens, seen: onDisk.bridgeSupersededTokenSeen }]);
  if (JSON.stringify(history.tokens) !== JSON.stringify(bridgeSupersededTokensOf(onDisk.bridgeSupersededTokens)) ||
    JSON.stringify(history.seen) !== JSON.stringify(bridgeSupersededSeenOf(onDisk.bridgeSupersededTokenSeen))) return undefined;
  const diskStatus = mirroredOwnerRoutingStatus({ remoteHost: held.remoteHost, expiresAt: onDisk.expiresAt, mirror: held }, now);
  const next = mirrorLeaseDeadline(lease);
  if (next <= now) return diskStatus === "live" ? undefined : "expired";
  if (!elide || diskStatus !== "live") return undefined;
  const prior = mirrorLeaseDeadline(onDisk);
  if (onDisk.expiresAt !== prior || prior - now < RENEW_MIN_REMAINING_MS || next < prior || next - prior >= RENEW_MIN_GAIN_MS) return undefined;
  if (sample.observedAt < held.observedAt || sample.sourceObservedAt < held.sourceObservedAt ||
    sample.sourceUpdatedAt < held.sourceUpdatedAt || sample.sourceExpiresAt < held.sourceExpiresAt ||
    lease.updatedAt < onDisk.updatedAt || JSON.stringify(sample.bridgeProcess) !== JSON.stringify(held.bridgeProcess)) return undefined;
  return "elide";
};

/** Each lease file's translated deadline, by host id: the ordering input of byDiskDeadline. One directory
 * scan, so callers read it outside any state transaction (whose prepare must not do I/O). */
const diskLeaseDeadlines = (root: string): ReadonlyMap<string, number> =>
  new Map([...readHostLeases(root)].map(([id, lease]) => [id, mirrorLeaseDeadline(lease)]));

/** Urgent first: missing files, then the earliest translated deadline on disk. Order only, never a skip:
 * deadlines read a little earlier than the effects run order them as well. */
const byDiskDeadline = (deadlines: ReadonlyMap<string, number>, renewals: readonly BridgeLease[]): BridgeLease[] =>
  renewals.length < 2 ? [...renewals] : renewals.map(lease => ({ lease, at: deadlines.get(lease.id) ?? Number.NEGATIVE_INFINITY }))
    .sort((a, b) => a.at - b.at).map(({ lease }) => lease);

/** What one mirror pass did with its lease effects. `retained`: a lease was elided (see renewalSkip). */
export interface BridgeMirrorOutcome { retained: boolean; renewed: number; elided: number; skippedExpired: number }
/** `retain`: elision is allowed only when the caller will recheck (RETAINED_RECHECK_MS).
 * `report`: resolve with the pass's BridgeMirrorOutcome instead of undefined. */
export interface BridgeMirrorOptions { retain?: boolean; report?: boolean }

/** The open clock interval in which no native lease's live/dead judgment can change. */
interface LeaseLivenessWindow { after: number; through: number }
const leaseLivenessWindow = (leases: ReadonlyMap<string, FabricHostLease>, at: number): LeaseLivenessWindow => {
  let after = Number.NEGATIVE_INFINITY, through = Number.POSITIVE_INFINITY;
  for (const lease of leases.values()) {
    if (lease.writer === undefined && lease.session === undefined) continue;
    const deadline = Math.max(lease.expiresAt, lease.session?.expiresAt ?? Number.NEGATIVE_INFINITY,
      lease.reloadUntil ?? Number.NEGATIVE_INFINITY);
    if (deadline < at) after = Math.max(after, deadline);
    else if (deadline >= at) through = Math.min(through, deadline);
  }
  return { after, through };
};
/** A handoff-sensitive mirror may commit only while its prepared liveness judgments still hold. */
const leaseLivenessUnchanged = (window: LeaseLivenessWindow | undefined, now: number): boolean =>
  !!window && now > window.after && now <= window.through;

/**
 * The handoffs as `peer`'s link sees them. A handoff is void when any native record (host or
 * participant, state or file, live or not) or a live native lease answers to its id: the handoff
 * command retired the dead native's records, so one there now is a native that came back.
 */
export const bridgeHandoffScope = (
  handoffEntries: readonly MeshStateEntry[],
  hostEntries: readonly MeshStateEntry[],
  participantEntries: readonly MeshStateEntry[],
  leases: () => ReadonlyMap<string, FabricHostLease>,
  now: number,
  peer: string,
): BridgeHandoffScope => {
  if (handoffEntries.length === 0) return NO_HANDOFFS;
  const answering = new Set<string>();
  for (const entry of [...hostEntries, ...participantEntries]) {
    if (!isObject(entry.value) || remoteHostOf(entry.value) !== undefined) continue;
    const value = entry.value;
    const ids = [value.id];
    if (entry.key.startsWith(HOST_PREFIX)) ids.push(value.rootId, isObject(value.identity) ? value.identity.id : undefined);
    for (const id of ids) if (typeof id === "string") answering.add(id);
  }
  for (const lease of leases().values()) {
    if (nativeLeaseLive(lease, now)) answering.add(lease.id).add(lease.rootId).add(lease.identityId);
  }
  const reserved: string[] = [];
  const voided: MeshStateEntry[] = [];
  const held = new Map<string, Set<string>>();
  for (const entry of handoffEntries) {
    const handoff = bridgeHandoffOf(entry);
    // A malformed handoff grants nothing and reserves its id, like any malformed record.
    if (!handoff) {
      if (isObject(entry.value) && typeof entry.value.id === "string") reserved.push(entry.value.id);
      continue;
    }
    const ids = [handoff.id, handoff.sessionId, ...(handoff.name ? [handoff.name] : [])];
    const isVoid = answering.has(handoff.id);
    if (isVoid) voided.push(entry);
    if (isVoid || handoff.link !== peer) reserved.push(...ids);
    else held.set(handoff.id, new Set(ids));
  }
  if (held.size === 0) return { reserved, waived: () => false, voided };
  return {
    reserved,
    voided,
    // Only the identity's own native records (its leftover agents and actors), and only its own ids.
    waived: (value, id) => {
      if (!isObject(value) || remoteHostOf(value) !== undefined) return false;
      const owners = [value.id, value.rootId, value.ownerHostId, value.ownerIdentityId, isObject(value.identity) ? value.identity.id : undefined];
      return owners.some((owner) => typeof owner === "string" && held.get(owner)?.has(id) === true);
    },
  };
};

/** Host lease fields that change on every renewal; participant updatedAt is source activity.
 * subscribeChanges' livenessChanged compares exactly these two fields: a field added here
 * must be compared there too, or its changes would stop emitting `lease`/`presence`. */
const settled = (value: Record<string, unknown>): string =>
  contentDigest({ ...value, updatedAt: undefined, expiresAt: undefined });

/** Only duplicate participant scans ignore quiet activity; identity/routing fields still conflict. */
const participantCopyDigest = (value: FabricParticipantRecord): string =>
  contentDigest({ ...value, updatedAt: undefined, expiresAt: undefined,
    turns: undefined, toolCalls: undefined, usage: undefined, currentTool: undefined });

/** A root-copy status difference is safe to resolve only under its unique live native owner lease. */
const ownerLeaseAuthorizesRootCopy = (participant: FabricParticipantRecord, owner: FabricHostRecord,
  leases: ReadonlyMap<string, FabricHostLease>, now: number): boolean => {
  const lease = leases.get(owner.id);
  const session = lease?.session;
  if (owner.remoteHost !== undefined || participant.kind !== "root" || participant.ownerHostId !== owner.id ||
    participant.rootId !== owner.rootId || participant.ownerIdentityId !== owner.identity.id ||
    participant.ownerIncarnation === undefined || participant.ownerIncarnation !== owner.incarnationToken ||
    (owner.identity.sessionId !== undefined && owner.identity.sessionId !== participant.sessionId) ||
    !participant.sessionId || !lease || lease.id !== owner.id || lease.rootId !== owner.rootId ||
    lease.identityId !== owner.identity.id || lease.incarnationToken !== owner.incarnationToken ||
    !session || session.id !== participant.sessionId || session.startedAt !== participant.startedAt ||
    !(lease.updatedAt <= now) || !(session.updatedAt <= now) || !(lease.expiresAt > now) ||
    !(session.expiresAt > now) || !(owner.expiresAt > now)) return false;
  // Any other fresh lease for this root makes the owner claim ambiguous, regardless of identity.
  // Exclude this lease: its freshness is checked explicitly above, so this guard measures only competitors.
  const claimants = [...leases.values()].filter(candidate => candidate.id !== lease.id &&
    candidate.rootId === owner.rootId && candidate.expiresAt > now);
  return claimants.length === 0;
};

/**
 * A bridge side over a mesh store on this host. `peer` names the other side: it is the
 * `remoteHost` mark on mirrored records and the `bridge.from` of events it bridges in.
 */
interface BridgeLease { id: string; rootId: string; identityId: string; updatedAt: number; expiresAt: number; startedAt?: number; incarnationToken?: string; bridgeSupersededTokens?: string[]; bridgeSupersededTokenSeen?: Record<string, number>; historySeenFloor?: Record<string, number>; mirror?: FabricMirrorLease; mirrorLease?: 1 }
/**
 * A removed mirror's lease identity, as its lease file carries it (root, identity, start and token).
 * A row without root, identity and incarnation (an older release's) proves no owner: it removes nothing.
 */
interface BridgeUnlease { key: string; id: string; version?: number; rootId?: string; identityId?: string; startedAt?: number; incarnationToken?: string }

const incarnationOf = (record: { startedAt?: unknown; incarnationToken?: unknown }): { startedAt?: number; incarnationToken?: string } => ({
  ...(typeof record.startedAt === "number" && Number.isFinite(record.startedAt) ? { startedAt: record.startedAt } : {}),
  ...(typeof record.incarnationToken === "string" && record.incarnationToken.length > 0 ? { incarnationToken: record.incarnationToken } : {}),
});

const BRIDGE_SUPERSEDED_TOKEN_LIMIT = 16;
const bridgeSupersededTokensOf = (value: unknown): string[] => {
  if (!Array.isArray(value)) return [];
  return [...new Set(value.filter((token): token is string => typeof token === "string" && token.length > 0))]
    .slice(-BRIDGE_SUPERSEDED_TOKEN_LIMIT);
};
type BridgeSupersededHistory = { tokens?: unknown; seen?: unknown };
const bridgeSupersededSeenOf = (value: unknown): Record<string, number> => {
  if (!isObject(value)) return {};
  const seen: Record<string, number> = Object.create(null);
  for (const [token, sequence] of Object.entries(value)) {
    if (token.length > 0 && Number.isSafeInteger(sequence) && (sequence as number) >= 0) seen[token] = sequence as number;
  }
  return seen;
};
const mergeBridgeSupersededHistory = (
  sources: readonly BridgeSupersededHistory[], additions: readonly string[] = [],
): { tokens: string[]; seen: Record<string, number>; firstSeen: Record<string, number> } => {
  const order: string[] = [];
  const sequences = new Map<string, number>();
  const origins = new Map<string, { source: number; index: number }>();
  for (const [sourceIndex, source] of sources.entries()) {
    for (const [token, sequence] of Object.entries(bridgeSupersededSeenOf(source.seen))) {
      sequences.set(token, Math.min(sequences.get(token) ?? Infinity, sequence));
    }
    for (const [index, token] of bridgeSupersededTokensOf(source.tokens).entries()) {
      if (!origins.has(token)) { order.push(token); origins.set(token, { source: sourceIndex, index }); }
    }
  }
  let next = -1;
  for (const sequence of sequences.values()) next = Math.max(next, sequence);
  next += 1;
  for (const token of additions) if (token && !order.includes(token)) {
    origins.set(token, { source: -1, index: order.length });
    order.push(token);
    sequences.set(token, next++);
  }
  // Missing ordinals are legacy evidence: preserve each chain's order and place secondary
  // chains before the primary chain when relative age is unknowable, so eviction favors authority.
  const sorted = order.map(token => ({ token, origin: origins.get(token)!, sequence: sequences.get(token) }))
    .sort((a, b) => a.sequence === undefined ? (b.sequence === undefined
      ? b.origin.source - a.origin.source || a.origin.index - b.origin.index
      : -1) : b.sequence === undefined ? 1
      : a.sequence - b.sequence || b.origin.source - a.origin.source || a.origin.index - b.origin.index);
  const retained = sorted.slice(-BRIDGE_SUPERSEDED_TOKEN_LIMIT);
  return { tokens: retained.map(item => item.token),
    seen: Object.fromEntries(retained.flatMap(item => item.sequence === undefined ? [] : [[item.token, item.sequence]])),
    firstSeen: Object.fromEntries(sequences) };
};

/** Refuse only a token proven superseded by this mesh's persisted local history. */
const olderBridgeIncarnation = (
  incoming: { startedAt?: unknown; incarnationToken?: unknown },
  supersededTokens: readonly string[],
): boolean => {
  const token = incarnationOf(incoming).incarnationToken;
  return token !== undefined && supersededTokens.includes(token);
};

/** Same-token metadata may change, but never lowers that owner's known finite age fence. */
const bridgeIncarnationWithFloor = (
  incoming: { startedAt?: unknown; incarnationToken?: unknown },
  authorities: readonly { startedAt?: number; incarnationToken?: string }[],
): { startedAt?: number; incarnationToken?: string } => {
  const next = incarnationOf(incoming);
  if (next.incarnationToken === undefined) return next;
  for (const held of authorities) {
    if (held.incarnationToken === next.incarnationToken && held.startedAt !== undefined && Number.isFinite(held.startedAt) &&
      (next.startedAt === undefined || held.startedAt > next.startedAt)) next.startedAt = held.startedAt;
  }
  return next;
};

export class StoreBridgeSide implements BridgeSide {
  // The mirror's host-lease writes and removals run after its state commit, from rows recorded in
  // that commit (smarty-dev#6477 R11): a crash in between leaves them for the next pass, which
  // replays them on its own snapshot (CommitOutboxPlan.replay) before it stages anything.
  readonly #outbox: CommitOutbox;
  #recovered = false;
  // Active only during one mirror commit attempt, including recovery and afterCommit retries.
  #skippedRoots: ReadonlySet<string> | undefined;
  /** The exact effect payloads this pass staged as non-durable lease-only renewals of unchanged rows.
   * Only these may be skipped (renewalSkip): a durable row's replay or a row change never is. */
  #renewalOnly: ReadonlySet<object> | undefined;
  /** This pass may elide low-gain renewals: its caller asked for it and will recheck (RETAINED_RECHECK_MS). */
  #elide = false;
  #outcome: BridgeMirrorOutcome = { retained: false, renewed: 0, elided: 0, skippedExpired: 0 };
  /** Elapsed-time yield between lease effects, after each gate is released (never inside one). */
  readonly #effectTurns = createTurnBudget();
  /** The last elided (or distinct expired-skipped) renewal per host id, until a write, removal or
   * reconcile (#pruneElidedSamples) of that lease (see #asElided). */
  readonly #elidedSamples = new Map<string, BridgeLease>();
  #leaseProcess: Promise<BridgeLeaseProcess | undefined> | undefined;
  readonly #reportedUnreadable = new Set<string>();
  #recoveryReader: RecoveryReader | undefined;
  /** Visible-position costs and actual native work for the last attempted recovery page, including failure. */
  recoveryReadCost: RecoveryReadCost | undefined;

  constructor(
    readonly store: MeshStore,
    readonly peer: string,
    readonly now: () => number = Date.now,
    /** CLI link/agent processes opt in; reference/manual adapters keep their existing lease shape. */
    readonly monitorLease = false,
    /** Yield an event-loop turn by elapsed time (TURN_BUDGET_MS) between lease effects and between a
     * custody sweep's gate acquisitions, so a slow pass cannot starve the process's other lanes. On by
     * default in the long-running CLI link and agent processes (monitorLease); in-process adapters and
     * tests keep run-to-completion passes. */
    readonly yieldTurns = monitorLease,
  ) {
    if (!validBridgeName(peer)) throw new Error(`Invalid bridge peer name: ${peer}`);
    assertBridgeStateBackend(store.root, store.stateBackend);
    markSqliteBridgeProcess();
    // A skipped root's effects are deferred, not successful no-ops: CommitOutbox catches the
    // throw and retains the row for a later legitimate renewal/removal (or its superseding effect).
    const retainSkipped = (rootId?: string): void => {
      if (rootId && this.#skippedRoots?.has(rootId)) throw new Error("Skipped root lease effect deferred");
    };
    this.#outbox = new CommitOutbox(store, `bridge/${peer}`, this.#identity(), {
      lease: (lease: BridgeLease, _view, replay) => { retainSkipped(lease.rootId); this.#applyLease(lease, replay); },
      // A removal (live or replayed) unlinks only the removed mirror's own lease: a replacement
      // owner that wrote its file lease before its state record keeps it (L2b owner review, P2).
      unlease: (gone: BridgeUnlease) => {
        retainSkipped(gone.rootId);
        if (this.store.get(gone.key, { fresh: true }) || typeof gone.rootId !== "string" || typeof gone.identityId !== "string" ||
          typeof gone.startedAt !== "number") return;
        const onDisk = readHostLeaseCurrent(this.store.root, gone.id);
        if (!onDisk || onDisk.rootId !== gone.rootId || onDisk.identityId !== gone.identityId ||
            onDisk.incarnationToken !== gone.incarnationToken || (onDisk.startedAt !== undefined && onDisk.startedAt !== gone.startedAt)) return;
        // Recheck the current owner/version immediately before exact-version removal. The target
        // host gate remains held, so native claim/renew and another mirror cannot cross this fence.
        if (this.store.get(gone.key, { fresh: true })) return;
        removeHostLeaseIf(this.store.root, gone.id, lease => sameHostLeaseVersion(lease, onDisk));
        this.#elidedSamples.delete(gone.id);
      },
    }, {
      withEffectCustody: async (kind, payload, operation) => {
        const id = isObject(payload) && typeof payload.id === "string" ? payload.id : undefined;
        if (!id) return operation();
        try {
          // A skipped renewal writes nothing, so it needs no gate: decided on the strict current file.
          if (kind === "lease" && this.#skipRenewal(payload as unknown as BridgeLease)) return;
          await withHostLeaseFileCustody(this.store, hostLeasePath(this.store.root, id), operation);
        } finally {
          // A slow disk makes each effect seconds of synchronous work in total; let the agent's other
          // lanes (the read-only lease sample above all) run between effects. The gate is released here.
          if (this.yieldTurns) await this.#effectTurns.yield();
        }
      },
    });
  }

  /** A staged lease-only renewal this pass may skip without its gate (renewalSkip); counts the outcome. */
  #skipRenewal(staged: BridgeLease): boolean {
    if (!this.#renewalOnly?.has(staged) || this.#skippedRoots?.has(staged.rootId)) return false;
    const lease = this.#asElided(staged);
    const onDisk = readHostLeaseCurrent(this.store.root, lease.id);
    const skip = renewalSkip(lease, onDisk, this.now(), this.#elide);
    if (skip === "elide") {
      this.#outcome.elided += 1;
      if (lease.mirror) this.#elidedSamples.set(lease.id, lease);
    } else if (skip === "expired") {
      this.#outcome.skippedExpired += 1;
      this.#rememberExpired(lease, onDisk);
    }
    return skip !== undefined;
  }

  /** A distinct sample skipped as expired was never written either: remember it, as an elided one, so a later
   * duplicate of its source clocks keeps its observation (and so its deadline) instead of being anchored anew,
   * as the base revision would have kept it had it written the sample. A duplicate of the file's own clocks
   * needs none: the file already holds that sample's earlier observation. */
  #rememberExpired(lease: BridgeLease, onDisk: FabricHostLease | undefined): void {
    const sample = lease.mirror;
    const held = onDisk?.mirror;
    if (!sample || !held || (held.sourceObservedAt === sample.sourceObservedAt && held.sourceUpdatedAt === sample.sourceUpdatedAt &&
      held.sourceExpiresAt === sample.sourceExpiresAt)) return;
    this.#elidedSamples.set(lease.id, lease);
  }

  /** The base revision wrote every renewal, so a later sample with the same source clocks (a replay) found
   * that sample on disk and kept its earlier observation and deadline. An elided renewal is not on disk:
   * judge such a duplicate as the elided sample, never as a newly observed one. */
  #asElided(lease: BridgeLease): BridgeLease {
    const elided = this.#elidedSamples.get(lease.id);
    const prior = elided?.mirror;
    const sample = lease.mirror;
    if (!elided || !prior || !sample || elided.incarnationToken !== lease.incarnationToken || elided.startedAt !== lease.startedAt ||
      prior.remoteHost !== sample.remoteHost || prior.sourceObservedAt !== sample.sourceObservedAt ||
      prior.sourceUpdatedAt !== sample.sourceUpdatedAt || prior.sourceExpiresAt !== sample.sourceExpiresAt ||
      prior.observedAt >= sample.observedAt) return lease;
    return { ...lease, expiresAt: Math.min(lease.expiresAt, elided.expiresAt), mirror: { ...sample, observedAt: prior.observedAt } };
  }

  // Each mirror put supplies its checked owner identity; this default is unused for deletes.
  #identity(): MeshIdentity {
    return { id: `bridge:${this.peer}`, name: this.peer, kind: "main" };
  }

  async latestSequence(): Promise<number> {
    return this.store.latestSequence();
  }

  // A page fits one transport frame (security review F4): it ends before the event that would
  // pass the byte budget, and `through` stays at the last event it covers. One event that alone
  // passes the budget is skipped with evidence, never a stall of the cursor.
  async read(after: number, pageBytes = BRIDGE_PAGE_BYTES): Promise<BridgeRead> {
    return this.#page(await this.store.readAsync({ after, limit: this.store.maxReadEvents }), after, pageBytes);
  }

  async latestCursor(): Promise<BridgeHead> {
    const head = this.store.latestCursor();
    // An unreadable last complete line is not a sequence/offset anchor. Keep sequence
    // reconciliation until a publisher leaves a readable boundary, rather than skipping work.
    return head.last ? { through: head.last.sequence, offset: head.cursor } : { through: this.store.latestSequence() };
  }

  async tail(after: number, offset?: number, pageBytes = BRIDGE_PAGE_BYTES): Promise<BridgeRead> {
    if (offset !== undefined) {
      const page = this.store.tail(offset, this.store.maxReadEvents);
      // Compaction renames the live log before updating its separate generation file.
      // Even a matching generation/offset can therefore hide unread archived events.
      // Check before filtering topics or advancing through; a reserved sequence hole
      // is harmless unless the store actually holds an event inside the gap.
      const first = page.events.find(event => event.sequence > after);
      const gap = first !== undefined && first.sequence > after + 1 &&
        ((await this.store.nextEventAfterAsync(after))?.sequence ?? Infinity) < first.sequence;
      if (!gap && meshCursorGeneration(page.nextOffset) === meshCursorGeneration(offset) && page.nextOffset >= offset) {
        return this.#page(page.events, after, pageBytes, { start: offset, cursors: page.cursors ?? [], end: page.nextOffset });
      }
      // A generation change, truncation or unread gap reconciles from the unchanged
      // sequence boundary via the archive; a raw tail reset alone would lose older work.
    }
    // Capture the committed boundary BEFORE the sequence read. Never adopt a later head
    // after an empty read: an append between those observations would be skipped forever.
    const head = await this.latestCursor();
    if (head.offset !== undefined && after >= head.through) return { events: [], through: after, offset: head.offset };
    const page = await this.read(after, pageBytes);
    return { ...page, ...(head.offset !== undefined && page.through >= head.through ? { offset: head.offset } : {}) };
  }

  #page(
    page: MeshEvent[], after: number, pageBytes: number,
    offsets?: { start: number; cursors: number[]; end: number },
  ): BridgeRead {
    const events: MeshEvent[] = [];
    const skipped: BridgeSkip[] = [];
    let bytes = 0;
    let through = after;
    let offset = offsets?.start;
    let complete = true;
    for (const [index, event] of page.entries()) {
      if (event.sequence > after && isBridgedTopic(event) && !isRelayReceipt(event) &&
          !(event.verification === "bridge" && event.topic === "fabric.control.command" && !isObject(event.data)) && (!hasBridgeField(event) ||
          (event.verification === "bridge" && (event.topic === "fabric.control.command" || event.topic === "fabric.control.ack") &&
            bridgeStampOf(event)?.from !== this.peer && !hasHubHop(event)))) {
        const size = Buffer.byteLength(JSON.stringify(event), "utf8");
        if (size > pageBytes) {
          skipped.push({ id: event.id, sequence: event.sequence, topic: event.topic, bytes: size });
        } else {
          if (bytes + size > pageBytes) { complete = false; break; }
          bytes += size;
          events.push(event);
        }
      }
      through = Math.max(through, event.sequence);
      if (offsets) offset = offsets.cursors[index] ?? offset;
    }
    if (offsets && complete) offset = offsets.end;
    return { events, through, ...(offset !== undefined ? { offset } : {}), ...(skipped.length ? { skipped } : {}) };
  }

  async presence(): Promise<BridgePresence> {
    return this.#presenceSnapshot();
  }

  #directRelayHost(entry: MeshStateEntry): FabricHostRecord | undefined {
    const origin = remoteHostOf(entry.value);
    if (origin === undefined || origin === this.peer) return undefined;
    const host = hostOf(entry.key, entry.value);
    return host && host.bridgeVia === undefined && CANONICAL_ID.test(host.id) &&
      host.rootId === host.id && host.identity.id === host.id && entry.updatedBy.id === host.identity.id &&
      !participantFilePresent(this.store.root, keyFor(PARTICIPANT_PREFIX, host.id)) ? host : undefined;
  }

  #relayProjection(id: string): FabricHostRecord | undefined {
    const entry = this.store.get(keyFor(HOST_PREFIX, id), { fresh: true });
    const host = entry && this.#directRelayHost(entry);
    return host?.id === id ? host : undefined;
  }

  relayOrigin(id: string): string | undefined {
    const host = this.#relayProjection(id);
    return host && hostLeaseExpiry(readHostLeases(this.store.root), host) > this.now() ? host.remoteHost : undefined;
  }

  relayStaleOrigin(id: string): string | undefined {
    const host = this.#relayProjection(id);
    return host && hostLeaseExpiry(readHostLeases(this.store.root), host) <= this.now() ? host.remoteHost : undefined;
  }

  async relayPresence(): Promise<Pick<BridgePresence, "hosts" | "participants">> {
    const hosts: BridgeHost[] = [];
    const leases = readHostLeases(this.store.root);
    for (const entry of this.store.listAll(HOST_PREFIX, { fresh: true })) {
      const host = this.#directRelayHost(entry);
      if (!host) continue;
      const liveness = hostLiveness(leases, host);
      const observedAt = this.now();
      if (liveness.expiresAt > observedAt) hosts.push({ record: { ...host, ...liveness }, expiresAt: liveness.expiresAt, observedAt });
    }
    const owners = new Map(hosts.map(host => [host.record.id, host.record]));
    const participants = this.store.listAll(PARTICIPANT_PREFIX, { fresh: true }).flatMap(entry => {
      const participant = participantOf(entry.key, entry.value);
      const owner = participant && owners.get(participant.ownerHostId);
      return participant && owner && participant.kind === "root" && participant.remoteHost === owner.remoteHost &&
        participant.bridgeVia === undefined && participant.id === owner.id && participant.rootId === owner.rootId &&
        participant.ownerIdentityId === owner.identity.id && entry.updatedBy.id === owner.identity.id ? [participant] : [];
    });
    return { hosts, participants };
  }

  #presenceSnapshot(): BridgePresence {
    return this.#presence(this.store.listAll(HOST_PREFIX, { fresh: true }), this.#participantEntries(),
      this.store.listAll(BRIDGE_HANDOFF_PREFIX, { fresh: true }));
  }

  subscribeChanges(changed: BridgeChangeListener, failed: (error: Error) => void, log?: (message: string) => void): () => void {
    let active = true;
    let queued = false;
    let retryTimer: ReturnType<typeof setTimeout> | undefined;
    let burst: ReturnType<typeof setTimeout> | undefined;
    let eventBurst: ReturnType<typeof setImmediate> | undefined;
    let scanNext = false;
    let retryMs = LOCK_RETRY_MIN_MS;
    const deferredCapture = new BridgeRepeatWarning(line => log?.(line), () => Date.now());
    let awaitingCaptureRecovery = false;
    let captureQuietTimer: ReturnType<typeof setTimeout> | undefined;
    let baseline: ReturnType<typeof snapshot> | undefined;
    let baselineRevision: string | undefined;
    let baselineFiles: ReturnType<typeof files> | undefined;
    // File snapshots are private, copy-on-write parses: reuse their read-only entries.
    // Other backends use detached prefix reads, reused only within one snapshot, except SQLite rows (below).
    // Cache file content by object, never by version: legacy writers can reuse revision labels.
    const fileState = this.store.stateBackend === "file";
    const digests = new WeakMap<object, string>();
    const fingerprint = (value: object): string => {
      let digest = digests.get(value);
      if (digest === undefined) { digest = contentDigest(value); digests.set(value, digest); }
      return digest;
    };
    // fs-r5-bridgecost (C): a SQLite listAll parses fresh objects, so every snapshot serialized and hashed the
    // whole fleet again (two digests over it, and settled() per mirrored host). A listed row that is equal to the
    // one this observer already holds (same version and updatedAt, and the same parsed value and writer, compared
    // member by member in order) is that row: reuse the held entry, and with it the serializations of its objects
    // (read-only, as the file backend's shared entries already are). Content is compared, not trusted from the
    // version: a writer outside the storage transition can rewrite a row in place. The comparison allocates and
    // hashes nothing. The digests are unchanged: the same canonical text is hashed, whatever built it.
    const rows = new Map<string, MeshStateEntry>();
    const rowObjects = new WeakSet<object>();
    const rowJson = new WeakMap<object, string>();
    const rowSettled = new WeakMap<object, string>();
    const markRow = (value: unknown): void => {
      if (typeof value !== "object" || value === null || rowObjects.has(value)) return;
      rowObjects.add(value);
      for (const member of Array.isArray(value) ? value : Object.values(value)) markRow(member);
    };
    const readRows = (prefix: string, seen: Set<string>): readonly MeshStateEntry[] => {
      if (fileState) return this.store.listAllShared(prefix, { fresh: true });
      return this.store.listAll(prefix, { fresh: true }).map(entry => {
        seen.add(entry.key);
        const held = rows.get(entry.key);
        if (held && held.version === entry.version && held.updatedAt === entry.updatedAt &&
          sameParsedJson(held.value, entry.value) && sameParsedJson(held.updatedBy, entry.updatedBy)) return held;
        rows.set(entry.key, entry);
        markRow(entry.value);
        markRow(entry.updatedBy);
        return entry;
      });
    };
    // settled() of a listed row's value, once per held row.
    const settledRow = (value: Record<string, unknown>): string => {
      if (!rowObjects.has(value)) return settled(value);
      let digest = rowSettled.get(value);
      if (digest === undefined) { digest = settled(value); rowSettled.set(value, digest); }
      return digest;
    };
    const snapshotDigest = (value: unknown, built: WeakMap<object, string>): string =>
      createHash("sha256").update(canonicalJson(value, {
        get: item => built.get(item) ?? rowJson.get(item),
        set: (item, json) => {
          built.set(item, json);
          if (!rowObjects.has(item)) return;
          rowJson.set(item, json);
          bridgeSnapshotWork.rowObjectsSerialized += 1;
        },
      })!).digest("hex");
    const relayReceipts = (candidates: readonly FabricHostRecord[], leases: ReadonlyMap<string, FabricHostLease>) => {
      const now = this.now();
      const receipts = new Map<string, { sourceUpdatedAt: number; sourceExpiresAt: number; live: boolean }>();
      for (const host of candidates) {
        const mirror = hostMirrorLease(leases, host);
        if (!mirror) continue;
        // Identity and incarnation are matched to the host; changes to that row wake
        // presence separately. Keep even lapsed samples for comparison: a relay flush
        // re-samples its own peer, moving observation and translated expiry without
        // changing the source lease. Counting those moves would wake the other link again.
        receipts.set(host.id, { sourceUpdatedAt: mirror.sourceUpdatedAt, sourceExpiresAt: mirror.sourceExpiresAt,
          live: mirroredLeaseStatus(mirror.remoteHost, mirror, now) === "live" && hostLeaseExpiry(leases, host) > now });
      }
      return receipts;
    };
    const snapshot = (capturedLeases?: Map<string, FabricHostLease>) => {
      const leases = capturedLeases ?? readHostLeases(this.store.root);
      const seen = new Set<string>();
      const hostEntries = readRows(HOST_PREFIX, seen);
      const participantEntries = readRows(PARTICIPANT_PREFIX, seen);
      // Include held projection existence/content, so an external prune/lease removal repairs
      // without waiting for traffic. Exclude our renewal fields: our own mirror writes then
      // cause at most one settling pass, never a self-sustaining lease-write feedback loop.
      const mirrored = [...hostEntries, ...participantEntries]
        .filter(entry => mirrorLinkOf(entry.value) === this.peer)
        .map(entry => {
          const host = hostOf(entry.key, entry.value);
          const lease = host && leases.get(host.id);
          return { key: entry.key, value: isObject(entry.value) && entry.key.startsWith(HOST_PREFIX) ? settledRow(entry.value)
            : fileState && isObject(entry.value) ? fingerprint(entry.value) : entry.value,
            updatedBy: entry.updatedBy,
            ...(host ? { lease: lease ? { id: lease.id, rootId: lease.rootId, identityId: lease.identityId,
              startedAt: lease.startedAt, incarnationToken: lease.incarnationToken } : null } : {}) };
        }).sort((a, b) => a.key.localeCompare(b.key));
      const participantFiles = readParticipantFiles(this.store.root, { maxAgeMs: 0 });
      const native = this.#presence(hostEntries,
        [...participantEntries, ...participantFiles],
        readRows(BRIDGE_HANDOFF_PREFIX, seen), leases);
      if (!fileState) for (const key of rows.keys()) if (!seen.has(key)) rows.delete(key);
      // Other links' mirror additions/removals must wake the hub's exporting links.
      const relays = [...hostEntries, ...participantEntries]
        .filter(entry => remoteHostOf(entry.value) !== undefined && mirrorLinkOf(entry.value) !== this.peer)
        .map(entry => ({ key: entry.key, value: entry.key.startsWith(HOST_PREFIX) && isObject(entry.value)
          ? settledRow(entry.value) : fileState && isObject(entry.value) ? fingerprint(entry.value) : entry.value, updatedBy: entry.updatedBy }));
      const projection = fileState ? { ...native, participants: native.participants.map(fingerprint) } : native;
      const topology = { ...projection, hosts: native.hosts.map(host => settled(host.record as unknown as Record<string, unknown>)) };
      const content = { ...projection, hosts: native.hosts.map(({ observedAt: _observedAt, ...host }) => host) };
      // Keep current and lapsed candidates: an expired export can regain valid authority
      // with only a file receipt. The SQLite lease path reuses these structurally checked rows.
      // Shared by both digests: an object serialized for one is not walked again for the other.
      const built = new WeakMap<object, string>();
      const relayCandidates = hostEntries.flatMap(entry => {
        const host = this.#directRelayHost(entry);
        return host ? [host] : [];
      });
      return { native, leases, relayCandidates, relayLeases: relayReceipts(relayCandidates, leases),
        digest: snapshotDigest({ native: content, mirrored, relays }, built),
        topology: snapshotDigest({ topology, mirrored, relays }, built) };
    };
    // A WAL write can be observed before the writer's COMMIT/wal-index publication. A
    // read then sees old state and may receive no later fs event. Fence the observation
    // against the pending writer; failed proofs retry only with bounded backoff, never idle polling.
    // The fence exists because a WAL write may be observed before its writer's COMMIT/wal-index publication;
    // that read can see old state and receive no later fs event. A successful fence proves the out-of-fence
    // observation followed the pending writer and that neither the relevant rows nor file directories changed.
    // Previously a final in-fence full snapshot guaranteed progress after failed proofs, but its rows/files/hash
    // scan held the SQLite write lock and amplified every notification. Retry only bounded out-of-fence captures;
    // if churn defeats all proofs, defer to the next notification/retry rather than widening the lock.
    const files = () => ({ participants: meshDirectoryStamp(this.store.root, PARTICIPANT_FILE_DIR),
      leases: meshDirectoryStamp(this.store.root, HOST_LEASE_DIR) });
    const sameFiles = (left: ReturnType<typeof files>, right: ReturnType<typeof files>): boolean =>
      left.participants === right.participants && left.leases === right.leases;
    // readHostLeases caches the parsed object by file identity. Fingerprint only replaced
    // files, excluding proven renewal-only fields; retain ALL other fields (including
    // session/reload, history, mirror origin and bridgeProcess). Participant updatedAt
    // is source activity, so ANY participant-file replacement still takes a snapshot.
    const leaseDigests = new WeakMap<FabricHostLease, string>();
    const leaseContent = (lease: FabricHostLease): string => {
      let digest = leaseDigests.get(lease);
      if (digest === undefined) {
        digest = contentDigest({ ...lease, updatedAt: undefined, expiresAt: undefined,
          renewalLateMs: undefined, renewalMaxLateMs: undefined,
          ...(lease.mirror ? { mirror: { ...lease.mirror, observedAt: undefined,
            sourceObservedAt: undefined, sourceUpdatedAt: undefined, sourceExpiresAt: undefined } } : {}) });
        leaseDigests.set(lease, digest);
      }
      return digest;
    };
    const sameLeaseContent = (previous: NonNullable<typeof baseline>, leases: ReadonlyMap<string, FabricHostLease>): boolean => {
      const now = this.now();
      return leases.size === previous.leases.size && [...leases].every(([id, lease]) => {
        const held = previous.leases.get(id);
        if (held === lease) return true;
        if (!held || lease.expiresAt < held.expiresAt || lease.updatedAt < held.updatedAt ||
          leaseContent(held) !== leaseContent(lease)) return false;
        // An expired native becoming live may add a host/participant or void a handoff.
        // Keep that scan, and any native writer/session live/dead transition. Mirror
        // liveness is tracked separately from settled topology.
        if (nativeLeaseLive(held, now) !== nativeLeaseLive(lease, now)) return false;
        if (!lease.mirror && held.expiresAt <= now) return false;
        // A source-death sample is not a routine mirror renewal, even with a later TTL.
        return !held.mirror || !lease.mirror ||
          (held.mirror.sourceExpiresAt > held.mirror.sourceObservedAt) ===
          (lease.mirror.sourceExpiresAt > lease.mirror.sourceObservedAt);
      });
    };
    const renewLeases = (previous: NonNullable<typeof baseline>, leases: Map<string, FabricHostLease>) => {
      // Native updatedAt/expiry ARE content: preserve the lease notification that arms
      // the half-lease flush and refreshes before routed work. Monotonic renewals permit
      // using the previous effective liveness as the stored lower bound; shortening and
      // revival above always fall back to the raw records in snapshot().
      const hosts = previous.native.hosts.map(host => {
        const liveness = hostLiveness(leases, host.record);
        return liveness.updatedAt === host.record.updatedAt && liveness.expiresAt === host.expiresAt ? host
          : { ...host, record: { ...host.record, ...liveness }, expiresAt: liveness.expiresAt };
      });
      const native = hosts.every((host, index) => host === previous.native.hosts[index]) ? previous.native
        : { ...previous.native, hosts };
      return { ...previous, leases, native, relayLeases: relayReceipts(previous.relayCandidates, leases) };
    };
    const capture = (): ReturnType<typeof snapshot> | undefined => {
      if (this.store.stateBackend !== "sqlite") return snapshot();
      for (let attempt = 0; attempt < HELD_FENCE_ATTEMPTS; attempt += 1) {
        const revision = this.store.stateRevision();
        const stamps = files();
        let value: ReturnType<typeof snapshot> | undefined;
        let leases: Map<string, FabricHostLease> | undefined;
        if (baseline && baselineRevision !== undefined && baselineFiles &&
          this.store.stateUnchangedSince(baselineRevision, HELD_STATE_PREFIXES)) {
          if (sameFiles(stamps, baselineFiles)) value = baseline;
          else if (stamps.participants === baselineFiles.participants) {
            leases = readHostLeases(this.store.root);
            if (sameLeaseContent(baseline, leases)) value = renewLeases(baseline, leases);
          }
        }
        value ??= snapshot(leases);
        // Even a skipped scan must fence pending WAL writers. Neither the no-op proof
        // nor the lease-content check is authority without this final validation.
        if (revision !== undefined && this.store.withStateWriteFence(() =>
          this.store.stateUnchangedSince(revision, HELD_STATE_PREFIXES) && sameFiles(files(), stamps))) {
          baselineRevision = revision;
          baselineFiles = stamps;
          return value;
        }
      }
      if (captureQuietTimer !== undefined) {
        clearTimeout(captureQuietTimer);
        captureQuietTimer = undefined;
      }
      awaitingCaptureRecovery = true;
      const warning = `bridge ${this.peer}: capture deferred`;
      deferredCapture.note(warning, { firstLine: `${warning}: retry ${retryMs}ms` });
      return undefined;
    };
    const flush = (): void => {
      queued = false;
      if (!active) return;
      try {
        const next = capture();
        if (!next) {
          queued = true;
          retryTimer = setTimeout(() => { retryTimer = undefined; flush(); }, retryMs);
          retryMs = Math.min(retryMs * 2, LOCK_RETRY_MAX_MS);
          return;
        }
        // One good retry is routine under churn. End the warning only after a clean
        // window, even if no further notifications arrive; this timer never scans.
        if (awaitingCaptureRecovery) {
          awaitingCaptureRecovery = false;
          captureQuietTimer = setTimeout(() => {
            captureQuietTimer = undefined;
            deferredCapture.end();
          }, CAPTURE_DEFERRED_QUIET_MS);
          captureQuietTimer.unref?.();
        }
        retryMs = LOCK_RETRY_MIN_MS;
        // A reused snapshot's digest predates its cheap native renewal receipts. Topology
        // covers everything except host liveness (the updatedAt/expiresAt that settled() strips); compare that separately, both to emit
        // native lease changes and to avoid a duplicate after the next full snapshot.
        const livenessChanged = baseline && next.native !== baseline.native && next.native.hosts.some((host, index) => {
          const previous = baseline!.native.hosts[index];
          return host.record.updatedAt !== previous?.record.updatedAt || host.expiresAt !== previous?.expiresAt;
        });
        const previous = baseline;
        baseline = next; // Advance receipts even when the digest did not change.
        if (!previous || (next.digest !== previous.digest || next.native !== previous.native) &&
          (next.topology !== previous.topology || livenessChanged)) {
          const previousExpiry = new Map(previous?.native.hosts.map(host => [host.record.id, host.expiresAt]) ?? []);
          const shortened = next.native.hosts.some(host => host.expiresAt < (previousExpiry.get(host.record.id) ?? -Infinity));
          const kind = !previous || next.topology !== previous.topology || shortened ? "presence" : "lease";
          changed(kind);
          if (kind === "presence") return;
        }
        // Export a new native lease from another link only with a live observation.
        // Expiry, re-observation and this link's own mirror commits cannot create a lease wake.
        if (previous && next.relayLeases !== previous.relayLeases) for (const [id, lease] of next.relayLeases) {
          const held = previous.relayLeases.get(id);
          if (lease.live && (held?.sourceUpdatedAt !== lease.sourceUpdatedAt || held.sourceExpiresAt !== lease.sourceExpiresAt)) {
            changed("lease", true);
            break;
          }
        }
      } catch (error) {
        if (isMeshRetryableBusy(error)) {
          // A pending WAL writer defeated the observation fence. Retry with a fresh
          // snapshot, never settle that pre-publication hint by reusing its old baseline.
          baselineRevision = undefined;
          queued = true;
          retryTimer = setTimeout(() => { retryTimer = undefined; flush(); }, retryMs);
          retryMs = Math.min(retryMs * 2, LOCK_RETRY_MAX_MS);
        } else failed(error instanceof Error ? error : new Error(String(error)));
      }
    };
    const nativeLeasePending = (): boolean => {
      if (!baseline) return false; // Initial capture/backoff keeps its own deadline.
      const leases = readHostLeases(this.store.root);
      // Parsed lease objects are cached by file identity. Only a native file's
      // replacement/addition/removal can require prompt source revalidation. Mirror
      // renewal churn and state/WAL writes keep the normal full-scan deadline.
      return [...leases].some(([id, lease]) => !lease.mirror && lease !== baseline!.leases.get(id)) ||
        [...baseline.leases].some(([id, lease]) => !lease.mirror && lease !== leases.get(id));
    };
    // A fixed short window still governs MeshBridge's event wakes, NOT observer scans.
    // Scan hints share one non-sliding 1 s deadline; a busy capture keeps its existing
    // bounded retry. Only a pending native lease change promotes that scan for traffic;
    // other event/file hints neither move the deadline nor poll idle.
    const tick = (): void => {
      burst = undefined;
      if (!active) return;
      if (scanNext) { scanNext = false; flush(); }
    };
    const close = watchBridgeStore(this.store.root, (kind) => {
      if (kind === "events") {
        // Probe native lease files before promoting a pending scan. This is only a
        // scheduling hint: capture() must still classify/fence the real change before
        // any lease/presence wake. Do not promote state-only or mirror-only churn,
        // or bypass a busy capture's backoff. Events retain their leading-edge wake.
        eventBurst ??= setImmediate(() => {
          eventBurst = undefined;
          if (!active) return;
          try {
            if (scanNext && nativeLeasePending()) {
              if (burst !== undefined) clearTimeout(burst);
              burst = undefined;
              scanNext = false;
              flush();
            }
            changed("events");
          } catch (error) {
            failed(error instanceof Error ? error : new Error(String(error)));
          }
        });
        return;
      }
      if (queued) return;
      queued = true;
      scanNext = true;
      burst ??= setTimeout(tick, BRIDGE_SCAN_WINDOW_MS);
    }, failed);
    try {
      baseline = capture();
      if (!baseline) {
        queued = true;
        retryTimer = setTimeout(() => { retryTimer = undefined; flush(); }, retryMs);
        retryMs = Math.min(retryMs * 2, LOCK_RETRY_MAX_MS);
      }
    }
    catch (error) {
      if (!isMeshRetryableBusy(error)) { close(); throw error; }
      // Keep installed watches and let the other side subscribe. A zero-wait SQLite
      // baseline fence can starve under sustained writes; throwing here blocks every
      // post-link mirror and even watchdog startup. Retry actual contention as in flush.
      queued = true;
      retryTimer = setTimeout(() => { retryTimer = undefined; flush(); }, retryMs);
      retryMs = Math.min(retryMs * 2, LOCK_RETRY_MAX_MS);
    }
    return () => {
      active = false;
      if (retryTimer !== undefined) clearTimeout(retryTimer);
      if (burst !== undefined) clearTimeout(burst);
      if (eventBurst !== undefined) clearImmediate(eventBurst);
      if (captureQuietTimer !== undefined) clearTimeout(captureQuietTimer);
      deferredCapture.end("unsubscribe");
      close();
    };
  }

  #presence(
    hostEntries: readonly MeshStateEntry[], participantEntries: readonly MeshStateEntry[], handoffEntries: readonly MeshStateEntry[],
    leases?: ReadonlyMap<string, FabricHostLease>,
  ): BridgePresence {
    return this.#scan(hostEntries, participantEntries, handoffEntries, leases).presence;
  }

  #scan(
    hostEntries: readonly MeshStateEntry[], participantEntries: readonly MeshStateEntry[], handoffEntries: readonly MeshStateEntry[],
    capturedLeases?: ReadonlyMap<string, FabricHostLease>,
  ): { presence: BridgePresence; voided: MeshStateEntry[]; leases: ReadonlyMap<string, FabricHostLease>; now: number } {
    const now = this.now();
    const leases = capturedLeases ?? readHostLeases(this.store.root);
    const handoffs = bridgeHandoffScope(handoffEntries, hostEntries, participantEntries, () => leases, now, this.peer);
    const reserved = new Set<string>(handoffs.reserved);
    const hosts: BridgeHost[] = [];
    const nonRootHosts: BridgeHost[] = [];
    let rawDroppedCount = 0;
    const reasons = new PresenceDropReasons();
    // Reserve native ownership (live or not) and other links' claims, never a validated
    // native child's ancestry (security review F1/F2). Only natives are this side's presence.
    for (const entry of hostEntries) {
      const mark = remoteHostOf(entry.value);
      if (mirrorLinkOf(entry.value) === this.peer) continue;
      reserveBridgeOwnership(entry, reserved, handoffs);
      const host = presenceHostOf(entry.key, entry.value);
      if (!host) {
        if (mark === undefined) { rawDroppedCount += 1; reasons.add("topology/hosts", "malformed"); }
        if (isObject(entry.value) && typeof entry.value.id === "string") reserved.add(entry.value.id);
        continue;
      }
      if (mark !== undefined) continue;
      if (entry.updatedBy.id !== host.identity.id) {
        rawDroppedCount += 1; reasons.add("topology/hosts", "writer-mismatch"); continue;
      }
      if (isNativeNonRootHost(host)) {
        const liveness = hostLiveness(leases, host);
        if (liveness.expiresAt > now) nonRootHosts.push({ record: { ...host, ...liveness }, expiresAt: liveness.expiresAt, observedAt: now });
        continue;
      }
      if (!isAdmissibleRecord("host", host)) {
        rawDroppedCount += 1;
        reasons.add("topology/hosts", "malformed");
        // Do not let effective file liveness normalize a bad native/bootstrap record into
        // renewable authority, or silently omit it and erase the peer's retained fence.
        hosts.push({ record: host, expiresAt: host.expiresAt, observedAt: now });
        continue;
      }
      const liveness = hostLiveness(leases, host);
      const expiresAt = liveness.expiresAt;
      // Carry effective renewal time as well as expiry, with the same incarnation fence.
      const record = { ...host, ...liveness };
      if (expiresAt > now) hosts.push({ record, expiresAt, observedAt: now });
    }
    const live = new Map(hosts.map((host) => [host.record.id, host.record]));
    const participants = new Map<string, { record: FabricParticipantRecord; updatedAt: number }>();
    const participantCopies = new Map<string, { record: FabricParticipantRecord; updatedAt: number; updatedById: string }>();
    const conflictingParticipants = new Set<string>();
    for (const entry of participantEntries) {
      const mark = remoteHostOf(entry.value);
      if (mirrorLinkOf(entry.value) === this.peer) continue;
      reserveBridgeOwnership(entry, reserved, handoffs);
      const participant = participantOf(entry.key, entry.value);
      if (!participant) {
        if (mark === undefined) { rawDroppedCount += 1; reasons.add("topology/participants", "malformed"); }
        if (isObject(entry.value) && typeof entry.value.id === "string") reserved.add(entry.value.id);
        continue;
      }
      const copy = participantCopies.get(entry.key);
      if (copy && participantCopyDigest(copy.record) !== participantCopyDigest(participant)) {
        const ownerForConflict = live.get(participant.ownerHostId);
        // `status` is the sole non-routing field this exception tolerates. All other fields,
        // including unlisted future fields, remain conflicts because the normalized records differ.
        const statusOnly = copy.record.kind === "root" && participant.kind === "root" &&
          participantCopyDigest({ ...copy.record, status: participant.status }) === participantCopyDigest(participant) &&
          copy.updatedById === participant.ownerIdentityId && entry.updatedBy.id === participant.ownerIdentityId &&
          ownerForConflict !== undefined && ownerLeaseAuthorizesRootCopy(copy.record, ownerForConflict, leases, now) &&
          ownerLeaseAuthorizesRootCopy(participant, ownerForConflict, leases, now);
        if (!statusOnly) {
          rawDroppedCount += 1; reasons.add("topology/participants", "conflicting-copy");
          conflictingParticipants.add(participant.id);
        }
      }
      if (!copy || copy.updatedAt <= entry.updatedAt) participantCopies.set(entry.key, {
        record: participant, updatedAt: entry.updatedAt, updatedById: entry.updatedBy.id,
      });
      const owner = live.get(participant.ownerHostId);
      if (mark === undefined && participant.kind === "root" && owner && entry.updatedBy.id === participant.ownerIdentityId &&
        owner.identity.id === participant.ownerIdentityId && owner.rootId === participant.rootId) {
        const previous = participants.get(participant.id);
        // The source directory's rule is later write wins, with the participant file winning ties.
        // #participantEntries lists shared state first and files second, so replacing on >= preserves it.
        if (!previous || previous.updatedAt <= entry.updatedAt) {
          participants.set(participant.id, { record: participant, updatedAt: entry.updatedAt });
        }
      } else if (mark === undefined && participant.kind === "root" && owner !== undefined) {
        rawDroppedCount += 1;
        reasons.add("topology/participants", entry.updatedBy.id !== participant.ownerIdentityId ? "writer-mismatch" : "owner-mismatch");
      }
    }
    const admitted = admitPresence({ hosts: hosts.filter(({ record }) => !conflictingParticipants.has(record.id)),
      participants: [...participants.values()].map(({ record }) => record).filter(record => !conflictingParticipants.has(record.id)),
      ...(rawDroppedCount > 0 ? { partial: true, droppedCount: rawDroppedCount, droppedReasons: reasons.entries() } : {}) }, new Set());
    return {
      // Root admission exports canonical root hosts; valid resident/runtime rows travel separately
      // for remote directories and reapers, never as address authority. Reservations above still
      // cover ALL native and other-link identities, live or not.
      presence: { ...admitted, hosts: [...admitted.hosts, ...nonRootHosts], reserved: [...reserved] },
      voided: handoffs.voided,
      // smarty-dev#10391: what the scan judged by time, for a plan made before its transaction.
      leases, now,
    };
  }

  // Participant entries of both kinds: the shared state's (natives and mirrors) and the natives'
  // own files (smarty-dev#2004; under the participants-files policy natives are only there).
  #participantEntries(): MeshStateEntry[] {
    return [...this.store.listAll(PARTICIPANT_PREFIX, { fresh: true }), ...readParticipantFiles(this.store.root, { maxAgeMs: 0 })];
  }

  readonly #ingressAbort = new AbortController();
  readonly #preAppendRefusals = new WeakSet<Error>();

  // Retain advisory admission only for a held publication's designated initial event lock.
  // EventLog irrevocably consumes it before recovery/append; receipt locks keep ordinary bounds.
  async #publishHeld<T>(operation: () => Promise<T>, held: boolean): Promise<T> {
    await this.store.prepareLock();
    if (!held || this.store.tryLockBudgetMs !== undefined) return operation();
    const diagnostics = bridgeIngressDiagnostics.getStore();
    return withInitialMeshLockAdmission(this.store.root, operation, {
      signal: this.#ingressAbort.signal,
      isPreAppendRefusal: error => {
        if (!(error instanceof Error)) return false;
        const refused = this.#preAppendRefusals.has(error);
        this.#preAppendRefusals.delete(error);
        return refused;
      },
      ...(diagnostics?.active && diagnostics.target === this ? {
        onDiagnostics: (summary: InitialMeshLockDiagnostics) => {
          if (diagnostics.active) diagnostics.report(summary);
        },
      } : {}),
    });
  }

  async publish(event: BridgePublish, held: string[] = [], fromHub = false): Promise<{ sequence: number }> {
    const input = this.#publication(event, held, fromHub);
    const published = await this.#publishHeld(() => this.store.publish(input), held.length > 0);
    return { sequence: published.sequence };
  }

  async publishWithReceipt(event: BridgePublish, held: string[] = [], fromHub = false): Promise<BridgePublishReceipt> {
    const { sequence } = await this.publish(event, held, fromHub);
    const appended = (await this.store.readAsync({ after: sequence - 1, limit: 1 }))[0];
    return { sequence, ...(appended?.sequence === sequence ? { createdAt: appended.createdAt } : {}) };
  }

  async recordRelay(event: BridgePublish, held: string[] = [event.from.id]): Promise<{ sequence: number }> {
    const checked = checkBridgePublish(event);
    const stamp = checked.data.bridge;
    if (checked.topic !== "fabric.control.command" || stamp.from !== this.peer || hasHubHop(checked)) {
      throw new BridgeOwnershipError("Invalid relay receipt origin");
    }
    // The dedupe receipt stores this envelope too: NEVER pass the command body to store.publish.
    const key = `${RELAY_RECEIPT_PREFIX}${encodeURIComponent(this.peer)}:${encodeURIComponent(stamp.id)}`;
    const input: MeshPublishInput = {
      id: key, dedupeKey: key, topic: checked.topic, kind: checked.kind,
      from: { ...checked.from, verified: "bridge" }, to: checked.to, durable: true,
      ...this.#heldFence([...new Set([checked.from.id, ...held])], checked.from),
      // createdAt is stamped by the host store at commit; no data/text/message/principal.
    };
    const published = await this.#publishHeld(() => this.store.publish(input), true);
    return { sequence: published.sequence };
  }

  async publishBatch(events: Array<{ event: BridgePublish; held?: string[] }>, fromHub = false): Promise<Array<{ sequence: number }>> {
    const inputs = events.map(({ event, held }) => this.#publication(event, held ?? [], fromHub));
    const published = await this.#publishHeld(
      () => this.store.publishBatch(inputs, { operation: "bridge-event-batch", phase: "event-batch" }),
      inputs.some(input => input.fence !== undefined));
    return published.map(({ sequence }) => ({ sequence }));
  }

  async publishBatchWithReceipt(events: Array<{ event: BridgePublish; held?: string[] }>, fromHub = false): Promise<BridgePublishReceipt[]> {
    const published = await this.publishBatch(events, fromHub);
    return this.publishReceipts(published.map(({ sequence }) => sequence));
  }

  publishReceipts(sequences: readonly number[]): BridgePublishReceipt[] {
    if (!sequences.length || sequences.length > 256 || sequences.some(sequence => !Number.isSafeInteger(sequence) || sequence <= 0)) {
      throw new Error("Invalid bridge publish receipt sequences");
    }
    const first = Math.min(...sequences);
    const last = Math.max(...sequences);
    if (last - first >= 256) throw new Error("Bridge publish receipt range is too large");
    const bySequence = new Map(this.store.read({ after: first - 1, limit: last - first + 1 }).map(event => [event.sequence, event.createdAt]));
    return sequences.map(sequence => ({ sequence, ...(bySequence.has(sequence) ? { createdAt: bySequence.get(sequence)! } : {}) }));
  }

  #publication(event: BridgePublish, held: string[], fromHub: boolean): Parameters<MeshStore["publish"]>[0] {
    if (this.#staleAdmission) throw this.#staleAdmission;
    const checked = checkBridgePublish(event);
    const stamp = checked.data.bridge;
    // Capture caller-owned bytes once, before any admission/retry wait.
    const data = JSON.parse(JSON.stringify({ ...checked.data, bridge: fromHub && stamp.via === this.peer
      ? stamp : { from: this.peer, id: stamp.id } })) as BridgePublish["data"];
    return {
      ...checked,
      // The cursor advances only after the destination confirms its append durably.
      durable: true,
      // Only controls need durable retry receipts. Ordinary events retain the batched
      // live-log barrier and cursor reconciliation, without per-event receipt writes.
      // Commands use the logical command id; ACKs use the original bridge stamp.
      ...(checked.topic === "fabric.control.command" || checked.topic === "fabric.control.ack"
        ? { dedupeKey: `bridge-publish:${contentDigest(checked.topic === "fabric.control.command" &&
          typeof checked.data.commandId === "string" && checked.data.commandId.length > 0
          ? [data.bridge.from, checked.from.id, checked.data.commandId]
          : [data.bridge.from, data.bridge.id])}` } : {}),
      // Host-only: bind the destination receipt to canonical semantic input, never a
      // wire-supplied fingerprint. Hub recordRelay envelopes deliberately omit it.
      ...(checked.topic === "fabric.control.command"
        ? { dedupeFingerprint: controlBodyFingerprint(checked.data, checked.principal) } : {}),
      from: { ...checked.from, verified: "bridge" },
      // The data is fixed, so the store encodes it before the lock (smarty-dev#6729); the
      // ownership check is its admission step. Evaluated under the mesh lock that commits the
      // event, so the ownership it checks is the ownership at commit: a native takeover before
      // it refuses the event (security review round 3, F2). Every state writer takes the same
      // lock on the `file` backend. SQLite state writers do not take `.lock`, so a held event
      // also runs in the state write fence (plan R20, smarty-dev#6477 L2b owner review P1): with
      // `.lock` held, one `BEGIN IMMEDIATE`, then this check on that transaction's snapshot and
      // the synchronous append, then ROLLBACK. A takeover's commit waits for the append, or
      // commits first and this check refuses. Lock order is `.lock`, then the SQLite write lock,
      // never the reverse (a SQLite transaction is one synchronous segment and `.lock` is only
      // acquired asynchronously). Under the participants-files policy a native's first file is
      // written without it; its host record, which reserves the root id, still goes through the
      // lock, and a mirror never outranks a native file (#142 S2).
      ...(held.length > 0 ? this.#heldFence(held, checked.from) : {}),
      data,
    };
  }

  /**
   * Whether this link holds `id` now. Run under the mesh lock that commits a bridged event, and in
   * its state write fence (R20), so it decides on the ownership at commit (security review rounds
   * 3 and 4, F2). Any record for the
   * id that is not this link's live mirror (a native, another link's, or a reserved id anywhere
   * on this side) is a denial, never a gap to fill from another mirror: `id` must be this
   * link's host, with a live lease, and its root, if present, must be this link's too. With
   * `identity` (an inbound sender's `from`), that must also be exactly the host record's identity:
   * id, name, kind and session id (pi-fabric#876 security pass, (b)).
   */
  holds(id: string, identity?: MeshIdentity): boolean {
    if (this.#staleAdmission) return false;
    // Inside #heldFence, after its proof: this exact (id, identity) was checked at a revision the fence
    // proved current. Set and cleared in one synchronous segment, so no other caller can see it.
    if (this.#proven.has(id) && this.#proven.get(id) === identity) return true;
    return this.#heldUntil(id, identity) > this.now();
  }

  /** #heldFence's proven pre-checks, by id, live only inside its fence (see holds()). */
  readonly #proven = new Map<string, MeshIdentity | undefined>();

  /**
   * smarty-dev#10391: the ownership check of a held event, split around the SQLite write fence. The full check
   * (every host, participant and handoff row, the participant and lease files) reads O(fleet) data: inside the
   * fence it held state.db's write lock for each bridged event, so a bridge behind on a large hub kept the lock
   * busy for its whole catch-up. It now runs just before the fence, after recording the state revision and the
   * stamps of the files it reads. In the fence, with the time read there, a cheap proof stands in for it: no host,
   * participant or handoff row changed since (the change feed), no participant file was added, replaced or
   * removed (the directory stamp), the lease files it used are unchanged (each held id's own file; the whole
   * directory when a handoff row exists, since handoffs read every lease), and every held lease is still live.
   * A failed proof releases the fence and checks again, twice; the third attempt runs the full check in the
   * fence, as before. admit() still calls holds() for each id inside the fence; after the proof, holds()
   * answers from the proven pre-check. A link that does not hold an id at the pre-check refuses it without
   * taking the fence (refusing is fail-closed; the caller's one refresh-and-retry still applies). The file
   * backend (no state revision) keeps the full check in its `.lock` passthrough fence, unchanged.
   */
  #heldFence(held: readonly string[], from: MeshIdentity): Pick<MeshPublishInput, "fence" | "admit" | "signal"> {
    held = [...held];
    const identityOf = (id: string): MeshIdentity | undefined => id === from.id ? from : undefined;
    return {
      signal: this.#ingressAbort.signal,
      fence: <R>(commit: StateFenceCallback<R>): R => {
        let entered = false;
        try {
          for (let attempt = 0; ; attempt += 1) {
            this.#ingressAbort.signal.throwIfAborted();
            if (this.#staleAdmission) throw this.#staleAdmission;
            const observed = attempt < HELD_FENCE_ATTEMPTS - 1 ? this.#heldObservation(held, from) : undefined;
            const outcome = this.store.withStateWriteFence((mark) => {
              mark?.("owner-proof");
              if (observed !== undefined) {
                if (!(observed.until > this.now() && this.store.stateUnchangedSince(observed.revision, HELD_STATE_PREFIXES) &&
                  this.#heldFiles(held, observed.leasesAll) === observed.files)) return HELD_FENCE_STALE;
                for (const id of held) this.#proven.set(id, identityOf(id));
              }
              entered = true;
              try { return { value: commit(mark) }; }
              finally { this.#proven.clear(); }
            }, { operation: BRIDGE_NOTIFICATION_FENCE_OPERATION, phase: "notification-fence" });
            if (outcome !== HELD_FENCE_STALE) return outcome.value;
          }
        } catch (error) {
          if (!entered && isMeshStateBusy(error)) this.#preAppendRefusals.add(error);
          throw error;
        }
      },
      admit: () => {
        for (const id of held) {
          // An inbound sender's name, kind and session id must be its mirrored record's, at commit
          // (pi-fabric#876 security pass, (b)): a body identity never gets the bridge's mark.
          if (!this.holds(id, identityOf(id))) {
            throw new BridgeOwnershipError(`${id} is no longer bound to bridge link ${this.peer}`);
          }
        }
      },
    };
  }

  // The pre-check of #heldFence: undefined when it cannot run outside the fence (no SQLite state revision).
  // Throws BridgeOwnershipError when this link does not hold an id now.
  #heldObservation(held: readonly string[], from: MeshIdentity):
    { revision: string; until: number; files: string; leasesAll: boolean } | undefined {
    const revision = this.store.stateRevision();
    if (revision === undefined) return undefined;
    // Handoff rows are proven by the change feed; with none, no lease but the held ids' own is read.
    const leasesAll = this.store.list(BRIDGE_HANDOFF_PREFIX, 1, { fresh: true }).length > 0;
    const files = this.#heldFiles(held, leasesAll);
    let until = Infinity;
    for (const id of held) {
      const expiry = this.#heldUntil(id, id === from.id ? from : undefined);
      if (expiry <= this.now()) throw new BridgeOwnershipError(`${id} is no longer bound to bridge link ${this.peer}`);
      until = Math.min(until, expiry);
    }
    return { revision, until, files, leasesAll };
  }

  // Stamps of the files the ownership check reads: one stat per held lease file (or the lease directory) and
  // the participant directory. Atomic writes rename into the directory, so any change moves its stamp.
  #heldFiles(held: readonly string[], leasesAll: boolean): string {
    const stat = (file: string): string => {
      try {
        const value = fs.statSync(file, { bigint: true });
        return `${value.ino}:${value.mtimeNs}:${value.ctimeNs}:${value.size}`;
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === "ENOENT") return "-";
        throw error;
      }
    };
    const leases = leasesAll ? [meshDirectoryStamp(this.store.root, HOST_LEASE_DIR)]
      : held.map((id) => stat(hostLeasePath(this.store.root, id)));
    return [meshDirectoryStamp(this.store.root, PARTICIPANT_FILE_DIR), ...leases].join("|");
  }

  // The lease expiry of `id` when this link holds it now (see holds()), else 0.
  #heldUntil(id: string, identity?: MeshIdentity): number {
    const now = this.now();
    const hostEntry = this.store.get(keyFor(HOST_PREFIX, id), { fresh: true });
    const participantEntry = this.store.get(keyFor(PARTICIPANT_PREFIX, id), { fresh: true });
    if (!hostEntry || mirrorLinkOf(hostEntry.value) !== this.peer) return 0;
    if (participantEntry && mirrorLinkOf(participantEntry.value) !== this.peer) return 0;
    // A native's own file, readable or not (fail closed, security pass S3 on #142).
    if (participantFilePresent(this.store.root, keyFor(PARTICIPANT_PREFIX, id))) return 0;
    const host = hostOf(hostEntry.key, hostEntry.value);
    if (!host || host.id !== id || host.identity.id !== id || host.rootId !== id || hostEntry.updatedBy.id !== id) return 0;
    if (identity && !sameIdentity(host.identity, identity)) return 0;
    // hostLeaseExpiry consults only leases.get(host.id) (host.id === id above), and a lease file is
    // valid only under its own id's name: read that one file, not the whole lease directory (a
    // readdir plus a stat per fleet lease, per held event, on Windows where listings are never cached).
    const lease = readHostLease(this.store.root, id);
    const until = hostLeaseExpiry(new Map<string, FabricHostLease>(lease ? [[id, lease]] : []), host);
    if (until <= now) return 0;
    if (participantEntry) {
      const participant = participantOf(participantEntry.key, participantEntry.value);
      if (!participant || participant.ownerHostId !== id || participant.ownerIdentityId !== id) return 0;
    }
    return this.#reservedNow().has(id) ? 0 : until;
  }

  excludesRecipient(id: string): boolean {
    // A handoff may waive a dead native's reservation. Leave every such case to
    // the full handoff/ownership resolver; this fast negative must never guess.
    // Both reads use one fresh committed generation: never combine an old
    // no-handoff observation with a newer host row (or the other way around).
    const snapshot = this.store.stateToken({ fresh: true });
    if (this.store.list(BRIDGE_HANDOFF_PREFIX, 1, { snapshot }).length > 0) return false;
    const entry = this.store.get(keyFor(HOST_PREFIX, id), { snapshot });
    const host = entry && hostOf(entry.key, entry.value);
    return host?.id === id && mirrorLinkOf(entry!.value) !== this.peer;
  }

  mirrored(id: string): boolean {
    return mirrorLinkOf(this.store.get(keyFor(HOST_PREFIX, id), { fresh: true })?.value) === this.peer;
  }

  // Every id this side holds that is not this link's mirror, read now, under the same handoffs.
  #reservedNow(): Set<string> {
    const hostEntries = this.store.listAll(HOST_PREFIX, { fresh: true });
    const participantEntries = this.#participantEntries();
    const handoffs = bridgeHandoffScope(this.store.listAll(BRIDGE_HANDOFF_PREFIX, { fresh: true }), hostEntries, participantEntries,
      () => readHostLeases(this.store.root), this.now(), this.peer);
    const reserved = new Set<string>(handoffs.reserved);
    for (const entries of [hostEntries, participantEntries]) {
      for (const entry of entries) {
        if (mirrorLinkOf(entry.value) === this.peer) continue;
        reserveBridgeOwnership(entry, reserved, handoffs);
      }
    }
    return reserved;
  }


  #fenced = false;
  #staleAdmission: BridgeStaleIncarnationError | undefined;
  #inflight: Promise<void> = Promise.resolve();
  #leaseRenewal: Promise<void> = Promise.resolve();
  #hasCommittedPass = false;
  /** A lease effect under its host gate found newer lease authority on disk than its plan saw. */
  #leaseAuthorityAhead = false;

  /**
   * Mirror the peer's presence. Calls run one at a time; after withdraw() no call writes again,
   * and each write checks the fence, so a mirror in flight cannot restore a record or lease after
   * the withdrawal (security review round 2, F3).
   */
  mirror(presence: BridgeMirrorPresence, observedAt?: number, fromHub = false,
    options: BridgeMirrorOptions = {}): Promise<BridgeMirrorOutcome | undefined> {
    if (this.#staleAdmission) return Promise.reject(this.#staleAdmission);
    if (this.#fenced) return Promise.resolve(undefined);
    // Only the forced-command agent sets fromHub for its trusted hub's mirror RPC.
    const run = this.#inflight.then(async () => {
      // Calls are serialized: this pass's counts are read before the next pass resets them.
      this.#outcome = { retained: false, renewed: 0, elided: 0, skippedExpired: 0 };
      this.#elide = options.retain === true && !presenceIsPartial(presence);
      try { await this.#mirror(presence, false, observedAt, fromHub); }
      finally { this.#elide = false; }
      return options.report ? { ...this.#outcome, retained: this.#outcome.elided > 0 } : undefined;
    }).catch((error: unknown) => {
      if (error instanceof BridgeStaleIncarnationError) {
        // This instance never acquired the newer incarnation. Fence queued writes and keep
        // cleanup from withdrawing its predecessor's persisted authority after the refusal.
        this.#staleAdmission = error;
        this.#fenced = true;
      }
      throw error;
    });
    this.#inflight = run.then(() => undefined, () => undefined);
    return run;
  }

  /** Refresh only already-installed direct root leases, never membership or incarnations.
   * A live watch may call this while a full mirror/drain is waiting. The existing per-host
   * custody, current-row checks and exact file-version CAS still own every lease write. */
  renewMirroredLeases(hosts: readonly BridgeHost[], observedAt: number, stillCurrent: () => boolean = () => true): Promise<void> {
    const run = this.#leaseRenewal.then(async () => {
      if (this.#staleAdmission) throw this.#staleAdmission;
      if (this.#fenced || !Number.isFinite(observedAt) || observedAt > this.now()) return;
      for (const { record, expiresAt, observedAt: sourceObservedAt } of hosts) {
        if (this.#fenced || !stillCurrent()) return;
        if (!isAdmissibleRecord("host", record) || remoteHostOf(record) !== undefined ||
          record.id !== record.rootId || record.identity.id !== record.id ||
          !Number.isFinite(sourceObservedAt) || !Number.isFinite(expiresAt) || expiresAt <= sourceObservedAt!) continue;
        const until = observedAt + Math.min(BRIDGE_LEASE_MS, expiresAt - sourceObservedAt!);
        if (until <= this.now() || this.now() - observedAt >= MIRROR_FRESH_MS) continue;
        await withHostLeaseFileCustody(this.store, hostLeasePath(this.store.root, record.id), () => {
          if (this.#fenced || !stillCurrent() || until <= this.now()) return;
          const entry = this.store.get(keyFor(HOST_PREFIX, record.id), { fresh: true });
          const held = entry && mirrorLinkOf(entry.value) === this.peer ? hostOf(entry.key, entry.value) : undefined;
          // New/changed owners belong to full reconciliation, never this lease-only path.
          if (!held || held.remoteHost !== this.peer || held.bridgeVia !== undefined || entry!.updatedBy.id !== record.id ||
            held.rootId !== record.rootId || held.startedAt !== record.startedAt || !sameIdentity(held.identity, record.identity) ||
            held.incarnationToken === undefined || held.incarnationToken !== record.incarnationToken ||
            participantFilePresent(this.store.root, keyFor(PARTICIPANT_PREFIX, record.id)) || this.#reservedNow().has(record.id)) return;
          const prior = readHostLeaseCurrent(this.store.root, record.id);
          if (prior && prior.incarnationToken === record.incarnationToken && prior.mirror?.remoteHost === this.peer &&
            (prior.mirror.sourceUpdatedAt > record.updatedAt ||
              (prior.mirror.sourceUpdatedAt === record.updatedAt && prior.mirror.sourceExpiresAt > expiresAt))) return;
          this.#applyLease({ id: record.id, rootId: held.rootId, identityId: held.identity.id, ...incarnationOf(held),
            ...(held.bridgeSupersededTokens ? { bridgeSupersededTokens: held.bridgeSupersededTokens } : {}),
            ...(held.bridgeSupersededTokenSeen ? { bridgeSupersededTokenSeen: held.bridgeSupersededTokenSeen } : {}),
            updatedAt: record.updatedAt, expiresAt: until, mirrorLease: 1,
            mirror: { remoteHost: this.peer, observedAt, sourceObservedAt: sourceObservedAt!,
              sourceUpdatedAt: record.updatedAt, sourceExpiresAt: expiresAt,
              ...(prior?.mirror?.bridgeProcess ? { bridgeProcess: prior.mirror.bridgeProcess } : {}) },
          }, false, false);
        });
      }
    });
    this.#leaseRenewal = run.catch(() => undefined);
    return run;
  }

  async fence(): Promise<void> {
    this.#fenced = true;
    this.#ingressAbort.abort(new BridgeOwnershipError(`Bridge link ${this.peer} is fenced`));
    await Promise.all([this.#inflight, this.#leaseRenewal]);
  }

  async withdraw(): Promise<void> {
    await this.fence();
    if (this.#staleAdmission) return;
    await this.#mirror({ hosts: [], participants: [] }, true);
  }

  async owned(): Promise<Pick<BridgePresence, "hosts" | "participants">> {
    const now = this.now();
    const leases = readHostLeases(this.store.root);
    const hosts: BridgeHost[] = [];
    for (const entry of this.store.listAll(HOST_PREFIX, { fresh: true })) {
      if (mirrorLinkOf(entry.value) !== this.peer) continue;
      const host = hostOf(entry.key, entry.value);
      if (!host || entry.updatedBy.id !== host.identity.id) continue;
      const expiresAt = hostLeaseExpiry(leases, host);
      if (expiresAt > now) hosts.push({ record: { ...host, ...hostLiveness(leases, host) }, expiresAt });
    }
    const live = new Map(hosts.map((host) => [host.record.id, host.record]));
    const participants: FabricParticipantRecord[] = [];
    for (const entry of this.store.listAll(PARTICIPANT_PREFIX, { fresh: true })) {
      if (mirrorLinkOf(entry.value) !== this.peer) continue;
      const participant = participantOf(entry.key, entry.value);
      const owner = participant && live.get(participant.ownerHostId);
      if (
        participant && owner && participant.kind === "root" && entry.updatedBy.id === participant.ownerIdentityId &&
        owner.identity.id === participant.ownerIdentityId && owner.rootId === participant.rootId
      ) participants.push(participant);
    }
    return { hosts, participants };
  }

  async #mirror(presence: BridgeMirrorPresence, final: boolean, observedAt?: number, fromHub = false): Promise<void> {
    await this.store.prepareLock();
    // This host's own participant-directory reader decides which mirror rows are readable here.
    const readsParticipant = (entry: MeshStateEntry): boolean => participantFromEntry(entry) !== undefined;
    const halted = (): boolean => this.#fenced && !final;
    const now = this.now();
    // A host live when the snapshot was requested stays admissible: a pass (slow presence read,
    // transport, queueing) can outlast a 15 s source lease's remaining life, which dropped every
    // root of such a spoke on every pass (smarty-dev#6477). Never later than now. A non-finite
    // observedAt counts as now: NaN would admit every lapsed host and -Infinity would resurrect
    // one for a full lease (independent review, P2).
    const liveAt = typeof observedAt === "number" && Number.isFinite(observedAt) ? Math.min(now, observedAt) : now;
    const incomingAuthorityIds = new Set<string>();
    for (const { record } of presence.hosts) {
      incomingAuthorityIds.add(record.id);
      incomingAuthorityIds.add(record.rootId);
      incomingAuthorityIds.add(record.identity.id);
    }
    for (const participant of presence.participants) {
      incomingAuthorityIds.add(participant.id);
      incomingAuthorityIds.add(participant.rootId);
      incomingAuthorityIds.add(participant.ownerHostId);
      incomingAuthorityIds.add(participant.ownerIdentityId);
    }
    const partial = presenceIsPartial(presence);
    // Lease-only renewals of unchanged rows may be skipped (renewalSkip) only on a complete, non-final
    // pass after one has committed: never a first install, a partial pass or a withdrawal. Recovery and
    // replay are excluded below, by the recovered effect count and by marking only non-durable stages.
    const renewalSkips = !final && !partial && this.#hasCommittedPass;
    // Stamp the existing mirror lease with LOCAL writer evidence, outside state custody.
    // A peer's claimed pid/host is never used, including for one-hop re-exports.
    const bridgeProcess = this.monitorLease ? await (this.#leaseProcess ??= (async () => {
      const host = readPhysicalHostIdentity();
      const incarnation = await ownProcessIncarnation();
      return host && incarnation ? { ...host, link: this.peer, pid: process.pid, incarnation } : undefined;
    })()) : undefined;
    // The committed outbox replays below, after this pass's lock-free stale refusal and skip decisions.
    let leases: BridgeLease[] = [];
    let removed: BridgeUnlease[] = [];
    // Each state batch durably stages its file effects. Defer applying them until all topology
    // rows are committed, so newly-created lease files do not inflate every later custody scan.
    const stagedEffects = new Set<string>();
    const pendingEffects: Array<{ plan: ReturnType<CommitOutbox["plan"]>; view: MeshBatchView }> = [];
    const mirrorStateBatchSize = this.store.stateBackend === "sqlite" ? MIRROR_STATE_BATCH_SIZE : Number.MAX_SAFE_INTEGER;
    // A trusted hub can carry a stale projection from another link. That projection is
    // non-authoritative: keep the destination's newer mirror and let unrelated roots in this
    // same pass proceed. The set spans plan retries so one root produces one warning per pass.
    const skippedRoots = new Set<string>();
    const preservedRoots = new Set<string>();
    // Hosts whose tokenless direct input took the held row's incarnation: their renewals always write, as
    // the token is the row's, not the input's (renewalSkip compares tokens). Only grows within a pass.
    const tokenlessInput = new Set<string>();
    // Participant records this host's directory would refuse; reported once per id (bounded), not per pass.
    const unreadableParticipants = new Set<string>();
    const reportUnreadable = (): void => {
      const fresh = [...unreadableParticipants].filter(id => !this.#reportedUnreadable.has(id));
      if (!fresh.length || this.#reportedUnreadable.size >= 1_000) return;
      for (const id of fresh.slice(0, 1_000 - this.#reportedUnreadable.size)) this.#reportedUnreadable.add(id);
      console.warn(`bridge ${this.peer}: not mirroring ${fresh.length} participant record(s) this host's participant ` +
        `directory refuses as malformed (${fresh.slice(0, 3).join(", ")}${fresh.length > 3 ? ", ..." : ""})`);
    };
    // Recompute only the collision protection from the raw records and current leases. The
    // commit-time check uses the entries captured by the early plan, which stateUnchangedSince
    // proves are still current, so it does not perform a topology scan while holding state.db.
    const collisionProtection = (
      hostEntries: readonly MeshStateEntry[], participantEntries: readonly MeshStateEntry[],
      participantFiles: ReturnType<typeof participantFileSnapshot>, leases: ReadonlyMap<string, FabricHostLease>,
    ): string[] => {
      const rootsByIdentifier = new Map<string, Set<string>>();
      const incomingRootsByIdentifier = new Map<string, Set<string>>();
      const addRoot = (map: Map<string, Set<string>>, identifier: unknown, rootId: unknown): void => {
        if (typeof identifier !== "string" || typeof rootId !== "string") return;
        const roots = map.get(identifier) ?? new Set<string>();
        roots.add(rootId);
        map.set(identifier, roots);
      };
      const addHostRoots = (map: Map<string, Set<string>>, value: unknown): void => {
        if (!isObject(value) || typeof value.id !== "string" || typeof value.rootId !== "string" || !isIdentity(value.identity)) return;
        const identity = value.identity;
        addRoot(map, value.id, value.rootId);
        addRoot(map, identity.id, value.rootId);
        addRoot(map, value.rootId, value.rootId);
      };
      for (const entry of hostEntries) addHostRoots(rootsByIdentifier, entry.value);
      for (const lease of leases.values()) {
        addRoot(rootsByIdentifier, lease.id, lease.rootId);
        addRoot(rootsByIdentifier, lease.identityId, lease.rootId);
        addRoot(rootsByIdentifier, lease.rootId, lease.rootId);
      }
      for (const entry of [...participantEntries, ...participantFiles.entries]) {
        const participant = participantOf(entry.key, entry.value);
        if (!participant) continue;
        addRoot(rootsByIdentifier, participant.id, participant.rootId);
        addRoot(rootsByIdentifier, participant.ownerHostId, participant.rootId);
        addRoot(rootsByIdentifier, participant.ownerIdentityId, participant.rootId);
        addRoot(rootsByIdentifier, participant.rootId, participant.rootId);
      }
      for (const { record } of presence.hosts) {
        addRoot(incomingRootsByIdentifier, record.id, record.rootId);
        addRoot(incomingRootsByIdentifier, record.identity.id, record.rootId);
        addRoot(incomingRootsByIdentifier, record.rootId, record.rootId);
      }
      const rootsTouchedBy = (claimedRoot: unknown, identifiers: readonly unknown[]): Set<string> => {
        const touched = new Set<string>();
        const addOwners = (identifier: unknown): void => {
          if (typeof identifier !== "string") return;
          for (const root of rootsByIdentifier.get(identifier) ?? []) touched.add(root);
          for (const root of incomingRootsByIdentifier.get(identifier) ?? []) touched.add(root);
        };
        // The claimed root is itself an identifier: a malformed frame may claim F while the
        // persisted host keyed F belongs to root G. Resolve that owner before any skip or
        // omission decision, just like the host/identity and participant-owner identifiers.
        addOwners(claimedRoot);
        if (typeof claimedRoot === "string") touched.add(claimedRoot);
        for (const identifier of identifiers) addOwners(identifier);
        return touched;
      };
      const protectionRoots = new Set<string>();
      const protect = (touched: Set<string>, requireCollision: boolean): void => {
        if (requireCollision && touched.size <= 1) return;
        for (const root of touched) protectionRoots.add(root);
      };
      for (const { record } of presence.hosts) {
        protect(rootsTouchedBy(record.rootId, [record.id, record.identity.id]), true);
      }
      for (const participant of presence.participants) {
        protect(rootsTouchedBy(participant.rootId, [participant.id, participant.ownerHostId, participant.ownerIdentityId]), true);
      }
      return [...protectionRoots].sort();
    };
    // The pass's plan on one state view: admission, reservations and the CAS versions. undefined: halted.
    const compute = (view: MeshBatchView, participantFiles: ReturnType<typeof participantFileSnapshot>, livenessSensitive: boolean):
      { ops: MeshBatchOperation[]; leases: BridgeLease[]; removed: BridgeUnlease[];
        judged: { livenessWindow?: LeaseLivenessWindow } } | undefined => {
        const leases: BridgeLease[] = [];
        const removed: BridgeUnlease[] = [];
        const hostEntries = view.listAll(HOST_PREFIX);
        const participantEntries = view.listAll(PARTICIPANT_PREFIX);
        const scan = this.#scan(hostEntries, [...participantEntries, ...participantFiles.entries], view.listAll(BRIDGE_HANDOFF_PREFIX));
        const own = new Set(scan.presence.reserved);
        const protectionRoots = new Set(collisionProtection(hostEntries, participantEntries, participantFiles, scan.leases));
        for (const root of protectionRoots) skippedRoots.add(root);
        // Classify whole root groups only after all claimed/current-owner/participant-owner roots
        // are resolved. No array order may let a second host bypass collision preservation.
        const rootCounts = new Map<string, number>();
        for (const { record, expiresAt, observedAt: sourceObservedAt } of presence.hosts) {
          const nonRoot = isNativeNonRootHost(record);
          if (!nonRoot) rootCounts.set(record.rootId, (rootCounts.get(record.rootId) ?? 0) + 1);
          // Runs before recovery, planning, participant writes and omission deletion in BOTH
          // directions (remote presence replies are raw JSON, not parsed by presenceArg).
          // Missing observedAt alone is the legacy unsampled protocol, not a malformed sample.
          if (!nonRoot && remoteHostOf(record) === undefined && (!isAdmissibleRecord("host", record) || !Number.isFinite(expiresAt) ||
            (sourceObservedAt !== undefined && !Number.isFinite(sourceObservedAt)))) skippedRoots.add(record.rootId);
        }
        for (const [rootId, count] of rootCounts) if (count > 1) skippedRoots.add(rootId);
        // Same-peer mirrors are intentionally absent from reservations, but still prove a root's
        // incarnation across new link objects. Lease authority also survives a missing state row.
        const incarnations = new Map<string, Array<{ startedAt?: number; incarnationToken?: string }>>();
        const superseded = new Map<string, BridgeSupersededHistory[]>();
        const currentTokens = new Map<string, string[]>();
        const remember = (rootId: string, record: { startedAt?: unknown; incarnationToken?: unknown;
          bridgeSupersededTokens?: unknown; bridgeSupersededTokenSeen?: unknown }): void => {
          const known = incarnations.get(rootId) ?? [];
          known.push(incarnationOf(record));
          incarnations.set(rootId, known);
          // Union all local evidence before bounding, including an older authority's history.
          superseded.set(rootId, [...(superseded.get(rootId) ?? []),
            { tokens: record.bridgeSupersededTokens, seen: record.bridgeSupersededTokenSeen }]);
          const token = incarnationOf(record).incarnationToken;
          if (token !== undefined) currentTokens.set(rootId, [...new Set([...(currentTokens.get(rootId) ?? []), token])]);
        };
        for (const entry of hostEntries) {
          const held = hostOf(entry.key, entry.value);
          // The remote's history is not evidence. Only this link's own persisted root mirror counts.
          if (held && !isNonRootHostRecord(held) && mirrorLinkOf(entry.value) === this.peer) remember(held.rootId, held);
        }
        for (const lease of scan.leases.values()) {
          if (!isNonRootHostId(lease.id, lease.rootId)) remember(lease.rootId, lease);
        }
        // Mark protected direct roots before any host/participant can target their keys under
        // a different claimed root. Protection cannot depend on presence array order.
        for (const { record } of presence.hosts) {
          if (!isNativeNonRootHost(record) && remoteHostOf(record) === undefined &&
            incarnationOf(record).incarnationToken === undefined && ((currentTokens.get(record.rootId)?.length ?? 0) > 0 ||
              mergeBridgeSupersededHistory(superseded.get(record.rootId) ?? []).tokens.length > 0)) preservedRoots.add(record.rootId);
        }
        const wanted = new Map<string, { value: Record<string, unknown>; identity: MeshIdentity }>();
        const hosts = new Map<string, FabricHostRecord>();
        for (const { record, expiresAt, observedAt: sourceObservedAt } of presence.hosts) {
          const relayed = remoteHostOf(record) !== undefined;
          const nonRoot = isNativeNonRootHost(record);
          if (relayed && (!fromHub || record.bridgeVia !== this.peer || record.remoteHost === this.peer)) continue;
          // A preflight skip remains a skip after replay or a plan retry, even if authority moved.
          if (!nonRoot && skippedRoots.has(record.rootId)) continue;
          if (own.has(record.id) || own.has(record.identity.id) || own.has(record.rootId)) continue;
          const prior = view.get(keyFor(HOST_PREFIX, record.id))?.value;
          if (isObject(prior) && typeof prior.rootId === "string" && prior.rootId !== record.rootId &&
            (preservedRoots.has(prior.rootId) || skippedRoots.has(prior.rootId))) {
            if (!nonRoot) skippedRoots.add(record.rootId);
            continue;
          }
          if (nonRoot) {
            if (skippedRoots.has(record.rootId) || preservedRoots.has(record.rootId) || !rootCounts.has(record.rootId)) continue;
            // Child/resident host rows are useful to the remote directory and reapers, but never
            // represent a root, participant owner or bridge route. Keep their own identity and
            // liveness projection without inheriting the main root's incarnation history.
            const sampled = typeof sourceObservedAt === "number" && Number.isFinite(sourceObservedAt);
            if (!Number.isFinite(expiresAt) || expiresAt <= (sampled ? sourceObservedAt : liveAt) ||
              (sourceObservedAt !== undefined && !sampled)) continue;
            const origin = sampled ? liveAt + Math.min(BRIDGE_LEASE_MS, expiresAt - sourceObservedAt) : expiresAt;
            const until = sampled ? origin
              : Math.min(origin + Math.min(now - liveAt, BRIDGE_LEASE_MS), now + BRIDGE_LEASE_MS);
            if (!sampled && until <= now) continue;
            const renewedAt = sampled ? record.updatedAt : Math.min(record.updatedAt, now);
            const incarnation = incarnationOf(record);
            const { bridgeSupersededTokens: _tokens, bridgeSupersededTokenSeen: _seen, ...fields } = record;
            const admitted = { ...fields, ...incarnation };
            const mirror: FabricMirrorLease | undefined = sampled ? { remoteHost: this.peer, observedAt: liveAt,
              sourceObservedAt, sourceUpdatedAt: record.updatedAt, sourceExpiresAt: expiresAt,
              ...(bridgeProcess ? { bridgeProcess } : {}) } : undefined;
            wanted.set(keyFor(HOST_PREFIX, record.id), {
              value: { ...admitted, updatedAt: now, expiresAt: until, remoteHost: this.peer,
                ...(sampled ? { mirrorLease: 1 } : {}) },
              identity: record.identity,
            });
            leases.push({ id: record.id, rootId: record.rootId, identityId: record.identity.id, ...incarnation,
              updatedAt: renewedAt, expiresAt: sampled ? origin : until, ...(mirror ? { mirrorLease: 1, mirror } : {}) });
            continue;
          }
          // Refuse explicit stale native/direct presence rather than omitting it: omission would
          // delete the newer mirror, its participants and its lease in the removal pass below.
          // Check before liveness filtering too: an expired stale frame proves no withdrawal.
          const knownHistory = mergeBridgeSupersededHistory(superseded.get(record.rootId) ?? []);
          const tokenlessAuthority = incarnationOf(record).incarnationToken === undefined &&
            ((currentTokens.get(record.rootId)?.length ?? 0) > 0 || knownHistory.tokens.length > 0 || preservedRoots.has(record.rootId));
          let retained: FabricHostRecord | undefined;
          if (!relayed && tokenlessAuthority) {
            // Tokenless native presence supplies liveness, NEVER replacement owner evidence.
            // Preserve first, including expired rows/participants and unusable source samples.
            // These decisions only strengthen across early plans, replay and recomputation.
            preservedRoots.add(record.rootId);
            const entry = view.get(keyFor(HOST_PREFIX, record.id));
            const held = entry && hostOf(entry.key, entry.value);
            const token = held && incarnationOf(held).incarnationToken;
            const tokens = currentTokens.get(record.rootId) ?? [];
            if (!held || held.remoteHost !== this.peer || held.bridgeVia !== undefined ||
              held.id !== record.id || held.rootId !== record.rootId || held.identity.id !== record.identity.id ||
              held.id !== held.rootId || held.id !== held.identity.id || entry!.updatedBy.id !== held.identity.id ||
              !Number.isFinite(held.startedAt) || !Number.isFinite(held.updatedAt) || !Number.isFinite(held.expiresAt) ||
              token === undefined || tokens.length !== 1 || tokens[0] !== token ||
              knownHistory.tokens.includes(token)) {
              skippedRoots.add(record.rootId);
              continue;
            }
            retained = held;
            tokenlessInput.add(record.id);
          }
          if ((relayed && tokenlessAuthority) || olderBridgeIncarnation(record, knownHistory.tokens)) {
            // Explicit stale direct-link tokens remain a hard refusal/fence. Only a
            // structurally attributable re-export from the trusted hub may be skipped:
            // omitting it preserves the already-held mirror instead of treating absence as
            // withdrawal. K05 identity and ownership checks above remain unchanged.
            if (relayed && fromHub && record.bridgeVia === this.peer && record.remoteHost !== this.peer) {
              // The Set is intentionally scoped to this mirror pass; compute can run more than
              // once while the SQLite plan is retried.
              const firstSkip = !skippedRoots.has(record.rootId);
              skippedRoots.add(record.rootId);
              if (firstSkip) console.warn(`bridge ${this.peer}: skipped stale relayed root ${record.rootId}; preserving its mirror`);
              continue;
            }
            throw new BridgeStaleIncarnationError(record.rootId, record.id);
          }
          // Source expiry and age are meaningful on the SOURCE clock only (#10068).
          // Keep legacy projection deadlines for older readers, but give current readers the
          // successful per-host observation. A delayed commit never makes that snapshot fresh.
          const sampled = typeof sourceObservedAt === "number" && Number.isFinite(sourceObservedAt);
          if (!Number.isFinite(expiresAt) || expiresAt <= (sampled ? sourceObservedAt : liveAt) ||
            (retained && (!Number.isFinite(record.updatedAt) || (sourceObservedAt !== undefined && !sampled)))) {
            // Malformed direct samples were skipped in preflight. A finite expired
            // explicit owner sample is withdrawal; tokenless liveness cannot withdraw it.
            if (!relayed && incarnationOf(record).incarnationToken === undefined) skippedRoots.add(record.rootId);
            continue;
          }
          // A sampled origin's remaining life is a SOURCE-clock duration, anchored at liveAt (this
          // clock, before the source read it), so liveAt + remaining never overstates the origin.
          // Never extend sampled authority for pass latency: retain an expired projection for
          // routing attribution, but readers judge its translated deadline bridge-stale. Older
          // unsampled peers retain the bounded latency allowance (smarty-dev#6477).
          const origin = sampled ? liveAt + Math.min(BRIDGE_LEASE_MS, expiresAt - sourceObservedAt) : expiresAt;
          const until = sampled ? origin
            : Math.min(origin + Math.min(now - liveAt, BRIDGE_LEASE_MS), now + BRIDGE_LEASE_MS);
          if (!sampled && until <= now) {
            if (!relayed && incarnationOf(record).incarnationToken === undefined) skippedRoots.add(record.rootId);
            continue;
          }
          const renewedAt = sampled ? record.updatedAt : Math.min(record.updatedAt, now);
          const mirror: FabricMirrorLease | undefined = sampled ? { remoteHost: relayed ? record.remoteHost! : this.peer, observedAt: liveAt,
            sourceObservedAt, sourceUpdatedAt: record.updatedAt, sourceExpiresAt: expiresAt,
            ...(bridgeProcess ? { bridgeProcess } : {}) } : undefined;
          const authority = retained ?? record;
          const incarnation = bridgeIncarnationWithFloor(authority, incarnations.get(record.rootId) ?? []);
          const token = incarnation.incarnationToken;
          const priorTokens = token === undefined ? []
            : (currentTokens.get(record.rootId) ?? []).filter(held => held !== token);
          const history = mergeBridgeSupersededHistory(superseded.get(record.rootId) ?? [], priorTokens);
          const { bridgeSupersededTokens: _tokens, bridgeSupersededTokenSeen: _seen, ...recordFields } = authority;
          const admitted = { ...recordFields, ...incarnation,
            ...(history.tokens.length > 0 ? { bridgeSupersededTokens: history.tokens } : {}),
            ...(Object.keys(history.seen).length > 0 ? { bridgeSupersededTokenSeen: history.seen } : {}) };
          hosts.set(record.id, admitted);
          wanted.set(keyFor(HOST_PREFIX, record.id), {
            value: { ...admitted, updatedAt: now, expiresAt: until, remoteHost: relayed ? record.remoteHost : this.peer,
              ...(sampled ? { mirrorLease: 1 } : {}) },
            identity: authority.identity,
          });
          // The lease carries the same age floor as the host, including lease-only authority.
          leases.push({ id: record.id, rootId: record.rootId, identityId: record.identity.id, ...incarnation,
            ...(history.tokens.length > 0 ? { bridgeSupersededTokens: history.tokens } : {}),
            ...(Object.keys(history.seen).length > 0 ? { bridgeSupersededTokenSeen: history.seen } : {}),
            // Keep the bounded sources' first-seen evidence until the file effect completes;
            // otherwise an evicted duplicate could reenter from disk with a later ordinal.
            historySeenFloor: history.firstSeen,
            updatedAt: renewedAt, expiresAt: until, ...(mirror ? { mirrorLease: 1, mirror } : {}) });
        }
        for (const participant of presence.participants) {
          if (preservedRoots.has(participant.rootId) || skippedRoots.has(participant.rootId)) continue;
          const owner = hosts.get(participant.ownerHostId);
          if (!owner || participant.kind !== "root" || own.has(participant.id)) continue;
          if (remoteHostOf(participant) !== undefined && (!fromHub || participant.bridgeVia !== this.peer ||
              participant.remoteHost !== owner.remoteHost)) continue;
          if (owner.id !== participant.id || owner.identity.id !== participant.ownerIdentityId || owner.rootId !== participant.rootId) continue;
          const key = keyFor(PARTICIPANT_PREFIX, participant.id);
          const value = { ...participant, remoteHost: participant.remoteHost ?? this.peer };
          // smarty-dev#13645: never write a mirror row this host's own participant directory refuses.
          // Every reader would drop it and publish one malformed-mirror refusal per row; thousands of
          // those single-event appends crowd the event log while a first mirror catches up.
          if (!readsParticipant({ key, value, version: 0, updatedAt: now, updatedBy: owner.identity })) {
            unreadableParticipants.add(participant.id);
            continue;
          }
          wanted.set(key, { value, identity: owner.identity });
        }
        const mirrored = new Map([...hostEntries, ...participantEntries].map((entry) => [entry.key, entry]));
        const ops: MeshBatchOperation[] = [];
        for (const [key, { value, identity }] of wanted) {
          const existing = mirrored.get(key);
          // An unrelated participant may not overwrite a protected row by claiming its key
          // with a different root/owner. Retained hosts alone may update their own liveness.
          if (existing && isObject(existing.value) && typeof existing.value.rootId === "string" &&
            (preservedRoots.has(existing.value.rootId) || skippedRoots.has(existing.value.rootId)) &&
            (key.startsWith(PARTICIPANT_PREFIX) || existing.value.rootId !== value.rootId)) continue;
          // Never replace a native record, or another bridge's mirror (anti-spoofing); a native may be
          // only in its own file (smarty-dev#2004).
          if (existing && mirrorLinkOf(existing.value) !== this.peer) continue;
          if (participantFiles.present(key)) continue;
          if (
            existing && isObject(existing.value) && settled(existing.value) === settled(value) &&
            contentDigest(existing.updatedBy) === contentDigest(identity) &&
            (key.startsWith(HOST_PREFIX)
              ? typeof existing.value.updatedAt !== "number" || now - existing.value.updatedAt < STATE_LEASE_RENEW_MS
              : existing.value.updatedAt === value.updatedAt)
          ) continue;
          if (halted()) return undefined;
          ops.push({ kind: "put", key, value, identity, ifVersion: view.version(key), onConflict: "skip" });
        }
        if (!partial) for (const [key, { value, version }] of mirrored) {
          if (halted()) return undefined;
          if (wanted.has(key) || mirrorLinkOf(value) !== this.peer) continue;
          // Skipped roots and retained-owner renewals preserve existing participant bytes.
          // Neither unusable liveness nor ignored tokenless input is withdrawal evidence.
          if (isObject(value) && typeof value.rootId === "string" &&
            (skippedRoots.has(value.rootId) || preservedRoots.has(value.rootId))) continue;
          if (key.startsWith(HOST_PREFIX) && isObject(value) && typeof value.id === "string") {
            const gone = hostOf(key, value);
            removed.push(gone
              ? { key, id: gone.id, version, rootId: gone.rootId, identityId: gone.identity.id, ...incarnationOf(gone) }
              : { key, id: value.id, version });
          }
          ops.push({ kind: "delete", key, ifVersion: version, onConflict: "skip" });
        }
        // A handoff a native voided goes in this commit: the void lasts if that native leaves again.
        if (!partial) for (const entry of scan.voided) ops.push({ kind: "delete", key: entry.key, ifVersion: entry.version, onConflict: "skip" });
        return { ops, leases, removed, judged: livenessSensitive
          ? { livenessWindow: leaseLivenessWindow(scan.leases, scan.now) } : {} };
    };
    // Cap sampled authority at its ORIGINAL translated source deadline after any wait. A sample
    // that expired meanwhile stays expired; committing it renews neither its observation nor its
    // authority (#10068; independent review P2). A changed host row carries the lease's deadline.
    const capSampled = (result: NonNullable<ReturnType<typeof compute>>): { ops: MeshBatchOperation[]; leases: BridgeLease[] } => {
      const deadlines = new Map<string, number>();
      const capped = result.leases.map(lease => {
        const sample = lease.mirror;
        if (!sample) return lease;
        const origin = sample.observedAt + Math.min(BRIDGE_LEASE_MS, sample.sourceExpiresAt - sample.sourceObservedAt);
        const until = Math.min(lease.expiresAt, origin);
        deadlines.set(keyFor(HOST_PREFIX, lease.id), until);
        return { ...lease, expiresAt: until };
      });
      const ops = deadlines.size === 0 ? result.ops : result.ops.map(op => {
        const until = op.kind === "put" ? deadlines.get(op.key) : undefined;
        return op.kind === "put" && until !== undefined && isObject(op.value)
          ? { ...op, value: { ...op.value, expiresAt: until } } : op;
      });
      return { ops, leases: capped };
    };
    const leaseEffects = (renewals: readonly BridgeLease[]): CommitOutboxEffect[] =>
      renewals.map(lease => ({ kind: "lease", key: `lease:${lease.id}`, payload: lease }));
    // smarty-dev#13645 P2-b: a pass that writes no state row has no COMMIT for namespace custody
    // to protect. Plan once on a committed snapshot WITHOUT the namespace gates. When that plan only
    // renews the leases of unchanged rows, stage the renewals non-durably (main's lease-only
    // semantics: a crash loses a renewal and leaves the earlier-expiring lease, fail closed) and
    // apply each under its own host gate, where #applyLease rereads the owner row and writes by
    // exact file version. Any row write, omission, voided handoff, refusal, halt or backend without
    // a revision view falls through: its inputs are captured again under the gates before COMMIT.
    // A side's first pass installs its rows, so it skips this probe rather than plan the fleet twice.
    // Handoff rows (a void depends on liveness at COMMIT) and unconfirmed outbox rows of this scope
    // (replay and retirement commit) also take the transaction path below.
    //
    // smarty-dev#13645 (re-audit P1-2; WIP 5 delta audit F2): stale-incarnation discovery is lock-free on
    // EVERY pass, backend and side, as on main: main decided it in its lock-free early plan or else first
    // inside its transaction, behind only the waiting writer lock, and always before recovery could touch
    // a lease file (main bridge.ts:1834-1838, 1872-1881). A stale instance is fenced on its next pass even
    // while its successor's custody pass or effects hold the participant and lease gates this pass needs.
    // SQLite reads one committed revision view; the file and shadow backends read one fresh parse of their
    // atomically replaced state.json. Only a stale refusal and this pass's skip decisions (monotonic within
    // a pass, as from main's early plan) are taken from it: every plan is made again on a custody snapshot.
    const committed = halted() ? undefined : this.store.stateRevision() !== undefined ? this.store.stateView() : undefined;
    const lockFreeView = committed?.view ?? (halted() ? undefined : committedStateView(this.store));
    const recovering = !partial && !this.#recovered;
    const probeEligible = (view: MeshBatchView | undefined): boolean => this.#hasCommittedPass && !halted() &&
      view !== undefined && view.listAll(BRIDGE_HANDOFF_PREFIX).length === 0 && !this.#outbox.hasUnconfirmed();
    const staleCheck = (view: MeshBatchView): void => {
      try { compute(view, participantFileSnapshot(this.store.root), false); }
      catch (error) { if (error instanceof BridgeStaleIncarnationError) throw error; }
    };
    // A lease-only pass has no transaction to roll back: when one of its effects, under its host gate,
    // found newer lease authority than its plan saw (a successor's token superseding this one), decide
    // stale incarnation again on a fresh lock-free view in this same pass, as main's in-fence lease
    // recheck refused it before COMMIT, rather than leaving the instance unfenced until its next pass.
    const refuseIfSupersededOnDisk = (): void => {
      if (!this.#leaseAuthorityAhead || final || halted()) return;
      this.#leaseAuthorityAhead = false;
      const view = this.store.stateRevision() !== undefined ? this.store.stateView()?.view : committedStateView(this.store);
      if (view) staleCheck(view);
    };
    // Without a recovery, the lease-only probe's own lock-free plan on this same view is the check.
    const probing = !recovering && probeEligible(committed?.view);
    if (lockFreeView && !probing) staleCheck(lockFreeView);
    let probe = probing ? committed : undefined;
    // Effects this pass's recovery ran: their rows retire in this pass's first durable batch, as main's
    // replay made its batch durable and retired them in the same COMMIT.
    let recoveredEffects = 0;
    if (recovering) {
      // Replay a committed outbox outside the SQLite writer lock: after the stale refusal above and
      // with this pass's skipped roots retained (their pending rows stay stored and unrun), as main's
      // in-transaction replay. Its file effects are idempotent; rows stay durable until retired.
      this.#skippedRoots = skippedRoots;
      // Its handlers reread rows fresh under each effect's gate, so the pass's lock-free view serves, and
      // this pass's durable batches retire the rows that ran: no extra transaction per 64 rows (main
      // replayed and retired inside its one transaction).
      try { recoveredEffects = await this.#outbox.recover(halted, { ...(lockFreeView ? { view: lockFreeView } : {}), deferRetire: true }); }
      finally { this.#skippedRoots = undefined; }
      // Recovery writes lease files only; a probe plans on the same snapshot while no host, participant
      // or handoff row changed since. A recovery that ran effects takes the transaction path instead,
      // whose first batch retires their rows.
      if (committed && recoveredEffects === 0 && probeEligible(committed.view)) {
        probe = this.store.stateUnchangedSince(committed.revision, HELD_STATE_PREFIXES) ? committed : this.store.stateView();
      }
    }
    if (probe) {
      let probed: ReturnType<typeof compute> | undefined;
      // The consulted lease authority this lease-only plan is made on (main read it again in its fence).
      const consultedBefore = incomingAuthorityIds.size > 0 ? hostLeaseAuthorityStamp(this.store.root, incomingAuthorityIds) : undefined;
      try { probed = compute(probe.view, participantFileSnapshot(this.store.root), false); }
      catch (error) {
        // A newer incarnation's committed evidence is final: fence now, not after winning custody.
        if (error instanceof BridgeStaleIncarnationError) throw error;
        probed = undefined; // Other refusals are decided again on the custody snapshot below.
      }
      if (probed && probed.ops.length === 0 && probed.removed.length === 0 && !halted()) {
        const renewals = this.#outbox.plan();
        const sampled = capSampled(probed).leases;
        leases = sampled.length < 2 ? sampled : byDiskDeadline(diskLeaseDeadlines(this.store.root), sampled);
        renewals.stage([], leaseEffects(leases));
        this.#skippedRoots = skippedRoots;
        // Every effect of this plan is a non-durable renewal of an unchanged row, and no recovery ran.
        this.#renewalOnly = renewalSkips && recoveredEffects === 0
          ? new Set(leases.filter(lease => !tokenlessInput.has(lease.id))) : undefined;
        this.#leaseAuthorityAhead = false;
        try {
          this.#outbox.pruneDone();
          // A renewal whose host gate is busy rejects this pass (retryable); the next pass renews it.
          await renewals.runAsync(probe.view, halted, { surfaceBusyCustody: true });
        } finally { this.#skippedRoots = undefined; this.#renewalOnly = undefined; }
        // A lease touching an incoming id that moved after this plan (another host id of the same root,
        // whose file no renewal here reads) is decided again in this pass, as main's in-fence digest of
        // every consulted lease refused it before its COMMIT. One cached lease read, outside any lock.
        if (consultedBefore !== undefined && hostLeaseAuthorityStamp(this.store.root, incomingAuthorityIds) !== consultedBefore) {
          this.#leaseAuthorityAhead = true;
        }
        refuseIfSupersededOnDisk();
        if (!final) {
          this.#hasCommittedPass = true;
          if (!partial) this.#recovered = true;
        }
        reportUnreadable();
        return;
      }
    }
    type CachedMirrorPlan = {
      revision: string;
      participantDirectoryStamp: string;
      participantAuthorityStamp: string;
      handoffSensitive: boolean;
      leaseStamp: string;
      leaseAuthorityStamp: string;
      /** The ids leaseAuthorityStamp was taken over (undefined: every lease, with a handoff row), and the
       * time its native judgments were made at: every recheck of this plan uses the same scope. */
      leaseAuthorityIds: ReadonlySet<string> | undefined;
      leaseJudgedAt: number | undefined;
      livenessWindow: ReturnType<typeof leaseLivenessWindow> | undefined;
      remainingOps: MeshBatchOperation[];
      leases: BridgeLease[];
      removed: NonNullable<ReturnType<typeof compute>>["removed"];
      ownVersions: Map<string, number>;
      ignoredStateKeys: ReadonlySet<string>;
    };
    // While no host, participant or handoff row (the only rows compute reads) changed since, the first
    // custody plan reuses the lock-free snapshot (one snapshot per pass, as main). Its participant and
    // lease inputs are still read under custody, and the change feed still validates those rows from
    // that revision through COMMIT.
    let preflightSnapshot: ReturnType<MeshStore["stateView"]> = probe ?? committed;
    const custodySnapshot = (revision: string | undefined): ReturnType<MeshStore["stateView"]> => {
      const reused = preflightSnapshot;
      preflightSnapshot = undefined;
      return reused && revision !== undefined && (reused.revision === revision ||
        this.store.stateUnchangedSince(reused.revision, HELD_STATE_PREFIXES)) ? reused : this.store.stateView();
    };
    let cachedPlan: CachedMirrorPlan | undefined;
    let effectBusy: { error: unknown } | undefined;
    let retiredRecovery = false;
    // The exact payloads staged as non-durable renewals of unchanged rows in committed batches.
    const renewalOnly = new Set<object>();
    // Renewal ordering input, read once per pass before its first state transaction, never inside a prepare.
    let orderingDeadlines: ReadonlyMap<string, number> | undefined;
    const custodyAuthorityIds = new Set(incomingAuthorityIds);
    for (const entry of lockFreeView ? lockFreeView.listAll(BRIDGE_HANDOFF_PREFIX) : this.store.listAll(BRIDGE_HANDOFF_PREFIX)) {
      const handoff = bridgeHandoffOf(entry);
      if (handoff) custodyAuthorityIds.add(handoff.id);
    }
    // Hold only the additions gates and file receipts that can affect these incoming identities.
    // Unrelated native heartbeat files remain writable while all mirror batches share this plan.
    // A pass with no incoming id and no handoff row (an empty presence: this link's own omissions)
    // reads no participant file or lease for any decision, so it takes no directory custody, as main
    // took none; its unlease effects still run under their own host gates.
    const withMirrorCustody = (operation: () => Promise<void>): Promise<void> => custodyAuthorityIds.size === 0 ? operation()
      : withParticipantFileDirectoryCustody(this.store,
        () => withHostLeaseDirectoryCustody(this.store, operation, custodyAuthorityIds, { yieldTurns: this.yieldTurns }),
        custodyAuthorityIds, { yieldTurns: this.yieldTurns });
    await withMirrorCustody(async () => {
    for (;;) {
      let retries = 0;
      let more = false;
      let committedView: MeshBatchView | undefined;
      let plan: ReturnType<CommitOutbox["plan"]> | undefined;
      // The unchanged rows' non-durable renewals, staged with the pass's last state batch.
      let renewalPlan: ReturnType<CommitOutbox["plan"]> | undefined;
      let stagedKeys: string[] = [];
      let stagedRenewals: BridgeLease[] = [];
      let batchStateOps: MeshBatchOperation[] = [];
      let activePlan: CachedMirrorPlan | undefined;
      for (;;) {
        if (retries >= MIRROR_PLAN_ATTEMPTS) throw new MeshSnapshotRetriesExhaustedError(retries);
        committedView = undefined;
        stagedKeys = [];
        stagedRenewals = [];
        more = false;
        renewalPlan = undefined;
        plan = this.#outbox.plan();
        this.#skippedRoots = skippedRoots;
        try {
          // Stable cross-namespace order: participant namespace and relevant key receipts,
          // then host-lease additions and relevant per-host receipts.
          {
            const filesStamp = meshDirectoryStamp(this.store.root, "participants");
            let files = cachedPlan ? undefined : participantFileSnapshot(this.store.root);
            let participantAuthority = cachedPlan?.participantAuthorityStamp ?? (files ? participantAuthorityStamp(files) : undefined);
            const currentRevision = this.store.stateRevision();
            let early = cachedPlan && currentRevision !== undefined ? undefined : custodySnapshot(currentRevision);
            let handoffEntries = early?.view.listAll(BRIDGE_HANDOFF_PREFIX) ?? [];
            let judgesLeaseLiveness = cachedPlan?.handoffSensitive ?? (early !== undefined && handoffEntries.length > 0);
            const leaseAuthorityIds = new Set(custodyAuthorityIds);
            for (const entry of handoffEntries) {
              const handoff = bridgeHandoffOf(entry);
              if (handoff) leaseAuthorityIds.add(handoff.id);
            }
            const leaseStampBefore = currentRevision !== undefined || early ? hostLeaseDirectoryStamp(this.store.root) : undefined;
            // A moved lease directory stamp re-reads the cached plan's own consulted lease authority
            // (it compared the stored stamp with itself, so any lease change was accepted).
            const leaseAuthority = cachedPlan && leaseStampBefore !== cachedPlan.leaseStamp
              ? hostLeaseAuthorityStamp(this.store.root, cachedPlan.leaseAuthorityIds, cachedPlan.leaseJudgedAt) : undefined;
            const cacheStillOwnsState = currentRevision !== undefined && cachedPlan !== undefined && participantAuthority !== undefined &&
              cachedPlan.participantAuthorityStamp === participantAuthority &&
              (cachedPlan.leaseStamp === leaseStampBefore || (leaseAuthority !== undefined &&
                cachedPlan.leaseAuthorityStamp === leaseAuthority)) &&
              this.store.stateUnchangedSince(cachedPlan.revision, HELD_STATE_PREFIXES,
                { ignore: cachedPlan.ignoredStateKeys, versions: cachedPlan.ownVersions }) &&
              (!judgesLeaseLiveness || leaseLivenessUnchanged(cachedPlan.livenessWindow, this.now()));
            if (!cacheStillOwnsState && !early && currentRevision !== undefined) {
              const snapshot = this.store.stateView();
              if (snapshot) {
                early = snapshot;
                handoffEntries = early.view.listAll(BRIDGE_HANDOFF_PREFIX);
                judgesLeaseLiveness = handoffEntries.length > 0;
                for (const entry of handoffEntries) {
                  const handoff = bridgeHandoffOf(entry);
                  if (handoff) leaseAuthorityIds.add(handoff.id);
                }
                if (!files) files = participantFileSnapshot(this.store.root);
                participantAuthority = participantAuthorityStamp(files);
              }
            }
            const planRevision = early?.revision ?? currentRevision;
            // The consulted lease authority this plan is made on, over its final id set (handoffs included).
            // A replan measures it again: reusing the earlier plan's stamp would make every later recheck
            // compare the current leases with authority this plan never read.
            const authorityScope = judgesLeaseLiveness ? undefined : leaseAuthorityIds;
            const judgedAt = judgesLeaseLiveness ? this.now() : undefined;
            const leaseAuthorityBefore = cacheStillOwnsState && cachedPlan ? cachedPlan.leaseAuthorityStamp
              : planRevision !== undefined ? hostLeaseAuthorityStamp(this.store.root, authorityScope, judgedAt) : "unknown";
            const planned = planRevision !== undefined && !halted()
              ? cacheStillOwnsState ? undefined : compute(early!.view, files!, judgesLeaseLiveness)
              : undefined;
            const leaseStampAfter = planRevision !== undefined ? hostLeaseDirectoryStamp(this.store.root) : undefined;
            const leaseAuthorityAfter = !cacheStillOwnsState && leaseStampBefore !== leaseStampAfter
              ? hostLeaseAuthorityStamp(this.store.root, authorityScope, judgedAt) : leaseAuthorityBefore;
            if (planRevision !== undefined && (cacheStillOwnsState || planned) &&
              (leaseStampBefore === undefined || (leaseStampBefore !== leaseStampAfter && leaseAuthorityBefore !== leaseAuthorityAfter))) {
              throw new MirrorPlanStale();
            }
            const leaseStamp = planRevision !== undefined && (cacheStillOwnsState || planned) ? leaseStampAfter : undefined;
            if (cacheStillOwnsState && cachedPlan) {
              activePlan = cachedPlan;
              cachedPlan.participantDirectoryStamp = filesStamp;
            } else if (planRevision !== undefined && planned && leaseStamp !== undefined) {
              const { ops: cachedOps, leases: cachedLeases } = capSampled(planned);
              cachedPlan = activePlan = { revision: planRevision,
                participantDirectoryStamp: filesStamp, participantAuthorityStamp: participantAuthority ?? "unknown",
                handoffSensitive: judgesLeaseLiveness, leaseStamp,
                leaseAuthorityStamp: leaseAuthorityAfter,
                leaseAuthorityIds: authorityScope && new Set(authorityScope), leaseJudgedAt: judgedAt,
                livenessWindow: judgesLeaseLiveness ? planned.judged.livenessWindow : undefined,
                remainingOps: [...cachedOps], leases: cachedLeases, removed: planned.removed,
                ownVersions: new Map(), ignoredStateKeys: unrelatedMirrorStateKeys(early!.view, custodyAuthorityIds) };
            }
            // First audit P1 fix: the stamps stay a fail-closed recheck while the gates are held. A lease
            // writer outside these gates (an older release, a raw tool) that moved this plan's consulted
            // lease authority after planning rolls the batch back and replans, as main's in-fence digest
            // did. One directory stat while nothing moved; the consulted leases only when it did.
            const consultedLeasesUnchanged = (planned: CachedMirrorPlan): boolean => {
              const stamp = hostLeaseDirectoryStamp(this.store.root);
              return stamp !== undefined && (stamp === planned.leaseStamp ||
                hostLeaseAuthorityStamp(this.store.root, planned.leaseAuthorityIds, planned.leaseJudgedAt) === planned.leaseAuthorityStamp);
            };
            const deadlines = orderingDeadlines ??= diskLeaseDeadlines(this.store.root);
            await this.store.writeBatch({
              identity: this.#identity(),
              lockClass: "bridge",
              lockTiming: planRevision !== undefined
                ? { operation: "bridge-presence-mirror", preparePhase: "mirror-revalidate", commitPhase: "mirror-commit" }
                : { operation: "bridge-presence-mirror", phase: "mirror-fallback" },
              ops: [],
              prepare: (view) => {
                if (halted()) return plan!.stage([], []);
                const sameFiles = planRevision !== undefined || meshDirectoryStamp(this.store.root, "participants") === filesStamp;
                let current = activePlan;
                if (planRevision !== undefined) {
                  if (!current || !sameFiles || !this.store.stateUnchangedSince(planRevision, HELD_STATE_PREFIXES,
                    { ignore: current.ignoredStateKeys, versions: new Map() }) ||
                    leaseStamp === undefined || !consultedLeasesUnchanged(current) ||
                    (judgesLeaseLiveness && !leaseLivenessUnchanged(current.livenessWindow, this.now()))) throw new MirrorPlanStale();
                } else {
                  const participantFiles = sameFiles ? (files ?? participantFileSnapshot(this.store.root))
                    : participantFileSnapshot(this.store.root);
                  const result = compute(view, participantFiles, false);
                  if (!result) return plan!.stage([], []);
                  const { ops: cachedOps, leases: cachedLeases } = capSampled(result);
                  current = { revision: "", participantDirectoryStamp: filesStamp,
                    participantAuthorityStamp: participantAuthority ?? "unknown", handoffSensitive: false,
                    leaseStamp: "", leaseAuthorityStamp: "unknown", leaseAuthorityIds: new Set(), leaseJudgedAt: undefined,
                    livenessWindow: undefined,
                    remainingOps: [...cachedOps], leases: cachedLeases, removed: result.removed,
                    ownVersions: new Map(), ignoredStateKeys: new Set() };
                  activePlan = current;
                }
                if (!current) return plan!.stage([], []);
                leases = current.leases;
                removed = current.removed;
                const fullOps = current.remainingOps;
                const stateOps = fullOps.slice(0, mirrorStateBatchSize);
                batchStateOps = stateOps;
                const stateKeys = new Set(stateOps.map(op => op.key));
                let batchLeases = leases.filter(lease => stateKeys.has(keyFor(HOST_PREFIX, lease.id)) &&
                  !stagedEffects.has(`lease:${lease.id}`));
                const batchUnleases = removed.filter(gone => stateKeys.has(gone.key) &&
                  !stagedEffects.has(`unlease:${gone.key}`));
                // Once every row write/removal has committed, the unchanged rows' renewals are
                // staged together and non-durably (main's lease-only semantics; nothing to COMMIT).
                // New and changed rows' lease effects stay durable in their rows' commit above.
                const durableBatch = recoveredEffects > 0 && !retiredRecovery;
                if (stateOps.length === 0) batchLeases = byDiskDeadline(deadlines, leases.filter(lease => !stagedEffects.has(`lease:${lease.id}`)));
                // The LAST state batch also stages those renewals, on a second (non-durable) plan in this
                // same transaction, rather than opening one more empty transaction (.lock on file) for
                // them: a pass that fits one batch takes one write lock, as main did.
                const batchLeaseKeys = new Set(batchLeases.map(lease => `lease:${lease.id}`));
                const tailRenewals = stateOps.length > 0 && fullOps.length <= stateOps.length
                  ? byDiskDeadline(deadlines, leases.filter(lease => !stagedEffects.has(`lease:${lease.id}`) &&
                    !batchLeaseKeys.has(`lease:${lease.id}`))) : [];
                // Only effects staged without a durable row: the tail plan, and a no-row batch outside recovery.
                stagedRenewals = [...(stateOps.length === 0 && !durableBatch ? batchLeases : []), ...tailRenewals];
                renewalPlan = undefined;
                if (tailRenewals.length > 0) {
                  renewalPlan = this.#outbox.plan();
                  renewalPlan.stage([], leaseEffects(tailRenewals));
                }
                const batchEffects: CommitOutboxEffect[] = [
                  ...leaseEffects(batchLeases),
                  ...batchUnleases.map(gone => ({ kind: "unlease", key: `lease:${gone.id}`, payload: gone })),
                ];
                stagedKeys = [
                  ...batchLeases.map(lease => `lease:${lease.id}`),
                  ...tailRenewals.map(lease => `lease:${lease.id}`),
                  ...batchUnleases.map(gone => `unlease:${gone.key}`),
                ];
                const batchEffectKeys = new Set(stagedKeys);
                more = fullOps.length > stateOps.length ||
                  leases.some(lease => !stagedEffects.has(`lease:${lease.id}`) && !batchEffectKeys.has(`lease:${lease.id}`)) ||
                  removed.some(gone => !stagedEffects.has(`unlease:${gone.key}`) && !batchEffectKeys.has(`unlease:${gone.key}`));
                const staged = plan!.stage(stateOps, batchEffects, { maxRetire: MIRROR_RETIRE_BATCH_SIZE,
                  ...(durableBatch ? { durable: true } : {}) });
                return staged.filter(op => {
                  if (op.kind !== "delete" || !op.key.startsWith(this.#outbox.prefix)) return true;
                  const row = view.get(op.key)?.value;
                  return !isObject(row) || !isObject(row.payload) || typeof row.payload.rootId !== "string" ||
                    !skippedRoots.has(row.payload.rootId);
                });
              },
              ...(planRevision !== undefined && activePlan ? { beforeCommit: () => {
                if (leaseStamp === undefined ||
                  (judgesLeaseLiveness && !leaseLivenessUnchanged(activePlan!.livenessWindow, this.now()))) throw new MirrorPlanStale();
              } } : {}),
              commitOutbox: ({ view, results }) => {
                committedView = view;
                if (!activePlan) return;
                const applied = new Map(results.filter(result => result.applied).map(result => [result.key, result.version]));
                for (const op of batchStateOps) {
                  const version = applied.get(op.key);
                  if (version !== undefined) activePlan.ownVersions.set(op.key, version);
                }
              },
            });
            if (activePlan && planRevision !== undefined) {
              const committedRevision = this.store.stateRevision();
              if (committedRevision === undefined || !this.store.stateUnchangedSince(
                activePlan.revision, HELD_STATE_PREFIXES,
                { ignore: activePlan.ignoredStateKeys, versions: activePlan.ownVersions })) throw new MirrorPlanStale();
              activePlan.revision = committedRevision;
              activePlan.ownVersions.clear();
            }
          }
          if (activePlan) activePlan.remainingOps = activePlan.remainingOps.slice(batchStateOps.length);
          break;
        } catch (error) {
          this.#skippedRoots = undefined;
          if (error instanceof MirrorPlanStale || isMeshLockTimeout(error)) {
            retries += 1;
            // A stale plan replans at once, as main; only a busy writer yields a turn before retrying.
            if (retries < MIRROR_PLAN_ATTEMPTS && isMeshLockTimeout(error)) await new Promise<void>(resolve => setImmediate(resolve));
            continue;
          }
          throw error;
        } finally {
          this.#skippedRoots = undefined;
        }
      }
      if (committedView) retiredRecovery = true;
      if (committedView && plan) pendingEffects.push({ plan, view: committedView });
      if (committedView && renewalPlan) pendingEffects.push({ plan: renewalPlan, view: committedView });
      if (halted()) break;
      for (const key of stagedKeys) stagedEffects.add(key);
      if (committedView) for (const lease of stagedRenewals) if (!tokenlessInput.has(lease.id)) renewalOnly.add(lease);
      if (!more) break;
      // P2-b: a real event-loop turn after each FULL state batch of a large pass. A pass that fits one
      // batch stages its remaining renewals at once, as main did, with no timer turn in between.
      if (batchStateOps.length >= mirrorStateBatchSize) await new Promise<void>(resolve => setImmediate(resolve));
    }
    });
    if (!halted()) {
      // Effects are durable in the row commits above. Apply each batch's effects only after the
      // last topology batch; the stored views keep per-batch stamp checks, and runAsync yields
      // between bounded effect batches without an extra state transaction or early retirement.
      this.#skippedRoots = skippedRoots;
      this.#renewalOnly = renewalSkips && recoveredEffects === 0 ? renewalOnly : undefined;
      this.#leaseAuthorityAhead = false;
      try {
        this.#outbox.pruneDone();
        for (const pending of pendingEffects) {
          if (halted()) break;
          // re-audit P2-1: an effect whose zero-wait gate was busy (another link's pass, the reaper,
          // a native addition) stays pending in the outbox. Attempt every batch's effects, then
          // reject the pass with that retryable MeshLockTimeout so the caller's readiness barrier
          // does not pass with a lease missing; the backed-off retry renews or replays it.
          try { await pending.plan.runAsync(pending.view, halted, { surfaceBusyCustody: true }); }
          catch (error) { if (!isMeshLockTimeout(error)) throw error; effectBusy ??= { error }; }
        }
      } finally { this.#skippedRoots = undefined; this.#renewalOnly = undefined; }
      refuseIfSupersededOnDisk();
    }
    if (!final) {
      this.#hasCommittedPass = true;
      // A complete committed pass ends recovery; partial passes cannot certify pending omissions.
      if (!partial) this.#recovered = true;
    }
    reportUnreadable();
    if (effectBusy && !halted()) throw effectBusy.error;
    if (!final && !partial && !halted()) this.#pruneElidedSamples();
  }

  /** After a successful complete pass that took the state-transaction path, keep an elided sample only for a lease
   * this link still holds as the same incarnation whose file is still on disk (the one case #asElided serves). A
   * file that is already missing, replaced or reaped elsewhere, or a row that is gone, never reaches a write or the
   * removal path that forgets it, so reconcile here: the cache stays within the current membership. The lease-only
   * probe path returns before this; it removes no row, and a pass that drops a host always takes this path. */
  #pruneElidedSamples(): void {
    for (const [id, elided] of this.#elidedSamples) {
      const entry = this.store.get(keyFor(HOST_PREFIX, id), { fresh: true });
      const held = entry && mirrorLinkOf(entry.value) === this.peer ? hostOf(entry.key, entry.value) : undefined;
      const onDisk = held ? readHostLeaseCurrent(this.store.root, id) : undefined;
      const same = (a: { startedAt?: number; incarnationToken?: string }) =>
        a.startedAt === elided.startedAt && a.incarnationToken === elided.incarnationToken;
      if (!held || !onDisk || !same(held) || !same(onDisk)) this.#elidedSamples.delete(id);
    }
  }

  // Independent watch renewals must not mutate a full mirror pass's authority-recheck latch.
  #applyLease(lease: BridgeLease, replay: boolean, markAuthorityAhead = true): void {
    // The target lease gate is held by CommitOutbox. This fresh row/version and the staged row
    // stamp are checked after custody, never on the pre-commit snapshot.
    const renewalOnly = markAuthorityAhead && !replay && this.#renewalOnly?.has(lease) === true;
    lease = this.#asElided(lease);
    const key = keyFor(HOST_PREFIX, lease.id);
    const entry = this.store.get(key, { fresh: true });
    const held = entry && mirrorLinkOf(entry.value) === this.peer ? hostOf(entry.key, entry.value) : undefined;
    if (!held || held.identity.id !== lease.identityId || held.rootId !== lease.rootId) return;
    // Only the incarnation the lease was planned for: an overlapping writer may have installed a
    // replacement mirror (same id, root and identity, new start/token) since this batch committed,
    // and a stale effect must not overwrite its lease (pi-fabric#640 review round 2). A row of an
    // earlier release carries no incarnation and proves none: it is discarded, and a later pass
    // renews the lease of whichever mirror is held then (pi-fabric#640 review round 3).
    if (typeof lease.startedAt !== "number" || lease.startedAt !== held.startedAt ||
      lease.incarnationToken !== held.incarnationToken) return;
    // Every effect, including a pre-fix outbox replay, keeps the original sampled deadline.
    const sample = lease.mirror;
    const sourceDeadline = sample ? sample.observedAt +
      Math.min(BRIDGE_LEASE_MS, sample.sourceExpiresAt - sample.sourceObservedAt) : undefined;
    if (sourceDeadline !== undefined) lease = { ...lease, expiresAt: Math.min(lease.expiresAt, sourceDeadline) };
    const onDisk = readHostLeaseCurrent(this.store.root, lease.id);
    // re-audit P2-3: a native may claim its lease file before it publishes its host row, so the row
    // still reads mirror-owned here. Under this gate, never replace a live native lease (writer
    // census or Main session; a mirror lease carries neither), nor a lease whose incarnation this
    // plan neither renews nor supersedes: that file is newer authority than the plan saw.
    // WIP 5 delta audit F1: only a root lease's plan lists the prior disk tokens it supersedes
    // (compute remembers root leases and own-link root rows). A non-root host (resident:<hash>,
    // runtime:<id>) keeps its id across restarts with a new token and its lease carries no history,
    // so the unknown-token clause would leave its T1 file forever. nativeLeaseLive alone closes the
    // P2-3 race: a native's claim carries a writer or session.
    if (onDisk && (nativeLeaseLive(onDisk, this.now()) || (!isNonRootHostId(lease.id, lease.rootId) &&
      onDisk.incarnationToken !== undefined && onDisk.incarnationToken !== lease.incarnationToken &&
      !bridgeSupersededTokensOf(lease.bridgeSupersededTokens).includes(onDisk.incarnationToken)))) {
      if (markAuthorityAhead) this.#leaseAuthorityAhead = true;
      return;
    }
    // A renewal-only effect whose sample expired while it waited (a saturated pass) writes nothing over a
    // same-incarnation file that already reads stale and already holds the merged supersession history (the
    // held row's included), as renewMirroredLeases skips one. Row changes and history repairs still write.
    if (renewalOnly && renewalSkip(lease, onDisk, this.now(), false,
      [{ tokens: held.bridgeSupersededTokens, seen: held.bridgeSupersededTokenSeen }]) === "expired") {
      this.#outcome.skippedExpired += 1;
      this.#rememberExpired(lease, onDisk);
      return;
    }
    // Recovery must not erase newer file authority while its state row is still catching up.
    if (onDisk?.rootId === lease.rootId) {
      // Disk history is local proof that this outbox token was superseded. An old recovery
      // effect must not restore it over newer on-disk authority.
      if (olderBridgeIncarnation(lease, bridgeSupersededTokensOf(onDisk.bridgeSupersededTokens))) {
        if (markAuthorityAhead) this.#leaseAuthorityAhead = true;
        return;
      }
      // A pending same-token effect may predate the disk's age floor even when it still
      // matches the held row. Leave that authority intact for recovery's recomputation.
      if (bridgeIncarnationWithFloor(lease, [onDisk]).startedAt !== incarnationOf(lease).startedAt) return;
    }
    // Keep newer observations, but never let a lease no-op skip history repair (#7397).
    const sameIncarnation = onDisk && onDisk.startedAt === lease.startedAt && onDisk.identityId === lease.identityId &&
      onDisk.rootId === lease.rootId && onDisk.incarnationToken === lease.incarnationToken;
    const history = mergeBridgeSupersededHistory([
      { tokens: held.bridgeSupersededTokens, seen: held.bridgeSupersededTokenSeen },
      { tokens: lease.bridgeSupersededTokens, seen: lease.bridgeSupersededTokenSeen },
      { seen: lease.historySeenFloor },
      ...(onDisk?.rootId === lease.rootId ? [{ tokens: onDisk.bridgeSupersededTokens, seen: onDisk.bridgeSupersededTokenSeen }] : []),
    ]);
    const keepDiskLease = sameIncarnation && onDisk && (
      (replay && (onDisk.mirror?.observedAt ?? onDisk.expiresAt) >= (sample?.observedAt ?? lease.expiresAt)) ||
      (sample ? (onDisk.mirror?.observedAt ?? -Infinity) >= sample.observedAt ||
        (onDisk.mirror?.sourceObservedAt === sample.sourceObservedAt &&
          onDisk.mirror.sourceUpdatedAt === sample.sourceUpdatedAt && onDisk.mirror.sourceExpiresAt === sample.sourceExpiresAt)
        // An older unsampled effect must retain the disk lease's whole sample, not just
        // its timestamps. Preserve legacy ordering before merging history (#1076/#7397).
        : onDisk.expiresAt > lease.expiresAt ||
          (onDisk.expiresAt === lease.expiresAt && onDisk.updatedAt >= lease.updatedAt)));
    let base = keepDiskLease ? { ...lease, ...onDisk } : sameIncarnation && onDisk && !sample ? {
      ...lease,
      updatedAt: Math.max(lease.updatedAt, onDisk.updatedAt),
      expiresAt: Math.max(lease.expiresAt, onDisk.expiresAt),
    } : lease;
    // Clamp the selected sample, including an inflated pre-fix disk image. Its observation and
    // deadline stay together: max(expiry) would revive a sampled origin after its deadline (#10068).
    if (base.mirror) base = { ...base, expiresAt: Math.min(base.expiresAt, base.mirror.observedAt +
      Math.min(BRIDGE_LEASE_MS, base.mirror.sourceExpiresAt - base.mirror.sourceObservedAt)) };
    const { historySeenFloor: _floor, bridgeSupersededTokens: _tokens, bridgeSupersededTokenSeen: _seen, ...leaseFields } = base;
    const repaired = { ...leaseFields,
      ...(history.tokens.length > 0 ? { bridgeSupersededTokens: history.tokens } : {}),
      ...(Object.keys(history.seen).length > 0 ? { bridgeSupersededTokenSeen: history.seen } : {}) };
    if (sameIncarnation && onDisk && onDisk.updatedAt === repaired.updatedAt && onDisk.expiresAt === repaired.expiresAt &&
        JSON.stringify(onDisk.mirror) === JSON.stringify(repaired.mirror) &&
        JSON.stringify(history.tokens) === JSON.stringify(bridgeSupersededTokensOf(onDisk.bridgeSupersededTokens)) &&
        JSON.stringify(history.seen) === JSON.stringify(bridgeSupersededSeenOf(onDisk.bridgeSupersededTokenSeen))) return;
    const current = this.store.get(key, { fresh: true });
    if (!entry || !current || current.version !== entry.version || mirrorLinkOf(current.value) !== this.peer) return;
    const currentHost = hostOf(current.key, current.value);
    if (!currentHost || currentHost.rootId !== lease.rootId || currentHost.identity.id !== lease.identityId ||
        currentHost.startedAt !== lease.startedAt || currentHost.incarnationToken !== lease.incarnationToken) return;
    // Exact file-version CAS under the same per-host gate; a superseding renewal cannot be
    // overwritten between the current-owner/version check and the atomic replacement.
    if (writeHostLeaseVersionIf(this.store.root, onDisk, repaired)) {
      this.#elidedSamples.delete(lease.id);
      if (markAuthorityAhead) this.#outcome.renewed += 1;
    }
  }

  async bridgedIds(after: number): Promise<BridgedIds> {
    this.recoveryReadCost = undefined;
    this.#ingressAbort.signal.throwIfAborted();
    if (!this.#recoveryReader) {
      const prefix = `${RELAY_RECEIPT_PREFIX}${encodeURIComponent(this.peer)}:`;
      this.#recoveryReader = this.store.createRecoveryReader(event => {
        const stamp = bridgeStampOf(event);
        if ((stamp?.via ?? stamp?.from) === this.peer) return stamp!.id;
        else if (isRelayReceipt(event)) {
          const key = event.id.startsWith(prefix) ? event.id : event.dedupeKey;
          if (key?.startsWith(prefix)) {
            try { return decodeURIComponent(key.slice(prefix.length)); } catch { /* malformed receipt grants no recovery */ }
          }
        }
        return undefined;
      }, this.#ingressAbort.signal);
    }
    try {
      const page = await this.#recoveryReader.read(after);
      // Retain completed work even if fencing wins this post-await publication boundary.
      this.recoveryReadCost = page.cost;
      this.#ingressAbort.signal.throwIfAborted();
      return { ids: page.ids, through: page.through, done: page.done };
    } catch (error) {
      if (error instanceof RecoveryReadError) {
        this.recoveryReadCost = error.cost;
        throw error.cause; // Preserve the public error/abort reason, not the internal envelope.
      }
      throw error;
    }
  }

}

/** An event refused at commit: its sender or target is no longer bound to this link. */
export class BridgeOwnershipError extends Error {}

export const FABRIC_BRIDGE_STALE_INCARNATION = "FABRIC_BRIDGE_STALE_INCARNATION";

/** Presence refused without changing the newer persisted root or its lease. */
export class BridgeStaleIncarnationError extends Error {
  override readonly name = "BridgeStaleIncarnationError";
  readonly code = FABRIC_BRIDGE_STALE_INCARNATION;
  readonly retryable = false;
  constructor(readonly rootId?: string, readonly hostId?: string) {
    super(`Bridge presence${rootId === undefined ? "" : ` for ${rootId}`}${hostId === undefined ? "" : ` (host ${hostId})`} has an older incarnation than persisted authority`);
  }
}

/** The shape and allow-list check a side applies to every event it is asked to publish. */
export const checkBridgePublish = (input: unknown): BridgePublish => {
  if (!isObject(input)) throw new Error("Bridge publish is not an object");
  const { topic, kind, from, to, text, data } = input;
  const principal = copyFabricPrincipal(input.principal);
  if (typeof topic !== "string" || typeof kind !== "string" || !isBridgedTopic({ topic, kind, to })) {
    throw new Error(`Bridge topic is not allowed: ${String(topic)}`);
  }
  if (!isIdentity(from)) throw new Error("Bridge publish has no sender identity");
  if (typeof to !== "string" || !to.trim()) throw new Error("Bridge publish has no recipient");
  if (text !== undefined && typeof text !== "string") throw new Error("Bridge publish text is not a string");
  if (!isObject(data) || !bridgeStampOf({ data })) throw new Error("Bridge publish has no bridge stamp");
  return {
    topic, kind, to,
    ...(principal ? { principal } : {}),
    from: { id: from.id, name: from.name, kind: from.kind, ...(typeof from.sessionId === "string" ? { sessionId: from.sessionId } : {}) },
    ...(text !== undefined ? { text } : {}),
    data: data as BridgePublish["data"],
  };
};

// ---------------------------------------------------------------------------------------------
// Stdio transport: one JSON request or response per line.

type RpcOp = "ping" | "hello" | "latestSequence" | "latestCursor" | "tail" | "read" | "presence" | "ingressLeases" | "publish" | "publishReceipt" | "publishBatch" | "publishReceiptTimes" | "mirror" | "bridgedIds";

export interface RpcRequest { id: number; op: RpcOp; args?: unknown }

/** Diagnostic class only: never used to grant authority or bypass publication fences. */
const rpcKind = (request: RpcRequest): string => {
  const singleton = request.op === "publish" || request.op === "publishReceipt";
  const batch = request.op === "publishBatch";
  const events = singleton ? [request.args] : batch && Array.isArray(request.args) ? request.args : [];
  if (events.length && events.every(event => isObject(event) && event.topic === "fabric.control.command")) return "control";
  if (events.length && events.every(event => isObject(event) && event.topic === "fabric.control.ack")) return "ack";
  return request.op === "mirror" || request.op === "presence" || request.op === "ingressLeases" ? request.op : events.length ? "publish" : "read";
};

export const bridgeRpcLines = (input: Readable, onLine: (line: string) => void, onEnd: (error?: Error) => void): void => {
  let buffered = "";
  input.setEncoding("utf8");
  input.on("data", (chunk: string) => {
    buffered += chunk;
    let newline: number;
    while ((newline = buffered.indexOf("\n")) >= 0) {
      const line = buffered.slice(0, newline);
      buffered = buffered.slice(newline + 1);
      if (line.length > MAX_RPC_LINE_BYTES) {
        // A complete line over the limit fails the transport too.
        input.destroy();
        onEnd(new Error("Bridge transport line is too long"));
        return;
      }
      if (line.trim()) onLine(line);
    }
    if (buffered.length > MAX_RPC_LINE_BYTES) {
      input.destroy();
      onEnd(new Error("Bridge transport line is too long"));
    }
  });
  input.on("end", () => onEnd());
  input.on("close", () => onEnd());
  input.on("error", (error) => onEnd(error));
};

/**
 * The remote end of the transport (`mesh-bridge agent`), run by the forced ssh command. It serves
 * only the side operations above against its own mesh, and applies the same allow-list and the
 * pinned peer name to everything it is asked to write. Resolves when the input ends.
 */
export const serveBridgeAgent = (side: StoreBridgeSide, input: Readable, output: Writable,
  debug?: (message: string) => void, receiptTime: () => number = () => Date.now()): Promise<void> =>
  new Promise((resolve) => {
    // As with run()'s independent directions (#9751), serialize only related work.
    // hello fences full topology snapshots. The read-only lease sample cannot mutate
    // membership, and waits behind neither the mirror nor the event publication FIFO.
    const queues = { topology: Promise.resolve(), traffic: Promise.resolve(), ingress: Promise.resolve() };
    const pending = debug ? { topology: 0, traffic: 0, ingress: 0 } : undefined;
    let closed = false;
    let unsubscribe: (() => void) | undefined;
    const dispose = (): void => {
      const close = unsubscribe;
      unsubscribe = undefined;
      close?.();
    };
    const finish = (): void => {
      const wasClosed = closed;
      closed = true;
      dispose(); // also dispose a subscription returned after a reentrant finish()
      if (wasClosed) return;
      void Promise.allSettled([queues.topology, queues.traffic]).then(() => { dispose(); resolve(); });
    };
    const outputClosed = (error?: unknown): void => {
      if (error !== undefined) {
        const code = (error as NodeJS.ErrnoException).code;
        if (code !== "EPIPE" && code !== "ERR_STREAM_DESTROYED") throw error;
      }
      if (closed) return;
      finish();
      input.destroy();
    };
    output.on("error", outputClosed);
    output.on("close", () => outputClosed());
    output.on("finish", () => outputClosed());
    if (output.writableEnded || output.destroyed) outputClosed(output.errored ?? undefined);
    const reply = (value: unknown): void => {
      if (closed || output.writableEnded || output.destroyed) return;
      try { output.write(`${JSON.stringify(value)}\n`); }
      catch (error) { outputClosed(error); }
    };
    bridgeRpcLines(
      input,
      (line) => {
        const receivedAt = receiptTime(); // Stdio receiver clock BEFORE worker/lane/lock waits.
        const queuedAt = debug ? performance.now() : 0;
        let request: RpcRequest;
        try {
          request = JSON.parse(line) as RpcRequest;
        } catch {
          reply({ id: null, ok: false, error: "Malformed bridge request" });
          return;
        }
        const lane = request?.op === "ingressLeases" ? "ingress" :
          request?.op === "hello" || request?.op === "presence" || request?.op === "mirror" ? "topology" : "traffic";
        // Requests ahead in THIS lane, including its in-service request; unrelated work
        // must not inflate a traffic queue depth while a topology service is held.
        const queueDepth = pending ? pending[lane]++ : 0;
        queues[lane] = queues[lane].then(async () => {
          if (closed) { if (pending) pending[lane]--; return; } // stdin ended while queued
          const startedAt = debug ? performance.now() : 0;
          let result: unknown;
          try {
            // Attach stdin listeners immediately, but prepare before the first hello/snapshot/write.
            // The store refuses rather than waits if a library caller already owns a bounded scope.
            await side.store.prepareLock();
            if (closed) { finish(); return; }
            if (request.op === "hello" && isObject(request.args) && request.args.changes === true && !unsubscribe) {
              // Unsolicited frames, never a hanging wait RPC ahead of publish.
              // This topology FIFO installs before hello's response and later snapshots.
              unsubscribe = side.subscribeChanges(
                (kind, relayOnly) => { if (!relayOnly) reply({ notification: "change", kind }); },
                (error) => {
                  reply({ notification: "failure", error: isMeshStateWalCap(error) ? meshDeferredSummary(error) : error.message });
                  input.destroy(error); finish();
                },
              );
              if (closed) { finish(); return; }
            }
            result = await dispatch(side, request, receivedAt);
            if (closed) { finish(); return; }
            reply({ id: request.id, ok: true, result });
          } catch (error) {
            if (isIdempotencyKeyReused(error)) {
              // Exact code only; never forward the store's key, causes or payload.
              reply({ id: request.id, ok: false, code: FABRIC_IDEMPOTENCY_KEY_REUSED,
                error: "Fabric idempotency key reused with different input" });
              return;
            }
            reply({
              // Select the typed WAL summary before the existing busy-to-timeout wire remap loses its fields.
              id: request.id, ok: false, error: isMeshStateWalCap(error) ? meshDeferredSummary(error)
                : error instanceof Error ? error.message : String(error),
              ...(error instanceof BridgeStaleIncarnationError ? { code: error.code,
                ...(safeDiagnosticId(error.rootId) && isCanonicalRootId(error.rootId) ? { rootId: error.rootId } : {}),
                ...(safeDiagnosticId(error.hostId) ? { hostId: error.hostId } : {}) }
                : isMeshIncarnationPending(error) ? { code: MESH_INCARNATION_PENDING_CODE }
                : isMeshSnapshotRetriesExhausted(error) ? { code: MESH_SNAPSHOT_RETRIES_EXHAUSTED_CODE }
                  : isMeshRetryableBusy(error) ? { code: MESH_LOCK_TIMEOUT_CODE } : {}),
            });
          } finally {
            if (debug) {
              const endedAt = performance.now();
              pending![lane]--;
              const presence = request.op === "mirror" ? request.args :
                request.op === "presence" || request.op === "ingressLeases" ? result : undefined;
              debug(`bridge rpc ${JSON.stringify({ id: request.id, op: request.op, kind: rpcKind(request), queueDepth,
                queuedAt, startedAt, endedAt, queueMs: startedAt - queuedAt, runMs: endedAt - startedAt,
                requestBytes: Buffer.byteLength(line, "utf8"),
                ...(isObject(presence) && Array.isArray(presence.hosts) && Array.isArray(presence.participants)
                  ? { hosts: presence.hosts.length, participants: presence.participants.length,
                    presenceBytes: Buffer.byteLength(JSON.stringify(presence), "utf8") } : {}) })}`);
            }
          }
        });
      },
      finish,
    );
  });

// Host IDs need not equal root IDs in sibling diagnostics. Bound printable wire metadata;
// never interpolate an unchecked peer field (or the peer's arbitrary error text).
const safeDiagnosticId = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= 256 && /^[\x20-\x7e]+$/.test(value);

const numberArg = (args: unknown, name: string): number => {
  const value = isObject(args) ? args[name] : undefined;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) throw new Error(`Bridge argument ${name} is invalid`);
  return value;
};

export const bridgeTailBoundary = (args: unknown): { after: number; offset?: number } => ({
  after: numberArg(args, "after"),
  ...(isObject(args) && args.offset !== undefined ? { offset: numberArg(args, "offset") } : {}),
});

const presenceArg = (args: unknown, hub: string): BridgeMirrorPresence => {
  if (!isObject(args) || !Array.isArray(args.hosts) || !Array.isArray(args.participants)) {
    throw new Error("Bridge presence is invalid");
  }
  const hosts = args.hosts.flatMap((host): BridgeHost[] => {
    if (!isObject(host) || !isObject(host.record)) return [];
    const record = presenceHostOf(keyFor(HOST_PREFIX, String(host.record.id)), host.record, hub);
    return record && (remoteHostOf(record) === undefined || (record.bridgeVia === hub && record.remoteHost !== hub))
      ? [{ record, expiresAt: typeof host.expiresAt === "number" ? host.expiresAt : NaN,
        ...(host.observedAt !== undefined ? { observedAt: typeof host.observedAt === "number" ? host.observedAt : NaN } : {}) }] : [];
  });
  const participants = args.participants.flatMap((value): FabricParticipantRecord[] => {
    const record = isObject(value) ? participantOf(keyFor(PARTICIPANT_PREFIX, String(value.id)), value, hub) : undefined;
    return record && (remoteHostOf(record) === undefined || (record.bridgeVia === hub && record.remoteHost !== hub)) ? [record] : [];
  });
  const rawDropped = Array.isArray(args.dropped) ? args.dropped : [];
  const dropped = uniqueDroppedPresence(rawDropped);
  const owners = new Map(hosts.map(({ record }) => [record.id, record]));
  const malformedHosts = hosts.filter(({ record, expiresAt, observedAt }) => {
    const relayed = record.bridgeVia === hub && record.remoteHost !== undefined && record.remoteHost !== hub;
    const nonRoot = isNativeNonRootHost(record);
    return !isAdmissibleRecord("host", record, hub) || !Number.isFinite(expiresAt) ||
      (observedAt !== undefined && !Number.isFinite(observedAt)) || (!nonRoot && (record.identity.id !== record.id ||
        record.rootId !== record.id || (!relayed && record.bridgeVia !== undefined) || !CANONICAL_ID.test(record.id)));
  }).length;
  const malformedParticipants = participants.filter(record => {
    const owner = owners.get(record.ownerHostId);
    const relayed = record.bridgeVia === hub && record.remoteHost !== undefined && record.remoteHost !== hub;
    return !isAdmissibleRecord("participant", record, hub) || record.kind !== "root" || (!relayed && record.bridgeVia !== undefined) || !owner ||
      record.id !== owner.id || owner.identity.id !== record.ownerIdentityId || owner.rootId !== record.rootId;
  }).length;
  const inheritedCount = Math.max(validDroppedCount(args.droppedCount), relevantDroppedCount(rawDropped));
  const droppedCount = inheritedCount + malformedHosts + malformedParticipants +
    (args.hosts.length - hosts.length) + (args.participants.length - participants.length);
  const reasons = new PresenceDropReasons(args.droppedReasons, inheritedCount);
  reasons.add("topology/hosts", "malformed", malformedHosts + args.hosts.length - hosts.length);
  reasons.add("topology/participants", "malformed", malformedParticipants + args.participants.length - participants.length);
  const partial = args.partial === true || droppedCount > 0;
  return { hosts, participants, ...(dropped.length > 0 ? { dropped } : {}),
    ...(partial ? { partial: true } : {}), ...(droppedCount > 0 ? { droppedCount, droppedReasons: reasons.entries() } : {}) };
};

const dispatch = async (side: StoreBridgeSide, request: RpcRequest, receivedAt: number): Promise<unknown> => {
  switch (request.op) {
    // Unversioned v1 clients must still accept a new agent during host-by-host rollout.
    // New clients request v2 explicitly; only a reported v1 peer can lack notifications.
    case "hello": return {
      version: isObject(request.args) && request.args.version === BRIDGE_PROTOCOL_VERSION
        ? BRIDGE_PROTOCOL_VERSION : LEGACY_BRIDGE_PROTOCOL_VERSION,
      tail: true, publishBatch: typeof side.publishBatch === "function", publishReceipts: true, changes: true, independentRpc: true,
      partialPresence: true, nonRootHosts: true, ingressLeases: true,
      // A hub that sees this may ask a mirror to elide low-gain renewals; the ACK then says retained.
      retainedRenewals: true,
    };
    case "latestSequence": return side.latestSequence();
    case "latestCursor": return side.latestCursor();
    case "tail": {
      const { after, offset } = bridgeTailBoundary(request.args);
      return side.tail(after, offset);
    }
    case "read": return side.read(numberArg(request.args, "after"));
    case "presence":
    case "ingressLeases": return { ...boundPresence(await side.presence()).presence, reserved: [] };
    case "publish": return side.publish(checkBridgePublish(request.args), [], true);
    case "publishReceipt": return side.publishWithReceipt(checkBridgePublish(request.args), [], true);
    case "publishBatch": {
      if (!Array.isArray(request.args) || !request.args.length || request.args.length > 256) throw new Error("Invalid bridge publish batch");
      // Remote wire never accepts held IDs: those are hub-local ownership fences.
      return side.publishBatch(request.args.map(event => ({ event: checkBridgePublish(event) })), true);
    }
    case "publishReceiptTimes": {
      if (!Array.isArray(request.args)) throw new Error("Invalid bridge publish receipt sequences");
      return side.publishReceipts(request.args as number[]);
    }
    case "mirror": {
      // Only a hub that negotiated retainedRenewals sends retain, and it rechecks within 5 s of a retained ACK.
      const retain = isObject(request.args) && request.args.retain === true;
      const outcome = await side.mirror(presenceArg(request.args, side.peer), receivedAt, true, { retain, report: retain });
      return outcome?.retained ? { retained: true } : undefined;
    }
    case "bridgedIds": return side.bridgedIds(numberArg(request.args, "after"));
    default: throw new Error(`Unknown bridge operation: ${String(request.op)}`);
  }
};

class BridgeLegacyNotificationsError extends Error {}

/** One mirror stays in flight after its deadline; retries must not queue more RPCs behind it. */
export class BridgeMirrorDeferredError extends Error {
  readonly code: string;
  constructor(readonly timedOut: boolean, timeoutMs: number) {
    super(timedOut ? `Fabric bridge-stale: Bridge agent did not answer mirror within ${timeoutMs} ms; retrying with backoff` :
      "Bridge mirror is still in flight; retrying with backoff");
    this.name = "BridgeMirrorDeferredError";
    this.code = timedOut ? "FABRIC_BRIDGE_STALE" : "FABRIC_BRIDGE_MIRROR_PENDING";
  }
}
const isBridgeRetryable = (error: unknown): boolean => error instanceof BridgeMirrorDeferredError || isMeshRetryableBusy(error);

/** The hub's view of the remote side, over the transport's stdio. */
export class RemoteBridgeSide implements BridgeSide {
  #next = 1;
  #supportsTail = false;
  #supportsPartialPresence = false;
  #supportsNonRootHosts = false;
  #legacyCompletedPartials = 0;
  #legacyNoBaselineCycles = 0;
  #legacyNoBaselineSince: number | undefined;
  #legacyNoBaselineSinceMonotonic: number | undefined;
  #legacyMirrorSnapshot: LegacyMirrorSnapshot | undefined;
  #lastPresenceRenewalAt = Number.NEGATIVE_INFINITY;
  #independentRpc = false;
  #retainedRenewals = false;
  #protocolVersion: number | undefined;
  #agentRelease: string | null = null;
  #changesReady: Promise<void> | undefined;
  readonly #subscribers = new Set<{ changed: (kind: BridgeChange) => void; failed: (error: Error) => void }>();
  watchdogPing?: NonNullable<BridgeSide["watchdogPing"]>;
  /** Complete read-only topology witness; its caller may refresh files, not reconcile rows. */
  ingressLeases?: () => Promise<BridgePresence>;
  publishBatch?: NonNullable<BridgeSide["publishBatch"]>;
  publishWithReceipt?: NonNullable<BridgeSide["publishWithReceipt"]>;
  publishBatchWithReceipt?: NonNullable<BridgeSide["publishBatchWithReceipt"]>;
  #closed: Error | undefined;
  #mirrorPending: { id: number; error: BridgeMirrorDeferredError; recycle?: ReturnType<typeof setTimeout> } | undefined;
  readonly #pending = new Map<number, { resolve: (value: unknown) => void; reject: (error: Error) => void }>();
  readonly #onClosed: (error: Error) => void;
  readonly closed: Promise<Error>;

  /**
   * Every call has a deadline. A slow mirror degrades this host without closing the transport;
   * exactly one mirror remains in flight until its late answer or bounded channel recycle. Other RPC deadlines
   * remain fatal. stop() still bounds its waits and closes the transport (security review F3).
   */
  constructor(readonly input: Readable, readonly output: Writable, readonly callTimeoutMs = DEFAULT_CALL_TIMEOUT_MS) {
    let onClosed!: (error: Error) => void;
    this.closed = new Promise((resolve) => (onClosed = resolve));
    this.#onClosed = onClosed;
    bridgeRpcLines(
      input,
      (line) => {
        let response: { id?: unknown; ok?: unknown; result?: unknown; error?: unknown; code?: unknown; notification?: unknown; kind?: unknown;
          rootId?: unknown; hostId?: unknown };
        try {
          response = JSON.parse(line) as typeof response;
        } catch {
          return;
        }
        if (response.notification === "failure") {
          this.close(new Error(`Bridge agent notifications failed: ${String(response.error)}`));
          return;
        }
        if (response.notification === "change") {
          if (response.kind !== "events" && response.kind !== "presence" && response.kind !== "lease") {
            this.close(new Error("Invalid bridge change notification"));
            return;
          }
          for (const subscriber of this.#subscribers) subscriber.changed(response.kind);
          return;
        }
        const pending = typeof response.id === "number" ? this.#pending.get(response.id) : undefined;
        if (!pending) return;
        this.#pending.delete(response.id as number);
        const staleError = response.code === FABRIC_BRIDGE_STALE_INCARNATION ? new BridgeStaleIncarnationError(
          safeDiagnosticId(response.rootId) && isCanonicalRootId(response.rootId) ? response.rootId : undefined,
          safeDiagnosticId(response.hostId) ? response.hostId : undefined) : undefined;
        const mirrorPending = this.#mirrorPending;
        if (mirrorPending && mirrorPending.id === response.id) {
          const late = mirrorPending.error.timedOut;
          if (mirrorPending.recycle !== undefined) clearTimeout(mirrorPending.recycle);
          this.#mirrorPending = undefined;
          if (late && response.ok !== true && response.code !== MESH_LOCK_TIMEOUT_CODE &&
            response.code !== MESH_INCARNATION_PENDING_CODE && response.code !== MESH_SNAPSHOT_RETRIES_EXHAUSTED_CODE) {
            this.close(staleError ?? new Error(`Bridge agent: ${String(response.error)}`));
            return;
          }
          if (late) for (const subscriber of this.#subscribers) subscriber.changed("presence");
        }
        if (response.ok === true) pending.resolve(response.result);
        else {
          if (response.code === FABRIC_IDEMPOTENCY_KEY_REUSED) {
            pending.reject(new FabricIdempotencyKeyReusedError());
            return;
          }
          if (staleError) {
            pending.reject(staleError);
            return;
          }
          const error = new Error(`Bridge agent: ${String(response.error)}`);
          // Only allow-listed store refusal codes, never arbitrary peer error properties.
          if (response.code === MESH_LOCK_TIMEOUT_CODE || response.code === MESH_INCARNATION_PENDING_CODE ||
            response.code === MESH_SNAPSHOT_RETRIES_EXHAUSTED_CODE) Object.assign(error, { code: response.code });
          pending.reject(error);
        }
      },
      (error) => this.close(error ?? new Error("Bridge transport closed")),
    );
  }

  /** Fail pending calls, end remote stdin, and keep stdout readable until the child exits. */
  closeGracefully(error: Error = new Error("Bridge stopped")): void {
    this.#close(error, false);
  }

  /** Fail every pending and later call, and end both transport streams. */
  close(error: Error = new Error("Bridge transport closed")): void {
    this.#close(error, true);
  }

  #close(error: Error, destroyInput: boolean): void {
    if (this.#closed) return;
    this.#closed = error;
    for (const pending of this.#pending.values()) pending.reject(error);
    this.#pending.clear();
    if (this.#mirrorPending?.recycle !== undefined) clearTimeout(this.#mirrorPending.recycle);
    this.#mirrorPending = undefined;
    this.#onClosed(error);
    for (const subscriber of this.#subscribers) subscriber.failed(error);
    this.#subscribers.clear();
    this.output.end();
    if (destroyInput) this.input.destroy();
  }

  #call<T>(op: RpcOp, args?: unknown, options: { timeoutMs?: number; fatalTimeout?: boolean } = {}): Promise<T> {
    if (this.#closed) return Promise.reject(this.#closed);
    // Legacy agents have one global FIFO. Negotiated agents can serve traffic while
    // mirroring, but never enqueue more topology work behind the one pending mirror.
    if (this.#mirrorPending && (!this.#independentRpc || op === "hello" || op === "presence" || op === "mirror")) {
      return Promise.reject(this.#mirrorPending.error);
    }
    const id = this.#next++;
    const timeoutMs = options.timeoutMs ?? this.callTimeoutMs;
    return new Promise<T>((resolve, reject) => {
      if (op === "mirror") this.#mirrorPending = { id, error: new BridgeMirrorDeferredError(false, timeoutMs) };
      let timeoutCheck: ReturnType<typeof setImmediate> | undefined;
      const timer = setTimeout(() => {
        if (op === "mirror") {
          const error = new BridgeMirrorDeferredError(true, timeoutMs);
          // A late reply is the normal release event. This one-shot safety bound closes
          // only this RPC channel through the existing CLI/supervisor reconnect path.
          const recycle = setTimeout(() => this.close(new Error(
            `Bridge mirror remained pending ${BRIDGE_MIRROR_PENDING_MAX_MS} ms after timeout; recycling transport`)), BRIDGE_MIRROR_PENDING_MAX_MS);
          this.#mirrorPending = { id, error, recycle };
          // Keep this one response slot: its late ACK releases the gate, but never renews a
          // hub observation. The loop retries a NEW presence snapshot after backoff.
          reject(error);
          return;
        }
        const error = new Error(`Bridge agent did not answer ${op} within ${timeoutMs} ms`);
        if (options.fatalTimeout === false) {
          // After a delayed timer phase, let already-readable replies reach the I/O phase
          // before declaring a missed heartbeat. A silent peer still times out this turn.
          timeoutCheck = setImmediate(() => {
            const pending = this.#pending.get(id);
            if (pending) {
              this.#pending.delete(id);
              pending.reject(error);
            }
          });
          return;
        }
        this.close(error);
      }, timeoutMs);
      const settle = <V>(done: (value: V) => void) => (value: V): void => {
        clearTimeout(timer);
        if (timeoutCheck !== undefined) clearImmediate(timeoutCheck);
        done(value);
      };
      this.#pending.set(id, { resolve: settle(resolve as (value: unknown) => void), reject: settle(reject) });
      this.output.write(`${JSON.stringify({ id, op, ...(args === undefined ? {} : { args }) })}\n`);
    });
  }

  get protocolVersion(): number | undefined { return this.#protocolVersion; }
  /** Diagnostic identity from the first hello, never a protocol or authority check. */
  get agentRelease(): string | null { return this.#agentRelease; }
  /** Cumulative partial cycles completed as full snapshots for this legacy peer. */
  get legacyCompletedPartials(): number { return this.#legacyCompletedPartials; }
  /** Consecutive partial cycles skipped because no legacy complete baseline exists. */
  get legacyNoBaselineCycles(): number { return this.#legacyNoBaselineCycles; }
  get legacyNoBaselineSince(): number | undefined { return this.#legacyNoBaselineSince; }
  get legacyNoBaselineSinceMonotonic(): number | undefined { return this.#legacyNoBaselineSinceMonotonic; }
  /** Negotiated peer capabilities; undefined until hello completes. */
  get supportsPartialPresence(): boolean | undefined {
    return this.#protocolVersion === undefined ? undefined : this.#supportsPartialPresence;
  }
  get supportsNonRootHosts(): boolean | undefined {
    return this.#protocolVersion === undefined ? undefined : this.#supportsNonRootHosts;
  }
  /** Local time of the last acknowledged outbound presence mirror. */
  get lastPresenceRenewalAt(): number { return this.#lastPresenceRenewalAt; }
  get pendingMirrorTraffic(): boolean {
    return this.#independentRpc && this.#mirrorPending !== undefined && this.#closed === undefined;
  }

  async hello(changes = false, presenceOnly = false): Promise<void> {
    const reply = await this.#call<{ version?: unknown; tail?: unknown; publishBatch?: unknown; publishReceipts?: unknown; changes?: unknown;
      independentRpc?: unknown; partialPresence?: unknown; nonRootHosts?: unknown; responsivePing?: unknown; busyTail?: unknown;
      ingressLeases?: unknown; agentRelease?: unknown; retainedRenewals?: unknown }>("hello", {
      version: BRIDGE_PROTOCOL_VERSION, busyTail: true, ...(changes ? { changes: true } : {}),
    });
    if (reply?.version !== BRIDGE_PROTOCOL_VERSION && reply?.version !== LEGACY_BRIDGE_PROTOCOL_VERSION) {
      throw new Error(`Bridge agent speaks unsupported protocol ${String(reply?.version)}`);
    }
    if (this.#protocolVersion !== undefined && this.#protocolVersion !== reply.version) {
      throw new Error(`Bridge agent changed protocol ${this.#protocolVersion} to ${reply.version}; refusing protocol downgrade`);
    }
    if (this.#protocolVersion === undefined && isBridgeReleaseSha(reply.agentRelease)) this.#agentRelease = reply.agentRelease;
    this.#protocolVersion = reply.version;
    const supportsPartialPresence = reply.partialPresence === true;
    this.#supportsPartialPresence = supportsPartialPresence;
    this.#supportsNonRootHosts = reply.nonRootHosts === true;
    // Both ordinary hello and automatic notification setup negotiate dispatch isolation.
    this.#independentRpc = reply.independentRpc === true;
    if (this.#independentRpc && reply.ingressLeases === true) this.ingressLeases = () => this.#call("ingressLeases");
    else delete this.ingressLeases;
    this.#retainedRenewals = reply.retainedRenewals === true;
    if (reply.responsivePing === true) this.watchdogPing = timeoutMs => this.#call("ping", undefined, { timeoutMs, fatalTimeout: false });
    else delete this.watchdogPing;
    // Notification setup must not silently switch a caller's chosen read/publication mode.
    // The CLI explicitly negotiates tail/batch; manual legacy users may have disabled them.
    if (!changes && !presenceOnly) {
      this.#supportsTail = reply.tail === true;
      if (reply.publishReceipts === true) {
        this.publishWithReceipt = event => this.#call<BridgePublishReceipt>("publishReceipt", event);
        if (reply.publishBatch === true) {
          this.publishBatchWithReceipt = async events => {
            const published = await this.publishBatch!(events);
            return published.length ? this.#call<BridgePublishReceipt[]>("publishReceiptTimes", published.map(({ sequence }) => sequence)) : [];
          };
        }
      }
      if (reply.publishBatch === true) this.publishBatch = events => this.#call<Array<{ sequence: number }>>("publishBatch", events.map(({ event }) => event));
    }
    if (reply.changes !== true) {
      if (reply.version === BRIDGE_PROTOCOL_VERSION) {
        throw new Error(`Bridge protocol ${reply.version} requires changes:true; refusing notification downgrade`);
      }
      if (changes) throw new BridgeLegacyNotificationsError(`Legacy bridge protocol ${reply.version} predates change notifications`);
    }
  }

  async subscribeChanges(changed: (kind: BridgeChange) => void, failed: (error: Error) => void): Promise<(() => void) | undefined> {
    if (this.#closed) throw this.#closed;
    const subscriber = { changed, failed };
    this.#subscribers.add(subscriber);
    try {
      await (this.#changesReady ??= this.hello(true));
      if (this.#closed) throw this.#closed;
      return () => { this.#subscribers.delete(subscriber); };
    } catch (error) {
      this.#subscribers.delete(subscriber);
      this.#changesReady = undefined;
      if (error instanceof BridgeLegacyNotificationsError) return undefined;
      throw error;
    }
  }

  latestSequence(): Promise<number> { return this.#call("latestSequence"); }
  watchdogHead(timeoutMs: number): Promise<number> {
    return this.#call("latestSequence", undefined, { timeoutMs, fatalTimeout: false });
  }
  read(after: number): Promise<BridgeRead> { return this.#call("read", { after }); }
  latestCursor(): Promise<BridgeHead> {
    return this.#supportsTail ? this.#call("latestCursor") : this.latestSequence().then(through => ({ through }));
  }
  tail(after: number, offset?: number): Promise<BridgeRead> {
    return this.#supportsTail ? this.#call("tail", { after, ...(offset !== undefined ? { offset } : {}) }) : this.read(after);
  }
  presence(): Promise<BridgePresence> { return this.#call("presence"); }
  publish(event: BridgePublish): Promise<{ sequence: number }> { return this.#call("publish", event); }
  /** `options.retain` reaches only an agent that negotiated retainedRenewals; an older one never elides. */
  async mirror(presence: BridgeMirrorPresence, _observedAt?: number, options: BridgeMirrorOptions = {}): Promise<void | { retained: boolean }> {
    const outcome = await this.#mirrorOutbound(presence, options);
    return options.report ? outcome : undefined;
  }

  async #mirrorOutbound(presence: BridgeMirrorPresence, options: BridgeMirrorOptions): Promise<{ retained: boolean }> {
    if (this.#closed) throw this.#closed;
    const partial = presenceIsPartial(presence);
    if (this.#protocolVersion === undefined) await this.hello(false, true);
    // Older receivers merge every same-root host token into one supersession history. Until a
    // peer explicitly advertises the isolated child-host admission path, send its canonical-root
    // projection only; never infer this capability from the protocol version alone.
    const outbound = this.#supportsNonRootHosts ? presence : legacyRootProjection(presence);
    if (partial && !this.#supportsPartialPresence) {
      // A legacy mirror treats every omission as withdrawal. Without an acknowledged complete
      // baseline, fail closed; otherwise hold each omitted root for at most three lease periods.
      if (!this.#legacyMirrorSnapshot) {
        this.#legacyNoBaselineCycles += 1;
        if (this.#legacyNoBaselineSince === undefined) {
          this.#legacyNoBaselineSince = Date.now();
          this.#legacyNoBaselineSinceMonotonic = monotonicClock.now();
        }
        return { retained: false };
      }
      let complete = completeLegacyPartial(outbound, this.#legacyMirrorSnapshot, Date.now());
      if (Buffer.byteLength(JSON.stringify(complete.presence), "utf8") > BRIDGE_PAGE_BYTES) {
        complete = completeLegacyPartial({ hosts: [], participants: [] }, this.#legacyMirrorSnapshot, Date.now());
      }
      await this.#call("mirror", complete.presence);
      this.#legacyCompletedPartials += 1;
      this.#legacyMirrorSnapshot = complete;
      this.#lastPresenceRenewalAt = Date.now();
      return { retained: false };
    }
    const retain = options.retain === true && this.#retainedRenewals && !partial;
    const reply = await this.#call<unknown>("mirror", retain ? { ...outbound, retain: true } : outbound);
    this.#lastPresenceRenewalAt = Date.now();
    if (!partial) {
      this.#legacyMirrorSnapshot = copyLegacySnapshot(outbound);
      this.#legacyNoBaselineCycles = 0;
      this.#legacyNoBaselineSince = undefined;
      this.#legacyNoBaselineSinceMonotonic = undefined;
    }
    // Only an asked-for retention counts; a reply can bring the next pass forward, never grant authority.
    return { retained: retain && isObject(reply) && reply.retained === true };
  }
  bridgedIds(after: number): Promise<BridgedIds> { return this.#call("bridgedIds", { after }); }
}

// ---------------------------------------------------------------------------------------------
// The bridge loop.

interface RelayGraceCursor {
  /** The retained event's source sequence; this is local cursor state, not peer authority. */
  sequence: number;
  /** Local wall-clock start of the bounded grace window. */
  startedAt: number;
  /** Optional event binding for cursor files written by newer bridges. */
  id?: string;
}

interface DirectionCursor {
  /** The last source sequence handled. */
  after: number;
  /** Source byte offset, tagged with the live-log generation; old cursor files omit it. */
  offset?: number;
  /** Destination recovery floor, saved atomically with the consumed source prefix. */
  mark: number;
  /** Optional v1 cursor extension: one retained relay boundary's local grace start. */
  relayGrace?: RelayGraceCursor;
}

interface CursorFile {
  format: 1;
  local: string;
  remote: string;
  toRemote: DirectionCursor;
  toLocal: DirectionCursor;
}

export interface MeshBridgeOptions {
  /** This (hub) side's name, as the remote sees it. */
  localName: string;
  /** The remote side's name, as the hub sees it. */
  remoteName: string;
  local: BridgeSide;
  remote: BridgeSide;
  cursorPath: string;
  /** Delivery-only hub-link IPC. Missing/unavailable fails closed for cross-spoke commands. */
  relay?: (destinationRemote: string, event: BridgePublish) => Promise<void>;
  /** Transitional legacy-remote polling only; new/new run() never polls. */
  pollMs?: number;
  /** Manual step() cadence only; run() follows origin updates and source expiry. */
  presenceMs?: number;
  /** Bound on each wait in stop(); the remote cannot hold a stop longer. */
  stopMs?: number;
  /** Initial missed-notification safety delay (default 1 s), doubled up to 30 s. Never expires/drops the event. */
  membershipRetryMs?: number;
  /** First wait after a WAL-cap refusal (then doubling to 30 s). Default 1 s; tests lower it. */
  walCapRetryMinMs?: number;
  /** startWithBackoff()'s overall bound when its caller passes none (default BRIDGE_START_DEADLINE_MS). */
  startDeadlineMs?: number;
  log?: (message: string) => void;
  /** Debug lines (each event not addressed across); off when absent. */
  debug?: (message: string) => void;
  /** Diagnostic only: static admission can distinguish an absent allowed target from a foreign one. */
  diagnosticTargetAdmitted?: (id: string, direction: "toRemote" | "toLocal") => boolean;
  /**
   * The per-link bound on remote events that cross only through the hub factory exception
   * (default DEFAULT_FACTORY_RATE). Over it, the inbound drain stops at that event with the cursor
   * before it, and resumes when its token is due: the event waits, it is never dropped.
   */
  factoryRate?: FactoryRate;
  /** The clock of the once-a-minute log lines and the factory rate bound (Date.now by default; tests inject it). */
  clock?: () => number;
  /** Bounded peer round-trip cadence; tests scale these values without adding runtime configuration. */
  watchdogIntervalMs?: number;
  watchdogProbeTimeoutMs?: number;
  watchdogStallAfterMs?: number;
  directionStallAfterMs?: number;
  /** The one systemd notification call site, invoked after a responsive probe and at least one healthy direction. */
  notifyWatchdog?: () => void;
  /** The fabric.alarm bridge-stall envelope; without a publisher the durable stderr/reason-file signal remains. */
  publishStallAlarm?: (alarm: BridgeStallAlarm) => Promise<void>;
  /** Per-direction delivery-age owner alarm/recovery; never changes watchdog or transport state. */
  publishDeliveryAgeAlarm?: (alarm: BridgeDeliveryAgeAlarm) => Promise<void>;
  /** Addressed owner alarm for a legacy link that lacks an acknowledged complete baseline. */
  publishLegacyBaselineAlarm?: (alarm: BridgeLegacyBaselineAlarm) => Promise<void>;
}

export interface BridgeStepResult {
  toRemote: number;
  toLocal: number;
  dropped: number;
}

// Where the hub routes to: the peer's canonical ids only. A label, session id or name is never
// an address across, since a hub recipient's session name is not in any record the bridge can
// reserve (security review round 2, F1).
const remoteAddresses = (presence: Pick<BridgePresence, "hosts" | "participants">): Set<string> => {
  const names = new Set<string>();
  const hosts = presence.hosts.filter(({ record }) => isRootAuthorityHost(record));
  const rejectedHostIds = new Set(presence.hosts.filter(({ record }) => !isRootAuthorityHost(record)).map(({ record }) => record.id));
  for (const { record } of hosts) names.add(record.id).add(record.identity.id);
  for (const participant of presence.participants) {
    if (!isRootAuthorityParticipant(participant) || rejectedHostIds.has(participant.ownerHostId)) continue;
    names.add(participant.id).add(participant.rootId);
  }
  return names;
};

// Where the hub accepts events from the peer: its own canonical roots, by id or unique alias.
const addresses = (presence: Pick<BridgePresence, "hosts" | "participants">): Set<string> => {
  // Malformed, non-root and noncanonical native samples may remain for preservation but never
  // become routing authority. Trusted adapters may still supply a valid root participant alone.
  const hosts = presence.hosts.filter(({ record }) => isRootAuthorityHost(record));
  const rejectedHostIds = new Set(presence.hosts.filter(({ record }) => !isRootAuthorityHost(record)).map(({ record }) => record.id));
  const participants = presence.participants.filter(participant => isRootAuthorityParticipant(participant) &&
    !rejectedHostIds.has(participant.ownerHostId));
  const names = remoteAddresses({ hosts, participants });
  for (const participant of participants) {
    for (const alias of [participant.label, participant.sessionId]) if (alias) names.add(alias);
  }
  return names;
};

/**
 * A root's canonical id (`session:<session id>`); its host id and identity id are the same. An
 * admitted remote id must have this form. A native root never accepts a name in this namespace
 * other than its own id (RootInbox, ROOT_ID_PREFIX), and every native participant's id and name
 * is reserved, so no hub recipient but the remote owner answers to an admitted id.
 */
const CANONICAL_ID = new RegExp(`^${ROOT_ID_PREFIX}[A-Za-z0-9-]{8,128}$`);

/** Whether `id` is a root's canonical id, the only form a bridge admits (and a handoff names). */
export const isCanonicalRootId = (id: string): boolean => CANONICAL_ID.test(id);

const NON_ROOT_HOST_ID = /^(?:resident:[0-9a-f]{24}|runtime:[A-Za-z0-9._-]{1,128})$/;
const isNonRootHostId = (id: string, rootId: string): boolean => NON_ROOT_HOST_ID.test(id) && id !== rootId && CANONICAL_ID.test(rootId);
const isNonRootHostRecord = (record: FabricHostRecord): boolean => isNonRootHostId(record.id, record.rootId) &&
  isAdmissibleRecord("host", record);
/** Valid native runtime/resident host rows are retained for forwarding, not root authority. */
const isNativeNonRootHost = (record: FabricHostRecord): boolean =>
  remoteHostOf(record) === undefined && record.bridgeVia === undefined && isNonRootHostRecord(record);
const NON_ROOT_HOST_PREFIX_LIKE = /^(?:resident|runtime):/i;
/** Fail closed for recipient/sender authority: only an exact canonical root host may route. */
const isRootAuthorityHost = (record: FabricHostRecord): boolean => {
  if (NON_ROOT_HOST_PREFIX_LIKE.test(record.id) || !isCanonicalRootId(record.id)) return false;
  return isAdmissibleRecord("host", record) && record.rootId === record.id && record.identity.id === record.id;
};
const isRootAuthorityParticipant = (participant: FabricParticipantRecord): boolean =>
  isAdmissibleRecord("participant", participant) && participant.kind === "root" &&
  isCanonicalRootId(participant.id) && participant.id === participant.rootId &&
  participant.ownerHostId === participant.id && participant.ownerIdentityId === participant.id;
const legacyRootProjection = (presence: BridgeMirrorPresence): BridgeMirrorPresence => ({
  ...presence,
  // Preserve malformed canonical rows so the receiver can mark its own snapshot partial and
  // protect existing owners; only omit non-root/noncanonical host ids old receivers cannot safely merge.
  hosts: presence.hosts.filter(({ record }) => isCanonicalRootId(record.id) && !NON_ROOT_HOST_PREFIX_LIKE.test(record.id)),
  participants: presence.participants,
});

/**
 * The remote's presence as this link admits it: hosts and roots none of whose ids or aliases
 * are reserved on the hub (natives, live or not, and other links' mirrors), and roots under an
 * admitted host. Mirroring, routing and sender checks all use this snapshot, never the peer's
 * raw claims (security review F1/F2).
 */
export const admitPresence = (
  claimed: BridgeMirrorPresence,
  reserved: ReadonlySet<string>,
  trustedBridgeVia?: string,
): BridgeMirrorPresence => {
  // Remote presence is raw JSON: a malformed array or item is a dropped record, never evidence
  // that a previously mirrored root was absent.
  const rawValue: unknown = claimed;
  const raw = isObject(rawValue) ? rawValue : {};
  const rawHosts = Array.isArray(raw.hosts) ? raw.hosts : [];
  const rawParticipants = Array.isArray(raw.participants) ? raw.participants : [];
  // v1 bridges Main roots only, whose host id, identity id and root id are one id (security
  // review round 4, F2): a host that splits them is refused, so one id names one owner.
  const rawDropped = Array.isArray(raw.dropped) ? raw.dropped : [];
  const dropped = uniqueDroppedPresence(rawDropped);
  const reasons = new PresenceDropReasons(raw.droppedReasons, Math.max(validDroppedCount(raw.droppedCount), relevantDroppedCount(rawDropped)));
  if (!Array.isArray(raw.hosts)) reasons.add("topology/hosts", "malformed");
  if (!Array.isArray(raw.participants)) reasons.add("topology/participants", "malformed");
  let droppedCount = Math.max(validDroppedCount(raw.droppedCount), relevantDroppedCount(rawDropped)) +
    (Array.isArray(raw.hosts) ? 0 : 1) + (Array.isArray(raw.participants) ? 0 : 1);
  const hosts: BridgeHost[] = [];
  const nonRootHosts: BridgeHost[] = [];
  for (const value of rawHosts) {
    if (!isObject(value) || !isObject(value.record) || typeof value.record.id !== "string") {
      droppedCount += 1;
      reasons.add("topology/hosts", "malformed");
      continue;
    }
    const record = presenceHostOf(keyFor(HOST_PREFIX, value.record.id), value.record, trustedBridgeVia);
    if (!record) {
      droppedCount += 1;
      reasons.add("topology/hosts", "malformed");
      const attribution = droppedPresenceOf("host", value.record);
      if (attribution) dropped.push(attribution);
      continue;
    }
    const expiresAt = typeof value.expiresAt === "number" ? value.expiresAt : NaN;
    const hasObservedAt = Object.hasOwn(value, "observedAt");
    const observedAt = typeof value.observedAt === "number" ? value.observedAt : hasObservedAt ? NaN : undefined;
    const relayed = trustedRelayOf(record, trustedBridgeVia);
    const nonRoot = isNativeNonRootHost(record);
    const malformed = !isAdmissibleRecord("host", record, trustedBridgeVia) || !Number.isFinite(expiresAt) ||
      (observedAt !== undefined && !Number.isFinite(observedAt)) || (!nonRoot &&
        (record.identity.id !== record.id || record.rootId !== record.id || (!relayed && record.bridgeVia !== undefined) ||
          !CANONICAL_ID.test(record.id)));
    const reservedConflict = [record.id, record.identity.id, record.rootId].some(id => reserved.has(id));
    if (malformed || reservedConflict) {
      if (malformed) {
        droppedCount += 1;
        reasons.add("topology/hosts", "malformed");
        const attribution = droppedPresenceOf("host", record, !reservedConflict);
        if (attribution) dropped.push(attribution);
      }
    } else if (nonRoot) nonRootHosts.push({ record, expiresAt, ...(observedAt !== undefined ? { observedAt } : {}) });
    else hosts.push({ record, expiresAt, ...(observedAt !== undefined ? { observedAt } : {}) });
  }
  const admitted = new Map(hosts.map(({ record }) => [record.id, record]));
  const participants: FabricParticipantRecord[] = [];
  for (const value of rawParticipants) {
    if (!isObject(value) || typeof value.id !== "string") {
      droppedCount += 1; reasons.add("topology/participants", "malformed"); continue;
    }
    const participant = participantOf(keyFor(PARTICIPANT_PREFIX, value.id), value, trustedBridgeVia);
    if (!participant) { droppedCount += 1; reasons.add("topology/participants", "malformed"); continue; }
    const owner = admitted.get(participant.ownerHostId);
    const relayed = trustedRelayOf(participant, trustedBridgeVia);
    const canonicalParticipant = participant.kind === "root" && (relayed || participant.bridgeVia === undefined) &&
      participant.id === participant.ownerHostId && participant.id === participant.ownerIdentityId && participant.id === participant.rootId;
    const ownerMatches = owner !== undefined && owner.id === participant.id &&
      owner.identity.id === participant.ownerIdentityId && owner.rootId === participant.rootId;
    const reservedConflict = [participant.id, participant.rootId, participant.ownerIdentityId, participant.sessionId]
      .some((id) => typeof id === "string" && reserved.has(id));
    if (!canonicalParticipant || !ownerMatches || reservedConflict) {
      const malformed = !canonicalParticipant || (owner !== undefined && !ownerMatches) || (!reservedConflict && owner === undefined);
      if (malformed) {
        droppedCount += 1;
        reasons.add("topology/participants", !canonicalParticipant ? "malformed" : "owner-mismatch");
        const attribution = droppedPresenceOf("participant", participant, !reservedConflict);
        if (attribution) dropped.push(attribution);
      }
    } else participants.push(participant);
  }
  const unique = uniqueDroppedPresence(dropped, true);
  const partial = !isObject(rawValue) || raw.partial === true || droppedCount > 0;
  return { hosts: [...hosts, ...nonRootHosts], participants, ...(unique.length > 0 ? { dropped: unique } : {}),
    ...(partial ? { partial: true } : {}), ...(droppedCount > 0 ? { droppedCount, droppedReasons: reasons.entries() } : {}) };
};

/**
 * A presence snapshot that fits one frame: whole hosts with their roots, in order, until the
 * budget. If any host does not fit, the snapshot is partial and cannot prove omission; the bridge
 * logs the dropped count.
 */
export const boundPresence = (
  presence: BridgeMirrorPresence,
  budget = BRIDGE_PAGE_BYTES,
): { presence: BridgeMirrorPresence; dropped: number } => {
  const rawValue: unknown = presence;
  const raw = isObject(rawValue) ? rawValue : {};
  const rawHosts = Array.isArray(raw.hosts) ? raw.hosts : [];
  const rawParticipants = Array.isArray(raw.participants) ? raw.participants : [];
  const rawDropped = Array.isArray(raw.dropped) ? raw.dropped : [];
  const reasons = new PresenceDropReasons(raw.droppedReasons, Math.max(validDroppedCount(raw.droppedCount), relevantDroppedCount(rawDropped)));
  if (!Array.isArray(raw.hosts)) reasons.add("topology/hosts", "malformed");
  if (!Array.isArray(raw.participants)) reasons.add("topology/participants", "malformed");
  const roots = new Map<string, FabricParticipantRecord[]>();
  let malformed = (Array.isArray(raw.hosts) ? 0 : 1) + (Array.isArray(raw.participants) ? 0 : 1);
  for (const value of rawParticipants) {
    if (!isObject(value) || typeof value.ownerHostId !== "string") { malformed += 1; reasons.add("topology/participants", "malformed"); continue; }
    roots.set(value.ownerHostId, [...(roots.get(value.ownerHostId) ?? []), value as unknown as FabricParticipantRecord]);
  }
  const hosts: BridgeHost[] = [];
  const participants: FabricParticipantRecord[] = [];
  let bytes = 0;
  let dropped = 0;
  for (const value of rawHosts) {
    if (!isObject(value) || !isObject(value.record) || typeof value.record.id !== "string" ||
      typeof value.expiresAt !== "number") { malformed += 1; reasons.add("topology/hosts", "malformed"); continue; }
    const host = value as unknown as BridgeHost;
    const own = roots.get(host.record.id) ?? [];
    const size = Buffer.byteLength(JSON.stringify([host, own]), "utf8");
    if (bytes + size > budget) {
      dropped += 1;
      reasons.add("topology/hosts", "frame-budget");
      continue;
    }
    bytes += size;
    hosts.push(host);
    participants.push(...own);
  }
  const droppedCount = Math.max(validDroppedCount(raw.droppedCount), relevantDroppedCount(rawDropped)) + malformed + dropped;
  const droppedPresence = uniqueDroppedPresence(rawDropped, true);
  return { presence: { hosts, participants, ...(droppedPresence.length > 0 ? { dropped: droppedPresence } : {}),
    ...(raw.partial === true || droppedCount > 0 ? { partial: true } : {}), ...(droppedCount > 0 ? { droppedCount, droppedReasons: reasons.entries() } : {}) }, dropped };
};

/**
 * Each admitted sender id's identity, from this link's canonical record for it (pi-fabric#876
 * security pass, (b)). admitPresence makes a host's id, identity id and root id one id, and a root
 * participant's id that same id, so the host record's identity is the sender's. A bridged event's
 * `from` is this, never the name, kind or session id its body claims.
 */
const senderIdentities = (presence: Pick<BridgePresence, "hosts" | "participants">): Map<string, MeshIdentity> => {
  const identities = new Map<string, MeshIdentity>();
  for (const { record } of presence.hosts) {
    if (!isRootAuthorityHost(record)) continue;
    const { id, name, kind, sessionId } = record.identity;
    identities.set(id, { id, name, kind, ...(typeof sessionId === "string" ? { sessionId } : {}) });
  }
  return identities;
};

const sameIdentity = (a: MeshIdentity, b: MeshIdentity): boolean =>
  a.id === b.id && a.name === b.name && a.kind === b.kind &&
  (typeof a.sessionId === "string" ? a.sessionId : undefined) === (typeof b.sessionId === "string" ? b.sessionId : undefined);

/** What one direction's forwarding is checked against: the link's authority for that page. */
interface BridgeRules {
  /** Direct native addresses: hub-local natives inbound, the peer's records outbound. Only these may hold a full ACK at the hub. */
  recipients: Set<string>;
  /** Inbound only: other links' canonical addresses (remoteAddresses(relays)); routable through the hub, never hub-local. */
  relayRecipients?: Set<string>;
  senders?: Set<string>;
  /** Inbound only: each admitted sender's canonical identity (senderIdentities). */
  identities?: Map<string, MeshIdentity>;
  reserved?: Set<string>;
  /** Outbound only: ids proven native to the hub or reserved by another link, not this peer. */
  reservedRecipients?: Set<string>;
  /** Direct other-link origins, never supplied by an untrusted remote. */
  relayOrigins?: Map<string, string>;
}

const senders = (presence: Pick<BridgePresence, "hosts" | "participants">): Set<string> => {
  const ids = new Set<string>();
  for (const { record } of presence.hosts) if (isRootAuthorityHost(record)) ids.add(record.identity.id);
  const rejectedHostIds = new Set(presence.hosts.filter(({ record }) => !isRootAuthorityHost(record)).map(({ record }) => record.id));
  for (const participant of presence.participants) if (isRootAuthorityParticipant(participant) &&
    !rejectedHostIds.has(participant.ownerHostId)) ids.add(participant.id).add(participant.ownerIdentityId);
  return ids;
};

type MissStage = "filter" | "membership-retained" | "commit";
type MissReason = "recipient-not-addressed" | "sender-not-live" | "ack-target-not-bound" | "ownership-refused";
const newJournalWindow = () => ({ count: 0, toRemote: 0, toLocal: 0, factory: 0, safety: 0, suppressedMissSamples: 0,
  topics: new Set<string>(), more: false, misses: new Map<string, number>(), otherWorkRefusals: { toRemote: 0, toLocal: 0 },
  samples: [] as Array<{ eventId: string; direction: Direction; stage: MissStage; detail: string }> });

// Complete membership witness for a lease-only sample. Ignore liveness and quiet
// participant counters, but retain non-root and participant structure in the comparison.
// The store, not this witness, decides whether any particular file may be renewed.
const ingressHosts = (presence: BridgeMirrorPresence) =>
  presence.hosts.filter(({ record, observedAt, expiresAt }) => remoteHostOf(record) === undefined &&
    record.id === record.rootId && record.id === record.identity.id && record.incarnationToken !== undefined &&
    observedAt !== undefined && expiresAt > observedAt);
const ingressProjection = (presence: BridgeMirrorPresence) => {
  if (presenceIsPartial(presence) || presence.dropped?.length ||
    new Set(presence.hosts.map(({ record }) => record.id)).size !== presence.hosts.length ||
    new Set(presence.participants.map(({ id }) => id)).size !== presence.participants.length) return undefined;
  const hosts = ingressHosts(presence);
  if (hosts.length === 0) return undefined;
  return { topology: contentDigest({
    hosts: presence.hosts.map(({ record }) => settled(record as unknown as Record<string, unknown>)).sort(),
    participants: presence.participants.map(participantCopyDigest).sort(),
  }), hosts };
};

/** What an ingress resample is scheduled from. An incomplete witness has no topology, which no
 * later sample matches: that resample installs the inbound leg in full instead of renewing leases. */
const ingressBaseline = (presence: BridgeMirrorPresence): { topology: string | undefined; hosts: BridgeHost[] } | undefined => {
  const projection = ingressProjection(presence);
  if (projection) return projection;
  const hosts = ingressHosts(presence);
  return hosts.length ? { topology: undefined, hosts } : undefined;
};
const ingressSchedule = (sample: NonNullable<ReturnType<typeof ingressBaseline>>, observedAt: number, leaseVersion: number, useDeadline = true) => {
  const remaining = Math.min(...sample.hosts.map(host => Math.min(BRIDGE_LEASE_MS, host.expiresAt - host.observedAt!)));
  return { ...sample, leaseVersion, renewAt: observedAt + remaining / 2,
    deadlineAt: useDeadline ? observedAt + remaining - Math.min(1_000, remaining / 2) : Infinity };
};

interface PresencePassStats {
  minute: number; passes: number; failed: number; ackMs: number[]; installMaxMs: number; ingressOffered: number;
  renewed: number; skippedExpired: number; retained: number;
}

export class MeshBridge {
  #cursor: CursorFile | undefined;
  #seen = { toRemote: new Set<string>(), toLocal: new Set<string>() };
  #presenceAt = Number.NEGATIVE_INFINITY;
  #presenceSync: Promise<void> | undefined;
  #ingress: ReturnType<typeof ingressSchedule> | undefined;
  #ingressFlight: Promise<void> | undefined;
  #ingressTimer: ReturnType<typeof setTimeout> | undefined;
  #remoteLeaseVersion = 0;
  /** One trailing refresh obligation; a sample begun before its latest miss cannot clear it. */
  #unaddressedRefreshAt: number | undefined;
  #unaddressedRefreshMs = UNADDRESSED_REFRESH_MS;
  #unaddressedRefreshVersion = 0;
  /** An unknown outbound recipient retains its source boundary until the trailing sample lands. */
  #unaddressedSequence: number | undefined;
  /** Only source events already present before the successful sample may trust its absence. */
  #unaddressedSampleThrough: number | undefined;
  #staleAdmission: BridgeStaleIncarnationError | undefined;
  #stopped = false;
  #stopTask: Promise<void> | undefined;
  #ready = false;
  readonly #relayDeliveries = new Set<Promise<void>>();
  #wake: (() => void) | undefined;
  /** Ends a startWithBackoff() wait at once on stop(). */
  #startBackoffWake: (() => void) | undefined;
  #notificationMode = false;
  #changesPending = false;
  #notificationError: Error | undefined;
  #presenceVersion = 0;
  #syncedPresenceVersion = 0;
  #leaseVersion = 0;
  #syncedLeaseVersion = 0;
  #leaseRenewAt = Infinity;
  #relayLeaseVersion = 0;
  #syncedRelayLeaseVersion = 0;
  #legacyPolling = false;
  #expiryAt = Infinity;
  /** A pass whose ACK (or local install) retained a lease: the next pass runs by this time. A later
   * retained pass never moves it later; only a complete pass that retained nothing clears it. */
  #retainedRecheckAt = Infinity;
  /** After a failed or ambiguous pass, the next one asks no side to elide anything. */
  #retainForced = false;
  /** Counters for one `bridge presence-pass v1` line per non-idle minute. */
  #passStats: PresencePassStats | undefined;
  #passStatsTimer: ReturnType<typeof setTimeout> | undefined;
  /** The loop's current pass, so stop() can fence it before the final withdrawal. */
  #running: Promise<void> = Promise.resolve();
  /** run()'s two direction loops (smarty-dev#9751); stop() fences on them too. */
  #directions: Promise<void> = Promise.resolve();
  readonly #directionPending: Record<Direction, boolean> = { toRemote: false, toLocal: false };
  readonly #directionBackoff: Record<Direction, boolean> = { toRemote: false, toLocal: false };
  readonly #directionMirrorBackoff: Record<Direction, boolean> = { toRemote: false, toLocal: false };
  readonly #directionWake: Partial<Record<Direction, (reason?: DirectionWakeReason) => void>> = {};
  readonly #directionWakeReason: Partial<Record<Direction, DirectionWakeReason>> = {};
  /** Independent latch: presence/sync wakes cannot overwrite a reconnect during an in-flight pass. */
  readonly #directionReconnectPending: Record<Direction, boolean> = { toRemote: false, toLocal: false };
  /** The retained-boundary retry kind currently being consumed by a direction pass. */
  readonly #membershipAttempt: Partial<Record<Direction, "safety" | "grace">> = {};
  /** Next missed-notification delay; a real notification clears it, sync completion does not. */
  readonly #membershipSafetyDelay: Partial<Record<Direction, number>> = {};
  /** Last sampled, admitted source deadlines: evidence to WAIT only, never authority to publish. */
  #sampledDeadlines = new Map<string, number>();
  /** At most one pending boundary per direction. Bodies stay in the durable source, before its cursor. */
  readonly #membershipRetryAt: Partial<Record<Direction, number>> = {};
  /** Worker tail busy retains a drain, independently of topology/membership retries. */
  readonly #tailRetryAt: Partial<Record<Direction, number>> = {};
  readonly #tailSafetyDelay: Partial<Record<Direction, number>> = {};
  readonly #membershipSequence: Partial<Record<Direction, number>> = {};
  #journalWindow = newJournalWindow();
  #journalDueAt = Infinity;
  #journalTimer: ReturnType<typeof setTimeout> | undefined;
  readonly #presenceInfo = new BridgeTelemetryGate();
  #presenceInfoLoggedAt = Number.NEGATIVE_INFINITY;
  readonly #partialPresence = new BridgeRepeatWarning(line => this.#log(line), () => this.#now());
  readonly #refusedWork = new Map<string, { warning: BridgeRepeatWarning; lastSeen: number; timer: ReturnType<typeof setTimeout> }>();
  #legacyNoBaselineWarned = false;
  #legacyNoBaselineOverdueReported = false;
  // Owner-page episode and retry state is separate from the informational hold deadline.
  readonly #legacyBaselineAlarm = new BridgeLegacyBaselineAlarmEpisode();
  /** The factory exception's token buckets (pi-fabric#876 review, P1-2; security pass, (c)). */
  readonly #factoryRate: Required<FactoryRate>;
  #factoryTokens: number;
  /** Bytes left in the byte bucket; below zero after an event bigger than its burst (a debt). */
  #factoryBytes: number;
  #factoryRefilledAt = Number.NEGATIVE_INFINITY;
  /** A deferred factory event holds the inbound drain until this time (this bridge's clock). */
  #factoryWaiting = false;
  /** Command id to the hub sender's replyTo, for commands this link carried out (smarty-dev#9751). */
  readonly #awaitingAck = new Map<string, { replyTo: string; target: string; targetId: string; expiresAt: number }>();
  #factoryRetryAt = Number.NEGATIVE_INFINITY;
  #factoryDeferrals = 0;
  #factoryLoggedAt = Number.NEGATIVE_INFINITY;
  /** One pending discard-only flush, never an idle/recurring checkpoint timer. */
  #discardCheckpointTimer: ReturnType<typeof setTimeout> | undefined;
  /** #save: the cursor directory's chain, fsynced once while its namespace stays as prepared (fs-r5-bridgecost). */
  #checkpointNamespace: ReceiptNamespace | undefined;
  #lastCursorAfter: Partial<Record<Direction, number>> = {};
  #directionHeads: Partial<Record<Direction, number>> = {};
  #quiescent = new Set<Direction>();
  #directionPendingSince: Partial<Record<Direction, number>> = {};
  #lastOkToRemote: number | undefined;
  #lastOkToLocal: number | undefined;
  #lastOkToRemoteMono: number | undefined;
  #lastOkToLocalMono: number | undefined;
  #lastRoundTripAt: number | undefined;
  #stallActive = false;
  #stallDirection: Direction | "both" | undefined;
  #watchdogTask: Promise<void> | undefined;
  #watchdogWake: (() => void) | undefined;
  readonly #deliveryAge: BridgeDeliveryAgeMonitor;

  constructor(readonly options: MeshBridgeOptions) {
    this.#deliveryAge = new BridgeDeliveryAgeMonitor({ host: options.localName, peer: options.remoteName,
      ...(options.clock ? { clock: options.clock } : {}),
      log: line => this.#log(line), ...(options.publishDeliveryAgeAlarm ? { alarm: options.publishDeliveryAgeAlarm } : {}) });
    for (const name of [options.localName, options.remoteName]) {
      if (!validBridgeName(name)) throw new Error(`Invalid bridge name: ${name}`);
    }
    if (options.localName === options.remoteName) throw new Error("Bridge side names must differ");
    if (options.membershipRetryMs !== undefined && !(Number.isSafeInteger(options.membershipRetryMs) && options.membershipRetryMs > 0)) {
      throw new Error("membershipRetryMs needs a positive integer");
    }
    for (const [name, value] of Object.entries({ watchdogIntervalMs: options.watchdogIntervalMs,
      watchdogProbeTimeoutMs: options.watchdogProbeTimeoutMs, watchdogStallAfterMs: options.watchdogStallAfterMs,
      directionStallAfterMs: options.directionStallAfterMs })) {
      if (value !== undefined && !(Number.isSafeInteger(value) && value > 0)) throw new Error(`${name} needs a positive integer`);
    }
    const given = options.factoryRate ?? DEFAULT_FACTORY_RATE;
    const rate: Required<FactoryRate> = {
      perMinute: given.perMinute, burst: given.burst,
      bytesPerMinute: given.bytesPerMinute ?? DEFAULT_FACTORY_RATE.bytesPerMinute,
      byteBurst: given.byteBurst ?? DEFAULT_FACTORY_RATE.byteBurst,
    };
    if (!(Number.isFinite(rate.perMinute) && rate.perMinute > 0) || !(Number.isSafeInteger(rate.burst) && rate.burst > 0)) {
      throw new Error("factoryRate needs a positive perMinute and a positive integer burst");
    }
    if (!(Number.isSafeInteger(rate.bytesPerMinute) && rate.bytesPerMinute > 0) || !(Number.isSafeInteger(rate.byteBurst) && rate.byteBurst > 0)) {
      throw new Error("factoryRate needs a positive integer bytesPerMinute and byteBurst");
    }
    this.#factoryRate = rate;
    this.#factoryTokens = rate.burst;
    this.#factoryBytes = rate.byteBurst;
  }

  #now(): number {
    return (this.options.clock ?? Date.now)();
  }

  /** The factory buckets' event tokens now, both buckets refilled for the time since the last look. */
  #factoryTokensNow(): number {
    const now = this.#now();
    if (now > this.#factoryRefilledAt) {
      const { perMinute, burst, bytesPerMinute, byteBurst } = this.#factoryRate;
      const elapsed = now - this.#factoryRefilledAt;
      this.#factoryTokens = Math.min(burst, this.#factoryTokens + elapsed * perMinute / 60_000);
      this.#factoryBytes = Math.min(byteBurst, this.#factoryBytes + elapsed * bytesPerMinute / 60_000);
      this.#factoryRefilledAt = now;
    }
    return this.#factoryTokens;
  }

  /**
   * Whether one more factory event of `size` bytes fits, after `events` and `bytes` already
   * spent in this batch. An event bigger than the byte burst needs a full bucket and leaves a debt,
   * so it waits but is never stuck, and the bytes over any window stay bounded.
   */
  #factoryAffords(events: number, bytes: number, size: number): boolean {
    return events + 1 <= this.#factoryTokensNow() && bytes + Math.min(size, this.#factoryRate.byteBurst) <= this.#factoryBytes;
  }

  /**
   * The event a bridged event becomes on the far side. Its `from` is, inbound, the sender's
   * identity from this link's presence record (pi-fabric#876 security pass, (b)): the name, kind
   * and session id in the remote event's body never pass through, on any topic or recipient.
   * Outbound it is the hub's own event's sender.
   */
  #outbound(event: MeshEvent, rules: BridgeRules, direction: "toRemote" | "toLocal"): BridgePublish {
    if (this.#staleAdmission) throw this.#staleAdmission;
    const data = isObject(event.data) ? event.data : {};
    // smarty-dev#9751: a hub sender that is no participant (a factory host) still gets the ACK of a command
    // this link carried out for it. Only its own authenticated address: replyTo must be the carried command's
    // sender, published natively on the hub (verification "mesh", never a bridged copy), so no command can
    // point an ACK, and its result, at anyone else (pi-fabric#928 review P1). The record is bound to the
    // command's target and expires; bounded, oldest first out.
    if (direction === "toRemote" && event.topic === "fabric.control.command" && typeof data.commandId === "string" &&
        data.replyTo === event.from.id && event.verification === "mesh" && UNICAST_REPLY_TO.test(data.replyTo) &&
        typeof data.targetId === "string" && typeof event.to === "string") {
      const now = this.#now();
      this.#awaitingAck.delete(data.commandId);
      this.#awaitingAck.set(data.commandId, { replyTo: event.from.id, target: event.to, targetId: data.targetId, expiresAt: now + AWAITING_ACK_MS });
      for (const [id, awaited] of this.#awaitingAck) {
        if (this.#awaitingAck.size <= MAX_AWAITING_ACKS && awaited.expiresAt > now) break;
        this.#awaitingAck.delete(id);
      }
    }
    let from = event.from;
    if (direction === "toLocal" && rules.identities) {
      const identity = rules.identities.get(event.from.id);
      if (!identity) throw new BridgeOwnershipError(`${event.from.id} is no longer bound to bridge link ${this.options.remoteName}`);
      if (!sameIdentity(identity, event.from)) {
        this.options.debug?.(`toLocal: sender identity from its presence record, not the event: ${event.topic} ${event.id} from ${event.from.id}`);
      }
      from = identity;
    }
    // Sanitize legacy hub-log relays too. A current destination bridge must not replay
    // old private ACK text/results that reached the hub before the first-hop restriction.
    const relayedAck = event.topic === "fabric.control.ack" &&
      (direction === "toLocal" ? !rules.recipients.has(event.to!) :
        event.verification === "bridge" && bridgeStampOf(event)?.from !== this.options.localName);
    return {
      topic: event.topic, kind: event.kind, from,
      // ponytail: keep the required-recipient wire schema; only an admitted inbound record needs a role address.
      to: direction === "toLocal" && event.to === undefined && isHubFactoryEvent(event) ? HUB_FACTORY_RECIPIENT : event.to!,
      ...(event.verification === "mesh" || event.verification === "bridge" ? { principal: event.principal } : {}),
      ...(event.text !== undefined && !relayedAck ? { text: event.text } : {}),
      // An ACK that crosses only through the relay (its address is no hub recipient) carries just the outcome
      // fields, never the command's result payload (pi-fabric#928 SEC P1).
      data: { ...(relayedAck
        ? Object.fromEntries(Object.entries(data).filter(([field]) => RELAYED_ACK_FIELDS.has(field))) : data),
      bridge: direction === "toRemote" && bridgeStampOf(event)
        ? { ...bridgeStampOf(event)!, via: this.options.localName }
        : { from: direction === "toRemote" ? this.options.localName : this.options.remoteName, id: event.id } },
    } as BridgePublish;
  }

  /** Whether a remote event crosses only through the factory exception, so it spends a token. */
  #viaFactory(event: MeshEvent, rules: BridgeRules, direction: "toRemote" | "toLocal"): boolean {
    return direction === "toLocal" && !(typeof event.to === "string" && rules.recipients.has(event.to)) && isHubFactoryEvent(event);
  }

  /**
   * Over the factory rate: the inbound drain stops at this event, unforwarded, with the cursor
   * before it, and retries when its token is due (run() arms one timer for that; no notification is
   * needed and nothing polls). At most one line a minute reports the deferrals.
   */
  #deferFactory(event: MeshEvent, size: number): void {
    const now = this.#now();
    const { perMinute, burst, bytesPerMinute, byteBurst } = this.#factoryRate;
    const waitMs = Math.max(1, Math.ceil((1 - this.#factoryTokens) * 60_000 / perMinute),
      Math.ceil((Math.min(size, byteBurst) - this.#factoryBytes) * 60_000 / bytesPerMinute));
    this.#factoryWaiting = true;
    this.#factoryRetryAt = now + waitMs;
    this.#factoryDeferrals += 1;
    if (now - this.#factoryLoggedAt < FACTORY_RATE_LOG_MS) return;
    this.#factoryLoggedAt = now;
    this.#log(`toLocal: factory rate bound (${perMinute}/min, burst ${burst}; ${bytesPerMinute} bytes/min, burst ${byteBurst}): ${this.#factoryDeferrals} deferrals; ` +
      `waiting at ${event.topic} ${event.id}, retry in ${waitMs} ms; nothing dropped`);
    this.#factoryDeferrals = 0;
  }

  #log(message: string): void {
    this.options.log?.(message);
  }

  /** Accrue to this minute's presence-pass line; a pass in a new minute first reports the previous one. */
  #notePresencePass(update: (stats: PresencePassStats) => void): void {
    const now = Date.now();
    const minute = Math.floor(now / 60_000) * 60_000;
    if (this.#passStats && this.#passStats.minute !== minute) this.#flushPresencePass();
    if (!this.#passStats) {
      this.#passStats = { minute, passes: 0, failed: 0, ackMs: [], installMaxMs: 0, ingressOffered: 0,
        renewed: 0, skippedExpired: 0, retained: 0 };
      // Diagnostics only: on the load-captured timer, as the watchdog, so caller fake timers never see it.
      this.#passStatsTimer = setWatchdogTimeout(() => { this.#passStatsTimer = undefined; this.#flushPresencePass(); },
        Math.max(0, minute + 60_000 - now));
      this.#passStatsTimer.unref?.();
    }
    update(this.#passStats);
  }

  /** Hub-side pass timing: the early warning a 45 s lease alarm is not. Idle minutes print nothing. */
  #flushPresencePass(): void {
    if (this.#passStatsTimer !== undefined) clearWatchdogTimeout(this.#passStatsTimer);
    this.#passStatsTimer = undefined;
    const stats = this.#passStats;
    this.#passStats = undefined;
    // A pass's ACK, install and settle can land in different minutes: any recorded activity prints (passes may be 0).
    if (!stats || (stats.passes === 0 && stats.ingressOffered === 0 && stats.ackMs.length === 0 && stats.installMaxMs === 0 &&
      stats.renewed === 0 && stats.skippedExpired === 0 && stats.retained === 0)) return;
    const ackMax = stats.ackMs.reduce((max, value) => Math.max(max, value), Number.NEGATIVE_INFINITY);
    try {
      this.#log(`bridge presence-pass v1 peer=${this.options.remoteName} minute=${new Date(stats.minute).toISOString()} ` +
        `passes=${stats.passes} ackP50Ms=${percentile50(stats.ackMs) ?? "none"} ackMaxMs=${stats.ackMs.length ? ackMax : "none"} ` +
        `installMaxMs=${stats.installMaxMs} ingressOffered=${stats.ingressOffered} renewed=${stats.renewed} ` +
        `skippedExpired=${stats.skippedExpired} retained=${stats.retained} failed=${stats.failed}`);
    } catch { /* Diagnostics only. */ }
  }

  /** One per-link INFO line, no more than once a minute except the first baseline-outage alarm. */
  #reportPresenceInfo(): void {
    const now = this.#now();
    const remote = this.options.remote instanceof RemoteBridgeSide ? this.options.remote : undefined;
    const noBaselineCycles = remote?.legacyNoBaselineCycles ?? 0;
    const noBaselineSince = remote?.legacyNoBaselineSince;
    if (noBaselineCycles === 0) {
      this.#legacyNoBaselineWarned = false;
      this.#legacyNoBaselineOverdueReported = false;
    } else if (!this.#legacyNoBaselineWarned) {
      this.#log(`presence WARN: peer=${this.options.remoteName} partial cycles cannot be mirrored without a complete baseline; ` +
        `legacyNoBaselineCycles=${noBaselineCycles}; existing peer mirror is left untouched`);
      this.#legacyNoBaselineWarned = true;
    }
    if (remote && supportsLegacyBaselineAlarm(remote.supportsPartialPresence) && this.options.publishLegacyBaselineAlarm) {
      this.#legacyBaselineAlarm.observe({ peer: this.options.remoteName,
        sinceMs: noBaselineCycles > 0 ? noBaselineSince : undefined,
        sinceMonotonicMs: noBaselineCycles > 0 ? remote.legacyNoBaselineSinceMonotonic : undefined,
        at: now, monotonicAt: monotonicClock.now() }, this.options.publishLegacyBaselineAlarm,
      (error: unknown) => {
        this.#log(`presence alarm publish failed: peer=${this.options.remoteName}; ${error instanceof Error ? error.message : String(error)}`);
        this.#wake?.();
      });
    }
    const noBaselineOverdue = noBaselineCycles > 0 && noBaselineSince !== undefined &&
      now - noBaselineSince > LEGACY_PARTIAL_HOLD_MS;
    const overdueInfoDue = noBaselineOverdue && !this.#legacyNoBaselineOverdueReported;
    if (now - this.#presenceInfoLoggedAt < UNADDRESSED_LOG_MS && !overdueInfoDue) return;
    const renewedAt = remote?.lastPresenceRenewalAt ?? this.#presenceAt;
    const renewalAge = Number.isFinite(renewedAt) ? Math.max(0, now - renewedAt) : "never";
    const completedPartials = remote?.legacyCompletedPartials ?? 0;
    // Age advances even without activity. Compare renewal health, not the wall-clock age.
    const renewalHealth = renewalAge === "never" ? "never" : renewalAge > BRIDGE_LEASE_MS ? "late" : "current";
    const changed = this.#presenceInfo.due(`${renewalHealth}/${completedPartials}/${noBaselineCycles > 0}/${noBaselineOverdue}`, now);
    if (!changed && !overdueInfoDue) return;
    this.#presenceInfoLoggedAt = now;
    this.#log(`presence INFO: peer=${this.options.remoteName} renewalAgeMs=${renewalAge} ` +
      `legacyCompletedPartials=${completedPartials} legacyNoBaselineCycles=${noBaselineCycles}` +
      (noBaselineOverdue ? " legacy presence not renewed (no complete baseline)" : ""));
    if (noBaselineOverdue) this.#legacyNoBaselineOverdueReported = true;
  }

  #logIdempotencyConflict(direction: Direction, event: MeshEvent, error: unknown): void {
    const data = isObject(event.data) ? event.data : {};
    const key = typeof data.commandId === "string" ? data.commandId
      : isObject(error) && typeof error.idempotencyKey === "string" ? error.idempotencyKey : "unknown";
    this.#log(`${direction}: dropped idempotency conflict sequence ${event.sequence} event ${event.id} key ${key}`);
  }

  /** Count every miss by direction, stage and reason; enrich only the bounded samples. */
  #reportMiss(direction: Direction, event: MeshEvent, rules: BridgeRules,
    stage: MissStage, reason: MissReason, stale = false): void {
    try {
      const { misses, samples } = this.#openJournalWindow();
      const key = `${direction}/${stage}/${reason}`;
      misses.set(key, (misses.get(key) ?? 0) + 1);
      if (samples.length >= 5 || samples.some(sample =>
        sample.eventId === event.id && sample.direction === direction && sample.stage === stage)) {
        this.#journalWindow.suppressedMissSamples++;
        return;
      }
      const to = typeof event.to === "string" ? event.to : "(none)";
      const local = direction === "toRemote" && (rules.reservedRecipients?.has(to) ||
        this.options.local.excludesRecipient?.(to)) && !rules.relayOrigins?.has(to);
      const held = direction === "toRemote" ? this.options.local.holds?.(to) : rules.recipients.has(to);
      const classification = local ? "local" : stale ? "stale" : held ? "held"
        : this.options.local.mirrored?.(to) || this.options.diagnosticTargetAdmitted?.(to, direction) ? "stale" : "not-admitted";
      samples.push({ eventId: event.id, direction, stage,
        detail: `direction=${direction} event=${JSON.stringify(event.id.slice(0, 160))} ` +
          `recipient=${JSON.stringify(to.slice(0, 160))} classification=${classification} stage=${stage}` });
    } catch { /* Diagnostics must not affect cursor, admission or retry decisions. */ }
  }

  /** An unaddressed event: sampled INFO detail, existing debug detail and aggregate INFO count. */
  #notAddressed(direction: "toRemote" | "toLocal", event: MeshEvent, rules: BridgeRules): void {
    this.#reportMiss(direction, event, rules, "filter", "recipient-not-addressed");
    const unaddressed = this.#journalWindow;
    unaddressed.count += 1;
    unaddressed[direction] += 1;
    // A remote event to the factory's role that did not cross (pi-fabric#876 post-install gate).
    if (direction === "toLocal" && event.to === HUB_FACTORY_RECIPIENT) unaddressed.factory += 1;
    if (!unaddressed.topics.has(event.topic)) {
      if (unaddressed.topics.size < UNADDRESSED_TOPICS) unaddressed.topics.add(event.topic);
      else unaddressed.more = true;
    }
    this.options.debug?.(`${direction}: not addressed across: ${event.topic} ${event.id} from ${
      isObject(event.from) ? String(event.from.id) : "?"} to ${String(event.to ?? "(none)")}`);
  }

  /** One trailing flush for a nonempty window gives the last burst a receipt without idle polling. */
  #openJournalWindow(): ReturnType<typeof newJournalWindow> {
    const now = this.#now();
    if (now >= this.#journalDueAt) this.#reportJournalWindow();
    if (!this.#stopped && this.#journalTimer === undefined) {
      this.#journalDueAt = now + UNADDRESSED_LOG_MS;
      this.#journalTimer = setTimeout(() => this.#reportJournalWindow(), UNADDRESSED_LOG_MS);
      this.#journalTimer.unref?.();
    }
    return this.#journalWindow;
  }

  #reportJournalWindow(): void {
    if (this.#journalTimer !== undefined) clearTimeout(this.#journalTimer);
    this.#journalTimer = undefined;
    this.#journalDueAt = Infinity;
    const window = this.#journalWindow;
    const hasMisses = window.count > 0 || window.safety > 0 || window.misses.size > 0;
    const otherCounts = Object.entries(window.otherWorkRefusals).filter(([, count]) => count > 0);
    if (!hasMisses && otherCounts.length === 0) return;
    this.#journalWindow = newJournalWindow();
    const other = otherCounts.length ? `work refusals for other topics (${otherCounts.map(([dir, count]) => `${dir}=${count}`).join(", ")})` : "";
    try {
      if (!hasMisses) { this.#log(`bridge: ${other}`); return; }
      this.#log(`bridge: ${window.count} events not addressed across (topics: ${[...window.topics].join(", ")}${
        window.more ? ", ..." : ""}; toRemote ${window.toRemote}, toLocal ${window.toLocal} (to factory ${window.factory}); suppressed miss samples ${window.suppressedMissSamples}${
          window.safety > 0 ? `; safety wakes advancing retained boundaries ${window.safety}` : ""}${
          window.misses.size ? `; misses: ${[...window.misses].map(([key, count]) => `${key}=${count}`).join(", ")}` : ""}${
          window.samples.length ? `; samples: ${window.samples.map(sample => `[${sample.detail}]`).join(" ")}` : ""})${other ? `; ${other}` : ""}`);
    } catch { /* A diagnostic sink must not affect delivery or throw from the timer. */ }
  }

  #reportNotAllowedWork(direction: Direction, event: MeshEvent, firstLine: string): void {
    if (this.#stopped) return;
    const key = `${direction}: dropped ${event.topic}: not allowed`;
    const now = this.#now();
    const held = this.#refusedWork.get(key);
    if (held && now - held.lastSeen < BRIDGE_JOURNAL_REPEAT_MS) {
      held.lastSeen = now;
      held.warning.note(key, { firstLine });
      return;
    }
    if (held) {
      clearTimeout(held.timer);
      this.#refusedWork.delete(key);
      held.warning.end();
    }
    // Keep the topic-keyed diagnostics bounded even if every event has a different topic.
    if (this.#refusedWork.size >= 32) {
      this.#openJournalWindow().otherWorkRefusals[direction]++;
      return;
    }
    const warning = new BridgeRepeatWarning(line => this.#log(line), () => this.#now());
    const expire = (): void => {
      const entry = this.#refusedWork.get(key);
      if (!entry) return;
      const remaining = entry.lastSeen + BRIDGE_JOURNAL_REPEAT_MS - this.#now();
      if (remaining > 0) {
        entry.timer = setTimeout(expire, remaining);
        entry.timer.unref?.();
      } else {
        this.#refusedWork.delete(key);
        warning.end();
      }
    };
    const timer = setTimeout(expire, BRIDGE_JOURNAL_REPEAT_MS);
    timer.unref?.();
    this.#refusedWork.set(key, { warning, lastSeen: now, timer });
    warning.note(key, { firstLine });
  }

  #closeJournalDiagnostics(): void {
    this.#reportJournalWindow();
    for (const { warning, timer } of this.#refusedWork.values()) {
      clearTimeout(timer);
      warning.end("shutdown");
    }
    this.#refusedWork.clear();
    this.#partialPresence.end("shutdown");
  }

  async #reconcileSeen(budgetMs = this.options.startDeadlineMs ?? BRIDGE_START_DEADLINE_MS): Promise<void> {
    const cursor = this.#cursor!; // start() initialized it, or run() already observed readiness.
    const started = monotonicClock.now();
    let failed = false;
    let recoveryWorkStarted = false;
    const check = (recoveryWork = false): void => {
      if (this.#stopped || failed) throw new Error("Bridge recovery cancelled");
      if (this.#notificationError) throw this.#notificationError;
      recoveryWorkStarted ||= recoveryWork;
      // Head-only reconciliation still observes cancellation, but spends no recovery budget.
      if (recoveryWork && monotonicClock.now() - started >= budgetMs) throw new Error(`Bridge recovery exceeded ${budgetMs} ms startup budget`);
    };
    try {
      const [toRemote, toLocal] = await Promise.all([
        allBridgedIds(this.options.remote, cursor.toRemote.mark, check, line => this.#log(`recovery (toRemote): ${line}`)),
        allBridgedIds(this.options.local, cursor.toLocal.mark, check, line => this.#log(`recovery (toLocal): ${line}`)),
      ]);
      check(recoveryWorkStarted);
      this.#seen = { toRemote, toLocal };
    } finally { failed = true; }
  }

  /** Restore event recovery and reconcile live participants on every (re)connect. */
  async start(recoveryBudgetMs = this.options.startDeadlineMs ?? BRIDGE_START_DEADLINE_MS): Promise<void> {
    if (this.#stopped) throw relayUnavailable();
    this.#ready = false;
    this.#quiescent.clear();
    this.#unaddressedRefreshMs = parseBridgeUnaddressedRefreshMs(process.env.FABRIC_BRIDGE_UNADDRESSED_REFRESH_MS);
    if (this.#unaddressedRefreshMs !== UNADDRESSED_REFRESH_MS) {
      this.#log(`bridge: unaddressed membership refresh ${this.#unaddressedRefreshMs} ms`);
    }
    // Cursors recover events, not presence. A reconnect may follow lease expiry or pruning,
    // even when this instance's previous presence pass would not yet be due (#5036).
    this.#presenceAt = Number.NEGATIVE_INFINITY;
    const { local, remote, localName, remoteName } = this.options;
    let saved: CursorFile | undefined;
    try {
      const value = JSON.parse(readFileRetrying(this.options.cursorPath)) as CursorFile;
      if (value?.format === 1 && value.local === localName && value.remote === remoteName) saved = value;
      else this.#log(`cursor ${this.options.cursorPath} is for another bridge; starting at the heads`);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    }
    if (saved) {
      this.#cursor = saved;
      this.#lastCursorAfter = { toRemote: saved.toRemote.after, toLocal: saved.toLocal.after };
    } else {
      const [localHead, remoteHead]: [BridgeHead, BridgeHead] = await Promise.all([
        local.latestCursor?.() ?? local.latestSequence().then(through => ({ through })),
        remote.latestCursor?.() ?? remote.latestSequence().then(through => ({ through })),
      ]);
      this.#cursor = {
        format: 1, local: localName, remote: remoteName,
        toRemote: { after: localHead.through, ...(localHead.offset !== undefined ? { offset: localHead.offset } : {}), mark: remoteHead.through },
        toLocal: { after: remoteHead.through, ...(remoteHead.offset !== undefined ? { offset: remoteHead.offset } : {}), mark: localHead.through },
      };
      this.#save();
    }
    await this.#reconcileSeen(recoveryBudgetMs);
    // Read CURRENT natives (including participants/ files), never a saved projection set.
    // Reconcile against the destination under its lock: unchanged digests skip state writes,
    // but lost records must be recreated and missing sources must not have their lease renewed.
    await this.syncPresence();
    if (!this.#stopped) {
      this.#ready = true;
      this.#lastRoundTripAt = monotonicClock.now();
      this.#clearStallReason();
    }
  }

  /**
   * start() for the CLI's readiness barrier (smarty-dev#13645). A first pass that meets busy custody rejects
   * with a retryable MeshLockTimeoutError, so readiness never passes with a lease missing (re-audit P2-1).
   * For example, another link's mirror pass or lease effect may hold the zero-wait host-lease additions gate.
   * That is contention, not a refusal: this backs off and starts again on run()'s own lock and WAL-cap
   * schedule, as run() does when it restarts a link, instead of ending the link. A permanent refusal (a stale
   * incarnation, a transport failure) or stop() still ends it.
   *
   * The wait is bounded by `deadlineMs` (pi-fabric#1562 review P2): the last attempt is made at the deadline,
   * and a refusal then throws BridgeStartDeadlineError, so the CLI exits 1 with a reason. It logs the first
   * refusal, again whenever the refusal's type changes, and once a minute while it waits.
   */
  async startWithBackoff(deadlineMs = this.options.startDeadlineMs ?? BRIDGE_START_DEADLINE_MS): Promise<void> {
    let retryMs = LOCK_RETRY_MIN_MS;
    let walCapDelay: number | undefined;
    const startedAt = this.#now();
    const recoveryBudgetMs = Math.max(0, Math.min(deadlineMs, this.options.startDeadlineMs ?? BRIDGE_START_DEADLINE_MS));
    let attempts = 0;
    let loggedAt: number | undefined;
    let loggedKind: string | undefined;
    for (;;) {
      attempts += 1;
      // Keep a finite per-attempt recovery budget, capped by the caller's start bound (the CLI
      // passes its remaining watchdog time here). Shrinking it to zero on the final attempt
      // would replace the actual busy refusal, or prevent that attempt from succeeding.
      try { return await this.start(recoveryBudgetMs); }
      catch (error) {
        if (this.#stopped || !isBridgeRetryable(error)) throw error;
        const now = this.#now();
        const waitedMs = Math.max(0, now - startedAt);
        if (waitedMs >= deadlineMs) throw new BridgeStartDeadlineError(waitedMs, deadlineMs, attempts, error);
        let delay = retryMs;
        retryMs = Math.min(retryMs * 2, LOCK_RETRY_MAX_MS);
        if (error instanceof BridgeMirrorDeferredError || isMeshStateWalCap(error)) {
          delay = walCapDelay = walCapRetryDelay(walCapDelay, this.options.walCapRetryMinMs);
        }
        delay = Math.min(delay, deadlineMs - waitedMs);
        const label = error instanceof BridgeMirrorDeferredError ? "bridge mirror degraded" : meshBusyLabel(error);
        const kind = `${label}|${error instanceof Error ? error.name : typeof error}|${String((error as { code?: unknown }).code ?? "")}`;
        if (loggedAt === undefined || kind !== loggedKind || now - loggedAt >= START_WAIT_LOG_MS) {
          const waiting = loggedAt === undefined ? "" : ` (waiting ${waitedMs} ms of ${deadlineMs} ms, ${attempts} attempts)`;
          this.#log(`start: ${label}; retrying in ${delay} ms${waiting}: ${meshDeferredSummary(error)}`);
          loggedAt = now;
          loggedKind = kind;
        }
        await new Promise<void>((resolve) => {
          const wake = (): void => {
            clearTimeout(timer);
            if (this.#startBackoffWake === wake) this.#startBackoffWake = undefined;
            resolve();
          };
          const timer = setTimeout(wake, delay);
          this.#startBackoffWake = wake;
        });
      }
    }
  }

  /**
   * Destination-link admission for authenticated delivery-only IPC. The sourceRemote is
   * supplied by the UDS registry, never inferred from the event. No hub publication here.
   */
  deliverRelay(sourceRemote: string, input: BridgePublish): Promise<void> {
    const work = this.#deliverRelay(sourceRemote, input).catch((error: unknown) => {
      if (isIdempotencyKeyReused(error)) throw new FabricIdempotencyKeyReusedError();
      throw relayUnavailable();
    });
    this.#relayDeliveries.add(work);
    void work.then(() => this.#relayDeliveries.delete(work), () => this.#relayDeliveries.delete(work));
    return work;
  }

  async #deliverRelay(sourceRemote: string, input: BridgePublish): Promise<void> {
    const { local, remote, localName, remoteName } = this.options;
    const ready = (): boolean => this.#ready && !this.#stopped && !this.#notificationError;
    if (!ready() || !validBridgeName(sourceRemote) || sourceRemote === remoteName || sourceRemote === localName) throw relayUnavailable();
    const pub = checkBridgePublish(input);
    const stamp = pub.data.bridge;
    if (pub.topic !== "fabric.control.command" || stamp.from !== sourceRemote || hasHubHop(pub) || !stamp.id ||
      pub.data.destinationRemoteHost !== remoteName || typeof pub.data.commandId !== "string" || !pub.data.commandId) throw relayUnavailable();
    // One normal refresh when due, then fresh hub authority; no remote-supplied origin maps.
    const { remote: owned } = await this.#authority();
    const relays = await local.relayPresence?.() ?? { hosts: [], participants: [] };
    const identities = senderIdentities(relays);
    const identity = identities.get(pub.from.id);
    const rules: BridgeRules = { recipients: remoteAddresses(owned),
      relayOrigins: new Map(relays.hosts.map(host => [host.record.id, host.record.remoteHost!])) };
    const event: MeshEvent = { ...pub, id: stamp.id, sequence: 0, createdAt: this.#now(), verification: "bridge" };
    if (!ready() || !identity || !sameIdentity(identity, pub.from) || this.#refusal(event, rules, "toRemote") ||
      local.relayOrigin?.(pub.from.id) !== sourceRemote || !local.holds?.(pub.to)) throw relayUnavailable();
    // Reuse this destination's OWN connected remote side, preserving the original source
    // event id. The destination store's commandId dedupe survives lost UDS receipts/retries.
    const receipt = await remote.publish({ ...pub, from: identity, data: { ...pub.data, bridge: { ...stamp, via: localName } } });
    // A fulfilled RPC is not confirmation by itself. Missing/malformed receipts are
    // delivery-unknown, just like a lost response, and cannot authorize a hub envelope.
    if (!Number.isSafeInteger(receipt?.sequence) || receipt.sequence <= 0) throw relayUnavailable();
  }

  #save(): void {
    if (this.#discardCheckpointTimer !== undefined) clearTimeout(this.#discardCheckpointTimer);
    this.#discardCheckpointTimer = undefined;
    // Only a drained direction can exclude destination events from restart dedupe. Reuse the
    // opposite drain/watchdog's observed head; never add head RPCs to an otherwise idle bridge.
    if (this.#cursor) for (const direction of this.#quiescent) {
      const head = this.#directionHeads[direction === "toRemote" ? "toLocal" : "toRemote"];
      if (head !== undefined) this.#cursor[direction].mark = Math.max(this.#cursor[direction].mark, head);
    }
    const directory = path.dirname(this.options.cursorPath);
    // fs-r5-bridgecost: the full directory chain (every ancestor through the root) is paid when first prepared,
    // and again only after a directory was created or the prepared namespace no longer names this one. Each
    // checkpoint still fsyncs its file, renames it atomically and fsyncs the cursor directory itself, so the
    // new entry is durable. No preparation (Windows, a namespace race) keeps the per-checkpoint chain barrier.
    if (fs.mkdirSync(directory, { recursive: true, mode: 0o700 }) !== undefined) this.#checkpointNamespace = undefined;
    this.#checkpointNamespace ??= prepareReceiptNamespace(directory);
    const prepared = this.#checkpointNamespace;
    writeJsonAtomic(this.options.cursorPath, this.#cursor, { mode: 0o600, durable: true, syncDirectory: (synced) => {
      if (syncPreparedLeaf(prepared, synced)) return;
      this.#checkpointNamespace = undefined;
      syncDirectoryChain(synced);
    } });
    if (!this.#cursor) return;
    const now = Date.now();
    for (const direction of ["toRemote", "toLocal"] as const) {
      const after = this.#cursor[direction].after;
      const previous = this.#lastCursorAfter[direction];
      this.#lastCursorAfter[direction] = after;
      if (previous === undefined || after > previous) this.#noteDirectionSuccess(direction, now, monotonicClock.now());
    }
  }

  #deferDiscardCheckpoint(): void {
    if (this.#discardCheckpointTimer !== undefined || this.#stopped) return;
    this.#discardCheckpointTimer = setTimeout(() => {
      this.#discardCheckpointTimer = undefined;
      if (this.#stopped) return;
      try { this.#save(); }
      catch (error) {
        this.#notificationError ??= error instanceof Error ? error : new Error(String(error));
        this.#wake?.();
      }
    }, 1_000);
  }

  #noteDirectionSuccess(direction: Direction, at: number, monotonicAt: number): void {
    if (direction === "toRemote") {
      this.#lastOkToRemote = at;
      this.#lastOkToRemoteMono = monotonicAt;
    } else {
      this.#lastOkToLocal = at;
      this.#lastOkToLocalMono = monotonicAt;
    }
    // A still-pending backlog restarts at actual cursor progress, not the next probe.
    // Crossing its last sampled head ends that backlog: later work must not inherit idle time.
    const head = this.#directionHeads[direction];
    if ((head !== undefined && this.#cursor && this.#cursor[direction].after < head) || this.#tailRetryAt[direction] !== undefined) {
      this.#directionPendingSince[direction] = monotonicAt;
    } else delete this.#directionPendingSince[direction];
  }

  #clearStallReason(): void {
    try { writeFileAtomic(bridgeStallReasonPath(this.options.cursorPath), "", { mode: 0o600, durable: true }); }
    catch { this.#log("could not clear the previous bridge stall reason file"); }
  }

  #recordStallReason(line: string): void {
    this.#log(line.slice("mesh-bridge: ".length));
    try { writeFileAtomic(bridgeStallReasonPath(this.options.cursorPath), `${line}\n`, { mode: 0o600, durable: true }); }
    catch { this.#log("could not atomically write the bridge stall reason file"); }
  }

  #clearStallOnProgress(direction: Direction): void {
    if (!this.#stallActive || (this.#stallDirection !== "both" && this.#stallDirection !== direction)) return;
    this.#stallActive = false;
    this.#stallDirection = undefined;
    this.#clearStallReason();
  }

  async #raiseStall(direction: Direction | "both", reason: string, fatal: boolean): Promise<void> {
    if (this.#stopped) return;
    if (!this.#stallActive) {
      this.#stallActive = true;
      this.#stallDirection = direction;
      const atMs = Date.now();
      const at = new Date(atMs).toISOString();
      const safeReason = reason.replace(/[\r\n]/g, " ");
      const alarm: BridgeStallAlarm = {
        v: 1, host: this.options.localName, peer: this.options.remoteName, direction,
        lastOkToRemote: this.#lastOkToRemote === undefined ? null : new Date(this.#lastOkToRemote).toISOString(),
        lastOkToLocal: this.#lastOkToLocal === undefined ? null : new Date(this.#lastOkToLocal).toISOString(),
        stallId: nextBridgeStallId(), reason: safeReason, at,
      };
      this.#recordStallReason(`mesh-bridge: stall v1 host=${alarm.host} peer=${alarm.peer} direction=${alarm.direction} at=${alarm.at} ` +
        `lastOkToRemote=${alarm.lastOkToRemote ?? "never"} lastOkToLocal=${alarm.lastOkToLocal ?? "never"} ` +
        `stallId=${alarm.stallId} reason=${alarm.reason} restartCount=unknown`);
      try { await this.options.publishStallAlarm?.(alarm); }
      catch { this.#log("could not publish fabric.alarm bridge-stall"); }
    }
    if (fatal && !this.#stopped) {
      const error = new Error(`Bridge ${direction} stalled`);
      if (this.options.remote.closeGracefully) this.options.remote.closeGracefully(error);
      else this.options.remote.close?.(error);
    }
  }

  async #watchdogProbe(): Promise<void> {
    const cursor = this.#cursor;
    if (!cursor || this.#stopped) return;
    const timeoutMs = this.options.watchdogProbeTimeoutMs ?? BRIDGE_WATCHDOG_PROBE_TIMEOUT_MS;
    let direction: Direction | "both" = "both";
    try {
      const ping = await this.options.remote.watchdogPing?.(timeoutMs);
      if (ping && typeof ping.busy !== "boolean") throw new Error("invalid bridge ping");
      // A ping has no committed head. Keep only already-known pending work for the
      // directional stall checks; never turn responsiveness into a delivery receipt.
      const remoteHead = ping ? Math.max(cursor.toLocal.after, this.#directionHeads.toLocal ?? 0)
        : await (this.options.remote.watchdogHead?.(timeoutMs) ?? this.options.remote.latestSequence());
      const localHead = await this.options.local.latestSequence();
      if (this.#stopped) return;
      if (!Number.isSafeInteger(remoteHead) || remoteHead < 0 || !Number.isSafeInteger(localHead) || localHead < 0) {
        throw new Error("invalid mesh sequence from watchdog probe");
      }
      const wallNow = Date.now();
      const now = monotonicClock.now();
      this.#directionHeads = { toRemote: localHead, toLocal: remoteHead };
      const pendingToRemote = cursor.toRemote.after < localHead;
      const pendingToLocal = cursor.toLocal.after < remoteHead || this.#tailRetryAt.toLocal !== undefined;
      // Start the deadline when pending work is observed, not at the last success:
      // time spent idle (or awaiting this probe) is not time spent stalled.
      if (!pendingToRemote) this.#noteDirectionSuccess("toRemote", wallNow, now);
      else this.#directionPendingSince.toRemote ??= now;
      if (!pendingToLocal) {
        if (!ping) this.#noteDirectionSuccess("toLocal", wallNow, now);
        else delete this.#directionPendingSince.toLocal;
      } else this.#directionPendingSince.toLocal ??= now;
      // Probes observe heads only. Direction loops own forwarding wakes through notifications
      // and their bounded missed-notification safety timers; a probe must not trigger membership.
      const directionalAfter = this.options.directionStallAfterMs ?? BRIDGE_DIRECTION_STALL_AFTER_MS;
      // Each cursor advance resets its own pending clock; progress in the other direction
      // cannot hide a wedge, and a backlog that keeps advancing is not a stall.
      if (pendingToRemote && now - this.#directionPendingSince.toRemote! >= directionalAfter) {
        direction = "toRemote";
        await this.#raiseStall(direction, `no toRemote acknowledgement for ${Math.floor(now - this.#directionPendingSince.toRemote!)} ms while toLocal ${pendingToLocal ? "has pending work" : "remains current"}`, true);
        return;
      }
      if (pendingToLocal && now - this.#directionPendingSince.toLocal! >= directionalAfter) {
        direction = "toLocal";
        await this.#raiseStall(direction, `no toLocal event receipt for ${Math.floor(now - this.#directionPendingSince.toLocal!)} ms while toRemote ${pendingToRemote ? "has pending work" : "remains current"}`, true);
        return;
      }

      if (ping) {
        this.#lastRoundTripAt = now;
        this.options.notifyWatchdog?.(); // Liveness only; the stall checks above still own delivery.
        return;
      }
      const progressFreshMs = Math.max((this.options.watchdogIntervalMs ?? BRIDGE_WATCHDOG_INTERVAL_MS) * 2, timeoutMs * 2);
      const toRemoteWorking = !pendingToRemote || now - (this.#lastOkToRemoteMono ?? Number.NEGATIVE_INFINITY) <= progressFreshMs;
      const toLocalWorking = !pendingToLocal || now - (this.#lastOkToLocalMono ?? Number.NEGATIVE_INFINITY) <= progressFreshMs;
      // One live direction is enough to keep the service watchdog satisfied while the opposite
      // direction earns its longer independent stall deadline.
      if (toRemoteWorking || toLocalWorking) {
        this.#lastRoundTripAt = now;
        // A successful head probe is not event-delivery recovery. Only a real receipt
        // in the stalled direction (or restart) ends its alarm episode.
        this.options.notifyWatchdog?.();
        return;
      }
      const stalledFor = this.#lastRoundTripAt === undefined ? Infinity : Math.floor(now - this.#lastRoundTripAt);
      const stallAfter = this.options.watchdogStallAfterMs ?? BRIDGE_WATCHDOG_STALL_AFTER_MS;
      if (stalledFor >= stallAfter) {
        direction = pendingToRemote && pendingToLocal ? "both" : pendingToRemote ? "toRemote" : "toLocal";
        await this.#raiseStall(direction, `no successful round trip for ${stalledFor} ms`, false);
      }
    } catch {
      if (this.#stopped) return;
      const now = monotonicClock.now();
      const stalledFor = this.#lastRoundTripAt === undefined ? Infinity : Math.floor(now - this.#lastRoundTripAt);
      const stallAfter = this.options.watchdogStallAfterMs ?? BRIDGE_WATCHDOG_STALL_AFTER_MS;
      if (stalledFor >= stallAfter) await this.#raiseStall(direction, `no successful round trip for ${stalledFor} ms`, false);
    }
  }

  async #watchdogLoop(running: () => boolean): Promise<void> {
    while (running()) {
      await new Promise<void>(resolve => {
        const timer = setWatchdogTimeout(() => {
          if (this.#watchdogWake === wake) this.#watchdogWake = undefined;
          resolve();
        }, this.options.watchdogIntervalMs ?? BRIDGE_WATCHDOG_INTERVAL_MS);
        timer.unref?.();
        const wake = (): void => { clearWatchdogTimeout(timer); resolve(); };
        this.#watchdogWake = wake;
      });
      if (running()) await this.#watchdogProbe();
    }
  }

  /** Mirror each side's live roots into the other; concurrent callers share one pass. */
  syncPresence(): Promise<void> {
    if (this.#staleAdmission) return Promise.reject(this.#staleAdmission);
    if (this.#presenceSync) {
      this.options.debug?.("presence sync: joined in-flight pass");
      return this.#presenceSync;
    }
    const startedAt = this.options.debug ? performance.now() : 0;
    if (this.options.debug) {
      const dueAt = Math.min(this.#expiryAt, this.#nextLeaseFlush(), this.#retainedRecheckAt, this.#unaddressedRefreshAt ?? Infinity);
      this.options.debug(`presence stage op=full-start overdueMs=${Math.max(0, Date.now() - dueAt)} membershipPending=${this.#presenceVersion !== this.#syncedPresenceVersion}`);
    }
    return this.#presenceSync = this.#syncPresence().finally(() => {
      this.#presenceSync = undefined;
      this.#scheduleIngress(); // A timed-out mirror may still own its transport slot.
      this.options.debug?.(`presence sync: settled after ${performance.now() - startedAt} ms`);
    });
  }

  #clearIngressTimer(): void {
    if (this.#ingressTimer !== undefined) clearTimeout(this.#ingressTimer);
    this.#ingressTimer = undefined;
  }

  #scheduleIngress(): void {
    this.#clearIngressTimer();
    const { local, remote } = this.options;
    const baseline = this.#ingress;
    // Ordinary passes keep their existing cadence. Only a pending outbound mirror permits this
    // extra read: the inbound leg then renews on its own schedule, never behind the outbound ACK.
    // Membership churn and partial passes do not disarm it; a changed topology installs in full.
    if (!this.#notificationMode || this.#stopped || this.#staleAdmission || this.#ingressFlight ||
      !baseline || !(local instanceof StoreBridgeSide) ||
      !(remote instanceof RemoteBridgeSide) || !remote.ingressLeases || !remote.pendingMirrorTraffic) return;
    const due = Math.min(baseline.deadlineAt, baseline.leaseVersion !== this.#remoteLeaseVersion ? baseline.renewAt : Infinity);
    if (!Number.isFinite(due)) return;
    this.#ingressTimer = setTimeout(() => {
      this.#ingressTimer = undefined;
      if (this.#stopped || this.#staleAdmission || this.#ingress !== baseline ||
        !remote.pendingMirrorTraffic || !remote.ingressLeases) return;
      this.options.debug?.(`presence stage op=ingress dueLagMs=${Math.max(0, Date.now() - due)}`);
      const sampleIngress = remote.ingressLeases;
      const leaseVersion = this.#remoteLeaseVersion;
      const observedAt = Date.now(); // Before sending; a late read or commit cannot extend the sample.
      const stillCurrent = () => this.#notificationMode && !this.#stopped && !this.#staleAdmission &&
        this.#ingress === baseline;
      this.#ingressFlight = (async () => {
        const claimed = await sampleIngress();
        this.options.debug?.(`presence stage op=ingress-reply elapsedMs=${Date.now() - observedAt}`);
        if (!stillCurrent()) return;
        const next = ingressProjection(admitPresence(claimed, new Set(), this.options.remoteName));
        const prior = new Map(baseline.hosts.map(host => [host.record.id, host]));
        if (!next || next.topology !== baseline.topology || next.hosts.length !== prior.size || next.hosts.some(host => {
          const held = prior.get(host.record.id);
          return !held || host.record.updatedAt < held.record.updatedAt || host.expiresAt < held.expiresAt;
        })) {
          // Changed membership: install this sample's inbound leg now. Withdrawals still wait for
          // a full reconciliation after outbound settles.
          await this.#installIngress(claimed, observedAt, leaseVersion, stillCurrent);
          return;
        }
        const advancing = next.hosts.filter(host => {
          const held = prior.get(host.record.id)!;
          return host.record.updatedAt > held.record.updatedAt || host.expiresAt > held.expiresAt ||
            host.expiresAt - host.observedAt! > BRIDGE_LEASE_MS;
        });
        if (advancing.length) {
          await local.renewMirroredLeases(advancing, observedAt, stillCurrent);
          this.#notePresencePass(stats => { stats.ingressOffered += advancing.length; });
        }
        this.options.debug?.(`presence stage op=ingress-install elapsedMs=${Date.now() - observedAt}`);
        if (stillCurrent()) {
          // An unchanged, uncapped source buys no extra time. Wait for a new hint or
          // full reconciliation instead of resampling its last seconds in a loop.
          this.#ingress = ingressSchedule(next, observedAt, leaseVersion, advancing.length > 0);
          if (advancing.length) this.#wakeSyncedMembership();
        }
      })().catch(() => this.#deferIngress(baseline)).finally(() => {
        this.#ingressFlight = undefined;
        this.#scheduleIngress();
      });
    }, Math.max(0, due - Date.now()));
  }

  /** The inbound half of a pass alone, while its outbound ACK is pending. Partial: it installs and
   * renews only what the remote reported, under the same admission, and withdraws nothing. */
  async #installIngress(claimed: BridgePresence, observedAt: number, leaseVersion: number, stillCurrent: () => boolean): Promise<void> {
    const local = this.options.local as StoreBridgeSide;
    const { reserved } = await local.presence();
    if (!stillCurrent()) return;
    const remote = admitPresence(claimed, new Set(reserved), this.options.remoteName);
    const outcome = await local.mirror({ ...remote, partial: true }, observedAt, false, { report: true });
    this.#notePresencePass(stats => {
      stats.ingressOffered += remote.hosts.length;
      if (outcome) { stats.renewed += outcome.renewed; stats.skippedExpired += outcome.skippedExpired; }
    });
    this.options.debug?.(`presence stage op=ingress-full-install hosts=${remote.hosts.length} elapsedMs=${Date.now() - observedAt}`);
    if (!stillCurrent()) return;
    const sample = ingressBaseline(remote);
    this.#ingress = sample && ingressSchedule(sample, observedAt, leaseVersion);
    this.#wakeSyncedMembership();
  }

  #deferIngress(baseline: ReturnType<typeof ingressSchedule>): void {
    if (this.#stopped || this.#ingress !== baseline) return;
    this.options.debug?.("presence stage op=ingress-defer");
    this.#ingress = undefined;
    this.#presenceVersion++;
    this.#changesPending = true;
    this.#wake?.();
  }

  /** A pass already in flight may have sampled before this membership miss.
   * Settle it, then request/join one new sample before treating absence as definitive.
   * Failures still propagate; no polling or extra retry loop. */
  async #refreshMembership(): Promise<void> {
    const joined = this.#presenceSync !== undefined;
    await this.syncPresence();
    if (joined) await this.syncPresence();
  }

  #unaddressedRefreshDue(): boolean {
    return this.#unaddressedRefreshAt !== undefined && Date.now() >= this.#unaddressedRefreshAt;
  }

  /** Only the coordinator/step boundary runs miss-triggered presence work, never an event.
   * Join at most one pass: an older in-flight sample leaves the versioned obligation pending. */
  async #refreshUnaddressedMembership(): Promise<void> {
    this.#unaddressedRefreshAt = Date.now() + this.#unaddressedRefreshMs;
    await this.syncPresence();
  }

  #deferUnaddressedRefresh(): void {
    if (this.#stopped) return;
    this.#unaddressedRefreshVersion++;
    if (this.#unaddressedRefreshAt !== undefined) return;
    this.#unaddressedRefreshAt = Date.now() + this.#unaddressedRefreshMs;
    this.#wake?.();
  }

  async #syncPresence(): Promise<void> {
    const unaddressedRefreshVersion = this.#unaddressedRefreshVersion;
    // Capture BEFORE starting either presence read. Every successful post-miss sample can
    // release a hold (including a joined/notification sample), so bind its own source head
    // here, not after joining syncPresence() or after the remote snapshot has been taken.
    const unaddressedSampleThrough = this.#unaddressedRefreshAt !== undefined
      ? await this.options.local.latestSequence() : undefined;
    const legacyRemote = this.options.remote instanceof RemoteBridgeSide ? this.options.remote : undefined;
    const hadLegacyNoBaseline = (legacyRemote?.legacyNoBaselineCycles ?? 0) > 0;
    const syncedAt = Date.now();
    const presenceVersion = this.#presenceVersion;
    const leaseVersion = this.#leaseVersion;
    const relayLeaseVersion = this.#relayLeaseVersion;
    const remoteLeaseVersion = this.#remoteLeaseVersion;
    const localPresence = this.options.local.presence();
    // StoreBridgeSide.presence() scans synchronously before returning its promise. That
    // hub work precedes the remote request; do not charge it to the inbound sample's
    // 15 s lease. Still anchor BEFORE the RPC, never after its reply or mirror commit.
    const inboundObservedAt = Date.now();
    const [local, claimed] = await Promise.all([localPresence, this.options.remote.presence().then(result => {
      this.options.debug?.(`presence stage op=presence-reply elapsedMs=${Date.now() - inboundObservedAt}`);
      return result;
    })]);
    this.#ingress = undefined;
    this.#clearIngressTimer();
    const claimedValue: unknown = claimed;
    const claimedHosts = isObject(claimedValue) && Array.isArray(claimedValue.hosts)
      ? claimedValue.hosts.filter((host): host is BridgeHost => isObject(host)) : [];
    const remote = admitPresence(claimed, new Set(local.reserved), this.options.remoteName);
    if (this.#stopped) return;
    const relays = await this.options.local.relayPresence?.() ?? { hosts: [], participants: [] };
    if (this.#stopped) return;
    const localRoots = { ...local, hosts: local.hosts.filter(({ record }) => !isNativeNonRootHost(record)) };
    const native = admitPresence(localRoots, new Set());
    const nativeNonRootHosts = local.hosts.filter(({ record }) => isNativeNonRootHost(record));
    const hosts = [...native.hosts, ...nativeNonRootHosts,
      ...relays.hosts.map(host => ({ ...host, record: { ...host.record, bridgeVia: this.options.localName } }))];
    const counts = new Map<string, number>();
    for (const { record } of hosts) if (!isNativeNonRootHost(record)) {
      counts.set(record.rootId, (counts.get(record.rootId) ?? 0) + 1);
    }
    // Never silently overwrite conflicting canonical duplicates from an adapter or relay.
    const outboundHosts = hosts.filter(({ record }) => isNativeNonRootHost(record) || counts.get(record.rootId) === 1);
    const outboundParticipants = [...native.participants, ...relays.participants.map(record => ({ ...record, bridgeVia: this.options.localName }))]
      .filter(record => counts.get(record.rootId) === 1);
    const outboundAdmissionDrops = hosts.length - outboundHosts.length +
      native.participants.length + relays.participants.length - outboundParticipants.length;
    const outboundReasons = new PresenceDropReasons(native.droppedReasons, presenceDroppedCount(native));
    outboundReasons.add("topology/hosts", "conflicting-root", hosts.length - outboundHosts.length);
    outboundReasons.add("topology/participants", "conflicting-root",
      native.participants.length + relays.participants.length - outboundParticipants.length);
    const outbound = boundPresence({
      hosts: outboundHosts,
      participants: outboundParticipants,
      droppedReasons: outboundReasons.entries(),
      ...(native.dropped?.length ? { dropped: native.dropped } : {}),
      ...(native.partial || outboundAdmissionDrops > 0 ? { partial: true } : {}),
      ...(presenceDroppedCount(native) + outboundAdmissionDrops > 0
        ? { droppedCount: presenceDroppedCount(native) + outboundAdmissionDrops } : {}),
    });
    const partial = presenceIsPartial(local) || presenceIsPartial(claimed) || presenceIsPartial(native) ||
      presenceIsPartial(remote) || presenceIsPartial(outbound.presence);
    const droppedCount = presenceDroppedCount(remote) + presenceDroppedCount(outbound.presence);
    const outboundPresence: BridgeMirrorPresence = { ...outbound.presence,
      ...(partial ? { partial: true } : {}), ...(droppedCount > 0 ? { droppedCount } : {}) };
    const inboundPresence: BridgeMirrorPresence = { ...remote,
      ...(partial ? { partial: true } : {}), ...(droppedCount > 0 ? { droppedCount } : {}) };
    const reasons = new PresenceDropReasons([
      ...(remote.droppedReasons ?? []), ...(outbound.presence.droppedReasons ?? []),
    ], droppedCount);
    // Both mirrors share this link's partial flag. Drop counts and reasons describe the current pass.
    if (partial) this.#partialPresence.note(`presence: ${droppedCount} dropped records; this sync is partial, omissions held${outbound.dropped
      ? ` (${outbound.dropped} hosts pass the frame budget)` : ""}; reasons: ${reasons.summary() || "none"}`, { key: "partial-presence" });
    this.options.debug?.(`presence sync: inbound ${remote.hosts.length} hosts/${remote.participants.length} participants; outbound ${outbound.presence.hosts.length} hosts/${outbound.presence.participants.length} participants; partial=${partial} dropped=${droppedCount}`);
    // Both settle before a failure is reported, so no local topology write outlives
    // this pass. Once inbound installation completes, its witness can schedule a
    // separate lease-only read without waiting for the outbound ACK.
    // Only the steady notification loop, which runs a retained pass's recheck (#retainedRecheckAt), lets the
    // remote agent elide low-gain renewals. Manual step(), legacy polling and the pass after a failure never do.
    // The hub's own install never elides: its ingress schedule and membership deadlines below are taken from
    // this pass's sample, so the hub's lease files must hold that sample.
    const retain = this.#notificationMode && !this.#legacyPolling && !this.#retainForced && !partial;
    // Latch at the retained ACK itself, never after the slower leg: a failure there must not drop it. The
    // recheck counts from this pass's start and never moves an earlier pending one later.
    const latchRetained = (): void => {
      const prior = this.#retainedRecheckAt;
      this.#retainedRecheckAt = prior > syncedAt ? Math.min(prior, syncedAt + RETAINED_RECHECK_MS) : syncedAt + RETAINED_RECHECK_MS;
      // A pass the run loop did not start (a traffic refresh) can latch a recheck earlier than the loop's
      // current sleep: wake it so it recomputes its deadline. Waking runs no pass before one is due.
      if (this.#retainedRecheckAt < prior) this.#wake?.();
    };
    const { local: localSide, remote: remoteSide } = this.options;
    let installOutcome: BridgeMirrorOutcome | undefined;
    let ackRetained = false;
    const outboundAt = Date.now();
    const sending = (remoteSide instanceof RemoteBridgeSide ? remoteSide.mirror(outboundPresence, undefined, { retain, report: true })
      : remoteSide.mirror(outboundPresence)).then(ack => {
      const elapsedMs = Date.now() - outboundAt;
      const retained = isObject(ack) && ack.retained === true;
      ackRetained = retained;
      if (retained) latchRetained();
      this.#notePresencePass(stats => { stats.ackMs.push(elapsedMs); if (retained) stats.retained += 1; });
      this.options.debug?.(`presence stage op=mirror-ack elapsedMs=${elapsedMs}${retained ? " retained=true" : ""}`);
    });
    const installAt = Date.now();
    const installing = (localSide instanceof StoreBridgeSide ? localSide.mirror(inboundPresence, inboundObservedAt, false, { report: true })
      : localSide.mirror(inboundPresence, inboundObservedAt)).then(outcome => {
      const elapsedMs = Date.now() - inboundObservedAt;
      if (isObject(outcome)) installOutcome = outcome as BridgeMirrorOutcome;
      // The local install alone: from its call, after the remote presence read and this pass's planning.
      const installMs = Date.now() - installAt;
      this.#notePresencePass(stats => {
        stats.installMaxMs = Math.max(stats.installMaxMs, installMs);
        if (installOutcome) {
          stats.renewed += installOutcome.renewed;
          stats.skippedExpired += installOutcome.skippedExpired;
        }
      });
      this.options.debug?.(`presence stage op=inbound-install elapsedMs=${elapsedMs}`);
      // Arm even after a partial pass or later membership churn: the resample checks its own witness.
      if (!this.#stopped && this.options.remote instanceof RemoteBridgeSide && this.options.remote.ingressLeases &&
        this.options.remote.pendingMirrorTraffic && this.options.local instanceof StoreBridgeSide) {
        const sample = ingressBaseline(remote);
        if (sample) {
          this.#ingress = ingressSchedule(sample, inboundObservedAt, remoteLeaseVersion);
          this.#scheduleIngress();
        }
      }
    });
    const results = await Promise.allSettled([sending, installing]);
    // A transient failure must not hide a simultaneous permanent/transport failure.
    const failures = results.filter((result) => result.status === "rejected");
    this.#notePresencePass(stats => { stats.passes += 1; if (failures.length) stats.failed += 1; });
    // An unknown outcome (a timed-out, late or failed leg) forces the next pass to write every renewal.
    this.#retainForced = failures.length > 0;
    // A successful pass that retained nothing wrote every renewal it carried: earlier retentions are served. A
    // partial pass never elides, so it clears the recheck too; otherwise an overdue recheck that only partial
    // passes follow would start one pass after another with no delay. A host such a pass omits gets no renewal,
    // as it would get none without elision.
    if (!failures.length && !ackRetained) this.#retainedRecheckAt = Infinity;
    const stale = failures.find(result => result.reason instanceof BridgeStaleIncarnationError);
    if (stale) {
      this.#staleAdmission = stale.reason as BridgeStaleIncarnationError;
      this.#ready = false;
    }
    const failure = failures.find((result) => !isBridgeRetryable(result.reason)) ?? failures[0];
    // Propagate once to the CLI's existing permanent-error log; never continue routing from
    // refused presence. stop() must fence this link without withdrawing newer authority.
    if (failure) throw failure.reason;
    if (!partial && !this.#stopped) this.#partialPresence.end();
    // Retain only scalar deadlines from the latest admitted, sampled natives. A mirror commit
    // can outlast these while the origin keeps renewing (#10068). Missing held membership then
    // means bridge-stale, not proof of a foreign sender. This map can only defer, NEVER admit.
    this.#sampledDeadlines = new Map(remote.hosts.flatMap(({ record, expiresAt, observedAt }) =>
      remoteHostOf(record) === undefined && typeof observedAt === "number" && Number.isFinite(observedAt) &&
        Number.isFinite(expiresAt) && expiresAt > observedAt
        ? [[record.id, syncedAt + Math.min(BRIDGE_LEASE_MS, expiresAt - observedAt)] as const] : []));
    // A lock-delayed write must not make an old snapshot look freshly observed.
    this.#presenceAt = syncedAt;
    this.#syncedPresenceVersion = presenceVersion;
    this.#syncedLeaseVersion = leaseVersion;
    this.#syncedRelayLeaseVersion = relayLeaseVersion;
    if (this.#unaddressedRefreshVersion === unaddressedRefreshVersion) {
      this.#unaddressedRefreshAt = undefined;
      // A later notification/resample can finish before the release drain. It did
      // not capture a new source bound, so keep the completed post-miss sample.
      if (unaddressedSampleThrough !== undefined) this.#unaddressedSampleThrough = unaddressedSampleThrough;
    }
    // Origin updates normally renew mirrors. A source with a long lease and no heartbeat
    // still needs its capped, held projection to remain live: one lease deadline, 1 s before
    // the 15 s mirror cap (transport/commit headroom), not an unconditional 5 s presence loop.
    // Source expiry itself is reconciled once. No hosts means no deadline at all.
    const expiries = [...local.hosts, ...claimedHosts, ...relays.hosts]
      .map(host => typeof host.observedAt === "number" && Number.isFinite(host.observedAt)
        ? syncedAt + host.expiresAt - host.observedAt : host.expiresAt)
      .filter(expiry => Number.isFinite(expiry) && expiry > syncedAt);
    // Coalesce pending heartbeats for half the authority actually sampled, not half
    // the 15 s cap: a partly spent native TTL needs an earlier flush (#13645).
    this.#leaseRenewAt = syncedAt + Math.min(BRIDGE_LEASE_MS,
      ...expiries.map(expiry => expiry - syncedAt)) / 2;
    this.#expiryAt = Math.min(Infinity, ...expiries,
      ...(expiries.some(expiry => expiry > syncedAt + BRIDGE_LEASE_MS) ? [syncedAt + BRIDGE_LEASE_MS - 1_000] : []));
    this.#wakeSyncedMembership();
    // Report after the mirror ACK as well as a skipped first legacy partial: this exposes recovery
    // immediately even for callers that use syncPresence() without the long-running loop.
    if (legacyRemote && (hadLegacyNoBaseline || legacyRemote.legacyNoBaselineCycles > 0)) this.#reportPresenceInfo();
  }

  #wakeSyncedMembership(): void {
    // A mirror install invalidates pending membership observations even when no new
    // event arrives. This is not a real wake and does not bypass direction backoff.
    for (const direction of ["toRemote", "toLocal"] as const) {
      if (this.#membershipRetryAt[direction] === undefined) continue;
      delete this.#membershipRetryAt[direction];
      this.#directionPending[direction] = true;
      if (this.#directionWakeReason[direction] !== "real") this.#directionWakeReason[direction] = "sync";
      if (!this.#directionBackoff[direction]) this.#directionWake[direction]?.("sync");
    }
  }

  /** Only an expired sampled projection makes these membership failures inconclusive. */
  #staleMembership(event: MeshEvent, rules: BridgeRules, direction: Direction, reason?: string): boolean {
    if (reason !== undefined && reason !== "sender is not a live participant of the remote" &&
      reason !== "ack target is not bound to this link" && !(reason === "not addressed across" && direction === "toRemote")) return false;
    // #refusal checks routing before body shape. A missing recipient must not hide a
    // structural violation; nor may an already-bridged work/echo become pending membership.
    if (!isIdentity(event.from) || (event.data !== undefined && !isObject(event.data)) ||
      this.#destinationRefusal(event, direction)) return false;
    const ids = direction === "toRemote" ? [event.to] : [event.from.id,
      ...(event.topic === "fabric.control.ack" ? [isObject(event.data) ? event.data.targetId : undefined] : [])];
    // ANY current native/other-link reservation defeats uncertainty, including an ACK's
    // other held id. Noncanonical/missing ACK targets are structural, not a stale mirror.
    const reserved = direction === "toRemote" ? rules.reservedRecipients : rules.reserved;
    if (!ids.every(id => typeof id === "string" && CANONICAL_ID.test(id) && !reserved?.has(id))) return false;
    return ids.some(id => (this.#sampledDeadlines.get(id as string) ?? Infinity) <= Date.now());
  }

  #deferMembership(direction: Direction, event: MeshEvent): void {
    const previous = this.#membershipSequence[direction];
    const initial = Math.min(this.options.membershipRetryMs ?? DEFAULT_MEMBERSHIP_RETRY_MS, MEMBERSHIP_RETRY_MAX_MS);
    const current = this.#membershipSafetyDelay[direction] ?? initial;
    const delay = this.#membershipAttempt[direction] === "safety"
      ? Math.min(current * 2, MEMBERSHIP_RETRY_MAX_MS) : current;
    this.#membershipRetryAt[direction] = Date.now() + delay;
    // A safety wake doubles only after it actually gets a retained pass. A grace wake and
    // sync completion preserve the current safety delay; a real wake clears it before here.
    this.#membershipSafetyDelay[direction] = delay;
    if (previous !== event.sequence) {
      this.options.debug?.(`${direction}: bridge membership pending for ${event.topic} ${event.id}; source cursor retained, nothing dropped`);
    }
    // Expiry alone never consumes the event. The next successful source sample decides
    // anew: stale evidence waits again; current absence or a proven foreign identity refuses.
    this.#membershipSequence[direction] = event.sequence;
  }

  #wakeRetainedMembership(direction: Direction): void {
    if (this.#tailRetryAt[direction] !== undefined) {
      this.#tailRetryAt[direction] = Date.now();
      delete this.#tailSafetyDelay[direction];
    }
    if (this.#membershipRetryAt[direction] === undefined && this.#membershipSequence[direction] === undefined) return;
    delete this.#membershipSafetyDelay[direction];
    this.#membershipRetryAt[direction] = Date.now();
  }

  #nextLeaseFlush(): number {
    return Math.min(this.#leaseVersion !== this.#syncedLeaseVersion ? this.#leaseRenewAt : Infinity,
      this.#relayLeaseVersion !== this.#syncedRelayLeaseVersion ? this.#presenceAt + RELAY_LEASE_FLUSH_MS : Infinity);
  }

  #presenceDue(): boolean {
    if (!this.#notificationMode) return Date.now() - this.#presenceAt >= (this.options.presenceMs ?? DEFAULT_PRESENCE_MS);
    return this.#presenceVersion !== this.#syncedPresenceVersion || Date.now() >= this.#expiryAt ||
      Date.now() >= this.#nextLeaseFlush() || Date.now() >= this.#retainedRecheckAt ||
      (this.#legacyPolling && Date.now() - this.#presenceAt >= (this.options.presenceMs ?? DEFAULT_PRESENCE_MS));
  }

  /** Only preemptive traffic refreshes may leave an active notification pass or its retained
   * independent mirror slot alone. Missing/expired membership and commit refusals still refresh. */
  #deferPreemptivePresence(): boolean {
    return this.#notificationMode && (this.#presenceSync !== undefined || this.options.remote.pendingMirrorTraffic === true);
  }

  /**
   * Who may be reached and who may speak across, read after the mirror step and again for every
   * page: only the peer's records this side holds now, still clear of every reserved hub id. A
   * claim refused or lost in this pass is never trusted (security review round 2, F1/F2).
   */
  async #authority(refreshIfStale = true, direction?: Direction): Promise<{ local: BridgePresence; remote: Pick<BridgePresence, "hosts" | "participants"> }> {
    if (this.#staleAdmission) throw this.#staleAdmission;
    const { local } = this.options;
    if (!local.owned) throw new Error("The hub side of a bridge must report the records it holds");
    // A page/read/write can wait on the mesh lock longer than a mirrored lease.
    // Refresh once before denying stale authority, sharing the normal presence pass.
    // Store lock and transport call timeouts bound it; no retry loop or fresh-message RPC.
    if (refreshIfStale && !this.#deferPreemptivePresence() && (this.#presenceDue() || this.#leaseVersion !== this.#syncedLeaseVersion ||
      (!this.#notificationMode && Date.now() - this.#presenceAt > DEFAULT_PRESENCE_MS))) {
      const end = direction && this.#deliveryAge.drainPhase(direction, "membershipWaitMs");
      try { await this.syncPresence(); } finally { if (end) end(); }
    }
    const [presence, owned] = await Promise.all([local.presence(), local.owned()]);
    return { local: presence, remote: admitPresence(owned, new Set(presence.reserved)) };
  }

  /** One pass: presence when due, then every new event in both directions. */
  async step(): Promise<BridgeStepResult> {
    if (!this.#cursor) await this.start();
    if (this.#unaddressedRefreshDue()) await this.#refreshUnaddressedMembership();
    else if (this.#presenceDue()) await this.syncPresence();
    if (this.#stopped) return { toRemote: 0, toLocal: 0, dropped: 0 };
    let toRemote: { forwarded: number; dropped: number };
    const endToRemote = this.#deliveryAge.drainPhase("toRemote", "filterMs");
    try { toRemote = await this.#direction("toRemote"); } finally { endToRemote(); }
    let toLocal: { forwarded: number; dropped: number };
    const endToLocal = this.#deliveryAge.drainPhase("toLocal", "filterMs");
    try { toLocal = await this.#direction("toLocal"); } finally { endToLocal(); }
    return { toRemote: toRemote.forwarded, toLocal: toLocal.forwarded, dropped: toRemote.dropped + toLocal.dropped };
  }

  #direction(direction: Direction): Promise<{ forwarded: number; dropped: number }> {
    return direction === "toRemote"
      ? this.#forward("toRemote", this.options.local, this.options.remote, async (refreshIfStale = true) => {
        const end = this.#deliveryAge.drainPhase(direction, "resolveMs");
        try {
          const { local, remote } = await this.#authority(refreshIfStale, direction);
          const relays = await this.options.local.relayPresence?.();
          return { recipients: remoteAddresses(remote), reservedRecipients: new Set(local.reserved),
            relayOrigins: new Map(relays?.hosts.map(host => [host.record.id, host.record.remoteHost!])) };
        } finally { end(); }
      })
      : this.#forward("toLocal", this.options.remote, this.options.local, async (refreshIfStale = true) => {
        const end = this.#deliveryAge.drainPhase(direction, "resolveMs");
        try {
          const { local, remote } = await this.#authority(refreshIfStale, direction);
          // The remote is untrusted: its sender (and an ack's target) must be bound to this link.
          const relays = await this.options.local.relayPresence?.();
          return { recipients: addresses(local), relayRecipients: remoteAddresses(relays ?? { hosts: [], participants: [] }),
            senders: senders(remote), identities: senderIdentities(remote), reserved: new Set(local.reserved),
            relayOrigins: new Map(relays?.hosts.map(host => [host.record.id, host.record.remoteHost!])) };
        } finally { end(); }
      });
  }

  /**
   * smarty-dev#9751: run()'s drain of one direction, independent of the other. Each loop is sequential (one page in
   * flight; pages are bounded by BRIDGE_PAGE_BYTES and the source's read limit), with its own cursor that moves only
   * after a publish succeeds, in order, so nothing in one direction (a slow page read, a stalled publish, a long
   * catch-up) can hold the other back. A retryable busy backs this direction off alone; any other error ends run()
   * as before (a closed transport fails both directions, and the supervisor restarts the bridge).
   */
  async #directionLoop(direction: Direction, running: () => boolean): Promise<void> {
    let retryMs = LOCK_RETRY_MIN_MS;
    let walCapDelay: number | undefined;
    let resample = false;
    let streakTimer: ReturnType<typeof setTimeout> | undefined;
    let busy: { count: number; started: number; reportedAt: number; first: string; last: string;
      retainedOffLockMs: number } | undefined;
    let recoveredIngress = { fenceRefusals: 0, retainedOffLockMs: 0 };
    let ingressReportedAt = -Infinity;
    const logBusy = (message: string): void => {
      try { this.#log(message); } catch { /* diagnostics cannot change direction policy */ }
    };
    const reportRecoveredIngress = (final = false): void => {
      if (!recoveredIngress.fenceRefusals) return;
      const now = monotonicClock.now();
      if (!final && now - ingressReportedAt < 10_000) return;
      logBusy(`bridge ingress busy streak recovered (toLocal); ${recoveredIngress.fenceRefusals} fence refusals; ` +
        `retainedOffLockMs=${Math.max(0, Math.round(recoveredIngress.retainedOffLockMs))}`);
      recoveredIngress = { fenceRefusals: 0, retainedOffLockMs: 0 };
      ingressReportedAt = now;
    };
    const finishBusy = (outcome: "recovered" | "terminal" | "stopped" | "resampling", failedIngress?: InitialMeshLockDiagnostics): void => {
      if (streakTimer !== undefined) clearTimeout(streakTimer);
      streakTimer = undefined;
      if (!busy) {
        if (failedIngress?.fenceRefusals) logBusy(`bridge ingress busy streak ${outcome} (toLocal); ` +
          `${failedIngress.fenceRefusals} fence refusals; retainedOffLockMs=${Math.max(0, Math.round(failedIngress.retainedOffLockMs))}`);
        return;
      }
      logBusy(`bridge busy streak ${outcome} (${direction}); ${busy.count} failed direction attempts, ` +
        `elapsed ${Math.max(0, Math.round(monotonicClock.now() - busy.started))} ms; first=${busy.first}; last=${busy.last}; ` +
        `retainedOffLockMs=${Math.max(0, Math.round(busy.retainedOffLockMs))}`);
      busy = undefined;
    };
    const resetStreak = (reason: string): void => {
      logBusy(`${reason}; re-sampling (${direction}); first=${busy!.first}; last=${busy!.last}`);
      finishBusy("resampling");
      retryMs = LOCK_RETRY_MIN_MS;
      walCapDelay = undefined;
      resample = true;
      // Invalidate freshness, not durable ownership, fences, cursors or relay grace.
      // A joined old pass must settle before #refreshMembership takes a NEW sample.
      this.#presenceVersion++;
      this.#presenceAt = -Infinity;
      delete this.#membershipRetryAt[direction];
      delete this.#membershipSafetyDelay[direction];
      delete this.#tailRetryAt[direction];
      delete this.#tailSafetyDelay[direction];
      this.#directionPending[direction] = true;
    };
    while (running()) {
      if (this.#directionReconnectPending[direction]) {
        this.#directionReconnectPending[direction] = false;
        finishBusy("resampling");
        retryMs = LOCK_RETRY_MIN_MS;
        walCapDelay = undefined;
        this.#wakeRetainedMembership(direction);
      }
      const wakeReason = this.#directionWakeReason[direction];
      delete this.#directionWakeReason[direction];
      // A notification can arrive during a pass, before the direction has a wait callback.
      // Reapply its release after that pass's deferral rather than losing it to a new timer.
      if (wakeReason === "real") this.#wakeRetainedMembership(direction);
      else if (wakeReason === "sync") delete this.#membershipRetryAt[direction];
      const retainedBefore = this.#membershipSequence[direction];
      const cursorBefore = this.#cursor?.[direction].after ?? 0;
      if (wakeReason === "safety" || wakeReason === "grace") this.#membershipAttempt[direction] = wakeReason;
      else delete this.#membershipAttempt[direction];
      this.#directionPending[direction] = false;
      this.#directionBackoff[direction] = false;
      this.#directionMirrorBackoff[direction] = false;
      const presenceVersion = this.#presenceVersion;
      let delay: number | undefined;
      let delayReason: DirectionWakeReason = "other";
      const ingress = { retainedOffLockMs: 0, fenceRefusals: 0, recovered: false };
      const diagnostics = { target: this.options.local, active: true, report: (summary: InitialMeshLockDiagnostics): void => {
        ingress.retainedOffLockMs += summary.retainedOffLockMs;
        if (summary.recovered) {
          recoveredIngress.fenceRefusals += summary.fenceRefusals;
          recoveredIngress.retainedOffLockMs += summary.retainedOffLockMs;
        } else ingress.fenceRefusals += summary.fenceRefusals;
      } };
      try {
        const end = this.#deliveryAge.drainPhase(direction, "filterMs");
        try {
          while (resample) {
            resample = false;
            try { await this.#refreshMembership(); }
            catch (error) { resample = true; throw error; }
            if (!running()) { finishBusy("stopped"); return; }
          }
          if (direction === "toLocal") await bridgeIngressDiagnostics.run(diagnostics, () => this.#direction(direction));
          else await this.#direction(direction);
        } finally { end(); diagnostics.active = false; }
        reportRecoveredIngress();
        if (busy) busy.retainedOffLockMs += ingress.retainedOffLockMs;
        if (wakeReason === "safety" && retainedBefore !== undefined && retainedBefore > cursorBefore &&
            (this.#cursor?.[direction].after ?? cursorBefore) >= retainedBefore) {
          this.#openJournalWindow().safety += 1;
        }
        retryMs = LOCK_RETRY_MIN_MS;
        walCapDelay = undefined;
        finishBusy("recovered");
        // ponytail: back off only retained work to recover a missed notification without idle polling.
        const membershipRetryAt = this.#membershipRetryAt[direction];
        if (membershipRetryAt !== undefined) {
          delay = Math.max(0, membershipRetryAt - Date.now());
          delayReason = "safety";
        }
        const tailRetryAt = this.#tailRetryAt[direction];
        if (tailRetryAt !== undefined) {
          const tailDelay = Math.max(0, tailRetryAt - Date.now());
          if (delay === undefined || tailDelay < delay) { delay = tailDelay; delayReason = "safety"; }
        }
        if (direction === "toLocal" && this.#factoryWaiting) {
          const factoryDelay = Math.max(0, this.#factoryRetryAt - this.#now());
          if (delay === undefined || factoryDelay < delay) { delay = factoryDelay; delayReason = "other"; }
        }
        if (this.#legacyPolling) {
          const pollDelay = this.options.pollMs ?? LEGACY_POLL_MS;
          if (delay === undefined || pollDelay < delay) { delay = pollDelay; delayReason = "other"; }
        }
      } catch (error) {
        reportRecoveredIngress();
        if (busy) busy.retainedOffLockMs += ingress.retainedOffLockMs;
        if (!running()) { reportRecoveredIngress(true); finishBusy("stopped", ingress); return; }
        if (isIdempotencyKeyReused(error) || !isBridgeRetryable(error)) {
          reportRecoveredIngress(true);
          finishBusy("terminal", ingress);
          this.#notificationError ??= error instanceof Error ? error : new Error(String(error));
          this.#wake?.();
          return;
        }
        const now = monotonicClock.now();
        const label = error instanceof BridgeMirrorDeferredError ? "bridge mirror degraded" : meshBusyLabel(error);
        if (busy && busy.last !== label) resetStreak(`bridge busy streak failure class changed from ${busy.last} to ${label}`);
        this.#directionMirrorBackoff[direction] = error instanceof BridgeMirrorDeferredError;
        // A late ACK may arrive while the other half of syncPresence is still settling.
        // Its already-latched wake must also bypass the mirror backoff installed here.
        this.#directionBackoff[direction] = !(this.#directionMirrorBackoff[direction] && this.#presenceVersion !== presenceVersion);
        if (error instanceof BridgeMirrorDeferredError || isMeshStateWalCap(error))
          delay = walCapDelay = walCapRetryDelay(walCapDelay, this.options.walCapRetryMinMs);
        else if (isMeshQueueExpiry(error)) delay = 0; // yield, but never penalize pre-lock queue expiry
        else {
          // Equal jitter over the upper half of a capped exponential delay spreads independent bridges
          // without retrying sooner than the original deterministic backoff.
          const cap = Math.min(retryMs * 4, LOCK_RETRY_MAX_MS);
          delay = Math.floor(cap / 2 + Math.random() * cap / 2);
        }
        if (!isMeshQueueExpiry(error)) retryMs = Math.min(retryMs * 2, LOCK_RETRY_MAX_MS);
        if (!busy) {
          busy = { count: 0, started: now, reportedAt: -Infinity, first: label, last: label,
            retainedOffLockMs: ingress.retainedOffLockMs };
          // Failure-driven safety timer, never an idle poll. It also alarms while a
          // subsequent attempt awaits custody; never race/abandon that fenced write.
          streakTimer = setTimeout(() => {
            if (!running()) { finishBusy("stopped"); return; }
            resetStreak(`alarm: bridge busy streak (${direction}) hit ${BRIDGE_BUSY_STREAK_MAX_MS} ms bound`);
            this.#directionWake[direction]?.();
          }, BRIDGE_BUSY_STREAK_MAX_MS);
        }
        busy.count += 1;
        busy.last = label;
        if (now - busy.reportedAt >= (isMeshStateWalCap(error) ? WAL_CAP_LOG_MS : 10_000)) {
          // The shared helper projects typed WAL facts, but passes other errors' free text through.
          // Never retain owner, fence, recovery or path text in this streak's diagnostics.
          let detail = label;
          try {
            if (isMeshStateWalCap(error)) detail = meshDeferredSummary(error);
            else if (error instanceof BridgeMirrorDeferredError) {
              // Events can now reach a pending mirror before the scan/main loop does.
              // Preserve its typed diagnostic here too, but only for the exact locally
              // constructed messages: arbitrary Error text/code remains value-free.
              const message = error.message;
              if ((!error.timedOut && message === "Bridge mirror is still in flight; retrying with backoff") ||
                (error.timedOut && typeof message === "string" && message.length <= 256 &&
                  /^Fabric bridge-stale: Bridge agent did not answer mirror within \d+(?:\.\d+)? ms; retrying with backoff(?![\s\S])/.test(message))) {
                detail = `${error.timedOut ? "FABRIC_BRIDGE_STALE" : "FABRIC_BRIDGE_MIRROR_PENDING"}: ${message}`;
              }
            } else if (isMeshLockTimeout(error)) {
              // Legacy RPC remaps WAL refusals to timeout, retaining only the projected message.
              // Accept one exact optional RemoteBridgeSide wrapper around the entire numeric/count-only
              // shape, then re-project parsed numbers; never copy text or affect retry/wire decisions.
              const message = error.message;
              const wal = typeof message === "string" && message.length <= 512
                ? /^(?:Bridge agent: )?FABRIC_MESH_STATE_WAL_CAP(?:: the SQLite WAL is (\d+(?:\.\d+)?(?:e[+-]?\d+)?) bytes, above the (\d+(?:\.\d+)?(?:e[+-]?\d+)?)-byte cap| \(sizes not available\)); (\d+|unknown) WAL reader\(s\)(?![\s\S])/.exec(message)
                : null;
              if (wal) detail = meshDeferredSummary(Object.assign(new Error(), { code: "FABRIC_MESH_STATE_WAL_CAP",
                walBytes: Number(wal[1]), capBytes: Number(wal[2]), readerCount: Number(wal[3]) }));
            }
          } catch { /* projection is diagnostic-only; retain the fixed label on failure */ }
          logBusy(`${label} (${direction}); retrying in ${delay} ms; ${busy.count} failed direction attempts, ` +
            `elapsed ${Math.max(0, Math.round(now - busy.started))} ms; first=${busy.first}; last=${busy.last}; ` +
            `retainedOffLockMs=${Math.max(0, Math.round(busy.retainedOffLockMs))}: ${detail}`);
          busy.reportedAt = now;
        }
      }
      delete this.#membershipAttempt[direction];
      if (!running()) { reportRecoveredIngress(true); finishBusy("stopped"); return; }
      // A reconnect received during this pass bypasses the retry it just armed, but never its fence.
      if (this.#directionReconnectPending[direction]) continue;
      if (this.#directionPending[direction] && !this.#directionBackoff[direction]) continue;
      await new Promise<void>((resolve) => {
        let timer: ReturnType<typeof setTimeout> | undefined;
        let graceTimer: ReturnType<typeof setTimeout> | undefined;
        const wake = (reason: DirectionWakeReason = "other"): void => {
          if (timer !== undefined) clearTimeout(timer);
          if (graceTimer !== undefined) clearTimeout(graceTimer);
          delete this.#directionWake[direction];
          this.#directionWakeReason[direction] = reason;
          resolve();
        };
        this.#directionWake[direction] = wake;
        if (delay !== undefined) timer = setTimeout(() => this.#directionWake[direction]?.(delayReason), Math.min(delay, 2_147_483_647));
        // RELAY-1 owns an exact persisted deadline, separate from the safety/lock backoff.
        // An expired grace is never rearmed when its source sender still lacks authority.
        const graceAt = this.#relayGraceAt(direction);
        if (graceAt !== undefined) graceTimer = setTimeout(() => wake("grace"), Math.min(Math.max(0, graceAt - Date.now()), 2_147_483_647));
      });
    }
    reportRecoveredIngress(true);
    finishBusy("stopped");
  }

  async #forward(
    direction: "toRemote" | "toLocal",
    source: BridgeSide,
    target: BridgeSide,
    authority: (refreshIfStale?: boolean) => Promise<BridgeRules>,
  ): Promise<{ forwarded: number; dropped: number }> {
    // Accounting stays in the existing continuations: never wrap a drain await in a promise.
    const phase = (name: BridgeDrainPhase) => this.#deliveryAge.drainPhase(direction, name);
    let discardedSinceCheckpoint = 0;
    let discardCheckpointAt = monotonicClock.now();
    const checkpoint = () => {
      const end = this.#deliveryAge.drainPhase(direction, "checkpointMs");
      try {
        this.#save();
        discardedSinceCheckpoint = 0;
        discardCheckpointAt = monotonicClock.now();
      } finally { end(); }
    };
    const cursor = this.#cursor![direction];
    const seen = this.#seen[direction];
    this.#quiescent.delete(direction); // Before any await: another direction's save cannot cover an in-flight receipt.
    let forwarded = 0;
    let dropped = 0;
    const retainedBoundary = this.#membershipSequence[direction];
    if (Date.now() < (this.#tailRetryAt[direction] ?? -Infinity)) return { forwarded, dropped };
    let passRefreshed = false;
    if (cursor.relayGrace && Number.isSafeInteger(cursor.relayGrace.sequence) && cursor.relayGrace.sequence <= cursor.after) {
      delete cursor.relayGrace;
      checkpoint();
    }
    if ((this.#membershipSequence[direction] ?? Infinity) <= cursor.after) {
      delete this.#membershipSequence[direction];
      delete this.#membershipRetryAt[direction];
      delete this.#membershipSafetyDelay[direction];
    }
    const unaddressedRefreshed = direction === "toRemote" && this.#unaddressedSequence !== undefined &&
      this.#unaddressedRefreshAt === undefined;
    const unaddressedRefreshedThrough = unaddressedRefreshed ? this.#unaddressedSampleThrough ?? -Infinity : -Infinity;
    if (direction === "toRemote" && this.#unaddressedSequence !== undefined) {
      if (!unaddressedRefreshed) {
        // The coordinator owns this sample. Do not race its timer with an inline refresh
        // or spin on an expired retry deadline while its mirror is still settling.
        this.#membershipRetryAt[direction] = Math.max(this.#unaddressedRefreshAt ?? 0, Date.now() + this.#unaddressedRefreshMs);
        return { forwarded, dropped };
      }
      this.#unaddressedSequence = undefined;
      delete this.#membershipRetryAt[direction];
      passRefreshed = true;
    }
    const membershipRetryAt = this.#membershipRetryAt[direction];
    if (membershipRetryAt !== undefined) {
      const graceDue = this.#relayGraceExpired(direction);
      if (Date.now() < membershipRetryAt && !graceDue) return { forwarded, dropped };
      delete this.#membershipRetryAt[direction];
      // Expiration invalidates the observation, never the event: sample again before rereading
      // its unchanged source boundary. A pre-existing pass alone cannot prove fresh absence.
      // Failed/deferred mirrors retain that boundary too.
      const end = phase("membershipWaitMs");
      try { await this.#refreshMembership(); } finally { end(); }
      passRefreshed = true;
    }
    if (direction === "toLocal" && this.#factoryWaiting) {
      // A factory-rate deferral holds this link's inbound drain, in order, until its token is due;
      // until then a pass does not even reread the page.
      if (this.#now() < this.#factoryRetryAt) return { forwarded, dropped };
      this.#factoryWaiting = false;
    }
    // ponytail: a confirmed short receipt constrains later speculation in this pass.
    // All holds stay fresh; even a transient short receipt keeps the remainder small.
    // The next #forward pass starts at the full batch limit again.
    let candidateLimit = BRIDGE_BATCH_MAX_EVENTS;
    while (true) {
      const start = cursor.after;
      const startOffset = cursor.offset;
      let page: BridgeRead;
      const endRead = phase("readMs");
      try { page = await (source.tail?.(start, startOffset) ?? source.read(start)); } finally { endRead(); }
      this.#deliveryAge.drainPage(direction, page.events.length);
      if (page.busy === true) {
        if (page.events.length || page.through !== start || page.offset !== startOffset || page.skipped?.length)
          throw new Error("Bridge busy tail advanced its boundary");
        const initial = Math.min(this.options.membershipRetryMs ?? DEFAULT_MEMBERSHIP_RETRY_MS, MEMBERSHIP_RETRY_MAX_MS);
        const previous = this.#tailSafetyDelay[direction];
        const delay = previous === undefined ? initial : Math.min(previous * 2, MEMBERSHIP_RETRY_MAX_MS);
        this.#tailSafetyDelay[direction] = delay;
        this.#tailRetryAt[direction] = Date.now() + delay;
        this.#directionPendingSince[direction] ??= monotonicClock.now();
        return { forwarded, dropped }; // No cursor save, topology refresh, or caught-up inference.
      }
      delete this.#tailRetryAt[direction];
      delete this.#tailSafetyDelay[direction];
      this.#directionHeads[direction] = Math.max(this.#directionHeads[direction] ?? 0, page.through);
      // Structural impossibility is not a membership miss. Do this before the expensive
      // canonical presence/owned/relay reads; unknown canonical recipients still take the
      // existing refresh/retention path, never a cached negative membership shortcut.
      let needsAuthority = false, hasControlEvents = false;
      for (const event of page.events) {
        const control = event.topic === "fabric.control.command" || event.topic === "fabric.control.ack";
        if ((!needsAuthority || (control && !hasControlEvents)) && this.#earlyRefusal(event, direction) === undefined) {
          needsAuthority = true;
          hasControlEvents ||= control;
        }
        if (needsAuthority && hasControlEvents) break;
      }
      let sourceHead = page.through;
      if (hasControlEvents) {
        const end = phase("readMs");
        try { sourceHead = await source.latestSequence(); } finally { end(); }
      }
      // Even filtered/skip-only reads can carry this drain past the mirrors' lease.
      // Reconcile latched origin changes/expiry even on a filtered page.
      const retainedRefresh = passRefreshed && retainedBoundary !== undefined && cursor.after < retainedBoundary &&
        this.#presenceVersion === this.#syncedPresenceVersion && this.#leaseVersion === this.#syncedLeaseVersion;
      if (!retainedRefresh && !this.#deferPreemptivePresence() && this.#presenceDue()) {
        const end = phase("membershipWaitMs");
        try { await this.syncPresence(); } finally { end(); }
        passRefreshed = true;
      }
      // Reuse only this retained boundary's completed sample; real changes and later pages
      // still refresh normally. Eligible events retain canonical owned()/holds() checks.
      let rules: BridgeRules = needsAuthority ? await authority(!retainedRefresh) : { recipients: new Set<string>() };
      let rulesResolved = needsAuthority;
      const forwardedBeforePage = forwarded;
      for (const skip of Array.isArray(page.skipped) ? page.skipped : []) {
        dropped += 1;
        this.#log(`${direction}: skipped ${skip.topic} ${skip.id} (sequence ${skip.sequence}): ${skip.bytes} bytes pass the ${BRIDGE_PAGE_BYTES}-byte frame budget`);
      }
      let fallbackBatchThrough = cursor.after;
      for (let index = 0; index < page.events.length; index++) {
        const event = page.events[index]!;
        if (event.sequence <= cursor.after) continue;
        if (this.#stopped) return { forwarded, dropped };
        // Publishes and the other direction's saves can also checkpoint this consumed prefix.
        if (cursor.after === this.#lastCursorAfter[direction]) {
          discardedSinceCheckpoint = 0;
          discardCheckpointAt = monotonicClock.now();
        }
        // Keep receipt-backed controls in their own batches: a command conflict can leave a
        // committed prefix only when every prefix event has its own destination receipt.
        // Earlier publications yield. Recheck a negative against the current host
        // row, not the page's earlier sample: a handoff/ownership change may now
        // require full authority, even on a page that initially needed none.
        // A page's already-admitted recipient stays on the original full refusal
        // and commit-fence path, without adding per-event negative-probe I/O.
        const earlyReason = rulesResolved && rules.recipients.has(event.to!) ? undefined : this.#earlyRefusal(event, direction);
        if (!earlyReason && !rulesResolved) {
          rules = await authority(!retainedRefresh);
          rulesResolved = true;
        }
        const batchUsesReceipt = event.topic === "fabric.control.command" || event.topic === "fabric.control.ack";
        if (!earlyReason && target.publishBatch && candidateLimit > 1 && event.sequence > fallbackBatchThrough &&
          page.events.length - index > 1 && !seen.has(event.id) &&
          !isRelayReceipt(event) && !this.#isRelayCommand(event, rules, direction)) {
          if (!this.#deferPreemptivePresence() && this.#presenceDue()) {
            const end = phase("membershipWaitMs");
            try { await this.syncPresence(); } finally { end(); }
            passRefreshed = true;
            rules = await authority(false);
          }
          if (this.#stopped) return { forwarded, dropped };
          const candidates: Array<{ event: BridgePublish; held: string[] }> = [];
          // Which candidates spend a factory token; the batch ends at the first one over the rate,
          // and the single-event path below defers it.
          // Each candidate's factory cost in bytes (0 when it spends nothing).
          const spends: number[] = [];
          let spending = 0;
          let spendingBytes = 0;
          let bytes = 0;
          for (const candidate of page.events.slice(index, index + candidateLimit)) {
            const candidateUsesReceipt = candidate.topic === "fabric.control.command" || candidate.topic === "fabric.control.ack";
            if (candidate.sequence <= cursor.after || seen.has(candidate.id) || isRelayReceipt(candidate) ||
              candidateUsesReceipt !== batchUsesReceipt || this.#isRelayCommand(candidate, rules, direction) ||
              this.#refusal(candidate, rules, direction)) break;
            if (direction === "toRemote" && this.options.local.holds && !this.options.local.holds(candidate.to!)) break;
            const data = isObject(candidate.data) ? candidate.data : {};
            const item = {
              event: this.#outbound(candidate, rules, direction),
              held: direction === "toLocal" ? [candidate.from.id,
                ...(candidate.topic === "fabric.control.ack" && typeof data.targetId === "string" ? [data.targetId] : [])] : [],
            };
            const size = Buffer.byteLength(JSON.stringify(item.event), "utf8");
            const spend = this.#viaFactory(candidate, rules, direction);
            if (spend && !this.#factoryAffords(spending, spendingBytes, size)) break;
            bytes += size + 1;
            if (bytes > BRIDGE_PAGE_BYTES - 1024) break;
            candidates.push(item);
            spends.push(spend ? size : 0);
            if (spend) {
              spending += 1;
              spendingBytes += size;
            }
          }
          if (candidates.length > 1) {
            let committed: readonly BridgePublishReceipt[] | undefined;
            try {
              const end = phase("publishMs");
              try {
                committed = await this.#deliveryAge.trackBatch(direction, page.events.slice(index, index + candidates.length),
                  () => target.publishBatchWithReceipt ? target.publishBatchWithReceipt(candidates) : target.publishBatch!(candidates),
                  Math.max(0, sourceHead - cursor.after));
              } finally { end(); }
            }
            catch (error) {
              // A key conflict falls through to per-event handling for this whole batch. Its
              // receipt-backed control prefix is safe to replay; do not retry overlapping suffix batches.
              if (isIdempotencyKeyReused(error)) fallbackBatchThrough = page.events[index + candidates.length - 1]!.sequence;
              else if (!(error instanceof BridgeOwnershipError) && !isPermanent(error)) throw error;
            }
            if (committed) {
              if (!Array.isArray(committed) || !committed.length || committed.length > candidates.length ||
                  committed.some(result => !Number.isSafeInteger(result?.sequence) || result.sequence <= 0)) {
                throw new Error("Invalid bridge batch receipt");
              }
              if (committed.length < candidates.length) candidateLimit = Math.min(candidateLimit, committed.length);
              const spent = spends.slice(0, committed.length).filter((size) => size > 0);
              this.#factoryTokens -= spent.length;
              this.#factoryBytes -= spent.reduce((sum, size) => sum + size, 0);
              const ids = page.events.slice(index, index + committed.length).map(item => item.id);
              for (const id of ids) seen.add(id);
              cursor.mark = Math.max(cursor.mark, ...committed.map(result => result.sequence));
              cursor.after = page.events[index + committed.length - 1]!.sequence;
              forwarded += committed.length;
              checkpoint(); // Advance only after the destination confirms the prefix durably.
              this.#clearStallOnProgress(direction);
              for (const id of ids) seen.delete(id);
              index += committed.length - 1;
              // Locks are released and the durable prefix is checkpointed. Yield a real event-loop
              // turn (not a microtask) before reacquiring, so local writers and transport I/O run.
              const end = phase("idleMs");
              try { await new Promise<void>(resolve => setImmediate(resolve)); } finally { end(); }
              continue;
            }
          }
        }
        let refreshed = passRefreshed && retainedBoundary === event.sequence;
        const refresh = async (): Promise<void> => {
          refreshed = true;
          passRefreshed = true;
          const end = phase("membershipWaitMs");
          try { await this.#refreshMembership(); } finally { end(); }
          // At most the pre-existing pass plus one new snapshot; then canonical authority.
          rules = await authority(false);
        };
        let reason = earlyReason ?? this.#refusal(event, rules, direction);
        const lapsedId = reason === "sender is not a live participant of the remote" ? event.from.id
          : reason === "ack target is not bound to this link" && isObject(event.data) && typeof event.data.targetId === "string" ? event.data.targetId
          : reason === "not addressed across" && direction === "toRemote" ? event.to : undefined;
        if (!earlyReason && reason === "not addressed across" && direction === "toRemote" &&
          typeof event.to === "string" && CANONICAL_ID.test(event.to) && rules.reservedRecipients?.has(event.to)) {
          // A page reservation can predate a handoff whose notification is still queued.
          // This is a local authority read, not a remote membership sample.
          rules = await authority(false);
          reason = this.#refusal(event, rules, direction);
        }
        // Known mirrors keep #2761's immediate lapsed-recipient refresh. Only unknown
        // recipients share the trailing sample; a coalesced hold must not delay renewal.
        const coalesced = !earlyReason && direction === "toRemote" && reason === "not addressed across" &&
          !(lapsedId && this.options.local.mirrored?.(lapsedId));
        if (coalesced && event.sequence > unaddressedRefreshedThrough) {
          this.#deferUnaddressedRefresh();
          // Current native/other-link reservations still skip as before. Unknown canonical
          // recipients retain the existing retry boundary until a post-miss sample commits;
          // neither the event nor the pending sample is authority to forward.
          if (typeof event.to === "string" && CANONICAL_ID.test(event.to) &&
            !rules.reservedRecipients?.has(event.to) && isIdentity(event.from) &&
            (event.data === undefined || isObject(event.data)) && !this.#destinationRefusal(event, direction)) {
            // The coalesced hold returns before the ordinary refusal path below.
            // Report the miss here without consuming it or treating a sample as authority.
            this.#reportMiss(direction, event, rules, "membership-retained", "recipient-not-addressed");
            this.#unaddressedSequence = event.sequence;
            this.#deferMembership(direction, event);
            this.#membershipRetryAt[direction] = this.#unaddressedRefreshAt ?? Date.now() + this.#unaddressedRefreshMs;
            // Persist only the consumed prefix; the held event and page-end offset stay unread.
            if (cursor.after > start) checkpoint();
            return { forwarded, dropped };
          }
        }
        // A file notification may still be queued when a later event append is already
        // readable. Refresh a newly observed canonical address once before dropping it;
        // admission/holds still use the committed projection, never the sender's claim.
        if (!earlyReason && !refreshed && !coalesced && lapsedId && (this.options.local.mirrored?.(lapsedId) ||
          (this.#notificationMode && CANONICAL_ID.test(lapsedId)))) {
          await refresh();
          reason = this.#refusal(event, rules, direction);
        }
        if (!earlyReason && reason && this.#staleMembership(event, rules, direction, reason)) {
          this.#reportMiss(direction, event, rules, "membership-retained",
            reason === "sender is not a live participant of the remote" ? "sender-not-live" :
              reason === "ack target is not bound to this link" ? "ack-target-not-bound" : "recipient-not-addressed", true);
          this.#deferMembership(direction, event);
          if (cursor.after > start) checkpoint();
          return { forwarded, dropped };
        }
        // Cross-spoke commands never enter either hub body-publication seam. Even a
        // missing/lapsed destination gets its refusal only on the original source link.
        const relayCommand = !earlyReason && this.#isRelayCommand(event, rules, direction);
        const relaySenderAllowed = relayCommand && this.#relaySenderAllowed(event, rules);
        // If both ends are stale, retain the source uncertainty first. The destination
        // observation is only a bounded wait signal; it never admits the sender.
        if (relayCommand && this.#relayDestinationStale(event, rules) && !relaySenderAllowed) {
          this.#relayGracePending(event);
          this.#deferMembership(direction, event);
          if (cursor.after > start) checkpoint();
          return { forwarded, dropped };
        }
        if (relayCommand && relaySenderAllowed) {
          if (!seen.has(event.id)) {
            if (!this.#deferPreemptivePresence() && this.#presenceDue()) await refresh();
            let result: { delivered: boolean; sequence?: number; pending?: boolean };
            const end = phase("publishMs");
            try { result = await this.#relayCommand(event, rules); } finally { end(); }
            if (result.pending) {
              this.#deferMembership(direction, event);
              if (cursor.after > start) checkpoint();
              return { forwarded, dropped };
            }
            if (result.delivered) {
              if (result.sequence !== undefined) cursor.mark = Math.max(cursor.mark, result.sequence);
              forwarded += 1;
              this.#clearStallOnProgress(direction);
            } else dropped += 1;
            this.#clearRelayGrace(direction, event);
          }
          cursor.after = event.sequence;
          checkpoint();
          seen.delete(event.id);
          const end = phase("idleMs");
          try { await new Promise<void>(resolve => setImmediate(resolve)); } finally { end(); }
          continue;
        }
        if (reason) {
          if (reason !== "not addressed across") {
            dropped += 1;
            const line = `${direction}: dropped ${event.topic} ${event.id} from ${event.from.id}: ${reason}`;
            if (reason === "not allowed" && isWorkTopic(event.topic)) this.#reportNotAllowedWork(direction, event, line);
            else this.#log(line);
          } else {
            if (earlyReason && direction === "toRemote" && typeof event.to === "string" && CANONICAL_ID.test(event.to)) {
              this.#deferUnaddressedRefresh();
            }
            this.#notAddressed(direction, event, rules);
          }
        } else if (this.#stopped) {
          return { forwarded, dropped };
        } else if (!seen.has(event.id)) {
          // A long backlog still reconciles origin updates; a lapsed held mirror gets the
          // existing one-refresh commit refusal path, never an idle renewal timer.
          if (!this.#deferPreemptivePresence() && this.#presenceDue()) {
            const end = phase("membershipWaitMs");
            try { await this.syncPresence(); } finally { end(); }
            passRefreshed = true;
          }
          if (this.#stopped) return { forwarded, dropped };
          let factorySpend = 0;
          if (this.#viaFactory(event, rules, direction)) {
            const size = Buffer.byteLength(JSON.stringify(this.#outbound(event, rules, direction)), "utf8");
            if (!this.#factoryAffords(0, 0, size)) {
              // Defer, never drop (pi-fabric#876 review, P1-2): this event and all after it stay
              // unread. The cursor stays before it (offset at this page's start; a reread skips
              // by sequence), so a restart or the next drain resumes exactly here.
              this.#deferFactory(event, size);
              if (cursor.after > start) checkpoint();
              return { forwarded, dropped };
            }
            factorySpend = size;
          }
          try {
            // Revalidated for each event after the awaits before it: an inbound event commits only
            // while its sender (and an ack's target) is still this link's; an outbound one is sent
            // only while its recipient is (security review round 3, F2).
            const held = direction === "toLocal"
              ? [event.from.id, ...(event.topic === "fabric.control.ack" && isObject(event.data) && typeof event.data.targetId === "string" ? [event.data.targetId] : [])]
              : [];
            const publish = async (): Promise<BridgePublishReceipt> => {
              if (direction === "toRemote" && this.options.local.holds && !this.options.local.holds(event.to!)) {
                throw new BridgeOwnershipError(`${event.to} is no longer bound to bridge link ${this.options.remoteName}`);
              }
              // Recheck the captured destination at the last seam, including after a refresh.
              const destinationRefusal = this.#destinationRefusal(event, direction);
              if (destinationRefusal) throw new BridgeOwnershipError(destinationRefusal);
              // Built from the current rules, so a sender identity refreshed below is the one sent.
              const outbound = this.#outbound(event, rules, direction);
              return target.publishWithReceipt ? target.publishWithReceipt(outbound, held) : target.publish(outbound, held);
            };
            let published: BridgePublishReceipt;
            try {
              const end = phase("publishMs");
              try { published = await this.#deliveryAge.track(direction, event, publish, Math.max(0, sourceHead - cursor.after)); }
              finally { end(); }
            } catch (error) {
              // Ownership errors happen before append, under the publish lock. A mirror can
              // lapse during that wait: refresh once, reread authority, then retry once.
              const ids = direction === "toLocal" ? held : [event.to!];
              if (isIdempotencyKeyReused(error) || !(error instanceof BridgeOwnershipError) || refreshed || this.#destinationRefusal(event, direction) ||
                  !ids.some((id) => this.options.local.mirrored?.(id))) throw error;
              await refresh();
              if (this.#stopped) return { forwarded, dropped };
              if (this.#refusal(event, rules, direction)) throw error;
              const end = phase("publishMs");
              try { published = await this.#deliveryAge.track(direction, event, publish, Math.max(0, sourceHead - cursor.after)); }
              finally { end(); }
            }
            if (factorySpend > 0) {
              this.#factoryTokens -= 1;
              this.#factoryBytes -= factorySpend;
            }
            seen.add(event.id);
            cursor.mark = Math.max(cursor.mark, published.sequence);
            cursor.after = event.sequence;
            forwarded += 1;
            checkpoint();
            this.#clearStallOnProgress(direction);
            // Only this newly inserted ID is covered by the checkpoint; recovery IDs stay.
            seen.delete(event.id);
            // Legacy/singleton drains must also give waiting writers a turn after checkpoint.
            const end = phase("idleMs");
            try { await new Promise<void>(resolve => setImmediate(resolve)); } finally { end(); }
          } catch (error) {
            if (error instanceof BridgeOwnershipError) {
              // Keep the two-attempt/one-refresh bound. An origin can renew throughout BOTH
              // lock waits; expiry is not a foreign identity. Recheck current reservations so
              // a proven takeover still refuses, and otherwise retry from the durable cursor.
              rules = await authority(false);
              const currentReason = this.#refusal(event, rules, direction);
              this.#reportMiss(direction, event, rules, "commit", "ownership-refused");
              if (this.#staleMembership(event, rules, direction, currentReason)) {
                this.#deferMembership(direction, event);
                if (cursor.after > start) checkpoint();
                return { forwarded, dropped };
              }
            }
            // A key conflict belongs to this event, not the link. So does a permanent
            // topic refusal, e.g. an older peer rejecting a newer owner alarm kind.
            if (isIdempotencyKeyReused(error)) {
              dropped += 1;
              this.#logIdempotencyConflict(direction, event, error);
            } else {
              if (!isPermanent(error)) throw error;
              dropped += 1;
              this.#log(`${direction}: refused ${event.topic} ${event.id}: ${(error as Error).message}`);
            }
          }
        }
        cursor.after = event.sequence;
        // Discard-only pages can outlast the directional watchdog. Save only a consumed
        // prefix, at 64 events or the first completed event after 1 s; the byte offset
        // stays at the page start until every event has been consumed below.
        if (cursor.after > (this.#lastCursorAfter[direction] ?? start) &&
          (++discardedSinceCheckpoint >= 64 || monotonicClock.now() - discardCheckpointAt >= 1_000)) {
          checkpoint(); // Records directional progress only after the durable checkpoint.
        }
      }
      // The page may end in events the allow-list filtered out; a page that moved may have more.
      cursor.after = Math.max(cursor.after, page.through);
      if (page.offset !== undefined) cursor.offset = page.offset;
      else delete cursor.offset;
      const moved = cursor.after > start || cursor.offset !== startOffset;
      if (moved) {
        // Receipt-backed progress stays synchronous. Discard-only pages share one
        // bounded flush instead of fsyncing each append's page. Manual step() keeps
        // its explicit durable-pass contract. A crash/stop before the flush replays
        // only the unsaved suffix; no forwarded event loses its receipt checkpoint.
        if (!this.#notificationMode || forwarded > forwardedBeforePage || monotonicClock.now() - discardCheckpointAt >= 1_000) {
          checkpoint();
        } else this.#deferDiscardCheckpoint();
      }
      if (!moved) break;
    }
    // Every delivery/relay receipt is settled and after covers its source. Later appends remain
    // unread; they cannot have a destination commit from this drain until it leaves quiescence.
    this.#quiescent.add(direction);
    const head = this.#directionHeads[direction === "toRemote" ? "toLocal" : "toRemote"];
    if (!this.#stopped && head !== undefined && head > cursor.mark && (!this.#notificationMode || forwarded > 0)) checkpoint();
    return { forwarded, dropped };
  }

  #isRelayCommand(event: MeshEvent, rules: BridgeRules, direction: Direction): boolean {
    return direction === "toLocal" && event.topic === "fabric.control.command" && typeof event.to === "string" &&
      CANONICAL_ID.test(event.to) && !rules.recipients.has(event.to);
  }

  #relaySenderAllowed(event: MeshEvent, rules: BridgeRules): boolean {
    return !hasBridgeField(event) && !isRelayReceipt(event) && isIdentity(event.from) && isObject(event.data) &&
      !rules.reserved?.has(event.from.id) && rules.senders?.has(event.from.id) === true && rules.identities?.has(event.from.id) === true;
  }

  #staleRelaySender(event: MeshEvent, rules: BridgeRules): boolean {
    if (hasBridgeField(event) || isRelayReceipt(event) || !isIdentity(event.from) || !isObject(event.data) ||
        !CANONICAL_ID.test(event.from.id) || rules.reserved?.has(event.from.id)) return false;
    return (this.#sampledDeadlines.get(event.from.id) ?? Infinity) <= Date.now();
  }

  #relayDestinationStale(event: MeshEvent, rules: BridgeRules): boolean {
    if (typeof event.to !== "string" || !isObject(event.data) ||
        (!this.#relaySenderAllowed(event, rules) && !this.#staleRelaySender(event, rules))) return false;
    const origin = this.options.local.relayStaleOrigin?.(event.to);
    return origin !== undefined && event.data.destinationRemoteHost === origin;
  }

  #relayGraceAt(direction: Direction): number | undefined {
    if (direction !== "toLocal") return undefined;
    const retained = this.#cursor?.toLocal.relayGrace;
    if (!isObject(retained) || !Number.isSafeInteger(retained.sequence) || retained.sequence <= (this.#cursor?.toLocal.after ?? 0) ||
        !Number.isFinite(retained.startedAt) || retained.startedAt < 0) return undefined;
    const deadline = retained.startedAt + BRIDGE_LEASE_MS;
    return Number.isFinite(deadline) && Date.now() < deadline ? deadline : undefined;
  }

  #relayGraceExpired(direction: Direction): boolean {
    if (direction !== "toLocal") return false;
    const retained = this.#cursor?.toLocal.relayGrace;
    if (!isObject(retained) || !Number.isSafeInteger(retained.sequence) || retained.sequence <= (this.#cursor?.toLocal.after ?? 0) ||
        !Number.isFinite(retained.startedAt) || retained.startedAt < 0) return false;
    const deadline = retained.startedAt + BRIDGE_LEASE_MS;
    return Number.isFinite(deadline) && Date.now() >= deadline;
  }

  #relayGracePending(event: MeshEvent): boolean {
    const cursor = this.#cursor!.toLocal;
    const retained = cursor.relayGrace;
    const wallNow = Date.now();
    const now = Number.isFinite(wallNow) && wallNow >= 0 ? wallNow : 0;
    const sameEvent = isObject(retained) && Number.isSafeInteger(retained.sequence) && retained.sequence > 0 &&
      retained.sequence === event.sequence && (retained.id === undefined || retained.id === event.id);
    const validStart = isObject(retained) && Number.isFinite(retained.startedAt) && retained.startedAt >= 0 &&
      retained.startedAt <= now && Number.isFinite(retained.startedAt + BRIDGE_LEASE_MS);
    // Repair legacy/malformed/future records from the local clock, never a peer timestamp.
    if (!sameEvent || !validStart) {
      cursor.relayGrace = { sequence: event.sequence, startedAt: now, id: event.id };
      this.#save();
      return true;
    }
    return now < retained.startedAt + BRIDGE_LEASE_MS;
  }

  #clearRelayGrace(direction: Direction, event: MeshEvent): void {
    const cursor = this.#cursor![direction];
    const retained = cursor.relayGrace;
    if (retained?.sequence === event.sequence && (retained.id === undefined || retained.id === event.id)) {
      delete cursor.relayGrace;
    }
  }

  async #relayCommand(event: MeshEvent, rules: BridgeRules): Promise<{ delivered: boolean; sequence?: number; pending?: boolean }> {
    const { local, remote, relay, localName, remoteName } = this.options;
    const pub = this.#outbound(event, rules, "toLocal");
    const destination = rules.relayOrigins?.get(pub.to);
    const senderHeld = local.holds?.(pub.from.id, pub.from);
    // Do not turn a source sender's expired sampled projection into an unavailable ACK
    // and consume its command. This is a wait, not permission to bypass the sender fence.
    if (!senderHeld &&
      (this.#staleMembership(event, rules, "toLocal", this.#refusal(event, rules, "toLocal")) ||
        (this.#relayDestinationStale(event, rules) && this.#staleRelaySender(event, rules)))) return { delivered: false, pending: true };
    const staleDestination = this.#relayDestinationStale(event, rules);
    if (staleDestination && this.#relayGracePending(event)) return { delivered: false, pending: true };
    try {
      if (this.#stopped || !this.#ready || this.#notificationError || this.#refusal(event, rules, "toLocal") || !relay ||
        !destination || destination === remoteName || destination === localName ||
        pub.data.destinationRemoteHost !== destination || local.relayOrigin?.(pub.to) !== destination ||
        !senderHeld) throw relayUnavailable();
      await relay(destination, pub);
    } catch (error) {
      // A destination can lapse after the first admission but before its own held fence.
      // The same bounded grace defers, never routes, that stale observation.
      if (!isIdempotencyKeyReused(error) && this.#relayDestinationStale(event, rules) && this.#relayGracePending(event)) {
        return { delivered: false, pending: true };
      }
      // Timeout remains ambiguous. A typed conflict is a fixed, nonretryable source-local
      // refusal; neither case exposes owner assertions, arbitrary errors, body or hash.
      const idempotencyConflict = isIdempotencyKeyReused(error);
      const refusal = idempotencyConflict
        ? { error: "Fabric idempotency key reused with different input", errorCode: FABRIC_IDEMPOTENCY_KEY_REUSED, retryable: false }
        : { error: "Relay destination unavailable", errorCode: RELAY_UNAVAILABLE_CODE, retryable: true };
      await remote.publish({
        topic: "fabric.control.ack", kind: "ack",
        from: { id: `bridge:${localName}`, name: "mesh-bridge", kind: "main" }, to: pub.from.id,
        data: { version: 1, commandId: pub.data.commandId, targetId: pub.data.targetId,
          accepted: false, ...refusal,
          bridge: { from: localName, id: event.id } },
      });
      if (idempotencyConflict) this.#logIdempotencyConflict("toLocal", event, error);
      return { delivered: false };
    }
    // Only a confirmed destination receipt permits a hub envelope. Its sequence is LOCAL;
    // the destination sequence is deliberately absent from the delivery-only relay API.
    let receipt: { sequence: number } | undefined;
    try { receipt = await local.recordRelay?.(pub, [pub.from.id]); }
    catch (error) {
      if (!(error instanceof BridgeOwnershipError)) throw error;
      const { local: presence, remote: owned } = await this.#authority(false);
      const current = { ...rules, senders: senders(owned), identities: senderIdentities(owned), reserved: new Set(presence.reserved) };
      if (!this.#staleMembership(event, current, "toLocal", this.#refusal(event, current, "toLocal"))) {
        // A proven sender takeover refuses this session's hub receipt, not the link.
        // The destination already confirmed delivery; never weaken/retry the refused fence.
        // Without proof of binding loss, ownership errors still fail the link.
        if (this.#stopped || local.holds?.(pub.from.id, pub.from) !== false) throw error;
        this.#log(`toLocal: refused relay receipt for ${event.topic} ${event.id}: ${pub.from.id} is no longer bound to bridge link ${remoteName}`);
        return { delivered: true };
      }
      // Destination dedupe covers retry after delivery but before the fenced hub receipt.
      return { delivered: false, pending: true };
    }
    if (receipt && (!Number.isSafeInteger(receipt.sequence) || receipt.sequence <= 0)) throw new Error("Invalid relay receipt");
    return { delivered: true, ...(receipt ? { sequence: receipt.sequence } : {}) };
  }

  /** An inbound ACK for a command this link carried out, addressed to that command's replyTo (smarty-dev#9751). */
  #awaitedAck(event: MeshEvent): boolean {
    const commandId = isObject(event.data) ? event.data.commandId : undefined;
    if (event.topic !== "fabric.control.ack" || typeof commandId !== "string" || !isObject(event.data)) return false;
    const awaited = this.#awaitingAck.get(commandId);
    // Only from the owner the command was addressed to, about the same target, to the sender itself.
    return awaited !== undefined && awaited.expiresAt > this.#now() && awaited.replyTo === event.to &&
      awaited.target === event.from.id && awaited.targetId === event.data.targetId;
  }

  #destinationRefusal(event: MeshEvent, direction: "toRemote" | "toLocal"): string | undefined {
    // This is control-plane routing metadata, not a business field on work events or ACKs.
    // Absence alone is legacy compatibility; an explicitly present undefined is malformed.
    if (event.topic !== "fabric.control.command" || !isObject(event.data) ||
        !Object.hasOwn(event.data, "destinationRemoteHost")) return undefined;
    const destination = event.data.destinationRemoteHost;
    if (destination === null) return "command destination is native and must not cross a bridge";
    if (typeof destination !== "string") return "command destinationRemoteHost is not a string or null";
    const intended = direction === "toRemote" ? this.options.remoteName
      : (typeof event.to === "string" ? this.options.local.relayOrigin?.(event.to) : undefined) ?? this.options.localName;
    if (destination !== intended) return `command destination is not bound to bridge link ${intended}`;
    return undefined;
  }

  /** Structural impossibility or a current local reservation, never cached peer absence. */
  #earlyRefusal(event: MeshEvent, direction: Direction): string | undefined {
    if (!isBridgedTopic(event) || isRelayReceipt(event) ||
      (event.verification === "bridge" && event.topic === "fabric.control.command" && !isObject(event.data))) return "not allowed";
    if (hasBridgeField(event)) {
      const stamp = bridgeStampOf(event);
      if (direction !== "toRemote" || event.verification !== "bridge" || !stamp || hasHubHop(event) ||
        (event.topic !== "fabric.control.command" && event.topic !== "fabric.control.ack") ||
        stamp.from === this.options.remoteName) return "not allowed";
      // Eligible hub-log control relays still require the canonical origin check below.
    }
    if (direction === "toRemote") {
      if (typeof event.to !== "string" || !CANONICAL_ID.test(event.to)) return "not addressed across";
      if (this.options.local.excludesRecipient?.(event.to)) return "not addressed across";
    }
    if (direction === "toLocal" && typeof event.to !== "string" && !isHubFactoryEvent(event)) return "not addressed across";
    // Inbound controls may be cross-spoke relays; their captured destination and
    // stale-destination grace are evaluated with canonical relay authority below.
    return direction === "toRemote" ? this.#destinationRefusal(event, direction) : undefined;
  }

  #refusal(event: MeshEvent, rules: BridgeRules, direction: "toRemote" | "toLocal"): string | undefined {
    if (!isBridgedTopic(event) || isRelayReceipt(event) ||
      (event.verification === "bridge" && event.topic === "fabric.control.command" && !isObject(event.data))) return "not allowed";
    if (hasBridgeField(event)) {
      const stamp = bridgeStampOf(event);
      if (direction !== "toRemote" || event.verification !== "bridge" || !stamp || hasHubHop(event) ||
          (event.topic !== "fabric.control.command" && event.topic !== "fabric.control.ack") ||
          stamp.from === this.options.remoteName || rules.relayOrigins?.get(event.from.id) !== stamp.from) return "not allowed";
    }
    if (direction === "toLocal" && typeof event.to === "string" && rules.relayOrigins?.has(event.to) &&
        event.topic !== "fabric.control.command" && event.topic !== "fabric.control.ack") return "not allowed";
    // The hub factory reads by topic: addressed work/owner wakes and unaddressed WAIT/ETA issue
    // records cross within its rate bound. The latter gain `to: factory` only on the hub copy
    // (smarty-dev#9349); no other broadcast does, and never hub to remote.
    if (!((typeof event.to === "string" && (rules.recipients.has(event.to) || rules.relayRecipients?.has(event.to))) ||
      (direction === "toLocal" && (isHubFactoryEvent(event) || this.#awaitedAck(event))))) {
      return "not addressed across";
    }
    if (event.data !== undefined && !isObject(event.data)) return "data is not an object";
    const destinationRefusal = this.#destinationRefusal(event, direction);
    if (destinationRefusal) return destinationRefusal;
    if (!isIdentity(event.from)) return "no sender identity";
    if (rules.reserved?.has(event.from.id)) return "sender claims a hub identity";
    if (rules.senders && !rules.senders.has(event.from.id)) return "sender is not a live participant of the remote";
    if (rules.identities && !rules.identities.has(event.from.id)) return "sender is not a live participant of the remote";
    if (rules.senders && event.topic === "fabric.control.ack") {
      const target = isObject(event.data) ? event.data.targetId : undefined;
      if (typeof target !== "string" || !rules.senders.has(target)) return "ack target is not bound to this link";
    }
    return undefined;
  }

  /** Follow notifications until stop() or failure. No timer is armed for empty idle.
   * Timer inventory: bounded 100 ms event bursts and a pending discard-only 1 s flush;
   * source/held-mirror expiry and pending coalesced lease flush (one shot);
   * retained stale-membership safety net (1 s..30 s backoff), plus exact persisted relay grace;
   * outbound misses (one trailing sample per 15 s, shared by both directions);
   * actual lock/SQLite busy, including WAL notification commit settlement (100 ms..2 s);
   * WAL-cap refusal (1 s..30 s); explicitly negotiated legacy-only 250 ms polling.
   * Held-publication fence retries, RPC deadlines and stop
   * bounds elsewhere are also finite pending work, not ingress/presence polling. */
  async run(): Promise<void> {
    const unsubscribers: Array<() => void> = [];
    let started = false;
    let retryMs = LOCK_RETRY_MIN_MS;
    let reportedTimeout = false;
    let walCapLoggedAt = Number.NEGATIVE_INFINITY;
    let walCapDelay: number | undefined;
    let backingOff = false;
    let mirrorBackingOff = false;
    // smarty-dev#9751: once start() has loaded the cursors, each direction runs in its own loop (#directionLoop),
    // which also does that direction's catch-up: no sequential drain first.
    let ended = false;
    const running = (): boolean => !this.#stopped && !ended;
    const eventBursts: Partial<Record<Direction, ReturnType<typeof setTimeout>>> = {};
    const trailingEvents = new Set<Direction>();
    const wakeDirections = (retainedOnly = false, sourceDirection?: Direction): void => {
      for (const direction of ["toRemote", "toLocal"] as const) {
        if (sourceDirection !== undefined && direction !== sourceDirection) continue;
        if (retainedOnly && (this.#membershipSequence[direction] ?? 0) <= (this.#cursor?.[direction].after ?? 0)) continue;
        this.#wakeRetainedMembership(direction);
        this.#directionPending[direction] = true;
        this.#directionWakeReason[direction] = "real";
        if (!this.#directionBackoff[direction]) this.#directionWake[direction]?.("real");
      }
    };
    this.#notificationMode = true;
    const changed = (kind: BridgeChange, sourceDirection: Direction, relayOnly?: true): void => {
      if (kind === "events") {
        // A log hint says nothing about the opposite log or topology. Both directions
        // wake on the leading edge: a delayed first wake lets later local publishers
        // get ahead of a held ingress publication, and stacks with the store
        // observer's own window against the directional stall watchdog. Further hints
        // in the window coalesce into one trailing wake, never sliding or polling idle;
        // un-addressed pages stay cheap through the prefilter.
        if (eventBursts[sourceDirection] !== undefined) {
          trailingEvents.add(sourceDirection);
          return;
        }
        eventBursts[sourceDirection] = setTimeout(() => {
          delete eventBursts[sourceDirection];
          if (!running() || !trailingEvents.delete(sourceDirection)) return;
          wakeDirections(false, sourceDirection);
        }, BRIDGE_NOTIFICATION_WINDOW_MS);
        wakeDirections(false, sourceDirection);
        return;
      }
      if (kind === "lease") {
        if (relayOnly) {
          const firstPending = this.#relayLeaseVersion === this.#syncedRelayLeaseVersion;
          this.#relayLeaseVersion++;
          // Give exports headroom without letting churn from other links drive a pass
          // for each heartbeat. A pending relay flush never slides the deadline.
          if (firstPending && !backingOff) this.#wake?.();
        } else {
          const firstPending = this.#leaseVersion === this.#syncedLeaseVersion;
          this.#leaseVersion++;
          if (sourceDirection === "toLocal") {
            this.#remoteLeaseVersion++;
            this.#scheduleIngress();
          }
          // Native heartbeats still use half of the sampled authority, including short
          // source leases, and let retained routed work refresh immediately.
          if (firstPending && !backingOff) this.#wake?.();
          wakeDirections(true);
        }
        return;
      }
      this.#changesPending = true;
      if (kind === "verified-reconnect") {
        for (const direction of ["toRemote", "toLocal"] as const) {
          this.#directionReconnectPending[direction] = true;
          this.#directionBackoff[direction] = false;
        }
      }
      if (kind === "presence" || kind === "verified-reconnect") {
        this.#presenceVersion++;
        // Membership churn keeps the ingress schedule; a new transport starts from a full pass.
        if (kind === "verified-reconnect") {
          this.#ingress = undefined;
          this.#clearIngressTimer();
        }
        // A late mirror ACK already emits presence in RemoteBridgeSide. Do not leave it
        // waiting behind the degraded-mirror backoff (up to 30 s). WAL/lock backoff is intact.
        if (mirrorBackingOff) backingOff = false;
        for (const direction of ["toRemote", "toLocal"] as const) {
          if (this.#directionMirrorBackoff[direction]) this.#directionBackoff[direction] = false;
        }
      }
      if (!backingOff) this.#wake?.();
      // Presence can release a membership-held event, but says nothing about either log's head.
      // Keep idle drains asleep; only verified reconnects unconditionally drain both.
      wakeDirections(kind === "presence");
    };
    const failed = (error: Error): void => {
      this.#notificationError ??= error;
      this.#wake?.();
    };
    try {
      while (!this.#stopped) {
        if (this.#notificationError) throw this.#notificationError;
        this.#changesPending = false; // changes during any await below stay latched
        const presenceVersion = this.#presenceVersion;
        const pass = (async () => {
          const sides = [this.options.local, this.options.remote];
          while (unsubscribers.length < sides.length && !this.#stopped) {
            const side = sides[unsubscribers.length]!;
            if (!side.subscribeChanges && unsubscribers.length === 0) throw new Error("The local bridge side requires filesystem change notifications");
            const sourceDirection = unsubscribers.length === 0 ? "toRemote" : "toLocal";
            const unsubscribe = await side.subscribeChanges?.((kind, relayOnly) => changed(kind, sourceDirection, relayOnly),
              failed, message => this.#log(message));
            if (!unsubscribe) {
              if (unsubscribers.length === 0) throw new Error("The local bridge side requires filesystem change notifications");
              if (side.protocolVersion !== LEGACY_BRIDGE_PROTOCOL_VERSION) {
                throw new Error(`Bridge peer protocol ${String(side.protocolVersion)} has no change subscription; refusing unversioned/current notification downgrade`);
              }
              this.#legacyPolling = true;
              this.#log(`legacy peer protocol ${side.protocolVersion}: transitional 250 ms polling until fleet-wide notification-capable install; no events are discarded`);
            }
            unsubscribers.push(unsubscribe ?? (() => undefined));
          }
          if (this.#stopped) return;
          if (!started) {
            if (!this.#ready) await this.start();
            else {
              // Subscription setup can race an append: recover IDs again without
              // resetting already-ready cursors or losing their committed marks.
              await this.#reconcileSeen();
              await this.syncPresence();
            }
          } else if (this.#unaddressedRefreshDue()) await this.#refreshUnaddressedMembership();
          else if (this.#presenceDue()) await this.syncPresence();
        })();
        // stop() needs a settlement fence, not a second rejection of a failed pass.
        this.#running = pass.then(() => undefined, () => undefined);
        let delay: number | undefined;
        backingOff = false;
        try {
          await pass;
          mirrorBackingOff = false;
          reportedTimeout = false;
          walCapDelay = undefined;
          retryMs = LOCK_RETRY_MIN_MS;
          if (!started) {
            started = true;
            this.#directions = Promise.all([this.#directionLoop("toRemote", running), this.#directionLoop("toLocal", running)])
              .then(() => undefined, () => undefined);
            this.#watchdogTask = this.#watchdogLoop(running);
          }
          const remote = this.options.remote instanceof RemoteBridgeSide ? this.options.remote : undefined;
          const noBaselineSince = remote?.legacyNoBaselineSince;
          const legacyInfoAt = remote && remote.legacyNoBaselineCycles > 0 && !this.#legacyNoBaselineOverdueReported &&
            noBaselineSince !== undefined
            ? noBaselineSince + LEGACY_PARTIAL_HOLD_MS + 1 : Infinity;
          const noBaselineAlarmAt = remote && supportsLegacyBaselineAlarm(remote.supportsPartialPresence) &&
            remote.legacyNoBaselineCycles > 0 && remote.legacyNoBaselineSinceMonotonic !== undefined && this.options.publishLegacyBaselineAlarm
            ? this.#legacyBaselineAlarm.nextAttemptAt(remote.legacyNoBaselineSinceMonotonic) ?? Infinity : Infinity;
          const deadline = Math.min(this.#expiryAt, this.#unaddressedRefreshAt ?? Infinity,
            this.#nextLeaseFlush(), this.#retainedRecheckAt, legacyInfoAt);
          if (Number.isFinite(deadline)) delay = Math.max(0, deadline - Date.now());
          if (Number.isFinite(noBaselineAlarmAt)) {
            delay = Math.min(delay ?? Infinity, Math.max(0, noBaselineAlarmAt - monotonicClock.now()));
          }
          if (this.#legacyPolling) delay = Math.min(delay ?? Infinity, this.options.pollMs ?? LEGACY_POLL_MS);
        } catch (error) {
          if (this.#stopped) return;
          if (!isBridgeRetryable(error)) throw error;
          mirrorBackingOff = error instanceof BridgeMirrorDeferredError;
          backingOff = !(mirrorBackingOff && this.#presenceVersion !== presenceVersion);
          delay = retryMs;
          retryMs = Math.min(retryMs * 2, LOCK_RETRY_MAX_MS);
          if (error instanceof BridgeMirrorDeferredError || isMeshStateWalCap(error)) {
            walCapDelay = walCapRetryDelay(walCapDelay, this.options.walCapRetryMinMs);
            delay = walCapDelay;
            const now = Date.now();
            if (now - walCapLoggedAt >= WAL_CAP_LOG_MS) {
              this.#log(`${error instanceof BridgeMirrorDeferredError ? "bridge mirror degraded" : "mesh state WAL cap"}; retrying in ${delay} ms: ${meshDeferredSummary(error)}`); // no reader pids
              walCapLoggedAt = now;
            }
          } else if (!reportedTimeout) {
            this.#log(`${meshBusyLabel(error)}; retrying in ${delay} ms: ${meshDeferredSummary(error)}`);
            reportedTimeout = true;
          }
        }
        this.#reportPresenceInfo();
        if (this.#stopped) break;
        if (this.#notificationError || (!backingOff && this.#changesPending)) continue;
        await new Promise<void>((resolve) => {
          let timer: ReturnType<typeof setTimeout> | undefined;
          const wake = (): void => {
            if (timer !== undefined) clearTimeout(timer);
            this.#wake = undefined;
            resolve();
          };
          this.#wake = wake;
          if (delay !== undefined) timer = setTimeout(wake, Math.min(delay, 2_147_483_647));
        });
      }
    } finally {
      ended = true;
      for (const timer of Object.values(eventBursts)) clearTimeout(timer);
      if (this.#discardCheckpointTimer !== undefined) clearTimeout(this.#discardCheckpointTimer);
      this.#discardCheckpointTimer = undefined;
      this.#ready = false;
      this.#watchdogWake?.();
      for (const direction of ["toRemote", "toLocal"] as const) this.#directionWake[direction]?.();
      for (const unsubscribe of unsubscribers) unsubscribe();
      this.#notificationMode = false;
      this.#clearIngressTimer();
      this.#flushPresencePass();
      this.#closeJournalDiagnostics();
      this.#deliveryAge.close();
      await this.#watchdogTask?.catch(() => undefined);
    }
  }

  /**
   * Stop the loop without withdrawing either mirror: authority expires by its lease TTL, so an
   * error or process teardown cannot turn incomplete presence into withdrawal evidence. Fence
   * local mirror writes before ending remote stdin, then bound all cleanup by one total deadline.
   */
  stop(): Promise<void> {
    if (this.#stopTask) return this.#stopTask;
    this.#stopTask = this.#stop();
    return this.#stopTask;
  }

  async #stop(): Promise<void> {
    const deadline = Date.now() + (this.options.stopMs ?? DEFAULT_STOP_MS);
    const within = async (work: Promise<unknown>): Promise<void> => {
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        void work.catch(() => undefined);
        return;
      }
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([work.catch(() => undefined), new Promise<void>((resolve) => {
          timer = setTimeout(resolve, remaining);
          timer.unref?.();
        })]);
      } finally { if (timer !== undefined) clearTimeout(timer); }
    };
    this.#stopped = true;
    this.#clearIngressTimer();
    if (this.#discardCheckpointTimer !== undefined) clearTimeout(this.#discardCheckpointTimer);
    this.#discardCheckpointTimer = undefined;
    this.#ready = false;
    this.#unaddressedRefreshAt = undefined;
    this.#wake?.();
    this.#startBackoffWake?.();
    this.#watchdogWake?.();
    for (const direction of ["toRemote", "toLocal"] as const) this.#directionWake[direction]?.();
    const localFence = this.options.local.fence?.() ?? Promise.resolve();
    const stopError = new Error("Bridge stopped");
    if (this.options.remote.closeGracefully) this.options.remote.closeGracefully(stopError);
    else this.options.remote.close?.(stopError);
    await within(this.#running);
    if (this.#ingressFlight) await within(this.#ingressFlight);
    if (this.#watchdogTask) await within(this.#watchdogTask);
    await within(this.#directions);
    await within(Promise.allSettled([...this.#relayDeliveries]));
    await within(localFence);
    this.#closeJournalDiagnostics();
    this.#deliveryAge.close();
  }
}

const allBridgedIds = async (side: BridgeSide, after: number, check: (recoveryWork?: boolean) => void, log: (line: string) => void): Promise<Set<string>> => {
  const ids = new Set<string>();
  let cursor = after, pages = 0, attemptedPages = 0;
  let totalCost: RecoveryReadCost | undefined;
  const started = monotonicClock.now();
  check();
  const horizon = (await (side.latestCursor?.() ?? side.latestSequence().then(through => ({ through })))).through;
  check();
  if (after >= horizon) return ids;
  let completed = false;
  try {
    for (;;) {
      check(true);
      let page: BridgedIds;
      attemptedPages++;
      try {
        page = await side.bridgedIds(cursor);
        pages++;
      } finally {
        // Count each attempt once, even when the reader or adapter rejects before a page exists.
        const cost = side instanceof StoreBridgeSide ? side.recoveryReadCost : undefined;
        if (cost) {
          if (!totalCost) totalCost = { ...cost };
          else for (const key of Object.keys(cost) as Array<keyof RecoveryReadCost>) {
            totalCost[key] = key === "maxSliceMs" ? Math.max(totalCost[key], cost[key]) : totalCost[key] + cost[key];
          }
        }
      }
      check(true);
      if (!page || !Array.isArray(page.ids) || !Number.isSafeInteger(page.through) || page.through < cursor) throw new Error("Bridge ids page is invalid");
      for (const id of page.ids) if (typeof id === "string") ids.add(id);
      if (page.done || page.through >= horizon) { completed = true; return ids; }
      // An incomplete, nonadvancing response must not silently grant an incomplete recovery set.
      if (page.through <= cursor) throw new Error("Bridge ids page did not advance");
      cursor = page.through;
      // Also yield with old agents/adapters whose async methods resolve synchronously.
      await new Promise<void>(resolve => setImmediate(resolve));
    }
  } finally {
    // Preserve the legacy fields/order: inspectedEvents/eventBytes count popped positions,
    // not eager frontier work. The appended parse/native counters make that distinction explicit.
    const cost = side instanceof StoreBridgeSide
      ? `inspectedEvents=${totalCost?.events ?? 0} eventBytes=${totalCost?.eventBytes ?? 0} maxSliceMs=${Math.ceil(totalCost?.maxSliceMs ?? 0)}`
      : "inspectedEvents=unavailable eventBytes=unavailable maxSliceMs=unavailable";
    const attemptedCost = side instanceof StoreBridgeSide
      ? ` attemptedPages=${attemptedPages} poppedEvents=${totalCost?.events ?? 0}` +
        ` parseAttempts=${(totalCost?.archiveParseAttempts ?? 0) + (totalCost?.liveParseAttempts ?? 0) + (totalCost?.probeParseAttempts ?? 0) + (totalCost?.metadataParseAttempts ?? 0)} ` +
        (["archiveReadBytes", "archiveReadCalls", "archiveParseAttempts", "liveReadBytes", "liveReadCalls", "liveParseAttempts",
          "probeReadBytes", "probeReadCalls", "probeParseAttempts", "metadataReadBytes", "metadataReadCalls", "discoveryReadCalls",
          "generationProbes", "horizonMs", "stages", "skippedRecords", "metadataParseAttempts", "sourceValidationCalls"] as const)
          .map(key => `${key}=${totalCost?.[key] ?? 0}`).join(" ")
      : ` attemptedPages=${attemptedPages}`;
    log(`mark=${after} horizon=${horizon} pages=${pages} ${cost} matchingIds=${ids.size} elapsedMs=${Math.ceil(monotonicClock.now() - started)} completed=${completed} cancelled=${!completed}${attemptedCost}`);
  }
};

const isPermanent = (error: unknown): boolean =>
  !isIdempotencyKeyReused(error) && !isMeshIncarnationPending(error) && !isMeshSnapshotRetriesExhausted(error) &&
  !isMeshLockTimeout(error) && (error instanceof BridgeOwnershipError ||
    error instanceof Error && /exceeds|not allowed|no bridge stamp|no recipient|no sender|Invalid mesh topic/i.test(error.message));
