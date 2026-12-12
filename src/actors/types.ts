import type { FabricPrincipal } from "../fabric-provenance.js";
import type { ExtensionEvent } from "@earendil-works/pi-coding-agent";
import type { FabricAgentRunner, FabricAgentTransport, FabricPythonRuntime } from "../config.js";
import type { FabricThinking } from "../thinking.js";
import type { FabricLogLine, AgentRunRecord, AgentUsage } from "../agents/types.js";
import type { FabricCapabilityRequirement } from "../components/types.js";
import type { FabricKernel } from "../runtime/kernel.js";
import type { FabricParticipantResidency } from "../topology/types.js";
import type { FabricActorActivationFilter } from "./activation-filter.js";
import type { ActorWakeText } from "./wake-text.js";

export type { FabricActorActivationFilter } from "./activation-filter.js";
import type { FabricActorRecordsOptions, FabricActorRecordsView } from "./records.js";
export type { FabricActorRecord, FabricActorRecordsOptions, FabricActorRecordsView } from "./records.js";
import type { FabricScope } from "../protocol.js";
import type { FabricActorActivationIdentity } from "./activation-identity.js";

// Pi's extension event union is closed; every member we want the actor host
// to observe must appear in FABRIC_ACTOR_PI_HOST_EVENTS below. `project_trust`
// uses pi's dedicated trust handler, and pi 0.86's `cache_warming_decision` is
// a host-internal prompt-cache maintenance control event, so neither is an
// actor observation and both are excluded here.
//
// pi 0.87 added two events, and neither is an actor observation yet:
//   - `agent_before_settle` is an actionable boundary that exists so a handler
//     can draft session entries and force one continuation. Fabric observes
//     lifecycle boundaries (`turn_end`, `agent_end`, `agent_settled`) and
//     republishes the ones it cares about through FABRIC_LIFECYCLE_EVENTS, which
//     has no `agent_before_settle` topic.
//   - `context_with_system` runs on the full transcript including system
//     messages and its result is sent verbatim. Exposing it to actors would let
//     them rewrite the system prompt per request, which Fabric deliberately
//     avoids to keep the cached system prefix byte-stable.
// Pi 0.99's mcp_servers_change is infrastructure reconciliation. Pi 1.2's
// provider_stream_event is a data-free notification, but it could enqueue actors
// once per parsed stream frame; tool_partial_result is a per-update snapshot.
// bash_spawn carries the resolved command and an environment that may contain
// secrets. session_ready is replacement-session readiness, not a host work event
// for actor triggers. Keep all four out of this allowlist.
// To observe these as actor events, add them to
// FABRIC_ACTOR_PI_HOST_EVENTS below and give it a FABRIC_LIFECYCLE_EVENTS topic.
export type FabricActorPiHostEvent = Exclude<
  ExtensionEvent["type"],
  | "project_trust"
  | "cache_warming_decision"
  | "agent_before_settle"
  | "context_with_system"
  | "session_ready"
  | "mcp_servers_change"
  | "provider_stream_event"
  | "tool_partial_result"
  | "bash_spawn"
>;

const defineFabricActorPiHostEvents = <
  const Events extends readonly FabricActorPiHostEvent[],
>(
  events: Exclude<FabricActorPiHostEvent, Events[number]> extends never ? Events : never,
): Events => events;

export const FABRIC_ACTOR_PI_HOST_EVENTS = defineFabricActorPiHostEvents([
  "resources_discover",
  "session_start",
  "session_info_changed",
  "session_before_switch",
  "session_before_fork",
  "session_before_compact",
  "session_compact",
  "session_compact_failed",
  "session_shutdown",
  "session_before_tree",
  "session_tree",
  "input",
  "before_agent_start",
  "agent_start",
  "agent_end",
  "agent_settled",
  "turn_start",
  "turn_end",
  "message_start",
  "message_update",
  "message_end",
  "ui_prompt_start",
  "ui_prompt_end",
  "context",
  "before_provider_headers",
  "before_provider_request",
  "after_provider_response",
  "tool_execution_start",
  "tool_call",
  "tool_execution_update",
  "tool_result",
  "tool_execution_end",
  "model_select",
  "thinking_level_select",
  "user_bash",
]);

export const FABRIC_ACTOR_HOST_EVENTS = [
  ...FABRIC_ACTOR_PI_HOST_EVENTS,
  "tool_error",
] as const;

export type FabricActorHostEvent = (typeof FABRIC_ACTOR_HOST_EVENTS)[number];

const FABRIC_ACTOR_HOST_EVENT_SET: ReadonlySet<string> = new Set(FABRIC_ACTOR_HOST_EVENTS);

export const isFabricActorHostEvent = (value: unknown): value is FabricActorHostEvent =>
  typeof value === "string" && FABRIC_ACTOR_HOST_EVENT_SET.has(value);

export type FabricActorInferenceContext = "full-history" | "activation";

export function validateActorInferenceContext(value: unknown, runner?: string): asserts value is FabricActorInferenceContext | undefined {
  if (value !== undefined && value !== "full-history" && value !== "activation") {
    throw new Error(`Invalid actor inference context: ${String(value)}`);
  }
  if (value === "activation" && runner !== undefined && runner !== "pi") {
    throw new Error("Activation inference context requires the Pi runner");
  }
}

const COALESCE_KEY_PATTERN = /^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$/;

/** A dotted path into a mesh event's data, such as "payload.number" (smarty-dev#705). */
export function validateActorCoalesceKey(value: unknown): asserts value is string | undefined {
  if (value === undefined) return;
  if (typeof value !== "string" || value.length > 200 || !COALESCE_KEY_PATTERN.test(value)) {
    throw new Error(`Invalid actor coalesceKey: ${String(value)} (use a dotted path such as payload.number)`);
  }
}

/** An explicit occurrence path into the full mesh event, such as "data.key". */
export function validateActorDedupeKey(value: unknown): asserts value is string | undefined {
  if (value === undefined) return;
  if (typeof value !== "string" || value.length > 200 || !COALESCE_KEY_PATTERN.test(value)) {
    throw new Error(`Invalid actor dedupeKey: ${String(value)} (use a dotted path such as data.key)`);
  }
}

export type FabricActorDelivery = "mailbox" | "steer" | "followUp" | "nextTurn";
export type FabricActorResponseMode = "text" | "directive";
/** failed excludes routing after the failure budget; explicit repair/probe asks remain available. */
export type FabricActorStatus = "dormant" | "idle" | "queued" | "preparing" | "waiting" | "running" | "stopped" | "failed" | "failing-preparation";
/**
 * Why a stopped actor stopped (smarty-dev#9241). explicit: agents.stop/remove; directive: the actor's
 * own stop directive; host-exit: its session Main exited and the root-gone reconciler retired it.
 * Only host-exit is restarted, by the same session's next start. A reload never stops an actor.
 */
export type FabricActorStopReason = "explicit" | "directive" | "host-exit";
export type FabricActorBindingScope = "session" | "project";
export type FabricActorStorageScope = "session" | "project";

export interface FabricActorRunBinding {
  /** Host-only provenance/notices; public binding extraction must not copy these. */
  modelSource?: "explicit" | "default" | "inherited" | "route";
  modelPolicyOriginalModel?: string | undefined;
  model?: string | undefined;
  modelReason?: string | undefined;
  opusReason?: string | undefined;
  thinking?: FabricThinking | undefined;
}

/** Raw per-call fields from the actor's own root; omitted fields stay owner-defaulted. */
export interface FabricActorBindingProvenance {
  kind: "owner-defaults";
  rootId: string;
}

/** The reading session's own model/thinking overlay; it pins that session's activations. */
interface FabricActorBindingView extends FabricActorRunBinding {
  scope: "session";
  /** The session that holds this overlay: the caller, not the actor's owner (see ownerSessionId). */
  sessionId: string;
  updatedAt?: number;
}

interface FabricActorProjectDefaults extends FabricActorRunBinding {
  scope: "project";
}

export interface FabricActorValidWhileSource {
  version: 1;
  source: string;
}

export interface FabricActorValidityDecision {
  valid: boolean;
  reason?: string;
}

export type FabricActorActivation =
  | {
      kind: "hostEvent";
      id: string;
      source: string;
      sequence: number;
      createdAt: number;
      event: FabricActorHostEvent;
      mainRevision: number;
      taskRevision: number;
      signal?: unknown;
    }
  | {
      kind: "direct";
      id: string;
      source: string;
      sequence: number;
      createdAt: number;
    }
  | {
      kind: "mesh";
      id: string;
      source: string;
      sequence: number;
      createdAt: number;
      topic: string;
      /** Immutable triggering mesh data, separate from current records. */
      data?: unknown;
    };

export interface FabricActorValidityFacts {
  activation: FabricActorActivation;
  current: {
    latestActivationSequence: number;
    mainRevision: number;
    taskRevision: number;
    idle: boolean;
    now: number;
    records?: FabricActorRecordsView;
  };
  /** Untrusted, bounded GitHub text from the local ingress receipt, when agents.wakeText hydrated it (smarty-dev#6144). */
  wakeText?: ActorWakeText;
}

/** Leading-edge admission policy for host agent_settled observations only. */
export interface FabricActorActivationPolicy {
  /** Non-negative safe integer milliseconds; 0 disables. Runtime windows reset on restart. */
  minIntervalMs: number;
}

export function normalizeActorActivation(value: unknown): FabricActorActivationPolicy | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "object" || value === null || Array.isArray(value) ||
    Object.keys(value).some((key) => key !== "minIntervalMs")) {
    throw new Error("Invalid actor activation: use { minIntervalMs: non-negative integer }");
  }
  const minIntervalMs = (value as { minIntervalMs?: unknown }).minIntervalMs;
  if (typeof minIntervalMs !== "number" || !Number.isSafeInteger(minIntervalMs) || minIntervalMs < 0) {
    throw new Error("Invalid actor activation.minIntervalMs: use a non-negative safe integer in milliseconds");
  }
  return { minIntervalMs };
}

export const DEFAULT_DEAD_LETTER_REPLAY_MAX_AGE_MS = 6 * 60 * 60 * 1000;

export function normalizeDeadLetterReplayMaxAgeMs(value: unknown): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new Error("Invalid deadLetterReplayMaxAgeMs: use a non-negative safe integer in milliseconds (0 = unlimited)");
  }
  return value;
}

const MAX_EVENTS_START_AT_MS = 8_640_000_000_000_000;
const EXPLICIT_EVENTS_START_AT_ZONE = /(?:Z|[+-]\d{2}:\d{2})$/i;

export const parseEventsStartAt = (value: unknown): number => {
  const timestamp = typeof value === "string" ? value.trim() : undefined;
  const at = typeof value === "number"
    ? value
    : timestamp !== undefined && EXPLICIT_EVENTS_START_AT_ZONE.test(timestamp)
      ? Date.parse(timestamp)
      : Number.NaN;
  if (!Number.isSafeInteger(at) || at < 0 || at > MAX_EVENTS_START_AT_MS) {
    throw new Error("eventsStartAt must be a nonnegative epoch millisecond or ISO timestamp");
  }
  return at;
};

/** Window batching retains each observation; 0 keeps single-event activation. */
export interface FabricActorBatching {
  batchWindowMs?: number;
  batchMax?: number;
  /** Aggregate serialized event/image budget; default 256 KiB. One oversized event runs alone. */
  batchMaxBytes?: number;
}

export const MAX_ACTOR_BATCH_EVENTS = 1_000;

export class FabricActorBatchPolicyError extends Error {
  readonly code = "FABRIC_ACTOR_BATCH_POLICY_INVALID";
  constructor(message: string) {
    super(message);
    this.name = "FabricActorBatchPolicyError";
  }
}

/** Work a stop would otherwise discard (smarty-dev#16416). */
export interface FabricActorQueueCounts {
  queued: number;
  parked: number;
  overflow: number;
  deadLetter: number;
  /** The item(s) of the activation in flight when the stop came (pi-fabric#1572 round 3). */
  inFlight: number;
  /** Pending agent_settled interval windows, not yet admitted to the queue (pi-fabric#1572 round 3). */
  settled: number;
}

/** agents.stop options (smarty-dev#16416). */
export interface FabricActorStopOptions {
  /**
   * Stop even though the actor holds work (queued, parked, overflow, pending settled-window or
   * dead-letter work; the activation in flight is archived too). That work is moved to
   * `<actor dir>/stopped-queues/<stamp>-<sha256-12>.jsonl`, never deleted;
   * agents.requeueArchived feeds it to a recreated actor.
   */
  dropQueued?: boolean;
  /**
   * pi-fabric#1572 round 3: an explicit operator stop (the agents.stop API and tool, /fabric stop, the
   * operator CLI). Only these refuse while the actor holds work and no dropQueued was given; round 4: the activation
   * in flight never refuses, and its callerless item is archived before the run is stopped. Internal
   * stops (removal, session reset, Main close, host shutdown) never set it and stop as they always did.
   */
  explicit?: true;
}

/** The archive a stop with dropQueued wrote, returned on its result (smarty-dev#16416). */
export interface FabricActorStoppedQueue {
  archive: string;
  sha256: string;
  counts: FabricActorQueueCounts;
}

/** agents.requeueArchived result (smarty-dev#16416). */
export interface FabricActorRequeueResult {
  id: string;
  archive: string;
  sha256: string;
  /** Items this call admitted to the actor's queue. */
  requeued: number;
  /** Items this call offered that the actor's activation filter skipped on arrival. */
  filtered: number;
  /** Items a newer queued item with the same coalesce key already covers; that newer item kept its place and payload. */
  superseded: number;
  /** Items an earlier call already offered; never offered twice. */
  alreadyRequeued: number;
  /**
   * Items that cannot be fed again (a rejected caller's ask, a non-mesh/host/direct source). A caller's ask is recorded
   * as skipped in the archive's ledger, so it no longer blocks a plain remove (pi-fabric#1572 round 7).
   */
  skipped: Array<{ itemId: string; source: string; reason: string }>;
  /**
   * Items the actor did not take (its queue and overflow are full, or it refused the item), and every later archived
   * item, which waits behind them so archive order holds. None is recorded as offered: the archive still blocks a plain
   * remove, and a later call offers them again (pi-fabric#1572 round 7).
   */
  notQueued: Array<{ itemId: string; source: string; reason: string }>;
}

/**
 * smarty-dev#16416: an operation that would discard or skip queued work without an explicit
 * dropQueued: true. Nothing changed; the counts name the work that is still queued.
 */
export class FabricActorQueuedWorkError extends Error {
  readonly code = "FABRIC_ACTOR_QUEUED_WORK";
  constructor(
    readonly operation: "stop" | "setActivationFilter" | "remove",
    readonly actorId: string,
    readonly counts: Record<string, number>,
    message: string,
  ) {
    super(message);
    this.name = "FabricActorQueuedWorkError";
  }
}

export function normalizeActorBatching(value: unknown): FabricActorBatching {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new FabricActorBatchPolicyError("Invalid actor batching policy");
  const input = value as Record<string, unknown>;
  const result: FabricActorBatching = {};
  for (const key of ["batchWindowMs", "batchMax", "batchMaxBytes"] as const) {
    const number = input[key];
    if (number === undefined) continue;
    if (typeof number !== "number" || !Number.isSafeInteger(number) || number < (key === "batchWindowMs" ? 0 : 1) ||
        (key === "batchMax" && number > MAX_ACTOR_BATCH_EVENTS)) {
      throw new FabricActorBatchPolicyError(`${key} must be a ${key === "batchWindowMs" ? "non-negative" : "positive"} safe integer${key === "batchMax" ? ` <= ${MAX_ACTOR_BATCH_EVENTS}` : ""}`);
    }
    result[key] = number;
  }
  return result;
}

/** Exact authoritative claim revision, never a request-supplied caller identity. */
export interface FabricActorSlotClaim {
  key: string;
  ifVersion: number;
}

/** Public creation input; file instructions are resolved only by the actor owner. */
export type FabricActorCreateRequest = Omit<FabricActorRequest, "instructions"> & import("./instructions-file.js").FabricActorInstructionsSource;
export interface FabricActorRequest extends FabricActorBatching {
  /** Stable creation retry identity; mandatory for enforced protected slot births. Resident-host retries reuse it. */
  idempotencyKey?: string;
  /** Exact revision won by the authenticated Main on the native slot authority. */
  slotClaim?: FabricActorSlotClaim;
  /** Storage and visibility boundary. Defaults to mesh.actorScope for compatibility. */
  scope?: FabricActorStorageScope;
  name: string;
  instructions: string;
  /** Asynchronous observations of session-bound Pi events plus synthetic tool_error. */
  events?: FabricActorHostEvent[];
  /** NATS event replay floor (epoch milliseconds or an ISO timestamp), applied when the actor durable is created. */
  eventsStartAt?: number | string;
  topics?: string[];
  /** Defaults to mailbox. steer/followUp require an explicit triggerTurn choice. */
  delivery?: FabricActorDelivery;
  responseMode?: FabricActorResponseMode;
  /** Required for steer/followUp; must be false or omitted for mailbox/nextTurn. */
  triggerTurn?: boolean;
  coalesce?: boolean;
  /**
   * A dotted path into a mesh event's data, such as "payload.number". Queued events of the
   * same topic and scalar value share one run: newest primary payload plus sequence-ordered
   * coalesced history (bounded full data and metadata, explicit older-omission summary).
   */
  coalesceKey?: string;
  /** Opt-in occurrence path into the full mesh event (e.g. data.key). Persistent durable
   * actors discard repeats of the last 256 successfully completed keys across restart.
   * Independent of coalesceKey; omitted means no completed-key deduplication. */
  dedupeKey?: string;
  /** Optional per-source leading-edge minimum interval for agent_settled only; omitted is off. */
  activation?: FabricActorActivationPolicy;
  /**
   * Skip-only rules checked before a queued event runs the model: preset names ("hold",
   * "never-message-events") or rule objects. A skipped event is logged and counted, never run.
   */
  activationFilter?: FabricActorActivationFilter;
  /** Replay age from the dead-letter entry's recorded time; default 6 h, 0 = unlimited. Older entries are archived, never deleted. */
  deadLetterReplayMaxAgeMs?: number;
  /** session actors stop with their Pi host; durable actors transfer to a resident host. */
  residency?: FabricParticipantResidency;
  runner?: FabricAgentRunner;
  /** Omitted/inherit resolves at creation; the actor keeps one language for its session. */
  kernel?: FabricKernel | "inherit";
  /** Host-only backend snapshot for persistent/resident sessions; not a provider argument. */
  pythonRuntime?: FabricPythonRuntime;
  model?: string;
  /** Host-only selection provenance, not a public provider field. */
  modelSource?: "explicit" | "default" | "inherited" | "route";
  modelPolicyOriginalModel?: string;
  /** Named model exception (non-blank, ≤200 chars), retained on activation runs. */
  modelReason?: string;
  /** Compatibility alias; modelReason wins when both are supplied. */
  opusReason?: string;
  thinking?: FabricThinking;
  /** Opt-in per-activation shadow Choice; requires explicit model/effort pins. */
  routeClass?: "status-groom";
  /** Row of the host's model-policy class table for every activation; fixed at creation. */
  policyClass?: string;
  /** GitHub issue or pull request URL; omitted inherits at creation. */
  workItem?: string;
  /** Trusted review/security/audit/needs-security-pass snapshot, never prompt-inferred. */
  protected?: boolean;
  tools?: string[];
  transport?: FabricAgentTransport;
  timeoutMs?: number;
  /** Unix niceness 0-19 for this actor's runs; only raises agents.nice. */
  nice?: number;
  /** Default timeout (s) for a bash call without one in this actor's runs; 0 = none. Default 600. */
  bashTimeoutSeconds?: number;
  /**
   * Fabric capability for the actor. Defaults to true (today's behavior: a Pi
   * actor is recursively Fabric-equipped with the host-required fabric_exec
   * tool). Set false to disable Fabric for a Pi actor: the activation runs with
   * extensions:false and recursive:false so fabric_exec is not injected and the
   * actor cannot call agents.* or mesh.*; the host still manages its mailbox
   * and delivery (same model as a Claude actor). This does not restrict the
   * actor's ordinary tool allowlist. Fixed at creation.
   */
  extensions?: boolean;
  /** Inference only; journals remain complete. Omitted means full-history. */
  inferenceContext?: FabricActorInferenceContext;
  /** Exact Fabric actions committed before every actor run. Optional entries do not block a run. */
  requires?: readonly (string | FabricCapabilityRequirement)[];
  /** Serialized guest predicate evaluated before work and before delivery. */
  validWhile?: FabricActorValidWhileSource;
  /** Host-maintained, bounded records topic projection for validWhile. */
  records?: FabricActorRecordsOptions;
  /**
   * Host-only creating principal's scope (never a provider argument). Every
   * turn launches with it and it decides which senders the actor trusts.
   */
  principalScope?: FabricScope;
}

export interface FabricActorSessionOrphan {
  oldRoot: string;
  oldHost: string;
  lastUpdated: number;
  orphanedAt: number;
  reason: string;
  leadName?: string;
  role?: string;
  /** Durable mesh receipt acknowledged; absent means retry publication on the next read/event. */
  alarmPublishedAt?: number;
  /** PRIVATE registry generation/outbox. Public tombstone fields are never authority. */
  directorySettlement?: { by: string; at: number; settledAt?: number; retiredAt?: number; retiredBy?: string;
    /** Compatibility with already persisted outboxes. */
    previous?: { by: string; at: number; settledAt?: number; retiredAt?: number; retiredBy?: string };
    /** Only receipts for the still-persisted legacy/shared/file copies, never an intent journal. */
    persisted?: Array<{ by: string; at: number; settledAt?: number; retiredAt?: number; retiredBy?: string }> };
}

export interface FabricActorInfo extends FabricActorBatching {
  id: string;
  /** Only on an agents.stop({ dropQueued: true }) result that archived work (smarty-dev#16416). */
  stoppedQueue?: FabricActorStoppedQueue;
  /** Only on an agents.setActivationFilter({ dropQueued: true }) result: items moved to the dead-letter queue. */
  movedToDeadLetter?: number;
  /** Only on an agents.setActivationFilter({ dropQueued: true }) result: dead-letter backlog items now held in place. */
  heldInDeadLetter?: number;
  scope: FabricActorStorageScope;
  name: string;
  /** sha256 (hex) of the actor's default instructions, as setInstructions stored them. */
  instructionsDigest?: string;
  /** Length of those instructions, in UTF-16 code units (JavaScript string length). */
  instructionsLength?: number;
  rootId?: string;
  /** Immutable interrupt delegation minted only by the owning Main at supervisor creation. */
  supervisorFor?: string;
  /** Exact registry lineage token; changes on adoption, including a return to the same root. */
  ownershipToken?: string;
  /** The session that owns and runs the actor (from its `session:<id>` root), whoever reads it. */
  ownerSessionId?: string;
  /** The creating root's project; its project agent receives the actor's work (smarty-dev#878). */
  project?: string;
  status: FabricActorStatus;
  /** Present only while stopped; missing on a legacy stop means explicit. */
  stopReason?: FabricActorStopReason;
  /** Terminal foreign session-root record, not authority to adopt it. Its own session's restart revives it. */
  sessionOrphan?: FabricActorSessionOrphan;
  runner: FabricAgentRunner;
  kernel?: FabricKernel;
  pythonRuntime?: FabricPythonRuntime;
  events: FabricActorHostEvent[];
  eventsStartAt?: number;
  topics: string[];
  delivery: FabricActorDelivery;
  responseMode: FabricActorResponseMode;
  triggerTurn: boolean;
  coalesce: boolean;
  coalesceKey?: string;
  /** Opt-in occurrence path into the full mesh event (e.g. data.key). Persistent durable
   * actors discard repeats of the last 256 successfully completed keys across restart.
   * Independent of coalesceKey; omitted means no completed-key deduplication. */
  dedupeKey?: string;
  activation?: FabricActorActivationPolicy;
  activationFilter?: FabricActorActivationFilter;
  /** Effective dead-letter replay age limit in milliseconds; 0 = unlimited. */
  deadLetterReplayMaxAgeMs?: number;
  /** Skips since the filter was last set/cleared; null last fields mean no skip yet. */
  filterSkipped: { count: number; lastKey: string | null; lastTopic: string | null; lastAt: number | null };
  activationFilterExpiresAt?: number;
  /** Lifetime events the activation filter skipped without a model run (legacy). */
  filteredCount?: number;
  lastFilteredAt?: number;
  /**
   * Set when the stored activationFilter cannot be read (written by another version or by hand).
   * The entry and its stored value are kept, but no event is filtered until a valid filter is set.
   */
  activationFilterError?: string;
  residency?: FabricParticipantResidency;
  /** Resolution marker in selection action results; does not replace the effective model. */
  via?: string;
  /** Canonical selection when via is present; may differ from the session's effective model. */
  selectedModel?: string;
  /** Named exception for the effective model, retained for metering. */
  modelReason?: string;
  /** Effective value for this caller after session bindings overlay project defaults. */
  model?: string;
  /** Effective value for this caller after session bindings overlay project defaults. */
  thinking?: FabricThinking;
  routeClass?: "status-groom";
  policyClass?: string;
  /** Accounting item fixed at creation. */
  workItem?: string | null;
  protected?: boolean;
  /** Owner-resolved live/last activation pin, distinct from this reader's overlay and project defaults. */
  resolvedBinding?: FabricActorRunBinding;
  binding?: FabricActorBindingView;
  projectDefaults?: FabricActorProjectDefaults;
  tools?: string[];
  timeoutMs?: number;
  nice?: number;
  extensions?: boolean;
  inferenceContext?: FabricActorInferenceContext;
  requirements?: FabricCapabilityRequirement[];
  capabilityDigest?: string;
  missingCapabilities?: string[];
  /** Persistent reason an activation is blocked; cleared after a later successful activation.
   * class is "transient" or "hard"; classification says why. Only a transient code
   * (provider-transient, activation-window-lost, child-exit-before-admission, preparation-timeout)
   * carries backoffMs and retryAt, its expiry: from then on the block no longer gates routing and is
   * reported as activationBlockExpired instead, and the next activation is its probe
   * (smarty-dev#8487, smarty-dev#6509). Credential, permission, security-policy, quota,
   * invalid-request, context-overflow, failing-preparation and unknown are hard and stay blocked.
   * since starts the same-code streak; blockedAt is its latest failure. */
  activationBlocked?: { reason: string; code: string; class?: "transient" | "hard"; since: number; blockedAt?: number; count: number;
    retryAt?: number; backoffMs?: number; classification?: string };
  /** History of a transient block whose cooldown ended; the next activation is its probe.
   * A transient failure of the probe blocks again with the backoff doubled (to the cap); a
   * completed run clears it. */
  activationBlockExpired?: { lastBlockedReason: string; code: string; class?: "transient" | "hard"; since: number; blockedAt?: number;
    count: number; backoffMs?: number; expiredAt: number; classification?: string };
  validWhile?: FabricActorValidWhileSource;
  /** Host-maintained, bounded records topic projection for validWhile. */
  records?: FabricActorRecordsOptions;
  /** The bound principal; absent for unscoped actors. */
  principal?: { id: string; digest: string };
  queued: number;
  messages: number;
  createdAt: number;
  updatedAt: number;
  lastRunId?: string;
  /** Source directories retained for retry because their actor-run archive has not succeeded. */
  pendingRunArchives?: number;
  /** Accepted activation without a worker: bounded setup, or waiting for admission. */
  preparing?: {
    phase: string;
    startedAt: number;
    ageS: number;
    attempts: number;
    runId?: string;
    queuePosition?: number;
  };
  /** The admitted run with a launched worker, and how long it has run. */
  inFlightRun?: { id: string; startedAt: number; ageS: number };
  /** A removal that returned at once and finishes when the in-flight run ends (smarty-dev#2184). */
  removal?: { requestedAt: number; runId?: string; runStartedAt?: number; state: string };
  lastError?: string;
  sessionFile?: string;
  logDir?: string;
}

/**
 * Provider read view: a non-owned actor's execution state comes only from its live owner.
 * Unknown means no fresh owner state; omitted counts are unavailable, not zero.
 * FabricActorStatus stays closed for ManagedActor execution and registry snapshots.
 */
export type FabricActorReadInfo = Omit<FabricActorInfo, "status" | "queued" | "messages"> & {
  status: FabricActorStatus | "unknown";
  queued?: number;
  messages?: number;
  roleStamp?: string;
};

/** The activation worker's read-only identity fallback when its owner has no live status view. */
export type FabricActorSelfReadInfo = Partial<FabricActorReadInfo> & Pick<FabricActorActivationIdentity,
  "name" | "rootId" | "ownershipToken" | "instructionsDigest" | "roleStamp"> & {
    id: string;
    status: "unknown";
  };

export interface FabricActorLog {
  actorId: string;
  actorName: string;
  sessionFile: string;
  logDir: string;
  session: FabricLogLine[];
  sessionHasMore: boolean;
  sessionBefore?: number;
  /** Bind sessionBefore using beforeGeneration with type: "session". */
  sessionGeneration?: string;
  run?: {
    runId: string;
    eventsFile: string;
    status?: AgentRunRecord;
    events: FabricLogLine[];
    hasMore: boolean;
    before?: number;
    /** Bind before using beforeGeneration with type: "run". */
    generation?: string;
  };
  retainedRuns: string[];
}

export interface FabricActorMessage {
  principal?: FabricPrincipal | undefined;
  id: string;
  actorId: string;
  actorName: string;
  direction: "in" | "out";
  source: string;
  createdAt: number;
  text?: string;
  data?: unknown;
  action?: "silent" | "message" | "stop";
  runId?: string;
  usage?: AgentUsage;
  error?: string;
  stale?: boolean;
  reason?: string;
}

export interface FabricActorDirective {
  action: "silent" | "message" | "stop";
  message?: string;
  data?: unknown;
}

export interface FabricActorDeliveryRequest {
  /** Routing identity only: host alarms must not carry the diagnostic actor view. */
  actor: Pick<FabricActorInfo, "id" | "name"> & Partial<Pick<FabricActorInfo, "status" | "rootId" | "ownerSessionId" | "project">>;
  message: FabricActorMessage;
  delivery: Exclude<FabricActorDelivery, "mailbox">;
  triggerTurn: boolean;
  /** Host-owned stopped alarms only: require Main's journaled consumption before marking delivered. */
  requireConfirmation?: "main";
}

/**
 * A project-independent actor template stored in the global registry
 * (the user's agent dir, not a project mesh). It carries only the actor
 * definition (the same fields as FabricActorRequest) plus identity and
 * timestamps — never any history (messages, session transcript, or run logs).
 * Global actors are not live: they are stamped into a project via import,
 * which creates a fresh live actor with no inherited history.
 */
export interface GlobalActorDefinition extends FabricActorRequest {
  id: string;
  createdAt: number;
  updatedAt: number;
  // Redeclared required: the registry always materializes these (defaults
  // applied on create and load), so they are never undefined on a stored
  // template. Keeping them required avoids undefined creeping into merges and
  // spreads under exactOptionalPropertyTypes.
  events: FabricActorHostEvent[];
  topics: string[];
  delivery: FabricActorDelivery;
  responseMode: FabricActorResponseMode;
  triggerTurn: boolean;
  coalesce: boolean;
  residency?: FabricParticipantResidency;
  runner: FabricAgentRunner;
  /**
   * Set when the stored activationFilter cannot be read (written by another version or by hand).
   * The entry and its stored value are kept, but no event is filtered until a valid filter is set.
   */
  activationFilterError?: string;
}
