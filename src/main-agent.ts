import { randomUUID } from "node:crypto";
import { diagnostics, notifyDiagnostic, notifyPrincipalDiagnosticOnce, resetPrincipalDiagnosticTurn } from "./core/diagnostics.js";
import { appendDeliveryOutcome, type DeliverySend, type DeliveryOutcome } from "./mesh/delivery-outcomes.js";
import type { AgentFollowUpRunningWarning } from "./agents/types.js";
import fs from "node:fs";
import path from "node:path";
import { readFileRetrying, writeFileAtomic } from "./core/atomic-write.js";
import { withConfirmedSessionFile } from "./core/session-receipts.js";
import type { NativeRecoveryCustodyReader, NativeRecoveryCustodyResult, NativeRecoverySessionRef } from "./core/session-receipts.js";
import { readNativeRecoveryCustody, nativeRecoveryCarrierCustody, type NativeRecoveryCarrierCustody } from "./core/native-recovery.js";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import type { MeshIdentity } from "./mesh/store.js";
import type { FabricIsolatedSourceFailure } from "./topology/types.js";
import { takeCompactionDecline } from "./compaction/cancellation.js";
import { fabricProvenanceOptions, fabricProvenanceSupported, fabricTurnProvenance, fabricWakeCause, copyFabricProvenance, fabricWakeMessage, admittedFabricWakeCauses, sendFabricMessage, sendFabricUserMessage, type FabricWakeCause, type FabricTurnProvenance, type FabricPrincipal } from "./fabric-provenance.js";
import { classifyModelRefusal, classifyProviderError, hasRecordedModelRefusal, PROVIDER_BACKOFF_BASE_MS, type ProviderErrorClass } from "./provider-error-class.js";
import { extensionContextLive } from "./session-liveness.js";
import { fabricPathBProbeEpochNs, hasFabricPathBProbeObserver, recordFabricPathBProbe } from "./transport/probe-hooks.js";

import { FabricInterruptNotAuthorizedError, FabricInterruptRateLimitedError, type FabricInterruptAuthority } from "./interrupt-authority.js";
import { assertMainInboxOpen, type MainDrainAdmission } from "./main-drain/gate.js";
import { mainRestartEvidence, type MainRestartDecision } from "./main-restart.js";

const MAIN_AGENT_ALIAS = "main";
// Disabling stall reports must not disable recovery of Pi's stranded native queue.
const NATIVE_PROMPT_STALL_FALLBACK_MS = 1_000;
// Pi can report idle while a prompt's preflight still runs. Sending a followUp then puts it
// in Pi's native queue, behind later followUps flushed as steers by this drain (#754).
// Older hosts do not expose this optional capability.
const promptPending = (ctx: ExtensionContext): boolean =>
  "isPromptPending" in ctx && typeof ctx.isPromptPending === "function" && ctx.isPromptPending() === true;
const settling = (ctx: ExtensionContext | undefined): boolean | undefined =>
  (ctx as { isSettling?: () => boolean } | undefined)?.isSettling?.();

/** Mirror Pi's operation cancellation test: its native deadline is a recoverable failure. */
const isCompactionCancelled = (signal: AbortSignal | undefined): boolean =>
  signal?.aborted === true && !(signal.reason instanceof DOMException && signal.reason.name === "TimeoutError");
export type FabricAgentMessageDelivery = "steer" | "followUp";
export type FabricSteerPriority = "interrupt";

/** Public and owner-side validation: priority never changes a followUp into a steer. */
export function assertSteerPriority(priority: unknown, delivery: string): asserts priority is FabricSteerPriority | undefined {
  if (priority !== undefined && (priority !== "interrupt" || delivery !== "steer")) {
    throw new Error('priority must be "interrupt" and is supported only for a steer to Main');
  }
}
/** How a direct agent message goes to Pi: a nextTurn one waits for the next user prompt. */
export type FabricMainAgentDelivery = FabricAgentMessageDelivery | "nextTurn";
const DIRECT_DELIVERIES: ReadonlySet<unknown> = new Set(["steer", "followUp", "nextTurn"]);

export interface FabricMainAgentInfo {
  id: string;
  name: "Main";
  kind: "main";
  status: "idle" | "running" | "remote";
  /** Local control admission is independent of Pi's idle/running activity. */
  controlAdmission?: "admitted" | "gated";
  controlAdmissionReason?: string;
  isolatedSourceFailures?: FabricIsolatedSourceFailure[];
  runner: "pi";
  transport: "host";
  cwd?: string;
  sessionId?: string;
  model?: string;
  thinking?: string;
  startedAt?: number;
  updatedAt: number;
  pendingMessages: boolean;
  local: boolean;
}

export interface FabricMainAgentDeliveryRequest {
  from: MeshIdentity;
  /** Recorded admission only; absence (including old bridges) makes no sender claim. */
  verification?: "mesh" | "bridge";
  /** Producer-owned resident classification, carried through durable admission; never request.data. */
  source?: "actor-output" | "fabric-host" | undefined;
  /** Host-owned envelope metadata, never request.data. */
  principal?: FabricPrincipal | undefined;
  message: string;
  delivery: FabricMainAgentDelivery;
  priority?: FabricSteerPriority;
  triggerTurn?: boolean;
  /** Legacy sender diagnostics are ignored at admission. */
  wakeCause?: FabricWakeCause | undefined;
  /** Receiving route metadata, never hydrated from command/message data. */
  admissionTopic?: string | undefined;
  /** Host-hydrated origin metadata for a root-inbox event shadow. */
  inboxEventId?: string | undefined;
  inboxTopic?: string | undefined;
  inboxKey?: string | undefined;
  inboxReceipts?: string[] | undefined;
  data?: unknown;
  /**
   * A stable id of the sender's durable record (a resident actor's delivery record). Main journals
   * the message under it before it returns and admits each id once, across restarts and reloads,
   * so the sender may delete its record after a return (review round 2 on pi-fabric#160).
   */
  deliveryId?: string;
  /** Host-owned outcome identity; retained until native consumption. */
  outcomeSend?: DeliverySend;
}

/** How far behind a Main is on followUps, so a sender can switch to steer (smarty-dev#1495). */
export interface FabricFollowUpQueueDepth {
  pendingFollowUps: number;
  oldestAgeS: number;
}

export interface FabricAgentMessageResult extends Partial<FabricFollowUpQueueDepth> {
  deadlineAt?: number;
  /** Sender-only observation at task admission; delivery is unchanged. */
  warning?: AgentFollowUpRunningWarning;
  /** Advisory identifier provenance notice; appended to delivered text when admission permits. */
  notice?: string;
  queued: true;
  messageId: string;
  routed: "local" | "main" | "mesh";
  acknowledged?: boolean;
  /** Main requested a new turn at admission, not merely a triggering queue policy.
   * False for busy, passive, halted, reload-held, and duplicate deliveries; absent for
   * older owners or targets that cannot report Main's state. */
  triggered?: boolean;
  /** Why a requested wake was held, e.g. provider-backoff until an ISO timestamp. */
  reason?: string;
  /** Main is held by an operator halt; peer followUps remain passive. */
  halted?: true;
  /** Main had already admitted this deliveryId; nothing was sent again. */
  duplicate?: true;
  /** This followUp replaced a held one with the same sender and data.coalesceKey. */
  coalesced?: true;
  /** The id of the held followUp it replaced; that one is never delivered. */
  replacedMessageId?: string;
  /** Main is idle but its held followUps are past mesh.followUpStallSeconds (smarty-dev#1826). */
  stalled?: true;
}

/** smarty-dev#8742: one provider-dead incident on this Main. */
type ProviderDeadState = {
  /** non-retryable: a classified 4xx/gateway rejection; unclassified: repeated failures with no status or body. */
  kind: "non-retryable" | "unclassified";
  /** Allowlisted tokens only (status, known error type, fixed code); never provider text. */
  error: string;
  status?: number;
  type?: string;
  code?: string;
  /** Consecutive unclassified failures when the incident was raised. */
  failures?: number;
  since: number;
  /** Absolute deadline for the current recovery episode, when one is pending. */
  deadlineAt?: number;
  /** The one automatic post-compaction attempt has already been admitted. */
  attemptStarted?: boolean;
  /** Alarmed: the provider's own retry deadline (Retry-After); no probe starts before it. */
  probeNotBefore?: number;
  /**
   * Alarmed: a probe went to Pi and no turn has succeeded since. When nothing is held, the next probe
   * continues that turn, so work a probe took off the hold is not stranded (smarty-dev#25671).
   */
  probeUnanswered?: boolean;
  phase: "recovering" | "compacting" | "probation" | "alarmed";
  alarmed: boolean;
};

/** Unclassified failures in a row (no successful turn between them) before Main alarms (smarty-dev#8742). */
export const UNCLASSIFIED_PROVIDER_DEAD_AFTER = 3;
/** Last-resort, non-rearming alarm deadline for a pending provider recovery step. */
export const MAIN_PROVIDER_RECOVERY_TIMEOUT_MS = 5 * 60_000;
/** Consecutive retryable failures double the provider backoff from PROVIDER_BACKOFF_BASE_MS up to this cap. */
export const MAIN_PROVIDER_BACKOFF_CAP_MS = 4 * PROVIDER_BACKOFF_BASE_MS;
/**
 * An alarmed provider-dead hold probes the provider again after this interval, with one held batch as one
 * attempt, while work is held (smarty-dev#25671). A failed probe holds for another interval; no second alarm.
 */
export const MAIN_PROVIDER_DEAD_REPROBE_MS = 4 * 60_000;
/** Keep an unclassified streak bounded to one recovery window across reloads. */
const UNCLASSIFIED_PROVIDER_FAILURE_WINDOW_MS = MAIN_PROVIDER_RECOVERY_TIMEOUT_MS;
const MAX_PERSISTED_UNCLASSIFIED_FAILURES = UNCLASSIFIED_PROVIDER_DEAD_AFTER;
// Half the first provider hold leaves dispatch headroom in the 60 s recovery window.
const CONNECTION_BACKOFF_MS = PROVIDER_BACKOFF_BASE_MS / 2;

/** `provider-dead (non-retryable: <allowlisted short>)` or `provider-dead (unclassified)`. */
const providerDeadLabel = (dead: { kind: "non-retryable" | "unclassified"; error: string }): string =>
  dead.kind === "unclassified" ? "provider-dead (unclassified)" : `provider-dead (non-retryable: ${dead.error})`;

type ModelRefusalTurnMessage = {
  role?: string;
  stopReason?: unknown;
  rawStopReason?: unknown;
  errorMessage?: unknown;
  responseId?: unknown;
  stopDetailsState?: unknown;
  rawStopDetails?: unknown;
  stopDetailsBytes?: unknown;
  stopDetailsSha256?: unknown;
  diagnostics?: unknown;
  recovery?: { retryable?: unknown };
};

/** Add bounded provider refusal metadata to the local assistant-message trace only. */
const isJson = (value: string): boolean => {
  try { JSON.parse(value); return true; }
  catch { return false; }
};

const appendModelRefusalSessionDiagnostic = (message: ModelRefusalTurnMessage): void => {
  const existing = Array.isArray(message.diagnostics) ? message.diagnostics : [];
  if (existing.some(entry => !!entry && typeof entry === "object" &&
    (entry as { type?: unknown }).type === "fabric_model_refusal")) return;
  const details: Record<string, string | number> = {};
  if (typeof message.rawStopReason === "string" && message.rawStopReason.length <= 200) details.rawStopReason = message.rawStopReason;
  if (typeof message.responseId === "string" && message.responseId.length > 0 && message.responseId.length <= 200) {
    details.responseId = message.responseId;
  }
  const state = message.stopDetailsState;
  if (state === "absent" && message.rawStopDetails === undefined) {
    details.stopDetailsState = "absent";
  } else if (state === "retained" && typeof message.rawStopDetails === "string" &&
    Buffer.byteLength(message.rawStopDetails, "utf8") <= 4096 && isJson(message.rawStopDetails)) {
    details.stopDetailsState = "retained";
    details.rawStopDetails = message.rawStopDetails;
  } else if (state === "discarded" && message.rawStopDetails === undefined &&
    Number.isSafeInteger(message.stopDetailsBytes) && (message.stopDetailsBytes as number) >= 0 &&
    typeof message.stopDetailsSha256 === "string" && /^[0-9a-f]{64}$/i.test(message.stopDetailsSha256)) {
    details.stopDetailsState = "discarded";
    details.stopDetailsBytes = message.stopDetailsBytes as number;
    details.stopDetailsSha256 = message.stopDetailsSha256.toLowerCase();
  } else if (state === "unavailable" || (state === undefined && message.rawStopDetails === undefined &&
    message.stopDetailsBytes === undefined && message.stopDetailsSha256 === undefined)) {
    details.stopDetailsState = "unavailable";
  } else {
    details.stopDetailsState = "unavailable";
  }
  message.diagnostics = [...existing, { type: "fabric_model_refusal", timestamp: Date.now(), details }];
};

/**
 * smarty-dev#8742: a provider-dead Main. Every field is allowlisted: the HTTP status, a known error
 * type, a fixed code and Fabric's own cause. Provider message text never appears here, because this
 * event is published to ops.owner, to held messages' senders and across the mesh bridge; it stays
 * in the failed assistant message in the local session log.
 */
export interface FabricMainProviderDeadEvent {
  kind: "non-retryable" | "unclassified";
  /** One short line from allowlisted tokens, e.g. `409 invalid_request_error: compaction_affinity_missing`. */
  error: string;
  status?: number;
  type?: string;
  code?: string;
  /** Consecutive unclassified failures (kind unclassified). */
  failures?: number;
  /** When the incident began (ISO). */
  since: string;
  /**
   * compaction-failed: the recovery compaction failed. failed-after-compaction: the one attempt
   * after it failed non-retryably again. unclassified-repeated: UNCLASSIFIED_PROVIDER_DEAD_AFTER
   * failures in a row without an HTTP status, error body or known token. recovery-timeout: the
   * pending recovery step did not become runnable within its five-minute last-resort deadline.
   */
  cause: "compaction-failed" | "failed-after-compaction" | "unclassified-repeated" | "recovery-timeout";
  /** Peer messages Fabric holds unread for this Main, oldest first. */
  held: Array<{ id: string; from: string; sentAt: number }>;
}

export interface FabricMainAgentBindingResult extends FabricMainAgentInfo {
  caller: string;
  previous: { model?: string; thinking?: string };
}

export type FabricMainAgentBindingChange =
  | { operation: "setModel"; model: { provider: string; id: string } }
  | { operation: "setThinking"; thinking: Parameters<ExtensionAPI["setThinkingLevel"]>[0] };

export interface FabricMainModelSwitchResult {
  ok: boolean;
  error?: string;
}

export interface FabricMainAgentTarget {
  readonly id: string;
  readonly local: boolean;
  /** Local session mode, available even when its first mesh publication fails. */
  readonly interactive?: boolean;
  matches(id: string): boolean;
  /** Native process-owned halt/abort; remote targets omit this capability. */
  stop?(): { id: string; status: "stopped" };
  info(context?: ExtensionContext): FabricMainAgentInfo;
  deliverAgent(request: FabricMainAgentDeliveryRequest): FabricAgentMessageResult;
  // Switch Main's live session model in place. Only local hosts hold the pi
  // extension session required for the mutation, so remote targets omit it.
  switchModel?(
    target: { provider: string; id: string },
    context: ExtensionContext,
  ): Promise<FabricMainModelSwitchResult>;
  bindingContext?(): ExtensionContext | undefined;
  setBinding?(
    change: FabricMainAgentBindingChange,
    caller: string,
    context: ExtensionContext,
    beforeCommit: () => void,
  ): Promise<FabricMainAgentBindingResult>;
  // smarty-dev#2119: a capped Main wait returned; flush every held followUp at the next tool
  // boundary, whatever its age. Local Mains with a followUp drain only.
  flushHeldAtNextBoundary?(): void;
  /** Local host capability, used to keep sender-specific lifecycle batches attributable. */
  supportsProvenance?(): boolean;
}

// Keep identity resolution available to existing callers without making startup import the drain.
export { resolveFabricIdentity, type FabricIdentityResolution } from "./fabric-provenance.js";

const escapeXmlText = (value: string): string =>
  value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

// Attribute values are quoted and escaped, so an identity field cannot close the header or
// forge a second envelope (dev-lead review of pi-fabric#102).
const escapeXmlAttribute = (value: string): string =>
  escapeXmlText(value).replaceAll('"', "&quot;").replaceAll("'", "&apos;");

/**
 * The sender as Main shows it: a missing or empty name becomes the id. A sender without an id
 * or kind is refused (undefined). A nameless sender held for a busy Main made every hand-over
 * throw and blocked the queue for 7 h (smarty-dev#1826).
 */
const senderIdentity = (from: unknown): MeshIdentity | undefined => {
  const value = from as Partial<MeshIdentity> | null | undefined;
  if (typeof value?.id !== "string" || !value.id.trim() || typeof value.kind !== "string" || !value.kind.trim()) return undefined;
  const name = typeof value.name === "string" && value.name.trim() ? value.name : value.id;
  return { ...structuredClone(value), name } as MeshIdentity;
};

/** Maximum age for entering or joining a compaction hold, not a timeout on Pi's summary. */
export const COMPACTION_HOLD_CAP_MS = 120_000;

/** Admission and batch bounds for followUps Fabric holds for a busy Main. */
export const FOLLOW_UP_LIMITS = {
  senderItems: 50,
  senderBytes: 256 * 1024,
  totalItems: 200,
  totalBytes: 1024 * 1024,
  /** Undeleted source ids travel with their carrier; never truncate them to admit a replacement. */
  ancestryIds: 1024,
  /**
   * ponytail: a soft target for the raw text of one delivered message. A single item larger
   * than this still goes alone (the per-sender byte quota bounds it); headers and escaping add
   * to the rendered size.
   */
  batchBytes: 64 * 1024,
  /**
   * At most this many held followUps go in one flushed or released message, so a backlog (one held
   * through a long provider backoff, fs-r5-fuloss) reaches a busy Main over several tool boundaries.
   */
  batchItems: 20,
} as const;

const serializableData = (value: unknown): unknown => {
  try {
    const serialized = JSON.stringify(value);
    return serialized === undefined ? undefined : JSON.parse(serialized) as unknown;
  } catch {
    return { fabricUnserializable: true };
  }
};

const mainWakeCause = (
  sender: MeshIdentity, source: FabricMainAgentDeliveryRequest["source"], delivery: FabricMainAgentDelivery,
  topic?: string, key?: string,
): FabricWakeCause => fabricWakeCause(sender,
  source === "fabric-host" ? "host-event" : source === "actor-output" ? "actor" :
    delivery === "steer" ? "steer" : "followUp", topic, key);

/** Resident alarms historically used actor labels. Their durable receipt alone proves no authorship. */
const mainSenderClaimAllowed = (sender: MeshIdentity, deliveryId: unknown, source: unknown): boolean =>
  source !== "fabric-host" && !(sender.kind === "actor" && typeof deliveryId === "string" &&
    deliveryId.startsWith("resident:") && source !== "actor-output");

export interface HeldAgentMessage {
  outcomeSend?: DeliverySend;
  /** Per-handoff evidence, never inferred from Main's later state at confirmation. */
  deliveryReason?: "operator-halt";
  supersededSends?: DeliverySend[];
  id: string;
  from: MeshIdentity;
  /** Resident producer evidence, retained even on hosts without Pi provenance support. */
  source?: FabricMainAgentDeliveryRequest["source"];
  /** Original verified admission, journalled before acknowledgement; never a Pi receipt stamp. */
  provenance?: FabricTurnProvenance | undefined;
  wakeCause?: FabricWakeCause;
  wakeCauses?: FabricWakeCause[];
  /** Receiving-envelope route snapshots, never rehydrated from serialized wake causes. */
  admissionTopic?: string;
  admissionKey?: string;
  /** Host-hydrated origin event identity and receipts; journaled with the native carrier for replay. */
  inboxEventId?: string;
  inboxTopic?: string;
  inboxKey?: string;
  inboxReceipts?: string[];
  /** A multi-source or differently classified producer has no reconstructable single envelope. */
  unattributedOnReplay?: true;
  message: string;
  /** Original arrival time, which keeps the queue position and the flush wait. */
  sentAt: number;
  /**
   * A replacement's chain: the first id, and its place in the chain. Only a held item is
   * replaced, so a handed or delivered member is its chain's last; the others never go.
   */
  chain?: string;
  generation?: number;
  data?: unknown;
  /** The sender's stable delivery id (FabricMainAgentDeliveryRequest.deliveryId). */
  deliveryId?: string;
  /** Replaced delivery ids: retained with the live carrier even after consumed-id eviction. */
  supersedes?: string[];
  /** Handed to Pi's queue; it may still be there after a reload. Unset while Fabric holds it. */
  handed?: true;
  /** A cold-start hold survives reload: an empty live queue cannot disprove a past dispatch. */
  restartHold?: true;
  /**
   * A direct (never held) delivery's own policy, as the request gave it. A replay sends it alone
   * with this policy: recovery never turns a passive message into a triggering one (security
   * round 3 S2 on pi-fabric#160). Unset for held followUps, which Fabric releases.
   */
  deliverAs?: FabricMainAgentDelivery;
  triggerTurn?: boolean;
}

/** The ids of the agent messages in a list of messages (Pi's pending queue at a boundary). */
const agentMessageIds = (messages: readonly unknown[] | undefined): Set<string> => {
  const ids = new Set<string>();
  for (const message of messages ?? []) {
    const value = message as { customType?: string; details?: { id?: unknown; items?: unknown } };
    if (value?.customType !== "pi-fabric-agent-message") continue;
    if (typeof value.details?.id === "string") ids.add(value.details.id);
    if (Array.isArray(value.details?.items)) {
      for (const item of value.details.items as Array<{ id?: unknown }>) if (typeof item?.id === "string") ids.add(item.id);
    }
  }
  return ids;
};

type BoundaryEvent = { context?: { pendingMessages?: readonly unknown[] } };

/** One item's envelope as Main reads it. Throws on an item it cannot render. */
const agentMessageBlock = (item: HeldAgentMessage, delivery: FabricMainAgentDelivery): string => [
  `<fabric-agent-message from_name="${escapeXmlAttribute(item.from.name)}" from_id="${escapeXmlAttribute(item.from.id)}" from_kind="${escapeXmlAttribute(item.from.kind)}" delivery="${escapeXmlAttribute(delivery)}" sent_at="${escapeXmlAttribute(new Date(item.sentAt).toISOString())}">`,
  escapeXmlText(item.message),
  item.data === undefined ? undefined : `<data>${escapeXmlText(JSON.stringify(item.data))}</data>`,
  "</fabric-agent-message>",
].filter((line): line is string => Boolean(line)).join("\n");

/** Preserve explicit data; otherwise carry the admitted event's work claim at native handoff. */
const nativeItemData = (item: HeldAgentMessage): unknown =>
  item.data === undefined && item.inboxKey !== undefined
    ? { key: item.inboxKey, topic: item.inboxTopic } : item.data;

const itemBytes = (item: HeldAgentMessage): number => {
  const data = nativeItemData(item);
  // deliveryReason is fixed host-owned bookkeeping, not caller payload. Held-item
  // count quotas bound it even when a later halt adds the marker after admission.
  return Buffer.byteLength(item.message) + (data === undefined ? 0 : Buffer.byteLength(JSON.stringify(data))) +
    // The retained key and native data are separate serialized representations: charge both.
    (item.inboxKey === undefined ? 0 : Buffer.byteLength(JSON.stringify(item.inboxKey))) +
    (item.deliveryId === undefined ? 0 : Buffer.byteLength(JSON.stringify(item.deliveryId))) +
    (item.supersedes === undefined ? 0 : Buffer.byteLength(JSON.stringify(item.supersedes))) +
    (item.inboxReceipts === undefined ? 0 : Buffer.byteLength(JSON.stringify(item.inboxReceipts)));
};

type SessionEntryLike = { id?: unknown; parentId?: unknown; type?: string; customType?: string; details?: { id?: unknown; items?: unknown } };

/** How many consumed delivery ids Main remembers beside its journal, newest last. */
const CONSUMED_DELIVERIES_MAX = 2000;
const deliveryKey = (deliveryId: string): string => `delivery:${deliveryId}`;

type PersistedProviderState = {
  unclassifiedFailures: number;
  unclassifiedSince?: number;
  unclassifiedAlarmed?: boolean;
  runUnclassified?: boolean;
  dead?: ProviderDeadState;
};

const PROVIDER_TYPES = new Set([
  "invalid_request_error", "authentication_error", "permission_error", "not_found_error",
  "request_too_large", "invalid_api_key", "model_not_found", "rate_limit_error", "overloaded_error",
  "api_error", "timeout_error", "rate_limit_exceeded",
]);
const providerToken = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0 && value.length <= 200 && /^[A-Za-z0-9_.: -]+$/.test(value);

/** Read only the allowlisted provider episode fields written by this controller. */
const persistedProviderDead = (value: unknown): ProviderDeadState | undefined => {
  if (!value || typeof value !== "object" || Array.isArray(value)) return undefined;
  const dead = value as Partial<ProviderDeadState>;
  if (dead.kind !== "unclassified" && dead.kind !== "non-retryable") return undefined;
  if (!providerToken(dead.error) || typeof dead.since !== "number" || !Number.isSafeInteger(dead.since) || dead.since < 0 ||
      !["recovering", "compacting", "probation", "alarmed"].includes(dead.phase ?? "") ||
      typeof dead.alarmed !== "boolean") return undefined;
  if (dead.kind === "unclassified" && dead.error !== "unclassified") return undefined;
  if (dead.kind === "non-retryable" && dead.type !== undefined && !PROVIDER_TYPES.has(dead.type)) return undefined;
  if (dead.code !== undefined && dead.code !== "compaction_affinity_missing") return undefined;
  if (dead.status !== undefined && (!Number.isSafeInteger(dead.status) || dead.status < 400 || dead.status > 599)) return undefined;
  if (dead.failures !== undefined && (!Number.isSafeInteger(dead.failures) || dead.failures < 1 || dead.failures > MAX_PERSISTED_UNCLASSIFIED_FAILURES)) return undefined;
  if (dead.deadlineAt !== undefined && (!Number.isSafeInteger(dead.deadlineAt) || dead.deadlineAt < 0)) return undefined;
  if (dead.attemptStarted !== undefined && typeof dead.attemptStarted !== "boolean") return undefined;
  if (dead.probeNotBefore !== undefined && (!Number.isSafeInteger(dead.probeNotBefore) || dead.probeNotBefore < 0)) return undefined;
  if (dead.probeUnanswered !== undefined && typeof dead.probeUnanswered !== "boolean") return undefined;
  const head = [dead.status === undefined ? undefined : String(dead.status), dead.type].filter(Boolean).join(" ");
  const expected = head && dead.code ? `${head}: ${dead.code}` : head || dead.code || "unclassified";
  if (dead.error !== expected) return undefined;
  return {
    kind: dead.kind, error: dead.error, ...(dead.status === undefined ? {} : { status: dead.status }),
    ...(dead.type === undefined ? {} : { type: dead.type }), ...(dead.code === undefined ? {} : { code: dead.code }),
    ...(dead.failures === undefined ? {} : { failures: dead.failures }), since: dead.since,
    ...(dead.deadlineAt === undefined ? {} : { deadlineAt: dead.deadlineAt }),
    ...(dead.attemptStarted === undefined ? {} : { attemptStarted: dead.attemptStarted }),
    ...(dead.probeNotBefore === undefined ? {} : { probeNotBefore: dead.probeNotBefore }),
    ...(dead.probeUnanswered === undefined ? {} : { probeUnanswered: dead.probeUnanswered }), phase: dead.phase!, alarmed: dead.alarmed,
  };
};

const persistedProviderState = (value: unknown): PersistedProviderState | undefined => {
  if (!value || typeof value !== "object" || Array.isArray(value)) return undefined;
  const state = value as Partial<PersistedProviderState>;
  if (typeof state.unclassifiedFailures !== "number" || !Number.isSafeInteger(state.unclassifiedFailures) || state.unclassifiedFailures < 0 ||
      state.unclassifiedFailures > MAX_PERSISTED_UNCLASSIFIED_FAILURES ||
      (state.unclassifiedSince !== undefined && (!Number.isSafeInteger(state.unclassifiedSince) || state.unclassifiedSince < 0)) ||
      (state.unclassifiedAlarmed !== undefined && typeof state.unclassifiedAlarmed !== "boolean") ||
      (state.runUnclassified !== undefined && typeof state.runUnclassified !== "boolean")) return undefined;
  const dead = state.dead === undefined ? undefined : persistedProviderDead(state.dead);
  if (state.dead !== undefined && !dead) return undefined;
  return { unclassifiedFailures: state.unclassifiedFailures,
    ...(state.unclassifiedSince === undefined ? {} : { unclassifiedSince: state.unclassifiedSince }),
    ...(state.unclassifiedAlarmed === undefined ? {} : { unclassifiedAlarmed: state.unclassifiedAlarmed }),
    ...(state.runUnclassified === undefined ? {} : { runUnclassified: state.runUnclassified }),
    ...(dead === undefined ? {} : { dead }) };
};

// Owner authority must outlive a controller AND a reloaded module generation when storage
// rejects its write. Keep only uncommitted stops, scoped to the absolute index path; a
// confirmed durable write removes them. This is a live-reload handoff, not a disk receipt.
const PENDING_HALTS = Symbol.for("pi-fabric.main.pending-halts.v1");
const pendingHalts = (): Map<string, { warned: boolean }> =>
  ((globalThis as Record<symbol, unknown>)[PENDING_HALTS] ??= new Map<string, { warned: boolean }>()) as Map<string, { warned: boolean }>;

/** Add the followUp ids a persisted agent-message entry carries. */
const addDelivered = (ids: Set<string>, entry: SessionEntryLike | undefined): void => {
  if (entry?.type !== "custom_message" || entry.customType !== "pi-fabric-agent-message") return;
  // A delivered replacement's chain counts as delivered too: its earlier members never go.
  for (const item of [entry.details, ...(Array.isArray(entry.details?.items) ? entry.details.items : [])] as Array<{ id?: unknown; chain?: unknown; deliveryId?: unknown; supersedes?: unknown } | undefined>) {
    if (typeof item?.id === "string") ids.add(item.id);
    if (typeof item?.chain === "string") ids.add(item.chain);
    if (typeof item?.deliveryId === "string") ids.add(deliveryKey(item.deliveryId));
    if (Array.isArray(item?.supersedes)) {
      for (const id of item.supersedes) if (typeof id === "string") ids.add(deliveryKey(id));
    }
  }
};

export class MainAgentController implements FabricMainAgentTarget {
  readonly startedAt = Date.now();
  readonly #held: HeldAgentMessage[] = [];
  readonly #replayed = new Set<string>();
  // Direct handoffs and sent followUps awaiting a session receipt. A nextTurn
  // assigned to the user-start hook stays unhanded on disk until that hook runs.
  readonly #sent: HeldAgentMessage[] = [];
  #userTurnBound = false;
  // A live reload can inherit Pi's volatile queue. Only a boundary shows that queue;
  // a cold startup instead checks the previous process's persistent receipts.
  readonly #unverified: HeldAgentMessage[] = [];
  // Every followUp id the session holds, on every branch, flushed or not: indexed from Pi's
  // append-only entry list, never from the active branch (dev-lead on pi-fabric#102).
  // ponytail: memory is O(unique ids + one id per entry scanned once), about 74 MiB at 1M ids;
  // the list is Pi's own, already in memory, so nothing is re-read from disk.
  #delivered = new Set<string>();
  // What #delivered indexes: the in-memory entry list ("") or a session file path. #scanned counts
  // entries of the former, bytes of the latter.
  #source: string | undefined;
  #scanned: number | undefined;
  #sessionFileIdentity: string | undefined;
  #journal: string | undefined;
  #inboxFence: { owns(id: string): boolean; active(): boolean } | undefined;
  #readNativeCustody: NativeRecoveryCustodyReader | undefined;
  #nativeSessionRef: NativeRecoverySessionRef | undefined;
  #nativeJournalUnknown = false;
  // Delivery ids whose message the session holds, or that will never go (replaced, dropped):
  // persisted beside the journal, bounded, oldest first. This index also retains the owner halt
  // after the message journal is empty. With the journal's own items they make
  // deliverAgent idempotent by deliveryId across restarts and release reloads.
  #consumed = new Set<string>();
  #consumedDirty = false;
  readonly #unsubscribe: Array<() => void> = [];
  #context: ExtensionContext | undefined;
  readonly #tools = new Set<string>();
  // Only live admission may abort. Journal replay is an ordinary steer, never another abort.
  readonly #interrupts = new Set<string>();
  #interruptUsedThisTurn = false;
  #interruptResume = false;
  readonly #lastInterrupt = new Map<string, number>();
  #flushMs = 0;
  #flushAll = false;
  #stallS = 600;
  #suspended = false;
  // Owner stop, unlike a run's signal: survives reload and lifts only on user input.
  #halted = false;
  #peerSteerInFlight = false;
  // Provider failures hold peer wakes temporarily; only owner stops suppress them indefinitely.
  #providerFailed = false;
  #providerFailures = 0;
  #providerRetryAt = 0;
  #providerRateLimited = false;
  #providerConnectionHold = false;
  // One early peer wake per failure streak, not one retry per arrived message.
  #providerPeerWakeUsed = false;
  // Deduplicate the two settlement notifications. A failed turn previews the backoff
  // without advancing it while Pi can still retry in the same run.
  #providerFailureRecorded = false;
  #providerTurnFailed = false;
  #providerWake: ReturnType<typeof setTimeout> | undefined;
  #providerReleaseUntil: number | undefined;
  // Never place a second native continuation beyond a retry whose outcome is still unknown.
  // preparing: Pi took an alarmed probe at idle and went busy for it, so a return to idle without
  // agent_start is a rejection before the run started (#watchProbeAdmission), not a deferred send.
  #providerAttempt: { phase: "starting"; items: readonly HeldAgentMessage[]; preparing?: true } | { phase: "running" } | undefined;
  get #providerAttemptInFlight(): boolean { return this.#providerAttempt !== undefined; }
  #probeAdmissionWatch: ReturnType<typeof setInterval> | undefined;
  // smarty-dev#8742: a non-retryable provider error is never backoff. recovering waits for idle,
  // compacting runs ctx.compact once, probation allows one attempt, alarmed holds until owner
  // input or a successful turn. One alarm per incident.
  #providerDead: ProviderDeadState | undefined;
  #providerDeadTimer: ReturnType<typeof setTimeout> | undefined;
  #providerDeadDeadline: ReturnType<typeof setTimeout> | undefined;
  #providerStateDirty = false;
  // smarty-dev#8742: an unclassified failure (no status, body or known token: a network blip, or a
  // dead provider Fabric cannot recognise) is backoff until the third settle in a row; then alarm.
  #unclassifiedFailures = 0;
  #unclassifiedSince: number | undefined;
  #unclassifiedAlarmed = false;
  #runUnclassified = false;
  #runRecoverySuppressed = false;
  // Preserve an unreadable owner index until explicit user input authorizes replacing it.
  #haltIndexUnknown = false;
  #closed = false;
  #reloading = false;
  #switching = false;
  #bindingsLive = false;
  #bindingMutation: Promise<unknown> = Promise.resolve();
  #wake: ReturnType<typeof setInterval> | undefined;
  #preflightWake: ReturnType<typeof setInterval> | undefined;
  #settleWake: ReturnType<typeof setInterval> | undefined;
  #operation: { kind: "compact" | "tree"; signal: AbortSignal | undefined } | undefined;

  constructor(
    readonly pi: ExtensionAPI,
    readonly id: string,
    readonly local: boolean,
    readonly cwd: string,
    readonly sessionId?: string,
    readonly interactive = true,
    readonly onProviderWakeReleased?: (event: { until: string; messageIds: string[] }) => void,
    readonly interruptAuthority: FabricInterruptAuthority = {},
    readonly onProviderDead?: (event: FabricMainProviderDeadEvent) => void,
    readonly meshRoot?: string,
    readonly peerSteerResume = false,
  ) {}

  /** True while a compact.request intent waits for this session's next settle. */
  compactionPending: (() => boolean) | undefined;

  compactionHoldExemptSenders: (() => readonly string[]) | undefined;

  // The FIFO still waits for Pi to finish settling even if compaction has yielded to it.
  #compactionHold = false;
  // Track ids across #held -> #sent and direct, unjournalled sends. A handoff may never
  // confirm (e.g. cancelled preflight). One deadline from the first yield gives even old
  // input a chance without letting a stream of later admissions renew the wait.
  readonly #compactionPriority = new Set<string>();
  #compactionYieldUntil = 0;

  #yieldCompactionTo(items: readonly HeldAgentMessage[], start: boolean): void {
    if (!this.compactionYielded) {
      if (!start) return;
      this.#compactionYieldUntil = performance.now() + COMPACTION_HOLD_CAP_MS;
    }
    for (const item of items) this.#compactionPriority.add(item.id);
  }

  get compactionYielded(): boolean {
    if (!this.#compactionPriority.size) return false;
    if (performance.now() >= this.#compactionYieldUntil) this.#compactionPriority.clear();
    for (const id of this.#compactionPriority) if (this.#delivered.has(id)) this.#compactionPriority.delete(id);
    return this.#compactionPriority.size > 0;
  }

  /**
   * Release compaction-held followUps once Pi has left the settle and is idle. If a run starts
   * first (a deferred peer steer, say), agent_start clears the hold and that run's boundaries
   * hand the whole queue over in order. Only the hold ending, a release or close stop this
   * waiter, so a deferred run that never starts strands nothing.
   */
  #wakeAfterSettle(): void {
    if (this.#settleWake) return;
    this.#settleWake = setInterval(() => {
      const ctx = this.#context;
      if (this.#contextRetired() || !ctx || !this.#compactionHold) { this.#stopSettleWake(); return; }
      if (settling(ctx) || !ctx.isIdle()) return;
      this.#stopSettleWake();
      this.#release(true);
    }, 25);
    this.#settleWake.unref?.();
  }

  #stopSettleWake(): void {
    if (this.#settleWake) clearInterval(this.#settleWake);
    this.#settleWake = undefined;
  }

  /**
   * A requested compaction commits only at agent_settled, and Pi continues the run for every
   * followUp queued at agent_before_settle, so a peer that keeps sending would hold it off for
   * as long as it sends. Keep journalled Fabric followUps here instead, for that one boundary;
   * only ordinary session Main followUps qualify, local or relayed by a bridge. A steer, interrupt,
   * principal, non-session sender, exempt relay or old item ends the hold for the whole FIFO,
   * even on late admission.
   * The age check at each decision cannot cancel a summary already running in Pi.
   */
  #holdForCompaction(): boolean {
    return this.#held.length > 0 && !!this.#journal && this.compactionPending?.() === true &&
      !this.compactionYielded && this.#holdEligible();
  }

  #holdEligible(): boolean {
    const now = Date.now();
    const exempt = this.compactionHoldExemptSenders?.();
    return this.#held.every(item => (item.deliverAs === undefined || item.deliverAs === "followUp") &&
      item.from.kind === "main" && item.from.id.startsWith("session:") && !exempt?.includes(item.from.id) &&
      !item.provenance?.principal && !this.#interrupts.has(item.id) && now - item.sentAt < COMPACTION_HOLD_CAP_MS);
  }

  #recheckCompactionHold(): void {
    // Keep the after-settle wake (see #release). FollowUps admitted while the yielded
    // batches drain join them: the last older receipt can precede agent_before_settle,
    // which would otherwise hold the newcomers for this same compaction again.
    this.#yieldCompactionTo(this.#held, this.#compactionHold && !this.#holdEligible());
  }

  /** This Main's live drain owns non-retryable provider recovery (smarty-dev#8742). */
  ownsProviderRecovery(): boolean {
    return this.local && this.#bindingsLive && this.#context !== undefined && !this.#reloading;
  }

  matches(id: string): boolean {
    const target = id.trim();
    return target === MAIN_AGENT_ALIAS || target === this.id;
  }

  stop(): { id: string; status: "stopped" } {
    if (!this.local || !this.#bindingsLive || !this.#context) {
      throw new Error(`Main agent ${this.id} has no local stop controller`);
    }
    this.halt();
    this.#context.abort();
    return { id: this.id, status: "stopped" };
  }

  info(context?: ExtensionContext): FabricMainAgentInfo {
    const model =
      this.local && context?.model
        ? `${context.model.provider}/${context.model.id}`
        : undefined;
    const thinking = this.local ? this.pi.getThinkingLevel() : undefined;
    return {
      id: this.id,
      name: "Main",
      kind: "main",
      // Minimal host contexts (bootstrap probes, fixtures) may omit isIdle.
      status: this.local ? (typeof context?.isIdle === "function" && context.isIdle() === false ? "running" : "idle") : "remote",
      runner: "pi",
      transport: "host",
      ...(this.local ? { cwd: this.cwd, startedAt: this.startedAt } : {}),
      ...(this.sessionId ? { sessionId: this.sessionId } : {}),
      ...(model ? { model } : {}),
      ...(thinking ? { thinking } : {}),
      updatedAt: Date.now(),
      pendingMessages: this.local && typeof context?.hasPendingMessages === "function" ? context.hasPendingMessages() : false,
      local: this.local,
    };
  }

  async switchModel(
    target: { provider: string; id: string },
    context: ExtensionContext,
  ): Promise<FabricMainModelSwitchResult> {
    if (!this.local) {
      return { ok: false, error: `Main agent ${this.id} is owned by another Fabric process` };
    }
    const key = `${target.provider}/${target.id}`;
    const model = context.modelRegistry.find(target.provider, target.id);
    if (!model) return { ok: false, error: `Model is not available: ${key}` };
    const switched = await this.pi.setModel(model);
    if (!switched) return { ok: false, error: `No authentication configured for model: ${key}` };
    return { ok: true };
  }

  bindingContext(): ExtensionContext | undefined {
    return this.local && this.#bindingsLive ? this.#context : undefined;
  }

  setBinding(
    change: FabricMainAgentBindingChange,
    caller: string,
    context: ExtensionContext,
    beforeCommit: () => void,
  ): Promise<FabricMainAgentBindingResult> {
    // Defense in depth for direct/local callers: native model auth has no
    // cancellation-aware commit boundary. Keep the legacy switchModel separate.
    if (change.operation === "setModel") {
      return Promise.reject(new Error("Main setModel is not supported yet (own or remote); see smarty-dev#4153"));
    }
    const commit = (): FabricMainAgentBindingResult => {
      beforeCommit();
      if (!this.local || !this.#bindingsLive || context.sessionManager.getSessionId() !== this.sessionId) {
        throw new Error(`Main ${this.id} is not live; no binding change was queued`);
      }
      const snapshot = (): { model?: string; thinking?: string } => {
        const { model, thinking } = this.info(context);
        return { ...(model ? { model } : {}), ...(thinking ? { thinking } : {}) };
      };
      const previous = snapshot();
      // Pi's thinking setter synchronously clamps, mutates and journals: no await
      // separates the invocation/liveness fence above from the native commit.
      // Its async event notification happens only after the state is committed.
      // The in-flight inference is unchanged; the next turn uses read-back state.
      this.pi.setThinkingLevel(change.thinking);
      const after = snapshot();
      this.pi.appendEntry("pi-fabric.main-binding-change", {
        action: `agents.${change.operation}`, target: this.id, caller, before: previous, after,
      });
      return { ...this.info(context), caller, previous };
    };
    const mutation = this.#bindingMutation.then(commit);
    this.#bindingMutation = mutation.catch(() => {});
    return mutation;
  }

  supportsProvenance(): boolean { return fabricProvenanceSupported(this.pi); }

  deliverUser(
    message: string, delivery: FabricAgentMessageDelivery,
    from?: MeshIdentity, verification?: "mesh" | "bridge",
  ): FabricAgentMessageResult {
    if (!this.local) throw new Error(`Main agent ${this.id} is owned by another Fabric process`);
    // D3 seat drain (smarty-dev#15310): dashboard/composer input is refused too, before Pi sees it.
    assertMainInboxOpen(this.id, { path: "dashboard.composer", text: message });
    this.#assertNativeAdmission();
    const text = message.trim();
    if (!text) throw new Error("Main agent message must not be empty");
    const messageId = randomUUID();
    const options = { deliverAs: delivery };
    // An unknown caller cannot claim this Main's identity. Pi records the unclaimed turn as terminal.
    // The dashboard composer is human input (no Fabric sender). Keep it user.
    if (from) sendFabricUserMessage(this.pi, text, from, delivery, options, verification);
    else this.pi.sendUserMessage(text, options);
    return { queued: true, messageId, routed: "main" };
  }

  /** No more Pi handoffs once reload starts; an already-admitted control command journals only. */
  prepareReload(): void {
    this.#bindingsLive = false;
    this.#reloading = true;
    this.#stopProbeAdmissionWatch();
    this.#stopWake();
    this.#stopProviderDeadDeadline();
  }

  /** Escape can halt an idle Main without producing an aborted run event. */
  halt(): void {
    this.#interrupts.clear();
    if (this.#runUnclassified) { this.#runUnclassified = false; this.#providerStateDirty = true; }
    this.#halted = true;
    this.#peerSteerInFlight = false;
    this.#providerReleaseUntil = undefined;
    this.#stopProviderDeadDeadline();
    // An operator halt ends the alarmed hold's continuation of an unanswered probe; owner input resumes.
    if (this.#providerDead?.probeUnanswered) { delete this.#providerDead.probeUnanswered; this.#providerStateDirty = true; }
    this.#consumedDirty = true;
    const index = this.#consumedPath();
    if (index && !pendingHalts().has(index)) pendingHalts().set(index, { warned: false });
    this.#stopWake();
    this.#trySave();
  }

  deliverAgent(request: FabricMainAgentDeliveryRequest): FabricAgentMessageResult {
    return this.#deliverAgent(this.id, request);
  }

  /** Host-only adapter after the router's original-recipient authorization. This grants no
   * new sender authority: only a fresh native committed chain may change the delivery owner. */
  deliverNativeRecoveryAgent(originalTargetId: string, request: FabricMainAgentDeliveryRequest): FabricAgentMessageResult {
    const view = this.#nativeView();
    if (view.status === "hold") throw new Error(view.reason);
    if (view.status !== "validated" || originalTargetId === this.id) throw new Error("No committed native Main recipient chain");
    const start = view.transfers.findIndex(transfer => `session:${transfer.source.sessionId}` === originalTargetId);
    if (start < 0 || view.transfers.slice(start).some(transfer => transfer.phase !== "received") ||
      `session:${view.transfers.at(-1)!.target.sessionId}` !== this.id) {
      throw new Error("Native Main recipient chain is unrelated, PREPARED, or the current source is sealed");
    }
    return this.#deliverAgent(originalTargetId, request);
  }

  #deliverAgent(recipientId: string, request: FabricMainAgentDeliveryRequest): FabricAgentMessageResult {
    assertSteerPriority(request.priority, request.delivery);
    if (request.priority && request.triggerTurn === false) throw new Error("interrupt priority requires a triggering steer");
    if (!this.local) throw new Error(`Main agent ${this.id} is owned by another Fabric process`);
    if (this.#inboxFence && !this.#inboxFence.active()) throw new Error("Main root rotated; address its successor");
    const message = request.message.trim();
    if (!message) throw new Error("Main agent message must not be empty");
    const sender = senderIdentity(request.from);
    if (!sender) throw new Error("Main agent message needs a sender with a string id and kind");
    if (request.priority === "interrupt") {
      const verified = request.verification === "mesh" || request.verification === "bridge";
      const session = (id: string): string => id.startsWith("session:") ? id.slice(8) : id;
      const ownRoot = sender.kind === "main" && session(sender.id) === session(recipientId);
      if (!verified || !(ownRoot || this.interruptAuthority.isSupervisor?.(sender, recipientId) === true)) {
        throw new FabricInterruptNotAuthorizedError(sender.id, recipientId);
      }
    }
    const deliveryId = typeof request.deliveryId === "string" && request.deliveryId ? request.deliveryId : undefined;
    if (deliveryId !== undefined) {
      // A durable id needs the journal: without one (closed at shutdown or reload, or never
      // opened) the sender keeps its record for a later drain (Astra round 3 finding 2, pi-fabric#160).
      if (!this.#journal) throw new Error("Main has no follow-up journal open; retry the durable delivery later");
      const admitted = this.#admitted(deliveryId);
      if (admitted) return { queued: true, messageId: admitted, routed: "main", duplicate: true, triggered: false };
    }
    // D3 seat drain (smarty-dev#15310): refuse a NEW delivery before any admission, journal write,
    // reload journaling, peer-steer wake or Pi handoff. A duplicate of an admitted delivery still gets
    // its truthful receipt above. probeAdmission() dry-runs this same function.
    this.#admissionGates({
      path: deliveryId?.startsWith("resident:") ? "resident-host.delivery" : deliveryId?.startsWith("agent-completion:") ? "completion.journal" : "fabric-inbox",
      from: request.from, deliveryId, eventId: request.inboxEventId, text: request.message,
    });
    if (request.priority === "interrupt") {
      const now = performance.now();
      for (const [id, at] of this.#lastInterrupt) if (now - at >= 60_000) this.#lastInterrupt.delete(id);
      if (this.#lastInterrupt.has(sender.id)) throw new FabricInterruptRateLimitedError(sender.id, this.id);
    }
    const admittedCauses = admittedFabricWakeCauses(request);
    const admissionTopic = request.admissionTopic ?? (admittedCauses?.length === 1 ? admittedCauses[0]!.topic : undefined);
    const admissionKey = admittedCauses?.length === 1 ? admittedCauses[0]!.key : deliveryId;
    const derivedWake = mainWakeCause(sender, request.source, request.delivery, admissionTopic, admissionKey);
    // Some live producers admit several envelopes, or a writer distinct from the
    // routed sender. Their authenticated fields are not retained by this journal;
    // never reconstruct those origins from the serialized diagnostic on restart.
    const unattributedOnReplay = admittedCauses && (admittedCauses.length > 1 || admittedCauses.some(cause =>
      cause.cause !== derivedWake.cause || cause.from.id !== derivedWake.from.id ||
      cause.from.name !== derivedWake.from.name || cause.from.kind !== derivedWake.from.kind));
    const item: HeldAgentMessage = {
      id: randomUUID(),
      ...(request.outcomeSend ? { outcomeSend: request.outcomeSend } : {}),
      from: sender,
      ...(admittedCauses?.length ? { wakeCause: admittedCauses[0]!,
        ...(admittedCauses.length > 1 ? { wakeCauses: admittedCauses } : {}),
      } : { wakeCause: derivedWake }),
      ...(unattributedOnReplay ? { unattributedOnReplay: true } : {}),
      ...(admissionTopic ? { admissionTopic } : {}),
      ...(admissionKey ? { admissionKey } : {}),
      ...(typeof request.inboxEventId === "string" ? { inboxEventId: request.inboxEventId } : {}),
      ...(typeof request.inboxTopic === "string" ? { inboxTopic: request.inboxTopic } : {}),
      ...(typeof request.inboxKey === "string" ? { inboxKey: request.inboxKey } : {}),
      ...(Array.isArray(request.inboxReceipts) && request.inboxReceipts.every((id) => typeof id === "string")
        ? { inboxReceipts: [...request.inboxReceipts] } : {}),
      ...((request.verification === "mesh" || request.verification === "bridge") &&
        mainSenderClaimAllowed(sender, deliveryId, request.source) ? {
        provenance: fabricTurnProvenance(sender, request.delivery === "nextTurn" ? "actor" : request.delivery, request.verification, request.principal),
      } : {}),
      ...(request.source === "actor-output" || request.source === "fabric-host" ? { source: request.source } : {}),
      message,
      sentAt: Date.now(),
      ...(request.data === undefined ? {} : { data: serializableData(request.data) }),
      ...(deliveryId === undefined ? {} : { deliveryId }),
    };
    // Retry required owner authority at the next delivery, even without a durable delivery id.
    this.#retryPendingHalt();
    // Dispose can invalidate the context before any wake timer notices. Journal only, as during reload.
    if (!this.#reloading && !this.#contextRetired()) this.#checkProviderAdmission();
    // Only a launch-bound project/org Main's new peer control envelope gets one run; halt stays latched.
    // Replays return above; producer/backlog delivery and sender diagnostics grant no wake.
    const peerSteerWake = this.#halted && this.peerSteerResume && !this.#peerSteerInFlight && request.delivery === "steer" && request.triggerTurn !== false &&
      (request.verification === "mesh" || request.verification === "bridge") && sender.kind === "main" && sender.id !== this.id &&
      request.source === undefined && request.admissionTopic === undefined && !request.priority &&
      admittedCauses?.length === 1 && admittedCauses[0]!.cause === "steer" &&
      admittedCauses[0]!.topic === "fabric.control.command" &&
      admittedCauses[0]!.from.id === sender.id && admittedCauses[0]!.from.kind === "main" &&
      !this.#reloading && this.#bindingsLive && this.#context !== undefined &&
      this.#context.isIdle() && (this.#context as { isSettling?: () => boolean }).isSettling?.() === false &&
      !this.#context.signal?.aborted && !promptPending(this.#context) && !this.#haltIndexUnknown &&
      !this.#providerHeld() && !this.#providerAttemptInFlight;
    if (peerSteerWake) this.#peerSteerInFlight = true;
    const restorePeerWakeOnFailure = (): void => { if (peerSteerWake) this.halt(); };
    const triggerTurn = (request.triggerTurn ?? true) && (peerSteerWake || !this.#halted);
    const operatorHalted = this.#halted && !peerSteerWake;
    if (operatorHalted) item.deliveryReason = "operator-halt";
    if (this.#reloading) {
      if (!this.#journal) throw new Error("Main has no follow-up journal open; retry after reload");
      item.deliverAs = request.delivery;
      item.triggerTurn = triggerTurn;
      this.#admit(item);
      this.#held.push(item);
      try { this.#save(deliveryId !== undefined ? { commandId: deliveryId, messageId: item.id } : undefined); } catch (error) { this.#held.pop(); throw error; }
      this.#recheckCompactionHold();
      return { queued: true, messageId: item.id, routed: "main", triggered: false, ...this.queueDepth(item.from.id) };
    }
    // A due probe takes the oldest held work first: a new delivery queues behind it.
    const providerHeld = triggerTurn && request.delivery !== "nextTurn" &&
      !this.#context?.signal?.aborted && (this.#providerHeld() || this.#providerAttemptInFlight ||
        (this.#providerDead?.phase === "alarmed" && this.#hasHeldWake()) ||
        (this.#providerFailed && this.#context && (promptPending(this.#context) || !this.#context.isIdle())));
    if (providerHeld && request.delivery === "steer") {
      item.deliverAs = request.delivery;
      item.triggerTurn = true;
    }
    if (request.priority === "interrupt" && triggerTurn && this.#context &&
      (this.#interrupts.size > 0 || (!this.#interruptUsedThisTurn && !this.#context.signal?.aborted && !this.#context.isIdle() && this.#tools.size > 0))) {
      if (typeof this.#context.abort !== "function") throw new Error("Main host has no tool abort hook");
      item.deliverAs = "steer";
      item.triggerTurn = true;
      this.#admit(item);
      const index = this.#interrupts.size;
      this.#held.splice(index, 0, item);
      try { this.#save(deliveryId !== undefined ? { commandId: deliveryId, messageId: item.id } : undefined); } catch (error) { this.#held.splice(index, 1); throw error; }
      const abort = !this.#interruptUsedThisTurn;
      this.#interrupts.add(item.id);
      this.#recheckCompactionHold();
      // Same native cancellation path as Escape. Do not queue into Pi's aborted run:
      // agent_settled hands this message over only after all tool results are persisted.
      if (abort) {
        this.#interruptUsedThisTurn = true;
        this.#interruptResume = true;
        this.#lastInterrupt.set(sender.id, performance.now());
        this.#context.abort();
      }
      return { queued: true, messageId: item.id, routed: "main", triggered: false,
        reason: abort ? "interrupt pending settlement" : "interrupt already used this turn; ordinary steer" };
    }
    let triggered: boolean | undefined = false;
    let expedited = false;
    // Pi releases its own followUp queue only when Main has no more work, so a Main that
    // chains turns reads it an hour late (smarty-dev#1495). Fabric holds a triggering
    // followUp for a busy Main instead: turn_end flushes the due ones as one steer, and
    // agent_settled releases the rest as a followUp. A non-triggering one never waited.
    const held = providerHeld || (request.delivery === "followUp" && triggerTurn && this.#drainActive());
    if (held) {
      // Keep every original in arrival order; coalesceKey is ordinary payload data.
      this.#admit(item);
      this.#held.push(item);
      try {
        this.#save(deliveryId !== undefined ? { commandId: deliveryId, messageId: item.id } : undefined); // journalled before it is acknowledged
      } catch (error) {
        this.#held.pop();
        throw new Error(`Main could not record the followUp: ${error instanceof Error ? error.message : String(error)}`);
      }
      this.#recheckCompactionHold();
      if (providerHeld) {
        this.#scheduleProviderWake();
        // Only a newly admitted, actionable delivery may advance a settled connection hold.
        // Owner stops, native retries, compaction/preflight and protected provider limits keep their gates.
        const ctx = this.#context;
        if (request.source !== "fabric-host" && this.#providerConnectionHold && this.#providerBackoffActive() &&
          !this.#halted && !this.#providerRateLimited && !this.#providerDead && !this.#providerPeerWakeUsed &&
          !this.#providerAttemptInFlight && this.#providerFailureRecorded && !this.#providerTurnFailed &&
          !this.#suspended && !this.#operation && ctx && extensionContextLive(ctx) && !ctx.signal?.aborted && ctx.isIdle() && !promptPending(ctx) &&
          (ctx as { isSettling?: () => boolean }).isSettling?.() !== true) {
          this.#providerPeerWakeUsed = true;
          this.#providerRetryAt = 0;
          expedited = true;
          this.#release(true);
          triggered = this.#sent.includes(item);
        }
        this.#armProviderDeadTimer();                   // a new delivery is an edge too; no-op unless pending
      } else if (this.#context && promptPending(this.#context)) this.#wakeAfterPreflight();
      else if (this.#context?.isIdle()) {
        const canTrigger = !this.#halted && !this.#providerHeld() && !this.#context?.signal?.aborted;
        this.#release(true);
        triggered = canTrigger && this.#sent.includes(item);
      }

    } else if (deliveryId !== undefined || this.#journal) {
      // A sent message may wait in Pi's volatile queue (prompt preflight, a settle): it stays in
      // the journal until the session holds it, and a restart replays it (#confirm, #replay).
      item.deliverAs = request.delivery;
      item.triggerTurn = triggerTurn;
      if (!this.#deferToUser(item)) item.handed = true;
      this.#sent.push(item);
      try {
        this.#save(deliveryId !== undefined ? { commandId: deliveryId, messageId: item.id } : undefined);
      } catch (error) {
        this.#sent.pop();
        restorePeerWakeOnFailure();
        throw new Error(`Main could not record the message: ${error instanceof Error ? error.message : String(error)}`);
      }
      try {
        if (item.handed) triggered = this.#send([item], request.delivery, triggerTurn, false, peerSteerWake);
      } catch (error) {
        this.#sent.splice(this.#sent.indexOf(item), 1);
        this.#trySave();
        restorePeerWakeOnFailure();
        throw error;
      }
    } else {
      try { triggered = this.#send([item], request.delivery, triggerTurn, false, peerSteerWake); }
      catch (error) { restorePeerWakeOnFailure(); throw error; }
    }
    return {
      queued: true, messageId: item.id, routed: "main",
      ...(triggered === undefined ? {} : { triggered }),
      ...(operatorHalted ? { halted: true as const, reason: "operator-halt" } :
        providerHeld && (!expedited || !triggered) ? { reason: this.#providerHoldReason() } : {}),
      // Only a followUp that waits in the held queue can be stalled; a non-triggering one went
      // straight to Pi (#123 review F1).
      ...(held ? this.#depthReport(item.from.id) : this.queueDepth(item.from.id)),
    };
  }

  /** Presence maintenance confirms only the existing durable native receipt path. */
  confirmInbox(): void { this.#confirm(); }

  /**
   * D3 seat drain (smarty-dev#15310), read-only: what this controller holds in memory. held: not
   * yet released by the drain; handed: assigned to the user hook, handed to Pi, or replayed
   * but not yet confirmed in the session. The journal
   * file is the durable record; the seam counts that file, and this is private evidence beside it.
   */
  drainSnapshot(): { held: number; handed: number; heldIds: string[]; handedIds: string[]; journalOpen: boolean; halted: boolean; reloading: boolean } {
    const handed = [...this.#sent, ...this.#unverified];
    return { held: this.#held.length, handed: handed.length, heldIds: this.#held.map(item => item.id), handedIds: handed.map(item => item.id),
      journalOpen: this.#journal !== undefined, halted: this.#halted, reloading: this.#reloading };
  }

  /** The gates a NEW delivery must pass (deliverAgent calls exactly this; the dry run passes no admission). */
  #admissionGates(admission?: MainDrainAdmission): void {
    if (!this.local) throw new Error(`Main agent ${this.id} is owned by another Fabric process`);
    if (this.#inboxFence && !this.#inboxFence.active()) throw new Error("Main root rotated; address its successor");
    assertMainInboxOpen(this.id, admission);
    this.#assertNativeAdmission();
  }

  /** D3 seat drain dry run (smarty-dev#15310): would a NEW delivery pass the gates now? No journal write, no message. */
  probeAdmission(): boolean {
    try { this.#admissionGates(); return true; } catch { return false; }
  }

  /** Admit a claimed rotation carrier with its ORIGINAL native message id. The existing
   * delivery-id index and journal-before-Pi barrier make a crash/retry idempotent. */
  receiveInboxItem(original: HeldAgentMessage): void {
    if (!this.#journal || !this.local) throw new Error("Main inbox is not open");
    if (this.#inboxFence && (!this.#inboxFence.active() || !this.#inboxFence.owns(original.id))) throw new Error("Main inbox claim belongs elsewhere");
    const native = this.#nativeItem(original);
    if (native.status === "hold" || native.status === "reserved") {
      throw new Error(native.reason ?? "Native recovery PREPARED reserves this carrier; no target admission yet");
    }
    if (original.restartHold || native.status === "received" || native.status === "consumed") {
      // A successor must not turn a restart hold into a fresh delivery either.
      // Native owns release. Import the ORIGINAL outcome/policy/provenance bookkeeping,
      // even if the restored input has no Main journal row yet. Never enqueue it again.
      if (![...this.#held, ...this.#sent, ...this.#unverified].some(item => item.id === original.id)) {
        const retained = structuredClone(original);
        const queue = original.restartHold ? this.#sent : this.#unverified;
        queue.push(retained);
        try { this.#save(); } catch (error) { queue.pop(); throw error; }
      } else this.#save();
      this.#confirm();
      return;
    }
    const deliveryId = original.deliveryId ?? `inbox:${original.id}`;
    if (this.#admitted(deliveryId) || this.#refreshDelivered(true).has(original.id)) return;
    // A draining root claims no new rotation carrier; it stays with its predecessor (smarty-dev#15310).
    assertMainInboxOpen(this.id, { path: "rotation-carrier", from: original.from, deliveryId, text: original.message });
    this.#assertNativeAdmission();
    const { handed: _handed, ...item } = original;
    const retained = { ...item, deliveryId };
    this.#admit(retained);
    this.#held.push(retained);
    try { this.#save(); } catch (error) { this.#held.pop(); throw error; }
    this.#recheckCompactionHold();
    if (this.#context?.isIdle()) this.#release(true);
  }

  /**
   * The followUps Fabric still holds for this Main, and the age of the oldest: the given
   * sender's own, or all of them.
   */
  queueDepth(fromId?: string): FabricFollowUpQueueDepth {
    // ponytail: counts only what Fabric holds. With the drain off, followUps sit in Pi's own
    // queue, which exposes no depth to extensions, and this reports 0.
    const mine = fromId === undefined ? this.#held : this.#held.filter((item) => item.from.id === fromId);
    const oldest = mine[0];
    return {
      pendingFollowUps: mine.length,
      oldestAgeS: oldest ? Math.max(0, Math.floor((Date.now() - oldest.sentAt) / 1000)) : 0,
    };
  }

  /**
   * The sender's queue depth, and `stalled` when Main is idle and its oldest held followUp, from
   * any sender, is past the stall threshold: no boundary will release the queue, which goes oldest
   * first, so every sender's items wait behind that one (smarty-dev#1826: one malformed item held
   * 4 to 8 followUps for 5.5 h, oldest 20520 s, and every sender saw an ack).
   */
  #depthReport(fromId: string): FabricFollowUpQueueDepth & { stalled?: true } {
    const depth = this.queueDepth(fromId);
    // ponytail: only an idle Main counts. A long busy turn legitimately holds items until its next
    // boundary, so their age alone says nothing about a stuck queue.
    const stalled = !this.#providerHeld() && this.#stallS > 0 && this.#context?.isIdle() === true && this.queueDepth().oldestAgeS >= this.#stallS &&
      this.#held.length > 0;
    return stalled ? { ...depth, stalled: true } : depth;
  }

  /** Quotas for each original held item, including legacy ancestry on replayed carriers. */
  #admit(item: HeldAgentMessage): void {
    const limits = FOLLOW_UP_LIMITS;
    const bytes = itemBytes(item);
    const held = this.#held;
    const mine = held.filter((other) => other.from.id === item.from.id);
    const mineBytes = mine.reduce((sum, other) => sum + itemBytes(other), 0);
    const totalBytes = held.reduce((sum, other) => sum + itemBytes(other), 0);
    const full = (what: string) => new Error(
      `Main's followUp queue is full (${what}); Main is busy and reads followUps only at its next tool boundary. ` +
        "Wait, or send a short steer.",
    );
    if ((item.supersedes?.length ?? 0) > limits.ancestryIds) throw full("replacement ancestry limit");
    if (mine.length + 1 > limits.senderItems || mineBytes + bytes > limits.senderBytes) {
      throw full(`${mine.length} of yours, ${mineBytes} bytes; limit ${limits.senderItems} or ${limits.senderBytes} bytes per sender`);
    }
    if (held.length + 1 > limits.totalItems || totalBytes + bytes > limits.totalBytes) {
      throw full(`${held.length} held, ${totalBytes} bytes; limit ${limits.totalItems} or ${limits.totalBytes} bytes in total`);
    }
  }

  /** Never cache native authority: even an unchanged projection owes native barriers again. */
  #nativeView(): NativeRecoveryCustodyResult {
    if (!this.#readNativeCustody) return { status: "none" };
    if (this.#nativeJournalUnknown) return { status: "hold", reason: "Native recovery Main journal is unreadable; preserving original bookkeeping" };
    const manager = this.#context?.sessionManager as {
      getSessionId?(): string; getSessionFile?(): string | undefined; isPersisted?(): boolean;
    } | undefined;
    const sessionId = manager?.getSessionId?.(), sessionFile = manager?.getSessionFile?.();
    const scope = this.#nativeSessionRef;
    if (!scope || manager?.isPersisted?.() === false || sessionId !== scope.sessionId || sessionFile !== scope.sessionFile ||
      sessionId !== this.sessionId || this.id !== `session:${sessionId}`) {
      return { status: "hold", reason: "Native recovery Main session identity/path changed or is unavailable" };
    }
    return readNativeRecoveryCustody(scope, this.#readNativeCustody);
  }

  #nativeItem(item: HeldAgentMessage): NativeRecoveryCarrierCustody {
    return nativeRecoveryCarrierCustody(this.#nativeView(), { carrierId: item.id, chain: item.chain, deliveryId: item.deliveryId });
  }

  #assertNativeAdmission(): void {
    const view = this.#nativeView();
    if (view.status === "hold") throw new Error(view.reason);
    if (view.status === "validated" && (view.transfers.some(transfer => transfer.source.sessionId === this.sessionId) ||
      view.transfers.at(-1)!.phase === "prepared" || view.transfers.some(transfer =>
        transfer.occurrences.some(occurrence => occurrence.state === "ambiguous")))) {
      throw new Error("Native recovery source is sealed, target is still PREPARED, or dispatch outcome is ambiguous");
    }
  }

  /** The message id under which Main already admitted this delivery id, if it did. */
  #admitted(deliveryId: string): string | undefined {
    const native = nativeRecoveryCarrierCustody(this.#nativeView(), { deliveryId });
    if (native.status === "hold" || native.status === "reserved") {
      throw new Error(native.reason ?? "Native recovery PREPARED is not an admission receipt");
    }
    const item = [...this.#unverified, ...this.#sent, ...this.#held].find((item) =>
      item.deliveryId === deliveryId || item.supersedes?.includes(deliveryId));
    if (item) {
      // A replayed rename can be visible even though its post-rename barriers failed.
      // Reading it (or a failed best-effort replay save) is not a durability receipt.
      // Re-establish the complete journal barrier chain before duplicate acceptance
      // lets the resident client delete its source; propagate failure for a later drain.
      this.#save();
      return item.id;
    }
    if (native.status === "received" || native.status === "consumed") return native.messageId ?? deliveryId;
    if (this.#consumed.has(deliveryId)) {
      // The same uncertainty applies to a recovered consumed-ID replacement, even
      // with no payload journal left. Force its own barriers, not just the journal's.
      this.#consumedDirty = true;
      this.#save();
      return deliveryId;
    }
    if (this.#refreshDelivered(true).has(deliveryKey(deliveryId))) return deliveryId;
    return undefined;
  }

  /** Remember that this item's delivery id and its superseded ids are done. */
  #consume(item: HeldAgentMessage): void {
    this.#compactionPriority.delete(item.id);
    this.#replayed.delete(item.id);
    const ids = [...(item.supersedes ?? []), ...(item.deliveryId === undefined ? [] : [item.deliveryId])];
    if (!ids.length) return;
    for (const id of ids) {
      this.#consumed.delete(id);
      this.#consumed.add(id);
    }
    while (this.#consumed.size > CONSUMED_DELIVERIES_MAX) this.#consumed.delete(this.#consumed.values().next().value!);
    this.#consumedDirty = true;
  }

  #consumedPath(): string | undefined {
    return this.#journal ? `${this.#journal}.delivered` : undefined;
  }

  #providerSnapshot(): PersistedProviderState | undefined {
    if (!this.#unclassifiedFailures && this.#unclassifiedSince === undefined && !this.#runUnclassified && !this.#providerDead) return undefined;
    return {
      unclassifiedFailures: Math.min(this.#unclassifiedFailures, MAX_PERSISTED_UNCLASSIFIED_FAILURES),
      ...(this.#unclassifiedSince === undefined ? {} : { unclassifiedSince: this.#unclassifiedSince }),
      ...(this.#unclassifiedAlarmed ? { unclassifiedAlarmed: true } : {}),
      ...(this.#runUnclassified ? { runUnclassified: true } : {}),
      ...(this.#providerDead === undefined ? {} : { dead: { ...this.#providerDead } }),
    };
  }

  #saveIndex(): void {
    const file = this.#consumedPath();
    if (!file || (!this.#consumedDirty && !this.#providerStateDirty) || this.#haltIndexUnknown) return;
    const provider = this.#providerSnapshot();
    writeFileAtomic(file, JSON.stringify({ version: 1, ids: [...this.#consumed], ...(this.#halted ? { halted: true } : {}),
      ...(provider === undefined ? {} : { provider }) }), { durable: true });
    this.#consumedDirty = false;
    this.#providerStateDirty = false;
    pendingHalts().delete(file); // Only the completed durability barriers commit authority.
  }

  /** Write the held and unconfirmed followUps (0600), or remove the journal when none are left. */
  #save(probeAdmission?: { commandId: string; messageId: string }): void {
    if (!this.#journal) return;
    if (this.#nativeJournalUnknown) throw new Error("Cannot overwrite unreadable native recovery Main journal");
    // Before the journal: an item leaves the journal only once its id is recorded as consumed.
    this.#saveIndex();
    const items = [...this.#unverified, ...this.#sent, ...this.#held];
    if (!items.length) { fs.rmSync(this.#journal, { force: true }); return; }
    writeFileAtomic(this.#journal, JSON.stringify({ version: 1, items }), { durable: true });
    if (probeAdmission && hasFabricPathBProbeObserver()) recordFabricPathBProbe({ type: "main-followup-journal-commit",
      atNs: fabricPathBProbeEpochNs(), ...probeAdmission });
  }

  #trySave(indexOnly = false): void {
    try { indexOnly ? this.#saveIndex() : this.#save(); } catch (error) {
      // Delivery bookkeeping can retry on its next change, but an owner stop is required
      // authority. Its dirty handoff stays live until a save succeeds, with one notice.
      const pending = pendingHalts().get(this.#consumedPath()!);
      if (pending && !pending.warned) {
        pending.warned = true;
        const message = `Cannot persist Main halt index ${this.#consumedPath()}; keeping Main halted across reload and retrying at the next opportunity`;
        diagnostics.warn("src/main-agent.ts", `[pi-fabric] ${message}`, error);
        try { if (this.#context?.hasUI) notifyDiagnostic(this.#context, "src/main-agent.ts", message, "warning"); } catch { /* diagnostics must not lift the stop */ }
      }
    }
  }

  #retryPendingHalt(): void {
    if (this.#consumedDirty && pendingHalts().has(this.#consumedPath()!)) this.#trySave(true);
  }

  /**
   * Index the session entries persisted since the last call, whatever branch they are on.
   *
   * With a session file, only what the file holds counts. Older Pi versions can retain failed
   * appends in memory and Pi may defer a new session's first write until conversation starts.
   * Until then getEntries() is no receipt and every item stays journalled (pi-fabric#160).
   * Appends are indexed incrementally; a shorter file, replacement inode or another path starts over.
   *
   * An in-memory session has no durable store at all: its entry list is the only record, so it
   * counts as it did before.
   */
  #refreshDelivered(failClosed = false): Set<string> {
    try {
      const manager = this.#context?.sessionManager as
        { getEntries?: () => readonly unknown[]; getSessionFile?: () => string | undefined; isPersisted?: () => boolean } | undefined;
      const file = manager?.isPersisted?.() === false ? undefined : manager?.getSessionFile?.();
      if (file) { this.#indexSessionFile(file); return this.#delivered; }
      if (this.#readNativeCustody) {
        // A recovery-capable persistent host cannot turn deferred/missing storage into
        // a receipt by falling back to Pi's pre-write memory index.
        this.#restartIndex("");
        return new Set();
      }
      const entries = manager?.getEntries?.() ?? [];
      if (this.#source !== "" || this.#scanned === undefined || entries.length < this.#scanned) this.#restartIndex("");
      for (let index = this.#scanned!; index < entries.length; index++) addDelivered(this.#delivered, entries[index] as SessionEntryLike);
      this.#scanned = entries.length;
    } catch (error) {
      // A failed session barrier supplies no receipt: keep every journalled payload.
      // A duplicate lookup must also retain the resident source, not fall through to
      // admitting/sending a second copy because its persisted receipt is uncertain.
      if (failClosed) throw new Error(`Main could not confirm the session receipt: ${error instanceof Error ? error.message : String(error)}`);
      return new Set();
    }
    return this.#delivered;
  }

  #restartIndex(source: string): void {
    this.#delivered = new Set();
    this.#source = source;
    this.#scanned = 0;
    this.#sessionFileIdentity = undefined;
  }

  /** Read the complete lines appended to the session file since the last call, in 1 MiB chunks. */
  #indexSessionFile(file: string, inspect?: (line: string) => void): void {
    if (!withConfirmedSessionFile(file, (fd, stat) => {
      if (this.#readNativeCustody) {
        const scope = this.#nativeSessionRef;
        if (!scope || file !== scope.sessionFile || this.#context?.sessionManager.getSessionId() !== scope.sessionId) {
          throw new Error("Native recovery receipt session/path mismatch");
        }
        const header = Buffer.alloc(Math.min(stat.size, 64 * 1024));
        const count = fs.readSync(fd, header, 0, header.length, 0);
        const newline = header.subarray(0, count).indexOf(10);
        if (newline < 0) throw new Error("Native recovery receipt has no complete session header");
        const value = JSON.parse(header.subarray(0, newline).toString("utf8")) as { type?: unknown; id?: unknown };
        if (value.type !== "session" || value.id !== scope.sessionId) throw new Error("Native recovery receipt header mismatch");
      }
      const size = stat.size;
      const identity = `${stat.dev}:${stat.ino}`;
      if (inspect || this.#source !== file || this.#scanned === undefined || size < this.#scanned || this.#sessionFileIdentity !== identity) {
        this.#restartIndex(file);
      }
      this.#sessionFileIdentity = identity;
      const buffer = Buffer.allocUnsafe(1 << 20);
      let position = this.#scanned!;
      let carry: Buffer[] = [];
      while (position < size) {
        const read = fs.readSync(fd, buffer, 0, Math.min(buffer.length, size - position), position);
        if (read <= 0) break;
        const view = buffer.subarray(0, read);
        let start = 0;
        for (let newline = view.indexOf(10); newline !== -1; newline = view.indexOf(10, start)) {
          const line = Buffer.concat([...carry, view.subarray(start, newline)]).toString("utf8");
          carry = [];
          start = newline + 1;
          inspect?.(line);
          // Ordinary confirmation only parses lines naming the custom type.
          if (line.includes("pi-fabric-agent-message")) {
            try { addDelivered(this.#delivered, JSON.parse(line) as SessionEntryLike); } catch { /* a torn line */ }
          }
        }
        position += read;
        if (start < read) carry.push(Buffer.from(view.subarray(start)));
        // A partial last line is read again next time, once it is complete.
        this.#scanned = position - carry.reduce((sum, part) => sum + part.length, 0);
      }
      if (inspect && (this.#scanned !== size || fs.fstatSync(fd).size !== size)) throw new Error("Incomplete Main run log");
    })) this.#restartIndex(file); // Not written (or removed): no cached persisted receipt.
  }

  /** The followUp ids in Pi's in-memory entry list, persisted or not. */
  #inMemory(): Set<string> {
    const ids = new Set<string>();
    try {
      for (const entry of this.#context?.sessionManager?.getEntries?.() ?? []) addDelivered(ids, entry as SessionEntryLike);
    } catch {
      // none known
    }
    return ids;
  }

  /**
   * At a boundary, where Pi shows its pending queue: a replayed handoff the session holds is
   * done, one still in Pi's queue awaits the session, and any other was lost and is held again.
   */
  #reconcile(event: BoundaryEvent, triggerTurn = true): void {
    const pending = event.context?.pendingMessages;
    if (!this.#unverified.length || !Array.isArray(pending)) return;
    const queued = agentMessageIds(pending);
    const delivered = this.#refreshDelivered();
    // In Pi's memory but not on disk (a failed write, a live reload): Main has read it, so it is
    // not sent again in this process; it stays journalled and a restart replays it.
    const seen = this.#source !== "" && this.#unverified.some((item) => !delivered.has(item.id)) ? this.#inMemory() : new Set<string>();
    for (const item of [...this.#unverified]) {
      // Native may have restored this input before it is visible in any Pi queue.
      // PREPARED/RECEIVED/ambiguous and reader errors all retain the original row.
      if (this.#nativeItem(item).status !== "none") continue;
      if (delivered.has(item.id)) {
        this.#unverified.splice(this.#unverified.indexOf(item), 1);
        this.#recordSuperseded(item);
        if (!item.supersededSends?.length && this.#recordOutcome(item.outcomeSend, "delivered", this.#deliveryReason(item))) this.#consume(item);
        else this.#sent.push(item);
        continue;
      }
      if (queued.has(item.id) || seen.has(item.id)) this.#sent.push(item);
      else if (item.deliverAs !== undefined) {
        // A direct delivery goes again alone, with its own mode and triggerTurn; a failed send
        // waits for the next boundary.
        try {
          if (!this.#deferToUser(item)) this.#send([item], item.deliverAs, triggerTurn && (item.triggerTurn ?? true), false);
          this.#sent.push(item);
        } catch {
          continue; // Still journalled as unverified, including any handoff evidence.
        }
      } else {
        const { handed: _handed, ...held } = item;
        this.#held.push(held);
      }
      this.#unverified.splice(this.#unverified.indexOf(item), 1);
    }
    this.#held.sort((a, b) => a.sentAt - b.sentAt);
    this.#recheckCompactionHold();
    this.#trySave();
  }

  #deliveryReason(item: HeldAgentMessage): string {
    return item.deliveryReason === "operator-halt"
      ? "delivered, not triggered: recipient is halted by its operator"
      : "consumed by Main as itself";
  }

  #recordOutcome(send: DeliverySend | undefined, outcome: DeliveryOutcome, reason: string): boolean {
    const root = this.meshRoot ?? (this.#journal ? path.dirname(path.dirname(this.#journal)) : undefined);
    if (!send || !root) return true;
    try { appendDeliveryOutcome(root, send, outcome, reason); return true; }
    catch (error) { diagnostics.warn("src/main-agent.ts", "[pi-fabric] cannot append Main delivery outcome; retaining journal", error); return false; }
  }

  #recordSuperseded(item: HeldAgentMessage): boolean {
    const pending = item.supersededSends ?? [];
    const before = pending.length;
    while (pending.length && this.#recordOutcome(pending[0], "superseded", "replaced by a newer message for the same key before delivery")) pending.shift();
    if (!pending.length) delete item.supersededSends;
    return pending.length !== before;
  }

  /** Retire native bookkeeping only on the accessor's all-history appended/handled evidence.
   * Ordinary receipts cannot override native pending/ambiguous custody. */
  #confirmNative(): void {
    let changed = false;
    for (const queue of [this.#unverified, this.#sent, this.#held]) {
      for (const item of [...queue]) {
        const native = this.#nativeItem(item);
        if (native.status !== "consumed" && native.status !== "none") continue;
        const consumed = native.status === "consumed" || this.#refreshDelivered().has(item.id);
        changed = this.#recordSuperseded(item) || changed;
        if (!consumed || item.supersededSends?.length || !this.#recordOutcome(item.outcomeSend, "delivered", this.#deliveryReason(item))) continue;
        this.#consume(item);
        queue.splice(queue.indexOf(item), 1);
        changed = true;
      }
    }
    if (changed) this.#trySave();
  }

  /** Drop the handed-over followUps the session now holds (the only way one leaves the journal). */
  #confirm(): void {
    this.#retryPendingHalt();
    if (this.#readNativeCustody) { this.#confirmNative(); return; }
    let outcomesChanged = false;
    for (const item of this.#held) outcomesChanged = this.#recordSuperseded(item) || outcomesChanged;
    // A direct send without a journal skips #sent but still needs a delivery receipt.
    if (!this.#sent.length && !this.#compactionPriority.size) { if (outcomesChanged) this.#trySave(); return; }
    const delivered = this.#refreshDelivered();
    const before = this.#sent.length;
    for (const item of this.#sent) outcomesChanged = this.#recordSuperseded(item) || outcomesChanged;
    const kept = this.#sent.filter((item) => {
      if (!delivered.has(item.id) || item.supersededSends?.length || !this.#recordOutcome(item.outcomeSend, "delivered", this.#deliveryReason(item))) return true;
      this.#consume(item);
      return false;
    });
    this.#sent.splice(0, this.#sent.length, ...kept);
    if (this.#sent.length !== before || outcomesChanged) this.#trySave();
  }

  /** A live rebind and a new Pi process have different owners for a volatile handoff. */
  #replay(startup: boolean): void {
    if (!this.#journal) return;
    // A readable running index can be stale after a rejected stop write. The live handoff
    // overrides it before any replay/control can trigger, and remains dirty for a retry.
    if (pendingHalts().has(this.#consumedPath()!)) {
      this.#halted = true;
      this.#consumedDirty = true;
    }
    try {
      const parsed = JSON.parse(readFileRetrying(this.#consumedPath()!)) as
        { version?: unknown; ids?: unknown; halted?: unknown; provider?: unknown } | null;
      if (!parsed || parsed.version !== 1 || !Array.isArray(parsed.ids) ||
        parsed.ids.some((id) => typeof id !== "string") ||
        (parsed.halted !== undefined && typeof parsed.halted !== "boolean")) throw new Error("Malformed halt index");
      this.#halted ||= parsed.halted === true;
      for (const id of parsed.ids.slice(-CONSUMED_DELIVERIES_MAX)) this.#consumed.add(id);
      if (parsed.provider !== undefined) {
        const provider = persistedProviderState(parsed.provider);
        if (provider) {
          const now = Date.now();
          const stale = provider.unclassifiedSince !== undefined && now - provider.unclassifiedSince > UNCLASSIFIED_PROVIDER_FAILURE_WINDOW_MS;
          this.#unclassifiedFailures = stale ? 0 : provider.unclassifiedFailures;
          this.#unclassifiedSince = stale ? undefined : provider.unclassifiedSince;
          this.#unclassifiedAlarmed = provider.dead?.kind === "unclassified" && provider.dead.alarmed ||
            (!stale && provider.unclassifiedAlarmed === true);
          this.#runUnclassified = stale ? false : provider.runUnclassified === true;
          this.#providerDead = provider.dead === undefined ? undefined : { ...provider.dead };
          if (stale) this.#providerStateDirty = true;
        }
      }
    } catch (error) {
      // Only absence proves there is no persisted owner stop. Unknown authority fails closed,
      // including when the payload journal is absent; incoming control messages stay passive.
      if ((error as { code?: unknown } | null)?.code !== "ENOENT") {
        this.#halted = true;
        this.#haltIndexUnknown = true;
        diagnostics.warn("src/main-agent.ts", `[pi-fabric] cannot read halt index ${this.#consumedPath()}; keeping Main halted until user input`, error);
      }
    }
    let items: HeldAgentMessage[] = [];
    try {
      const parsed = JSON.parse(fs.readFileSync(this.#journal, "utf8")) as { version?: unknown; items?: unknown };
      if (this.#readNativeCustody && (parsed?.version !== 1 || !Array.isArray(parsed.items))) throw new Error("Malformed native recovery Main journal");
      if (Array.isArray(parsed.items)) {
        // An older runtime journalled nameless senders (smarty-dev#1826): they go under their id.
        for (const item of parsed.items as HeldAgentMessage[]) {
          const sender = senderIdentity(item?.from);
          if (typeof item?.id !== "string" || typeof item.message !== "string" || typeof item.sentAt !== "number" || !sender) {
            if (this.#readNativeCustody) throw new Error("Malformed native recovery Main carrier bookkeeping");
            diagnostics.warn("src/main-agent.ts", `[pi-fabric] dropped a malformed followUp from the journal: ${String((item as { id?: unknown } | null)?.id)}`);
            continue;
          }
          // Older held followUps have no direct policy. Do not promote a malformed
          // or partial direct policy to a triggering followUp at startup.
          const { deliverAs, triggerTurn, supersedes, provenance, source, wakeCause, wakeCauses, ...rest } = item;
          const direct = DIRECT_DELIVERIES.has(deliverAs) && typeof triggerTurn === "boolean";
          if (startup && item.handed && !direct && (deliverAs !== undefined || triggerTurn !== undefined)) rest.restartHold = true;
          // Serialized diagnostics are not admission evidence. Reconstruct only when
          // the recorded envelope sender agrees with the displayed/routed sender.
          const admission = copyFabricProvenance(provenance);
          const via = admission?.via;
          const verified = admission?.sender.verified;
          const senderMatches = admission?.sender.id === sender.id &&
            (admission.sender.name || admission.sender.id) === sender.name &&
            admission.sender.kind === (verified === "bridge" ? "remote" : sender.kind);
          items.push({
            ...rest, from: sender,
            ...(senderMatches && mainSenderClaimAllowed(sender, item.deliveryId, source) ? {
              wakeCause: mainWakeCause(sender, source, via === "steer" ? "steer" : "followUp",
                typeof item.admissionTopic === "string" ? item.admissionTopic : undefined,
                typeof item.admissionKey === "string" ? item.admissionKey : item.deliveryId),
            } : {}),
            // Only a recorded admission method permits a claim. Old journals (native or
            // bridged) are UNKNOWN; payload fields and a missing bridge marker prove nothing.
            ...(senderMatches && mainSenderClaimAllowed(sender, item.deliveryId, source) ? {
              provenance: fabricTurnProvenance(sender, via === "steer" || via === "followUp" || via === "actor" || via === "replay"
                ? via : deliverAs === "steer" ? "steer" : "followUp", verified!, admission?.principal),
            } : {}),
            ...(source === "actor-output" || source === "fabric-host" ? { source } : {}),
            ...(Array.isArray(supersedes) ? { supersedes: supersedes.filter((id) => typeof id === "string") } : {}),
            ...(direct ? { deliverAs, triggerTurn } : {}),
          });
        }
      }
    } catch (error) {
      if (this.#readNativeCustody && (error as NodeJS.ErrnoException).code !== "ENOENT") {
        this.#nativeJournalUnknown = true;
        diagnostics.warn("src/main-agent.ts", "[pi-fabric] cannot read native recovery Main journal; retaining original bookkeeping", error);
      }
      this.#retryPendingHalt();                          // owner state survives an empty journal
      return;                                            // no journal, or held unreadable bookkeeping
    }
    // Scan only when a cold start has a handoff to prove. Keep the normal positive
    // receipt path even if a missing, torn or divergent log cannot prove absence.
    let evidence: ReturnType<typeof mainRestartEvidence> | undefined;
    if (startup && this.#context && this.sessionId && this.id === `session:${this.sessionId}` && items.some(item => item.handed)) {
      try {
        evidence = mainRestartEvidence(this.#context.sessionManager, this.sessionId,
          this.meshRoot ?? path.dirname(path.dirname(this.#journal)), (file, inspect) => this.#indexSessionFile(file, inspect));
      } catch { /* No negative proof. Keep the payload and warn below. */ }
    }
    const delivered = evidence ? this.#delivered : this.#refreshDelivered();
    let uncertain = 0;
    // One member per replacement chain survives, the latest (a handed one is its chain's last),
    // and none once the session holds one. So no replaced id comes back, however long the burst
    // (review/astra F1 on pi-fabric#114).
    const chainOf = (item: HeldAgentMessage) => typeof item.chain === "string" ? item.chain : item.id;
    const rank = (item: HeldAgentMessage) => typeof item.generation === "number" ? item.generation : 0;
    const last = new Map<string, HeldAgentMessage>();
    for (const item of items) {
      const other = last.get(chainOf(item));
      if (!other || rank(item) > rank(other)) last.set(chainOf(item), item);
    }
    for (const item of items.sort((a, b) => a.sentAt - b.sentAt)) {
      if (this.#inboxFence && !this.#inboxFence.owns(item.id)) continue;
      const native = this.#nativeItem(item);
      if (native.status !== "none") {
        // Preserve even held and unverified payloads exactly; native is the release
        // owner, not another Pi handoff. Do not manufacture handed/delivered evidence.
        this.#replayed.add(item.id);
        if (startup && native.status === "hold") uncertain++;
        this.#unverified.push(item);
        continue;
      }
      if (delivered.has(item.id) || delivered.has(chainOf(item)) || last.get(chainOf(item)) !== item ||
        (item.deliveryId !== undefined && this.#consumed.has(item.deliveryId))) {
        this.#recordSuperseded(item);
        if (item.supersededSends?.length || (delivered.has(item.id) && !this.#recordOutcome(item.outcomeSend, "delivered", this.#deliveryReason(item)))) {
          this.#sent.push(item);
          continue;
        }
        this.#consume(item);
        continue;
      }
      this.#recordSuperseded(item);
      last.delete(chainOf(item));                          // a duplicate id goes once
      this.#replayed.add(item.id);
      if (!item.handed) {
        (this.#deferToUser(item) ? this.#sent : this.#held).push(item);
        continue;
      }
      if (!startup) {
        (item.restartHold ? this.#sent : this.#unverified).push(item);
        continue;
      }
      let decision: MainRestartDecision = "uncertain";
      try { decision = evidence?.(item) ?? "uncertain"; } catch { /* Unreadable delivery outcomes veto replay. */ }
      if (decision !== "unsent") {
        if (decision === "uncertain") uncertain++;
        // Confirmation can retire it, but no later empty boundary can send it.
        item.restartHold = true;
        this.#sent.push(item);
      } else if (this.#halted || this.#providerDead || this.#context?.signal?.aborted || !this.#context?.isIdle() ||
        this.#context.hasPendingMessages?.() !== false || promptPending(this.#context) ||
        (this.#context as { isSettling?: () => boolean }).isSettling?.() === true) {
        this.#unverified.push(item);
      } else {
        // Keep handed on disk across the wake itself. The ordinary release path
        // retains mode, trigger policy, provenance, limits and ownership checks.
        this.#held.push(item);
      }
    }
    this.#recheckCompactionHold();
    if (uncertain) this.#notify(`Holding ${uncertain} Main message(s) after restart: delivery is uncertain. Check the session and any effects before resending.`,
      "warning", this.#context, "main-restart-hold");
    if (this.#readNativeCustody) this.#confirmNative();
    this.#trySave();
  }

  /**
   * Hold followUps for this local Main while it is busy, and flush those that have waited
   * flushMs at the next boundary between tool calls (turn_end, the hook the shell and
   * completion inboxes use). flushMs 0 keeps Pi's followUp queue, as before.
   */
  attachFollowUpDrain(context: ExtensionContext, flushMs: number, journal?: string, stallSeconds = 600,
    inboxFence?: { owns(id: string): boolean; active(): boolean }, readNativeCustody?: NativeRecoveryCustodyReader,
    startup = false): void {
    this.closeFollowUpDrain();
    if (!this.local) return;
    this.#stallS = stallSeconds;
    this.#context = context;
    this.#bindingsLive = true;
    this.#closed = false;
    this.#reloading = false;
    this.#switching = false;
    this.#halted = false;
    this.#haltIndexUnknown = false;
    this.#journal = journal === undefined ? undefined : path.resolve(journal);
    this.#inboxFence = inboxFence;
    // Install before either replay branch or an idle drain can run.
    this.#readNativeCustody = readNativeCustody;
    this.#nativeJournalUnknown = false;
    const sessionManager = context.sessionManager;
    const sessionFile = sessionManager?.getSessionFile?.();
    const sessionId = sessionManager?.getSessionId?.();
    this.#nativeSessionRef = readNativeCustody && sessionId && sessionFile
      ? { sessionId, sessionFile } : undefined;
    const on = (name: string, fn: (event: any, ctx: ExtensionContext) => unknown): void => {
      if (typeof this.pi.on !== "function") return;
      const off = (this.pi.on as (name: string, fn: (event: any, ctx: ExtensionContext) => unknown) => unknown)(name, fn);
      if (typeof off === "function") this.#unsubscribe.push(off as () => void);
    };
    // Pi 1.2+ drains its nextTurn queue on custom starts too. Only stage a
    // direct handoff when the journal and hook identify the same live session.
    if (this.#journal && sessionId && sessionId === this.sessionId && typeof this.pi.on === "function") {
      this.#userTurnBound = true;
      on("before_agent_start", (event: { messageType?: string; prompt?: string }, ctx) => {
        // Before 1.2 this hook was user-only and supplied prompt but no tag.
        if ("messageType" in event ? event.messageType !== "user" : typeof event.prompt !== "string") return;
        if (!this.#bindingsLive || this.#reloading || ctx.sessionManager.getSessionId() !== sessionId) return;
        for (const item of this.#sent) {
          if (item.deliverAs !== "nextTurn" || item.handed || item.restartHold) continue;
          if (this.#inboxFence && (!this.#inboxFence.active() || !this.#inboxFence.owns(item.id))) continue;
          if (this.#nativeItem(item).status !== "none") continue;
          // Write the handoff before Pi can consume it. The ordinary receipt
          // path still owns confirmation; never create another copy for replay.
          item.handed = true;
          try {
            this.#save();
            this.#send([item], "nextTurn", false, false);
          } catch (error) {
            delete item.handed;
            this.#trySave();
            throw error;
          }
        }
      });
    }
    // Native replacement aborts/settles the old run BEFORE session_shutdown. Fence
    // that boundary now so undelivered followUps cannot be appended to the old root.
    // A later extension may cancel the switch; explicit owner input reopens that inbox.
    on("session_before_switch", (event: { reason?: string }) => {
      if (event.reason === "new" || event.reason === "resume") { this.#switching = true; this.prepareReload(); }
    });
    on("input", (event: { source?: string }, ctx) => {
      this.#context = ctx;
      if (event.source === "extension") return;
      resetPrincipalDiagnosticTurn(this.pi, ctx);
      this.#peerSteerInFlight = false;
      this.#interruptUsedThisTurn = false;
      this.#interruptResume = false;
      if (this.#switching) { this.#switching = false; this.#reloading = false; this.#bindingsLive = true; }
      this.#halted = false;
      this.#recoverProvider(false);
      this.#runRecoverySuppressed = false;
      this.#haltIndexUnknown = false;
      this.#consumedDirty = true;
      this.#suspended = false;
      this.#trySave();
    });
    on("message_end", (event: { message?: ModelRefusalTurnMessage }) => {
      const message = event.message;
      if (message?.role === "assistant" && classifyModelRefusal(message)) appendModelRefusalSessionDiagnostic(message);
    });
    on("tool_execution_start", (event: { toolCallId: string }, ctx) => {
      this.#context = ctx;
      this.#tools.add(event.toolCallId);
    });
    on("tool_execution_end", (event: { toolCallId: string }) => { this.#tools.delete(event.toolCallId); });
    // Set gates before either drain branch can reconcile a lost Pi handoff. A turn error
    // precedes Pi's retry/overflow recovery decision, so never persist it as an owner stop.
    on("turn_end", (event: { message?: ModelRefusalTurnMessage }, ctx) => {
      const reason = event.message?.stopReason;
      // A native abort also precedes compact/reload and extension cancellation. Only
      // explicit halt()/stop() owns durable authority; this boundary is merely passive.
      if (ctx.signal?.aborted || reason === "aborted") {
        this.#suspended = true;
        this.#providerTurnFailed = false;
        this.#runUnclassified = false;
        this.#runRecoverySuppressed = false;
        this.#providerStateDirty = true;
        this.#trySave(true);
      }
      else if (reason === "error") {
        const refusal = classifyModelRefusal(event.message) || hasRecordedModelRefusal(event.message);
        if (refusal && event.message) {
          // The private refusal diagnostic is appended at message_end; never publish provider details.
          // Don't send the same refused context through provider backoff or the provider-dead counter.
          appendModelRefusalSessionDiagnostic(event.message);
          this.#providerTurnFailed = false;
          this.#runUnclassified = false;
          this.#runRecoverySuppressed = true;
          this.#providerStateDirty = true;
          this.#trySave(true);
          this.#notify("The model declined this request. Resending the same context will likely be declined again.", "warning", ctx, "model-refusal");
        } else if (event.message?.recovery?.retryable === false) {
          // Pi's explicit veto applies to Main's compaction and continuation too.
          this.#providerTurnFailed = false;
          this.#runUnclassified = false;
          this.#runRecoverySuppressed = true;
          this.#providerStateDirty = true;
          this.#trySave(true);
        } else {
          this.#runRecoverySuppressed = false;
          // smarty-dev#8742: a request the provider will reject again is not backoff.
          const failure = classifyProviderError(event.message);
          // Counted at settle, after Pi's own retries: one failed run is one failure.
          this.#runUnclassified = failure?.basis === "default";
          this.#providerStateDirty = true;
          this.#trySave(true);
          const dead = this.#providerDead;
          if (failure && !failure.retryable) this.#recordNonRetryable(failure, ctx);
          // An unclassified incident's one post-compaction attempt failed the same way: hold again, no second alarm.
          else if (this.#runUnclassified && dead?.kind === "unclassified" && dead.phase === "probation") this.#raiseProviderDead("unclassified-repeated");
          else this.#recordProviderFailure("turn", failure);
        }
      } else if (reason !== undefined) {
        this.#runRecoverySuppressed = false;
        const dead = this.#providerDead;
        if (dead?.phase === "probation") this.#notify(`Main provider recovered after compaction (was ${providerDeadLabel(dead).slice("provider-dead (".length, -1)})`, "info");
        this.#recoverProvider();
        this.#suspended = false;
      }
    });
    const settleGate = (event: { outcome?: string; aborted?: boolean }, ctx: ExtensionContext, finalSettle = false): void => {
      if (ctx.signal?.aborted || event.aborted === true || event.outcome === "aborted") {
        this.#suspended = true;
        this.#runRecoverySuppressed = false;
        this.#providerTurnFailed = false;
        // Cancellation is not a failed provider attempt, including legacy settles
        // without outcome. Do not carry its pending unclassified failure forward.
        this.#runUnclassified = false;
        this.#providerStateDirty = true;
        this.#trySave(true);
        return;
      }
      if (this.#runRecoverySuppressed) {
        if (finalSettle) this.#runRecoverySuppressed = false;
        return;
      }
      // Older hosts omit the final outcome; use the last failed turn only if no success or cancel cleared it.
      const failed = event.outcome === "error" ||
        (finalSettle && event.outcome === undefined && this.#providerTurnFailed);
      // turn_end already classified a non-retryable failure: recover at idle, never back off.
      // A failed probe of an alarmed hold waits one more re-probe interval.
      if (failed && this.#providerDead) {
        this.#runUnclassified = false;
        if (this.#providerDead.phase === "alarmed") this.#armProviderProbe();
        this.#armProviderDeadTimer();
      }
      // The third unclassified failure in a row raises provider-dead instead of more silent backoff.
      else if (failed && this.#countUnclassified()) { /* alarmed and held */ }
      else if (failed) this.#recordProviderFailure();
      else if (event.outcome === "completed") this.#recoverProvider();
      else if (finalSettle && event.outcome === undefined) this.#countUnclassified();
      // Older hosts omit outcome: only the final boundary counts an unclassified turn_end.
      // Every settle is an idle edge for a pending recovery step (smarty-dev#8742: event-driven, no polling).
      if (this.#providerDead && !this.#halted) this.#armProviderDeadTimer();
    };
    on("agent_before_settle", (event, ctx) => settleGate(event, ctx));
    on("agent_settled", (event, ctx) => {
      // Read before the final settle clears the run's refusal or retry veto.
      const declined = this.#runRecoverySuppressed || ctx.signal?.aborted === true || event.aborted === true ||
        (event as { outcome?: string }).outcome === "aborted";
      settleGate(event, ctx, true);
      // Success and classified failure already consumed the attempt. Cancellation, refusal
      // and a retry veto end it too, but neither earn a new early wake nor retry the context.
      // Never settle a new handoff deferred by Pi until these handlers finish.
      if (this.#providerAttempt?.phase === "running") {
        // Only a successful turn ends an alarmed incident: a probe ended by a veto, refusal or abort
        // keeps the alarm, but that context is never sent again automatically (no continuation).
        this.#endProviderAttempt(!declined);
        if (!(flushMs > 0) && !this.#interrupts.size) this.#release(false);
      } else if (declined && this.#providerAttempt === undefined && this.#providerDead?.phase === "alarmed") {
        // A failed request's turn_end already ended the attempt, then Pi's own retry (no new handoff,
        // so no running attempt) was refused, vetoed or aborted: that context is not sent again either.
        this.#endProviderAttempt(false);
      }
    });
    let interruptedSettle = false;
    on("agent_settled", (_event, ctx) => {
      this.#context = ctx;
      this.#peerSteerInFlight = false;
      this.#tools.clear();
      interruptedSettle = this.#interrupts.size > 0;
      while (this.#held[0] && this.#interrupts.has(this.#held[0].id)) {
        const id = this.#held[0].id;
        if (!this.#handOver(1, "steer", true, false)) break;
        this.#interrupts.delete(id);
      }
    });
    // Retain operation cancellation in both drain modes to veto this boundary's
    // wake, not to infer operator intent from a generic native controller.
    on("session_before_compact", (event: { signal?: AbortSignal }) => {
      this.#stopOperation();
      this.#operation = { kind: "compact", signal: event.signal };
    });
    on("session_compact_failed", (event: { reason?: string; aborted?: boolean; willRetry?: boolean; errorMessage?: string }, ctx) => {
      this.#context = ctx;
      // A seen signal distinguishes cancellation from the recoverable native
      // deadline, not an operator from an SDK/extension caller. Escape/halt is explicit.
      // Pi also reports aborted for extension vetoes, even with an un-aborted signal;
      // without a signal the envelope alone cannot establish cancellation either.
      const decline = takeCompactionDecline(this.pi);
      const operation = decline && decline.reason === event.reason ? decline.signal
        : this.#operation?.kind === "compact" ? this.#operation.signal : undefined;
      const cancelled = ctx.signal?.aborted || isCompactionCancelled(operation);
      // Exact Pi no-op outcomes, with or without the host's error envelope. A provider
      // error merely quoting these phrases is still a recoverable failure, not a no-op.
      const message = event.errorMessage?.replace(/^Compaction failed: /, "");
      const benign = message === "Already compacted" || message === "Nothing to compact (session too small)" ||
        message === "Compaction cancelled";
      const dead = this.#providerDead;
      if (this.#halted) { /* explicit owner stop suppresses recovery and its alarm */ }
      else if (dead?.phase === "compacting" && event.reason === "manual") {
        // Fabric's recovery compaction (ctx.compact is always "manual") ended without
        // explicit owner stop: SDK cancellation, deadline, error, veto or no-op. Recovery failed:
        // one alarm and hold, never a silent provider-dead (smarty-dev#8742 item 4). Its error text
        // may echo provider content: it stays out of the alarm.
        this.#raiseProviderDead("compaction-failed");
      } else if (!cancelled && !event.aborted && !event.willRetry && dead &&
        (dead.phase === "recovering" || dead.phase === "compacting")) {
        // Another compaction failed during the incident, including a benign no-op: alarm, never back off.
        this.#raiseProviderDead("compaction-failed");
      } else if (!cancelled && !event.aborted && !event.willRetry && !benign) {
        this.#recordProviderFailure("compaction", classifyProviderError({ stopReason: "error", errorMessage: message }));
      }
      // A finished (failed) compaction is an idle edge for a recovery step that found Main compacting.
      if (!cancelled) this.#armProviderDeadTimer();
      // Unsuccessful boundaries never wake their queued replay, even for a benign rejection.
      // Later peer deliveries retain permission after a veto; errors await recovery,
      // but only a real owner stop survives reload.
      if (event.reason === "manual" && ctx.isIdle()) {
        // Pi dispatches cancellation notifications under revoked authority.
        // A preceding hook can prevent us seeing the signal at all. Even a
        // passive send then rejects after the void extension call returns.
        if (cancelled || (event.aborted && !operation)) this.#retainCancelledWork();
        // Only a compaction inside the hold's settle can leave the FIFO to that settle's
        // wake. A failed manual operation outside it has no such boundary: append passively.
        else if (!this.#compactionHold || settling(ctx) === false) this.#release(false);
      }
      // Terminal compaction failure cancels its deferred wake too; retiring an
      // operation alone must not cancel an unrelated preflight waiter.
      this.#stopWake();
      this.#stopOperation();
      // Transfer recoverable failures back to the provider deadline (possibly already due).
      // Its callback still waits for all completion handlers and prompt preflight to end.
      if (!cancelled && this.#providerFailed) this.#scheduleProviderWake();
    });
    on("session_compact", (event: { reason?: string }, ctx) => {
      this.#context = ctx;
      // Compaction can unblock one retry, but its LLM-free success is not provider recovery.
      // Retain the failure/in-flight guard so later batches wait for that retry's outcome.
      if (!this.#providerRateLimited) this.#providerRetryAt = 0;
      this.#stopProviderWake();
      // smarty-dev#8742: any completed compaction (Fabric's recovery, a human /compact, Pi's
      // overflow recovery) ends a non-retryable incident's compaction step.
      this.#providerCompacted();
      // Retain the signal through EVERY completion handler, in both drain modes.
      if (event.reason === "manual") this.#wakeWhenIdle();
      else { this.#stopWake(); this.#stopOperation(); }
      if (this.#providerRateLimited) this.#scheduleProviderWake();
    });
    on("agent_start", (_event, ctx) => {
      if (this.#providerAttempt?.phase === "starting") this.#providerAttempt = { phase: "running" };
      resetPrincipalDiagnosticTurn(this.pi, ctx);
      // The HOLD-induced restart belongs to the interrupted turn, not a fresh abort budget.
      if (!this.#interruptResume) this.#interruptUsedThisTurn = false;
      this.#interruptResume = false;
      this.#stopWake();
      this.#stopOperation();
      this.#providerFailureRecorded = false;
      this.#stopProviderWake();
      // A run is the attempt (or its settle re-arms recovery); stop waiting for idle.
      this.#stopProviderDeadTimer();
      this.#stopProviderDeadDeadline();
    });
    // The end of a run, and a finished /tree summary, are idle edges for a pending recovery step.
    on("agent_end", () => { this.#armProviderDeadTimer(); });
    on("session_tree", () => { this.#armProviderDeadTimer(); });
    if (!(flushMs > 0) || typeof this.pi.on !== "function") {
      // Drain off: what an earlier drain journalled goes to Pi's own queue, under the same rule.
      // Each stays in the journal until the session holds it (review/astra F4 on pi-fabric#102).
      this.#replay(startup);
      this.#resumeProviderAfterAttach();
      this.#closed = true;                                 // holds nothing new
      if (typeof this.pi.on !== "function") return;        // the next start confirms from the session
      if (this.#held.length && context.isIdle()) this.#release(true);
      on("turn_end", (event: BoundaryEvent, ctx) => { this.#context = ctx; this.#reconcile(event, !this.#suspended); this.#confirm(); });
      on("agent_before_settle", (event: BoundaryEvent & { outcome?: string }, ctx) => {
        this.#context = ctx;
        const wake = !this.#suspended && (event.outcome === undefined || event.outcome === "completed");
        this.#reconcile(event, wake);
        if (wake) this.#release(true);
      });
      on("agent_settled", (_event, ctx) => { this.#context = ctx; this.#confirm(); this.#suspended = false; });
      return;
    }
    this.#flushMs = flushMs;
    on("turn_end", (event: BoundaryEvent & { message?: { stopReason?: string } }, ctx) => {
      this.#context = ctx;
      if (ctx.signal?.aborted || ["aborted", "error"].includes(event.message?.stopReason ?? "")) {
        this.#suspended = true;
        this.#flushAll = false;
        return;
      }
      this.#reconcile(event);
      this.#confirm();
      this.#flushDue();
      this.#flushAll = false;
    });
    // Main is about to go idle. Hand the held followUps to Pi's followUp queue here, the last
    // boundary where Pi still continues the run for a queued message and where Pi itself drops
    // that continuation when the user cancels (review/astra F1 on pi-fabric#102).
    on("agent_before_settle", (event: BoundaryEvent & { outcome?: string }, ctx) => {
      this.#context = ctx;
      this.#reconcile(event, !this.#suspended && (event.outcome === undefined || event.outcome === "completed"));
      if (this.#suspended || (event.outcome !== undefined && event.outcome !== "completed")) return;
      this.#compactionHold = this.#holdForCompaction();
      if (this.#compactionHold) return;
      this.#release(true);
    });
    // Only followUps that arrived after that boundary are left. Start a run for them only on a
    // settle Pi reports as completed: a cancel after the last turn sets no aborted turn_end, and
    // a Pi that reports no outcome cannot rule one out, so they are appended for the next run.
    on("agent_settled", (event: { outcome?: string }, ctx) => {
      this.#context = ctx;
      this.#confirm();
      const completed = !this.#suspended && event.outcome === "completed";
      this.#suspended = false;
      // Pi defers the interrupt prompt until every settled handler returns. Keep older
      // followUps held for that new run, rather than appending them ahead of the HOLD.
      if (!interruptedSettle) this.#release(completed);
    });
    // Manual /compact makes Main busy without a run, so no settle follows it. After a compaction
    // that completed, wake Main for what it held; after one that was cancelled or failed, append
    // them for the next run instead (review/astra on pi-fabric#102). A compaction inside a run
    // leaves them to that run's boundaries.
    // The operation's own abort signal says whether the user cancelled it: Pi can report that
    // cancel after Main is idle again, or not at all (review/astra on pi-fabric#102).
    on("session_before_tree", (event: { signal?: AbortSignal }) => { this.#stopOperation(); this.#operation = { kind: "tree", signal: event.signal }; });
    // A branch summary on /tree navigation is the same: busy without a run. A cancelled one
    // emits nothing, so its followUps wait for the next run.
    on("session_tree", (_event, ctx) => {
      this.#context = ctx;
      this.#wakeWhenIdle();
    });
    on("agent_start", (_event, ctx) => { this.#context = ctx; this.#suspended = false; this.#compactionHold = false; });
    this.#replay(startup);
    this.#resumeProviderAfterAttach();
    if (this.#held.length && context.isIdle()) this.#release(true);
  }

  /** Stop holding; any held followUps go to Pi's own followUp queue, as before the drain. */
  closeFollowUpDrain(): void {
    this.#compactionPriority.clear();
    this.#compactionHold = false;
    this.#stopSettleWake();
    this.#tools.clear();
    this.#interrupts.clear();
    this.#bindingsLive = false;
    this.#userTurnBound = false;
    this.#stopProbeAdmissionWatch();
    this.#stopWake();
    for (const off of this.#unsubscribe.splice(0)) off();
    this.#closed = true;
    // With a journal, a reload or the next start replays them; handing them to Pi here as
    // well would deliver them twice. Without one, Pi's own queue takes them, as before.
    if (this.#journal) this.#trySave();
    else this.#release(true, true);
    this.#held.splice(0);
    this.#sent.splice(0);
    this.#unverified.splice(0);
    this.#consumed = new Set();
    this.#consumedDirty = false;
    this.#delivered = new Set();
    this.#source = undefined;
    this.#scanned = undefined;
    this.#sessionFileIdentity = undefined;
    this.#journal = undefined;
    this.#context = undefined;
    this.#readNativeCustody = undefined;
    this.#nativeSessionRef = undefined;
    this.#nativeJournalUnknown = false;
    this.#providerReleaseUntil = undefined;
    this.#stopProviderDeadTimer();
    this.#stopProviderDeadDeadline();
    this.#stopOperation();
    takeCompactionDecline(this.pi);
  }

  #drainActive(): boolean {
    return this.#context !== undefined &&
      ((this.#providerReleaseUntil !== undefined && this.#held.length > 0) ||
        (!this.#closed && (this.#held.length > 0 || this.#context.isIdle() === false || promptPending(this.#context))));

  }

  /**
   * smarty-dev#2119: an agents.wait in this Main hit its 60 s cap. The wait ended so Main can see
   * news, so the next turn_end flushes every held followUp, not only those past flushMs.
   */
  flushHeldAtNextBoundary(): void {
    if (this.#flushMs > 0 && !this.#closed) this.#flushAll = true;
  }

  #due(sentAt: number, now: number): boolean {
    return now - sentAt >= (this.#flushAll ? 0 : this.#flushMs);
  }

  #flushDue(): void {
    if (!this.#held.length || this.#suspended || this.#reloading || this.#providerAttemptInFlight) return;
    if (this.#halted || this.#context?.signal?.aborted) { this.#release(false); return; }
    if (this.#providerHeld()) { this.#scheduleProviderWake(); return; }
    // A successful automatic retry can recover within the same run, without agent_start. Still failed,
    // or at idle, the release is the provider attempt or the wake. Recovered while Main is busy, the
    // backlog takes this boundary's bounded flush like any busy followUp: Pi reads its own followUp
    // queue only when the tool loop ends, so a release there arrived as one huge turn (fs-r5-fuloss).
    const releasedUntil = this.#providerReleaseUntil;
    if (releasedUntil === undefined) { this.#flushBoundary(); return; }
    if (this.#providerFailed || this.#context?.isIdle() !== false) { this.#release(true); return; }
    const before = this.#held.map(item => item.id);
    this.#flushBoundary();
    const remaining = new Set(this.#held.map(item => item.id));
    const messageIds = before.filter(id => !remaining.has(id));
    if (!this.#held.length) this.#providerReleaseUntil = undefined;
    if (messageIds.length) this.onProviderWakeReleased?.({ until: new Date(releasedUntil).toISOString(), messageIds });
  }

  #flushBoundary(): void {
    // A replayed reload-time steer/nextTurn keeps its own mode, even when Main is busy.
    while (this.#held[0]?.deliverAs !== undefined) {
      const first = this.#held[0]!;
      if (!this.#handOver(1, first.deliverAs!, first.triggerTurn ?? true, false)) return;
    }
    const now = Date.now();
    let due = 0;
    let bytes = 0;
    while (due < this.#held.length && due < FOLLOW_UP_LIMITS.batchItems &&
      this.#held[due]!.deliverAs === undefined && this.#due(this.#held[due]!.sentAt, now)) {
      bytes += itemBytes(this.#held[due]!);
      // A byte- and item-bounded FIFO prefix per boundary; the rest waits for the next one.
      if (due > 0 && bytes > FOLLOW_UP_LIMITS.batchBytes) break;
      due++;
    }
    if (!due) return;
    // Each sender-homogeneous prefix is queued behind any steer already in Pi's queue.
    // Keep the whole eligible FIFO batch at this boundary, even when capable hosts split it.
    while (due > 0) {
      const before = this.#held.length;
      if (!this.#handOver(due, "steer", true, true)) return;
      const removed = before - this.#held.length;
      if (removed <= 0) return;
      due -= removed;
    }
  }

  /** Send the first count held items as one message; they leave the queue only once it is sent. */
  #handOver(count: number, deliverAs: FabricMainAgentDelivery, triggerTurn: boolean, flushed: boolean): boolean {
    // smarty-dev#1826: an item that cannot be rendered fails every retry and, first in the queue,
    // holds every later followUp. It leaves the queue, with a report; the rest go. A failure of
    // Pi's queue itself keeps them all for the next boundary.
    const delivery: FabricMainAgentDelivery = flushed ? "followUp" : deliverAs;
    // Remove native-owned children from the candidate batch BEFORE render/handed
    // bookkeeping. Unrelated Fabric-only children still follow the ordinary path.
    for (let index = 0; index < Math.min(count, this.#held.length);) {
      const item = this.#held[index]!;
      if (this.#nativeItem(item).status === "none") { index++; continue; }
      this.#held.splice(index, 1);
      this.#unverified.push(item);
      count--;
    }
    if (count <= 0) { this.#trySave(); return false; }
    for (let index = 0; index < Math.min(count, this.#held.length);) {
      const item = this.#held[index]!;
      try {
        agentMessageBlock(item, delivery);
        index++;
      } catch (error) {
        this.#consume(this.#held.splice(index, 1)[0]!);
        count--;
        diagnostics.warn(
          "src/main-agent.ts",
          `[pi-fabric] dropped undeliverable followUp ${item.id} from ${String(item.from?.id)}: ` +
            (error instanceof Error ? error.message : String(error)),
        );
      }
    }
    count = Math.min(count, this.#held.length);
    if (count <= 0) { this.#trySave(); return true; }
    // A turn has one sender. Keep legacy batching unchanged, and hand over only a homogeneous
    // FIFO prefix on capable hosts. Each successful prefix is journalled before the next send.
    if (this.supportsProvenance()) {
      const key = JSON.stringify(this.#provenance(this.#held[0]!));
      const different = this.#held.slice(0, count).findIndex(item => JSON.stringify(this.#provenance(item)) !== key);
      if (different > 0) count = different;
    }
    const batch = this.#held.slice(0, count);
    let deferred: boolean;
    try {
      deferred = deliverAs === "nextTurn" && this.#deferToUser(batch[0]!);
      if (!deferred) this.#send(batch, deliverAs, triggerTurn, flushed);
    } catch {
      return false;                                      // kept; the next boundary or release retries
    }
    this.#held.splice(0, count);
    if (!deferred) for (const item of batch) item.handed = true;
    this.#sent.push(...batch);
    this.#trySave();
    return true;
  }

  /** Keep custody until a live boundary without granting a new wake on reload. */
  #retainCancelledWork(): void {
    if (!this.#held.length || this.#providerFailed) return;
    for (const item of this.#held) {
      item.deliverAs ??= "followUp";
      item.triggerTurn = false;
    }
    this.#trySave();
  }

  #wakeWhenIdle(): void {
    // Pi leaves its busy state only after every handler of the event has finished, which can
    // take any time (review/astra F2 on pi-fabric#102): wait for idle, not one tick. A release
    // or a new run ends the wait; a cancelled or failed operation releases without a run.
    // Armed with nothing held too: a followUp can arrive while a later handler still runs.
    // Only an operation whose abort signal Fabric saw, and that was not aborted, wakes Main: a
    // cancel stops the wait at once, before Main is idle, and its followUps wait (appended by
    // session_compact_failed, or held for the next run). Without the signal, success is unknown.
    // Completion transfers idle authority from the generic waiter to this signal.
    this.#stopWake();
    const operation = this.#operation;
    // Retain cancellation evidence while later completion handlers still run.
    this.#wake = setInterval(() => {
      if (this.#contextRetired()) return;
      // Drain-off uses #closed to stop holding, not to end a manual operation. Close
      // itself cancels this timer; only the real idle boundary retires its signal.
      if (!this.#context || !operation?.signal || operation.signal.aborted) {
        if (this.#operation === operation) {
          // Some hosts finish a late cancel without a failure notification.
          if (operation?.kind === "compact" && isCompactionCancelled(operation.signal)) this.#retainCancelledWork();
          this.#stopOperation();
        }
        this.#stopWake();
      } else if (this.#context?.isIdle() && !promptPending(this.#context)) {
        if (this.#operation === operation) this.#stopOperation();
        this.#held.length ? this.#release(true) : this.#stopWake();
        this.#armProviderDeadTimer();                      // the operation's idle edge; no-op unless pending
      }
    }, 25);
    this.#wake.unref?.();
  }

  #wakeAfterPreflight(): void {
    // Handled input and failed validation clear isPromptPending without any run/settle
    // event. Observe that completion only after admission is journalled. If a run starts,
    // leave FIFO delivery to its boundaries; halt/reload/close cancel this waiter too.
    if (this.#preflightWake || this.#wake) return;
    // Cancelled /tree emits no completion event. Its cancellation predates this
    // new wait even if Pi is busy again. At idle a cancelled compaction has ended too.
    // A signal that aborts after capture still vetoes its own deferred wake.
    if (isCompactionCancelled(this.#operation?.signal) &&
      (this.#operation?.kind === "tree" || this.#context?.isIdle())) this.#stopOperation();
    const operation = this.#operation;
    let idlePendingSince: number | undefined;
    this.#preflightWake = setInterval(() => {
      if (this.#contextRetired()) return;
      // Read the LIVE operation too: a /tree or compaction that starts after this waiter armed
      // and is then cancelled emits no completion; its followUps wait for the next run.
      if (isCompactionCancelled(operation?.signal) || isCompactionCancelled(this.#operation?.signal)) { this.#stopWake(); return; }
      const ctx = this.#context;
      // A no-run preflight may also leave an async compaction handler finishing. Busy
      // alone is not proof of agent_start; that event explicitly cancels this waiter.
      if (ctx && !ctx.isIdle()) { idlePendingSince = undefined; return; }
      if (ctx && promptPending(ctx)) {
        // A late handoff can enter Pi's native followUp queue after its loop has ended
        // (#21672). No further event clears promptPending: start a DISTINCT turn, never
        // resend the payload. Pi then drains the original queue at the end of that loop.
        idlePendingSince ??= Date.now();
        const boundMs = this.#stallS > 0 ? this.#stallS * 1000 : NATIVE_PROMPT_STALL_FALLBACK_MS;
        if (Date.now() - idlePendingSince < boundMs) return;
        // A newer operation owns this idle edge: its completion (session_tree / compact) wakes Main.
        if (this.#halted || this.#operation !== operation || ctx.signal?.aborted || this.#reloading || this.#suspended ||
          this.#runRecoverySuppressed || this.#providerHeld() || this.#providerAttemptInFlight ||
          (this.#inboxFence && !this.#inboxFence.active())) return;
        this.#stopWake(); // One attempt; agent_start and normal boundaries own delivery now.
        try {
          // Pi 1.1.0 extensions.md:88 points to this public sendMessage contract;
          // agent-session.js:1775-1780 documents triggerTurn while not streaming.
          sendFabricMessage(this.pi, {
            customType: "pi-fabric-followup-wake", display: false,
            content: "Continue to process the queued follow-up messages. Fabric detected an idle session whose native prompt queue did not drain.",
          }, { deliverAs: "followUp", triggerTurn: true });
        } catch { this.#wakeAfterPreflight(); }
        return;
      }
      if (ctx) this.#release(true); // #send retains owner/provider vetoes.
      else this.#stopWake();
      this.#armProviderDeadTimer();                        // the preflight's idle edge; no-op unless pending
    }, 25);
    this.#preflightWake.unref?.();
  }

  /**
   * smarty-dev#8881: AgentSession.dispose() and session replacement invalidate the bound ctx without
   * session_shutdown, and every getter then throws. A timer that finds it stale suspends the drain as
   * a native session switch does (prepareReload: admission only journals) and stops every loop; a
   * later live attachFollowUpDrain resumes from the journal.
   */
  #contextRetired(): boolean {
    const ctx = this.#context;
    if (!ctx || extensionContextLive(ctx)) return false;
    this.prepareReload();
    this.#stopOperation();
    this.#stopProviderDeadTimer();
    return true;
  }

  #stopOperation(): void {
    // Retire only operation-owned completion polling, not an unrelated preflight
    // waiter or provider deadline. Terminal boundaries cancel those explicitly.
    if (this.#wake) clearInterval(this.#wake);
    this.#wake = undefined;
    this.#operation = undefined;
  }

  // pi.sendMessage returns void: a pre-start rejection is reported to the SDK's error
  // listener, not to the extension, and has no settle. Reconcile at the next admission,
  // never on elapsed time; an alarmed probe Pi went busy for is also watched (#watchProbeAdmission).
  // Once agent_start fired, only the run's own boundaries count.
  #checkProviderAdmission(): void {
    const ctx = this.#context as (ExtensionContext & { isSettling?: () => boolean }) | undefined;
    const attempt = this.#providerAttempt;
    if (attempt?.phase !== "starting" || !ctx || !this.#bindingsLive || ctx.signal ||
      !ctx.isIdle() || promptPending(ctx) || ctx.hasPendingMessages?.() !== false) return;
    const settling = ctx.isSettling?.();
    if (settling === true) return;
    // Busy for this send, idle again and never started: confirmed, whatever the host reports.
    if (settling !== false && !attempt.preparing) {
      // Pi 1.1 reports idle and no pending messages even for a trigger deferred until
      // agent_settled returns. Let distinct work proceed, but leave the original in
      // the handed journal: without a settlement signal we cannot safely resend it.
      this.#endProviderAttempt();
      return;
    }
    this.#rejectProviderAttempt(attempt);
  }

  /** Pi rejected this attempt before its run started: its batch goes back to the front of the hold. */
  #rejectProviderAttempt(attempt: { phase: "starting"; items: readonly HeldAgentMessage[] }): void {
    this.#stopProbeAdmissionWatch();
    // Only this handoff failed. Other sent items (notably nextTurn) may still belong
    // to Pi. As in #reconcile, even a memory-only entry rules out a second send.
    const delivered = this.#refreshDelivered(true);
    const seen = this.#inMemory();
    const rejected = attempt.items.filter(item => this.#sent.includes(item) && !delivered.has(item.id) &&
      !seen.has(item.id) && this.#nativeItem(item).status === "none");
    if (rejected.length) {
      for (const item of rejected) {
        this.#sent.splice(this.#sent.indexOf(item), 1);
        delete item.handed;
      }
      this.#held.unshift(...rejected);
      this.#recheckCompactionHold();
      this.#trySave();
    }
    this.#endProviderAttempt();
    // Restore the originals as context in both drain modes. Only a new admission (or an alarmed
    // hold's next probe) can trigger a turn, subject to the usual owner and delivery policy.
    if (rejected.length) this.#release(false);
  }

  /**
   * An alarmed probe has no next admission to reconcile it: with nothing more delivered, a probe Pi
   * rejects while preparing its run would leave the attempt starting and the hold without a next
   * probe. Pi 1.10 reports that rejection only to the SDK host (send_message), without agent_start
   * or a settle, but it went busy for the send at idle and returns to idle without starting the run.
   * Watch for that return (as the drain's 25 ms idle waiters do), not for elapsed time. A send Pi
   * defers until settlement ends stays idle, and is never watched; agent_start, owner input, reload
   * and close end the watch. An operator halt does not: the reconciled probe then stays unscheduled.
   */
  #watchProbeAdmission(): void {
    const attempt = this.#providerAttempt;
    const ctx = this.#context;
    if (attempt?.phase !== "starting" || this.#providerDead?.phase !== "alarmed" || !ctx || ctx.isIdle()) return;
    attempt.preparing = true;
    this.#stopProbeAdmissionWatch();
    this.#probeAdmissionWatch = setInterval(() => {
      // closeFollowUpDrain stops this watch; #closed alone only disables the busy drain (flushMs 0).
      if (this.#providerAttempt !== attempt || this.#reloading || this.#contextRetired()) {
        this.#stopProbeAdmissionWatch();
        return;
      }
      const current = this.#context;
      if (!current || !current.isIdle() || promptPending(current)) return;
      this.#rejectProviderAttempt(attempt);
    }, 25);
    this.#probeAdmissionWatch.unref?.();
  }

  #stopProbeAdmissionWatch(): void {
    if (this.#probeAdmissionWatch) clearInterval(this.#probeAdmissionWatch);
    this.#probeAdmissionWatch = undefined;
  }

  /** Coordinate the one-shot recovery hook with the inbox's protected retry window. */
  providerRetryHold(): { until: number; hasWake: boolean; owned?: true } | undefined {
    // An alarmed hold owns recovery: its probe (or owner input) is the only next provider request.
    // When a failed probe took the last held batch, the next probe continues that turn (smarty-dev#25671).
    if (this.#providerDead?.phase === "alarmed") return { until: this.#providerRetryAt, hasWake: this.#hasHeldWake(), owned: true };
    if (!this.#providerRateLimited || !this.#providerFailed || this.#providerDead) return undefined;
    return { until: this.#providerRetryAt, hasWake: this.#providerAttemptInFlight || this.#hasHeldWake() };
  }

  #providerBackoffActive(): boolean {
    return this.#providerFailed && Date.now() < this.#providerRetryAt;
  }

  #recordProviderFailure(stage: "turn" | "settle" | "compaction" = "settle", failure?: ProviderErrorClass): void {
    // A late failure (a failed probe) cannot lift an alarmed hold or alarm again: it waits one more
    // re-probe interval. A human compaction can still earn probation.
    if (this.#providerDead?.phase === "alarmed") {
      this.#providerTurnFailed = stage === "turn";
      this.#noteProbeRetryAfter(failure);
      this.#armProviderProbe();
      return;
    }
    // A retryable failure (even after a non-retryable incident's compaction) is backoff again.
    this.#clearProviderDead();
    this.#providerAttempt = undefined;
    this.#stopProviderWake();
    if (stage !== "settle" || !this.#providerFailureRecorded) {
      // Hold immediately, but native retries may emit several turn_end/agent_start events
      // before one settlement. Refresh the same deadline from the latest failed request;
      // only the failed run (or a failed compaction) spends a step of Main's backoff.
      const failures = Math.min(this.#providerFailures + 1, 6);
      if (stage !== "settle" || !this.#providerTurnFailed) {
        const now = Date.now();
        const rateLimitedUntil = this.#providerRateLimited && this.#providerRetryAt > now ? this.#providerRetryAt : 0;
        const delay = failure?.backoff === "connection" ? CONNECTION_BACKOFF_MS
          : Math.min(PROVIDER_BACKOFF_BASE_MS * 2 ** (failures - 1), MAIN_PROVIDER_BACKOFF_CAP_MS);
        this.#providerRateLimited = failure?.backoff === "rate-limit" || failure?.retryAfterMs !== undefined || rateLimitedUntil !== 0;
        this.#providerConnectionHold = stage === "turn" && failure?.backoff === "connection";
        this.#providerRetryAt = Math.max(rateLimitedUntil, now + Math.max(delay, failure?.retryAfterMs ?? 0));
      }
      if (stage !== "turn") {
        this.#providerFailures = failures;
        this.#providerFailureRecorded = true;
      }
    }
    this.#providerTurnFailed = stage === "turn";
    this.#providerFailed = true;
    this.#stopWake();
    this.#scheduleProviderWake();
    if (this.#providerStateDirty) this.#trySave(true);
  }

  #recoverProvider(resetFailures = true): void {
    const changed = this.#providerSnapshot() !== undefined;
    this.#clearProviderDead();
    this.#providerAttempt = undefined;
    this.#providerFailed = false;
    // Only a successful turn (not owner input) resets the unclassified-failure count.
    if (resetFailures) {
      this.#providerFailures = 0;
      this.#providerPeerWakeUsed = false;
      this.#unclassifiedFailures = 0;
      this.#unclassifiedSince = undefined;
      this.#unclassifiedAlarmed = false;
      this.#runUnclassified = false;
    }
    this.#providerRetryAt = 0;
    this.#providerRateLimited = false;
    this.#providerConnectionHold = false;
    this.#providerFailureRecorded = false;
    this.#providerTurnFailed = false;
    this.#stopProviderWake();
    if (changed) { this.#providerStateDirty = true; this.#trySave(true); }
  }

  /** Rebind the live controller without treating reload or owner input as provider success. */
  #resumeProviderAfterAttach(): void {
    if (this.#providerDead) {
      // A stale compaction callback must not advance the successor binding.
      this.#providerDead = { ...this.#providerDead };
      if (this.#providerDead.phase === "compacting" && !this.#halted) {
        // The old binding owns that compaction. Never grant another one on reload.
        // An explicit owner stop suppresses the recovery alarm across reload too.
        this.#raiseProviderDead("compaction-failed");
      }
    }
    this.#providerAttempt = this.#providerDead?.phase === "probation" && this.#providerDead.attemptStarted ? { phase: "running" } : undefined;
    this.#providerFailed = this.#providerDead !== undefined;
    this.#providerRetryAt = 0;
    this.#providerRateLimited = false;
    this.#providerConnectionHold = false;
    this.#providerTurnFailed = false;
    this.#providerFailureRecorded = this.#providerDead !== undefined;
    this.#providerReleaseUntil = undefined;
    this.#stopProviderWake();
    const dead = this.#providerDead;
    // A new binding waits one full re-probe interval; #armProviderDeadTimer below arms it.
    if (dead?.phase === "alarmed") this.#providerRetryAt = Math.max(Date.now() + MAIN_PROVIDER_DEAD_REPROBE_MS, dead.probeNotBefore ?? 0);
    if (dead && !this.#halted && !this.#context?.signal?.aborted) {
      // Attach releases replay synchronously: an expired pending step must hold before that release.
      // An already-admitted attempt owns its outcome, not the pending recovery deadline.
      if ((dead.phase === "recovering" || dead.phase === "probation") && !this.#providerAttemptInFlight &&
        dead.deadlineAt !== undefined && dead.deadlineAt <= Date.now()) {
        this.#raiseProviderDead("recovery-timeout");
      } else this.#armProviderDeadTimer();
    }
    if (this.#providerStateDirty) this.#trySave(true);
  }

  #hasHeldWake(): boolean {
    return this.#held.some(item => item.deliverAs !== "nextTurn" && (item.triggerTurn ?? true));
  }

  #scheduleProviderWake(): void {
    // #closed also means the ordinary busy drain is disabled. Backoff holds work in both modes.
    // A provider-dead incident schedules no timed retry while it recovers (smarty-dev#8742); once
    // alarmed, its next probe is due at #providerRetryAt (smarty-dev#25671).
    if ((this.#providerDead && this.#providerDead.phase !== "alarmed") || this.#providerWake || this.#providerAttemptInFlight || !this.#context || this.#reloading || this.#halted ||
      this.#context.signal?.aborted || (!this.#hasHeldWake() && !this.#probeUnanswered())) return;
    const until = this.#providerRetryAt;
    this.#providerReleaseUntil = until;
    this.#providerWake = setTimeout(() => {
      this.#providerWake = undefined;
      if (this.#contextRetired()) return;
      if (!this.#context || this.#reloading || this.#halted || this.#context.signal?.aborted) return;
      // A due probe waits for idle without polling: the edge that ends the busy state re-arms it
      // (#armProviderDeadTimer at agent_end, settle, compaction and the drain's idle waiters).
      if (this.#providerDead?.phase === "alarmed") {
        // Handled input or failed validation can end prompt preflight with no run or settle: the
        // preflight waiter observes that end and releases the one probe batch (#release).
        if (promptPending(this.#context)) { this.#wakeAfterPreflight(); return; }
        if (!this.#context.isIdle() || (this.#context as { isSettling?: () => boolean }).isSettling?.() === true) return;
        // Nothing held: the last probe took the held work into Pi's session. Continue that turn.
        if (!this.#hasHeldWake()) { this.#continueUnansweredProbe(); return; }
      }
      this.#release(true);
    }, Math.max(0, until - Date.now()));
    this.#providerWake.unref?.();
  }

  #stopProviderWake(): void {
    if (this.#providerWake) clearTimeout(this.#providerWake);
    this.#providerWake = undefined;

  }

  /**
   * Backoff, or a provider-dead incident that is not in its one post-compaction attempt. An alarmed
   * incident holds until its next probe is due (smarty-dev#25671).
   */
  #providerHeld(): boolean {
    const phase = this.#providerDead?.phase;
    if (phase === "alarmed") return this.#providerBackoffActive();
    return this.#providerBackoffActive() || (phase !== undefined && phase !== "probation");
  }

  /**
   * An alarmed hold's next probe: one re-probe interval from now (or the provider's Retry-After). The
   * timer runs only while a wake is held or a probe is unanswered. It releases the oldest held batch as
   * one attempt (#releaseQueue's single wake), or with nothing held continues the unanswered probe's
   * turn, so a still-dead provider costs one request per interval and a healthy one gets the queue in order.
   */
  #armProviderProbe(): void {
    if (this.#providerDead?.phase !== "alarmed") return;
    this.#providerAttempt = undefined;
    this.#providerFailed = true;
    // The provider's own retry deadline (Retry-After) outlasts a shorter interval, through settle too.
    this.#providerRetryAt = Math.max(Date.now() + MAIN_PROVIDER_DEAD_REPROBE_MS, this.#providerDead.probeNotBefore ?? 0);
    this.#providerReleaseUntil = undefined;
    this.#stopProviderWake();
    this.#scheduleProviderWake();
  }

  /** Alarmed, a probe went to Pi, and no turn has succeeded since (smarty-dev#25671). */
  #probeUnanswered(): boolean {
    return this.#providerDead?.phase === "alarmed" && this.#providerDead.probeUnanswered === true;
  }

  /**
   * A probe that took the last held batch failed: its work is in Pi's session, not the hold. The due
   * probe continues that turn, once per re-probe interval, as the post-compaction attempt does.
   */
  #continueUnansweredProbe(): void {
    if (!this.#probeUnanswered() || this.#providerAttemptInFlight) return;
    this.#providerReleaseUntil = undefined;
    this.#providerAttempt = { phase: "starting", items: [] };
    try {
      sendFabricMessage(this.pi, {
        customType: "pi-fabric-provider-retry", display: true,
        content: "Continue the interrupted turn: the provider failed while Fabric was checking whether it had recovered. This is Fabric's provider probe; it repeats at most once every few minutes until a turn succeeds.",
      }, { deliverAs: "followUp", triggerTurn: true });
    } catch (error) {
      diagnostics.warn("src/main-agent.ts", "[pi-fabric] provider probe continuation failed", error);
      this.#armProviderProbe();
      return;
    }
    this.#watchProbeAdmission();
  }

  /**
   * A provider attempt ended without a success or a classified failure: a retry veto, a refusal, an
   * abort, or a pre-start rejection. Only a successful turn ends an alarmed incident, so the alarm
   * stays and one more probe is armed; otherwise the attempt simply ends. The alarm is not permission
   * to resend a context the model refused, Pi vetoed or a caller aborted (retryContext false): that
   * ends the continuation, and only newly held work or owner input makes the next request. A
   * pre-start rejection never reached the provider, so its continuation stays.
   */
  #endProviderAttempt(retryContext = true): void {
    this.#stopProbeAdmissionWatch();
    const dead = this.#providerDead;
    if (dead?.phase !== "alarmed") { this.#recoverProvider(false); return; }
    if (!retryContext && dead.probeUnanswered) {
      delete dead.probeUnanswered;
      this.#providerStateDirty = true;
    }
    this.#armProviderProbe();
    if (this.#providerStateDirty) this.#trySave(true);
  }

  /** Keep a failed probe's explicit provider retry delay as the earliest next probe. */
  #noteProbeRetryAfter(failure: ProviderErrorClass | undefined): void {
    const dead = this.#providerDead;
    if (dead?.phase !== "alarmed" || !failure?.retryAfterMs) return;
    const until = Date.now() + failure.retryAfterMs;
    if (until <= (dead.probeNotBefore ?? 0)) return;
    dead.probeNotBefore = until;
    this.#providerStateDirty = true;
    this.#trySave(true);
  }

  #providerHoldReason(): string {
    const dead = this.#providerDead;
    if (!dead) {
      if (this.#providerAttemptInFlight) return "provider-retry in flight";
      return Date.now() < this.#providerRetryAt
        ? `provider-backoff until ${new Date(this.#providerRetryAt).toISOString()}`
        : "provider-retry waiting for idle";
    }
    const probe = this.#providerAttemptInFlight ? "provider probe in flight"
      : Date.now() >= this.#providerRetryAt ? "provider probe due at idle"
      : `held until provider probe at ${new Date(this.#providerRetryAt).toISOString()} or owner input`;
    const alarmed = dead.kind === "unclassified" ? `; ${dead.failures ?? UNCLASSIFIED_PROVIDER_DEAD_AFTER} failures in a row, ops alarmed, ${probe}`
      : `; ops alarmed, ${probe}`;
    const state = dead.phase === "alarmed" ? alarmed
      : dead.phase === "probation" ? "; retry after compaction in flight" : "; compacting once to recover";
    // Control acknowledgements carry a reason of at most 200 characters; a longer one is dropped,
    // which would turn this receipt back into a silent triggered:false. The label is built from
    // allowlisted tokens, so this bound is defence in depth.
    const label = providerDeadLabel(dead);
    const room = 200 - state.length;
    return `${label.length > room ? `${label.slice(0, room - 1)}…` : label}${state}`;
  }

  #notify(message: string, level: "info" | "warning", context = this.#context, onceKey?: string): void {
    if (level === "warning") diagnostics.warn("src/main-agent.ts", `[pi-fabric] ${message}`);
    try {
      if (!context?.hasUI) return;
      if (this.local && onceKey) notifyPrincipalDiagnosticOnce(this.pi, context, onceKey, message, level);
      else notifyDiagnostic(context, "src/main-agent.ts", message, level);
    } catch { /* diagnostics only */ }
  }

  /**
   * smarty-dev#8742: the provider rejected the request itself (an HTTP 4xx, or the gateway's
   * compaction_affinity_missing). Retrying the same context fails the same way, so this never
   * enters backoff: compact once at idle, allow one attempt, then alarm.
   */
  #recordNonRetryable(failure: ProviderErrorClass, context = this.#context): void {
    this.#providerTurnFailed = false;
    this.#providerAttempt = undefined;
    this.#stopProviderWake();
    const dead = this.#providerDead;
    const fields = {
      error: failure.short, ...(failure.status === undefined ? {} : { status: failure.status }),
      ...(failure.type === undefined ? {} : { type: failure.type }), ...(failure.code === undefined ? {} : { code: failure.code }),
    };
    if (dead?.phase === "probation") {
      // The incident becomes this classified rejection, whatever began it; still one alarm.
      delete dead.status; delete dead.type; delete dead.code; delete dead.failures;
      Object.assign(dead, { kind: "non-retryable" as const }, fields);
      this.#providerStateDirty = true;
      this.#raiseProviderDead("failed-after-compaction");
      return;
    }
    if (dead) {                                          // one incident, one recovery
      if (dead.phase === "alarmed") {                    // a failed probe waits one more interval
        this.#noteProbeRetryAfter(failure);
        this.#armProviderProbe();
      }
      return;
    }
    const error = failure.short;
    this.#providerDead = { kind: "non-retryable", ...fields, since: Date.now(), phase: "recovering", alarmed: false };
    // Hold peer wakes without a retry deadline: #providerHeld, never #providerBackoffActive.
    this.#providerFailed = true;
    this.#providerRetryAt = 0;
    this.#providerFailureRecorded = true;
    this.#providerReleaseUntil = undefined;
    this.#stopWake();
    this.#providerStateDirty = true;
    this.#notify(`Provider rejected Main's request as non-retryable (${error}); compacting once to recover`, "warning", context, "provider-non-retryable");
    this.#armProviderDeadTimer();
  }

  /**
   * At idle: run the one recovery compaction, or the one post-compaction attempt.
   *
   * Event-driven, never polled: a zero-delay tick leaves the emitting hook, while one non-rearming
   * five-minute last-resort alarm covers a pending recovery step. If Main is busy at the tick, the
   * next lifecycle edge retries it: agent_end, settle, compaction completion, session_tree, idle or
   * preflight waiters, or a newly held peer message. agent_start stops the tick; an admitted probation
   * attempt is already in flight and needs neither timer; owner input ends the incident.
   */
  #armProviderDeadTimer(): void {
    const phase = this.#providerDead?.phase;
    // An alarmed hold's probe timer: a no-op while armed, in flight, or with nothing held.
    if (phase === "alarmed") { this.#scheduleProviderWake(); return; }
    if (phase !== "recovering" && phase !== "probation") return;
    if (phase === "probation" && this.#providerAttemptInFlight) return;
    if (!this.#providerDeadDeadline) {
      if (this.#providerDead!.deadlineAt === undefined) {
        this.#providerDead!.deadlineAt = Date.now() + MAIN_PROVIDER_RECOVERY_TIMEOUT_MS;
        this.#providerStateDirty = true;
        this.#trySave(true);
      }
      this.#providerDeadDeadline = setTimeout(() => {
        this.#providerDeadDeadline = undefined;
        if (this.#contextRetired()) return;
        const dead = this.#providerDead;
        const ctx = this.#context;
        try {
          if (!dead || (dead.phase !== "recovering" && dead.phase !== "probation") || !ctx ||
            !this.#bindingsLive || this.#reloading || this.#halted || ctx.signal?.aborted) return;
        } catch {
          this.#contextRetired();
          return;
        }
        this.#raiseProviderDead("recovery-timeout");
      }, Math.max(0, this.#providerDead!.deadlineAt! - Date.now()));
      this.#providerDeadDeadline.unref?.();
    }
    if (this.#providerDeadTimer) return;
    this.#providerDeadTimer = setTimeout(() => {
      this.#providerDeadTimer = undefined;
      if (this.#contextRetired()) return;
      const dead = this.#providerDead;
      const ctx = this.#context;
      try {
        if (!dead || !ctx || !this.#bindingsLive || this.#reloading || this.#halted || ctx.signal?.aborted) return;
        // Busy: no re-arm here. The edge that ends this busy state calls back in.
        if (!ctx.isIdle() || promptPending(ctx) || (ctx as { isSettling?: () => boolean }).isSettling?.() === true) return;
      } catch {
        this.#contextRetired();
        return;
      }
      if (dead.phase === "recovering") this.#compactForRecovery(dead, ctx);
      else if (dead.phase === "probation") this.#attemptAfterCompaction();
    }, 0);
    this.#providerDeadTimer.unref?.();
  }

  #stopProviderDeadTimer(): void {
    if (this.#providerDeadTimer) clearTimeout(this.#providerDeadTimer);
    this.#providerDeadTimer = undefined;
  }

  #stopProviderDeadDeadline(): void {
    if (this.#providerDeadDeadline) clearTimeout(this.#providerDeadDeadline);
    this.#providerDeadDeadline = undefined;
  }

  #clearProviderDead(): void {
    if (this.#providerDead) this.#providerStateDirty = true;
    this.#providerDead = undefined;
    this.#stopProviderDeadTimer();
    this.#stopProviderDeadDeadline();
  }

  /** The same path a human /compact takes; compaction extensions may drop provider-bound blocks. */
  #compactForRecovery(dead: ProviderDeadState, ctx: ExtensionContext): void {
    this.#stopProviderDeadDeadline();
    dead.phase = "compacting";
    this.#providerStateDirty = true;
    this.#trySave(true);
    // smarty-dev#8881: Pi may deliver these callbacks after dispose() or session replacement. Only the
    // incident they were started for, through the still-live ctx they were started on, may advance it;
    // a stale ctx retires only a stale current binding (#contextRetired), never a live successor.
    const fresh = (): boolean => {
      if (!extensionContextLive(ctx)) { this.#contextRetired(); return false; }
      return this.#providerDead === dead && this.#bindingsLive && !this.#reloading;
    };
    const failed = (): void => {
      if (!fresh() || this.#halted || dead.phase !== "compacting") return;
      this.#raiseProviderDead("compaction-failed");
    };
    try {
      // Pi calls onComplete after its compaction state is cleared: the idle edge for the one attempt.
      ctx.compact({ onComplete: () => { if (fresh()) { this.#providerCompacted(); this.#armProviderDeadTimer(); } }, onError: failed });
    } catch {
      failed();
    }
  }

  /** A completed compaction ends the incident's compaction step; the work goes once. */
  #providerCompacted(): void {
    const dead = this.#providerDead;
    if (!dead || dead.phase === "probation") return;
    // A compaction after the alarm (a human /compact) earns one more attempt; no second alarm.
    dead.phase = "probation";
    delete dead.attemptStarted;
    dead.deadlineAt = Date.now() + MAIN_PROVIDER_RECOVERY_TIMEOUT_MS;
    this.#providerStateDirty = true;
    this.#trySave(true);
    this.#providerFailed = true;                         // #releaseQueue makes it ONE attempt
    this.#providerRetryAt = 0;
    this.#stopProviderDeadTimer();
    this.#armProviderDeadTimer();
  }

  #attemptAfterCompaction(): void {
    if (this.#providerAttemptInFlight) return;
    if (this.#held.some(item => item.deliverAs !== "nextTurn" && (item.triggerTurn ?? true))) {
      this.#release(true);                               // held work goes first, as one attempt
      if (this.#providerAttemptInFlight) this.#stopProviderDeadDeadline();
      return;
    }
    // Nothing held: the failed turn itself is the work. Continue it once, as #4012's retry does.
    this.#providerAttempt = { phase: "starting", items: [] };
    if (this.#providerDead) this.#providerDead.attemptStarted = true;
    this.#providerStateDirty = true;
    this.#trySave(true);
    try {
      sendFabricMessage(this.pi, {
        customType: "pi-fabric-provider-retry", display: true,
        content: "Continue the interrupted turn: the provider rejected the previous request as non-retryable, and Fabric compacted the session once to recover. This is Fabric's one automatic retry.",
      }, { deliverAs: "followUp", triggerTurn: true });
      this.#stopProviderDeadDeadline();
    } catch {
      this.#raiseProviderDead("failed-after-compaction");
    }
  }

  /**
   * smarty-dev#8742: a failed run whose error carried no status, body or known token. A network blip
   * stays on backoff; the UNCLASSIFIED_PROVIDER_DEAD_AFTER-th such settle in a row, with no
   * successful turn between, raises the provider-dead alarm instead of more silent backoff.
   */
  #countUnclassified(): boolean {
    if (!this.#runUnclassified) return false;
    this.#runUnclassified = false;
    const now = Date.now();
    if (this.#unclassifiedSince === undefined || now - this.#unclassifiedSince > UNCLASSIFIED_PROVIDER_FAILURE_WINDOW_MS) {
      this.#unclassifiedFailures = 0;
      this.#unclassifiedSince = now;
    }
    this.#unclassifiedFailures = Math.min(this.#unclassifiedFailures + 1, MAX_PERSISTED_UNCLASSIFIED_FAILURES);
    this.#providerStateDirty = true;
    this.#trySave(true);
    if (this.#unclassifiedFailures < UNCLASSIFIED_PROVIDER_DEAD_AFTER) return false;
    this.#providerAttempt = undefined;
    this.#stopProviderWake();
    this.#providerDead = { kind: "unclassified", error: "unclassified", failures: this.#unclassifiedFailures,
      since: this.#unclassifiedSince, phase: "alarmed", alarmed: this.#unclassifiedAlarmed };
    this.#providerFailed = true;
    this.#providerRetryAt = 0;
    this.#providerFailureRecorded = true;
    this.#providerReleaseUntil = undefined;
    this.#stopWake();
    this.#raiseProviderDead("unclassified-repeated");
    return true;
  }

  /**
   * Hold work, one loud alarm. Not terminal: while work is held, the provider is probed once per
   * MAIN_PROVIDER_DEAD_REPROBE_MS (smarty-dev#25671); owner input, a compaction or a successful turn ends it too.
   */
  #raiseProviderDead(cause: FabricMainProviderDeadEvent["cause"]): void {
    const dead = this.#providerDead;
    if (!dead) return;
    this.#stopProviderDeadTimer();
    this.#stopProviderDeadDeadline();
    dead.phase = "alarmed";
    this.#providerTurnFailed = false;
    this.#providerStateDirty = true;
    this.#armProviderProbe();
    if (dead.alarmed) { this.#trySave(true); return; }
    dead.alarmed = true;
    if (dead.kind === "unclassified") this.#unclassifiedAlarmed = true;
    this.#trySave(true);
    const why = cause === "compaction-failed" ? "the recovery compaction failed"
      : cause === "unclassified-repeated" ? `${dead.failures ?? UNCLASSIFIED_PROVIDER_DEAD_AFTER} provider failures in a row without an HTTP status or error body`
      : cause === "recovery-timeout" ? "the recovery step did not become runnable before its deadline"
      : "the one retry after compaction failed again";
    // Fixed text and allowlisted tokens only; the provider's own error text stays in the session log.
    const message = `${providerDeadLabel(dead)}: ${why}. The provider's error text is in the session log. Held peer messages stay journalled and ops.owner is alarmed; Fabric probes the provider every ${MAIN_PROVIDER_DEAD_REPROBE_MS / 60_000} min with the oldest held message, or send any input to resume now.`;
    this.#notify(message, "warning", this.#context, "provider-dead-terminal");
    try {
      this.onProviderDead?.({
        kind: dead.kind, error: dead.error, ...(dead.status === undefined ? {} : { status: dead.status }),
        ...(dead.type === undefined ? {} : { type: dead.type }), ...(dead.code === undefined ? {} : { code: dead.code }),
        ...(dead.failures === undefined ? {} : { failures: dead.failures }),
        since: new Date(dead.since).toISOString(), cause,
        held: this.#held.map(item => ({ id: item.id, from: item.from.id, sentAt: item.sentAt })),
      });
    } catch (error) {
      diagnostics.warn("src/main-agent.ts", "[pi-fabric] provider-dead alarm failed", error);
    }
  }

  /** Test/diagnostic view of the non-retryable incident (smarty-dev#8742). */
  get providerDeadState(): Readonly<ProviderDeadState> | undefined {
    return this.#providerDead === undefined ? undefined : { ...this.#providerDead };
  }

  #stopWake(): void {
    if (this.#wake) clearInterval(this.#wake);
    if (this.#preflightWake) clearInterval(this.#preflightWake);
    this.#wake = undefined;
    this.#preflightWake = undefined;
    this.#stopProviderWake();

  }

  #release(triggerTurn: boolean, closing = false): void {
    if (this.#reloading) return;
    if (!closing && triggerTurn && !this.#halted && !this.#context?.signal?.aborted && this.#context && promptPending(this.#context)) {
      this.#wakeAfterPreflight();
      return;
    }
    if (!closing && this.#providerAttemptInFlight && !this.#halted && !this.#context?.signal?.aborted) return;
    // An error settle must not downgrade a held wake into passive Pi context forever.
    if (!closing && this.#providerFailed && !this.#halted && !this.#context?.signal?.aborted &&
      (this.#providerHeld() || !triggerTurn)) {
      // A failed boundary must still reconcile reload replay as passive context. Holding
      // it until recovery would revive its saved wake permission at an unrelated settle.
      // Fresh peer wakes are different: leave them journalled for the provider retry.
      while (this.#held[0] && this.#replayed.has(this.#held[0].id)) {
        const first = this.#held[0];
        first.deliverAs ??= "followUp";
        first.triggerTurn = false;
        if (!this.#handOver(1, first.deliverAs, false, false)) break;
      }
      this.#stopProviderWake();
      if (!this.#held.length) this.#providerReleaseUntil = undefined;
      this.#scheduleProviderWake();
      return;
    }
    // Expiry is permission to retry, not proof that Pi can accept a new run.
    if (!closing && this.#providerFailed && triggerTurn && !this.#halted && !this.#context?.signal?.aborted &&
      this.#context && !this.#context.isIdle()) {
      this.#wakeAfterPreflight();
      return;
    }
    // FollowUps held for a compaction wake Main only once Pi has left that settle. While it
    // settles, Pi defers each triggered message to a run of its own, run after run, so a later
    // batch (or anything deferred between them, such as a peer steer) would run before or
    // inside an earlier one. After the settle, the first batch starts the run and the rest
    // queue behind it in order; if a deferred run starts first, its boundaries take the whole
    // queue in order (agent_start clears the hold; #wakeAfterSettle then stops). A halt or cancel starts no
    // run: everything goes as passive context, as before.
    if (this.#compactionHold) {
      if (!closing && triggerTurn && !this.#halted && !this.#context?.signal?.aborted && settling(this.#context)) {
        this.#wakeAfterSettle();
        return;
      }
      this.#compactionHold = false;
      this.#stopSettleWake();
    }
    this.#stopWake();
    const until = !closing && triggerTurn && !this.#halted && !this.#context?.signal?.aborted
      ? this.#providerReleaseUntil : undefined;
    const before = until === undefined ? [] : this.#held.map(item => item.id);
    this.#releaseQueue(triggerTurn, !closing && this.#providerFailed && triggerTurn && !this.#halted && !this.#context?.signal?.aborted);
    if (until !== undefined) {
      const remaining = new Set(this.#held.map(item => item.id));
      const messageIds = before.filter(id => !remaining.has(id));
      if (!this.#held.length) this.#providerReleaseUntil = undefined;
      if (messageIds.length) this.onProviderWakeReleased?.({ until: new Date(until).toISOString(), messageIds });
    }
  }

  #releaseQueue(triggerTurn: boolean, singleWake = false): void {
    // In byte/provenance-bounded messages, oldest first; a failed send keeps the rest.
    while (this.#held.length) {
      const first = this.#held[0]!;
      const deliverAs = first.deliverAs ?? "followUp";
      const wake = triggerTurn && (first.triggerTurn ?? true);
      let count = 1;
      if (first.deliverAs === undefined) {
        count = 0;
        let bytes = 0;
        while (count < this.#held.length && count < FOLLOW_UP_LIMITS.batchItems && this.#held[count]!.deliverAs === undefined) {
          bytes += itemBytes(this.#held[count]!);
          if (count > 0 && bytes > FOLLOW_UP_LIMITS.batchBytes) break;
          count++;
        }
      }
      // Pi immediately consumes queued followUps even after an error. Keep every later
      // batch in Fabric until this attempt succeeds or records its next failure deadline.
      const attempt = singleWake && wake && deliverAs !== "nextTurn";
      if (!this.#handOver(count, deliverAs, wake, false) || attempt) return;
    }
  }

  #deferToUser(item: HeldAgentMessage): boolean {
    if (!this.#userTurnBound || item.deliverAs !== "nextTurn") return false;
    // A replay cannot erase earlier handoff evidence on a sealed native source.
    if (item.handed) this.#assertNativeAdmission();
    item.triggerTurn = false;
    delete item.handed;
    return true;
  }

  #provenance(item: HeldAgentMessage): FabricTurnProvenance | undefined {
    // A replay not held by Pi is its first receipt, not a fresh sender admission.
    const admitted = item.provenance;
    return admitted ? { ...admitted, sender: { ...admitted.sender }, via: this.#replayed.has(item.id) ? "replay" : admitted.via } : undefined;
  }

  #send(
    items: HeldAgentMessage[],
    deliverAs: FabricMainAgentDelivery,
    triggerTurn: boolean,
    flushed: boolean,
    peerSteer = false,
  ): boolean | undefined {
    items = items.filter(item => !this.#inboxFence || this.#inboxFence.owns(item.id));
    if (this.#reloading || !items.length || (this.#inboxFence && !this.#inboxFence.active())) return false;
    this.#assertNativeAdmission();
    if (items.some(item => this.#nativeItem(item).status !== "none")) {
      throw new Error("Native recovery owns this carrier; Fabric must not send it");
    }
    const interrupt = this.#context?.isIdle() === true && items.every(item => this.#interrupts.has(item.id));
    triggerTurn &&= (peerSteer || !this.#halted) && !this.#providerHeld() && (!this.#context?.signal?.aborted || interrupt);
    // Capture the actual handoff decision before native admission, not at delayed
    // confirmation. A previously triggered handoff must not be relabelled by a later halt.
    if (this.#halted && !peerSteer) for (const item of items) item.deliveryReason = "operator-halt";
    // Persist a downgraded explicit replay policy, including handoffs retried after a later reload.
    if (!triggerTurn) for (const item of items) if (item.deliverAs !== undefined) item.triggerTurn = false;
    // Retry this barrier even if an earlier save failed after mutating the item.
    if (this.#journal && items.some(item => item.deliveryReason === "operator-halt")) this.#save();
    // Each item keeps its own delivery mark: a flushed batch goes in as a steer, but it holds followUps.
    const delivery: FabricMainAgentDelivery = flushed ? "followUp" : deliverAs;
    const blocks = items.map((item) => agentMessageBlock(item, delivery));
    const itemDetails = (item: HeldAgentMessage) => {
      // Use the same native shape admission charged, including synthesized work claims.
      const data = nativeItemData(item);
      return {
        id: item.id,
        from: item.from,
        delivery,
        sentAt: new Date(item.sentAt).toISOString(),
        ...(item.chain === undefined ? {} : { chain: item.chain, generation: item.generation }),
        ...(data === undefined ? {} : { data }),
        ...(item.deliveryId === undefined ? {} : { deliveryId: item.deliveryId }),
        ...(item.inboxEventId === undefined ? {} : { inboxEventId: item.inboxEventId }),
        ...(item.inboxTopic === undefined ? {} : { inboxTopic: item.inboxTopic }),
        ...(item.inboxKey === undefined ? {} : { inboxKey: item.inboxKey }),
        ...(item.supersedes?.length ? { supersedes: item.supersedes } : {}),
        ...(item.deliveryReason === "operator-halt" ? { deliveryReason: item.deliveryReason } : {}),
      };
    };
    const first = items[0]!;
    const provenance = this.#provenance(first);
    const options = { deliverAs, triggerTurn };
    const triggered = !triggerTurn || deliverAs === "nextTurn" ? false : this.#context?.isIdle();
    const nativeMessage =
      fabricWakeMessage(this.pi, {
        customType: "pi-fabric-agent-message",
        content: [
          ...(flushed
            ? [this.#flushAll
              ? `${items.length} follow-up message(s) sent while you were busy, delivered at the tool boundary after a capped agents.wait. Oldest first; each is a followUp, not a steer.`
              : `${items.length} follow-up message(s) sent while you were busy, delivered at a tool boundary after waiting ${Math.round(this.#flushMs / 1000)} s or more. Oldest first; each is a followUp, not a steer.`]
            : []),
          ...blocks,
        ].join("\n\n"),
        display: true,
        details: {
          ...itemDetails(first),
          ...(items.length > 1 ? { id: randomUUID(), items: items.map(itemDetails) } : {}),
          ...(items.some((item) => item.inboxReceipts?.length)
            ? { receipts: items.flatMap((item) => item.inboxReceipts ?? []) } : {}),
          triggerTurn,
          ...(flushed ? { flushed: true } : {}),
        },
      }, options, items.flatMap<FabricWakeCause | { cause: "unattributed" }>(item => this.#replayed.has(item.id) &&
        (!item.provenance || item.unattributedOnReplay === true)
        ? [{ cause: "unattributed" as const }]
        : item.wakeCauses ?? [item.wakeCause ?? mainWakeCause(item.from, item.source, delivery,
          item.admissionTopic, item.admissionKey ?? item.deliveryId)]));
    // Both a fresh delivery winning the deadline and a released batch reserve the one
    // attempt here, before Pi can synchronously emit agent_start.
    const triggering = triggerTurn && deliverAs !== "nextTurn";
    const attempt = triggering && this.#providerFailed;
    const deferred = triggering && settling(this.#context);
    if (attempt) this.#providerAttempt = { phase: "starting", items };
    try {
      this.pi.sendMessage(nativeMessage, provenance ? fabricProvenanceOptions(this.pi, options, provenance) : options);
    } catch (error) {
      if (attempt) this.#providerAttempt = undefined;
      throw error;
    }
    // Pi defers triggering sends during agent_settled without counting them in
    // hasPendingMessages(). This includes direct steers even when no FIFO was held.
    if (deferred) this.#yieldCompactionTo(items, true);
    if (attempt && this.#providerDead?.phase === "alarmed" && !this.#providerDead.probeUnanswered) {
      // The probe's work is in Pi's session now: until a turn succeeds, the hold continues it.
      this.#providerDead.probeUnanswered = true;
      this.#providerStateDirty = true;
      this.#trySave(true);
    } else if (attempt && this.#providerDead && this.#providerDead.phase !== "alarmed") {
      this.#providerDead.attemptStarted = true;
      this.#stopProviderDeadDeadline();
      this.#providerStateDirty = true;
      this.#trySave(true);
    }
    // Sent at idle: watch an alarmed probe's run preparation for a rejection with no settle.
    if (attempt && triggered === true && this.#providerDead?.phase === "alarmed") this.#watchProbeAdmission();
    // Observe a busy handoff even if no later delivery or settle event arrives to arm
    // the waiter. The queued payload itself remains exclusively in Pi's custody.
    if (this.#bindingsLive && triggerTurn && deliverAs === "followUp" && triggered === false && this.#context && promptPending(this.#context)) {
      this.#wakeAfterPreflight();
    }
    return triggered;
  }
}
