import type { AgentMessage, StreamFn } from "@earendil-works/pi-agent-core";
import type {
  CompactionResult,
  ExtensionAPI,
  ExtensionContext,
  SessionBeforeCompactEvent,
  SessionBeforeCompactResult,
  SessionBeforeTreeEvent,
  SessionEntry,
} from "@earendil-works/pi-coding-agent";
import { notifyDiagnostic } from "../core/diagnostics.js";
import { acceptCompactionCut, acceptSummaryBounds } from "../verified/policy.js";
import { calculateContextTokens, DEFAULT_COMPACTION_SETTINGS, estimateTokens } from "../core/token-math.js";
import { applyContextEdits, buildSessionContext, sessionEntryToContextMessages } from "../core/session-context.js";
import { clipUtf8, MAX_SUMMARY_BYTES, utf8Bytes } from "./bounds.js";
import { nativeCompactionClaimed } from "./native-owner.js";
import { KEPT_TAIL_TOOL_RESULT_MAX_BYTES, modelCompactionKey, registerKeptTailClaim } from "./threshold.js";
import { recordCompactionDecline } from "./cancellation.js";
import { NO_BUILTIN_ENRICHERS, runEnrichers, type CompactionEnricher } from "./enrichers.js";
import { compileFabricBranchSummary } from "./branch-summary.js";
import {
  decodeCompactionInstructions,
  type CompactionInstructionDecodeError,
  type CompactionInstructionPolicy,
} from "./instructions.js";
import { countErasedThinkingBlocks, isPiCustomMessageEntry, normalizeEntries } from "./normalize.js";
import {
  projectWithMetadata,
  type ProjectionOmittedCounts,
  type Sections,
} from "./projections.js";
import { CARRY_FORWARD_HEADER, renderSummaryWithMetadata, SUMMARY_SECTIONS } from "./render.js";
import { carryRequestLines, latestCarryItems } from "./carry.js";

type CompactionEngine = "pi" | "fabric";

interface LiveEntry {
  entry: SessionEntry;
  branchIndex: number;
  turnBoundary: boolean;
  cutPoint: boolean;
  estimatedTokens: number;
  message?: {
    role?: unknown;
    content?: unknown;
    toolCallId?: unknown;
  };
}

interface CallResultSpan {
  first: number;
  last: number;
  hasCall: boolean;
  hasResult: boolean;
}

export interface FabricCompactionBudget {
  contextWindow?: number;
  targetContextRatio?: number;
  reserveTokens: number;
  keepRecentTokens: number;
  /** A live continuation, unlike a handoff, still needs its pending tool exchange. */
  protectLastToolGroup?: boolean;
  /** False for a new executor: source-model usage does not calibrate its context. */
  calibrateUsage?: boolean;
}

type FabricCompactionBindingConstraint =
  | "continuity"
  | "occupancy"
  | "reserve"
  | "reduction";

export interface FabricCompactionBudgetDetails {
  strategy: "adaptive" | "continuity";
  contextWindow: number;
  targetContextRatio: number;
  targetContextTokens: number;
  reserveTokens: number;
  keepRecentTokens: number;
  rawTokensBefore: number;
  tokenScale: number;
  fixedOverheadTokens: number;
  retainedRawTokens: number;
  projectedTokensAfter: number;
  continuityTargetTokens?: number;
  occupancyCeilingTokens?: number;
  safeCeilingTokens?: number;
  reductionCeilingTokens?: number;
  rawTailTokenBudget?: number;
  bindingConstraint?: FabricCompactionBindingConstraint;
}

interface ContinuityCutPlan {
  contextWindow: number;
  targetContextRatio: number;
  targetContextTokens: number;
  reserveTokens: number;
  keepRecentTokens: number;
  rawTokensBefore: number;
  tokenScale: number;
  fixedOverheadTokens: number;
  continuityTargetTokens: number;
  occupancyCeilingTokens: number;
  safeCeilingTokens: number;
  reductionCeilingTokens: number;
  rawTailTokenBudget: number;
  bindingConstraint: FabricCompactionBindingConstraint;
}

const SUMMARY_RAW_TOKEN_BUDGET = Math.ceil(MAX_SUMMARY_BYTES / 4);
const HARD_CEILING_SAFETY_RATIO = 0.9;
const MAX_PRECOMPACTION_RATIO = 0.95;
// An overflow rejection proves the provider's effective window is below the
// failed request size, so the observation is stronger evidence than the
// advertised (possibly proxy-inflated) model window. The haircut absorbs the
// removed error message and estimator slop.
const OVERFLOW_WINDOW_EVIDENCE_RATIO = 0.9;

const isMessageEntry = (entry: SessionEntry): entry is Extract<SessionEntry, { type: "message" }> =>
  entry.type === "message";

const isHiddenEmptyCustom = (message: unknown): boolean => {
  if (!message || typeof message !== "object") return false;
  const candidate = message as { role?: unknown; display?: unknown; content?: unknown };
  if (candidate.role !== "custom" || candidate.display !== false) return false;
  const content = candidate.content;
  return content === "" || (Array.isArray(content) && content.length === 0);
};

const toolCallIdsOf = (message: { content?: unknown }): string[] => {
  const content = message.content;
  if (!Array.isArray(content)) return [];
  const ids: string[] = [];
  for (const part of content) {
    if (!part || typeof part !== "object" || !("type" in part) || part.type !== "toolCall") continue;
    const id = (part as { id?: unknown }).id;
    if (typeof id === "string") ids.push(id);
  }
  return ids;
};

const contextMessages = (entry: SessionEntry): ReturnType<typeof sessionEntryToContextMessages> => {
  try {
    return sessionEntryToContextMessages(entry);
  } catch {
    return [];
  }
};

const findLastCompaction = (entries: SessionEntry[]): { index: number; firstKeptEntryId: string } | undefined => {
  for (let index = entries.length - 1; index >= 0; index--) {
    const entry = entries[index]!;
    if (entry.type === "compaction") {
      return { index, firstKeptEntryId: entry.firstKeptEntryId };
    }
  }
  return undefined;
};

const collectContextEntries = (entries: SessionEntry[], startIndex: number): LiveEntry[] => {
  const contextEntries: LiveEntry[] = [];
  for (let index = Math.max(0, startIndex); index < entries.length; index++) {
    const entry = entries[index]!;
    if (entry.type === "compaction") continue;
    // Prompt/tool checkpoints are replayed by Pi, not continuity content. They
    // must not create a fictitious prefix before the first user-message span.
    if (isMessageEntry(entry) && entry.message.role === "system") continue;
    if (entry.type === "custom_message" && !isPiCustomMessageEntry(entry)) continue;
    if (isMessageEntry(entry) && isHiddenEmptyCustom(entry.message)) continue;
    const messages = contextMessages(entry);
    if (messages.length === 0) continue;
    const roles = messages.map((message) => message.role);
    const rawMessage = isMessageEntry(entry)
      ? entry.message as NonNullable<LiveEntry["message"]>
      : undefined;
    contextEntries.push({
      entry,
      branchIndex: index,
      turnBoundary: roles.some((role) =>
        role === "user"
        || role === "custom"
        || role === "bashExecution"
        || role === "branchSummary"
        || role === "compactionSummary"),
      cutPoint: roles.some((role) => role !== "toolResult"),
      estimatedTokens: messages.reduce((total, message) => total + estimateTokens(message), 0),
      ...(rawMessage ? { message: rawMessage } : {}),
    });
  }
  return contextEntries;
};

const collectLive = (entries: SessionEntry[]): LiveEntry[] => {
  const last = findLastCompaction(entries);
  if (!last) return collectContextEntries(entries, 0);
  if (last.firstKeptEntryId) {
    const keptIndex = entries.findIndex((entry) => entry.id === last.firstKeptEntryId);
    if (keptIndex >= 0) return collectContextEntries(entries, keptIndex);
  }
  return collectContextEntries(entries, last.index + 1);
};

const previousBoundaryAtOrBefore = (live: LiveEntry[], branchIndex: number): number => {
  for (let index = live.length - 1; index >= 0; index--) {
    const item = live[index]!;
    if (item.branchIndex <= branchIndex && item.turnBoundary) return index;
  }
  return -1;
};

const lastBoundaryIndex = (live: LiveEntry[]): number => {
  for (let index = live.length - 1; index >= 0; index--) {
    if (live[index]!.turnBoundary) return index;
  }
  return -1;
};

const callResultSpans = (entries: SessionEntry[]): Map<string, CallResultSpan> => {
  const spans = new Map<string, CallResultSpan>();
  const record = (id: string, index: number, kind: "call" | "result"): void => {
    if (!id) return;
    const span = spans.get(id) ?? {
      first: index,
      last: index,
      hasCall: false,
      hasResult: false,
    };
    span.first = Math.min(span.first, index);
    span.last = Math.max(span.last, index);
    if (kind === "call") span.hasCall = true;
    else span.hasResult = true;
    spans.set(id, span);
  };
  for (let index = 0; index < entries.length; index++) {
    const entry = entries[index]!;
    if (!isMessageEntry(entry)) continue;
    const message = entry.message as NonNullable<LiveEntry["message"]>;
    for (const id of toolCallIdsOf(message)) record(id, index, "call");
    if (message.role === "toolResult" && typeof message.toolCallId === "string") {
      record(message.toolCallId, index, "result");
    }
  }
  return spans;
};

const spanCrosses = (span: CallResultSpan, boundaryIndex: number): boolean =>
  span.hasCall
  && span.hasResult
  && span.first < boundaryIndex
  && span.last >= boundaryIndex;

const closureSafe = (spans: Map<string, CallResultSpan>, boundaryIndex: number): boolean =>
  [...spans.values()].every((span) => !spanCrosses(span, boundaryIndex));

// Only an unanswered call at the tip of the edited projection needs replay.
// Never search through a later reply or a new turn for a historical call.
const activeToolGroup = (live: LiveEntry[]): number => {
  let index = live.length - 1;
  while (index >= 0 && live[index]!.message?.role === "toolResult") index--;
  const message = live[index]?.message;
  if (message?.role !== "assistant" || !toolCallIdsOf(message).length) return -1;
  // Pi replays a contiguous suffix. Close backwards over overlapping groups.
  const spans = callResultSpans(live.map(item => item.entry));
  while (index > 0 && (!live[index]!.cutPoint || !closureSafe(spans, index))) index--;
  return index;
};

const closeCut = (
  branchEntries: SessionEntry[],
  live: LiveEntry[],
  candidateLiveIndex: number,
): number => {
  const spans = callResultSpans(branchEntries);
  let liveIndex = candidateLiveIndex;
  while (liveIndex > 0) {
    const boundaryIndex = live[liveIndex]!.branchIndex;
    let earliestCrossing = boundaryIndex;
    for (const span of spans.values()) {
      if (spanCrosses(span, boundaryIndex)) {
        earliestCrossing = Math.min(earliestCrossing, span.first);
      }
    }
    if (earliestCrossing === boundaryIndex) return liveIndex;
    const closed = previousBoundaryAtOrBefore(live, earliestCrossing);
    if (closed < 0 || closed >= liveIndex) return 0;
    liveIndex = closed;
  }
  return 0;
};

export const rawContextTokens = (branchEntries: SessionEntry[]): number =>
  buildSessionContext(branchEntries).messages.reduce(
    (total, message) => total + estimateTokens(message),
    0,
  );

interface UsageCheckpoint {
  rawTokens: number;
  contextTokens: number;
}

const usageCheckpoints = (branchEntries: SessionEntry[]): UsageCheckpoint[] => {
  const lastCompaction = findLastCompaction(branchEntries);
  const startIndex = lastCompaction ? lastCompaction.index + 1 : 0;
  let rawTokens = lastCompaction
    ? rawContextTokens(branchEntries.slice(0, lastCompaction.index + 1))
    : 0;
  const checkpoints: UsageCheckpoint[] = [];
  for (let index = startIndex; index < branchEntries.length; index++) {
    for (const message of contextMessages(branchEntries[index]!)) {
      rawTokens += estimateTokens(message);
      if (message.role !== "assistant") continue;
      const contextTokens = calculateContextTokens(message.usage);
      if (Number.isFinite(contextTokens) && contextTokens > 0) {
        checkpoints.push({ rawTokens, contextTokens });
      }
    }
  }
  return checkpoints;
};

// Fit an upper affine envelope: context ≈ fixed overhead + scale × raw messages.
// Only post-marker usage is comparable; the fallback treats all unexplained tokens as fixed.
const tokenCalibration = (
  branchEntries: SessionEntry[],
  tokensBefore: number,
  rawTokensBefore: number,
): { tokenScale: number; fixedOverheadTokens: number } => {
  const minimumDelta = Math.max(4_096, Math.floor(rawTokensBefore * 0.1));
  const checkpoints = usageCheckpoints(branchEntries).filter(
    (checkpoint) => checkpoint.rawTokens < rawTokensBefore
      && checkpoint.contextTokens <= tokensBefore,
  );
  const slopes = checkpoints.flatMap((checkpoint) => {
    const rawDelta = rawTokensBefore - checkpoint.rawTokens;
    const contextDelta = tokensBefore - checkpoint.contextTokens;
    return rawDelta >= minimumDelta && contextDelta >= 0
      ? [contextDelta / rawDelta]
      : [];
  }).filter((slope) => Number.isFinite(slope) && slope >= 0);

  if (slopes.length === 0) {
    return {
      tokenScale: 1,
      fixedOverheadTokens: Math.max(0, tokensBefore - rawTokensBefore),
    };
  }

  const tokenScale = Math.max(1, ...slopes);
  const fixedOverheadTokens = Math.max(
    0,
    tokensBefore - tokenScale * rawTokensBefore,
    ...checkpoints.map(
      (checkpoint) => checkpoint.contextTokens - tokenScale * checkpoint.rawTokens,
    ),
  );
  return { tokenScale, fixedOverheadTokens };
};

const continuityTailLimit = (value: number | undefined): number =>
  value !== undefined && Number.isSafeInteger(value) && value >= 0
    ? value : DEFAULT_COMPACTION_SETTINGS.keepRecentTokens;

const continuityCutPlan = (
  branchEntries: SessionEntry[],
  tokensBefore: number,
  budget: FabricCompactionBudget,
  requiredTail: number,
): ContinuityCutPlan | undefined => {
  if (typeof budget.contextWindow !== "number" || !Number.isFinite(budget.contextWindow) || budget.contextWindow <= 0
    || typeof budget.targetContextRatio !== "number" || !Number.isFinite(budget.targetContextRatio)) return undefined;
  const contextWindow = Math.floor(budget.contextWindow);
  const reserveTokens = Math.max(0, Math.floor(budget.reserveTokens));
  const keepRecentTokens = continuityTailLimit(budget.keepRecentTokens);
  const targetContextRatio = Math.max(0.25, Math.min(0.85, budget.targetContextRatio));
  const rawTokensBefore = rawContextTokens(branchEntries);
  const { tokenScale, fixedOverheadTokens } = budget.calibrateUsage === false
    ? { tokenScale: 1, fixedOverheadTokens: 0 }
    : tokenCalibration(branchEntries, tokensBefore, rawTokensBefore);
  const continuityTargetTokens = Math.max(1, Math.ceil(
    fixedOverheadTokens + (Math.max(keepRecentTokens, requiredTail) + SUMMARY_RAW_TOKEN_BUDGET) * tokenScale,
  ));
  const occupancyCeilingTokens = Math.max(1, Math.floor(contextWindow * targetContextRatio));
  const hardCeiling = Math.max(1, contextWindow - reserveTokens);
  const safeCeilingTokens = Math.max(1, Math.floor(hardCeiling * HARD_CEILING_SAFETY_RATIO));
  const reductionCeilingTokens = Math.max(1, Math.floor(tokensBefore * MAX_PRECOMPACTION_RATIO));
  const constraints: Array<{
    binding: FabricCompactionBindingConstraint;
    tokens: number;
  }> = [
    { binding: "continuity", tokens: continuityTargetTokens },
    { binding: "occupancy", tokens: occupancyCeilingTokens },
    { binding: "reserve", tokens: safeCeilingTokens },
    { binding: "reduction", tokens: reductionCeilingTokens },
  ];
  const targetContextTokens = Math.min(...constraints.map(({ tokens }) => tokens));
  const bindingConstraint = constraints.find(
    ({ tokens }) => tokens === targetContextTokens,
  )!.binding;
  const rawPostBudget = Math.max(
    0,
    Math.floor((targetContextTokens - fixedOverheadTokens) / tokenScale),
  );
  return {
    contextWindow,
    targetContextRatio,
    targetContextTokens,
    reserveTokens,
    keepRecentTokens,
    rawTokensBefore,
    tokenScale,
    fixedOverheadTokens,
    continuityTargetTokens,
    occupancyCeilingTokens,
    safeCeilingTokens,
    reductionCeilingTokens,
    // The mandatory group can borrow from the maximum summary reservation.
    // The rendered summary plus tail must still pass every calibrated ceiling.
    rawTailTokenBudget: Math.max(requiredTail, rawPostBudget - SUMMARY_RAW_TOKEN_BUDGET),
    bindingConstraint,
  };
};

export type CutResult =
  | {
      ok: true;
      summarized: SessionEntry[];
      firstKeptEntryId: string;
      firstSummarizedEntryId: string;
      lastSummarizedEntryId: string;
      lastTimestamp: string;
      budget?: Omit<FabricCompactionBudgetDetails, "projectedTokensAfter">;
    }
  | { ok: false; reason: "empty" | "tool-group" };

const boundary = (
  summarized: SessionEntry[],
  firstKeptEntryId: string,
  budget?: Omit<FabricCompactionBudgetDetails, "projectedTokensAfter">,
): CutResult => {
  if (summarized.length === 0) return { ok: false, reason: "empty" };
  const first = summarized[0]!;
  const last = summarized.at(-1)!;
  return {
    ok: true,
    summarized,
    firstKeptEntryId,
    firstSummarizedEntryId: first.id,
    lastSummarizedEntryId: last.id,
    lastTimestamp: last.timestamp,
    ...(budget ? { budget } : {}),
  };
};

const computeContinuityCut = (
  branchEntries: SessionEntry[],
  live: LiveEntry[],
  plan: ContinuityCutPlan | undefined,
  rawTailTokenBudget = plan?.rawTailTokenBudget ?? DEFAULT_COMPACTION_SETTINGS.keepRecentTokens,
): CutResult => {
  const suffixTokens = new Array<number>(live.length + 1).fill(0);
  for (let index = live.length - 1; index >= 0; index--) {
    suffixTokens[index] = suffixTokens[index + 1]! + live[index]!.estimatedTokens;
  }
  const spans = callResultSpans(branchEntries);
  // Pi replays entries contiguously from firstKeptEntryId, including compaction markers.
  const previousCompactionIndex = findLastCompaction(branchEntries)?.index ?? -1;
  let cutIndex = live.length;
  for (let index = 1; index < live.length; index++) {
    const item = live[index]!;
    if (item.branchIndex <= previousCompactionIndex) continue;
    if (!item.cutPoint || suffixTokens[index]! > rawTailTokenBudget) continue;
    if (!closureSafe(spans, item.branchIndex)) continue;
    cutIndex = index;
    break;
  }
  const retainedRawTokens = suffixTokens[cutIndex] ?? 0;
  const details = plan ? {
    strategy: "continuity" as const,
    contextWindow: plan.contextWindow,
    targetContextRatio: plan.targetContextRatio,
    targetContextTokens: plan.targetContextTokens,
    reserveTokens: plan.reserveTokens,
    keepRecentTokens: plan.keepRecentTokens,
    rawTokensBefore: plan.rawTokensBefore,
    tokenScale: plan.tokenScale,
    fixedOverheadTokens: plan.fixedOverheadTokens,
    retainedRawTokens,
    continuityTargetTokens: plan.continuityTargetTokens,
    occupancyCeilingTokens: plan.occupancyCeilingTokens,
    safeCeilingTokens: plan.safeCeilingTokens,
    reductionCeilingTokens: plan.reductionCeilingTokens,
    rawTailTokenBudget: plan.rawTailTokenBudget,
    bindingConstraint: plan.bindingConstraint,
  } : undefined;
  if (cutIndex >= live.length) {
    return boundary(live.map((item) => item.entry), "", details);
  }
  return boundary(
    live.slice(0, cutIndex).map((item) => item.entry),
    live[cutIndex]!.entry.id,
    details,
  );
};

const proposeCut = (
  branchEntries: SessionEntry[],
  live: LiveEntry[],
  requiredTail: number | undefined,
  options?: { tokensBefore: number; budget: FabricCompactionBudget },
): CutResult => {
  if (live.length === 0) return { ok: false, reason: "empty" };

  if (options) {
    // Even a minimal hook registration must check a known window before
    // retaining an over-budget group. Use Fabric's default occupancy in that case.
    const budget = requiredTail !== undefined && options.budget.targetContextRatio === undefined
      ? { ...options.budget, targetContextRatio: 0.65 } : options.budget;
    const plan = continuityCutPlan(branchEntries, options.tokensBefore, budget, requiredTail ?? 0);
    if (plan) return computeContinuityCut(branchEntries, live, plan);
    if (requiredTail !== undefined) {
      const limit = Math.max(requiredTail, continuityTailLimit(options.budget.keepRecentTokens));
      return computeContinuityCut(branchEntries, live, undefined, limit);
    }
  }

  // Without a model window, retain legacy whole-turn continuity only when
  // it fits the raw-tail limit. Large autonomous turns use the same bounded,
  // closure-safe suffix selector without inventing provider budget metadata.
  const lastBoundary = lastBoundaryIndex(live);
  const closed = lastBoundary > 0 ? closeCut(branchEntries, live, lastBoundary) : 0;
  const keepRecentTokens = continuityTailLimit(options?.budget.keepRecentTokens);
  const tailTokens = live.slice(closed).reduce((sum, item) => sum + item.estimatedTokens, 0);
  if (tailTokens > keepRecentTokens) {
    return computeContinuityCut(branchEntries, live, undefined, keepRecentTokens);
  }
  const previousCompactionIndex = findLastCompaction(branchEntries)?.index ?? -1;
  if (closed <= 0 || live[closed]!.branchIndex <= previousCompactionIndex) {
    return boundary(live.map((item) => item.entry), "");
  }

  return boundary(
    live.slice(0, closed).map((item) => item.entry),
    live[closed]!.entry.id,
  );
};

/** Selection stays an optimized TypeScript producer. Every successful proposal,
 * including legacy and compact-all paths, passes the compiled acceptance gate. */
export const computeCut = (
  branchEntries: SessionEntry[],
  options?: { tokensBefore: number; budget: FabricCompactionBudget },
): CutResult => {
  branchEntries = applyContextEdits(branchEntries);
  const live = collectLive(branchEntries);
  const group = options?.budget.protectLastToolGroup ? activeToolGroup(live) : -1;
  const requiredTail = group < 0 ? undefined : live.slice(group).reduce((sum, item) => sum + item.estimatedTokens, 0);
  const proposed = proposeCut(branchEntries, live, requiredTail, options);
  if (!proposed.ok) return proposed;
  const kept = proposed.firstKeptEntryId
    ? live.findIndex((item) => item.entry.id === proposed.firstKeptEntryId)
    : live.length;
  if (kept < 0) return { ok: false, reason: "empty" };
  if (group >= 0 && kept > group) {
    // No prefix means nothing to summarize, not an unsafe continuation.
    return { ok: false, reason: group > 0 ? "tool-group" : "empty" };
  }
  const boundaryIndex = live[kept]?.branchIndex ?? branchEntries.length;
  const retained = live.slice(kept).reduce((sum, item) => sum + item.estimatedTokens, 0);
  const budget = proposed.budget?.rawTailTokenBudget
    ?? Math.max(requiredTail ?? 0, continuityTailLimit(options?.budget.keepRecentTokens));
  if (!acceptCompactionCut({
    eligible: kept === live.length || live[kept]!.cutPoint,
    afterPrevious: boundaryIndex > (findLastCompaction(branchEntries)?.index ?? -1),
    retained, budget, boundary: boundaryIndex,
  }, callResultSpans(branchEntries).values())) return { ok: false, reason: "empty" };
  return proposed;
};

interface FabricCompactionDetailsV1 {
  compactor: "fabric";
  version: 1;
  sections: string[];
  summarizedEntryRange: { first: string; last: string };
  sourceEntryCount: number;
  firstKeptEntryId: string;
  timestamp: string;
}

interface EntryRange {
  first: string;
  last: string;
}

export interface FabricCompactionDetailsV2 {
  compactor: "fabric";
  version: 2;
  sections: string[];
  coverage: {
    cumulativeSourceRange: EntryRange;
    liveCutRange: EntryRange;
  };
  counts: {
    branchEntries: number;
    cumulativeSourceEntries: number;
    sourceEvents: number;
    liveCutEntries: number;
    priorFabricV1: number;
    priorFabricV2: number;
  };
  omittedCounts: ProjectionOmittedCounts & { preserve: number; thinking?: number };
  instructionPolicy: CompactionInstructionPolicy;
  stableAddresses: {
    firstKeptEntryId: string;
    cumulativeSourceRange: EntryRange;
    recall: "session-entry-id-range";
  };
  budget?: FabricCompactionBudgetDetails;
  /** Carry-forward focus rendered into this summary (absent when the list is empty). */
  carry?: { count: number; renderedOmittedBytes: number };
  timestamp: string;
}

const isRecord = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === "object" && !Array.isArray(value);

const isEntryRange = (value: unknown): boolean =>
  isRecord(value) && typeof value.first === "string" && typeof value.last === "string";

const isStringArray = (value: unknown): boolean =>
  Array.isArray(value) && value.every((item) => typeof item === "string");

const isFabricV1Details = (value: Record<string, unknown>): boolean =>
  isStringArray(value.sections)
  && isEntryRange(value.summarizedEntryRange)
  && typeof value.sourceEntryCount === "number"
  && Number.isFinite(value.sourceEntryCount)
  && typeof value.firstKeptEntryId === "string"
  && typeof value.timestamp === "string";

const hasFiniteNumbers = (value: Record<string, unknown>, keys: readonly string[]): boolean =>
  keys.every((key) => typeof value[key] === "number" && Number.isFinite(value[key]));

const isCompactionBudgetDetails = (value: unknown): boolean => {
  if (!isRecord(value) || (value.strategy !== "adaptive" && value.strategy !== "continuity")) {
    return false;
  }
  if (!hasFiniteNumbers(value, [
    "contextWindow",
    "targetContextRatio",
    "targetContextTokens",
    "reserveTokens",
    "keepRecentTokens",
    "rawTokensBefore",
    "tokenScale",
    "fixedOverheadTokens",
    "retainedRawTokens",
    "projectedTokensAfter",
  ])) {
    return false;
  }
  if (value.strategy === "adaptive") return true;
  return hasFiniteNumbers(value, [
    "continuityTargetTokens",
    "occupancyCeilingTokens",
    "safeCeilingTokens",
    "reductionCeilingTokens",
    "rawTailTokenBudget",
  ])
    && (
      value.bindingConstraint === "continuity"
      || value.bindingConstraint === "occupancy"
      || value.bindingConstraint === "reserve"
      || value.bindingConstraint === "reduction"
    );
};

const isFabricV2Details = (value: Record<string, unknown>): boolean => {
  if (!isStringArray(value.sections) || !isRecord(value.coverage) || !isRecord(value.counts)) return false;
  if (!isRecord(value.omittedCounts) || !isRecord(value.instructionPolicy) || !isRecord(value.stableAddresses)) {
    return false;
  }
  const instructionModes = new Set(["none", "plain", "typed-v1", "malformed-typed-prefix"]);
  return isEntryRange(value.coverage.cumulativeSourceRange)
    && isEntryRange(value.coverage.liveCutRange)
    && hasFiniteNumbers(value.counts, [
      "branchEntries",
      "cumulativeSourceEntries",
      "sourceEvents",
      "liveCutEntries",
      "priorFabricV1",
      "priorFabricV2",
    ])
    && hasFiniteNumbers(value.omittedCounts, [
      "goal",
      "files",
      "outstanding",
      "earlierTurns",
      "transcript",
      "preserve",
    ])
    && (value.omittedCounts.activity === undefined
      || (typeof value.omittedCounts.activity === "number" && Number.isFinite(value.omittedCounts.activity)))
    && (value.omittedCounts.commits === undefined
      || (typeof value.omittedCounts.commits === "number" && Number.isFinite(value.omittedCounts.commits)))
    && (value.omittedCounts.thinking === undefined
      || (typeof value.omittedCounts.thinking === "number" && Number.isFinite(value.omittedCounts.thinking)))
    && (value.omittedCounts.dialogueBytes === undefined
      || (typeof value.omittedCounts.dialogueBytes === "number"
        && Number.isFinite(value.omittedCounts.dialogueBytes) && value.omittedCounts.dialogueBytes >= 0))
    && (value.instructionPolicy.renderedOmittedBytes === undefined
      || (typeof value.instructionPolicy.renderedOmittedBytes === "number"
        && Number.isFinite(value.instructionPolicy.renderedOmittedBytes) && value.instructionPolicy.renderedOmittedBytes >= 0))
    && typeof value.instructionPolicy.mode === "string"
    && instructionModes.has(value.instructionPolicy.mode)
    && typeof value.instructionPolicy.canonicalized === "boolean"
    && typeof value.instructionPolicy.truncated === "boolean"
    && hasFiniteNumbers(value.instructionPolicy, [
      "sourceBytes",
      "preserveCount",
      "omittedPreserveCount",
    ])
    && typeof value.stableAddresses.firstKeptEntryId === "string"
    && isEntryRange(value.stableAddresses.cumulativeSourceRange)
    && value.stableAddresses.recall === "session-entry-id-range"
    && (value.budget === undefined || isCompactionBudgetDetails(value.budget))
    && typeof value.timestamp === "string";
};

export const fabricCompactionVersion = (details: unknown): 1 | 2 | undefined => {
  if (!isRecord(details) || details.compactor !== "fabric") return undefined;
  if (details.version === 1 && isFabricV1Details(details)) return 1;
  if (details.version === 2 && isFabricV2Details(details)) return 2;
  return undefined;
};

const cumulativeSource = (
  branchEntries: SessionEntry[],
  firstKeptEntryId: string,
): { entries: SessionEntry[]; prefixEntries: SessionEntry[]; events: ReturnType<typeof normalizeEntries>; range: EntryRange; timestamp: string } => {
  const boundaryIndex = firstKeptEntryId
    ? branchEntries.findIndex((entry) => entry.id === firstKeptEntryId)
    : branchEntries.length;
  const prefix = branchEntries.slice(0, boundaryIndex >= 0 ? boundaryIndex : branchEntries.length);
  const events = normalizeEntries(prefix);
  const contentEntryIds = new Set(events.map((event) => event.sourceEntryId));
  const entries = prefix.filter((entry) => contentEntryIds.has(entry.id));
  return {
    entries,
    prefixEntries: prefix,
    events,
    range: {
      first: entries[0]?.id ?? "",
      last: entries.at(-1)?.id ?? "",
    },
    timestamp: entries.at(-1)?.timestamp ?? "",
  };
};

const priorFabricVersions = (entries: SessionEntry[]): { v1: number; v2: number } => {
  let v1 = 0;
  let v2 = 0;
  for (const entry of entries) {
    if (entry.type !== "compaction") continue;
    const version = fabricCompactionVersion((entry as SessionEntry & { details?: unknown }).details);
    if (version === 1) v1 += 1;
    if (version === 2) v2 += 1;
  }
  return { v1, v2 };
};

export const compileFabricSummary = (
  branchEntries: SessionEntry[],
  tokensBefore: number,
  enrichers: readonly CompactionEnricher[] = NO_BUILTIN_ENRICHERS,
  customInstructions?: string,
  budget?: FabricCompactionBudget,
): { compaction: CompactionResult<FabricCompactionDetailsV2> } | {
  cancel: true;
  reason: string;
  instructionError?: CompactionInstructionDecodeError;
  blockedByToolGroup?: boolean;
} => {
  const instructions = decodeCompactionInstructions(customInstructions);
  if (!instructions.ok) {
    return {
      cancel: true,
      reason: `fabric: ${instructions.error.code}: ${instructions.error.message}`,
      instructionError: instructions.error,
    };
  }
  // Native recovery appends context_edit omissions before invoking this hook.
  // Summaries and token/cut selection must use that same content-only view.
  branchEntries = applyContextEdits(branchEntries);
  const cut = computeCut(
    branchEntries,
    budget ? { tokensBefore, budget } : undefined,
  );
  if (!cut.ok) return {
    cancel: true, reason: "fabric: nothing to compact",
    ...(cut.reason === "tool-group" ? { blockedByToolGroup: true } : {}),
  };

  const source = cumulativeSource(branchEntries, cut.firstKeptEntryId);
  if (source.events.length === 0) return { cancel: true, reason: "fabric: no raw cumulative source" };
  // Only dialogue from the already-kept tail is needed to pair a summarized
  // proposal with its raw user reply. Never summarize the tail's tool history.
  const retainedDialogue = cut.firstKeptEntryId
    ? normalizeEntries(branchEntries.slice(source.prefixEntries.length).filter((entry) =>
        entry.type === "message" && (entry.message.role === "user" || entry.message.role === "assistant")))
        .filter((event) => event.kind === "user" || event.kind === "assistantText")
    : [];
  const projected = projectWithMetadata(source.events, retainedDialogue);
  const sections: Sections = projected.sections;
  runEnrichers(enrichers, source.events, sections);

  const carryLines = carryRequestLines(latestCarryItems(branchEntries));
  const rendered = renderSummaryWithMetadata(sections, {
    firstEntryId: source.range.first,
    lastEntryId: source.range.last,
    lastTimestamp: source.timestamp,
    requestLines: instructions.requestLines,
    ...(carryLines.length > 0 ? { carryLines } : {}),
  });
  const { summary } = rendered;
  const projectedTokens = (plan: NonNullable<typeof cut.budget>, tail: number): number =>
    Math.ceil(plan.fixedOverheadTokens + (tail + Math.ceil(summary.length / 4)) * plan.tokenScale);
  const budgetDetails = cut.budget
    ? { ...cut.budget, projectedTokensAfter: projectedTokens(cut.budget, cut.budget.retainedRawTokens) }
    : undefined;
  // Only a mandatory group can borrow the summary reservation. A summary
  // that fails even with no tail is an ordinary decline, not a tool veto.
  const fits = (tokens: number) => acceptSummaryBounds(
    utf8Bytes(summary), MAX_SUMMARY_BYTES, tokens, budgetDetails?.targetContextTokens ?? 0,
  );
  if (!fits(budgetDetails?.projectedTokensAfter ?? 0)) {
    const blockedByToolGroup = budget?.protectLastToolGroup && budgetDetails && fits(projectedTokens(budgetDetails, 0));
    return {
      cancel: true,
      reason: "fabric: no deterministic summary fits the continuity context target",
      ...(blockedByToolGroup ? { blockedByToolGroup: true } : {}),
    };
  }
  const versions = priorFabricVersions(branchEntries);
  const sectionHeaders = SUMMARY_SECTIONS
    .filter(({ key }) => sections[key].length > 0)
    .map(({ header }) => header);
  const protectedHeaders = [
    ...(instructions.requestLines.length > 0 ? ["[Compaction Request]"] : []),
    ...(carryLines.length > 0 ? [CARRY_FORWARD_HEADER] : []),
  ];
  sectionHeaders.splice(sections.dialogue.length > 0 ? 1 : 0, 0, ...protectedHeaders);

  const details: FabricCompactionDetailsV2 = {
    compactor: "fabric",
    version: 2,
    sections: sectionHeaders,
    coverage: {
      cumulativeSourceRange: source.range,
      liveCutRange: {
        first: cut.firstSummarizedEntryId,
        last: cut.lastSummarizedEntryId,
      },
    },
    counts: {
      branchEntries: branchEntries.length,
      cumulativeSourceEntries: source.entries.length,
      sourceEvents: source.events.length,
      liveCutEntries: cut.summarized.length,
      priorFabricV1: versions.v1,
      priorFabricV2: versions.v2,
    },
    omittedCounts: {
      ...projected.omittedCounts,
      dialogueBytes: (projected.omittedCounts.dialogueBytes ?? 0) + rendered.dialogueOmittedBytes,
      preserve: instructions.policy.omittedPreserveCount,
      // Thinking parts never survive normalization into a rendered summary;
      // the structural count keeps that erasure auditable against the raw
      // prefix instead of letting deliberation vanish untracked.
      thinking: countErasedThinkingBlocks(source.prefixEntries),
    },
    instructionPolicy: {
      ...instructions.policy,
      truncated: instructions.policy.truncated || rendered.requestOmittedBytes > 0,
      renderedOmittedBytes: rendered.requestOmittedBytes,
    },
    stableAddresses: {
      firstKeptEntryId: cut.firstKeptEntryId,
      cumulativeSourceRange: source.range,
      recall: "session-entry-id-range",
    },
    ...(budgetDetails ? { budget: budgetDetails } : {}),
    ...(carryLines.length > 0
      ? { carry: { count: carryLines.length, renderedOmittedBytes: rendered.carryOmittedBytes } }
      : {}),
    timestamp: source.timestamp,
  };

  return {
    compaction: {
      summary,
      firstKeptEntryId: cut.firstKeptEntryId,
      tokensBefore,
      details,
    },
  };
};

/** Interim Fix A convention: serialized projected content, including JSON escaping. */
export { KEPT_TAIL_TOOL_RESULT_MAX_BYTES };

interface OmittedToolReply {
  message: Extract<AgentMessage, { role: "toolResult" }>;
  notice: string;
}

// A guarded preview can exceed the serialized limit after escaping. Its raw
// entry holds only the preview, not the complete result.
const spillPath = (message: OmittedToolReply["message"]): string | undefined => {
  const guard = isRecord(message.details) ? message.details.toolContextGuard : undefined;
  return isRecord(guard) && !guard.saveError && typeof guard.spillPath === "string" && guard.spillPath
    ? guard.spillPath : undefined;
};

const oversizedToolReply = (message: AgentMessage, entryId: string): OmittedToolReply | undefined => {
  if (message.role !== "toolResult") return;
  const bytes = utf8Bytes(JSON.stringify(message.content));
  if (bytes <= KEPT_TAIL_TOOL_RESULT_MAX_BYTES) return;
  const path = spillPath(message);
  const reference = path
    ? `; tool call ${JSON.stringify(message.toolCallId)}; Full output saved to: ${JSON.stringify(path)}`
    : "";
  return {
    message,
    notice: `[tool reply of ${bytes} bytes from ${message.toolName} omitted; raw entry ${entryId} kept in the session file${reference}]`,
  };
};

const effectiveContextWindow = (event: SessionBeforeCompactEvent, context: ExtensionContext): number | undefined => {
  const advertised = context?.model?.contextWindow;
  const window = typeof advertised === "number" && Number.isFinite(advertised) && advertised > 0 ? advertised : undefined;
  const before = event.preparation.tokensBefore;
  if (event.reason !== "overflow" || !Number.isFinite(before) || before <= 0) return window;
  return Math.min(window ?? Infinity, Math.max(1, Math.floor(before * OVERFLOW_WINDOW_EVIDENCE_RATIO)));
};

const stopForToolGroup = (context: ExtensionContext): SessionBeforeCompactResult => {
  notifyDiagnostic(context, "src/compaction/hook.ts",
    "Cannot fit the complete tool-call group with a summary. Compaction stopped; session input remains intact.",
    "warning", { principalVisible: true });
  // A threshold veto alone still lets Pi send the original oversized request.
  context.abort?.();
  return { cancel: true };
};

const keptTailFailure = (context: ExtensionContext, message: string): SessionBeforeCompactResult => {
  // Pi 1.1 catches thrown extension errors and proceeds with its original cut.
  // A veto, not a throw/fallthrough, is necessary to prevent an unsafe retry.
  notifyDiagnostic(context, "src/compaction/hook.ts", clipUtf8(`Kept-tail compaction stopped: ${message}`, 1024), "error");
  return { cancel: true };
};

/**
 * Guard oversized replies and native cuts that would consume the final group.
 * Only exceptional cuts load Pi's public summarizer through the session registry.
 */
export const handleKeptTailBeforeCompact = (
  event: SessionBeforeCompactEvent,
  context: ExtensionContext,
  pi?: ExtensionAPI,
  engine: CompactionEngine = "pi",
): Promise<SessionBeforeCompactResult> | undefined => {
  // Do not preempt an earlier pi-vcc result with a guard veto. The configured
  // deterministic engine can still supply its own successful compaction.
  if (event.customInstructions === "__pi_vcc__" || piVccOverriding(event)) return;
  const { preparation, branchEntries } = event;
  const start = preparation?.firstKeptEntryId
    ? branchEntries.findIndex((entry) => entry.id === preparation.firstKeptEntryId)
    : -1;
  if (start < 0) return;
  const projection = context?.sessionManager?.buildSessionProjection?.();
  if (!projection) return;
  const indices = new Map(branchEntries.map((entry, index) => [entry.id, index]));
  const projected = projection.entries.flatMap(({ sourceEntry, messages }) => {
    const index = indices.get(sourceEntry.id);
    return index === undefined || sourceEntry.type === "compaction" ? [] : [{
      index, entryId: sourceEntry.id, messages: messages.filter((message) => message.role !== "system"),
    }];
  }).sort((a, b) => a.index - b.index);
  const edited = applyContextEdits(branchEntries);
  const live = collectLive(edited);
  const group = activeToolGroup(live);
  const scanFrom = group < 0 ? start : Math.min(start, live[group]!.branchIndex);
  let lastGiant = -1;
  for (const entry of projected) {
    if (entry.index >= scanFrom && entry.messages.some(message => oversizedToolReply(message, entry.entryId))) {
      lastGiant = entry.index;
    }
  }
  let cut: number;
  let capacity = Infinity;
  let available = Infinity;
  const references: string[] = [];
  if (group < 0) {
    if (lastGiant < 0) return;
    // A completed oversized reply still needs the ordinary omission guard.
    // Advance through its siblings, not through the chat that follows them.
    const spans = callResultSpans(edited);
    cut = live.find(item => item.branchIndex > lastGiant && item.cutPoint
      && closureSafe(spans, item.branchIndex))?.branchIndex ?? branchEntries.length;
  } else {
    cut = live[group]!.branchIndex;
    const retained = live.slice(group).reduce((sum, item) => sum + item.estimatedTokens, 0);
    const { reserveTokens } = preparation.settings ?? DEFAULT_COMPACTION_SETTINGS;
    const limit = (effectiveContextWindow(event, context) ?? Infinity) - reserveTokens;
    const { fixedOverheadTokens, tokenScale } = tokenCalibration(edited, preparation.tokensBefore, rawContextTokens(edited));
    capacity = Math.floor((limit - fixedOverheadTokens) / tokenScale);
    if (capacity <= 0) return Promise.resolve(keptTailFailure(context, "no space for a summary even without the raw tail"));
    available = capacity - retained;
    if (available <= 0) {
      // A multi-megabyte unguarded result can itself cause overflow. Its raw
      // entry is the full output. Move the whole group together and persist
      // every sibling's address independently of what the summarizer returns.
      const results = projected.filter(entry => entry.index >= cut).flatMap(entry =>
        entry.messages.flatMap(message => message.role === "toolResult" ? [{ message, id: entry.entryId }] : []));
      if (lastGiant < cut || results.some(({ message }) => spillPath(message))) {
        return Promise.resolve(stopForToolGroup(context));
      }
      for (const { message, id } of results) {
        references.push(`[tool call ${JSON.stringify(message.toolCallId)}; raw entry ${id} kept in the session file]`);
      }
      cut = live.at(-1)!.branchIndex + 1;
      available = capacity;
    } else if (lastGiant < 0) {
      if (engine === "fabric") return;
      const extraKept = live.slice(0, group).reduce((sum, item) =>
        item.branchIndex >= start ? sum + item.estimatedTokens : sum, 0);
      // A split-turn preparation can generate both history and turn summaries.
      const summaryReserve = reserveTokens * (preparation.isSplitTurn ? 2 : 1);
      if (start <= cut && available >= extraKept + summaryReserve) return;
    }
  }

  const boundaryId = branchEntries[cut]?.id ?? "";
  const rewind = cut < start;
  const moved = projected.filter(entry => (rewind || entry.index >= start) && entry.index < cut);
  const omitted = new Map<string, OmittedToolReply>();
  return (async () => {
    try {
      event.signal.throwIfAborted();
      if (!context.model) throw new Error("no model selected for the native summary");
      const fileOps = {
        read: new Set(rewind ? [] : preparation.fileOps.read),
        written: new Set(rewind ? [] : preparation.fileOps.written),
        edited: new Set(rewind ? [] : preparation.fileOps.edited),
      };
      const movedMessages = moved.flatMap((entry) => entry.messages);
      // Extend, never mutate, the native file inventory as ordinary work moves
      // from the kept tail into its normal summary input (including nested calls).
      for (const message of movedMessages) {
        const calls = message.role === "assistant"
          ? message.content.filter((part) => part.type === "toolCall")
          : message.role === "toolResult" ? message.nestedCalls?.calls ?? [] : [];
        for (const call of calls) {
          const path = call.arguments?.path;
          if (typeof path !== "string") continue;
          if (call.name === "read") fileOps.read.add(path);
          else if (call.name === "write") fileOps.written.add(path);
          else if (call.name === "edit") fileOps.edited.add(path);
        }
      }
      // A later prepared cut already includes protected messages. Rebuild its
      // prefix from the projection, never from unedited branch contents.
      const messages = rewind ? movedMessages
        : [...preparation.messagesToSummarize, ...preparation.turnPrefixMessages, ...movedMessages];
      const sources = new Map(projected.flatMap((entry) => entry.messages.flatMap((message) =>
        message.role === "toolResult" ? [[message.toolCallId, entry.entryId] as const] : [])));
      const messagesToSummarize = messages.map((message): AgentMessage => {
        const id = message.role === "toolResult" ? sources.get(message.toolCallId) : undefined;
        const reply = id ? oversizedToolReply(message, id) : undefined;
        if (!reply) return message;
        omitted.set(reply.message.toolCallId, reply);
        // Drop *all* unbounded result fields, not only visible text. Original
        // details, structured content, images and usage remain in the raw entry.
        return {
          role: "toolResult", toolCallId: reply.message.toolCallId, toolName: reply.message.toolName,
          content: [{ type: "text", text: reply.notice }],
          isError: reply.message.isError, timestamp: reply.message.timestamp,
        };
      });
      const auth = await context.modelRegistry.getApiKeyAndHeaders(context.model);
      event.signal.throwIfAborted();
      if (!auth.ok) throw new Error(auth.error);
      const { compact } = await import("@earendil-works/pi-coding-agent");
      event.signal.throwIfAborted();
      const stream = context.modelRegistry.streamSimple.bind(context.modelRegistry) as StreamFn;
      const summaryStream: StreamFn = async (...args) => {
        const response = await stream(...args);
        // SDK 1.1's public compact() does not reject an aborted provider result
        // unless its signal also aborted. Never persist that partial checkpoint.
        if ((await response.result()).stopReason === "aborted") throw new Error("native summary aborted");
        return response;
      };
      const result = await compact({
        // Pi's summarizer requires an ID; the hook can return compact-all.
        ...preparation, firstKeptEntryId: boundaryId || preparation.firstKeptEntryId,
        messagesToSummarize, turnPrefixMessages: [], isSplitTurn: false, fileOps,
      }, auth.baseUrl ? { ...context.model, baseUrl: auth.baseUrl } : context.model,
      // The legacy helper's header type predates null-as-removal. It only
      // forwards headers; retain those values for the session registry stream.
      auth.apiKey, auth.headers as Parameters<typeof compact>[3], event.customInstructions, event.signal,
      context.thinkingLevel ?? pi?.getThinkingLevel?.(), summaryStream, auth.env);
      event.signal.throwIfAborted();
      // Do not ask the model to remember the omission notice: persist its exact
      // byte count/address even when the native summary only describes the task.
      const notices = [...omitted.values()].map(({ notice }) => notice).concat(references)
        .filter((notice) => !result.summary.includes(notice));
      const summary = result.summary + (notices.length ? `\n\n${notices.join("\n")}` : "");
      const summaryTokens = Math.ceil(summary.length / 4);
      if (summaryTokens > capacity) return keptTailFailure(context, "the summary alone exceeds the input budget");
      if (summaryTokens > available) return stopForToolGroup(context);
      return { compaction: { ...result, firstKeptEntryId: boundaryId, summary } };
    } catch (error) {
      return keptTailFailure(context, error instanceof Error ? error.message : String(error));
    }
  })();
};

export interface CompactionHookOptions {
  getEngine: () => CompactionEngine;
  getTargetContextRatio?: () => number;
  getThresholdContextRatio?: (modelKey: string) => number | undefined;
  getThresholdTokens?: (modelKey: string) => number | undefined;
  /** `compaction.outputReserveTokens`; a breached reserve never defers Pi's threshold compaction. */
  getOutputReserveTokens?: () => number;
  /** Fabric deliberately left this compaction to another owner (pi-vcc sentinel/override). */
  onYield?: () => void;
  enrichers?: readonly CompactionEnricher[];
}

const notifyInstructionError = (
  context: ExtensionContext | undefined,
  error: CompactionInstructionDecodeError,
): void => {
  if (!context?.hasUI) return;
  notifyDiagnostic(context, "src/compaction/hook.ts", clipUtf8(`Fabric compaction rejected: ${error.code}: ${error.message}`, 512), "error");
};

const piVccOverriding = (event: SessionBeforeCompactEvent): boolean =>
  Boolean((event as SessionBeforeCompactEvent & { _piVccOverriding?: unknown })._piVccOverriding);

export const handleFabricBeforeCompact = (
  event: SessionBeforeCompactEvent,
  context: ExtensionContext,
  options: CompactionHookOptions,
  pi?: ExtensionAPI,
) => {
    // Both lazy and synchronous registration carry the same runtime identity. Pi stops
    // dispatch at a veto, so Main needs this operation signal to distinguish a benign
    // decline from an owner cancellation without eagerly importing this engine.
    // Only a premature threshold request is safe for Pi to treat as a deferral.
    const decline = (
      event: SessionBeforeCompactEvent,
      marker?: "threshold",
    ): SessionBeforeCompactResult & { decline?: "threshold" } => {
      if (pi) recordCompactionDecline(pi, event);
      return marker ? { cancel: true, decline: marker } : { cancel: true };
    };
    if (event.customInstructions === "__pi_vcc__") {
      options.onYield?.();
      return;
    }
    const { preparation, branchEntries } = event;
    const contextWindow = context?.model?.contextWindow;
    const modelKey = modelCompactionKey(context?.model);
    const outputReserveTokens = options.getOutputReserveTokens?.() ?? 0;
    // The headroom trigger is independent of model thresholds: once the
    // remaining window cannot hold the reserved output, Pi's threshold
    // compaction proceeds even below a configured Fabric threshold.
    const reserveBreached = event.reason === "threshold"
      && outputReserveTokens > 0
      && typeof contextWindow === "number"
      && contextWindow - preparation.tokensBefore < outputReserveTokens;
    const thresholdTokens = modelKey === undefined
      ? undefined
      : options.getThresholdTokens?.(modelKey);
    if (
      event.reason === "threshold"
      && !reserveBreached
      && typeof thresholdTokens === "number"
      && preparation.tokensBefore < thresholdTokens
    ) {
      return decline(event, "threshold");
    }
    const threshold = modelKey === undefined || typeof thresholdTokens === "number"
      ? undefined
      : options.getThresholdContextRatio?.(modelKey);
    if (
      event.reason === "threshold"
      && !reserveBreached
      && typeof threshold === "number"
      && typeof contextWindow === "number"
      && preparation.tokensBefore / contextWindow < threshold
    ) {
      return decline(event, "threshold");
    }
    if (options.getEngine() !== "fabric") return;
    const targetContextRatio = options.getTargetContextRatio?.();
    const settings = preparation.settings ?? DEFAULT_COMPACTION_SETTINGS;
    const effectiveWindow = effectiveContextWindow(event, context);
    const budget: FabricCompactionBudget = {
      ...(effectiveWindow !== undefined ? { contextWindow: effectiveWindow } : {}),
      ...(typeof targetContextRatio === "number" && Number.isFinite(targetContextRatio) ? { targetContextRatio } : {}),
      reserveTokens: settings.reserveTokens,
      keepRecentTokens: settings.keepRecentTokens,
      protectLastToolGroup: true,
    };
    const result = compileFabricSummary(
      branchEntries ?? [],
      preparation.tokensBefore,
      options.enrichers,
      event.customInstructions,
      budget,
    );
    if ("cancel" in result) {
      if (result.instructionError) {
        notifyInstructionError(context, result.instructionError);
        return decline(event);
      }
      if (piVccOverriding(event)) {
        options.onYield?.();
        return;
      }
      if (result.blockedByToolGroup) return stopForToolGroup(context);
      return decline(event);
    }
    (event as SessionBeforeCompactEvent & { _fabricCompaction?: boolean })._fabricCompaction = true;
    return { compaction: result.compaction };
};

export const handleFabricBeforeTree = (
  event: SessionBeforeTreeEvent,
  context: ExtensionContext,
  options: CompactionHookOptions,
) => {
    if (options.getEngine() !== "fabric") return;
    const { preparation } = event;
    if (!preparation.userWantsSummary) return;
    // Pi's replacement mode delegates an arbitrary summarizer prompt. Fabric's
    // deterministic projections cannot execute it without pretending that it
    // is append-only context, so leave this explicit mode to the next/default handler.
    if (preparation.replaceInstructions === true) return;
    const instructions = decodeCompactionInstructions(preparation.customInstructions);
    if (!instructions.ok) {
      notifyInstructionError(context, instructions.error);
      return { cancel: true };
    }
    const compiled = compileFabricBranchSummary(
      preparation.entriesToSummarize,
      preparation.customInstructions,
      options.enrichers,
      preparation.oldLeafId,
    );
    if (!compiled) return;
    return { summary: compiled };
};

// Keep the synchronous entrypoint for callers that already use the compaction engine.
export const registerCompactionHook = (pi: ExtensionAPI, options: CompactionHookOptions): void => {
  registerKeptTailClaim(pi);
  pi.on("session_before_compact", (event, context) => {
    if (nativeCompactionClaimed(pi, event, context, options)) return;
    return handleKeptTailBeforeCompact(event, context, pi, options.getEngine())
      ?? handleFabricBeforeCompact(event, context, options, pi);
  });
  pi.on("session_before_tree", (event, context) => handleFabricBeforeTree(event, context, options));
};
