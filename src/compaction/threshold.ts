import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import type { FabricConfig } from "../config.js";
import { notifyDiagnostic } from "../core/diagnostics.js";

export const KEPT_TAIL_TOOL_RESULT_MAX_BYTES = 50 * 1024;

// Pi asks synchronously before replacing overflow candidates with context edits.
// Only claim work our kept-tail summarizer can see; leave smaller results and
// ordinary threshold/manual compactions to Pi. Never read a branch at startup.
export function registerKeptTailClaim(pi: ExtensionAPI): void {
  if (!pi.events?.on) return;
  let manager: ExtensionContext["sessionManager"] | undefined;
  pi.on("session_start", (_event, ctx) => { manager = ctx.sessionManager; });
  pi.on("session_shutdown", () => { manager = undefined; });
  pi.events.on("pi:native-overflow-eligible:v1", value => {
    const query = value as { reason?: string; signal?: AbortSignal; claim?: () => void } | undefined;
    if (query?.reason !== "overflow" || query.signal?.aborted || typeof query.claim !== "function") return;
    const projection = manager?.buildSessionProjection?.();
    if (projection?.entries.some(({ messages }) => messages.some(message => message.role === "toolResult" &&
      Buffer.byteLength(JSON.stringify(message.content)) > KEPT_TAIL_TOOL_RESULT_MAX_BYTES))) query.claim();
  });
}

export const modelCompactionKey = (
  model: Pick<NonNullable<ExtensionContext["model"]>, "provider" | "id"> | undefined,
): string | undefined => model ? `${model.provider}/${model.id}` : undefined;

// A configured token threshold takes precedence over a ratio for the same
// model; the settings UI keeps the maps mutually exclusive, and hand-written
// configs resolve to the more explicit token value.
const configuredCompactionTokenThreshold = (
  config: FabricConfig,
  modelKey: string | undefined,
): number | undefined =>
  modelKey === undefined ? undefined : config.compaction.tokenThresholds[modelKey];

const configuredCompactionThreshold = (
  config: FabricConfig,
  modelKey: string | undefined,
): number | undefined =>
  modelKey === undefined ? undefined : config.compaction.thresholds[modelKey];

// Pi's ctx.compact() runs AgentSession.abort() first, and abort() rejects and aborts every admitted
// input: a prompt submitted while agent_settled handlers run waits in Pi's settlement deferral or
// follow-up queue, and the abort loses or strands it. Fabric's own compactions yield to such input.
// Its turn runs first; the next settle compacts. Check and compact in one synchronous step.
// Pi does not count triggered custom messages deferred behind agent_settled in hasPendingMessages().
export const hostHoldsInput = (context: ExtensionContext, deferredInput = false): boolean =>
  deferredInput || context.hasPendingMessages?.() === true;

const runThresholdCompact = (
  context: ExtensionContext,
): Promise<boolean> => new Promise<boolean>((resolve) => {
  context.compact({
    onComplete: () => resolve(true),
    onError: (error) => {
      if (context.hasUI) {
        notifyDiagnostic(context, "src/compaction/threshold.ts", `Fabric threshold compaction failed: ${error.message}`, "warning");
      }
      resolve(false);
    },
  });
});

export type AutoCompactionTrigger = "headroom" | "tokens" | "ratio";

// Headroom left in the window for the next response. `outputReserveTokens`
// of 0 disables the trigger; unknown usage never triggers.
export const outputReserveBreached = (
  usage: { tokens: number | null; contextWindow: number } | undefined,
  outputReserveTokens: number,
): boolean =>
  outputReserveTokens > 0
  && usage !== undefined
  && usage.tokens !== null
  && Number.isFinite(usage.contextWindow)
  && usage.contextWindow > 0
  && usage.contextWindow - usage.tokens < outputReserveTokens;

const autoCompactionTrigger = (
  context: ExtensionContext,
  config: FabricConfig,
): AutoCompactionTrigger | undefined => {
  const modelKey = modelCompactionKey(context.model);
  const usage = context.getContextUsage();
  if (usage === undefined) return undefined;

  if (outputReserveBreached(usage, config.compaction.outputReserveTokens)) return "headroom";

  const tokenThreshold = configuredCompactionTokenThreshold(config, modelKey);
  if (tokenThreshold !== undefined) {
    return usage.tokens !== null && usage.tokens >= tokenThreshold ? "tokens" : undefined;
  }

  const threshold = configuredCompactionThreshold(config, modelKey);
  if (threshold === undefined || usage.percent === null) return undefined;
  return usage.percent / 100 >= threshold ? "ratio" : undefined;
};

export const compactAtConfiguredThreshold = async (
  context: ExtensionContext,
  config: FabricConfig,
  onTrigger?: (trigger: AutoCompactionTrigger, committed: boolean) => void,
  deferredInput = false,
): Promise<boolean> => {
  if (hostHoldsInput(context, deferredInput)) return false;
  const trigger = autoCompactionTrigger(context, config);
  if (trigger === undefined) return false;
  const committed = await runThresholdCompact(context);
  onTrigger?.(trigger, committed);
  return committed;
};
