import type {
  ExtensionAPI,
  ExtensionContext,
} from "@earendil-works/pi-coding-agent";
import { isPrincipalDiagnostics, notifyDiagnostic, setPrewalkStatus } from "../core/diagnostics.js";
import type { CompactRequestIntent } from "../core/compact-controller.js";
import { assertPrewalkModelAllowed, setModelSafely, type PrewalkModelPolicy } from "./model-switch.js";
import { FabricModelDeniedError } from "../core/model-policy.js";
import { PREWALK_CONTINUE_MESSAGE_TYPE } from "./messages.js";
import type {
  FabricPrewalkBorrowedMain,
  PrewalkController,
} from "./controller.js";

// The return half of in-place Prewalk: restoring the borrowed Main model after a
// continuation, restart-safe recovery from the persisted branch, and the
// settle-on-return path. Session start and /fabric reload run this eagerly, so it
// stays free of the boundary engine's executor dependencies.
export interface RestoreBorrowedInPlaceMainOptions {
  principalVisible?: boolean;
}

const reportReturnRefusal = (
  context: ExtensionContext,
  key: string,
  error: unknown,
  options?: RestoreBorrowedInPlaceMainOptions,
): never => {
  if (error instanceof FabricModelDeniedError) {
    setPrewalkStatus(context, `return refused → ${key}`, {
      returnFailure: { model: key, reason: "policy refused" },
    });
    notifyDiagnostic(context, "src/prewalk/return.ts", `Prewalk left Main on the executor: ${error.message}`, "error", options);
  }
  throw error;
};
const modelForReturnKey = (
  key: string,
  context: ExtensionContext,
  policy?: PrewalkModelPolicy,
  options?: RestoreBorrowedInPlaceMainOptions,
) => {
  try {
    assertPrewalkModelAllowed(key, policy);
    const separator = key.indexOf("/");
    if (separator <= 0 || separator === key.length - 1) return undefined;
    const model = context.modelRegistry.find(key.slice(0, separator), key.slice(separator + 1));
    if (model) assertPrewalkModelAllowed(`${model.provider}/${model.id}`, policy);
    return model;
  } catch (error) {
    return reportReturnRefusal(context, key, error, options);
  }
};
const switchReturnModel = async (
  extension: ExtensionAPI,
  model: Parameters<ExtensionAPI["setModel"]>[0],
  context: ExtensionContext,
  key: string,
  policy?: PrewalkModelPolicy,
  options?: RestoreBorrowedInPlaceMainOptions,
): Promise<boolean> => {
  try {
    return await setModelSafely(extension, model, policy, key);
  } catch (error) {
    return reportReturnRefusal(context, key, error, options);
  }
};

const PREWALK_RETURN_COMPACTION_INSTRUCTIONS = [
  "Compact before Main returns to its boundary model after an in-place prewalk continuation.",
  "Preserve the executor's final report and verification results; summarize implementation scratch work, file reads, and command output.",
].join(" ");

export interface InPlacePrewalkSettleOptions {
  policy?: PrewalkModelPolicy;
  // Enabled by default when a compact controller is provided.
  compactOnReturn?: boolean;
  compact?: {
    request(intent: CompactRequestIntent): unknown;
    maybeCommit(context: ExtensionContext): Promise<unknown>;
    status?(): { pending?: { requestedBy?: string } };
    cancel?(): void;
  };
}
// A restarted process has no in-memory borrow record, yet the branch still
// proves Main is owed a return: a persisted in-place continuation whose
// executor switch is the session's last recorded model change. A later model
// change (completed return, manual pick, another cycle) supersedes it, and a
// malformed or trajectory record carries no return identity.
const prewalkRecoveryCandidate = (
  branch: ReadonlyArray<unknown>,
): FabricPrewalkBorrowedMain | undefined => {
  let continuationIndex = -1;
  let details: { continuationId?: unknown; model?: unknown; returnModel?: unknown } | undefined;
  for (let index = branch.length - 1; index >= 0; index -= 1) {
    const entry = branch[index] as { type?: unknown; customType?: unknown; details?: unknown };
    if (entry?.type !== "custom_message" || entry.customType !== PREWALK_CONTINUE_MESSAGE_TYPE) {
      continue;
    }
    if (typeof entry.details !== "object" || entry.details === null) continue;
    if ((entry.details as { mode?: unknown }).mode !== "in-place") continue;
    continuationIndex = index;
    details = entry.details as { continuationId?: unknown; model?: unknown; returnModel?: unknown };
    break;
  }
  if (continuationIndex < 0 || !details) return undefined;
  const continuationId = typeof details.continuationId === "string" ? details.continuationId : "";
  const executorModel = typeof details.model === "string" ? details.model.trim() : "";
  const returnModel = typeof details.returnModel === "string" ? details.returnModel.trim() : "";
  if (!continuationId || !executorModel || !returnModel || returnModel === executorModel) {
    return undefined;
  }
  let recordedExecutor: string | undefined;
  for (let index = 0; index < branch.length; index += 1) {
    const entry = branch[index] as { type?: unknown; provider?: unknown; modelId?: unknown };
    if (entry?.type !== "model_change") continue;
    if (index > continuationIndex) return undefined;
    recordedExecutor = `${String(entry.provider)}/${String(entry.modelId)}`;
  }
  return recordedExecutor === executorModel ? { returnModel, executorModel } : undefined;
};
export const restoreBorrowedInPlaceMain = async (
  controller: PrewalkController,
  extension: ExtensionAPI,
  context: ExtensionContext,
  policy?: PrewalkModelPolicy,
  options?: RestoreBorrowedInPlaceMainOptions,
): Promise<boolean> => {
  let borrowed = controller?.borrowedReturn?.();
  let recovered = false;
  if (!borrowed) {
    // Restart recovery: adopt the persisted continuation's return tuple, then
    // restore through the same path. Success clears the adopted record — the
    // restore's recorded model change supersedes the historical candidate —
    // while failure keeps it so the auto-arm guard can still refuse to capture
    // the executor as Main.
    const candidate = prewalkRecoveryCandidate(context.sessionManager?.getBranch?.() ?? []);
    if (!candidate || !controller.hydrateBorrowedMain(candidate)) return false;
    borrowed = candidate;
    recovered = true;
  }
  const currentKey = context.model
    ? `${context.model.provider}/${context.model.id}`
    : undefined;
  // Only snap back when this session is still on the executor we switched to.
  // A new session that already loaded Main, or a later manual pick, stays put.
  if (currentKey !== undefined && currentKey !== borrowed.executorModel) return false;
  if (currentKey === borrowed.returnModel) return false;

  let model: ReturnType<typeof modelForReturnKey>;
  try {
    model = modelForReturnKey(borrowed.returnModel, context, policy, options);
  } catch (error) {
    controller.cancel();
    throw error;
  }
  if (!model) {
    setPrewalkStatus(context, `return failed → ${borrowed.returnModel}`, {
      returnFailure: { model: borrowed.returnModel, reason: "model unavailable" },
    });
    notifyDiagnostic(context, "src/prewalk/return.ts",
      `Prewalk left Main on the executor; could not restore unavailable model ${borrowed.returnModel}.`,
      "error",
      options,
    );
    return false;
  }

  let restored: boolean;
  try {
    restored = await switchReturnModel(extension, model, context, borrowed.returnModel, policy, options);
  } catch (error) {
    controller.cancel();
    throw error;
  }
  if (!restored) {
    setPrewalkStatus(context, `return failed → ${borrowed.returnModel}`, {
      returnFailure: { model: borrowed.returnModel, reason: "authentication failed" },
    });
    notifyDiagnostic(context, "src/prewalk/return.ts",
      `Prewalk left Main on the executor; could not return to ${borrowed.returnModel}. Check model authentication.`,
      "error",
      options,
    );
    return false;
  }

  if (recovered) controller.clearBorrowed();
  // Recovery has no normal settlement status update. Clear its principal failure
  // on success without changing the legacy nonprincipal recovery status.
  if (isPrincipalDiagnostics()) setPrewalkStatus(context, undefined);
  notifyDiagnostic(context, "src/prewalk/return.ts", `Restored Main to ${borrowed.returnModel} after in-place prewalk.`, "info", options);
  return true;
};
export const settleInPlacePrewalk = async (
  controller: PrewalkController,
  extension: ExtensionAPI,
  context: ExtensionContext,
  options?: InPlacePrewalkSettleOptions,
): Promise<boolean> => {
  const sessionId = context.sessionManager.getSessionId();
  const settlement = controller.takeContinuationSettlement(sessionId);
  if (!settlement) return false;

  let model: ReturnType<typeof modelForReturnKey>;
  try {
    model = modelForReturnKey(settlement.returnModel, context, options?.policy);
  } catch (error) {
    controller.cancel();
    throw error;
  }
  if (!model) {
    // A failed return is not completion: dropping to the shared cancel path
    // disarms without re-arming while preserving borrowedReturn, so a later
    // session start or /fabric reload can still restore Main. Repeated settle
    // calls find no continuation and stay quiet.
    controller.cancel();
    setPrewalkStatus(context, `return failed → ${settlement.returnModel}`, {
      returnFailure: { model: settlement.returnModel, reason: "model unavailable" },
    });
    notifyDiagnostic(context, "src/prewalk/return.ts",
      `Prewalk completed, but Main could not return to unavailable model ${settlement.returnModel}.`,
      "error",
    );
    return false;
  }

  setPrewalkStatus(context, `returning Main → ${settlement.returnModel}`);
  if (options?.compact && options.compactOnReturn !== false) {
    // Compact while the executor is still active so the restored boundary
    // model re-ingests a compacted transcript instead of the executor's full
    // implementation scratch work: the return prefill is cold regardless of
    // provider cache-policy differences, so keep it small. An already-pending
    // intent (e.g. requested by the model) wins over ours. The commit is
    // best-effort; the controller records failures without throwing.
    let requested = false;
    if (!options.compact.status?.().pending) {
      options.compact.request({
        reason: "in-place prewalk return",
        instructions: PREWALK_RETURN_COMPACTION_INSTRUCTIONS,
        requestedBy: "prewalk",
      });
      requested = true;
    }
    // Pi holding input defers the commit (its compact() would abort that input). This intent only
    // made sense while the executor is active: retire it, and Main returns without the compaction.
    if ((await options.compact.maybeCommit(context)) !== true && requested &&
      options.compact.status?.().pending?.requestedBy === "prewalk") options.compact.cancel?.();
  }
  let restored: boolean;
  try {
    restored = await switchReturnModel(extension, model, context, settlement.returnModel, options?.policy);
  } catch (error) {
    controller.cancel();
    throw error;
  }
  if (!restored) {
    // A failed return is not completion: dropping to the shared cancel path
    // disarms without re-arming while preserving borrowedReturn, so a later
    // session start or /fabric reload can still restore Main. Repeated settle
    // calls find no continuation and stay quiet.
    controller.cancel();
    setPrewalkStatus(context, `return failed → ${settlement.returnModel}`, {
      returnFailure: { model: settlement.returnModel, reason: "authentication failed" },
    });
    notifyDiagnostic(context, "src/prewalk/return.ts",
      `Prewalk completed, but Main could not return to ${settlement.returnModel}. Check model authentication.`,
      "error",
    );
    return false;
  }

  controller.finishContinuation(sessionId, settlement.continuationId);
  const status = controller.status();
  setPrewalkStatus(
    context,
    status.state === "armed" ? `armed → ${status.model}` : undefined,
  );
  notifyDiagnostic(context, "src/prewalk/return.ts",
    status.state === "armed"
      ? `Prewalk complete. Main returned to ${settlement.returnModel} and re-armed for the next task.`
      : `Prewalk complete. Main returned to ${settlement.returnModel}.`,
    "info",
  );
  return true;
};
