import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import { extensionContextLive } from "../session-liveness.js";
import { hostHoldsInput } from "./threshold.js";

// Pi's interactive TUI queues a prompt typed during compaction and submits it at compaction_end.
// Run inside an agent_settled handler, that compaction_end carries the handler's settle scope, so
// Pi refuses the queued prompt (INPUT_ADMISSION_BUSY: "SDK input cannot await its own
// agent_settled handler") and the TUI puts it back, held until a compaction outside settlement.
// In the TUI, Fabric therefore compacts after settlement instead. Other modes keep compacting
// inside the handler: print mode exits on the public agent_settled event, and SDK input sent
// meanwhile waits behind the settlement rather than being refused by a running compaction.
export const compactsAfterSettle = (context: ExtensionContext): boolean => context.mode === "tui";

// Older Pi type declarations lack the settle and preflight getters.
type HostGates = { isSettling?: () => boolean; isPromptPending?: () => boolean };
const settling = (context: ExtensionContext): boolean => (context as HostGates).isSettling?.() === true;

// Every host gate is read in the same synchronous step that starts ctx.compact().
export const idleAfterSettle = (context: ExtensionContext): boolean =>
  context.isIdle() && !settling(context) && (context as HostGates).isPromptPending?.() !== true &&
  !hostHoldsInput(context);

// Pi publishes no end-of-settlement event to extensions. While later agent_settled handlers still
// run, recheck at this interval; the wait ends with the settlement, which is bounded by its handlers.
const SETTLE_RECHECK_MS = 25;

export interface AfterSettleCompaction {
  arm(context: ExtensionContext): void;
  cancel(): void;
}

// One pending post-settle compaction per session. When settlement ends with the session idle,
// `run` compacts; when a turn started instead (held input, a queued prompt), nothing runs and that
// turn's own settlement arms it again.
export const afterSettleCompaction = (
  run: (context: ExtensionContext) => Promise<unknown>,
): AfterSettleCompaction => {
  let pending: { context: ExtensionContext; timer: ReturnType<typeof setTimeout> } | undefined;
  const check = (): void => {
    const current = pending;
    if (!current) return;
    const { context } = current;
    if (!extensionContextLive(context)) { pending = undefined; return; }
    if (settling(context)) {
      current.timer = setTimeout(check, SETTLE_RECHECK_MS);
      current.timer.unref?.();
      return;
    }
    pending = undefined;
    if (idleAfterSettle(context)) void run(context).catch(() => undefined);
  };
  return {
    arm(context) {
      if (pending) { pending.context = context; return; }
      const timer = setTimeout(check, 0);
      timer.unref?.();
      pending = { context, timer };
    },
    cancel() {
      if (pending) clearTimeout(pending.timer);
      pending = undefined;
    },
  };
};
