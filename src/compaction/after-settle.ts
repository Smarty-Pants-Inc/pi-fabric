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
// run, or a prompt is in preflight (its input handler may consume it without starting a run),
// recheck with a backoff, for at most SETTLE_RECHECK_LIMIT_MS. Input Pi retains while idle (a
// follow-up a cancelled run left queued) is not waited on: the compaction is parked, and the next
// settlement arms it again. A requested intent stays pending; the threshold is read anew then.
const SETTLE_RECHECK_FIRST_MS = 25;
const SETTLE_RECHECK_MAX_MS = 1_000;
const SETTLE_RECHECK_LIMIT_MS = 120_000;

const waiting = (context: ExtensionContext): boolean =>
  settling(context) || (context as HostGates).isPromptPending?.() === true;

export interface AfterSettleCompaction {
  arm(context: ExtensionContext): void;
  cancel(): void;
  /**
   * True from the start of a post-settle compaction until Pi reports it committed or failed (or the
   * attempt ends). Pi refuses an SDK prompt then, so Fabric refuses its own human input before
   * taking it, and the sender keeps the text.
   */
  refusing(): boolean;
  /** Pi's session_compact or session_compact_failed: the compaction itself has ended. */
  compactionEnded(): void;
}

// One pending post-settle compaction per session. When settlement ends with the session idle,
// `run` compacts and resolves whether it started a compaction; when a turn started instead (held
// input, a queued prompt), nothing runs and that turn's own settlement arms it again. `after`
// runs once a started compaction has finished.
export const afterSettleCompaction = (
  run: (context: ExtensionContext) => Promise<boolean>,
  after?: (context: ExtensionContext) => void,
): AfterSettleCompaction => {
  let pending: {
    context: ExtensionContext; timer: ReturnType<typeof setTimeout>; delay: number; deadline: number;
  } | undefined;
  let running: Promise<void> | undefined;
  let compacting = false;
  const check = (): void => {
    const current = pending;
    if (!current) return;
    const { context } = current;
    if (!extensionContextLive(context)) { pending = undefined; return; }
    if (waiting(context)) {
      if (Date.now() >= current.deadline) { pending = undefined; return; }
      current.timer = setTimeout(check, current.delay);
      current.timer.unref?.();
      current.delay = Math.min(current.delay * 2, SETTLE_RECHECK_MAX_MS);
      return;
    }
    pending = undefined;
    if (!idleAfterSettle(context)) return;
    // Set synchronously with the start, so a submission in the same tick is already refused.
    compacting = true;
    const started: Promise<void> = run(context).then(attempted => attempted, () => true).then(attempted => {
      if (running === started) { running = undefined; compacting = false; }
      if (attempted) after?.(context);
    });
    running = started;
  };
  return {
    arm(context) {
      if (pending) { pending.context = context; return; }
      const timer = setTimeout(check, 0);
      timer.unref?.();
      pending = { context, timer, delay: SETTLE_RECHECK_FIRST_MS, deadline: Date.now() + SETTLE_RECHECK_LIMIT_MS };
    },
    cancel() {
      if (pending) clearTimeout(pending.timer);
      pending = undefined;
    },
    refusing() {
      return running !== undefined && compacting;
    },
    compactionEnded() {
      compacting = false;
    },
  };
};
