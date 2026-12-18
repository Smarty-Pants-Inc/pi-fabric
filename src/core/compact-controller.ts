import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import { hostHoldsInput, type AutoCompactionTrigger } from "../compaction/threshold.js";
import {
  compactionRequestBoundsError,
  encodeCompactionRequest,
} from "../compaction/instructions.js";

// A pending-intent controller for the host Pi session's context compaction.
//
// Compaction here is a deliberate, advisory-then-committed act: the model (or a
// skill) requests a compaction by calling `request()`, which only records the
// *intent*. The host commits it later at a safe boundary — `agent_settled`,
// never mid-turn and never while a turn is in flight — by calling
// `maybeCommit(context)`, which forwards to `ExtensionContext.compact()`.
//
// This mirrors Schema's harness-enforced gate: there is exactly one write path
// from thought (intent) to action (commit), and the host — not the model —
// decides when it is safe. The model cannot compact the running context
// directly; it can only ask, and the ask is a single replaceable slot.

export interface CompactRequestIntent {
  reason?: string;
  instructions?: string;
  preserve?: string[];
  requestedBy?: string;
}

export interface CompactPendingIntent {
  reason?: string;
  instructions?: string;
  preserve?: string[];
  requestedBy: string;
  requestedAt: number;
}

type CompactCommitStatus = "committed" | "cancelled" | "failed";


export interface CompactLastCommit {
  at: number;
  requestedBy: string;
  status: CompactCommitStatus;
  summary?: string;
  tokensBefore?: number;
  estimatedTokensAfter?: number;
  error?: string;
}

// Host-initiated compaction at a settled boundary: the output-reserve
// headroom trigger or a configured model threshold.
export interface CompactAutoTrigger {
  at: number;
  trigger: AutoCompactionTrigger;
  committed: boolean;
}

export interface CompactStatus {
  pending?: CompactPendingIntent;
  last?: CompactLastCommit;
  lastAuto?: CompactAutoTrigger;
}

export interface CompactControllerHooks {
  // A late Main handoff may be deferred by Pi without appearing in its pending count.
  hasDeferredInput?: () => boolean;
  // Fired when a new intent is recorded (request replaces any pending one).
  onRequest?: (intent: CompactPendingIntent) => void;
  // Fired when the host settles a recorded intent: "committed" when pi
  // applied the compaction, "cancelled" when pi reports "Compaction
  // cancelled" / "Already compacted" / "Nothing to compact (session too
  // small)" (the intent is still cleared; the raw pi message is kept in
  // `error`), and "failed" for any other error.
  onCommit?: (info: CompactLastCommit) => void;
}

const DEFAULT_REQUESTED_BY = "model";

// Pi rejects a manual compaction with these exact messages when there is
// nothing to do: the user cancelled it, the session is already compacted, or
// the session is below keepRecentTokens so every message would be kept
// anyway. Nothing was compacted, so the commit settles as a quiet
// "cancelled" instead of a failure. Exact matches only — a message merely
// containing one of these phrases (for example a provider error quoting it)
// stays a failure.
const BENIGN_COMPACT_MESSAGES = new Set([
  "Compaction cancelled",
  "Already compacted",
  "Nothing to compact (session too small)",
]);

const isString = (value: unknown): value is string =>
  typeof value === "string" && value.length > 0;

const checkedPreserve = (value: unknown): string[] | undefined => {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || !value.every((item) => typeof item === "string")) {
    throw new Error("compact preserve must be an array of strings");
  }
  return [...value];
};

export class CompactController {
  #pending: CompactPendingIntent | undefined;
  #last: CompactLastCommit | undefined;
  #lastAuto: CompactAutoTrigger | undefined;
  #inFlight: Promise<void> | undefined;
  readonly #hooks: CompactControllerHooks;

  constructor(hooks: CompactControllerHooks = {}) {
    this.#hooks = hooks;
  }

  // Record a pending compaction intent. A single slot: a new request replaces
  // any pending one, keeping the latest instructions.
  request(intent: CompactRequestIntent): CompactPendingIntent {
    const preserve = checkedPreserve(intent.preserve);
    const request = {
      ...(intent.instructions !== undefined ? { instructions: intent.instructions } : {}),
      ...(preserve !== undefined ? { preserve } : {}),
    };
    const boundsError = compactionRequestBoundsError(request);
    if (boundsError) throw new Error(boundsError.message);
    if (preserve !== undefined) encodeCompactionRequest(request);
    const pending: CompactPendingIntent = {
      requestedBy: isString(intent.requestedBy) ? intent.requestedBy! : DEFAULT_REQUESTED_BY,
      requestedAt: Date.now(),
      ...(isString(intent.reason) ? { reason: intent.reason } : {}),
      ...(isString(intent.instructions) ? { instructions: intent.instructions } : {}),
      ...(preserve !== undefined ? { preserve } : {}),
    };
    this.#pending = pending;
    this.#hooks.onRequest?.(pending);
    return pending;
  }

  // Clear a pending intent without committing. Safe to call when nothing is
  // pending.
  cancel(): void {
    this.#pending = undefined;
  }

  // Recorded by the host after a threshold or headroom compaction attempt.
  noteAutoCompaction(trigger: AutoCompactionTrigger, committed: boolean): void {
    this.#lastAuto = { at: Date.now(), trigger, committed };
  }

  status(): CompactStatus {
    return {
      ...(this.#pending ? { pending: this.#pending } : {}),
      ...(this.#last ? { last: this.#last } : {}),
      ...(this.#lastAuto ? { lastAuto: this.#lastAuto } : {}),
    };
  }

  get hasDeferredInput(): boolean { return this.#hooks.hasDeferredInput?.() === true; }

  // Commit the pending intent at a safe boundary. Called and awaited from the
  // host `agent_settled` event so Pi cannot publish its public settled event
  // until the callback-based compaction API has completed or failed.
  async maybeCommit(context: ExtensionContext): Promise<void> {
    if (this.#inFlight) return this.#inFlight;
    const pending = this.#pending;
    if (!pending) return;
    // Admitted input goes first; the intent stays pending for the next settle (see hostHoldsInput).
    if (hostHoldsInput(context, this.hasDeferredInput)) return;

    const requestedBy = pending.requestedBy;
    const instructions = pending.preserve
      ? encodeCompactionRequest({
          ...(pending.instructions !== undefined ? { instructions: pending.instructions } : {}),
          preserve: pending.preserve,
        })
      : pending.instructions;
    const committing = pending;
    const clearCommittedIntent = (): void => {
      if (this.#pending === committing) this.#pending = undefined;
    };

    let settle!: () => void;
    const completion = new Promise<void>((resolve) => {
      settle = resolve;
    });
    this.#inFlight = completion;
    let callbackSettled = false;
    const finish = (apply: () => void): void => {
      if (callbackSettled) return;
      callbackSettled = true;
      try {
        apply();
      } finally {
        settle();
      }
    };

    try {
      if (context.signal?.aborted) {
        finish(() => {
          this.#last = {
            at: Date.now(),
            requestedBy,
            status: "failed",
            error: "Compaction aborted before it started",
          };
          clearCommittedIntent();
          this.#hooks.onCommit?.(this.#last);
        });
      } else {
        context.compact({
          ...(instructions ? { customInstructions: instructions } : {}),
          onComplete: (result) => finish(() => {
            this.#last = {
              at: Date.now(),
              requestedBy,
              status: "committed",
              summary: result.summary,
              tokensBefore: result.tokensBefore,
              ...(result.estimatedTokensAfter !== undefined
                ? { estimatedTokensAfter: result.estimatedTokensAfter }
                : {}),
            };
            clearCommittedIntent();
            this.#hooks.onCommit?.(this.#last);
          }),
          onError: (error) => finish(() => {
            const message = error?.message ?? "Compaction error";
            clearCommittedIntent();
            const cancelled = BENIGN_COMPACT_MESSAGES.has(message);
            this.#last = {
              at: Date.now(),
              requestedBy,
              status: cancelled ? "cancelled" : "failed",
              error: message,
            };
            this.#hooks.onCommit?.(this.#last);
          }),
        });
      }
      await completion;
    } catch (error) {
      finish(() => {
        this.#last = {
          at: Date.now(),
          requestedBy,
          status: "failed",
          error: error instanceof Error ? error.message : "Compaction failed to start",
        };
        clearCommittedIntent();
        this.#hooks.onCommit?.(this.#last);
      });
      await completion;
    } finally {
      if (this.#inFlight === completion) this.#inFlight = undefined;
    }
  }
}
