import { performance } from "node:perf_hooks";

// Captured at load, as the bridge watchdog's timers: a caller's fake timers must not park a real lock loop.
const realSetImmediate = setImmediate;
const realNow = performance.now.bind(performance);

/** Longest stretch of synchronous file work a bridge loop runs before it yields one event-loop turn. */
export const TURN_BUDGET_MS = 25;

/**
 * An elapsed-time event-loop yield. Lock directories, temp writes and renames are synchronous, so on a
 * slow disk a long loop of them runs for seconds without a macrotask turn: awaiting resolved promises
 * is not a turn. Independent lanes on the same thread (the bridge agent's lease sample) then wait for
 * the whole loop. `yield()` resolves after a real `setImmediate` turn once `budgetMs` has passed since
 * the last one, and otherwise at once. It never shortens or skips work; it only lets other callbacks in.
 */
export interface TurnBudget { yield(): Promise<void> }

export const createTurnBudget = (budgetMs = TURN_BUDGET_MS, now: () => number = realNow): TurnBudget => {
  let since = now();
  return {
    async yield(): Promise<void> {
      if (now() - since < budgetMs) return;
      await new Promise<void>(resolve => realSetImmediate(resolve));
      since = now();
    },
  };
};
