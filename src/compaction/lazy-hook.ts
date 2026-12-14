import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import type { CompactionHookOptions } from "./hook.js";
import { nativeCompactionClaimed } from "./native-owner.js";
import { registerKeptTailClaim } from "./threshold.js";

// Registration and idle lifecycle need neither the cut planner nor summary projections.
// hook.js is a stable build entry, so delayed loads survive installed-generation swaps.
export const registerLazyCompactionHook = (pi: ExtensionAPI, options: CompactionHookOptions): void => {
  registerKeptTailClaim(pi);
  pi.on("session_before_compact", async (event, context) => {
    // Without a prepared tail the sentinel has nothing for the safety guard.
    if (event.customInstructions === "__pi_vcc__" && !event.preparation?.firstKeptEntryId) return;
    if (nativeCompactionClaimed(pi, event, context, options)) return;
    const { handleKeptTailBeforeCompact, handleFabricBeforeCompact } = await import("./hook.js");
    const guarded = handleKeptTailBeforeCompact(event, context, pi, options.getEngine());
    if (guarded) return guarded;
    if (event.customInstructions === "__pi_vcc__") return;
    return handleFabricBeforeCompact(event, context, options, pi);
  });
  pi.on("session_before_tree", async (event, context) => {
    if (options.getEngine() !== "fabric" || !event.preparation.userWantsSummary
      || event.preparation.replaceInstructions === true) return;
    const { handleFabricBeforeTree } = await import("./hook.js");
    return handleFabricBeforeTree(event, context, options);
  });
};
