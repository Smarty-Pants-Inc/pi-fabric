import type { ExtensionAPI, ExtensionContext, SessionBeforeCompactEvent } from "@earendil-works/pi-coding-agent";
import type { CompactionHookOptions } from "./hook.js";

// Pi keeps an earlier summary if a later handler returns nothing. Offer this
// operation before doing any summary work. The native owner must claim during
// synchronous event dispatch and return a checkpoint or veto in its own hook.
export const nativeCompactionClaimed = (
  pi: ExtensionAPI,
  event: SessionBeforeCompactEvent,
  ctx: ExtensionContext,
  options: CompactionHookOptions,
): boolean => {
  if (options.getEngine() !== "pi") return false;
  let claimed = false;
  pi.events?.emit("pi:private-native-compaction:v1", {
    event, ctx, claim: () => { claimed = true; },
  });
  return claimed;
};
