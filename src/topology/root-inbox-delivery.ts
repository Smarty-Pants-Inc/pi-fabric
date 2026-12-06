import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import type { MeshEvent } from "../mesh/store.js";
import { fabricProvenanceOptions, fabricProvenanceSupported, fabricTurnProvenance, fabricWakeCause, fabricWakeMessage } from "../fabric-provenance.js";
import { rootInboxBudget, rootInboxMessage, type RootInboxEvent } from "./root-inbox-shared.js";

/** Retained/mixed-version events need positive, recorded admission evidence. */
const eventProvenance = (event: MeshEvent, via: "steer" | "followUp") => event.verification === "mesh" || event.verification === "bridge"
  ? fabricTurnProvenance(event.from, via, event.verification, event.principal) : undefined;

/** Pi injection stays separate from the mesh inbox's storage and pure message shaping. */
export const deliverRootInbox = (
  pi: ExtensionAPI, events: readonly RootInboxEvent[],
  options: Parameters<ExtensionAPI["sendMessage"]>[1] = { deliverAs: "followUp", triggerTurn: true },
  /** Bind the rendered content and exact details the native host carries into message_end. */
  onIssued?: (details: object, content: unknown) => void,
  /** Expired follow-up leases to retry in Pi's steering FIFO. */
  steerIds?: ReadonlySet<string>,
): string[] => {
  if (!events.length) return [];
  const seen = new Set<string>();
  events = events.filter(event => {
    const key = JSON.stringify([event.from.kind, event.from.id, event.topic, event.id]);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
  // Budget once across provenance splits. Overflow is only a pending summary, never queued
  // work, delivery evidence or a wake cause. Actions bypass ordinary row/total limits, but share
  // one rendered-action cap across every carrier (each carrier adds its own wrapper overhead).
  const { shown, overflow } = rootInboxBudget(events);
  events = shown;
  const promoted = (event: RootInboxEvent) => !event.deliveredLate && steerIds?.has(event.id) === true;
  let start = 0;
  while (start < events.length) {
    const first = events[start]!;
    const steer = promoted(first);
    const via = steer || options.deliverAs === "steer" ? "steer" : "followUp";
    const provenance = eventProvenance(first, via);
    const capable = fabricProvenanceSupported(pi);
    const key = JSON.stringify(provenance);
    let end = start + 1;
    // Keep delivery lanes separate; late actionable work remains passive context.
    while (end < events.length && Boolean(events[end]!.deliveredLate) === Boolean(first.deliveredLate) &&
      promoted(events[end]!) === steer && (!capable || JSON.stringify(eventProvenance(events[end]!, via)) === key)) end++;
    const batch = events.slice(start, end);
    const extra: readonly RootInboxEvent[] = end === events.length ? overflow : [];
    // A passive followUp records a receipt now and joins the next natural inference.
    const delivery = first.deliveredLate ? { ...options, triggerTurn: false } : steer ? { ...options, deliverAs: "steer" as const } : options;
    const message = rootInboxMessage(batch, extra);
    const wakeCauses = batch.map((event) => fabricWakeCause(event.from, "mesh", event.topic, event.id));
    // One native message can admit several sources. Keep the whole FIFO cause
    // list, including on legacy hosts that batch events from different senders.
    const issued = fabricWakeMessage(pi, message, delivery, wakeCauses);
    // Wake stamping can replace details; register after stamping, before native ingestion.
    if (issued.details && typeof issued.details === "object") onIssued?.(issued.details, issued.content);
    pi.sendMessage(issued, provenance ? fabricProvenanceOptions(pi, delivery, provenance) : delivery);
    start = end;
  }
  return events.map((event) => event.id);
};
