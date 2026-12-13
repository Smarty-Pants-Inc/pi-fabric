import type { ExtensionContext } from "@earendil-works/pi-coding-agent";
import { nativeRecoveryCarrierIdentities } from "./core/native-recovery.js";
import type { HeldAgentMessage } from "./main-agent.js";
import { hasDeliveryOutcome } from "./mesh/delivery-outcomes.js";

export type MainRestartDecision = "unsent" | "native" | "uncertain";
type Carrier = { customType: string; details?: unknown };

/** Main's run log is Pi's append-only session, not a child worker's events file.
 * Pi awaits message_end (including appendReceivedCustomMessage) BEFORE preparing
 * the provider request. Absence is useful only for an already flushed session,
 * with the complete, confirmed file and Pi's all-branch view in agreement. */
export function mainRestartEvidence(
  manager: ExtensionContext["sessionManager"] & { isPersisted?(): boolean }, sessionId: string, meshRoot: string,
  scan: (file: string, visit: (line: string) => void) => void,
): (item: HeldAgentMessage) => MainRestartDecision {
  const file = manager.getSessionFile();
  if (!file || manager.isPersisted?.() === false || !sessionId || manager.getSessionId() !== sessionId) {
    throw new Error("No persistent Main session");
  }
  const entries = manager.getEntries();
  let index = -1;
  scan(file, line => {
    if (index === -1) {
      const header = JSON.parse(line);
      if (header.type !== "session" || header.id !== sessionId) throw new Error("Wrong Main session");
    } else if (!entries[index]?.id || JSON.stringify(entries[index]) !== line) {
      // Includes malformed lines skipped by the host, rewrites and memory-only entries.
      throw new Error("Main session and input receipts disagree");
    }
    index++;
  });
  if (index !== entries.length) throw new Error("Incomplete Main session");

  const seen = new Set<string>(), pending = new Set<string>(), requests = new Set<string>();
  const links = new Set(entries.map(entry => (entry as { unsentInputId?: string }).unsentInputId));
  const record = (message: Carrier, ids: Set<string>) => {
    const carrier = nativeRecoveryCarrierIdentities({ customType: message.customType, details: message.details });
    if (message.customType === "pi-fabric-agent-message" && !carrier.carrierIds.length) throw new Error("Missing Main carrier identity");
    for (const id of carrier.carrierIds) ids.add(id);
    for (const id of carrier.deliveryIds) ids.add(`delivery:${id}`);
    for (const id of carrier.inboxIds) ids.add(`inbox:${id}`);
  };
  let flushed = false, lastRun = 0;
  for (const entry of entries) {
    if (entry.type === "custom_message") record(entry, seen);
    if (entry.type === "custom" && entry.customType === "pi.unsent-input") {
      // A linked append consumes the outbox even if a hook changed the message.
      // An unlinked entry belongs to Pi, including drafts and off-branch inputs.
      const { message } = entry.data as { message: Carrier };
      record(message, links.has(entry.id) ? seen : pending);
    }
    const assistant = entry.type === "message" && entry.message.role === "assistant";
    if (assistant) flushed = true;
    // An intervening run without an attributable receipt is a veto, not a retry
    // signal. Time alone is never proof that an input was (or wasn't) delivered.
    const wake = entry.type === "custom" && (entry.customType === "pi-fabric.wake-cause" || entry.customType === "pi-fabric.wake-diagnostic");
    if (wake) {
      // The context hook records a sender-scoped key (including mixed wakes).
      // It can veto an otherwise missing append, even within the same clock tick.
      type Source = { from?: { id?: string }; key?: string };
      const data = entry.data as Source & { causes?: Source[] };
      for (const source of [data, ...(data.causes ?? [])]) {
        if (source.key && source.from?.id) requests.add(JSON.stringify([source.from.id, source.key]));
      }
    }
    if (assistant || (entry.type === "message" && entry.message.role === "toolResult") || wake) {
      lastRun = Math.max(lastRun, Date.parse(entry.timestamp));
    }
  }
  return item => {
    const ids = [item.id, item.chain, item.deliveryId && `delivery:${item.deliveryId}`, item.inboxEventId && `inbox:${item.inboxEventId}`];
    if (ids.some(id => id && seen.has(id)) || [item.admissionKey, item.deliveryId, item.id]
      .some(key => key && requests.has(JSON.stringify([item.from.id, key])))) return "uncertain";
    if (ids.some(id => id && pending.has(id))) return "native";
    if (!flushed || !(lastRun <= item.sentAt) || !item.id || item.handed !== true ||
      item.restartHold || item.deliveryReason === "operator-halt") return "uncertain";
    const send = item.outcomeSend;
    if (send && (["delivered", "unknown", "superseded", "failed"] as const)
      .some(outcome => hasDeliveryOutcome(meshRoot, send, outcome))) return "uncertain";
    return "unsent";
  };
}
