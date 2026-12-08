import fs from "node:fs";
import path from "node:path";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { copyFabricProvenance, fabricProvenanceOptions, fabricProvenanceSupported } from "../fabric-provenance.js";
import { followUpFile, followUpState, settleFollowUp, followUpMessage, followUpMessageId, releaseFollowUpPayload } from "../agents/follow-up-delivery.js";
import { failFollowUpAdmission, markFollowUpBatch, nextFollowUpAssistantOrdinal, skipFollowUpAnswer } from "./follow-up-answer.js";
import { readFinalAnswerReceipt } from "./terminal-answer.js";
import { readTerminalControl, settleTerminalControl, terminalControlInputId, terminalControlMessage, terminalControlMessageId } from "./terminal-controls.js";

// The worker SDK floor predates Pi's receipt ingress. Check the running host,
// not a package version or the presence of the loader's unsupported stub.
type FollowUpRequest = {
  registrationEpoch: string;
  requestId: string;
  sessionGeneration: string;
  text: string;
  deliverAs: "followUp";
  expandPromptTemplates: false;
};
type ReceiptIngress = ExtensionAPI & {
  submitUserMessage?: (request: FollowUpRequest) => Promise<{
    status: "accepted" | "queued" | "rejected";
    duplicate?: true;
  }>;
};
// Pi's receipt ingress limits literal text, including both private prefixes.
const MAX_RECEIPT_TEXT_BYTES = 64 * 1024;
type FollowUpMode = "all" | "one-at-a-time";
const followUpMode = (pi: ExtensionAPI): FollowUpMode | undefined => {
  if (typeof pi.getSettings !== "function") return undefined;
  const mode = pi.getSettings().followUpMode;
  return mode === "all" ? "all" : mode === undefined || mode === "one-at-a-time" ? "one-at-a-time" : undefined;
};
const projectCanShadowFollowUpMode = (ctx: ExtensionContext): boolean => {
  // An acknowledged RPC change updates the native queue and global settings.
  // getSettings() reflects that change at the boundary unless trusted project
  // settings override it. Pi exposes no separate live queue-mode getter here,
  // so leave shadowed projects on native legacy scheduling rather than guess.
  if (!ctx.isProjectTrusted?.()) return false;
  try {
    const project = JSON.parse(fs.readFileSync(path.join(ctx.cwd, ".pi", "settings.json"), "utf8"));
    return project?.followUpMode !== undefined;
  } catch (error) { return (error as NodeJS.ErrnoException).code !== "ENOENT"; }
};

/** Worker-owned files, not RPC/prompt fields, carry admission into the trusted extension. */
export default function principalDelivery(pi: ExtensionAPI): void {
  const directory = process.env.PI_FABRIC_DELIVERY_DIR;
  if (!directory) return;
  const runDirectory = path.dirname(directory);
  const attempt = process.env.PI_FABRIC_TRACKED_BATCH_ATTEMPT || undefined;
  const ingress = pi as ReceiptIngress;
  const terminalTask = process.env.PI_FABRIC_TERMINAL_TASK === "1";
  const terminal = (): boolean => terminalTask && Boolean(readFinalAnswerReceipt(runDirectory, process.env.PI_FABRIC_PARENT_RUN ?? ""));
  const legacyHeld = new Map<string, () => void>();
  const legacySubmitted = new Set<string>();
  const held = new Map<string, FollowUpRequest>();
  const attempted = new Set<string>();
  const awaitingOccurrence = new Set<string>();
  let admissionFailed = false;
  // Only native user starts can identify new consumption. Historical tracked
  // IDs still go through the receipt filter but cannot trigger a notice/skip.
  const newTracked = new Map<string, { timestamp: number; capable: boolean }>();
  let cancelledContinuation: { id: string; timestamp: number } | undefined;
  const unwrap = (text: string): { controlId?: string; text: string } => {
    const controlId = terminalTask ? terminalControlMessageId(text) : undefined;
    return controlId ? { controlId, text: text.slice(terminalControlMessage(controlId, "").length) } : { text };
  };
  if (attempt) {
    pi.on("message_start", ({ message }) => {
      if (message.role === "assistant") {
        const ordinal = nextFollowUpAssistantOrdinal(attempt);
        if (cancelledContinuation) skipFollowUpAnswer(runDirectory, attempt, ordinal);
        return;
      }
      if (message.role !== "user") return;
      const first = Array.isArray(message.content) ? message.content[0] : undefined;
      const { controlId, text } = unwrap(first?.type === "text" ? first.text : "");
      if (controlId && (terminal() || readTerminalControl(runDirectory, controlId)?.state === "refused")) return;
      const id = followUpMessageId(text);
      if (id && fs.existsSync(followUpFile(runDirectory, id))) {
        newTracked.set(id, { timestamp: message.timestamp, capable: awaitingOccurrence.delete(id) });
      } else {
        cancelledContinuation = undefined;
      }
    });
    pi.on("agent_settled", () => {
      cancelledContinuation = undefined;
      newTracked.clear();
    });
  }

  const discardHeld = (): void => {
    for (const id of legacyHeld.keys()) settleTerminalControl(runDirectory, id, "refused");
    for (const id of held.keys()) settleTerminalControl(runDirectory, id, "refused");
    legacyHeld.clear();
    held.clear();
  };
  if (terminalTask) process.on("fabric-terminal-answer", directory => { if (directory === runDirectory) discardHeld(); });
  const recordAdmissionFailure = (): void => {
    admissionFailed = true;
    if (attempt) failFollowUpAdmission(runDirectory, attempt);
  };
  const submit = async (request: FollowUpRequest, boundary: boolean): Promise<boolean> => {
    const id = request.requestId;
    const file = followUpFile(runDirectory, id);
    if (terminal()) { settleTerminalControl(runDirectory, id, "refused"); return false; }
    if (followUpState(file) !== "queued") { releaseFollowUpPayload(file); return false; }
    attempted.add(id);
    // Idle ingress may publish its user start before the submit promise returns.
    awaitingOccurrence.add(id);
    let receipt: Awaited<ReturnType<NonNullable<ReceiptIngress["submitUserMessage"]>>>;
    try {
      receipt = await ingress.submitUserMessage!(request);
    } catch {
      // A throw need not prove that nothing was enqueued. Don't retry or
      // discard earlier admissions; let Pi drain whatever it already owns.
      if (followUpState(file) !== "cancelled") recordAdmissionFailure();
      return false;
    }
    if (receipt.status === "rejected") {
      awaitingOccurrence.delete(id);
      if (followUpState(file) !== "cancelled") recordAdmissionFailure();
      releaseFollowUpPayload(file);
      return false;
    }
    if (receipt.duplicate) {
      awaitingOccurrence.delete(id);
      return false; // A historical success is not a slot in the next batch.
    }
    if (boundary && receipt.status !== "queued") recordAdmissionFailure();
    return receipt.status === "queued";
  };
  // Preserve both base flush points and their eligibility, including events
  // without an outcome. Only the capable path requires explicit completion.
  const flushLegacy = (event: { outcome?: string }, ctx: ExtensionContext): void => {
    if (terminal()) { discardHeld(); return; }
    if (ctx.signal?.aborted || event.outcome === "aborted" || event.outcome === "error") return;
    for (const [id, deliver] of legacyHeld) { deliver(); legacyHeld.delete(id); }
  };
  const flushBatch = async (ctx: ExtensionContext, pending: number | undefined): Promise<void> => {
    let queued = false;
    while (held.size > 0 && !ctx.signal?.aborted && !admissionFailed) {
      if (terminal()) { discardHeld(); return; }
      const mode = followUpMode(pi);
      if (!mode) { recordAdmissionFailure(); return; }
      if (mode === "one-at-a-time" && (queued || pending)) return;
      const request = held.values().next().value!;
      held.delete(request.requestId);
      if (await submit(request, true)) queued = true;
      // A command can add an ID (or change the mode) during native preflight.
      // Choose the next eligible ID from the live FIFO after every await.
    }
  };
  let listening = false;
  const listen = (): void => {
    if (listening) return;
    listening = true;
    pi.on("turn_end", flushLegacy);
    // Keep Pi's no-handler path before Fabric starts listening. A command
    // arriving after the boundary has taken its handler snapshot is T5.
    pi.on("agent_before_settle", (event, ctx) => {
      flushLegacy(event, ctx);
      if (held.size > 0 && event.outcome === "completed") {
        return flushBatch(ctx, event.context?.pendingMessages?.length);
      }
    });
    pi.on("input", event => {
      if (terminal()) {
        const controlId = terminalControlInputId(event.text);
        if (controlId) settleTerminalControl(runDirectory, controlId, "refused");
        return { action: "handled" };
      }
      if (event.source !== "extension") return;
      const nested = unwrap(event.text);
      const id = followUpMessageId(event.text) ?? (nested.controlId ? followUpMessageId(nested.text) : undefined);
      // Base only recognized a top-level follow-up here. Enable the nested
      // terminal-control gate only for receipt-ingress submissions.
      if (id && (!nested.controlId || awaitingOccurrence.has(id)) && followUpState(followUpFile(runDirectory, id)) !== "queued") {
        return { action: "handled" };
      }
    });
    pi.on("message_end", event => {
      if (!terminalTask || event.message.role !== "user" || !Array.isArray(event.message.content)) return;
      const first = event.message.content[0];
      if (first?.type !== "text") return;
      const { controlId, text } = unwrap(first.text);
      if (!controlId) return;
      // Strip only untracked controls before persistence. Tracked controls
      // keep their on-journal identity and settle only in provider context.
      if (followUpMessageId(text)) return;
      settleTerminalControl(runDirectory, controlId, "delivered");
      return { message: { ...event.message, content: [{ ...first, text }, ...event.message.content.slice(1)] } };
    });
    pi.on("context", event => {
      const seen = new Set<string>();
      const messages: typeof event.messages = [];
      let cancelledTail: { id: string; index: number; timestamp: number } | undefined;
      for (let message of event.messages) {
        if (message.role !== "user" || !Array.isArray(message.content)) { messages.push(message); continue; }
        const content = message.content;
        let first = content[0];
        if (first?.type !== "text") { messages.push(message); continue; }
        const { controlId, text } = unwrap(first.text);
        if (controlId) {
          if (terminal()) { settleTerminalControl(runDirectory, controlId, "refused"); continue; }
          if (readTerminalControl(runDirectory, controlId)?.state === "refused") continue;
          first = { ...first, text };
          message = { ...message, content: [first, ...content.slice(1)] };
        }
        const id = followUpMessageId(first.text);
        if (!id) {
          if (controlId) settleTerminalControl(runDirectory, controlId, "delivered");
          messages.push(message);
          continue;
        }
        const file = followUpFile(runDirectory, id);
        if (!fs.existsSync(file)) { messages.push(message); continue; }
        if (seen.has(id)) continue;
        seen.add(id);
        // Exact-session resume may already contain this ID. Keep the existing
        // receipt filter, but don't invent an admission from journal text.
        try {
          const admission = JSON.parse(fs.readFileSync(file, "utf8"));
          if (admission.messageId !== id || !Number.isSafeInteger(admission.deadlineAt)) continue;
        } catch { continue; }
        // Only actual context consumption competes with cancellation for a
        // final receipt. Native enqueue itself does not take a claim.
        const state = settleFollowUp(file, "delivered");
        releaseFollowUpPayload(file);
        const start = newTracked.get(id);
        const fresh = start !== undefined && start.timestamp === message.timestamp;
        if (state === "cancelled" && ((fresh && start.capable) ||
          (cancelledContinuation?.id === id && cancelledContinuation.timestamp === message.timestamp))) {
          cancelledTail = { id, index: messages.length, timestamp: message.timestamp };
        }
        if (state !== "delivered") continue;
        if (fresh) cancelledContinuation = undefined;
        if (controlId) settleTerminalControl(runDirectory, controlId, "delivered");
        messages.push({ ...message, content: [{ ...first, text: first.text.slice(followUpMessage(id, "").length) }, ...content.slice(1)] });
      }
      newTracked.clear();
      if (cancelledTail) {
        let last = messages.length - 1;
        for (let tail = messages[last]; tail && (tail.role === "system" ||
          (tail.role === "bashExecution" && tail.excludeFromContext)); tail = messages[--last]) { /* not provider-visible */ }
        if (last < cancelledTail.index && messages[last]?.role === "assistant") {
          const { id, index, timestamp } = cancelledTail;
          // Rewrite only this request. Keep the cause across tool requests
          // and retries; a legitimate user occurrence resets it above.
          cancelledContinuation = { id, timestamp };
          messages.splice(index, 0, {
            role: "user",
            content: [{ type: "text", text: "A queued follow-up was cancelled before delivery." }],
            timestamp,
          });
        }
      }
      return { messages };
    });
  };
  // Already delivered inputs still carry transport identities in native history.
  // Restore the context gate on exact-session resume even without an envelope.
  pi.on("session_start", () => { if (terminalTask || fs.existsSync(path.join(runDirectory, "follow-ups"))) listen(); });
  pi.registerCommand("fabric-delivery", {
    description: "Consume one private Fabric worker delivery (host-only)",
    handler: async (id, ctx) => {
      if (!/^[0-9a-f-]{36}$/.test(id)) throw new Error("Invalid Fabric delivery id");
      if (terminal()) { settleTerminalControl(runDirectory, id, "refused"); return; }
      const file = path.join(directory, id + ".json");
      const receipt = followUpFile(runDirectory, id);
      // Cancellation may release an envelope before its command is ingested.
      if (!fs.existsSync(file) && ["delivered", "cancelled"].includes(followUpState(receipt))) return;
      // No files supplied by the model are read: the directory is pinned by the launching worker.
      const item = JSON.parse(fs.readFileSync(file, "utf8")) as { message?: unknown; images?: unknown; provenance?: unknown; delivery?: unknown; followUpId?: unknown; controlId?: unknown };
      const provenance = copyFabricProvenance(item.provenance);
      const tracked = item.followUpId === id && item.delivery === "followUp";
      const control = terminalTask && item.controlId === id ? readTerminalControl(runDirectory, id) : undefined;
      if ((!provenance && !control) || typeof item.message !== "string" ||
        (item.delivery !== "steer" && item.delivery !== "followUp")) throw new Error("Invalid Fabric worker delivery");
      const message = control ? terminalControlMessage(id, item.message) : item.message;
      const content = Array.isArray(item.images) && item.images.length
        ? [{ type: "text", text: message }, ...item.images] : message;
      if (tracked) {
        listen();
        const admission = JSON.parse(fs.readFileSync(receipt, "utf8"));
        if (admission.messageId !== id || !Number.isSafeInteger(admission.deadlineAt)) throw new Error("Invalid follow-up admission");
        if (followUpState(receipt) !== "queued") { releaseFollowUpPayload(receipt); return; }
        if (attempted.has(id) || held.has(id)) return;
        const trackedText = followUpMessage(id, item.message);
        const identifiedText = control ? terminalControlMessage(id, trackedText) : trackedText;
        const generation = (ctx as ExtensionContext & { userMessageSessionGeneration?: unknown }).userMessageSessionGeneration;
        // Receipt ingress accepts bounded text and has no native provenance
        // slot. Keep the original send path for anything it cannot preserve.
        if (attempt && typeof ingress.submitUserMessage === "function" && typeof generation === "string" && generation.length > 0 &&
          typeof content === "string" && (!provenance || !fabricProvenanceSupported(pi)) &&
          Buffer.byteLength(identifiedText, "utf8") <= MAX_RECEIPT_TEXT_BYTES &&
          followUpMode(pi) && !projectCanShadowFollowUpMode(ctx)) {
          if (admissionFailed || legacySubmitted.has(id) || legacyHeld.has(id)) return;
          // Publish custody before holding or submitting. Even idle admission
          // can lose to cancellation before context: never seal a notice reply.
          markFollowUpBatch(runDirectory, attempt);
          const request: FollowUpRequest = {
            registrationEpoch: attempt, requestId: id, sessionGeneration: generation,
            text: identifiedText, deliverAs: "followUp", expandPromptTemplates: false,
          };
          if (ctx.isIdle() && held.size === 0) await submit(request, false);
          else held.set(id, request); // Alarm expiry never dequeues it.
        } else {
          const deliver = (): void => {
            if (terminal()) { if (control) settleTerminalControl(runDirectory, id, "refused"); return; }
            if (legacySubmitted.has(id) || followUpState(receipt) !== "queued") return;
            legacySubmitted.add(id);
            const identified = typeof content === "string" ? identifiedText
              : [{ type: "text", text: identifiedText }, ...content.slice(1)];
            pi.sendUserMessage(identified as Parameters<ExtensionAPI["sendUserMessage"]>[0],
              provenance ? fabricProvenanceOptions(pi, { deliverAs: "followUp" }, provenance) : { deliverAs: "followUp" });
          };
          if (ctx.isIdle()) deliver();
          else legacyHeld.set(id, deliver);
        }
        // Held/native-queued payloads remain worker-owned across replacement.
        releaseFollowUpPayload(receipt);
      } else {
        pi.sendUserMessage(content as Parameters<ExtensionAPI["sendUserMessage"]>[0],
          provenance ? fabricProvenanceOptions(pi, { deliverAs: item.delivery }, provenance) : { deliverAs: item.delivery });
        fs.unlinkSync(file);
      }
    },
  });
}
