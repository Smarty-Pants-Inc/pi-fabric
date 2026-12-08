import fs from "node:fs";
import path from "node:path";
import type { ContextEvent, ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { copyFabricProvenance, fabricProvenanceOptions, fabricProvenanceSupported } from "../fabric-provenance.js";
import { followUpFile, followUpState, settleFollowUp, followUpMessage, followUpMessageId, releaseFollowUpPayload, type FollowUpDeliveryState } from "../agents/follow-up-delivery.js";
import { writeFileAtomic } from "../core/atomic-write.js";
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
    reason?: string;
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

const CANCELLED_NOTICE = "A queued follow-up was cancelled before delivery.";
// Exact-session replay can use a new attempt (or a legacy route for a queued ID).
// Keep eligibility beside the admission, tied to the actual B user occurrence.
const ingressOccurrence = (file: string, timestamp: number): string => `${file}.ingress-${timestamp}`;
type ContextMessage = ContextEvent["messages"][number];
const conversationRole = (message: ContextMessage, model: ExtensionContext["model"]): "user" | "assistant" | "toolResult" | undefined => {
  // Role projection only: mirror Pi's convertToLlm and the relevant wire
  // omissions without importing a second Pi or rewriting any retained entry.
  switch (message.role) {
    case "user":
    case "custom": {
      const { content } = message;
      if (model?.api === "anthropic-messages" && !(typeof content === "string" ? content.trim() :
        content.some(block => block.type === "image" || block.text.trim()))) return;
      return "user";
    }
    case "branchSummary":
    case "compactionSummary": return "user";
    case "bashExecution": return message.excludeFromContext ? undefined : "user";
    case "toolResult": return "toolResult";
    case "assistant": {
      if (message.stopReason === "error" || message.stopReason === "aborted") return;
      if (model?.api === "anthropic-messages") {
        const sameModel = message.api === model.api && message.model === model.id && message.provider === model.provider;
        if (!message.content.some(block => {
          if (block.type === "toolCall") return true;
          if (block.type === "text") return Boolean(block.text.trim());
          return block.redacted ? sameModel : Boolean(block.thinking.trim());
        })) return;
      }
      return "assistant";
    }
    default: return; // System and unconverted custom roles are not conversational neighbors.
  }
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
  let admissionStop: "uncertain" | "failed" | undefined;
  // Fresh input is tracked separately from historical gap repair. Only native
  // starts observed in this attempt can drive the assistant attribution.
  const newTracked = new Map<string, { timestamp: number; capable: boolean }>();
  const newOtherInputs = new Set<string>();
  const inputOccurrence = (message: ContextMessage): string => `${message.role}:${message.timestamp}`;
  let cancelledContinuation = false;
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
      if (message.role === "custom" || message.role === "bashExecution") {
        newOtherInputs.add(inputOccurrence(message));
      }
      if (message.role !== "user") return;
      const first = Array.isArray(message.content) ? message.content[0] : undefined;
      const { controlId, text } = unwrap(first?.type === "text" ? first.text : "");
      if (controlId && (terminal() || readTerminalControl(runDirectory, controlId)?.state === "refused")) return;
      const id = followUpMessageId(text);
      const file = id ? followUpFile(runDirectory, id) : undefined;
      if (id && file && fs.existsSync(file)) {
        const capable = awaitingOccurrence.delete(id);
        newTracked.set(id, { timestamp: message.timestamp, capable });
        // Start is before journal persistence and provider CAS. Mark only a
        // real ingress occurrence, not held, rejected or merely queued IDs.
        if (capable && Number.isSafeInteger(message.timestamp)) {
          writeFileAtomic(ingressOccurrence(file, message.timestamp), "", { durable: true });
        }
      } else {
        newOtherInputs.add(inputOccurrence(message));
      }
    });
    pi.on("agent_settled", () => {
      cancelledContinuation = false;
      newTracked.clear();
      newOtherInputs.clear();
    });
  }

  const discardHeld = (): void => {
    for (const id of legacyHeld.keys()) settleTerminalControl(runDirectory, id, "refused");
    for (const id of held.keys()) settleTerminalControl(runDirectory, id, "refused");
    legacyHeld.clear();
    held.clear();
  };
  if (terminalTask) process.on("fabric-terminal-answer", directory => { if (directory === runDirectory) discardHeld(); });
  const recordAdmissionFailure = (messageId: string, reason: string): void => {
    if (admissionStop === "failed") return;
    admissionStop = "failed";
    if (attempt) failFollowUpAdmission(runDirectory, attempt, { messageId, reason });
  };
  const submit = async (request: FollowUpRequest, boundary: boolean): Promise<boolean> => {
    if (admissionStop) return false;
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
      // Unknown handoff: keep occurrence tracking in case Pi did enqueue.
      // Stop B submissions without publishing a definitive refusal or retrying.
      admissionStop ??= "uncertain";
      return false;
    }
    if (receipt.status === "rejected") {
      awaitingOccurrence.delete(id);
      if (followUpState(file) === "queued") {
        recordAdmissionFailure(id, receipt.reason ?? "missing_native_rejection_reason");
      }
      return false; // No custody change: cancellation owns cleanup; queued stays replayable.
    }
    if (receipt.duplicate) {
      awaitingOccurrence.delete(id);
      return false; // A historical success is not a slot in the next batch.
    }
    if (boundary && receipt.status !== "queued") recordAdmissionFailure(id, "unexpected_boundary_accept");
    return receipt.status === "queued";
  };
  // Preserve both base flush points and their eligibility, including events
  // without an outcome. Only the capable path requires explicit completion.
  const flushLegacy = (event: { outcome?: string }, ctx: ExtensionContext): void => {
    if (terminal()) { discardHeld(); return; }
    if (admissionStop === "failed" || ctx.signal?.aborted || event.outcome === "aborted" || event.outcome === "error") return;
    for (const [id, deliver] of legacyHeld) { deliver(); legacyHeld.delete(id); }
  };
  const flushBatch = async (ctx: ExtensionContext, pending: number | undefined): Promise<void> => {
    let queued = false;
    while (held.size > 0 && !ctx.signal?.aborted && !admissionStop) {
      if (terminal()) { discardHeld(); return; }
      const request = held.values().next().value!;
      const mode = followUpMode(pi);
      if (!mode) {
        held.delete(request.requestId);
        if (followUpState(followUpFile(runDirectory, request.requestId)) === "queued") {
          recordAdmissionFailure(request.requestId, "follow_up_mode_unavailable");
        }
        continue;
      }
      if (mode === "one-at-a-time" && (queued || pending)) return;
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
    pi.on("context", (event, ctx) => {
      const seen = new Map<string, FollowUpDeliveryState | undefined>();
      const messages: typeof event.messages = [];
      const model = ctx?.model;
      let gap: { index: number; timestamp: number } | undefined;
      let afterAssistant = false;
      let liveInput = false;
      let cancelledInput = false;
      const insertNotice = (): void => {
        if (!gap) return;
        messages.splice(gap.index, 0, {
          role: "user",
          content: [{ type: "text", text: CANCELLED_NOTICE }],
          timestamp: gap.timestamp,
        });
      };
      const keep = (message: ContextMessage, fresh = newOtherInputs.size > 0 && newOtherInputs.has(inputOccurrence(message))): void => {
        const role = conversationRole(message, model);
        if (role) {
          if (role === "assistant") insertNotice();
          gap = undefined;
          // Tool results already separate conversation roles. Pi also fills in
          // missing results, so never treat a tool call as a bare assistant tail.
          afterAssistant = message.role === "assistant" && !message.content.some(block => block.type === "toolCall");
          if (role === "user" && fresh) liveInput = true;
        }
        messages.push(message);
      };
      for (let message of event.messages) {
        if (message.role !== "user" || !Array.isArray(message.content)) { keep(message); continue; }
        const content = message.content;
        let first = content[0];
        if (first?.type !== "text") { keep(message); continue; }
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
          keep(message);
          continue;
        }
        const file = followUpFile(runDirectory, id);
        if (!fs.existsSync(file)) { keep(message); continue; }
        const duplicate = seen.has(id);
        if (!duplicate) {
          seen.set(id, undefined);
          // Exact-session resume can have several occurrences of this ID.
          // Preserve deduplication and never invent an admission from text.
          try {
            const admission = JSON.parse(fs.readFileSync(file, "utf8"));
            if (admission.messageId !== id || !Number.isSafeInteger(admission.deadlineAt)) continue;
          } catch { continue; }
          // Only provider context competes with cancellation for a final receipt.
          seen.set(id, settleFollowUp(file, "delivered"));
          releaseFollowUpPayload(file);
        }
        const state = seen.get(id);
        const start = newTracked.get(id);
        const fresh = start !== undefined && start.timestamp === message.timestamp;
        if (state === "cancelled" && (!fresh || start.capable) && Number.isSafeInteger(message.timestamp) &&
          fs.existsSync(ingressOccurrence(file, message.timestamp))) {
          if (fresh) cancelledInput = true;
          if (afterAssistant) gap ??= { index: messages.length, timestamp: message.timestamp };
        }
        if (state !== "delivered" || duplicate) continue;
        if (controlId) settleTerminalControl(runDirectory, controlId, "delivered");
        keep({ ...message, content: [{ ...first, text: first.text.slice(followUpMessage(id, "").length) }, ...content.slice(1)] }, fresh);
      }
      insertNotice(); // If still open, this gap would leave a bare assistant last.
      // A past notice never determines the current answer. Carry a current
      // cancellation-only cause through tools/retries until real input wins CAS.
      if (liveInput || cancelledInput) cancelledContinuation = cancelledInput && !liveInput;
      newTracked.clear();
      newOtherInputs.clear();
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
        if (admissionStop === "failed" || attempted.has(id) || held.has(id)) return;
        const trackedText = followUpMessage(id, item.message);
        const identifiedText = control ? terminalControlMessage(id, trackedText) : trackedText;
        const generation = (ctx as ExtensionContext & { userMessageSessionGeneration?: unknown }).userMessageSessionGeneration;
        // Receipt ingress accepts bounded text and has no native provenance
        // slot. Keep the original send path for anything it cannot preserve.
        if (attempt && typeof ingress.submitUserMessage === "function" && typeof generation === "string" && generation.length > 0 &&
          typeof content === "string" && (!provenance || !fabricProvenanceSupported(pi)) &&
          Buffer.byteLength(identifiedText, "utf8") <= MAX_RECEIPT_TEXT_BYTES &&
          followUpMode(pi) && !projectCanShadowFollowUpMode(ctx)) {
          if (admissionStop || legacySubmitted.has(id) || legacyHeld.has(id)) return;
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
          // Held/native-queued payloads remain worker-owned across replacement.
          releaseFollowUpPayload(receipt);
        }
      } else {
        pi.sendUserMessage(content as Parameters<ExtensionAPI["sendUserMessage"]>[0],
          provenance ? fabricProvenanceOptions(pi, { deliverAs: item.delivery }, provenance) : { deliverAs: item.delivery });
        fs.unlinkSync(file);
      }
    },
  });
}
