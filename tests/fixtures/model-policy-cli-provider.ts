// Deterministic, keyless model transport for the real Pi CLI policy probe.
// Only inference is synthetic: Pi, Fabric, RPC admission and workers are real.
import fs from "node:fs";
import { createAssistantMessageEventStream, type AssistantMessage, type Model, type Api, type TranscriptContext } from "@earendil-works/pi-ai";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

const mainCode = `
const before = await agents.list({ scope: "local" });
const beforeActors = await agents.actors();
const refusals = [];
for (const action of ["spawn", "create"]) {
  try {
    if (action === "spawn") await agents.spawn({ task: "DENIED_TASK", model: "policy-probe/denied" });
    else await agents.create({ name: "DENIED_ACTOR", instructions: "Never run", model: "policy-probe/denied" });
    refusals.push({ action, admitted: true });
  } catch (error) { refusals.push({ action, name: error.name, code: error.code, message: error.message }); }
}
const afterDenied = await agents.list({ scope: "local" });
const afterDeniedActors = await agents.actors();
const parent = await agents.spawn({ task: "POLICY_TASK_PARENT", recursive: true, transport: "process" });
const taskResult = await agents.wait({ id: parent.id });
const actor = await agents.create({ name: "policy-parent", instructions: "POLICY_ACTOR_PARENT", responseMode: "text", triggerTurn: false, transport: "process" });
const actorResult = await agents.ask({ id: actor.id, message: "POLICY_ACTOR_PARENT" });
await agents.remove({ id: actor.id });
return { before, afterDenied, beforeActors, afterDeniedActors, refusals, parent, taskResult, actor, actorResult };
`;
const parentCode = (kind: string) => `
const child = await agents.spawn({ task: "POLICY_LEAF_${kind}", transport: "process" });
const result = await agents.wait({ id: child.id });
return { kind: "${kind}", child, result };
`;

// Class-table probe (POLICY_PROBE_MODE=class): every launch names a row of the temp table.
// POLICY_PROBE_MODE=class-off is its control: the same host with no table configured.
const classOff = process.env.POLICY_PROBE_MODE === "class-off";
const classMode = process.env.POLICY_PROBE_MODE === "class" || classOff;
const attemptSource = `
const attempt = async (label, call) => {
  try { const value = await call(); return { label, admitted: true, id: value && value.id }; }
  catch (error) { return { label, name: error.name, code: error.code, message: error.message }; }
};
const allowed = { model: "policy-probe/allowed", thinking: "max", transport: "process" };
`;
const classMainCode = `${attemptSource}
const before = await agents.list({ scope: "local" });
const beforeActors = await agents.actors();
const refusals = [
  await attempt("spawn:no-class", () => agents.spawn({ task: "CLASS_REFUSED no class", ...allowed })),
  await attempt("spawn:unknown-class", () => agents.spawn({ task: "CLASS_REFUSED unknown class", ...allowed, policyClass: "no-such-row" })),
  await attempt("spawn:outside-row", () => agents.spawn({ task: "CLASS_REFUSED outside row", ...allowed, policyClass: "task-simple" })),
  await attempt("spawn:expired-exception", () => agents.spawn({ task: "CLASS_REFUSED expired exception", ...allowed, model: "policy-probe/denied", policyClass: "task-simple" })),
  await attempt("spawn:fallback-outside-row", () => agents.spawn({ task: "CLASS_REFUSED fallback", transport: "process", policyClass: "task-guarded" })),
  await attempt("run:no-class", () => agents.run({ task: "CLASS_REFUSED run", ...allowed })),
  await attempt("spawn:durable-no-class", () => agents.spawn({ task: "CLASS_REFUSED durable", ...allowed, residency: "durable" })),
  await attempt("spawn:durable-outside-row", () => agents.spawn({ task: "CLASS_REFUSED durable outside row", ...allowed, residency: "durable", policyClass: "task-simple" })),
  await attempt("create:no-class", () => agents.create({ name: "class-refused-a", instructions: "Never run", model: "policy-probe/allowed", thinking: "max" })),
  await attempt("create:outside-row", () => agents.create({ name: "class-refused-b", instructions: "Never run", model: "policy-probe/allowed", thinking: "max", policyClass: "task-simple" })),
  await attempt("create:global-no-class", () => agents.create({ scope: "global", name: "class-refused-template", instructions: "Never run", ...allowed })),
  await attempt("create:global-outside-row", () => agents.create({ scope: "global", name: "class-refused-other-template", instructions: "Never run", ...allowed, policyClass: "task-simple" })),
  await attempt("create:durable-outside-row", () => agents.create({ residency: "durable", name: "class-refused-durable-actor", instructions: "Never run", ...allowed, policyClass: "task-simple" })),
];
const afterRefused = await agents.list({ scope: "local" });
const afterRefusedActors = await agents.actors();
const parent = await agents.spawn({ task: "POLICY_LEAF_TASK", ...allowed, policyClass: "task-normal" });
const taskResult = await agents.wait({ id: parent.id });
const exception = await agents.run({ task: "POLICY_LEAF_EXCEPTION", ...allowed, model: "policy-probe/denied", policyClass: "task-normal" });
const fallback = await agents.run({ task: "POLICY_LEAF_FALLBACK", transport: "process", policyClass: "task-normal" });
const durableHandle = await agents.spawn({ task: "POLICY_LEAF_DURABLE", ...allowed, residency: "durable", policyClass: "task-normal" });
const durable = await agents.wait({ id: durableHandle.id });
const actor = await agents.create({ name: "policy-parent", instructions: "POLICY_ACTOR_PARENT", responseMode: "text", triggerTurn: false, transport: "process", model: "policy-probe/allowed", thinking: "max", policyClass: "task-normal" });
const actorResult = await agents.ask({ id: actor.id, message: "POLICY_ACTOR_PARENT" });
await agents.remove({ id: actor.id });
return { before, afterRefused, beforeActors, afterRefusedActors, refusals, parent, taskResult, exception, fallback, durableHandle, durable, actor, actorResult };
`;
const classValidationCode = (nonUrlLink: boolean) => `${attemptSource}
return await attempt("invalid-policy", () => agents.run({ ...allowed, task: "POLICY_LEAF_CLASS_REFUSED invalid policy",
  policyClass: "task-normal", ${nonUrlLink ? 'model: "policy-probe/denied"' : ""} }));
`;
const classOffMainCode = `${attemptSource}
const plain = await agents.run({ task: "POLICY_LEAF_PLAIN", ...allowed });
const named = await agents.run({ task: "POLICY_LEAF_NAMED", ...allowed, policyClass: "no-such-row" });
const actor = await agents.create({ name: "policy-plain", instructions: "POLICY_LEAF_ACTOR_PLAIN", responseMode: "text", triggerTurn: false, transport: "process", model: "policy-probe/allowed", thinking: "max" });
const actorResult = await agents.ask({ id: actor.id, message: "POLICY_LEAF_ACTOR_PLAIN" });
await agents.remove({ id: actor.id });
return { plain, named, actor, actorResult };
`;
// Only Main and actors may spawn, so the nested worker of this probe is an actor activation's child.
const classParentCode = (kind: string) => `${attemptSource}
const refused = await attempt("nested:no-class", () => agents.spawn({ task: "CLASS_REFUSED nested ${kind}", ...allowed }));
const child = await agents.spawn({ task: "POLICY_LEAF_${kind}", ...allowed, policyClass: "task-normal" });
const result = await agents.wait({ id: child.id });
return { kind: "${kind}", refused, child: { id: child.id, model: child.model, modelPolicy: child.modelPolicy }, status: result.status };
`;

export default function (pi: ExtensionAPI) {
  const model: Model<Api> = {
    provider: "policy-probe", id: "allowed", name: "Offline policy probe", api: "policy-probe-api", baseUrl: "http://invalid.local",
    reasoning: true, thinkingLevelMap: { max: "max", xhigh: "xhigh" }, input: ["text"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 }, contextWindow: 200000, maxTokens: 4096,
  };
  const stream = (selected: Model<Api>, context: TranscriptContext) => {
    const events = createAssistantMessageEventStream();
    const last = context.messages.at(-1);
    const prompt = JSON.stringify(context.messages.filter((message) => message.role === "user"));
    const leaf = prompt.includes("POLICY_LEAF_");
    const main = prompt.includes("POLICY_MAIN");
    const actor = prompt.includes("POLICY_ACTOR_PARENT");
    const tool = last?.role !== "toolResult" && !leaf;
    const classMain = classOff ? classOffMainCode : prompt.includes("POLICY_MAIN validate:")
      ? classValidationCode(prompt.includes("validate:non-url-link")) : classMainCode;
    // Class mode: a parent's final answer carries its own tool result, so the probe can read the nested refusal.
    const nested = classMode && !main && !leaf && last?.role === "toolResult"
      ? ` ${(last.content as { type: string; text?: string }[]).filter(part => part.type === "text").map(part => part.text).join("")}` : "";
    const message: AssistantMessage = {
      role: "assistant", provider: selected.provider, model: selected.id, api: selected.api, timestamp: Date.now(),
      content: tool ? [{ type: "toolCall", id: `probe-${Date.now()}`, name: "fabric_exec", arguments: { code: classMode
          ? main ? classMain : classParentCode(actor ? "ACTOR" : "TASK")
          : main ? mainCode : parentCode(actor ? "ACTOR" : "TASK"), resultFormat: "json" } }]
        : [{ type: "text", text: leaf ? "POLICY_LEAF_COMPLETED" : `POLICY_PARENT_COMPLETED${nested}` }],
      stopReason: tool ? "toolUse" : "stop",
      usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    };
    events.push({ type: "start", partial: message });
    if (tool) events.push({ type: "toolcall_end", contentIndex: 0, toolCall: message.content[0] as Extract<AssistantMessage["content"][number], { type: "toolCall" }>, partial: message });
    events.push({ type: "done", reason: message.stopReason as "stop" | "toolUse", message });
    events.end();
    return events;
  };
  pi.registerProvider({ id: "policy-probe", name: "Offline keyless policy probe",
    auth: { apiKey: { name: "Keyless local test", check: async () => ({ type: "api_key", source: "keyless test" }), resolve: async () => ({ auth: {} }) } },
    getModels: () => [model, { ...model, id: "denied" }, ...(classMode ? [{ ...model, id: "guarded" }] : [])], stream, streamSimple: stream,
  });
  pi.on("before_agent_start", (event, context) => {
    const receipt = {
      runId: process.env.PI_FABRIC_PARENT_RUN ?? "main", actorId: process.env.PI_FABRIC_ACTOR_ID ?? null,
      depth: Number(process.env.PI_FABRIC_DEPTH ?? "0"), sessionId: context.sessionManager.getSessionId(),
      model: context.model ? `${context.model.provider}/${context.model.id}` : null, thinking: pi.getThinkingLevel(),
      prompt: event.messageType === "user" ? event.prompt : "", nativeChanges: context.sessionManager.getEntries().filter((entry) => entry.type === "model_change" || entry.type === "thinking_level_change"),
    };
    fs.appendFileSync(process.env.POLICY_PROBE_RECEIPTS!, `${JSON.stringify(receipt)}\n`);
  });
}
