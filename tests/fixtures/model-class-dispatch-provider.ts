import { appendFileSync, writeFileSync } from "node:fs";
import { createAssistantMessageEventStream, normalizeContext, type AssistantMessage, type Model, type Api, type SimpleStreamOptions, type TranscriptContext } from "@earendil-works/pi-ai";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";

// Real Pi hooks and retries; only the provider response is synthetic.
export default function (pi: ExtensionAPI) {
  const provider = "dispatch-probe";
  const model: Model<Api> = {
    provider, id: "allowed", name: "Allowed", api: "dispatch-probe", baseUrl: "http://127.0.0.1:1",
    reasoning: true, input: ["text"], contextWindow: 200_000, maxTokens: 4096,
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
  };
  const other = { ...model, id: "other", name: "Other" };
  const external = { ...model, id: "other", provider: "dispatch-backup", name: "Backup" };
  const scenario = process.env.DISPATCH_PROBE_SCENARIO;
  let attempts = 0;
  const stream = (selected: Model<Api>, _context: TranscriptContext, options?: SimpleStreamOptions) => {
    const pair = `${selected.provider}/${selected.id}:${options?.reasoning ?? "off"}`;
    appendFileSync(process.env.DISPATCH_PROBE_TRACE!, `${pair}\n`);
    const overload = attempts++ === 0 && (scenario?.endsWith("fallback") || scenario === "retry");
    const result: AssistantMessage = {
      role: "assistant", provider: selected.provider, model: selected.id, api: selected.api, timestamp: Date.now(),
      content: overload ? [] : [{ type: "text", text: pair }],
      stopReason: overload ? "error" : "stop",
      ...(overload ? { errorMessage: "503 Service Unavailable" } : {}),
      usage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, totalTokens: 0, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
    };
    const events = createAssistantMessageEventStream();
    if (overload) events.push({ type: "error", reason: "error", error: result });
    else events.push({ type: "done", reason: "stop", message: result });
    events.end();
    return events;
  };
  for (const [id, models] of [[provider, [model, other]], [external.provider, [external]]] as const) {
    pi.registerProvider({ id, name: id,
      auth: { apiKey: { name: "Keyless test", check: async () => ({ type: "api_key", source: "test" }), resolve: async () => ({ auth: {} }) } },
      getModels: () => models, stream: (model, context) => stream(model, context), streamSimple: stream,
    });
  }
  pi.registerVirtualModel({ provider, id: "virtual", name: "Virtual", thinkingLevels: ["high"],
    route: () => ({ model: other, thinkingLevel: "low" }),
  });
  pi.on("before_agent_start", async () => {
    writeFileSync(process.env.DISPATCH_PROBE_POLICY_FACTS!, JSON.stringify({
      class: process.env.PI_FABRIC_POLICY_CLASS, policySha256: process.env.PI_FABRIC_POLICY_SHA256,
    }));
    if (scenario === "effort") pi.setThinkingLevel("low");
    if (scenario === "model") await pi.setModel(other);
  });
  pi.on("message_end", async ({ message }, ctx) => {
    if (message.role !== "assistant" || message.stopReason !== "error") return;
    if (scenario === "extension-fallback") await pi.setModel(other);
    if (attempts !== 1) return;
    if (scenario === "direct-fallback") {
      await ctx.modelRegistry.streamSimple(other, { messages: [message] }, { reasoning: "high" }).result();
    }
    if (scenario === "provider-fallback") {
      await ctx.modelRegistry.getProvider(external.provider)!.streamSimple(external, normalizeContext({ messages: [message] }), { reasoning: "high" }).result();
    }
  });
}
