import fs from "node:fs";
import type { ModelRuntime } from "@earendil-works/pi-coding-agent";
import type { ModelThinkingLevel, Provider } from "@earendil-works/pi-ai";
import { writeJsonAtomic } from "../core/atomic-write.js";

export interface DispatchPair { model: string; thinking: ModelThinkingLevel }
export interface ModelClassDispatchReceipt { dispatched?: DispatchPair; refusal?: string }
interface DispatchBinding extends DispatchPair { file: string; class: string }

// A worker may recreate its SDK runtime (or relaunch Pi) within the same run.
// A refusal stays sticky and must never erase a previous on-pin dispatch.
const receipts = new Map<string, ModelClassDispatchReceipt>();

export function readModelClassDispatch(file: string): ModelClassDispatchReceipt {
  try { return JSON.parse(fs.readFileSync(file, "utf8")); }
  catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return {};
    throw error;
  }
}

/** Install on this disposable worker's SDK runtime, before Pi binds extensions.
 * before_provider_request is a wire-payload transform: errors are isolated, and
 * neither its payload nor ctx.model describes the resolved Pi pair portably.
 * Use the SDK's ModelRuntime and documented Provider.streamSimple callback
 * instead. The latter receives the routed model and effort, even on a retry.
 */
export function installModelClassDispatch(runtime: ModelRuntime, serialized: string | undefined): void {
  if (!serialized) return;
  const pin: DispatchBinding = JSON.parse(serialized);
  const receipt = receipts.get(pin.file) ?? readModelClassDispatch(pin.file);
  receipts.set(pin.file, receipt);
  const guarded = new WeakMap<Provider, Provider>();
  const refuse = (reason: string): never => {
    receipt.refusal ??= `Model class ${JSON.stringify(pin.class)}: ${reason}; no request was dispatched for that pair`;
    writeJsonAtomic(pin.file, receipt);
    throw new Error(receipt.refusal);
  };
  const check = (model: { provider: string; id: string }, thinking: ModelThinkingLevel): DispatchPair => {
    if (receipt.refusal) throw new Error(receipt.refusal);
    const key = `${model.provider}/${model.id}`;
    if (key !== pin.model || thinking !== pin.thinking) {
      refuse(`attempted ${key}:${thinking}, pinned to ${pin.model}:${pin.thinking}`);
    }
    return { model: key, thinking };
  };
  const refuseStream = () => refuse("cannot attest effort for an API-specific chat request");
  const refuseDeferred = () => refuse("cannot attest effort for a deferred chat request");
  const refuseClassifier = () => refuse("cannot attest a classifier request under a chat model class");
  const refuseImages = () => refuse("cannot attest an image request under a chat model class");
  const guardProvider = (provider: Provider): Provider => {
    const exposed = guarded.get(provider);
    if (exposed) return exposed;
    // Pi captures this provider before awaiting auth/header hooks. Guard its
    // actual dispatch, not a chat frame or the earlier selection readback.
    const dispatch = provider.streamSimple;
    provider.streamSimple = (selected, context, settings) => {
      const pair = check(selected, settings?.reasoning ?? "off");
      if (!receipt.dispatched) {
        writeJsonAtomic(pin.file, { dispatched: pair });
        receipt.dispatched = pair;
      }
      return dispatch.call(provider, selected, context, settings);
    };
    // Leave the provider's own implementation free to delegate internally to
    // its API-specific transport; only disallow unchecked public entry points.
    const wrapped: Provider = { ...provider, stream: refuseStream,
      ...(provider.fetchDeferred ? { fetchDeferred: refuseDeferred } : {}),
      ...(provider.classify ? { classify: refuseClassifier } : {}),
      ...(provider.generateImages ? { generateImages: refuseImages } : {}),
    };
    guarded.set(provider, wrapped);
    return wrapped;
  };
  // Extensions can also call the Pi-managed providers through registry lookups.
  const getProvider = runtime.getProvider.bind(runtime);
  runtime.getProvider = (id) => { const provider = getProvider(id); return provider && guardProvider(provider); };
  const getRegistered = runtime.getRegisteredNativeProvider.bind(runtime);
  runtime.getRegisteredNativeProvider = (id) => { const provider = getRegistered(id); return provider && guardProvider(provider); };
  const getProviders = runtime.getProviders.bind(runtime);
  runtime.getProviders = () => getProviders().map(guardProvider);

  const streamSimple = runtime.streamSimple.bind(runtime);
  runtime.streamSimple = (...args) => {
    const [model, , options] = args;
    check(model, options?.reasoning ?? "off");
    // Ordinary turns have already routed virtual models. Do not give a direct
    // virtual call permission to resolve to an unpinned physical model.
    if (model.api === "pi-virtual") refuse(`cannot pin virtual model ${pin.model}:${pin.thinking}`);
    if (!runtime.getProvider(model.provider)) return refuse(`cannot establish the provider for ${pin.model}:${pin.thinking}`);
    // Keep native request options and any extra SDK parameters intact.
    return streamSimple(...args);
  };
  // These SDK entry points do not carry a provider-neutral thinking level.
  runtime.stream = refuseStream;
  runtime.streamDeferred = refuseDeferred;
  runtime.classify = refuseClassifier;
  runtime.generateImages = refuseImages;
}
