#!/usr/bin/env node
/** Keep native CLI lifecycle/activation behavior while pinning discovery first. */
import path from "node:path";
import { pathToFileURL } from "node:url";
import { installFabricResourcePin } from "./resource-pin.js";
import { installModelClassDispatch } from "./model-class-dispatch.js";
const [sdkDirectory, extensionPath, ...args] = process.argv.slice(2);
const classDispatch = process.env.PI_FABRIC_MODEL_CLASS_DISPATCH;
if (!sdkDirectory || (!extensionPath && !classDispatch)) throw new Error("Native SDK and a worker pin are required");
const { DefaultPackageManager, ModelRuntime } = await import(pathToFileURL(path.join(sdkDirectory, "index.js")).href) as typeof import("@earendil-works/pi-coding-agent");
if (extensionPath) installFabricResourcePin(DefaultPackageManager, extensionPath);
if (classDispatch) {
  // Let native CLI keep its activation, approval and resource-loading lifecycle.
  // Decorate the public SDK factory before CLI creates this process's runtime.
  const create = ModelRuntime.create.bind(ModelRuntime);
  ModelRuntime.create = async (...args) => {
    const runtime = await create(...args);
    installModelClassDispatch(runtime, classDispatch);
    return runtime;
  };
}
process.argv = [process.argv[0]!, path.join(sdkDirectory, "cli.js"), ...args];
await import(pathToFileURL(path.join(sdkDirectory, "cli.js")).href);
