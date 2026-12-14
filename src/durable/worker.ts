#!/usr/bin/env node
import { spawn } from "node:child_process";
import module from "node:module";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { resolveRetrySdk } from "../worker/retry-profile.js";
import { parseDurableWorkerOptions } from "./worker-options.js";

try {
  // This process-only entry is never imported by extension registration.
  const options = parseDurableWorkerOptions(process.argv.slice(2));
  if (process.versions.bun) {
    // Bun cannot install Node's peer-resolution hooks. Never inject ambient NODE_PATH.
    const child = spawn("node", [fileURLToPath(import.meta.url), ...process.argv.slice(2)], { stdio: "inherit" });
    const code = await new Promise<number>((resolve, reject) => {
      child.once("error", error => reject(new Error(`Bun-launched durable workers require Node.js 24+ on PATH: ${error.message}`, { cause: error })));
      child.once("exit", (code, signal) => resolve(code ?? (signal ? 1 : 0)));
    });
    process.exitCode = code;
  } else {
    if (Number.parseInt(process.versions.node, 10) < 24) throw new Error("Durable Pi workers require Node.js 24+");
    // A child cannot inherit Main's virtual modules. Use the same physical SDK
    // as native task workers, never a peer found relative to Fabric or the cwd.
    const sdk = resolveRetrySdk(process.env.PI_FABRIC_PI_BINARY ?? "");
    if (!sdk) throw new Error("Durable workers require the selected Pi runtime's native cli.js and SDK (PI_FABRIC_PI_BINARY)");
    const sdkEntry = pathToFileURL(path.join(sdk, "index.js")).href;
    process.env.PI_PACKAGE_DIR = path.dirname(sdk);
    // Durable and Chord ship with the selected runtime. Never take either
    // from Fabric's installation: it may belong to a different release.
    const fromSdk = module.createRequire(sdkEntry);
    const { version } = fromSdk("../package.json");
    for (const name of ["@earendil-works/pi-durable", "@earendil-works/chord"]) {
      let peer;
      try {
        peer = fromSdk(`${name}/package.json`);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "MODULE_NOT_FOUND") throw error;
        throw new Error(`Cannot resolve ${name}/package.json from the selected Pi runtime. Install ${name}@${version} alongside its SDK.`, { cause: error });
      }
      if (peer.name !== name || peer.version !== version) {
        throw new Error(`Durable workers require ${name}@${version} from the selected Pi runtime`);
      }
    }
    const peers = ["@earendil-works/pi-coding-agent", "@earendil-works/pi-agent-core", "@earendil-works/pi-ai", "@earendil-works/pi-tui",
      "@earendil-works/pi-durable", "@earendil-works/chord", "typebox"];
    // Install before loading the engine: even its transitive AI imports must
    // resolve from this SDK. Package self-reference also covers SDK subpaths.
    module.registerHooks({
      resolve(specifier, context, nextResolve) {
        if (specifier === "@earendil-works/pi-coding-agent") return { url: sdkEntry, shortCircuit: true };
        if (peers.some(name => specifier === name || specifier.startsWith(`${name}/`))) {
          return nextResolve(specifier, { ...context, parentURL: sdkEntry });
        }
        return nextResolve(specifier, context);
      },
    });
    const { runDurableWorker } = await import("./worker-host.js");
    await runDurableWorker(options);
  }
} catch (error) {
  process.stderr.write(`Durable Pi worker failed: ${error instanceof Error ? error.stack ?? error.message : String(error)}\n`);
  process.exitCode = 1;
}
