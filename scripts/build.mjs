#!/usr/bin/env node
import { build as esbuild } from "esbuild";
import { copyFileSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { buildLandlock, stripGroupOtherWrite } from "./build-landlock.mjs";

const primaryEntryPoints = [
  "src/index.ts",
  "src/extension-bootstrap.ts",
  "src/library.ts",
  "src/memory.ts",
  "src/mesh.ts",
  "src/mesh-bridge.ts",
  // bin/nats-link and `pi-fabric nats-link` (smarty-dev#15310).
  "src/mesh-bridge-nats-cli.ts",
  "src/participants-cli.ts",
  "src/actors-cli.ts",
  "src/resident-drain-cli.ts",
  "src/judge-cli.ts",
  "src/releases-cli.ts",
  "src/mesh-lock-stats-cli.ts",
  "src/mcp.ts",
  "src/agents.ts",
  "src/agents/worker-protocol.ts",
  // Runner adapter registration; never reachable from the extension entry.
  "src/runners.ts",
  // Opt-in durable Pi adapter; never reachable from the extension entry.
  "src/durable.ts",
  "src/jev.ts",
  "src/assessment.ts",
  // Public `pi-fabric/scope`; also the extension's first-use scope parser.
  "src/scope.ts",
  "src/protocol.ts",
  // Full Pi-compatible durable process host; never in extension registration.
  "src/durable/worker.ts",
  "src/residency/host.ts",
  "src/residency/launcher.ts",
  "src/residency/pi-entry.ts",
  "src/residency/actor-client.ts",
  "src/compaction/hook.ts",
  "src/core/action-registry.ts",
  "src/entropy/index.ts",
  "src/memory/digest.ts",
  "src/memory/search.ts",
  "src/memory/discovery.ts",
  "src/memory/normalize.ts",
  "src/memory/worker-provider.ts",
  "src/providers/memory-provider.ts",
  "src/records/service-main.ts",
  // Standalone `pi-fabric` bin; never reachable from the extension entry.
  "src/cli/index.ts",
];

// Every package-local dynamic import is also an entry point, except the Windows-only
// file-lock helper, which has a separately emitted stable standalone output. Stable output
// paths let a session that loaded the previous index resolve delayed modules after
// the installed package is replaced, while preserving lazy evaluation.
const lazyEntryPoints = [
  // Principal diagnostics load their private file sink only on the first diverted line.
  "src/core/diagnostics-log.ts",
  // Command registration is eager; the subcommand implementation loads on invocation.
  "src/commands/fabric-handler.ts",
  // Native installer bootstrap; never exposed as a guest authority grant.
  "src/actors/slot-authority.ts",
  // Import-only per-materialization claim parsing, not idle registration work.
  "src/commands/slot-import.ts",
  // First-use scratch removal: a stable entry keeps the shared verifier out of the startup graph.
  "src/storage/verified-remove.ts",
  // The resident's first operator cleanup reuses the offline final-check helper (smarty-dev#8090).
  "src/actors/remove-offline.ts",
  "src/residency/launcher-owner.ts",
  // The actor proxy loads the cooperative drain protocol only at first drain use.
  "src/residency/drain.ts",
  // Native host IPC is loaded only for a launch with trusted containment attestation.
  "src/residency/launcher-containment-control.ts",
  "src/residency/wake.ts",
  // The terminal ROOT-liveness check loads only on restart-config mismatch.
  "src/residency/wake-terminal.ts",
  "src/residency/stop-offline.ts",
  "src/residency/process-work.ts",
  "src/agents/transports/process-utils.ts",
  "src/core/pid-namespace.ts",
  "src/mesh/state-projector.ts",
  "src/judge/agent.ts",
  "src/core/landlock.ts",
  "src/core/pattern-kill.ts",
  "src/lifecycle/reload-target-profile.ts",
  "src/lifecycle/reload-slots.ts",
  "src/coordination/unverified-ids.ts",
  "src/durable/worker-host.ts",
  "src/type-error-guidance.ts",
  "src/native-discovery.ts",
  "src/native-tool-catalog.ts",
  "src/native-image-artifacts.ts",
  "src/memory/extractive-history.ts",
  "src/cli/mesh.ts",
  "src/cli/decisions.ts",
  "src/cli/session-pending.ts",
  "src/cli/session-drain.ts",
  "src/mesh/nats-auth/cli.ts",
  "src/mesh/nats-auth/send-cli.ts",
  "src/mesh/nats-auth/dispatch-cli.ts",
  // `nats-link start` loads the file <-> NATS link only when it starts (smarty-dev#15310).
  "src/mesh/bridge-nats-link.ts",
  "src/mesh/nats-auth/owner-cli.ts",
  // First-use host custody and participant snapshots keep stable lazy paths.
  "src/topology/host-leases.ts",
  "src/topology/participant-view.ts",
  // Launch-role binding and peer wait/listed status load on their first session/event use.
  "src/topology/project-identity.ts",
  "src/topology/peer-settle.ts",
  // NATS-only local projection is loaded when a NATS directory starts, not for FILE sessions.
  "src/topology/nats-local-projection.ts",
  "src/storage/private-dir.ts",
  "src/topology/nats-drain-receipt.ts",
  "src/mesh/custody-lock.ts",
  // Carrier selection and its first-use NATS module have stable lazy paths.
  "src/transport/index.ts",
  "src/transport/nats/index.ts",
  "src/transport/sandbox/transport.ts",
  "src/transport/sandbox/fabric-mesh.ts",
  "src/thinking-control.ts",
  "src/compaction/owner.ts",
  "src/compaction/orphan-repair.ts",
  "src/decisions/command.ts",
  "src/programs/host.ts",
  "src/core/provider-operations.ts",
  "src/core/model-served.ts",
  "src/core/auto-approval-classifier-impl.ts",
  "src/guards/bash-guard-policy.ts",
  "src/guards/foreground-wait.ts",
  "src/agents/model-class-policy.ts",
  "src/agents/model-route.ts",
  "src/agents/model-route-prepare.ts",
  "src/agents/per-call-route.ts",
  "src/agents/spawn-router.ts",
  "src/agents/claude-cli.ts",
  "src/agents/compact-control.ts",
  "src/agents/result.ts",
  "src/agents/veda-cli.ts",
  "src/agents/transports/placement.ts",
  // Placement admission, intent construction and terminal receipts load only at first use.
  "src/placement/client.ts",
  "src/placement/terminal.ts",
  // Also loaded by the worker as a Pi extension (-e) for confined children.
  "src/agents/write-guard.ts",
  // Also loaded by the worker (-e) so extensions: false children keep
  // extension-registered model providers.
  "src/agents/provider-bridge.ts",
  // The running Pi CLI's own SDK entry, for the bridge and the conversation UI.
  "src/core/host-sdk.ts",
  "src/fabric-runtime-state.ts",
  "src/provider-error-class.ts",
  "src/topology/root-inbox-context.ts",
  "src/components/configuration.ts",
  "src/providers/jev-provider.ts",
  "src/records/service.ts",
  "src/jev/client.ts",
  "src/jev/routes.ts",
  "src/jev/observation.ts",
  "src/jev-fabric/client.ts",
  "src/jev-fabric/registry.ts",
  "src/jev-fabric/operations.ts",
  "src/jev-fabric/resolve.ts",
  "src/jev-fabric/serve.ts",
  "src/runtime/core-override-guest-types.ts",
  "src/runtime/dynamic-guest-types.ts",
  "src/runtime/guest-types.ts",
  "src/runtime/node-process-runtime.ts",
  "src/runtime/typescript-kernel.ts",
  "src/runtime/cpython-runtime.ts",
  "src/runtime/monty-runtime.ts",
  "src/runtime/quickjs-runtime.ts",
  "src/runtime/type-checker.ts",
  "src/type-error-guidance.ts",
  "src/speculation/scanner.ts",
  "src/speculation/python-scanner.ts",
  // The unchanged controller loads immediately before first activated TUI start.
  "src/ui/controller.ts",
  "src/ui/dashboard.ts",
  "src/ui/shell-tasks.ts",
  "src/ui/image-overlays.ts",
  "src/ui/languages/bend.ts",
  "src/ui/conversation.ts",
  "src/ui/conversation-host.ts",
  "src/ui/conversation-targets.ts",
  "src/ui/conversation-chrome.ts",
  "src/ui/conversation-native-reader.ts",
  "src/ui/model-picker.ts",
  // First-use prewalk picker (/fabric prewalk); stable path keeps it out of startup.
  "src/ui/fabric-model-selector.ts",
  // Value formatting and bounded artifact output load when a result is first rendered.
  "src/ui/structured.ts",
  "src/ui/settings.ts",
  "src/output-budget.ts",
  "src/worker/event-projection.ts",
  "src/worker/activation-window.ts",
  "src/worker/activation-compaction.ts",
  "src/worker/reply-tool.ts",
  "src/worker/principal-delivery.ts",
  "src/worker/session-id.ts",
  "src/worker/model-control.ts",
  "src/worker/context-admission.ts",
  "src/worker/context-reseed.ts",
  "src/worker/options.ts",
  "src/worker/questions.ts",
  "src/worker/recovery-watchdog.ts",
  "src/worker/retry-profile.ts",
  "src/worker/profile-extensions.ts",
  "src/worker/task-entry.ts",
  "src/worker/release-entry.ts",
  "src/worker/run-log.ts",
  "src/worker/result.ts",
  "src/worker/run-record.ts",
  "src/worker/session-export.ts",
  // smarty-dev#7504: the NATS state backend's official client, loaded only by openNatsStateBackend.
  "src/mesh/state-backend-nats-client.ts",
  "src/mesh/bridge-agent-worker.ts",
  "src/config.ts",
  "src/core/agent-dir.ts",
];

// smarty-dev#7936: the native helpers' sha256 values become a constant of the bundle (reader-proof.ts).
const nativeDigests = buildLandlock();
const nativeDefine = { __FABRIC_NATIVE_DIGESTS__: JSON.stringify(JSON.stringify(nativeDigests)) };
// Every bundle gets the digests merged into its own `define`: a second `define:` key in a call (another
// change's constants) would otherwise silently replace them, and the gate then fails closed for every
// operator ("no embedded digest in this build"; smarty-dev#7651). assert-build-artifacts checks the result.
const build = (options) => esbuild({ ...options, define: { ...options.define, ...nativeDefine } });

// The production authority path is a literal. Only Vitest may substitute a
// private fixture path; there is no production rollout/requirement switch.
const hostPolicyConstants = {
  __FABRIC_HOST_POLICY_PATH__: JSON.stringify("/etc/smarty/fabric-policy.json"),
};

const result = await build({
  entryPoints: [...primaryEntryPoints, ...lazyEntryPoints],
  // Resolve re-export-only facades directly to their implementations
  // so empty facade-only chunks do not consume startup graph slots.
  plugins: [{
    name: "library-entry-imports-pi-entry",
    setup(pluginBuild) {
      // The public library entry re-exports the extension entry's default binding.
      // Keep that import on the built entry path so the extension entry keeps its own
      // import.meta.url and does not move into a shared chunk with the library code.
      pluginBuild.onResolve({ filter: /^\.\/index\.js$/ }, (args) =>
        args.importer === resolve("src/library.ts") ? { path: "./index.js", external: true } : undefined);
    },
  }, {
    name: "host-metadata-facades",
    setup(pluginBuild) {
      pluginBuild.onResolve({ filter: /\/(?:model-policy|fabric-provenance)\.js$/ }, () => ({
        path: resolve("src/host-compatibility.ts"),
      }));
      pluginBuild.onResolve({ filter: /\/(?:diagnostics|alpha-mode)\.js$/ }, () => ({
        path: resolve("src/core/agent-dir.ts"),
      }));
    },
  }, {
    name: "stable-wake-file-lock",
    setup(pluginBuild) {
      pluginBuild.onResolve({ filter: /^\.\.\/core\/file-lock\.js$/ }, (args) =>
        args.kind === "dynamic-import" && args.importer === resolve("src/residency/wake.ts")
          ? { path: "../core/file-lock.js", external: true }
          : undefined);
    },
  }],
  outdir: "dist",
  outbase: "src",
  entryNames: "[dir]/[name]",
  chunkNames: "chunks/[name]-[hash]",
  bundle: true,
  packages: "external",
  platform: "node",
  format: "esm",
  target: "node24",
  define: hostPolicyConstants,
  splitting: true,
  sourcemap: true,
  metafile: true,
  logLevel: "info",
});

// Advertise the exact manager/worker contract without importing candidate code at spawn.
const { WORKER_PROTOCOL_VERSION } = await import("../dist/agents/worker-protocol.js");
writeFileSync("dist/worker-protocol.json", `${JSON.stringify({ version: WORKER_PROTOCOL_VERSION })}\n`);

// Only the schema validator is safe to inline. Never embed a Pi SDK in a worker.
const schemaValidator = /^(?:typebox|@sinclair\/typebox)(?:\/|$)/;

// Fabric starts these as their own Node process or worker thread. Pi's aliases
// do not reach them, and Pi installs packages without peers, so each one is a
// self-contained file that carries its own copy of the schema validator.
// ponytail: typebox (agent-result schema checks) is their only host import
// today; scripts/smoke-package-install.mjs fails if one gains another.
// fabric-mesh-backend (smarty-dev#6477 W1) is here too: its writer census shares host-leases.ts with
// index.js, and a split build would carve that out of index.js into one more startup chunk.
// The Windows wake-receipt helper is emitted here as a self-contained stable target; making it a
// primary split entry would fracture the eager core/file-lock shared chunk.
const standalone = await build({
  entryPoints: ["src/worker.ts", "src/memory/file-worker.ts", "src/storage/sweep-main.ts", "src/storage/retention-cli.ts",
    "src/mesh/mesh-backend-cli.ts", "src/core/file-lock.ts"],
  outdir: "dist",
  outbase: "src",
  entryNames: "[dir]/[name]",
  bundle: true,
  platform: "node",
  format: "esm",
  target: "node24",
  define: hostPolicyConstants,
  sourcemap: true,
  metafile: true,
  logLevel: "info",
  banner: { js: "// Bundles TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); see THIRD_PARTY_NOTICES.md." },
  plugins: [{
    name: "external-except-schema-validator",
    setup(pluginBuild) {
      pluginBuild.onResolve({ filter: /^[^./]/ }, (args) =>
        args.kind === "entry-point" || schemaValidator.test(args.path)
          ? undefined
          : { path: args.path, external: true });
    },
  }],
});

const standaloneFileLock = Object.entries(standalone.metafile.outputs).find(
  ([output, metadata]) => resolve(output) === resolve("dist/core/file-lock.js") && metadata.entryPoint === "src/core/file-lock.ts",
);
if (!standaloneFileLock) throw new Error("Standalone core/file-lock output is missing");
const unsupportedFileLockImports = standaloneFileLock[1].imports.filter(
  (entry) => !entry.external || !entry.path.startsWith("node:"),
);
if (unsupportedFileLockImports.length > 0) {
  throw new Error(`Standalone core/file-lock must depend only on Node built-ins:\n${unsupportedFileLockImports.map((entry) => entry.path).join("\n")}`);
}

// smarty-dev#2184: the worker loads this timeout-only hook into every Pi actor run, native-tool
// ones included. Built on its own, without splitting, so it shares no chunk with index.js.
await build({
  entryPoints: ["src/guards/actor-bash-hook.ts", "src/guards/model-route-hook.ts", "src/guards/sender-headers.ts"],
  outdir: "dist",
  outbase: "src",
  entryNames: "[dir]/[name]",
  bundle: true,
  packages: "external",
  platform: "node",
  format: "esm",
  target: "node24",
  define: hostPolicyConstants,
  sourcemap: true,
  logLevel: "info",
});

// The bash tool_call envelope invokes a real file: the fleet guard refuses computed -e code.
// Keep watchdog/group custody code out of the extension graph and out of inline shell operands.
await build({
  entryPoints: ["src/bash-idle-watchdog.ts"],
  outfile: "dist/bash-idle-watchdog.js",
  bundle: true,
  packages: "external",
  platform: "node",
  format: "esm",
  target: "node24",
  sourcemap: true,
  logLevel: "info",
});

// The records service runs as its own OS user from a root-owned copy of one file:
// inline every package (pg included) so no module resolves outside that copy.
await build({
  entryPoints: ["src/records/service-main.ts"],
  outfile: "dist/records-service/service-main.mjs",
  bundle: true,
  platform: "node",
  format: "esm",
  target: "node24",
  define: hostPolicyConstants,
  logLevel: "info",
  banner: { js: "import { createRequire } from 'node:module'; const require = createRequire(import.meta.url);" },
});

// The D3 drain seam (smarty-dev#15310) is pinned by the sha256 of ONE file: inline everything, Node built-ins
// only, so the pin covers all of its logic. `--install --out` writes the seat's copy with its interpreter's shebang.
const seatDrain = await build({
  entryPoints: ["src/seat-drain/entry.ts"],
  outfile: "dist/seat-drain/fabric-seat-drain.cjs",
  bundle: true,
  platform: "node",
  format: "cjs",
  target: "node24",
  metafile: true,
  logLevel: "info",
});
const seatDrainForeign = [
  ...Object.keys(seatDrain.metafile.inputs).filter((input) => input.includes("node_modules/")),
  ...Object.values(seatDrain.metafile.outputs).flatMap((output) =>
    output.imports.filter((entry) => !entry.path.startsWith("node:") && !entry.external).map((entry) => entry.path)),
];
if (seatDrainForeign.length > 0) throw new Error(`The seat drain seam must be self-contained:\n${seatDrainForeign.join("\n")}`);

// The D3 bridge seam is pinned the same way: ONE file. It reads NATS presence as the link does, so the NATS client
// is inlined too; nothing may stay an external import, or the pin would not cover it.
const seatBridge = await build({
  entryPoints: ["src/seat-bridge/entry.ts"],
  outfile: "dist/seat-bridge/fabric-seat-bridge.cjs",
  bundle: true,
  platform: "node",
  format: "cjs",
  target: "node24",
  metafile: true,
  logLevel: "info",
});
const { builtinModules } = await import("node:module");
const seatBridgeForeign = Object.values(seatBridge.metafile.outputs).flatMap((output) =>
  output.imports.map((entry) => entry.path).filter((name) => !name.startsWith("node:") && !builtinModules.includes(name)));
if (seatBridgeForeign.length > 0) throw new Error(`The seat bridge seam must be self-contained:\n${seatBridgeForeign.join("\n")}`);

// tsc does not copy input .d.ts files; ship the generated kernel ABI and receipt.
mkdirSync("dist/verified/generated", { recursive: true });
const receiptPath = "src/verified/generated/manifest.json";
const receipt = JSON.parse(readFileSync(receiptPath, "utf8"));
for (const source of Object.keys(receipt.outputs)) {
  if (!/^src\/verified\/generated\/[a-z-]+\.(?:js|d\.ts)$/.test(source)) {
    throw new Error(`Unexpected verified artifact path: ${source}`);
  }
  copyFileSync(source, source.replace(/^src\//, "dist/"));
}
copyFileSync(receiptPath, "dist/verified/generated/manifest.json");

const bundledPackages = [
  ...Object.keys(result.metafile.inputs).filter((input) => input.includes("node_modules/")),
  ...Object.keys(standalone.metafile.inputs).filter((input) =>
    input.includes("node_modules/") && !input.includes("node_modules/typebox/")),
];
if (bundledPackages.length > 0) {
  throw new Error(`Package code was bundled unexpectedly:\n${bundledPackages.join("\n")}`);
}

// Only the standalone worker gets a private, stateless TypeBox validator.
// Pi deliberately omits physical host peers; the extension graph above must
// continue to use Pi's mapped TypeBox, never this isolated artifact.
const workerResult = await build({
  entryPoints: ["src/worker/result.ts"],
  outfile: "dist/worker/result.js",
  bundle: true,
  platform: "node",
  format: "esm",
  target: "node24",
  sourcemap: true,
  metafile: true,
  banner: { js: "// Worker-only TypeBox validator. MIT (c) 2017-2026 Haydn Paterson; see THIRD_PARTY_NOTICES.md." },
});
for (const input of Object.keys(workerResult.metafile.inputs)) {
  if (input.includes("node_modules/") && !input.includes("node_modules/typebox/")) {
    throw new Error(`Unexpected worker validator dependency: ${input}`);
  }
}
if (Object.values(workerResult.metafile.outputs).some(output => output.imports.length > 0)) {
  throw new Error("Worker validator must be self-contained");
}

const unstableLazyImports = Object.entries(result.metafile.outputs).flatMap(
  ([output, metadata]) =>
    metadata.imports
      .filter(
        (entry) =>
          entry.kind === "dynamic-import" &&
          !entry.external &&
          entry.path.includes("/chunks/"),
      )
      .map((entry) => `${output} -> ${entry.path}`),
);
if (unstableLazyImports.length > 0) {
  throw new Error(
    `Package-local dynamic imports must use stable entry paths:\n${unstableLazyImports.join("\n")}`,
  );
}

const stableWakeFileLockImports = Object.entries(result.metafile.outputs).flatMap(
  ([output, metadata]) => metadata.imports
    .filter((entry) => entry.kind === "dynamic-import" && entry.external && entry.path === "../core/file-lock.js")
    .map((entry) => ({ output, path: entry.path })),
);
if (stableWakeFileLockImports.length !== 1 || stableWakeFileLockImports.some(({ output, path }) =>
  resolve(dirname(output), path) !== resolve("dist/core/file-lock.js"))) {
  throw new Error("Windows wake receipt must dynamically import the stable dist/core/file-lock.js output");
}

// Last: nothing in dist/ may be writable by another user (smarty-dev#8145; assert-build-artifacts.mjs checks).
stripGroupOtherWrite("dist");
