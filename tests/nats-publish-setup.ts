import { createKeptTraceDirectory } from "./helpers/crash-evidence.js";

// The mesh needs guarded renames and lock cleanup alongside its logs. Pin the ordinary
// deletion guard (and its child-process ceiling) to a fresh private, never cleaned root,
// not to the caller's trace directory or the disposable Vitest run.
const kept = createKeptTraceDirectory("nats-publish");
Object.assign(process.env, { TMPDIR: kept, TMP: kept, TEMP: kept, FABRIC_NATS_PUBLISH_ROOT: kept });
await import("./fleet-isolation-setup.js");
