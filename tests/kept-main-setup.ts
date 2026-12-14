import { createKeptTraceDirectory } from "./helpers/crash-evidence.js";

// Main atomically replaces its live journals. Give this worker a fresh kept
// directory before fleet isolation pins the deletion guard, never the shared
// trace parent or a path owned by Vitest's disposable-root cleanup.
export const keptMainRoot = createKeptTraceDirectory("main");
Object.assign(process.env, { TMPDIR: keptMainRoot, TMP: keptMainRoot, TEMP: keptMainRoot });
