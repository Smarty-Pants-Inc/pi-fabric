// Bun ignores the Node parent's NODE_OPTIONS. Load the same guard before any
// fixture code, and require a usable root even in hosted report-only mode.
// Bun's userInfo() follows HOME, so callers narrow TMPDIR to the fixture,
// excluding the worker's isolated home. Never relax the shared-root check.
import fs from "node:fs";
import { tmpdir } from "node:os";
import "./test-deletion-guard.mjs";

if (process[Symbol.for("pi-fabric.test-deletion-guard")]?.root !== fs.realpathSync.native(tmpdir())) {
  throw new Error("Bun fixture requires a private guarded trace root");
}
