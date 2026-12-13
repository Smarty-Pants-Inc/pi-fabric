import fs from "node:fs";
import os from "node:os";
import path from "node:path";

/** Mixed fixtures need live guarded journal renames and worker cleanup. Allocate
 * directly under the pinned trace root, never a mutable tmpdir or an unguarded
 * sibling. The caller owns no recursive teardown of this evidence directory. */
export function createGuardedTraceDirectory(prefix: string): string {
  const key = Symbol.for("pi-fabric.test-deletion-guard");
  const guard = (process as typeof process & { [key]?: { root?: string } })[key];
  if (!guard?.root || !prefix || /[/\\]/.test(prefix)) throw new Error("Expected a private guarded trace root and fixture name");
  const traces = fs.mkdtempSync(path.join(guard.root, `${prefix}-traces-`));
  console.warn(`Fixture traces kept in ${traces}`);
  return traces;
}

/** Keep real session traces beside the disposable Vitest root, so test cleanup can never remove them. */
export function createKeptTraceDirectory(prefix: string, overrideVariable = "FABRIC_TEST_TRACE_DIR"): string {
  return keptDirectory(`${prefix}-traces-`, overrideVariable, "Session traces");
}

/** Keep raw fixture traces beside the disposable Vitest root, not under it. */
export function createCrashEvidenceDirectory(prefix: string, overrideVariable: string): string {
  return keptDirectory(`${prefix}-crash-traces-`, overrideVariable, "Crash traces");
}

function keptDirectory(stem: string, overrideVariable: string, label: string): string {
  const scratch = fs.realpathSync(os.tmpdir());
  const override = process.env[overrideVariable];
  const base = override ? path.resolve(override) : path.dirname(scratch);
  if (override) fs.mkdirSync(base, { recursive: true });
  const parent = fs.realpathSync(base);
  const relative = path.relative(scratch, parent);
  if (relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative)) {
    throw new Error(`${overrideVariable} must point outside the disposable Vitest root`);
  }
  const traces = fs.mkdtempSync(path.join(parent, stem));
  console.warn(`${label} kept in ${traces}`);
  return traces;
}
