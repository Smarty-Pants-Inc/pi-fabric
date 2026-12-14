#!/usr/bin/env node
// Test ratchet: new tests need a recorded reason, and new mocks of the unit under test or
// fixed sleeps used as waits are refused. Existing ones never fail; they are counted.
//
//   --base <ref>   compare <ref> against HEAD as a three-dot diff (default: $PI_TEST_BASE,
//                  then origin/main). CI passes the pull-request base.
//   --head <ref>   the tip to check (default HEAD)
//
// Rules (all read from git; nothing is run, stdlib only):
//   1. A test file ADDED by the range (*.test.* or *.spec.* with a js/ts extension) needs a
//      header line `// test-reason: <why a black-box e2e or integration test cannot cover this>`
//      in its leading comment block: at least three words, at least 15 characters.
//      A rename of a test file is not new. A copy is new, even an exact one: copy detection is
//      not enabled, so the copy is an addition and needs a reason of its own.
//   2. Per touched test file, the number of mocks of the unit under test and of fixed sleeps
//      must not exceed the count at the merge base (a new file starts from zero).
//        mock:  vi.mock/vi.doMock of a RELATIVE module whose file name the test file's name maps
//               to (tests/foo-bar.test.ts, tests/foo-bar-extra.test.ts and tests/x-foo-bar.test.ts
//               all map to foo-bar.*), or vi.spyOn on an import bound from such a module.
//               This is a name-based heuristic: it cannot see what a test is really about.
//        sleep: new Promise(... setTimeout(r, N)), setTimeout(resolve, N), sleep/delay/pause/
//               nap/wait(N), await setTimeout(N) with a literal N >= 50 ms. Polling loops with
//               short steps and helpers whose delay is a variable are not counted.
//        A mock names its module as a string or as import('...'), for vi.mock and vi.doMock.
//   Waiver: `// ratchet-allow: mock|sleep <reason>` (reason of at least 10 characters) takes ONE
//   line out of the count; waivers are printed. A trailing waiver covers only its own line. A
//   waiver on a comment-only line covers only the line right below it.
import { execFileSync } from "node:child_process";
import path from "node:path";

const MIN_SLEEP_MS = 50;
const FIX = {
  reason: "Add `// test-reason: <why a black-box e2e or integration test cannot cover this>` to the "
    + "leading comment block, or cover the behaviour with an existing e2e or integration test.",
  mock: "Do not mock the unit under test. Run the real code path and assert on what it produces.",
  sleep: "Do not wait with a fixed sleep. Wait for the event itself (file, socket, process exit, "
    + "promise) under one deadline.",
};

const argv = process.argv.slice(2);
const option = (name) => {
  const index = argv.indexOf(name);
  if (index < 0) return undefined;
  const value = argv[index + 1];
  if (!value || value.startsWith("--")) throw new Error(`${name} needs a value`);
  return value;
};
const git = (args) => execFileSync("git", args, {
  encoding: "utf8", maxBuffer: 1 << 28, stdio: ["ignore", "pipe", "pipe"],
});
const show = (ref, file) => git(["show", `${ref}:${file}`]);
const escapeName = (name) => name.replace(/\n/g, "\\n").replace(/\r/g, "\\r");

const isTestFile = (file) =>
  /\.(?:test|spec)\.[cm]?[jt]sx?$/.test(file) && !/(?:^|\/)(?:node_modules|dist)\//.test(file);

// --- rule 1: the reason header -------------------------------------------------------------
function reasonProblem(text) {
  const lines = text.split("\n");
  for (const [index, raw] of lines.entries()) {
    const line = raw.trim();
    if (line === "" || (index === 0 && line.startsWith("#!"))) continue;
    if (!/^(?:\/\/|\/\*|\*)/.test(line)) break;
    const match = /^(?:\/\/+|\/?\*+)\s*test-reason:\s*(.*?)\s*(?:\*\/)?$/.exec(line);
    if (!match) continue;
    const reason = match[1];
    return reason.length >= 15 && reason.split(/\s+/).length >= 3
      ? undefined
      : "the test-reason line is too short; say why a black-box e2e or integration test cannot cover this";
  }
  return "no test-reason line in the file header";
}

// --- rule 2: mocks and fixed sleeps --------------------------------------------------------
const NUM = String.raw`(\d[\d_]*(?:\.\d+)?(?:e\d+)?(?:\s*\*\s*\d[\d_]*(?:\.\d+)?)*)`;
const RESOLVER = String.raw`(?:r|res|resolve|resolver|done|ok|fn|cb)`;
const SLEEP_PATTERNS = [
  new RegExp(String.raw`\bnew\s+Promise\b[^\n]*?\b(setTimeout)\([^\n]*?,\s*${NUM}\s*\)`, "g"),
  new RegExp(String.raw`\b(setTimeout)\(\s*${RESOLVER}\s*,\s*${NUM}\s*\)`, "g"),
  new RegExp(String.raw`\b(setTimeout)\(\s*\(\s*\)\s*=>\s*${RESOLVER}\([^)]*\)\s*,\s*${NUM}\s*\)`, "g"),
  new RegExp(String.raw`\b(sleep|delay|pause|nap|wait|sleepMs|delayMs)\(\s*${NUM}\s*\)`, "g"),
  new RegExp(String.raw`\bawait\s+(?:timers\.|timersPromises\.)?(setTimeout)\(\s*${NUM}\s*[,)]`, "g"),
];
const milliseconds = (literal) =>
  literal.split("*").map((part) => Number(part.replaceAll("_", "").trim())).reduce((a, b) => a * b, 1);

// What the test file name stands for: tests/foo-bar.test.ts -> foo-bar.
const stemOf = (file) => path.posix.basename(file).replace(/\.(?:test|spec)\.[cm]?[jt]sx?$/, "").replace(/\.e2e$/, "");
const moduleName = (specifier) => {
  const parts = specifier.replace(/\.[cm]?[jt]sx?$/, "").split("/").filter((part) => part && part !== ".." && part !== ".");
  const last = parts.at(-1) ?? "";
  return last === "index" ? (parts.at(-2) ?? "") : last;
};
const mapsToTest = (specifier, stem) => {
  if (!specifier.startsWith(".")) return false;
  const name = moduleName(specifier);
  return name !== "" && (stem === name || stem.startsWith(`${name}-`) || stem.endsWith(`-${name}`));
};

function importBindings(text) {
  const bindings = new Map();
  for (const [, clause, specifier] of text.matchAll(/\bimport\s+(?:type\s+)?([^;'"]*?)\s+from\s+["']([^"']+)["']/g)) {
    for (const part of clause.replace(/\{|\}/g, ",").split(",")) {
      const name = part.trim().replace(/^\*\s+as\s+/, "").replace(/^.*\s+as\s+/, "").replace(/^type\s+/, "");
      if (/^[A-Za-z_$][\w$]*$/.test(name)) bindings.set(name, specifier);
    }
  }
  for (const [, single, destructured, specifier] of
    text.matchAll(/\b(?:const|let|var)\s+(?:([A-Za-z_$][\w$]*)|\{([^}]*)\})\s*=\s*await\s+import\(\s*["']([^"']+)["']/g)) {
    for (const name of [single, ...(destructured ?? "").split(",").map((part) => part.replace(/^.*:/, "").trim())]) {
      if (name && /^[A-Za-z_$][\w$]*$/.test(name)) bindings.set(name, specifier);
    }
  }
  return bindings;
}

// Returns {mock, sleep, waived}: arrays of {line, text}. Comment-only lines are ignored.
function scan(source, file) {
  const raw = source.split("\n");
  const code = raw.map((line) => (/^\s*(?:\/\/|\/\*|\*)/.test(line) ? "" : line)).join("\n");
  const lineAt = (offset) => code.slice(0, offset).split("\n").length;
  const out = { mock: [], sleep: [], waived: [] };
  const record = (kind, offset, label) => {
    const line = lineAt(offset);
    const above = raw[line - 2] ?? "";
    // Own line (trailing comment), or a standalone comment line directly above; never the
    // trailing waiver of the line above, which belongs to that line.
    const candidates = [raw[line - 1] ?? "", ...(/^\s*(?:\/\/|\/\*|\*)/.test(above) ? [above] : [])];
    const waiver = new RegExp(String.raw`ratchet-allow:\s*${kind}\b[\s:\u2014-]*(\S.{9,})`);
    (candidates.some((candidate) => waiver.test(candidate)) ? out.waived : out[kind])
      .push({ line, text: label ?? raw[line - 1].trim() });
  };

  const stem = stemOf(file);
  // vi.mock("./x.js") and the module-promise form vi.mock(import("./x.js")).
  for (const match of code.matchAll(
    /\bvi\.(?:mock|doMock)\(\s*(?:(?:await\s+)?import\(\s*)?(["'`])([^"'`\n]+)\1/g)) {
    if (mapsToTest(match[2], stem)) record("mock", match.index);
  }
  const bindings = importBindings(code);
  for (const match of code.matchAll(/\bvi\.spyOn\(\s*([A-Za-z_$][\w$]*)(?:\.[\w$]+)*\s*,/g)) {
    const specifier = bindings.get(match[1]);
    if (specifier && mapsToTest(specifier, stem)) record("mock", match.index);
  }

  const seen = new Set();
  for (const pattern of SLEEP_PATTERNS) {
    for (const match of code.matchAll(pattern)) {
      const at = match.index + match[0].indexOf(match[1]);
      if (seen.has(at)) continue;
      seen.add(at);
      if (milliseconds(match[2]) >= MIN_SLEEP_MS) record("sleep", at);
    }
  }
  out.sleep.sort((a, b) => a.line - b.line);
  return out;
}

// Lines the range adds to `file` (new-side line numbers).
function addedLines(base, head, oldFile, newFile) {
  const added = new Set();
  const diff = git(["diff", "-U0", "--no-color", "--find-renames", base, head, "--", ...new Set([oldFile, newFile])]);
  for (const match of diff.matchAll(/^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@/gm)) {
    const start = Number(match[1]);
    for (let n = start; n < start + Number(match[2] ?? 1); n++) added.add(n);
  }
  return added;
}

// --- main ----------------------------------------------------------------------------------
function main() {
  const baseArgument = option("--base");
  const baseRef = baseArgument ?? (process.env.PI_TEST_BASE || "origin/main");
  const headRef = option("--head") ?? "HEAD";
  if (/^0+$/.test(baseRef)) {
    console.log(`test-ratchet: base ${baseRef} is not a commit (new branch push); nothing to check`);
    return 0;
  }
  const head = git(["rev-parse", "--verify", "--end-of-options", `${headRef}^{commit}`]).trim();
  git(["rev-parse", "--verify", "--end-of-options", `${baseRef}^{commit}`]);
  // Three-dot semantics: compare against the merge base, so a pull request is judged on its
  // own commits even after its target moved on.
  const base = git(["merge-base", baseRef, head]).trim();

  const fields = git(["diff", "--name-status", "-z", "--find-renames", "--diff-filter=AMR", base, head, "--"])
    .split("\0");
  const rows = [];
  for (let i = 0; i < fields.length - 1;) {
    const status = fields[i][0];
    const oldFile = fields[i + 1];
    const newFile = status === "R" ? fields[i + 2] : oldFile;
    i += status === "R" ? 3 : 2;
    if (isTestFile(newFile)) rows.push({ status, oldFile, newFile });
  }

  const failures = [];
  const hit = new Set();
  const fail = (file, line, rule, detail, fix) => {
    hit.add(fix);
    failures.push(`RATCHET FAIL ${escapeName(file)}${line ? `:${line}` : ""}: ${rule}${detail ? ` (${detail})` : ""}`);
  };
  const tolerated = { mock: 0, sleep: 0 };
  const added = { mock: 0, sleep: 0 };
  const waived = [];
  let newFiles = 0;

  for (const { status, oldFile, newFile } of rows) {
    const isNew = status === "A" || (status !== "M" && !isTestFile(oldFile));
    const text = show(head, newFile);
    const now = scan(text, newFile);
    const before = isNew ? { mock: [], sleep: [] } : scan(show(base, oldFile), oldFile);
    for (const item of now.waived) waived.push(`${newFile}:${item.line}`);
    if (isNew) {
      newFiles++;
      const problem = reasonProblem(text);
      if (problem) fail(newFile, 0, "new test file without a recorded reason", problem, FIX.reason);
    }
    let touched;
    for (const kind of ["mock", "sleep"]) {
      tolerated[kind] += Math.min(before[kind].length, now[kind].length);
      const extra = now[kind].length - before[kind].length;
      if (extra <= 0) continue;
      added[kind] += extra;
      touched ??= isNew ? undefined : addedLines(base, head, oldFile, newFile);
      const onAdded = now[kind].filter((item) => !touched || touched.has(item.line));
      const shown = (onAdded.length > 0 ? onAdded : now[kind]).slice(-extra);
      for (const item of shown) {
        fail(newFile, item.line,
          kind === "mock" ? "new mock of the unit under test" : "new fixed sleep used as a wait",
          `${before[kind].length}\u2192${now[kind].length} in this file; \`${item.text.slice(0, 100)}\``, FIX[kind]);
      }
    }
  }

  for (const line of failures) console.log(line);
  for (const fix of hit) console.log(`Fix: ${fix}`);
  console.log(
    `test-ratchet: ${base.slice(0, 9)}...${head.slice(0, 9)}: ${rows.length} changed test file(s), `
    + `${newFiles} new; tolerated existing in touched files: ${tolerated.mock} mock(s) of the unit under test, `
    + `${tolerated.sleep} fixed sleep(s); new: ${added.mock} mock(s), ${added.sleep} sleep(s); `
    + `waived: ${waived.length}${waived.length > 0 ? ` (${waived.join(", ")})` : ""}`);
  console.log(failures.length > 0 ? `test-ratchet: FAIL (${failures.length})` : "test-ratchet: PASS");
  return failures.length > 0 ? 1 : 0;
}

try {
  process.exit(main());
} catch (error) {
  const detail = String(error?.stderr || error?.message || error).trim().split("\n")[0];
  console.error(`test-ratchet: input error: ${detail}`);
  process.exit(2);
}
