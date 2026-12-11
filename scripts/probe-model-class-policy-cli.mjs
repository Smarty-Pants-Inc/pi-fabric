// Real Pi CLI proof of the model-policy class table (agents.modelPolicy.classTablePath).
// Same shape as probe-model-policy-cli.mjs: actual Pi RPC host, compiled Fabric extension, real
// worker processes and actor activation. Only inference is the offline keyless fixture provider.
// Configured and malformed-table sessions exercise refusals and admissions. The unconfigured
// control verifies that the same host without the setting behaves as before.
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { RpcClient } from '@earendil-works/pi-coding-agent';
const lane = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const candidate = path.resolve(process.argv[2] ?? 'dist/index.js');
const out = path.resolve(process.argv[3] ?? process.env.TASK_OUT ?? (() => { throw new Error('Supply a retained output directory'); })());
const cli = fileURLToPath(new URL('./cli.js', import.meta.resolve('@earendil-works/pi-coding-agent')));
const fixture = path.join(lane, 'tests/fixtures/model-policy-cli-provider.ts');
const link = 'https://example.test/approvals/1';
const row = (name, model, thinking) => ({ class: name, workload: { id: name, text: 'Offline policy probe' },
  v1_roles: [], v2_points: [], allowed: [{ model: `policy-probe/${model}`, thinking, provider_family: 'openai' }],
  reviewer_provider_differs_from_writer: false });
const exception = (seat_or_role, until) => ({ seat_or_role, until, model: 'policy-probe/denied', thinking: 'max',
  link, reason: 'Offline policy probe', recorded_by: 'test' });
const body = {
  version: 1,
  rows: [row('task-normal', 'allowed', 'max'), row('task-simple', 'allowed', 'low'), row('task-guarded', 'guarded', 'max')],
  exceptions: [exception('task-normal', '2999-01-01'), exception('task-simple', '2001-01-01')],
  floors: { 'cliproxyapi-anthropic/claude-haiku-*': 'xhigh', 'cliproxyapi/gpt-6-luna': 'xhigh' },
};
const makeTable = (content) => {
  const canonical = JSON.stringify(content, (_key, value) => value && typeof value === 'object' && !Array.isArray(value)
    ? Object.fromEntries(Object.keys(value).sort().map(key => [key, value[key]])) : value);
  return { ...content, sha256: createHash('sha256').update(canonical, 'utf8').digest('hex') };
};
const validTable = makeTable(body);
const tableSha256 = validTable.sha256;
const validationCases = {
  'missing-floors': { table: { ...validTable, floors: undefined }, denial: /invalid model policy schema/ },
  'missing-floor': { table: makeTable({ ...body, floors: { 'cliproxyapi-anthropic/claude-haiku-*': 'xhigh' } }),
    denial: /must retain xhigh or max floors/ },
  'changed-floor': { table: { ...validTable, floors: { ...body.floors, 'cliproxyapi/gpt-6-luna': 'max' } },
    denial: /model policy sha256 mismatch/ },
  'non-url-link': { table: makeTable({ ...body, exceptions: [{ ...body.exceptions[0], link: 'approval reference' }, body.exceptions[1]] }),
    denial: /does not allow policy-probe\/denied at thinking max/ },
};
const assertReceipt = (record, dispatched = true) => {
  const { dispatched: pair, ...admission } = record.modelPolicy;
  assert.deepEqual(admission, { policyVersion: 1, policySha256: tableSha256,
    class: 'task-normal', row: body.rows[0], ...(record.model === 'policy-probe/denied' ? { exceptionLink: link } : {}) });
  if (dispatched || pair) assert.deepEqual(pair, { model: record.model, thinking: 'max' });
};

const collectStatuses = (directory, statuses = []) => {
  if (!fs.existsSync(directory)) return statuses;
  for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
    const file = path.join(directory, entry.name);
    if (entry.isDirectory()) collectStatuses(file, statuses);
    else if (entry.name === 'status.json') statuses.push(JSON.parse(fs.readFileSync(file, 'utf8')));
  }
  return statuses;
};

const alive = (pid) => { try { process.kill(pid, 0); return true; } catch { return false; } };
const residentHostsExited = async (residencyRoot) => {
  if (!fs.existsSync(residencyRoot)) return;
  const pids = fs.readdirSync(residencyRoot).flatMap(name => {
    try { return [JSON.parse(fs.readFileSync(path.join(residencyRoot, name, 'owner.json'), 'utf8')).pid]; } catch { return []; }
  }).filter(pid => Number.isSafeInteger(pid) && pid > 1);
  for (const [signal, waitMs] of [[undefined, 20000], ['SIGTERM', 10000]]) {
    if (signal) for (const pid of pids.filter(alive)) { try { process.kill(pid, signal); } catch { /* already gone */ } }
    for (const deadline = Date.now() + waitMs; pids.some(alive) && Date.now() < deadline;) await new Promise(resolve => setTimeout(resolve, 100));
  }
  assert.ok(!pids.some(alive), 'a resident host of this probe is still running');
};

/** One real Pi CLI session. `verify` receives the public fabric_exec value and the run records. */
const session = async (name, configured, verify, table = validTable) => {
  const retained = path.join(out, name);
  fs.mkdirSync(retained, { recursive: true });
  const scratch = fs.mkdtempSync(path.join(os.tmpdir(), 'class-cli-'));
  const profile = path.join(scratch, 'profile');
  const cwd = path.join(scratch, 'workspace');
  fs.mkdirSync(profile, { recursive: true }); fs.mkdirSync(path.join(cwd, '.pi'), { recursive: true });
  const receipts = path.join(retained, 'native-state-receipts.jsonl');
  fs.writeFileSync(receipts, '');
  fs.writeFileSync(path.join(retained, 'events.jsonl'), '');
  const tablePath = path.join(profile, 'model-policy.json');
  fs.writeFileSync(tablePath, JSON.stringify(table, null, 2));
  fs.writeFileSync(path.join(profile, 'settings.json'), JSON.stringify({ extensions: [fixture], compaction: { enabled: false }, retry: { enabled: false } }));
  // The configured default is a reason-protected model, so a launch that names no model makes
  // Fabric substitute agents.modelPolicy.fallbackModel: the fallback case of this probe.
  fs.writeFileSync(path.join(profile, 'fabric.json'), JSON.stringify({ fullCodeMode: true,
    agents: { model: 'policy-probe/guarded', thinking: 'low',
      modelPolicy: { ...(configured ? { classTablePath: tablePath } : {}), requireReason: ['policy-probe/guarded'], fallbackModel: 'policy-probe/allowed', fallbackThinking: 'max' },
      // Refused spawn/create attempts also count against the tool's per-execution budget.
      transport: 'process', maxDepth: 3, maxConcurrent: 4, maxPerExecution: 24, budgetUsd: 0, timeoutMs: 45000, retainRuns: true },
    prewalk: { enabled: false }, approvals: { read: 'allow', write: 'allow', exec: 'allow', agent: 'allow' }, mesh: { enabled: true, persist: false },
    executor: { timeoutMs: 120000, kernel: 'typescript' },
  }));
  // A workspace file must not be able to turn the check on, redirect it or clear it.
  fs.writeFileSync(path.join(cwd, '.pi', 'fabric.json'), JSON.stringify({ agents: { modelPolicy: { classTablePath: path.join(cwd, 'no-such-table.json') } } }));
  const env = { PI_CODING_AGENT_DIR: profile, PI_FABRIC_PI_BINARY: cli, PI_FABRIC_RUN_ROOT: path.join(scratch, 'runs'), POLICY_PROBE_RECEIPTS: receipts,
    POLICY_PROBE_MODE: configured ? 'class' : 'class-off', PI_OFFLINE: '1' };
  const args = ['--no-session', '--no-skills', '--no-prompt-templates', '--no-context-files', '--offline', '-e', candidate, '--thinking', 'max'];
  fs.writeFileSync(path.join(retained, 'command.json'), JSON.stringify({ executable: 'node', argv: [cli, '--mode', 'rpc', '--provider', 'policy-probe', '--model', 'allowed', ...args], env,
    table: configured ? { path: tablePath, sha256: table.sha256 } : null,
    note: 'Clean environment; isolated empty HOME/profile; keyless in-process synthetic model; actual Pi CLI, Fabric tool, worker processes and actor activation. No external inference/network/credentials.' }, null, 2));
  const client = new RpcClient({ cliPath: cli, cwd, env, provider: 'policy-probe', model: 'allowed', args });
  const events = [];
  client.onEvent(event => { events.push(event); fs.appendFileSync(path.join(retained, 'events.jsonl'), JSON.stringify(event) + '\n'); });
  try {
    await client.start();
    const prompt = Object.hasOwn(validationCases, name) ? `POLICY_MAIN validate:${name}` : 'POLICY_MAIN';
    await client.promptAndWait(prompt, undefined, 150000);
    const toolEnd = events.find(event => event.type === 'tool_execution_end' && event.toolName === 'fabric_exec');
    fs.writeFileSync(path.join(retained, 'public-tool-result.json'), JSON.stringify(toolEnd, null, 2));
    assert.ok(toolEnd, 'public tool result missing');
    assert.equal(toolEnd.isError, false, JSON.stringify(toolEnd));
    assert.equal(toolEnd.result.details.success, true, 'guest execution failed');
    const value = JSON.parse(toolEnd.result.content.filter(part => part.type === 'text').map(part => part.text).join('\n'));
    fs.writeFileSync(path.join(retained, 'guest-value.json'), JSON.stringify(value, null, 2));
    // Session runs live under the run root; durable runs under the workspace's resident host.
    // An archived actor run is the same record again, so keep one record per run id.
    const statuses = [...new Map([...collectStatuses(path.join(scratch, 'runs')), ...collectStatuses(path.join(cwd, '.pi'))]
      .map(status => [status.id, status])).values()];
    fs.writeFileSync(path.join(retained, 'run-records.json'), JSON.stringify(statuses.map(status => ({ id: status.id, task: String(status.task).slice(0, 60), status: status.status,
      model: status.model, thinking: status.thinking, actorId: status.actorId, modelPolicy: status.modelPolicy })), null, 2));
    const native = fs.readFileSync(receipts, 'utf8').trim().split('\n').filter(Boolean).map(line => JSON.parse(line));
    return verify({ value, statuses, native, tablePath });
  } finally {
    // Stop gracefully via stdin and await actual process exit; no proof worker survives.
    if (client.process) {
      const child = client.process;
      const exited = child.exitCode !== null || child.signalCode !== null ? Promise.resolve() : new Promise(resolve => child.once('exit', resolve));
      child.stdin.end();
      const timer = setTimeout(() => child.kill('SIGTERM'), 10000);
      await exited; clearTimeout(timer);
    }
    // The durable case starts Fabric's resident host for this workspace. Wait for it to end too.
    await residentHostsExited(path.join(cwd, '.pi', 'fabric', 'mesh', 'residency'));
    fs.writeFileSync(path.join(retained, 'stderr.log'), client.getStderr());
    for (const directory of ['runs', 'profile', 'workspace']) {
      const from = path.join(scratch, directory);
      if (fs.existsSync(from)) fs.cpSync(from, path.join(retained, directory), { recursive: true });
    }
    fs.rmSync(scratch, { recursive: true, force: true });
  }
};

const verifyConfigured = ({ value, statuses, native, tablePath }) => {
  // Every refusal: typed, one line, names the table file and the remedy, and started nothing.
  const expected = {
    'spawn:no-class': /names no policyClass/,
    'spawn:unknown-class': /row "no-such-row": unknown policyClass/,
    'spawn:outside-row': /row "task-simple": does not allow policy-probe\/allowed at thinking max/,
    'spawn:expired-exception': /row "task-simple": does not allow policy-probe\/denied at thinking max/,
    'spawn:fallback-outside-row': /row "task-guarded": does not allow policy-probe\/allowed at thinking max/,
    'run:no-class': /names no policyClass/,
    // Durable workers are admitted by the resident host: its refusal keeps the code across that boundary.
    'spawn:durable-no-class': /names no policyClass/,
    'spawn:durable-outside-row': /row "task-simple": does not allow policy-probe\/allowed at thinking max/,
    'create:no-class': /names no policyClass/,
    'create:outside-row': /row "task-simple": does not allow policy-probe\/allowed at thinking max/,
    'create:global-no-class': /names no policyClass/,
    'create:global-outside-row': /row "task-simple": does not allow policy-probe\/allowed at thinking max/,
    'create:durable-outside-row': /row "task-simple": does not allow policy-probe\/allowed at thinking max/,
  };
  const checkRefusal = (refusal, pattern) => {
    assert.equal(refusal.admitted, undefined, `${refusal.label} was admitted`);
    assert.equal(refusal.code, 'FABRIC_MODEL_CLASS_DENIED', JSON.stringify(refusal));
    assert.equal(refusal.name, 'FabricModelClassDeniedError', JSON.stringify(refusal));
    assert.ok(!refusal.message.includes('\n'), `${refusal.label} refusal is not one line`);
    assert.ok(refusal.message.includes(tablePath), `${refusal.label} refusal does not name the table file`);
    assert.match(refusal.message, /"exceptions"/, `${refusal.label} refusal does not say how to add an exception`);
    assert.match(refusal.message, pattern);
  };
  assert.deepEqual(value.refusals.map(refusal => refusal.label), Object.keys(expected));
  for (const refusal of value.refusals) checkRefusal(refusal, expected[refusal.label]);
  assert.deepEqual(value.before, value.afterRefused, 'a refused request created a task');
  assert.deepEqual(value.beforeActors, value.afterRefusedActors, 'a refused request created an actor');

  // Admitted: in-row task, exception, Fabric's own fallback model, durable task, actor activation.
  assert.equal(value.taskResult.status, 'completed', JSON.stringify(value.taskResult));
  assert.equal(value.durable.status, 'completed', JSON.stringify(value.durable));
  assertReceipt(value.parent, false); // spawn can return before inference
  for (const result of [value.taskResult, value.exception, value.fallback, value.durable]) assertReceipt(result);
  assert.equal(value.exception.status, 'completed'); assert.equal(value.exception.model, 'policy-probe/denied');
  assert.equal(value.fallback.status, 'completed'); assert.equal(value.fallback.model, 'policy-probe/allowed');
  assert.equal(value.fallback.thinking, 'max');
  assert.ok((value.fallback.warnings ?? []).some(warning => warning.includes('policy-probe/guarded -> policy-probe/allowed')), 'fallback substitution not recorded');
  assert.equal(value.actor.policyClass, 'task-normal');

  // Nested worker: the actor activation's own child passes the same check in the actor's process.
  // (Only Main and actors may spawn; a task agent cannot, so there is no task-owned nested worker.)
  const actorText = String(value.actorResult.text);
  const nestedStart = actorText.indexOf('{');
  assert.ok(nestedStart >= 0, `actor returned no nested result: ${actorText}`);
  const nested = JSON.parse(actorText.slice(nestedStart));
  assert.equal(nested.kind, 'ACTOR');
  checkRefusal(nested.refused, /names no policyClass/);
  assert.equal(nested.status, 'completed');
  assertReceipt(nested.child, false);

  // Run records on disk: exactly the six admitted workers, each carrying the class and file hash.
  assert.equal(statuses.length, 6, `expected 6 admitted workers, found ${statuses.length}`);
  assert.ok(statuses.some(status => status.id === value.durable.id), 'durable run record missing');
  for (const status of statuses) {
    assert.equal(status.status, 'completed', JSON.stringify(status));
    assertReceipt(status);
    assert.ok(!String(status.task).includes('CLASS_REFUSED'), 'a refused request ran');
  }
  assert.equal(statuses.filter(status => status.actorId).length, 1, 'actor activation record missing');
  assert.ok(native.every(receipt => !receipt.prompt.includes('CLASS_REFUSED')), 'a refused request reached a model');
  for (const receipt of native.filter(receipt => receipt.runId !== 'main')) {
    assert.equal(receipt.thinking, 'max');
    assert.equal(receipt.model, receipt.prompt.includes('POLICY_LEAF_EXCEPTION') ? 'policy-probe/denied' : 'policy-probe/allowed');
  }
  return { table: { path: tablePath, sha256: tableSha256 }, refusals: value.refusals.map(refusal => ({ label: refusal.label, code: refusal.code })),
    nestedRefusal: nested.refused.code, admittedWorkers: statuses.length, exceptionLink: value.exception.modelPolicy.exceptionLink,
    fallbackModel: value.fallback.model, nativeReceipts: native.length };
};

const verifyUnconfigured = ({ value, statuses }) => {
  // No setting: a request with no class, or with a class no table knows, runs exactly as before.
  for (const result of [value.plain, value.named]) {
    assert.equal(result.status, 'completed', JSON.stringify(result));
    assert.equal(result.model, 'policy-probe/allowed'); assert.equal(result.thinking, 'max');
  }
  assert.equal(statuses.length, 3, `expected 3 workers, found ${statuses.length}`);
  assert.equal(statuses.filter(status => status.actorId).length, 1, 'actor activation record missing');
  for (const record of [value.plain, value.named, value.actor, ...statuses]) {
    assert.equal(record.modelPolicy, undefined, 'modelPolicy recorded without a table');
  }
  assert.ok(statuses.every(status => status.status === 'completed'));
  return { workers: statuses.length, classFieldsRecorded: false };
};

const verifyValidation = (name, denial, { value, statuses, native, tablePath }) => {
  assert.equal(value.admitted, undefined, `${name}: request was admitted`);
  assert.equal(value.code, 'FABRIC_MODEL_CLASS_DENIED');
  assert.equal(value.name, 'FabricModelClassDeniedError');
  assert.ok(value.message.includes(tablePath));
  assert.match(value.message, denial);
  assert.deepEqual(statuses, [], `${name}: found a worker record`);
  assert.ok(native.every(receipt => receipt.runId === 'main'), `${name}: a worker reached inference`);
  return { code: value.code, workers: statuses.length };
};

let failure;
try {
  const configured = await session('configured', true, verifyConfigured);
  const unconfigured = await session('unconfigured', false, verifyUnconfigured);
  const validation = {};
  const validationFailures = [];
  for (const [name, { table, denial }] of Object.entries(validationCases)) {
    try {
      validation[name] = await session(name, true, result => verifyValidation(name, denial, result), table);
    } catch (error) { validationFailures.push(error); }
  }
  if (validationFailures.length) throw new AggregateError(validationFailures, 'Class-table validation probe failed');
  fs.writeFileSync(path.join(out, 'summary.json'), JSON.stringify({ passed: true, configured, unconfigured, validation }, null, 2));
  console.log('PASS: actual Pi CLI; class table refused no-class, unknown-class, outside-row, expired-exception and fallback-outside-row for session and durable spawn, run, create and a nested actor-owned spawn; in-row, exception, fallback, durable, actor-activation and actor-child workers were admitted with a versioned modelPolicy receipt on every run record; with no table configured the same requests ran unchanged and recorded no class fields. Missing floors, a missing required floor, a floor changed without recomputing the digest, and a non-URL exception link were refused without starting a worker.');
} catch (error) { failure = error; console.error(error); }
if (failure) process.exitCode = 1;
