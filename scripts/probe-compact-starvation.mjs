#!/usr/bin/env node
// LIVE proof on two real Pi RPC sessions with the built Fabric bundle; only inference is synthetic.
// Session A calls compact.request, then works through gated tool calls while session B sends it
// Fabric follow-ups (agents.followUp). Modes (exit 0 = GREEN, 1 = RED, 2 = probe error):
//   starvation (default): one follow-up during each of A's tool calls. GREEN = the requested
//                compaction commits before the first follow-up, each delivered once, in order.
//   durability:  A's summary call blocks while one follow-up is held; A is SIGKILLed and resumed.
//                GREEN = the held follow-up was journalled, not yet in the session, and reaches
//                the resumed session exactly once.
//   noop:        the compaction is a no-op (session too small). GREEN = every follow-up still
//                starts a run that answers it, once each, in order.
//   overflow:    21 follow-ups (one more than a delivery batch) arrive during A's first tool call,
//                a 22nd during the run they start. GREEN = all 22 answered once each, in order.
//   steer:       21 follow-ups held as in overflow, then another session's steer arrives while
//                the compaction summary is in flight. GREEN = all 21 answered once each, in order.
//   late-arrival: B's follow-ups are held, then a tool follow-up arrives in agent_settled before
//                Fabric tries to commit. GREEN = all answered once, in order, before compaction.
//                Use --followups 21 to put the late arrival in a separate batch.
//   tool-sender: a fleet-tool Main publishes a followUp control to A's owner on the private mesh.
//                GREEN = the bound tool's follow-up is answered once before compaction commits.
//   exempt-sender: A exempts B's real session participant id via compaction.holdExemptSenders.
//                GREEN = B's follow-up is answered once before compaction commits.
//   wallclock:   block Pi's summary for >120 s. GREEN = the held follow-up is answered within
//                120 s of journal sentAt (+5 s scheduling slack), delivered once, the blocked
//                compaction aborted and the same request committed at a later settle.
// Order is by session entry, then by position inside a batched entry.
// Usage: node scripts/probe-compact-starvation.mjs PI_CLI OUT_DIR [--mode M] [--followups N] [--engine pi|fabric]
// OUT_DIR must not exist: every run keeps its own evidence. Build first (bun run build).
import fs from 'node:fs';
import path from 'node:path';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { fileURLToPath } from 'node:url';

const positional = [];
let mode = 'starvation', followUps, engine = 'pi';
for (let i = 2; i < process.argv.length; i++) {
  const arg = process.argv[i];
  if (arg === '--mode') mode = process.argv[++i];
  else if (arg === '--durability') mode = 'durability';
  else if (arg === '--followups') followUps = Number(process.argv[++i]);
  else if (arg === '--engine') engine = process.argv[++i];
  else if (arg.startsWith('--')) throw new Error(`Unknown argument ${arg}`);
  else positional.push(arg);
}
const [cliArg, outArg] = positional;
const inputFirst = ['late-arrival', 'tool-sender', 'exempt-sender'].includes(mode);
assert(cliArg && outArg && positional.length === 2, 'usage: PI_CLI OUT_DIR [--mode M] [--followups N] [--engine pi|fabric]');
assert(inputFirst || ['starvation', 'durability', 'noop', 'overflow', 'steer', 'wallclock'].includes(mode), `unknown mode ${mode}`);
assert(['pi', 'fabric'].includes(engine), `unknown engine ${engine}`);
if (mode === 'late-arrival') {
  followUps ??= 2;
  assert(followUps >= 2, 'late-arrival needs at least two follow-ups');
} else if (mode === 'starvation' || mode === 'noop') followUps ??= mode === 'noop' ? 1 : 4;
else followUps = mode === 'overflow' ? 22 : mode === 'steer' ? 21 : 1;
assert(Number.isSafeInteger(followUps) && followUps >= 1 && followUps <= 22, '--followups must be 1..22');
// A's gated tool calls: one per follow-up, except overflow (21 during the first, 1 during the second)
// steer (all 21 during the first), and late-arrival (last during settlement).
const gates = mode === 'overflow' ? 2 : mode === 'steer' || mode === 'late-arrival' ? 1 : followUps;
// Modes that hold the compaction summary open until the probe releases it.
const holdsSummary = ['durability', 'steer', 'wallclock'].includes(mode);
if (holdsSummary) assert.equal(engine, 'pi', 'a gated summary requires Pi inference');
const cli = path.resolve(cliArg), out = path.resolve(outArg);
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const bundle = path.join(root, 'dist/index.js');
for (const file of [cli, bundle]) assert(fs.statSync(file).isFile(), `missing ${file}`);
fs.mkdirSync(path.dirname(out), { recursive: true });
fs.mkdirSync(out); // throws EEXIST: never overwrite an earlier run's evidence
const scratch = path.join(out, 'run');
const transcript = path.join(out, 'probe.jsonl');
fs.writeFileSync(transcript, '', { flag: 'wx' });
const record = value => fs.appendFileSync(transcript, JSON.stringify({ at: Date.now(), ...value }) + '\n');
const sha256 = file => createHash('sha256').update(fs.readFileSync(file)).digest('hex');
record({ type: 'build', cli: sha256(cli), probe: sha256(fileURLToPath(import.meta.url)),
  entry: sha256(bundle), runtime: sha256(path.join(root, 'dist/fabric-runtime-state.js')) });
const home = path.join(scratch, 'home'), agentDir = path.join(home, '.pi/agent'), signals = path.join(scratch, 'signals');
const mesh = path.join(scratch, 'mesh'), queueB = path.join(scratch, 'queue-b.json');
for (const dir of [path.join(agentDir, 'extensions'), signals, mesh]) fs.mkdirSync(dir, { recursive: true });
fs.writeFileSync(queueB, '[]');
const configure = holdExemptSenders => fs.writeFileSync(path.join(agentDir, 'fabric.json'), JSON.stringify({ autoReload: false, fullCodeMode: true, mcp: { enabled: false },
  memory: { enabled: false }, records: { enabled: false }, ui: { enabled: false }, mesh: { root: mesh },
  // Pi's engine writes the summary with the model, so durability can hold the compaction open.
  compaction: { engine, holdExemptSenders },
  agents: { notifyOnComplete: false, nice: 19 }, executor: { timeoutMs: 120000 } }));
configure();
// Pi's own threshold compaction stays off: only Fabric's requested compaction may run. noop keeps
// Pi's default keepRecentTokens, so the small session has nothing to compact.
fs.writeFileSync(path.join(agentDir, 'settings.json'), JSON.stringify({ retry: { enabled: false },
  compaction: { enabled: false, ...(mode === 'noop' ? {} : { keepRecentTokens: 1 }),
    ...(mode === 'wallclock' ? { primaryTimeoutMs: 240000, fallbackTimeoutMs: 60000 } : {}) }, defaultProjectTrust: 'approve' }));
const extension = path.join(agentDir, 'extensions', 'compact-starvation-probe.ts');
fs.writeFileSync(extension, `
import fs from 'node:fs';
import path from 'node:path';
import { fauxProvider, fauxAssistantMessage, fauxToolCall } from '@earendil-works/pi-ai';
const signals = ${JSON.stringify(signals)};
const GATES = ${gates};
const textOf = m => typeof m.content === 'string' ? m.content : (m.content ?? []).map(c => c.text ?? '').join('');
const gateWait = n => {
  // Gates are numbered across the whole session (and a resume), never from the context.
  const counter = path.join(signals, 'gates-issued');
  const k = (fs.existsSync(counter) ? Number(fs.readFileSync(counter, 'utf8')) : 0) + 1;
  if (k > GATES) return fauxAssistantMessage('all follow-ups seen');
  fs.writeFileSync(counter, String(k));
  const gate = path.join(signals, 'gate-' + k);
  const cmd = 'while ! test -f ' + JSON.stringify(gate) + '; do sleep 0.05; done; echo released-' + k;
  return fauxAssistantMessage([fauxToolCall('fabric_exec', { code: 'return await pi.bash({cmd:' + JSON.stringify(cmd) + ',timeout:120});', resultFormat: 'json' }, { id: 'gate-' + k + '-' + n })]);
};
export default function(pi) {
  const role = process.env.PROBE_ROLE;
  const faux = fauxProvider({ provider: 'starve-probe', models: [{ id: 'offline' }], tokensPerSecond: 100000 });
  const factory = async (context, options, state) => {
    const n = state.callCount;
    const last = context.messages.at(-1);
    const lastText = last ? textOf(last) : '';
    // Pi's history and split-turn prefix summary requests are not answers to follow-ups.
    const summary = lastText.startsWith('<conversation>') || lastText.startsWith('# Conversation');
    fs.appendFileSync(path.join(signals, 'calls-' + role + '.jsonl'), JSON.stringify({ at: Date.now(), pid: process.pid, n, last, summary }) + '\\n');
    if (summary) {
      fs.writeFileSync(path.join(signals, 'summary-started-' + process.pid), String(Date.now()));
      const gate = process.env.PROBE_SUMMARY_GATE;
      while (gate && !fs.existsSync(gate)) { if (options?.signal?.aborted) throw new Error('aborted'); await new Promise(r => setTimeout(r, 25)); }
      return fauxAssistantMessage('## Goal\\nprobe summary');
    }
    if (role === 'b') {
      const queue = ${JSON.stringify(queueB)};
      if (last?.role === 'toolResult') return fauxAssistantMessage('b done');
      const specs = JSON.parse(fs.readFileSync(queue, 'utf8')); const spec = specs.shift(); fs.writeFileSync(queue, JSON.stringify(specs));
      return spec ? fauxAssistantMessage([fauxToolCall('fabric_exec', { code: spec.code, resultFormat: 'json' }, { id: spec.id })]) : fauxAssistantMessage('b idle');
    }
    if (last?.role === 'toolResult') return last.toolCallId === 'request-compact' ? gateWait(n) : fauxAssistantMessage('turn done');
    if (lastText.includes('PROBE_START')) return fauxAssistantMessage([fauxToolCall('fabric_exec', { code: "return await compact.request({reason:'probe'});", resultFormat: 'json' }, { id: 'request-compact' })]);
    if (/PROBE_FU_\\d+/.test(lastText)) return gateWait(n);
    return fauxAssistantMessage('nothing to do');
  };
  faux.setResponses(Array.from({ length: 400 }, () => factory)); pi.registerProvider(faux.provider);
  pi.on('session_start', (_e, ctx) => fs.writeFileSync(path.join(signals, 'ready-' + role + '-' + process.pid), ctx.sessionManager.getSessionId()));
  if (role === 'a' && ${mode === 'late-arrival'}) pi.on('agent_settled', async (_e, ctx) => {
    const gate = path.join(signals, 'settle-gate');
    if (fs.existsSync(gate)) return;
    fs.writeFileSync(path.join(signals, 'settling'), JSON.stringify({ settling: ctx.isSettling(), pending: ctx.hasPendingMessages() }));
    while (!fs.existsSync(gate)) await new Promise(r => setTimeout(r, 25));
    fs.writeFileSync(path.join(signals, 'after-admission'), JSON.stringify({ settling: ctx.isSettling(), pending: ctx.hasPendingMessages() }));
  });
}
`);
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const exists = file => fs.existsSync(file);
const REQUEST_MS = 60000;

function launch(role, extraArgs = [], extraEnv = {}) {
  // Load the settlement gate before Fabric so admission is after agent_before_settle but before maybeCommit.
  const extensions = mode === 'late-arrival' ? [extension, bundle] : [bundle, extension];
  const args = [cli, '--mode', 'rpc', '--offline', '--no-extensions', '--no-skills', '--no-context-files', '--no-prompt-templates',
    '--no-themes', '--approve', ...extensions.flatMap(file => ['-e', file]), '--provider', 'starve-probe', '--model', 'offline', '--thinking', 'off',
    '--tools', 'fabric_exec', '--session-dir', path.join(scratch, 'sessions-' + role), ...extraArgs];
  const env = { PATH: process.env.PATH, HOME: home, TMPDIR: scratch, PI_OFFLINE: '1', PI_CODING_AGENT_DIR: agentDir,
    PI_FABRIC_PI_BINARY: cli, PROBE_ROLE: role, ...extraEnv };
  record({ type: 'launch', role, args, env });
  const child = spawn(process.execPath, args, { cwd: scratch, env, stdio: ['pipe', 'pipe', 'pipe'] });
  const s = { role, child, events: [], pending: new Map(), serial: 0, exited: false };
  s.exit = new Promise(resolve => child.once('close', (code, signal) => {
    s.exited = true;
    // No answer can arrive any more: fail every request still waiting for one.
    for (const [id, p] of s.pending) { clearTimeout(p.timer); p.reject(new Error(`${role} exited (${code ?? signal}) before answering ${id}`)); }
    s.pending.clear();
    resolve({ code, signal });
  }));
  let buffer = '';
  child.stdout.on('data', data => {
    buffer += data.toString(); let end;
    while ((end = buffer.indexOf('\n')) >= 0) {
      const line = buffer.slice(0, end); buffer = buffer.slice(end + 1); if (!line.trim()) continue;
      let e; try { e = JSON.parse(line); } catch { record({ type: 'stdout', role, line }); continue; }
      s.events.push(e);
      if (e.type !== 'message_update') record({ type: 'rpc', role, event: e.type === 'message_end' || e.type === 'message_start' ? { type: e.type, role: e.message?.role } : e });
      if (e.type === 'response') {
        const p = s.pending.get(e.id); s.pending.delete(e.id);
        if (p) { clearTimeout(p.timer); e.success ? p.resolve(e.data) : p.reject(new Error(e.error)); }
      }
    }
  });
  child.stderr.on('data', data => record({ type: 'stderr', role, text: data.toString() }));
  s.request = value => new Promise((resolve, reject) => {
    if (s.exited) { reject(new Error(`${role} already exited`)); return; }
    const id = role + '-' + (++s.serial);
    const timer = setTimeout(() => { s.pending.delete(id); reject(new Error(`${role} did not answer ${id} within ${REQUEST_MS} ms`)); }, REQUEST_MS);
    s.pending.set(id, { resolve, reject, timer });
    record({ type: 'request', role, ...value, id }); child.stdin.write(JSON.stringify({ ...value, id }) + '\n');
  });
  return s;
}
const wait = async (what, check, s, timeout = 60000) => {
  const until = Date.now() + timeout;
  while (!check()) { if (s) assert(!s.exited, `${s.role} exited while waiting for ${what}`); assert(Date.now() < until, `timeout waiting for ${what}`); await sleep(25); }
};
// Waits that decide the verdict: false instead of an error when the time runs out.
const settles = async (check, s, timeout) => { try { await wait('verdict condition', check, s, timeout); return true; } catch { return false; } };
const sessionEntries = file => fs.readFileSync(file, 'utf8').trim().split('\n').filter(Boolean).map(line => JSON.parse(line));
const sessionFileOf = role => {
  const dir = path.join(scratch, 'sessions-' + role);
  const files = fs.readdirSync(dir).filter(f => f.endsWith('.jsonl')).map(f => path.join(dir, f));
  assert.equal(files.length, 1, `${role} session files: ${files}`); return files[0];
};
let guestSerial = 0;
async function guestB(b, code) {
  const before = b.events.length, id = 'b-guest-' + (++guestSerial);
  fs.writeFileSync(queueB, JSON.stringify([{ id, code }]));
  await b.request({ type: 'prompt', message: 'Execute ' + id });
  await wait('B settle', () => b.events.slice(before).some(e => e.type === 'agent_settled'), b);
  const e = b.events.slice(before).find(e => e.type === 'tool_execution_end' && e.toolCallId === id);
  assert(e && !e.isError, JSON.stringify(e ?? 'no tool result'));
  return JSON.parse(e.result.content.filter(c => c.type === 'text').map(c => c.text).join('\n'));
}
const marker = k => new RegExp(`PROBE_FU_${k}(?!\\d)`);
// Session entries that deliver follow-up k (the custom message Fabric hands to Pi).
const followUpIndexes = (entries, k) => entries.flatMap((entry, index) =>
  ['custom_message', 'message'].includes(entry.type) && marker(k).test(JSON.stringify(entry)) ? [index] : []);
// [entry index, offset inside that entry] of follow-up k's first delivery: orders items inside a batch too.
const followUpPosition = (entries, k) => {
  const index = followUpIndexes(entries, k)[0];
  return index === undefined ? undefined : [index, JSON.stringify(entries[index]).search(marker(k))];
};
// Follow-up k was in the last message of some model call of A: A answered it.
const answeredAt = k => {
  const calls = path.join(signals, 'calls-a.jsonl');
  return exists(calls) ? sessionEntries(calls).find(call => !call.summary && call.last && marker(k).test(JSON.stringify(call.last)))?.at : undefined;
};
const answered = k => answeredAt(k) !== undefined;

const sessions = [];
let failure, verdict;
try {
  const summaryGate = path.join(signals, 'summary-gate');
  const b = launch('b'); sessions.push(b);
  const bReady = path.join(signals, `ready-b-${b.child.pid}`);
  if (mode === 'exempt-sender') {
    await wait('B session id', () => exists(bReady), b);
    configure(['session:' + fs.readFileSync(bReady, 'utf8')]);
  }
  const a = launch('a', [], holdsSummary ? { PROBE_SUMMARY_GATE: summaryGate } : {}); sessions.push(a);
  await wait('A ready', () => fs.readdirSync(signals).some(f => f.startsWith('ready-a-')), a);
  await wait('B ready', () => exists(bReady), b);
  const bId = 'session:' + fs.readFileSync(bReady, 'utf8');
  const aState = await a.request({ type: 'get_state' });
  const aId = 'session:' + aState.sessionId;
  const journal = path.join(mesh, 'main-followups', encodeURIComponent(aState.sessionId) + '.json');
  record({ type: 'ids', mode, engine, followUps, gates, aId, bId, journal });
  const journalItem = k => JSON.parse(fs.readFileSync(journal, 'utf8')).items.find(item => marker(k).test(item.message));
  const tool = { id: 'fleet-tool:compact-probe', name: 'Compact probe', kind: 'main' };
  // Like probe-wake-causes: use the public file-mesh control protocol. The receiver binds
  // event.from, not a sender field in the payload. Require both its ACK and the journal identity.
  const sendTool = async k => {
    const { MeshStore } = await import('../dist/mesh.js');
    const store = new MeshStore(mesh, 65536, 500);
    const owner = store.listAll('topology/participants/').find(e => e.value?.id === aId)?.value;
    assert(owner?.ownerHostId, 'A must have a published owner');
    const commandId = `probe-tool-${k}`;
    const event = await store.publish({ topic: 'fabric.control.command', kind: 'followUp', from: tool, to: owner.ownerHostId,
      data: at => ({ version: 1, commandId, targetId: aId, operation: 'followUp', replyTo: tool.id,
        destinationRemoteHost: null, message: `PROBE_FU_${k}`, triggerTurn: true, requestedAt: at, deadlineAt: at + 15000 }) });
    const ack = () => store.read({ after: event.sequence, limit: 10000 }).find(e => e.topic === 'fabric.control.ack' && e.data?.commandId === commandId);
    await wait('tool control ACK', ack, a);
    record({ type: 'tool-followup', event, ack: ack() });
    assert.equal(ack().data.accepted, true);
    assert.deepEqual(journalItem(k).from, tool);
  };
  const journalHas = k => exists(journal) && marker(k).test(fs.readFileSync(journal, 'utf8'));
  const sessionHas = text => exists(sessionFileOf('a')) && fs.readFileSync(sessionFileOf('a'), 'utf8').includes(text);
  const admitted = k => journalHas(k) || followUpIndexes(sessionEntries(sessionFileOf('a')), k).length > 0;
  const send = async ks => {
    const code = `const r=[];for(const k of ${JSON.stringify(ks)})r.push(await agents.followUp({id:${JSON.stringify(aId)},message:'PROBE_FU_'+k}));return r;`;
    record({ type: 'followups-sent', ks, receipts: await guestB(b, code) });
    // A admitted each (held in its journal, or already in its session) before its tool call ends.
    await wait(`A admits PROBE_FU_${ks.join(',')}`, () => ks.every(admitted), a);
  };
  await guestB(b, 'return await agents.self();');
  await a.request({ type: 'prompt', message: 'PROBE_START' });
  let next = 1;
  for (let g = 1; g <= gates; g++) {
    await wait(`A waiting on gate ${g}`, () => a.events.some(e => e.type === 'tool_execution_start' && String(e.toolCallId).startsWith(`gate-${g}-`)), a);
    const count = mode === 'late-arrival' ? followUps - 1 : mode === 'overflow' ? (g === 1 ? 21 : 1) : mode === 'steer' ? 21 : 1;
    if (mode === 'tool-sender') await sendTool(1);
    else await send(Array.from({ length: count }, (_, i) => next + i));
    next += count;
    if (mode === 'exempt-sender') assert.equal(journalItem(1).from.id, bId);
    fs.writeFileSync(path.join(signals, `gate-${g}`), 'release');
  }
  let sentAt;
  if (mode === 'late-arrival') {
    const settling = path.join(signals, 'settling');
    await wait('A settlement gate', () => exists(settling), a);
    assert.deepEqual(JSON.parse(fs.readFileSync(settling, 'utf8')), { settling: true, pending: false });
    assert(!a.events.some(e => e.type === 'compaction_start') && !journalItem(1).handed, 'first follow-up must be held before compaction');
    await sendTool(followUps);
    record({ type: 'late-admission', first: journalItem(1), last: journalItem(followUps) });
    fs.writeFileSync(path.join(signals, 'settle-gate'), 'release');
  }
  if (mode === 'wallclock') {
    await wait('A summary call', () => exists(path.join(signals, `summary-started-${a.child.pid}`)), a, 30000);
    const item = journalItem(1);
    assert(!item.handed && !answered(1) && Number.isFinite(item.sentAt), 'follow-up must be held at summary start');
    sentAt = item.sentAt;
    record({ type: 'summary-blocked', item });
    // Only unblock the retry after an answer, or unblock the original after the deadline for clean teardown.
    await settles(() => answered(1), a, 125000);
    record({ type: 'summary-release', elapsedMs: Date.now() - sentAt, answered: answered(1), stillJournalled: journalHas(1) });
    fs.writeFileSync(summaryGate, 'release');
  }
  if (mode === 'steer') {
    // While the summary is in flight (Pi is settling), another session steers A.
    await wait('A summary call', () => fs.readdirSync(signals).some(f => f === `summary-started-${a.child.pid}`), a, 30000);
    record({ type: 'steer-sent', receipt: await guestB(b, `return await agents.steer({id:${JSON.stringify(aId)},message:'PROBE_STEER'});`) });
    await wait('A admits PROBE_STEER', () => (exists(journal) && fs.readFileSync(journal, 'utf8').includes('PROBE_STEER')) || sessionHas('PROBE_STEER'), a);
    fs.writeFileSync(summaryGate, 'release');
  }
  if (mode === 'durability') {
    // The summary call is in flight: the compaction started and the follow-up waits for it.
    await wait('A summary call', () => fs.readdirSync(signals).some(f => f === `summary-started-${a.child.pid}`), a, 30000);
    const heldInJournal = journalHas(1), inSessionBeforeKill = followUpIndexes(sessionEntries(sessionFileOf('a')), 1).length;
    record({ type: 'before-kill', heldInJournal, inSessionBeforeKill, journal: exists(journal) ? JSON.parse(fs.readFileSync(journal, 'utf8')) : null });
    a.child.kill('SIGKILL'); await a.exit;
    fs.writeFileSync(summaryGate, 'release');
    const resumed = launch('a', ['--session', sessionFileOf('a')]); sessions.push(resumed);
    await wait('A resumed', () => fs.readdirSync(signals).filter(f => f.startsWith('ready-a-')).length === 2, resumed);
    // The replayed journal may already have started a run; queue behind it if so.
    await resumed.request({ type: 'prompt', message: 'PROBE_AFTER_RESTART', streamingBehavior: 'followUp' });
    await wait('resumed A delivers PROBE_FU_1', () => followUpIndexes(sessionEntries(sessionFileOf('a')), 1).length > 0, resumed, 30000);
    // Count once the restart prompt's own run has settled: a duplicate replay would precede it.
    await wait('resumed A settles the restart prompt', () => sessionHas('PROBE_AFTER_RESTART') &&
      resumed.events.at(-1)?.type === 'agent_settled', resumed, 30000);
    const delivered = followUpIndexes(sessionEntries(sessionFileOf('a')), 1).length;
    verdict = { mode, heldInJournal, inSessionBeforeKill, deliveredAfterRestart: delivered,
      result: heldInJournal && inSessionBeforeKill === 0 && delivered === 1 ? 'GREEN' : 'RED' };
  } else {
    const all = Array.from({ length: followUps }, (_, i) => i + 1);
    // A is done when it answered every follow-up and settled with nothing left in its journal.
    const done = await settles(() => all.every(answered) && a.events.at(-1)?.type === 'agent_settled' &&
      !all.some(journalHas), a, 30000);
    const entries = sessionEntries(sessionFileOf('a'));
    const compactions = entries.flatMap((e, i) => e.type === 'compaction' ? [i] : []);
    const positions = all.map(k => followUpIndexes(entries, k));
    const once = positions.every(p => p.length === 1);
    const exact = all.map(k => followUpPosition(entries, k));
    const ordered = once && exact.every((p, i) => i === 0 || p[0] > exact[i - 1][0] || (p[0] === exact[i - 1][0] && p[1] > exact[i - 1][1]));
    const compactionEnd = a.events.filter(e => e.type === 'compaction_end').map(e => ({ aborted: e.aborted, error: e.errorMessage, committed: Boolean(e.result) }));
    const allAnswered = all.every(answered);
    verdict = { mode, engine, followUps, done, compactionEnd, compactionEntryIndexes: compactions,
      followUpEntryIndexes: Object.fromEntries(positions.map((p, i) => [i + 1, p])),
      unanswered: all.filter(k => !answered(k)), stillJournalled: all.filter(journalHas),
      eachDeliveredOnce: once, inOrder: ordered };
    const compactFirst = compactions.length > 0 && positions[0].length > 0 && compactions[0] < positions[0][0];
    if (mode === 'starvation') verdict.compactionBeforeFirstFollowUp = compactFirst;
    // noop must show an attempted compaction that Pi declined, not merely no compaction entry.
    const declined = compactionEnd.some(e => /Nothing to compact/.test(e.error ?? ''));
    if (mode === 'noop') verdict.compactionDeclined = declined;
    if (inputFirst || mode === 'wallclock') {
      verdict.inputBeforeCompaction = compactions.length === 1 && once && positions.every(p => p[0] < compactions[0]) &&
        all.every(k => answeredAt(k) <= Date.parse(entries[compactions[0]].timestamp));
    }
    if (mode === 'wallclock') {
      verdict.answerMs = answered(1) ? answeredAt(1) - sentAt : null;
      verdict.withinCap = verdict.answerMs !== null && verdict.answerMs <= 125000;
      verdict.abortedThenRetried = compactionEnd[0]?.aborted === true && compactionEnd[1]?.committed === true;
    }
    const green = done && allAnswered && once && ordered && (mode !== 'starvation' || compactFirst) &&
      (!(inputFirst || mode === 'wallclock') || verdict.inputBeforeCompaction) &&
      (mode !== 'wallclock' || (verdict.withinCap && verdict.abortedThenRetried)) &&
      (mode !== 'noop' || (compactions.length === 0 && declined));
    verdict.result = green ? 'GREEN' : 'RED';
  }
  record({ type: 'verdict', ...verdict });
} catch (error) { failure = error; record({ type: 'failure', error: String(error.stack ?? error) }); }
finally {
  for (let g = 1; g <= gates; g++) fs.writeFileSync(path.join(signals, `gate-${g}`), 'release');
  fs.writeFileSync(path.join(signals, 'settle-gate'), 'release');
  fs.writeFileSync(path.join(signals, 'summary-gate'), 'release');
  for (const s of sessions) if (!s.exited) { try { await Promise.race([s.request({ type: 'abort' }), sleep(2000)]); } catch {} s.child.stdin.end(); }
  for (const s of sessions) { const closed = await Promise.race([s.exit, sleep(15000).then(() => null)]); if (!closed) { s.child.kill('SIGKILL'); await s.exit; } }
  for (const role of ['a', 'b']) try { fs.copyFileSync(sessionFileOf(role), path.join(out, `session-${role}.jsonl`), fs.constants.COPYFILE_EXCL); } catch {}
  for (const role of ['a', 'b']) try { fs.copyFileSync(path.join(signals, `calls-${role}.jsonl`), path.join(out, `provider-calls-${role}.jsonl`), fs.constants.COPYFILE_EXCL); } catch {}
}
const summary = failure ? { result: 'ERROR', error: String(failure.message) } : verdict;
fs.writeFileSync(path.join(out, 'verdict.json'), JSON.stringify(summary, null, 2) + '\n', { flag: 'wx' });
console.log(JSON.stringify(summary, null, 2));
process.exit(failure ? 2 : verdict.result === 'GREEN' ? 0 : 1);
