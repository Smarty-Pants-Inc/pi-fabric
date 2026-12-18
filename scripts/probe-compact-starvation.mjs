#!/usr/bin/env node
// LIVE proof on two real Pi RPC sessions with the built Fabric bundle; only inference is synthetic.
// Session A calls compact.request, then keeps working while session B sends it Fabric
// follow-ups (agents.followUp), one during each of A's tool calls. The question: does A's
// requested compaction commit at the end of the run that asked for it, before those
// follow-ups, with every follow-up delivered once and in order?
//   starvation  (default): exit 0 = compaction committed before the first follow-up (GREEN),
//                          exit 1 = it waited behind them, or never ran (RED).
//   --durability: A's summary call blocks while a follow-up is held; A is SIGKILLed and resumed.
//                 Exit 0 = the held follow-up reaches the resumed session exactly once.
// Usage: node scripts/probe-compact-starvation.mjs PI_CLI SCRATCH_DIR OUT_DIR [--followups N] [--durability]
// Build first (bun run build). Select the real Pi CLI (its dist/cli.js) explicitly.
import fs from 'node:fs';
import path from 'node:path';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const positional = [];
let followUps = 4, durability = false;
for (let i = 2; i < process.argv.length; i++) {
  const arg = process.argv[i];
  if (arg === '--followups') followUps = Number(process.argv[++i]);
  else if (arg === '--durability') durability = true;
  else if (arg.startsWith('--')) throw new Error(`Unknown argument ${arg}`);
  else positional.push(arg);
}
const [cliArg, scratchArg, outArg] = positional;
assert(cliArg && scratchArg && outArg, 'PI_CLI SCRATCH_DIR OUT_DIR required');
if (durability) followUps = 1;
assert(Number.isSafeInteger(followUps) && followUps >= 1 && followUps <= 20, '--followups must be 1..20');
const cli = path.resolve(cliArg), scratch = path.resolve(scratchArg), out = path.resolve(outArg);
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const bundle = path.join(root, 'dist/index.js');
const ai = path.join(path.dirname(path.dirname(path.dirname(cli))), 'pi-ai/dist/index.js');
for (const file of [cli, bundle, ai]) assert(fs.statSync(file).isFile(), `missing ${file}`);
fs.mkdirSync(scratch, { recursive: true }); fs.mkdirSync(out, { recursive: true });
const transcript = path.join(out, 'probe.jsonl'); fs.writeFileSync(transcript, '');
const record = value => fs.appendFileSync(transcript, JSON.stringify({ at: Date.now(), ...value }) + '\n');
const home = path.join(scratch, 'home'), agentDir = path.join(home, '.pi/agent'), signals = path.join(scratch, 'signals');
const mesh = path.join(scratch, 'mesh'), queueB = path.join(scratch, 'queue-b.json');
for (const dir of [path.join(agentDir, 'extensions'), signals, mesh]) fs.mkdirSync(dir, { recursive: true });
fs.writeFileSync(queueB, '[]');
fs.writeFileSync(path.join(agentDir, 'fabric.json'), JSON.stringify({ autoReload: false, fullCodeMode: true, mcp: { enabled: false },
  memory: { enabled: false }, records: { enabled: false }, ui: { enabled: false }, mesh: { root: mesh },
  // Pi's model-written summary, so the probe can hold the compaction open (--durability).
  compaction: { engine: 'pi' },
  agents: { notifyOnComplete: false, nice: 19 }, executor: { timeoutMs: 120000 } }));
// Pi's own threshold compaction stays off: only Fabric's requested compaction may run.
fs.writeFileSync(path.join(agentDir, 'settings.json'), JSON.stringify({ retry: { enabled: false },
  compaction: { enabled: false, keepRecentTokens: 1 }, defaultProjectTrust: 'approve' }));
const extension = path.join(agentDir, 'extensions', 'compact-starvation-probe.ts');
fs.writeFileSync(extension, `
import fs from 'node:fs';
import path from 'node:path';
import { fauxProvider, fauxAssistantMessage, fauxToolCall } from ${JSON.stringify(ai)};
const signals = ${JSON.stringify(signals)};
const N = ${followUps};
const textOf = m => typeof m.content === 'string' ? m.content : (m.content ?? []).map(c => c.text ?? '').join('');
const gateWait = (k, n) => {
  fs.writeFileSync(path.join(signals, 'waiting-' + k), String(Date.now()));
  const gate = path.join(signals, 'gate-' + k);
  const cmd = 'while ! test -f ' + JSON.stringify(gate) + '; do sleep 0.05; done; echo released-' + k;
  return fauxAssistantMessage([fauxToolCall('fabric_exec', { code: 'return await pi.bash({cmd:' + JSON.stringify(cmd) + ',timeout:120});', resultFormat: 'json' }, { id: 'gate-' + k + '-' + n })]);
};
export default function(pi) {
  const role = process.env.PROBE_ROLE;
  const faux = fauxProvider({ provider: 'starve-probe', models: [{ id: 'offline' }], tokensPerSecond: 100000 });
  const factory = async (context, options, state) => {
    const n = state.callCount;
    fs.appendFileSync(path.join(signals, 'calls-' + role + '.jsonl'), JSON.stringify({ at: Date.now(), pid: process.pid, n,
      system: String(context.systemPrompt ?? '').slice(0, 80), last: context.messages.at(-1) }) + '\\n');
    const lastText = context.messages.at(-1) ? textOf(context.messages.at(-1)) : '';
    // Pi's history and split-turn prefix summary requests.
    if (lastText.startsWith('<conversation>') || lastText.startsWith('# Conversation')) {
      fs.writeFileSync(path.join(signals, 'summary-started-' + process.pid), String(Date.now()));
      const gate = process.env.PROBE_SUMMARY_GATE;
      while (gate && !fs.existsSync(gate)) { if (options?.signal?.aborted) throw new Error('aborted'); await new Promise(r => setTimeout(r, 25)); }
      return fauxAssistantMessage('## Goal\\nprobe summary');
    }
    if (role === 'b') {
      const queue = ${JSON.stringify(queueB)};
      const last = context.messages.at(-1);
      if (last?.role === 'toolResult') return fauxAssistantMessage('b done');
      const specs = JSON.parse(fs.readFileSync(queue, 'utf8')); const spec = specs.shift(); fs.writeFileSync(queue, JSON.stringify(specs));
      return spec ? fauxAssistantMessage([fauxToolCall('fabric_exec', { code: spec.code, resultFormat: 'json' }, { id: spec.id })]) : fauxAssistantMessage('b idle');
    }
    const last = context.messages.at(-1);
    if (last?.role === 'toolResult') {
      if (last.toolCallId === 'request-compact') return gateWait(1, n);
      return fauxAssistantMessage('turn done');
    }
    const text = last ? textOf(last) : '';
    if (text.includes('PROBE_START')) return fauxAssistantMessage([fauxToolCall('fabric_exec', { code: "return await compact.request({reason:'probe'});", resultFormat: 'json' }, { id: 'request-compact' })]);
    const seen = [...text.matchAll(/PROBE_FU_(\\d+)/g)].map(m => Number(m[1]));
    if (seen.length) { const k = Math.max(...seen); return k < N ? gateWait(k + 1, n) : fauxAssistantMessage('all follow-ups seen'); }
    return fauxAssistantMessage('nothing to do');
  };
  faux.setResponses(Array.from({ length: 400 }, () => factory)); pi.registerProvider(faux.provider);
  pi.on('session_start', (_e, ctx) => fs.writeFileSync(path.join(signals, 'ready-' + role + '-' + process.pid), ctx.sessionManager.getSessionId()));
}
`);
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const exists = file => fs.existsSync(file);

function launch(role, extraArgs = [], extraEnv = {}) {
  const args = [cli, '--mode', 'rpc', '--offline', '--no-extensions', '--no-skills', '--no-context-files', '--no-prompt-templates',
    '--no-themes', '--approve', '-e', bundle, '-e', extension, '--provider', 'starve-probe', '--model', 'offline', '--thinking', 'off',
    '--tools', 'fabric_exec', '--session-dir', path.join(scratch, 'sessions-' + role), ...extraArgs];
  const env = { PATH: process.env.PATH, HOME: home, TMPDIR: scratch, PI_OFFLINE: '1', PI_CODING_AGENT_DIR: agentDir,
    PI_FABRIC_PI_BINARY: cli, PROBE_ROLE: role, ...extraEnv };
  record({ type: 'launch', role, args, env });
  const child = spawn(process.execPath, args, { cwd: scratch, env, stdio: ['pipe', 'pipe', 'pipe'] });
  const s = { role, child, events: [], pending: new Map(), serial: 0, exited: false };
  s.exit = new Promise(resolve => child.once('close', (code, signal) => { s.exited = true; resolve({ code, signal }); }));
  let buffer = '';
  child.stdout.on('data', data => {
    buffer += data.toString(); let end;
    while ((end = buffer.indexOf('\n')) >= 0) {
      const line = buffer.slice(0, end); buffer = buffer.slice(end + 1); if (!line.trim()) continue;
      let e; try { e = JSON.parse(line); } catch { record({ type: 'stdout', role, line }); continue; }
      s.events.push(e);
      if (!['message_update'].includes(e.type)) record({ type: 'rpc', role, event: e.type === 'message_end' || e.type === 'message_start' ? { type: e.type, role: e.message?.role } : e });
      if (e.type === 'response') { const p = s.pending.get(e.id); s.pending.delete(e.id); e.success ? p?.resolve(e.data) : p?.reject(new Error(e.error)); }
    }
  });
  child.stderr.on('data', data => record({ type: 'stderr', role, text: data.toString() }));
  s.request = value => new Promise((resolve, reject) => {
    const id = role + '-' + (++s.serial); s.pending.set(id, { resolve, reject });
    record({ type: 'request', role, ...value, id }); child.stdin.write(JSON.stringify({ ...value, id }) + '\n');
  });
  return s;
}
const wait = async (what, check, s, timeout = 60000) => {
  const until = Date.now() + timeout;
  while (!check()) { if (s) assert(!s.exited, `${s.role} exited while waiting for ${what}`); assert(Date.now() < until, `timeout waiting for ${what}`); await sleep(25); }
};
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
const followUpIndexes = (entries, k) => entries.flatMap((entry, index) => JSON.stringify(entry).includes(`PROBE_FU_${k}<`) || JSON.stringify(entry).includes(`PROBE_FU_${k}\\n`) || JSON.stringify(entry).includes(`PROBE_FU_${k}"`) ? [index] : [])
  .filter(index => ['custom_message', 'message'].includes(entries[index].type));

const sessions = [];
let failure, verdict;
try {
  const summaryGate = path.join(signals, 'summary-gate');
  const a = launch('a', [], durability ? { PROBE_SUMMARY_GATE: summaryGate } : {}); sessions.push(a);
  const b = launch('b'); sessions.push(b);
  await wait('A ready', () => fs.readdirSync(signals).some(f => f.startsWith('ready-a-')), a);
  await wait('B ready', () => fs.readdirSync(signals).some(f => f.startsWith('ready-b-')), b);
  const aState = await a.request({ type: 'get_state' });
  const aId = 'session:' + aState.sessionId;
  const journal = path.join(mesh, 'main-followups', encodeURIComponent(aState.sessionId) + '.json');
  record({ type: 'ids', aId, journal });
  const journalHas = marker => exists(journal) && fs.readFileSync(journal, 'utf8').includes(marker);
  const sessionHas = marker => exists(sessionFileOf('a')) && fs.readFileSync(sessionFileOf('a'), 'utf8').includes(marker);
  await guestB(b, 'return await agents.self();');
  await a.request({ type: 'prompt', message: 'PROBE_START' });
  for (let k = 1; k <= followUps; k++) {
    await wait(`A waiting on gate ${k}`, () => a.events.some(e => e.type === 'tool_execution_start' && String(e.toolCallId).startsWith(`gate-${k}-`)), a);
    const receipt = await guestB(b, `return await agents.followUp({id:${JSON.stringify(aId)},message:'PROBE_FU_${k}'});`);
    record({ type: 'followup-sent', k, receipt });
    // A admitted it (held in its journal, or already in its session) before its tool call ends.
    await wait(`A admits PROBE_FU_${k}`, () => journalHas(`PROBE_FU_${k}`) || sessionHas(`PROBE_FU_${k}`), a);
    record({ type: 'followup-admitted', k, inJournal: journalHas(`PROBE_FU_${k}`), inSession: sessionHas(`PROBE_FU_${k}`) });
    fs.writeFileSync(path.join(signals, `gate-${k}`), 'release');
  }
  if (durability) {
    // The summary call is in flight: the compaction started and the follow-up waits for it.
    await wait('A summary call', () => fs.readdirSync(signals).some(f => f === `summary-started-${a.child.pid}`), a, 30000);
    const heldInJournal = journalHas('PROBE_FU_1'), inSessionBeforeKill = followUpIndexes(sessionEntries(sessionFileOf('a')), 1).length;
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
    verdict = { mode: 'durability', heldInJournal, inSessionBeforeKill, deliveredAfterRestart: delivered,
      result: heldInJournal && inSessionBeforeKill === 0 && delivered === 1 ? 'GREEN' : 'RED' };
  } else {
    // A ends when it has answered every follow-up and nothing else is held.
    await wait('A answered all follow-ups and settled', () => {
      const calls = path.join(signals, 'calls-a.jsonl');
      return sessionHas(`PROBE_FU_${followUps}`) && a.events.at(-1)?.type === 'agent_settled' && exists(calls) &&
        fs.readFileSync(sessionFileOf('a'), 'utf8').includes('all follow-ups seen');
    }, a, 90000);
    await wait('A compaction recorded', () => sessionEntries(sessionFileOf('a')).some(e => e.type === 'compaction'), a, 30000).catch(() => {});
    const entries = sessionEntries(sessionFileOf('a'));
    const compactions = entries.flatMap((e, i) => e.type === 'compaction' ? [i] : []);
    const positions = Array.from({ length: followUps }, (_, i) => followUpIndexes(entries, i + 1));
    const once = positions.every(p => p.length === 1);
    const ordered = positions.every((p, i) => i === 0 || p[0] > positions[i - 1][0]);
    const compactBeforeFirst = compactions.length > 0 && compactions[0] < positions[0][0];
    verdict = { mode: 'starvation', followUps, compactionEntryIndexes: compactions, followUpEntryIndexes: positions,
      eachDeliveredOnce: once, inOrder: ordered, compactionBeforeFirstFollowUp: compactBeforeFirst,
      result: compactBeforeFirst && once && ordered ? 'GREEN' : 'RED' };
  }
  record({ type: 'verdict', ...verdict });
} catch (error) { failure = error; record({ type: 'failure', error: String(error.stack ?? error) }); }
finally {
  for (let k = 1; k <= followUps; k++) fs.writeFileSync(path.join(signals, `gate-${k}`), 'release');
  fs.writeFileSync(path.join(signals, 'summary-gate'), 'release');
  for (const s of sessions) if (!s.exited) { try { await Promise.race([s.request({ type: 'abort' }), sleep(2000)]); } catch {} s.child.stdin.end(); }
  for (const s of sessions) { const closed = await Promise.race([s.exit, sleep(15000).then(() => null)]); if (!closed) { s.child.kill('SIGKILL'); await s.exit; } }
  for (const role of ['a', 'b']) try { fs.copyFileSync(sessionFileOf(role), path.join(out, `session-${role}.jsonl`)); } catch {}
  for (const role of ['a', 'b']) try { fs.copyFileSync(path.join(signals, `calls-${role}.jsonl`), path.join(out, `provider-calls-${role}.jsonl`)); } catch {}
}
console.log(JSON.stringify(failure ? { result: 'ERROR', error: String(failure.message) } : verdict, null, 2));
process.exit(failure ? 2 : verdict.result === 'GREEN' ? 0 : 1);
