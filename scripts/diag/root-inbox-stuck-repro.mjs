#!/usr/bin/env node
// Run from this pi-fabric checkout after bun install --frozen-lockfile && bun run build:
// node scripts/diag/root-inbox-stuck-repro.mjs "$TASK_OUT" [--expect-fixed] [idle-native boundary-control steer lost idle-seam over-horizon over-horizon-control]
// Runs each requested arm twice in an isolated process. No Pi/Fabric sources are patched.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';

const here = fileURLToPath(import.meta.url);
const repo = path.resolve(path.dirname(here), '../..');
const arms = ['idle-native', 'boundary-control', 'steer', 'lost', 'idle-seam', 'over-horizon', 'over-horizon-control'];
const pressureTurns = 6;
const lateHorizonMs = 30_000;
const sha = data => createHash('sha256').update(data).digest('hex');
const json = value => JSON.stringify(value, null, 2) + '\n';
const write = (file, value) => fs.writeFileSync(file, json(value));
const pkg = name => path.join(repo, 'node_modules/@earendil-works', name);
const entry = path.join(repo, 'dist/index.js');

if (process.argv[2] === '--worker') {
  await run(process.argv[3], process.argv[4], process.argv[5] === '--expect-fixed');
} else {
  const [out, ...args] = process.argv.slice(2);
  const fixed = args[0] === '--expect-fixed';
  const selected = fixed ? args.slice(1) : args;
  assert.ok(out && process.env.TMPDIR, 'Pass an output directory and set TMPDIR to a private scratch directory');
  assert.ok(selected.every(arm => arms.includes(arm)), `Valid arms: ${arms.join(', ')}`);
  const evidence = fs.mkdtempSync(path.join(path.resolve(out), 'root-inbox-stuck-'));
  const hashes = {};
  const dist = path.dirname(entry);
  for (const file of fs.readdirSync(dist, { recursive: true }).sort()) {
    const full = path.join(dist, file);
    if (fs.statSync(full).isFile()) hashes[file] = sha(fs.readFileSync(full));
  }
  const pi = JSON.parse(fs.readFileSync(path.join(pkg('pi-coding-agent'), 'package.json')));
  const ai = JSON.parse(fs.readFileSync(path.join(pkg('pi-ai'), 'package.json')));
  write(path.join(evidence, 'manifest.json'), { node: process.version, pi: pi.version, ai: ai.version,
    entry, entrySha256: hashes['index.js'], lockSha256: sha(fs.readFileSync(path.join(repo, 'bun.lock'))),
    harnessSha256: sha(fs.readFileSync(here)), expectation: fixed ? 'fixed' : 'baseline', distSha256: hashes });
  const results = [];
  console.log(`Evidence: ${evidence}`);
  for (const arm of (selected.length ? selected : arms)) {
    for (let rep = 1; rep <= 2; rep++) {
      const label = `${arm}-${rep}`;
      const outDir = path.join(evidence, label);
      fs.mkdirSync(outDir);
      const scratch = fs.mkdtempSync(path.join(process.env.TMPDIR, `${label}-`));
      const dirs = Object.fromEntries(['home', 'tmp', 'mesh', 'profile', 'workspace', 'sessions'].map(name => [name, path.join(scratch, name)]));
      for (const dir of Object.values(dirs)) fs.mkdirSync(dir, { mode: 0o700 });
      // Do not inherit the user's Pi profile, mesh, token, provider, or auth environment.
      const env = { PATH: '/usr/bin:/bin', HOME: dirs.home, TMPDIR: dirs.tmp, LANG: 'C.UTF-8',
        PI_OFFLINE: '1', PI_CODING_AGENT_DIR: dirs.profile, PI_FABRIC_MESH_ROOT: dirs.mesh,
        PI_FABRIC_MESH_STATE_BACKEND: 'file', PI_FABRIC_INBOX_WAKE_MS: '100', PI_FABRIC_INBOX_WAKE_COOLDOWN_MS: '0',
        ...(arm.startsWith('over-horizon') ? { PI_FABRIC_INBOX_HORIZON_MS: String(lateHorizonMs) } : {}) };
      const log = fs.openSync(path.join(outDir, 'worker.log'), 'w');
      let child;
      try {
        child = spawnSync(process.execPath, [here, '--worker', arm, outDir, ...(fixed ? ['--expect-fixed'] : [])], {
          cwd: dirs.workspace, env, timeout: 80000, killSignal: 'SIGKILL', stdio: ['ignore', log, log],
        });
      } finally { fs.closeSync(log); }
      const file = path.join(outDir, 'result.json');
      const result = { label, scratch, exit: child.status, signal: child.signal, runnerError: child.error?.message,
        ...(fs.existsSync(file) ? JSON.parse(fs.readFileSync(file)) : {}) };
      results.push(result);
      console.log(JSON.stringify(result));
      write(path.join(evidence, 'results.json'), results);
    }
  }
  if (results.some(r => r.exit !== 0 || r.error)) process.exitCode = 1;
}

async function run(arm, out, fixed) {
  assert.ok(arms.includes(arm));
  assert.equal(process.env.PI_OFFLINE, '1');
  const cwd = process.cwd(), agentDir = process.env.PI_CODING_AGENT_DIR, meshDir = process.env.PI_FABRIC_MESH_ROOT;
  assert.equal(path.dirname(cwd), path.dirname(meshDir));
  assert.equal(path.dirname(cwd), path.dirname(agentDir));
  assert.equal(path.dirname(cwd), path.dirname(process.env.HOME));
  const started = Date.now();
  const trace = (phase, extra = {}) => fs.appendFileSync(path.join(out, 'trace.jsonl'), JSON.stringify({
    ms: Date.now() - started, phase, ...extra,
  }) + '\n');
  const capabilitySymbol = Symbol.for('pi-fabric.test.hostCapabilities');
  if (arm === 'idle-seam') globalThis[capabilitySymbol] = {
    triggeredMessageQueuesBehindPreflight: true, promptPendingVisible: true,
  };
  let session, mesh, manager, event, stateKey, result, driverPrompt, releaseHeld;
  const late = arm.startsWith('over-horizon');
  let activation = true, inferences = 0, runs = 0;
  const attempts = [], boundaries = [], seen = [], errors = [];
  try {
    write(path.join(agentDir, 'fabric.json'), { fullCodeMode: true, prewalk: { enabled: false }, components: [],
      mesh: { enabled: true, announce: true, maxEventBytes: 65536, followUpFlushMs: 1, stateBackend: 'file' },
      executor: { kernel: 'typescript', timeoutMs: 10000 } });
    const [{ createAgentSession, DefaultResourceLoader, ModelRuntime, SessionManager, SettingsManager },
      { fauxProvider, fauxAssistantMessage, fauxToolCall }, { default: fabric }, { MeshStore }] = await Promise.all([
      import(path.join(pkg('pi-coding-agent'), 'dist/index.js')), import(path.join(pkg('pi-ai'), 'dist/index.js')),
      import(entry), import(path.join(path.dirname(entry), 'mesh.js')),
    ]);
    const faux = fauxProvider();
    const model = faux.getModel();
    const settingsManager = SettingsManager.inMemory({ compaction: { enabled: false }, retry: { enabled: false },
      steeringMode: 'one-at-a-time', followUpMode: 'one-at-a-time' });
    const modelRuntime = await ModelRuntime.create({ authPath: path.join(agentDir, 'auth.json'), modelsPath: null,
      modelsStorePath: path.join(agentDir, 'model-cache.json'), refreshOnCreate: false });
    manager = SessionManager.create(cwd, path.resolve(cwd, '../sessions'));
    const rootId = `session:${manager.getSessionId()}`;
    stateKey = `topology/inbox/${sha(rootId).slice(0, 32)}`;
    mesh = new MeshStore(meshDir, 65536, 500);
    const counts = () => manager.getEntries().filter(e => e.type === 'custom_message' && e.customType === 'pi-fabric-inbox' &&
      event && e.details?.ids?.includes(event.id)).map(e => ({ entry: e.id, tick: e.timestamp, ids: e.details.ids, nonce: e.details.nonce }));
    const messages = values => values?.map(m => ({ role: m.role, customType: m.customType, ids: m.details?.ids,
      ...(m.role === 'user' ? { content: m.content } : {}) }));
    let fabricManager;
    const snapshot = () => {
      // Read the real file-KV row without changing it. The issuer and actual native queue are
      // observations of existing SDK internals; the driver never writes either of them.
      const row = mesh.get(stateKey, { fresh: true });
      const issuer = globalThis[Symbol.for('pi-fabric.rootInboxReceiptIssuers.v1')]?.get(fabricManager ?? manager);
      return { after: row?.value?.after ?? null, pending: row?.value?.pending ?? null, updatedAt: row?.updatedAt ?? null,
        issuer: issuer ? { turn: issuer.turn, queued: Object.fromEntries(issuer.queued) } : null,
        followUps: messages(session?.agent.followUpQueue?.peek()), receipts: counts(), attempts: attempts.length };
    };
    const observed = (phase, extra) => { const s = snapshot(); trace(phase, { ...extra, ...s }); return s; };
    const bound = (position, e) => {
      if (activation) return;
      const row = { position, inference: inferences, preview: messages(e.context?.pendingMessages),
        assistant: e.message?.content?.[0]?.text, ...snapshot() };
      boundaries.push(row);
      trace('turn_end', row);
    };
    let nativeCapabilities;
    const resourceLoader = new DefaultResourceLoader({ cwd, agentDir, settingsManager,
      noExtensions: true, noSkills: true, noPromptTemplates: true, noThemes: true,
      agentsFilesOverride: () => ({ agentsFiles: [] }), extensionFactories: [
        pi => {
          pi.registerProvider(faux.provider);
          pi.on('turn_end', e => bound('before-fabric', e));
        },
        async pi => {
          const send = pi.sendMessage.bind(pi);
          // The only fault injection: skip exactly the first matching native send in LOST.
          // Leave Fabric's return value, registration and queue tracking untouched (void API).
          pi.sendMessage = (message, options) => {
            if (!event || message.customType !== 'pi-fabric-inbox' || !message.details?.ids?.includes(event.id)) {
              return send(message, options);
            }
            const dropped = arm === 'lost' && attempts.length === 0 && options?.deliverAs === 'followUp' && options?.triggerTurn === true;
            const item = { dropped, ids: message.details.ids, nonce: message.details.nonce, options, inference: inferences,
              streaming: session.isStreaming, late: String(message.content).includes('(delivered late:') };
            attempts.push(item);
            observed('sendMessage', item);
            if (!dropped) return send(message, options);
          };
          await fabric(pi);
          pi.on('session_start', (_e, ctx) => {
            fabricManager = ctx.sessionManager;
            nativeCapabilities = pi.hostCapabilities?.triggeredMessageQueuesBehindPreflight === true &&
              pi.hostCapabilities?.promptPendingVisible === true;
            trace('host', { sdkMode: ctx.mode ?? null, rootId, nativeCapabilities, declared: pi.hostCapabilities ?? null,
              promptPending: typeof ctx.isPromptPending, testSeam: Boolean(globalThis[capabilitySymbol]) });
          });
          pi.on('turn_end', e => bound('after-fabric', e));
          pi.on('message_end', e => {
            const m = e.message;
            if (m.role === 'custom' && m.customType === 'pi-fabric-inbox') observed('message_end', { ids: m.details?.ids });
          });
        },
      ] });
    await resourceLoader.reload();
    assert.deepEqual(resourceLoader.getExtensions().errors, []);
    ({ session } = await createAgentSession({ cwd, agentDir, model, modelRuntime, resourceLoader, settingsManager, sessionManager: manager }));
    await session.bindExtensions({ onError: e => { errors.push(e); trace('extension-error', { error: e }); } });
    session.subscribe(e => {
      if (e.type === 'agent_start' && !activation) trace('agent_start', { run: ++runs });
      if (e.type === 'agent_settled') observed('agent_settled', { outcome: e.outcome });
      if (e.type === 'tool_execution_end') trace('tool_execution_end', { tool: e.toolName, isError: e.isError });
    });
    const inference = async context => {
      ++inferences;
      const text = context.messages.flatMap(message => typeof message.content === 'string' ? [message.content]
        : (message.content ?? []).filter(part => part.type === 'text').map(part => part.text)).join('\n');
      const eventRows = event ? text.split(`<event id="${event.id}"`).length - 1 : 0;
      const included = !!event && text.includes(event.text);
      if (included) seen.push(inferences);
      observed('inference', { inference: inferences, included, eventRows, eventId: event?.id });
      assert.equal(eventRows, Number(included), 'request must carry the exact event payload at most once');
      return fauxAssistantMessage(`offline turn ${inferences}`);
    };
    faux.setResponses([fauxAssistantMessage(fauxToolCall('fabric_exec', { code: 'return 1;' })),
      fauxAssistantMessage('offline fabric activation complete'), ...Array(20).fill(inference)]);
    await session.prompt('Activate only the scratch Fabric Main through fabric_exec.');
    assert.ok(manager.getEntries().some(row => row.type === 'message' && row.message.role === 'toolResult' &&
      row.message.toolName === 'fabric_exec' && !row.message.isError), 'Fabric activation tool did not succeed');
    assert.ok(session.isIdle, 'activation must settle');
    activation = false;
    observed('baseline');

    const publish = async () => {
      // Assign after publish() so the following snapshot is the first evidence including this exact id.
      event = await mesh.publish({ topic: 'fleet.work.tasks', kind: 'answer', to: rootId,
        from: { id: 'fleet-tool:task-runner', name: 'task-runner', kind: 'main' },
        data: { key: `task-runner:inbox-stuck-${rootId.slice(8)}` }, text: `TASK_COMPLETE inbox-stuck-${rootId.slice(8)} rc=0` });
      const durability = await mesh.sync(5000);
      assert.ok(durability.through >= event.sequence);
      assert.deepEqual(mesh.read({ after: event.sequence - 1, limit: 1 })[0], event);
      write(path.join(out, 'published.json'), { event, durability, stateKey });
      observed('published', { idle: session.isIdle, id: event.id, sequence: event.sequence });
    };
    const acked = s => !s.pending && s.after >= event.sequence && s.receipts.length === 1;
    const held = s => s.pending?.ids?.length === 1 && s.pending.ids[0] === event.id && s.after < event.sequence;
    const waitFor = async (predicate, label, ms = 5000) => {
      const deadline = Date.now() + ms;
      while (!predicate()) {
        if (Date.now() >= deadline) throw new Error(`Timed out: ${label}`);
        await sleep(10);
      }
    };
    const startDriver = prompt => {
      driverPrompt = session.prompt(prompt);
      // Keep immediate rejection observable, then await the original promise before exiting.
      driverPrompt.catch(e => trace('prompt-error', { error: String(e) }));
    };

    if (arm.startsWith('idle-')) {
      assert.ok(session.isIdle);
      await publish();
      if (nativeCapabilities || arm === 'idle-seam') {
        await waitFor(() => acked(snapshot()) && session.isIdle && seen.length === 1, 'promptless idle wake and ack');
        assert.equal(attempts.length, 1);
        result = { outcome: 'promptless wake and ack', state: observed('idle-acked') };
      } else {
        await sleep(1500); // Observe >15 configured wake intervals; native gate is independently logged.
        const idle = observed('idle-native-observed');
        assert.equal(inferences, 0);
        assert.equal(attempts.length, 0);
        assert.equal(idle.receipts.length, 0);
        await session.prompt('No-steer manual control after unsupported native idle wake.');
        await waitFor(() => acked(snapshot()), 'manual fallback and ack');
        assert.equal(seen.length, 1);
        result = { outcome: 'native idle wake unavailable; manual turn acked', idle, state: observed('idle-manual-acked') };
      }
    } else {
      const pressure = arm === 'boundary-control' || arm === 'over-horizon-control' ? 0 : pressureTurns;
      const gates = pressure + 1; // Last response has no new steer, so Pi gets a chance to drain followUps.
      const releases = new Map();
      faux.setResponses([...Array(gates)].map((_, index) => async context => {
        const n = index + 1;
        await new Promise(resolve => { releaseHeld = resolve; releases.set(n, resolve); });
        releases.delete(n);
        releaseHeld = undefined;
        return inference(context);
      }).concat(Array(12).fill(inference)));
      startDriver('Start a held ordinary scratch turn before publishing a result.');
      await waitFor(() => releases.has(1), 'first gated faux inference');
      assert.ok(session.isStreaming);
      await publish();
      // Active turn_end is nonpriority and honors the real 60 s steer grace. Leave the
      // response open until the event matures, rather than rewriting the store/clock.
      const graceMs = 60_000;
      await sleep(Math.max(0, event.createdAt + graceMs + 100 - Date.now()));
      assert.ok(session.isStreaming);
      const ageMs = Date.now() - event.createdAt;
      if (late) assert.ok(ageMs > lateHorizonMs);
      observed('steer-grace-elapsed', { ageMs, graceMs, ...(late ? { horizonMs: lateHorizonMs } : {}) });
      for (let turn = 1; turn <= gates; turn++) {
        await waitFor(() => releases.has(turn), `gated faux inference ${turn}`);
        if (turn <= pressure) {
          assert.equal(await session.steer(`scratch steer ${turn}`), 'queued');
          observed('steer-enqueued', { turn });
        } else observed('pressure-off', { turn });
        releases.get(turn)();
      }
      await driverPrompt;
      assert.ok(session.isIdle);
      const firstClear = observed(pressure ? 'after-clear-boundary-1' : 'boundary-control-acked');
      const first = boundaries.find(b => b.position === 'after-fabric');
      assert.ok(first && held(first), 'first turn_end never actually held the event in durable pending');
      assert.ok(first.issuer, 'could not observe the real per-session receipt issuer');
      assert.equal(attempts[0]?.options?.deliverAs, 'followUp');
      assert.equal(attempts[0]?.options?.triggerTurn, !late);
      assert.equal(attempts[0]?.late, late);
      assert.equal(attempts[0]?.dropped, arm === 'lost');
      for (let turn = 1; !late && turn <= pressure; turn++) {
        const pre = boundaries.find(b => b.position === 'before-fabric' && b.inference === turn);
        const post = boundaries.find(b => b.position === 'after-fabric' && b.inference === turn);
        if (fixed) {
          // The one-at-a-time preview can now show the promoted carrier or an older steer
          // ahead of the just-enqueued steer. The cumulative FIFO order is checked below.
          assert.ok(pre?.preview?.some(m => m.role === 'user' || m.ids?.includes(event.id)), `empty steering preview at turn ${turn}`);
          continue;
        }
        assert.ok(pre?.preview?.some(m => m.role === 'user' && m.content?.some(c => c.text === `scratch steer ${turn}`)), `missing steer preview at turn ${turn}`);
        assert.ok(!pre.preview.some(m => m.ids?.includes(event.id)), 'preview unexpectedly exposes the carrier beside the steer');
        assert.ok(post && held(post));
        assert.equal(post.after, first.after);
        assert.equal(post.pending.since, first.pending.since);
        assert.equal(post.pending.through, first.pending.through);
        assert.equal(post.attempts, 1);
        assert.equal(post.receipts.length, 0);
        assert.equal(post.issuer.queued[event.id], post.issuer.turn);
        assert.equal(post.followUps.some(m => m.ids?.includes(event.id)), arm === 'steer');
      }
      if (late) {
        const beforeRelease = boundaries.find(b => b.position === 'before-fabric' && b.inference === pressure);
        assert.ok(attempts.every(a => a.late && a.options.triggerTurn !== true &&
          (a.options.deliverAs !== 'steer' || a.streaming)), 'late delivery must not wake an idle session');
        if (pressure) {
          assert.ok(beforeRelease?.preview?.some(m => m.role === 'user' || m.ids?.includes(event.id)),
            'no competing queued work at the last steered boundary');
          if (fixed) {
            assert.ok(seen[0] <= pressure, 'late carrier must reach the model under steer pressure');
            assert.ok(acked(beforeRelease), 'late carrier must be acknowledged before steering stops');
          } else {
            assert.ok(held(beforeRelease) && beforeRelease.receipts.length === 0 && !seen.some(turn => turn <= pressure),
              'late answer did not stay pending under pressure');
          }
        } else {
          await sleep(350); // Observe several wake intervals before sending the explicit next prompt.
          assert.equal(inferences, 1, 'passive delivery started another inference');
          assert.equal(attempts.length, 1, 'expected a single passive send');
        }
        assert.equal(runs, 1, 'late delivery must not start another run');
        assert.ok(acked(firstClear), 'late carrier must be recorded and committed when the run settles');
        if (!seen.length) {
          observed('late-passive-before-next-prompt', { runs, inferences });
          await session.prompt('Inspect the one passive answer on the next ordinary scratch prompt.');
          assert.equal(runs, 2, 'only the explicit prompt may start another run');
          assert.deepEqual(seen, [inferences], 'the next ordinary prompt must see the passive carrier');
        }
        result = { outcome: pressure ? (fixed ? 'late answer delivered and acked under steer pressure'
          : 'late answer pending throughout steer pressure') : 'late answer delivered passively with no extra run',
          pressure, beforeRelease, state: observed('late-delivered') };
      } else if (fixed && pressure) {
        assert.equal(attempts.length, 2, 'exactly one promotion must be sent');
        const promotion = attempts[1];
        assert.equal(promotion.options.deliverAs, 'steer');
        assert.equal(promotion.options.triggerTurn, true);
        assert.equal(promotion.dropped, false);
        assert.notEqual(promotion.nonce, attempts[0].nonce);
        const sent = boundaries.find(b => b.position === 'after-fabric' && b.inference === promotion.inference);
        assert.ok(held(sent) && sent.receipts.length === 0, 'promotion send is not an ack');
        const admittedTurn = seen[0];
        assert.ok(admittedTurn > promotion.inference && admittedTurn <= pressure, 'first provider delivery must occur under steer pressure');
        const underPressure = boundaries.find(b => b.position === 'before-fabric' && b.inference === admittedTurn);
        assert.ok(acked(underPressure), 'promotion must have a transcript receipt and ack before steering stops');
        assert.equal(underPressure.receipts[0].nonce, promotion.nonce);
        assert.equal(underPressure.followUps.some(m => m.ids?.includes(event.id)), arm === 'steer');
        assert.ok(acked(firstClear), 'draining the superseded follow-up must not repeat the event or break the ack');
        assert.equal(firstClear.followUps.length, 0);
        const userSteers = manager.getEntries().flatMap(e => e.type === 'message' && e.message.role === 'user'
          ? e.message.content.filter(part => part.type === 'text' && part.text.startsWith('scratch steer ')).map(part => part.text) : []);
        assert.deepEqual(userSteers, Array.from({ length: pressure }, (_, index) => `scratch steer ${index + 1}`));
        result = { outcome: 'delivered and acked under steer pressure', pressure, sent, underPressure, userSteers, state: firstClear };
      } else if (arm === 'lost') {
        assert.ok(held(firstClear), 'lost carrier must remain pending after first clear boundary');
        assert.equal(firstClear.attempts, 1);
        assert.equal(firstClear.receipts.length, 0);
        assert.equal(firstClear.issuer.turn - firstClear.issuer.queued[event.id], 1);
        assert.equal(firstClear.followUps.length, 0);
        await session.prompt('Continue scratch session with a second steer-free turn.');
        const secondClear = boundaries.find(b => b.position === 'after-fabric' && b.inference === pressure + 2);
        assert.ok(secondClear && held(secondClear), 'retry must start before the second clear boundary drains');
        assert.equal(secondClear.issuer.turn - firstClear.issuer.turn, 1);
        assert.equal(secondClear.attempts, 2);
        assert.equal(attempts.filter(a => a.dropped).length, 1);
        assert.equal(attempts[1].dropped, false);
        assert.notEqual(attempts[1].nonce, attempts[0].nonce);
        assert.equal(attempts[1].inference, pressure + 2);
        await waitFor(() => acked(snapshot()), 'retry ack after second steer-free boundary');
        assert.equal(seen.length, 1);
        result = { outcome: 'lost once; resend suppressed under steer; resent at clear +2', pressure, firstClear,
          secondClear, state: observed('after-clear-boundary-2-and-ack') };
      } else {
        await waitFor(() => acked(snapshot()), 'no-drop ack without steering');
        assert.equal(attempts.length, 1);
        assert.equal(seen.length, 1);
        result = { outcome: pressure ? 'native followUp starved under steer; drained after release' : 'no-steer boundary followUp acked',
          pressure, state: observed('delivered') };
      }
    }
    assert.equal(counts().length, 1, 'expected one persisted transcript carrier for this event');
    assert.deepEqual(errors, [], 'unexpected Pi extension errors');
  } catch (error) {
    result = { error: error.stack ?? String(error) };
    trace('failure', result);
    process.exitCode = 1;
  } finally {
    releaseHeld?.();
    if (session && !session.isIdle) await session.abort();
    if (driverPrompt) await driverPrompt.catch(() => {});
    // SDK dispose alone does not emit session_shutdown in locked Pi 1.1.0; retire the real
    // Fabric timers/watch explicitly using the SDK's underlying extension runner, after taking evidence.
    const persisted = manager?.getSessionFile();
    for (const [source, target] of [[persisted, 'session.jsonl'], [path.join(meshDir, 'state.json'), 'final-state.json'],
      [path.join(meshDir, 'events.jsonl'), 'mesh-events.jsonl']]) {
      if (source && fs.existsSync(source)) fs.copyFileSync(source, path.join(out, target));
    }
    write(path.join(out, 'result.json'), { stateKey, eventId: event?.id, eventSequence: event?.sequence,
      attempts, runs, inferences, providerSawAnswerOn: seen, ...result });
    try { await session?._extensionRunner.emit({ type: 'session_shutdown', reason: 'exit' }); }
    finally { session?.dispose(); mesh?.closeState(); }
  }
}
