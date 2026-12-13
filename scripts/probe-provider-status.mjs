// Opt-in Pi 1.2 SDK regression. Run each SDK/build combination in a fresh offline process:
// node scripts/probe-provider-status.mjs /path/to/pi-coding-agent/dist/index.js \
//   $(rg -l 'var MainAgentController = class' dist/chunks -g '*.js')
// Optional final argument: 503 (default), 400 (routing miss), 429 or 429-delay.
// Set FABRIC_TEST_TRACE_DIR to override the kept directory under the user's state home.
// The SDK and compiled controller are imported directly, without replacing messages or hooks.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';
import { mock } from 'node:test';
import { setTimeout as wall, clearTimeout as cancel } from 'node:timers';
import { pathToFileURL } from 'node:url';
import { createKeptTraceDirectory } from '../tests/helpers/crash-evidence.ts';

const [sdk, mainChunk, scenario = '503'] = process.argv.slice(2);
assert(sdk && mainChunk, 'PI_SDK_INDEX MAIN_AGENT_CHUNK required');
assert(['503', '400', '429', '429-delay'].includes(scenario));
const retryAfter = scenario === '429-delay';
const status = retryAfter ? 429 : Number(scenario);
const expected = [retryAfter ? 90000 : 60000, 120000, 240000];
const { createAgentSession, DefaultResourceLoader, SettingsManager, ModelRuntime, SessionManager } = await import(pathToFileURL(sdk));
const { MainAgentController } = await import(pathToFileURL(mainChunk));
// Keep the whole run (Pi session and Main journal) from the first write. No exit
// handler or post-run copy is needed, even if the process is interrupted.
process.env.FABRIC_TEST_TRACE_DIR ||= path.join(process.env.XDG_STATE_HOME || path.join(os.homedir(), '.local', 'state'), 'pi-fabric');
const cwd = createKeptTraceDirectory('pi-status');
const agentDir = path.join(cwd, 'agent');
const failures = [], alarms = [], delays = [];
let requests = 0, main, session, onSettle;
const server = http.createServer(async (req, res) => {
  for await (const _ of req) { /* drain */ }
  assert.equal(req.url, '/responses');
  requests++;
  res.writeHead(status, { 'content-type': 'application/json', ...(retryAfter ? { 'retry-after': '90' } : {}) });
  const error = status === 400 ? { message: 'unknown provider for model fixture', type: 'invalid_request_error' }
    : { message: 'fixture', type: status === 429 ? 'rate_limit_error' : 'server_error' };
  res.end(JSON.stringify({ error }));
});
try {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const runtime = await ModelRuntime.create({ modelsPath: null, refreshOnCreate: false, authPath: path.join(agentDir, 'local.json') });
  runtime.registerProvider('cliproxyapi', { api: 'openai-responses', baseUrl: `http://127.0.0.1:${server.address().port}`, apiKey: 'offline',
    models: [{ id: 'fixture', name: 'Fixture', reasoning: false, input: ['text'], contextWindow: 200000, maxTokens: 4096,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 } }] });
  const manager = SessionManager.create(cwd, path.join(cwd, 'sessions'));
  const loader = new DefaultResourceLoader({ cwd, agentDir, noExtensions: true, noSkills: true, noPromptTemplates: true,
    noThemes: true, noContextFiles: true, extensionFactories: [{ name: 'loopback', factory: pi => {
      pi.on('turn_end', ({ message }) => {
        if (message.role === 'assistant') failures.push(message.stopReason === 'error' && message.recovery?.retryable === true &&
          (retryAfter ? message.errorMessage?.startsWith('Server requested 90s retry delay (max: 60s). ')
            : message.errorMessage === `cliproxyapi API error (${status})`));
      });
      pi.on('agent_settled', () => { onSettle?.(); });
      pi.on('session_start', (_, ctx) => {
        main = new MainAgentController(pi, `session:${manager.getSessionId()}`, true, cwd, 'root', true, undefined, {}, e => alarms.push(e.cause));
        main.attachFollowUpDrain(ctx, 120000, path.join(cwd, 'followups.json'));
      });
    } }] });
  await loader.reload();
  const model = runtime.getPhysicalModel('cliproxyapi', 'fixture');
  assert.equal(model?.baseUrl, `http://127.0.0.1:${server.address().port}`);
  ({ session } = await createAgentSession({ cwd, agentDir, modelRuntime: runtime, model, resourceLoader: loader,
    sessionManager: manager, noTools: 'all', settingsManager: SettingsManager.inMemory({
      retry: { enabled: false, provider: { maxRetries: retryAfter ? 1 : 0 } }, compaction: { enabled: false } }) }));
  await session.bindExtensions({ mode: 'rpc' });
  mock.timers.enable({ apis: ['Date', 'setTimeout'], now: Date.now() });
  await session.prompt('first');
  await session.waitForIdle();
  for (let i = 0; i < 3; i++) {
    assert.equal(requests, i + 1);
    assert.equal(failures.length, i + 1);
    assert.equal(failures[i], true, `expected a retryable ${scenario} from Pi`);
    // A peer delivery must not be able to expedite the throttle window.
    const receipt = main.deliverAgent({ from: { id: 'session:peer', name: 'peer', kind: 'main' }, message: `retry ${i}`,
      delivery: 'followUp', deliveryId: `work-${i}`, ...(status === 429 ? {} : { source: 'fabric-host' }) });
    assert.equal(receipt.triggered, false);
    const delay = Date.parse(receipt.reason.replace('provider-backoff until ', '')) - Date.now();
    delays.push(receipt.reason.startsWith('provider-dead') ? 'provider-dead' : delay);
    if (i === 2) break;
    assert.equal(delay, expected[i], receipt.reason);
    mock.timers.tick(delay - 1);
    assert.equal(requests, i + 1);
    const settled = new Promise(resolve => { onSettle = resolve; });
    let timeout;
    try {
      mock.timers.tick(1);
      await Promise.race([settled, new Promise((_, reject) => { timeout = wall(() => reject(new Error('settle timeout')), 8000); })]);
    } finally { cancel(timeout); }
    await session.waitForIdle();
    // Let the SDK release its input admission before the next delivery or disposal.
    await new Promise(resolve => setImmediate(resolve));
  }
  console.log(JSON.stringify({ requests, delays, alarms, scenario }));
  assert.deepEqual(delays, expected);
  assert.deepEqual(alarms, []);
} finally {
  main?.closeFollowUpDrain();
  mock.timers.reset();
  session?.dispose();
  server.closeAllConnections();
  server.close();
}
