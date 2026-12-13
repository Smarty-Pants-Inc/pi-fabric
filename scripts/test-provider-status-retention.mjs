// Opt-in: FABRIC_TEST_TRACE_DIR=/kept/path node scripts/test-provider-status-retention.mjs PI_SDK_INDEX MAIN_AGENT_CHUNK
// Same inputs as probe-provider-status.mjs. Check metadata only, never session contents.
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { mock, test } from 'node:test';
import { createKeptTraceDirectory } from '../tests/helpers/crash-evidence.ts';

const [sdk, mainChunk, interrupt] = process.argv.slice(2);
assert(sdk && mainChunk, 'PI_SDK_INDEX MAIN_AGENT_CHUNK required');
if (interrupt) {
  process.argv.pop(); // The real probe takes the SDK and controller, not the test mode.
  // Interrupt at the result line, after real deliveries but BEFORE the probe's finally.
  mock.method(console, 'log', line => {
    if (typeof line !== 'string' || !line.startsWith('{"requests":3,')) return;
    fs.writeSync(2, `before teardown: ${interrupt}\n`);
    if (interrupt === 'failure') process.exitCode = 9;
    if (interrupt === 'exception') throw new Error('probe interruption');
    if (interrupt === 'kill') process.kill(process.pid, 'SIGKILL');
  });
  await import('./probe-provider-status.mjs');
} else {
  // Check the outer TMPDIR too, before giving the child a disposable one of its own.
  assert(process.env.FABRIC_TEST_TRACE_DIR, 'Set FABRIC_TEST_TRACE_DIR to a kept directory');
  const root = createKeptTraceDirectory('pi-status-check');
  for (const mode of ['success', 'failure', 'exception', 'kill']) test(`probe traces survive ${mode} and runner cleanup`, () => {
    const scratch = fs.mkdtempSync(path.join(os.tmpdir(), 'pi-status-runner-'));
    const child = spawnSync(process.execPath, [import.meta.filename, sdk, mainChunk, mode], {
      env: { ...process.env, PI_OFFLINE: '1', FABRIC_TEST_TRACE_DIR: root, TMPDIR: scratch, TMP: scratch, TEMP: scratch },
      encoding: 'utf8', timeout: 30_000, killSignal: 'SIGKILL',
    });
    assert.ifError(child.error);
    assert.ok(child.stderr.includes(`before teardown: ${mode}`));
    if (mode === 'kill') assert.equal(child.signal, 'SIGKILL');
    else assert.equal(child.status, { success: 0, failure: 9, exception: 1 }[mode]);
    const kept = /^Session traces kept in (.+)$/m.exec(child.stderr)?.[1];
    assert.ok(kept);
    assert.equal(path.dirname(kept), root);
    console.warn(`Session traces kept in ${kept}`);
    // Simulate the outer runner removing TMPDIR. Refuse to remove anything but an empty directory.
    fs.rmdirSync(scratch);
    const sessions = path.join(kept, 'sessions');
    const logs = fs.readdirSync(sessions).filter(name => name.endsWith('.jsonl'));
    assert.equal(logs.length, 1);
    assert.ok(fs.statSync(path.join(sessions, logs[0])).size > 0);
    assert.ok(fs.statSync(path.join(kept, 'followups.json')).size > 0);
  });
}
