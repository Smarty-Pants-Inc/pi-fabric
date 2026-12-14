# Test temporary storage

`node scripts/run-tests.mjs <Vitest arguments>` launches Vitest. The launcher creates one private
run directory through `scripts/test-temp.ts`, then sets `TMPDIR`, `TMP` and `TEMP` before starting
Vitest. `vitest.config.cts` reuses this owned root before fleet state or workers are created. Fixture
directories and inherited child tools therefore stay beneath it. Direct config imports still create
their own root. There is no shared `/tmp` fallback for long caller paths.

Set `FABRIC_TEST_TRACE_DIR` to a private, persistent evidence directory before starting the run.
On every platform the harness creates its private run directory there, not in disposable scratch. Without an override, keep the caller's temp directory. No exit
hook or final copy is needed to preserve writes made before a worker dies. Treat the entire retained
tree as sensitive. Do not remove it with caller cleanup. Choose a short evidence path for tests
that need a short child `TMPDIR`; the existing path budgets still apply.

The global setup is registered once on the root config, not on each project. Its teardown calls
`cleanupIsolatedTestTemp()` after passing or failing runs. The config and setup share process-owned
cleanup callbacks. Each callback checks the original root and parent directory inodes and uses the
current deletion-guard wrapper. Repeated cleanup is safe; a replacement directory is not removed.
The exit fallback keeps the same pins and can retry a teardown blocked by a child handle.

During teardown, the worker guard and the owning cleanup callbacks both check for traces before
recursive removal. They leave a trace-bearing tree in place (`TEST_TRACE_KEPT`), including incomplete
files and their siblings. They do not follow symlinks into other trees. If inspection fails, removal is refused.
A single session, journal, or `.delivered` index is enough, even without its companion files.
The check includes nested Main records such as routes, successors and rotations under `main-followups`.
Names under `main-followups` and `main-delivery` need not have a file extension.

During a running test, Main can replace or clear its active journal. The guard pins the old
revision before replacement or single-file removal. This includes `rm` with `recursive: true`
on a regular file, such as a memory cache. After a refusal in that attempt, and during teardown
and Node exit, even single-file `rm` and `unlink` leave traces at their original paths. A live
removal blocked by a prior refusal returns an error, not success. A refusal does not affect a
concurrent test or retry. `tests/test-trace-lifecycle.test.ts` checks those paths
after separate `bunx vitest run` commands pass, fail, hit the guard or lose a worker.

### Live removals

Only registered `afterEach`, `afterAll` and `onTestFinished` callbacks have teardown scope while
running. A `finally` in the test body is live. So are delayed timers and promise continuations
from setup, previous tests and completed hooks, even if they run during another test.

During module collection, `beforeAll`, a test body or a running Node child, recursive `rm` and
`rmdir` inside private scratch have their native effect. The guard pins every trace before delegating, including when product
code removes a cost ledger or a probe retires a large task tree. No opt-in is needed. The caller
must join its writers first. A second walk checks for changed, new or missing traces. Uncertain
inspection, a collision or failed verification stops the operation before native removal.
Required removals belong in the running case, not in `afterEach` or `afterAll`. Use a fresh
fixture root per case. Teardown may leave a shared directory populated.

Each guard realm creates one private `kept-` directory on demand. The first pin mirrors the
run-relative path for hard links. Later revisions get distinct names. A second observation of the
same linked inode reuses the existing name, including individual unlinks during an asynchronous
tree removal. Distinct live inodes must stay independent even when their bytes currently match.
On filesystems without hard links the guard requires a create-exclusive copy with identical bytes
and an unchanged source. Identical copies share a content-addressed file only after a full byte
comparison. The `.pins` file records source and retained names, identities and lengths,
never payloads. The `.links.jsonl` file records link targets as metadata without following them or
creating links in the archive. If a child archives inside a removable fixture, the parent pins
its `.pins` manifest and every file under `kept-*` before live removal. Teardown leaves these
archives in place. `tests/test-trace-workers.test.ts`
and `tests/test-trace-retention.test.ts` cover native removals and teardown separately.

Node children inherit the guard through `NODE_OPTIONS`. Worker threads, including CommonJS eval
Workers, get a synchronous `--require` preload and the same private ceiling via Worker environment
data. Native non-Node binaries such as `nats-server` do not run the JavaScript guard. The guard
does not cover direct syscalls or turn JavaScript path checks into race-proof filesystem operations.

The ordinary launcher starts Vitest in its own process group. It forwards `SIGTERM` and `SIGINT`,
waits until the group has no active writer, then cleans its inode-pinned run root. It preserves the
child's exit status, or reports `128 + signal` (143 for `SIGTERM`, 130 for `SIGINT`). This cleanup
does not depend on Vitest teardown or the config process's exit callback.

Trace-bearing run roots are never swept. There is no automatic age or size limit on retained
traces. With `FABRIC_TEST_TRACE_DIR` set, the launcher does not sweep that parent at all.

`SIGKILL` and a whole-scope timeout cannot run cleanup code. Without a trace override, the next
ordinary command scans direct `pi-fabric-vitest-*` children of the same caller `TMPDIR`. It
removes only trace-free private harness-marked directories whose recorded owner pid and native process-start
identity no longer identify a live owner. On Linux, boot ID and kernel start ticks distinguish PID reuse.
On other POSIX systems, whole-second `ps lstart` can preserve a stale root during same-second PID
reuse, but never deletes a live-owner root; a later run sweeps it once the reusing process exits.
Live-owner roots, markerless directories, symlinks and unsafe or replaced directories are left alone. No other
caller's temp parent is swept. If no subsequent run starts, the stale root remains for caller or
runner cleanup; the launcher does not claim immediate cleanup after an uncatchable signal.

On Windows CI, `FABRIC_TEST_TRACE_DIR` takes precedence over `RUNNER_TEMP`. The default is still
`RUNNER_TEMP/pi-fabric-vitest-job`. With an override, the same ACL-protected job layout is created
beneath the evidence directory instead. Only a private run child of the selected job directory
can be reused through its inherited marker. Teardown leaves it in place while MSYS can pin its
mount. Runner storage can disappear at job end; use a private durable volume for evidence.
Per-process fleet state keeps its own cleanup.

The repository's deletion guard performs real scratch deletes inside the pinned physical run root
and refuses outside deletes locally. Any external recorder must respect the guard's retention
decisions and record or refuse outside requests. The `sol-brake-*` package-copy parents belong
to the separate `smarty-dev/bin/smarty-test-env` fix, not to this repository.

Scope cut: smarty-dev#12182 carries the Unix-socket path budget for long fleet caller directories.
This harness does not reject a long caller path or shorten socket names. A test that constructs an
oversized Unix socket path still gets the native socket error. That follow-up owns the short-path
solution; this change preserves the current deletion guard and caller ownership.

## Native proof

From the repository root, set `TMPDIR` to a private directory under `/srv/scratch/paul/`, then run:

```sh
systemd-run --user --scope -p MemoryMax=24G -p MemorySwapMax=0 -p RuntimeMaxSec=1200 -- \
  node scripts/probe-test-temp-cleanup.mjs
```

The probe runs the ordinary `bun run test --config <small-fixture-config>` command, not Vitest
or a helper directly. Normal and intentionally failing runs preserve statuses 0 and 1. Mid-run
`SIGTERM` and `SIGINT` produce statuses 143 and 130. Each root must be absent **before any caller
cleanup**. A killed command leaves its root; the next normal command must sweep it at startup.
Another concurrent ordinary run proves that a live-owner root survives both startup sweeping and
its neighbor's cleanup. A markerless lookalike must survive too.

The probe records command argv, exit statuses, live and remaining inode counts, and a native
`/proc` check for active workers. Only after these assertions and all native writers have stopped
does it remove the controller-owned case parents. It leaves `summary.json` and per-command
`vitest.log` files in its evidence directory for the caller to archive and remove.
