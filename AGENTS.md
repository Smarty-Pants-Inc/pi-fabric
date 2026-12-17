# AGENTS.md

## Golden rule: build when done

Always finish a change with a fresh `bun run build` before handing it back.

Pi loads and publishes the compiled bundle in `dist/`, not `src/`. Tests run
against `src/`, so green tests alone are not enough: without a build the
change is invisible and unpublished.

Exception: if your task brief or the host's operator forbids local builds
(for example, a host short on disk), do not build there, not even a
cancelled attempt. Say "not built locally" in your handoff; CI builds the
exact commit. This applies to every "finish with `bun run build`" line in
this file.

## Startup: budget the transitive graph, not just the entrypoint

A warm jiti filesystem cache avoids transpilation, **not V8 compilation** in a
new Pi process. A small entrypoint can still import megabytes via barrels,
shared chunks, schema builders, or supposedly cheap catalog metadata. Native
ESM may bypass jiti's virtual host modules and compile another dependency copy.
Marking a package external does not make startup free.

Keep registration and idle lifecycle hooks cheap. Load optional engines,
parsers, serializers, and UI catalogs at first use, not in
`session_start`, `resources_discover`, an immediately invoked async function,
or a zero-delay "background" import. Use `import type` for type-only edges.
For genuinely synchronous render APIs, memoized first-use `createRequire`
loads of optional **third-party** dependencies preserve behavior; never for Pi
host APIs, where lazy UI must use the supplied host interfaces.
Keep package-local dynamic entry paths stable across installed generations.

When touching startup, run `bun run build` (its artifact check guards the static
closure), `bun run assert:lazy-graph`, and cold-import/idle plus first-use tests. Review shared chunks too: code splitting
can pull a lazy module back into the eager graph. Never raise a graph budget
to make a regression pass.

Measure in fresh processes, with the host preloaded and warm transpile caches:

```sh
bun run benchmark:startup . ../pi-fovea ../pi-contour
```

This reports import and registration separately, not full-session boot; repeated
same-process imports measure the module cache. Compare before/after on the same
machine and inspect sample spread (the probe interleaves extension order and
reports CPU and wall time). Keep CI assertions structural, not millisecond
thresholds.

## Checks are incremental, never a full sweep

Never run the whole test suite. Verify the files a change touches:

```sh
bun run check:fast                           # typecheck + affected tests
bun run test:changed                         # dirty src/tests files vs HEAD
bun run test:affected                        # CI mode: $PI_TEST_BASE vs HEAD
bun run test:smoke                           # curated cross-platform floor
bun run test:ratchet                         # new-test ratchet vs $PI_TEST_BASE
bun run test:related -- src/ui/settings.ts   # tests importing given files
bunx vitest run tests/agent-manager.test.ts  # one suite, by path
bun run typecheck                            # whole-program types, seconds
```

`scripts/test-affected.mjs` backs the first three. It feeds changed `src/` and
non-test `tests/` files to `vitest related`, runs changed `tests/**/*.test.ts`
directly, and drops deleted paths, which avoids the vitest `--changed` pitfall
where a dirty `package.json` selects the whole suite. An unreadable git state
fails loudly. Nothing falls back to the full suite; `bun run check` and
`bun run test` do not exist, on purpose.

CI selects by range: the workflow passes the pull-request base or the replaced
push tip as `PI_TEST_BASE` and compares it to `HEAD` as a three-dot diff. A
docs-only push selects nothing. The curated `test:smoke` floor runs on Ubuntu
and Windows, so a platform-specific break cannot ride in on a change the
selection did not cover.

No new test files; prove changes with new cases in the existing black-box e2e,
then integration, test files. `Test ratchet` (`scripts/check-test-ratchet.mjs`,
the base's copy) fails any new test file (a copy is new, a rename is not; there
is no waiver), a new mock of the unit under test, or a new fixed sleep of 50 ms
or more. `// ratchet-allow: mock|sleep <reason>` waives its own line or
the one below a comment-only line.

`bun run lint:dead` (knip dead-code audit) and `bun run assert:lazy-graph`
(host-free lazy UI graph) are on-demand audits, never a routine gate.

Publishing runs `prepack` (`proof:check && typecheck && build`, then
`scripts/bundle-pi-packages.mjs`), never the suite. That script turns each
`bundledDependencies` symlink (Bun's isolated linker) into a copy so `bun pm
pack` keeps it, and prunes Pi host packages. `proof:check` requires the
pinned Bend 2.0.36 compiler; normal builds verify the checked-in artifact hashes
without Bend. After a version bump, verify the artifact through `dist-tags`
and `time["<version>"]` in the packument.

## Verified policy kernels

`LAWS.bend`, `proofs/resource-spec.bend`, `proofs/state-spec.bend`,
`proofs/provider-spec.bend`, `proofs/authority-spec.bend`, and
`proofs/lifecycle-spec.bend` and `proofs/storage-spec.bend` require independent specification review; never weaken
a law to make an implementation pass. `PROOF.bend` proves the executable source of
the registered kernel entry points. After changing these sources, the ABI, or the generation
bridge, run `bun run proof:generate`, `bun run proof:check`, and the targeted
`tests/verified-kernels.test.ts`, `tests/verified-resources.test.ts`,
`tests/verified-providers.test.ts`, `tests/verified-authority.test.ts`,
`tests/verified-lifecycle.test.ts`, `tests/verified-storage.test.ts`, and `tests/verified-artifact.test.ts` plus relevant integration tests. Do not hand-edit
`src/verified/generated/`. `docs/verified-kernels.md` has the acceptance ledger and host/adapter assumptions. Always finish with `bun run build`.

## Package manager

This repo is bun-managed (`bun.lock`; scripts call `bun run`).
Do not use pnpm/npm: pnpm's pre-run dependency check fails against the bun lockfile.

## Bundled Pi packages

`pi-coralbricks-provider` ships inside the tarball (`dependencies` plus
`bundledDependencies`, exact version) and loads through its
`./node_modules/pi-coralbricks-provider/index.ts` entry in `pi.extensions`. It is
not part of Fabric's compiled startup graph; `assert:build-artifacts` checks the
entry, the exact pin and that the package keeps Pi hosts as peers. To bump it,
change the pin, run `bun install`, and check `tests/bundled-provider-package.test.ts`.

## Commits

Use conventional commits (commitlint): `feat(scope): ...`, `fix(scope): ...`,
`chore(release): <version>` for version bumps.
