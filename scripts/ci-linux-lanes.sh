#!/usr/bin/env bash
# Runs the named Linux CI lanes (at most four at once), logging each lane and failing if any lane fails.
# Usage: scripts/ci-linux-lanes.sh LANE...   (lanes are defined in the case statement below)
# Called by the linux-lanes-a and linux-lanes-b jobs in .github/workflows/test.yml.
set -uo pipefail
lane_root="$RUNNER_TEMP/linux-lanes"
report_root="$RUNNER_TEMP/affected"
mkdir -p "$lane_root" "$report_root"
lane_pids=()
declare -A lane_names_by_pid=()
failed=0
# ubuntu-latest public runners have 4 vCPU / 16 GB; cap active lanes at four.
max_lanes=4
reap_lane() {
  local finished_pid=""
  if wait -n -p finished_pid "${lane_pids[@]}"; then
    echo "${lane_names_by_pid[$finished_pid]}: PASS"
  else
    echo "${lane_names_by_pid[$finished_pid]}: FAIL"
    failed=1
  fi
  unset 'lane_names_by_pid[$finished_pid]'
  local remaining_pids=()
  for pid in "${lane_pids[@]}"; do
    if [ "$pid" != "$finished_pid" ]; then remaining_pids+=("$pid"); fi
  done
  lane_pids=("${remaining_pids[@]}")
}
start_lane() {
  local lane="$1"
  while [ "${#lane_pids[@]}" -ge "$max_lanes" ]; do
    reap_lane
  done
  (
    mkdir -p "$lane_root/$lane"
    lane_status=0
    run_logged() {
      local label="$1"
      shift
      local log="$lane_root/$lane/$label.log"
      local code=0
      if "$@" > "$log" 2>&1; then
        code=0
      else
        code=$?
      fi
      echo "::group::$lane / $label"
      cat "$log"
      echo "::endgroup::"
      printf '%s: exit %s\n' "$label" "$code"
      if [ "$code" -ne 0 ]; then lane_status=1; fi
    }
    run_advisory_logged() {
      local label="$1"
      shift
      local log="$lane_root/$lane/$label.log"
      local code=0
      if "$@" > "$log" 2>&1; then
        code=0
      else
        code=$?
      fi
      echo "::group::$lane / $label (non-fatal)"
      cat "$log"
      echo "::endgroup::"
      printf '%s: exit %s (non-fatal)\n' "$label" "$code"
      if [ "$code" -ne 0 ]; then
        echo "::warning::Mesh lock benchmark ratchet failed with exit $code; this non-fatal lane will not fail linux-tests."
      fi
      if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
        {
          printf '### Mesh lock benchmark (non-fatal)\n\n'
          if [ "$code" -eq 0 ]; then
            printf 'Result: **PASS**.\n\n'
          else
            printf 'Result: **FAIL** (exit `%s`); `linux-tests` continues.\n\n' "$code"
          fi
          printf 'Log: `%s`\n' "$log"
        } >> "$GITHUB_STEP_SUMMARY"
      fi
      return 0
    }
    case "$lane" in
      affected-1-2)
        run_logged shard-1 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-1" bun run test:affected --shard=1/10
        run_logged shard-2 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-2" bun run test:affected --shard=2/10
        ;;
      affected-3-4)
        run_logged shard-3 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-3" bun run test:affected --shard=3/10
        run_logged shard-4 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-4" bun run test:affected --shard=4/10
        ;;
      affected-5-6)
        run_logged shard-5 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-5" bun run test:affected --shard=5/10
        run_logged shard-6 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-6" bun run test:affected --shard=6/10
        ;;
      affected-7-8)
        run_logged shard-7 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-7" bun run test:affected --shard=7/10
        run_logged shard-8 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-8" bun run test:affected --shard=8/10
        ;;
      affected-9-10)
        run_logged shard-9 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-9" bun run test:affected --shard=9/10
        run_logged shard-10 env PI_TEST_REPORT_DIR="$report_root/affected-ubuntu-latest-10" bun run test:affected --shard=10/10
        ;;
      acceptance-core)
        run_logged session-channel env PI_FABRIC_REQUIRE_NATS=1 NATS_EXPECTED_SERVER_VERSION=2.14.7 bunx vitest run --retry=0 tests/nats-session-channel.test.ts
        run_logged package-install bun run smoke:package-install
        run_logged ci-workflows bunx vitest run tests/ci-workflows.test.ts tests/ci-test-counts.test.ts
        run_logged kernel-errors bunx vitest run tests/kernel-errors.test.ts
        ;;
      acceptance-runtime)
        run_logged verified-kernels bunx vitest run tests/verified-kernels.test.ts tests/verified-resources.test.ts tests/verified-providers.test.ts tests/verified-authority.test.ts tests/verified-lifecycle.test.ts tests/verified-storage.test.ts tests/verified-artifact.test.ts
        run_logged verified-dist bun run proof:dist
        run_logged launcher-regressions bunx vitest run tests/worker-e2e.test.ts tests/pi-binary.test.ts tests/script-runtime.test.ts tests/herdr-transport.test.ts tests/prewalk-handoff.test.ts tests/shell-middleware.test.ts
        run_logged provider-dead env FABRIC_8742_REAL_PI=1 bunx vitest run tests/main-provider-dead-real-pi.test.ts
        run_logged extension-hidden-tools env FABRIC_5492_REAL_PI=1 bunx vitest run tests/extension-hidden-tools-real-pi.test.ts
        run_logged sender-headers env FABRIC_6207_REAL_PI=1 bunx vitest run tests/sender-headers-real-pi.test.ts
        ;;
      runtime-bench)
        run_logged platform-smoke bun run test:smoke
        run_logged scope-e2e env FABRIC_SCOPE_E2E_REQUIRED=1 bunx vitest run --project scope-e2e
        run_advisory_logged mesh-lock-bench bun run bench:mesh-lock:check --out mesh-lock.json
        ;;
      *) echo "unknown lane: $lane" >&2; exit 2 ;;
    esac
    exit "$lane_status"
  ) &
  lane_pids+=("$!")
  lane_names_by_pid["$!"]="$lane"
}
for lane in "$@"; do
  start_lane "$lane"
done
while [ "${#lane_pids[@]}" -gt 0 ]; do
  reap_lane
done
exit "$failed"
