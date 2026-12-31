#!/usr/bin/env bash
# The nightly live loop: runs scripts/run-full-loop-gate.sh with the given options, and once more when, and only when, the drive
# stopped because a scan may have been missed (loop/.../Driver.java, commitAll): the sim's scan came late, as on a stalled runner, and
# the drive cannot say when its write landed. Any other failure ends the job at once, a teardown that left something behind included,
# because the second run would share the machine with it. The second run writes to <out>-retry; the first
# run's directory stays, so the artifact shows both. Needs --out.
set -uo pipefail
GATE="${FORSETI_FULL_LOOP_GATE:-$(dirname "$0")/run-full-loop-gate.sh}"   # another gate only to test this script
args=("$@"); at=-1
for ((i = 0; i < ${#args[@]}; i++)); do [ "${args[$i]}" = --out ] && at=$((i + 1)); done
[ "$at" -ge 0 ] && [ -n "${args[$at]:-}" ] || { echo "run-full-loop-gate-once-more: --out is required" >&2; exit 2; }
out="${args[$at]}"
# What an earlier run left there would be read as this run's failure; the gate refuses such a directory itself.
if [ -n "$(ls -A "$out" 2>/dev/null)" ]; then bash "$GATE" "${args[@]}"; exit $?; fi
err="$(mktemp)"; trap 'rm -f "$err"' EXIT
bash "$GATE" "${args[@]}" 2> "$err"; rc=$?
cat "$err" >&2
[ "$rc" -ne 0 ] || exit 0
! grep -q '^run-full-loop-gate: teardown left ' "$err" || exit "$rc"
grep -q '"failedStep": "drive"' "$out/run.json" 2>/dev/null \
  && grep -Eq '^drive failed: .* ms after the last scan seen without it; a scan may have been missed$' "$out/logs/drive.log" 2>/dev/null || exit "$rc"
echo "::warning::the drive may have missed a scan ($(grep -E '^drive failed: ' "$out/logs/drive.log")); running the full loop once more"
[ -z "${GITHUB_STEP_SUMMARY:-}" ] || echo "The full loop ran twice: the drive may have missed a scan in the first run ($out)." >> "$GITHUB_STEP_SUMMARY"
args[$at]="$out-retry"
bash "$GATE" "${args[@]}"
