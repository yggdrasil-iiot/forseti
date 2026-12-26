#!/usr/bin/env bash
# The Flink-input key of the checked-out commit: one SHA-256 over the mode, blob id and path of every tracked file except the ones
# below, which cannot change a run of the Flink replay gate. It is a list of exclusions on purpose: a path nobody thought of changes
# the key, so the gate runs. A pull request whose key equals that of a successful push run on main reuses that run's Flink evidence
# (scripts/verify-reused-flink-evidence.sh).
#
# Excluded: the documents; the bridge and the loop, which no Flink run starts and nothing in the launcher or the engine depends on; the
# Java tests; the scripts, because the two that judge a Flink report are run again on the reused reports; and every workflow but ci.yml.
# It refuses a working tree whose tracked files differ from the commit, since the key then names bytes that are not the ones on disk.
set -euo pipefail
cd "$(dirname "$0")/.."
git diff --quiet HEAD -- || { echo "flink-input-key: tracked files differ from HEAD" >&2; exit 1; }
files=$(git -c core.quotePath=true ls-tree -r --full-tree HEAD)
printf '%s\n' "$files" | awk -F'\t' '
  $2 == ".github/workflows/ci.yml" { print; next }
  $2 ~ /^(README\.md|LICENSE)$/ { next }
  $2 ~ /^(docs|bridge|loop|scripts|\.github)\// { next }
  $2 ~ /^(core|cli|engine-flink|replay-kafka)\/src\/test\// { next }
  { print }' | sha256sum | cut -c1-64
