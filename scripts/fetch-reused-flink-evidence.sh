#!/usr/bin/env bash
# Downloads what scripts/verify-reused-flink-evidence.sh reads of a main run's Flink evidence.
#
#   scripts/fetch-reused-flink-evidence.sh <owner/repository> <run id> <evidence dir>   (GH_TOKEN in the environment)
#
# The shard and control artifacts hold every journal and log of their runs, about 20 GB unpacked, more than a runner's disk is sure to
# have. The verifier reads only each one's report.json and summaries.json, so every archive is downloaded, those two files are taken
# out and the archive is deleted, four at a time. The engine and the evidence record are unpacked whole. A missing artifact fails here.
set -euo pipefail
[ $# -eq 3 ] || { echo "usage: $0 <owner/repository> <run id> <evidence dir>" >&2; exit 2; }
REPO="$1"; RUN="$2"
cd "$(dirname "$0")/.."
[ ! -e "$3" ] || { echo "fetch-reused-flink-evidence: $3 exists already" >&2; exit 1; }
mkdir -p "$3"; EV="$(cd "$3" && pwd)"
KEY=$(bash scripts/flink-input-key.sh)
LIST=$(gh api "repos/$REPO/actions/runs/$RUN/artifacts?per_page=100" --paginate --jq '.artifacts[] | select(.expired | not) | "\(.name) \(.id)"')

# <artifact name> <directory under the evidence dir> <member>...: the members of the archive, or all of it when none is named
fetch() {
  local name="$1" dir="$EV/$2" id zip="$EV/$1.zip"; shift 2
  id=$(awk -v n="$name" '$1 == n && $2 > m { m = $2 } END { print m }' <<< "$LIST")
  [ -n "$id" ] || { echo "run $RUN has no artifact $name" >&2; return 1; }
  gh api "repos/$REPO/actions/artifacts/$id/zip" > "$zip"
  mkdir -p "$dir"
  unzip -q -o "$zip" "$@" -d "$dir"
  rm -f "${zip:?}"
}
export -f fetch; export EV RUN REPO LIST

fetch "flink-evidence-$KEY" record
fetch flink-engine engine
python3 -I - <<'PY' | tr -d '\r' | xargs -P 4 -L 1 bash -c 'set -euo pipefail; fetch "$@"' fetch
import json
two = lambda s: f"{s}/report.json {s}/summaries.json"
for s in json.load(open("gate/flink-shards.json"))["shards"]:
    print(f"flink-shard-{s['name']} shards {two(s['name'])}")
for c in json.load(open("gate/flink-negative-controls.json"))["controls"]:
    for s in c["shards"]:
        print(f"flink-control--{c['name']}--{s} controls {two(c['name'] + '/' + s)}")
print("flink-theta-selftest theta restart-21/report.json")
PY
echo "evidence of run $RUN: $(find "$EV" -name report.json | wc -l) reports"
