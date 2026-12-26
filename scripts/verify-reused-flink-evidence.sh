#!/usr/bin/env bash
# Re-verifies a main run's Flink evidence for a pull request whose Flink-input key (scripts/flink-input-key.sh) equals that run's.
#
#   scripts/verify-reused-flink-evidence.sh <evidence dir> <python>
#
# <evidence dir> holds what scripts/fetch-reused-flink-evidence.sh took from the producer run: record/flink-evidence.json, engine/ (the flink-engine artifact:
# cli/target/forseti.jar and engine-flink/target/engine/), shards/<shard>/ (the shard artifacts), controls/<control>/<shard>/ (the
# control artifacts) and theta/<shard>/ (the self-test's). The script starts no engine and no oracle. It passes only when:
#   - the producer's evidence record names this checkout's key, computed here;
#   - the aggregate over the producer's shard outputs, run here with the producer's launcher and engine, prints
#     `assertions run N / expected N` and exits 0;
#   - every shard, control and self-test report names the engine artifact that aggregate ran with, and every shard report exit 0;
#   - every (control, shard) run of gate/flink-negative-controls.json passes this checkout's scripts/check-control-report.py with its
#     recorded exit, and the self-test passes this checkout's scripts/check-theta-selftest.py;
#   - every control with an intended aggregate id passes its aggregate control run, run here over the producer's control outputs.
# It writes <evidence dir>/out/ and prints one claim line at the end.
set -euo pipefail
[ $# -eq 2 ] || { echo "usage: $0 <evidence dir> <python>" >&2; exit 2; }
EV="$1"; PY="$2"
cd "$(dirname "$0")/.."
fail() { echo "verify-reused-flink-evidence: $*" >&2; exit 1; }
OUT="$EV/out"
[ ! -e "$OUT" ] || fail "$OUT exists already"
JAR="$EV/engine/cli/target/forseti.jar"; ENGINE="$EV/engine/engine-flink/target/engine"
[ -f "$JAR" ] && [ -d "$ENGINE" ] || fail "no producer launcher and engine under $EV/engine"
KEY=$(bash scripts/flink-input-key.sh)
RECORDED=$("$PY" -I -c 'import json,sys;print(json.load(open(sys.argv[1],encoding="utf-8"))["inputKey"])' "$EV/record/flink-evidence.json" | tr -d '\r')
[ "$RECORDED" = "$KEY" ] || fail "the evidence record names key $RECORDED, this checkout's is $KEY"
mkdir -p "$OUT"
gate() { java "-Dforseti.engine.path=$ENGINE" -jar "$JAR" gate --engine flink "$@"; }

# 1. The aggregate over the producer's shard outputs.
N=$("$PY" -I -c 'import json;print(len(json.load(open("gate/flink-assertions.json"))["assertions"]))' | tr -d '\r')
set +e
gate --aggregate "$EV/shards" --out "$OUT/gate" | tee "$OUT/gate.log"
rc=${PIPESTATUS[0]}
set -e
[ "$rc" -eq 0 ] || fail "the aggregate exited $rc"
[ "$(tail -1 "$OUT/gate.log" | tr -d '\r')" = "assertions run $N / expected $N" ] || fail "the aggregate's last line is not 'assertions run $N / expected $N'"

# 2. One engine artifact, the one of the aggregate above, in every report.
"$PY" -I - "$EV" <<'PY'
import json, pathlib, sys
ev = pathlib.Path(sys.argv[1])
read = lambda p: json.load(open(p, encoding="utf-8"))
engine = read(ev / "out/gate/report.json").get("engineArtifactSha256")
shards = [s["name"] for s in read("gate/flink-shards.json")["shards"]]
runs = [(c["name"], s) for c in read("gate/flink-negative-controls.json")["controls"] for s in c["shards"]]
reports = [ev / "shards" / s / "report.json" for s in shards] + [ev / "controls" / c / s / "report.json" for c, s in runs] + [ev / "theta/restart-21/report.json"]
problems = [] if engine else ["the aggregate names no engine artifact"]
for r in reports:
    if not r.is_file():
        problems.append(f"missing {r.relative_to(ev)}")
    elif read(r).get("engineArtifactSha256") != engine:
        problems.append(f"{r.relative_to(ev)}: engine artifact {read(r).get('engineArtifactSha256')}, the aggregate's {engine}")
for s in shards:
    r = ev / "shards" / s / "report.json"
    if r.is_file() and (read(r).get("exit"), read(r).get("shard"), read(r).get("negativeControl")) != (0, s, None):
        problems.append(f"{r.relative_to(ev)}: exit {read(r).get('exit')}, shard {read(r).get('shard')}, control {read(r).get('negativeControl')}")
for p in problems:
    print(p)
print(f"identity: {len(reports)} reports, engine {engine}: " + ("ok" if not problems else f"{len(problems)} problems"))
sys.exit(1 if problems else 0)
PY

# 3. Every control run and the self-test, as their CI jobs check them, with the exit code each report recorded.
recorded_exit() { "$PY" -I -c 'import json,sys;print(json.load(open(sys.argv[1],encoding="utf-8"))["exit"])' "$1" | tr -d '\r'; }
RUNS=$("$PY" -I -c 'import json
for c in json.load(open("gate/flink-negative-controls.json"))["controls"]:
    for s in c["shards"]: print(c["name"], s)' | tr -d '\r')
while read -r c s; do
  r="$EV/controls/$c/$s/report.json"
  e=$(recorded_exit "$r")
  "$PY" -I scripts/check-control-report.py "$r" "$e" "$c" "$s"
done <<< "$RUNS"
r="$EV/theta/restart-21/report.json"
e=$(recorded_exit "$r")
"$PY" -I scripts/check-control-report.py "$r" "$e" non-transactional-output restart-21
"$PY" -I scripts/check-theta-selftest.py "$r" stage2-early@restart-21

# 4. The aggregate control runs, run here over the producer's control outputs.
AGGREGATES=$("$PY" -I -c 'import json
agg=set(json.load(open("gate/flink-shards.json"))["aggregate"])
print(" ".join(x["name"] for x in json.load(open("gate/flink-negative-controls.json"))["controls"] if agg & set(x["intended"])))' | tr -d '\r')
for c in $AGGREGATES; do
  set +e
  gate --aggregate "$EV/controls/$c" --negative-control "$c" --out "$OUT/control-aggregate/$c"
  rc=$?
  set -e
  "$PY" -I scripts/check-control-report.py "$OUT/control-aggregate/$c/report.json" "$rc" "$c" aggregate
done
echo "flink PASS, evidence reused: key $KEY, producer ${FORSETI_PRODUCER:-unknown}"
