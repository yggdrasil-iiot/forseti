#!/usr/bin/env bash
# Muninn's own verification of the live loop's definitions and hierarchy, offline: no broker, no sim, no Docker.
#
#   scripts/check-signed-live-fixtures.sh --muninn-jar build/live-jars-candidate/muninn.jar --definitions build/signed-fixtures/<run>/definitions
#       --out build/signed-fixtures/<run>/check [--registry fixtures/live/registry] [--unsigned fixtures/live/definitions]
#       [--deployment fixtures/live/deployment.json] [--loop loop/target/forseti-loop.jar]
#       [--mqtt tcp://127.0.0.1:1] [--opcua opc.tcp://127.0.0.1:1]
#
# Muninn's feed checks the recipe (manifest hash, then the publisher attestation and the policy grant) and then the hierarchy (approval
# and head attestations, the instance's device) before it opens any connection, and exits 1 on a refusal. Every case here runs
# feed against an MQTT and an OPC UA endpoint where nothing listens (the script refuses to start if something answers there), so:
#   - a refusal is exit 1 with "[MUNINN] refuse: <reason>" and no connection attempt: no birth and no data from that definition;
#   - an accepted input prints what it verified and then fails at the connection (exit 2, "[MUNINN] error: ...").
# Cases:
#   unsigned  the committed unsigned definitions: each recipe is refused as an unsigned publication (an expected refusal is a pass);
#   signed    the signed definitions on every stream head of the registry and every device its deployment routes: each recipe attested
#             by its publisher, each stream's approval and head attested, each device's instance located (no refusal);
#   refused   a tampered body, a tampered body with a re-hashed manifest, a missing attestation, a revoked grant and an unregistered
#             key: refused for that reason, and the untouched recipe beside it still verifies.
# Each case is one line of <out>/results.jsonl; <out>/summary.json has the counts. Exit 0 when every case passed, 1 otherwise.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

MUNINN_JAR=""; DEFINITIONS=""; OUT=""; REGISTRY=fixtures/live/registry; UNSIGNED=fixtures/live/definitions
DEPLOYMENT=fixtures/live/deployment.json; LOOP=loop/target/forseti-loop.jar; MQTT=tcp://127.0.0.1:1; OPCUA=opc.tcp://127.0.0.1:1
usage() { sed -n '2,7p' "$0" >&2; exit 2; }
while [ $# -gt 0 ]; do
  [ $# -ge 2 ] || usage
  case "$1" in
    --muninn-jar) MUNINN_JAR="$2";; --definitions) DEFINITIONS="$2";; --out) OUT="$2";; --registry) REGISTRY="$2";;
    --unsigned) UNSIGNED="$2";; --deployment) DEPLOYMENT="$2";; --loop) LOOP="$2";; --mqtt) MQTT="$2";; --opcua) OPCUA="$2";;
    *) usage;;
  esac
  shift 2
done
[ -n "$MUNINN_JAR" ] && [ -n "$DEFINITIONS" ] && [ -n "$OUT" ] || usage
for f in "$MUNINN_JAR" "$LOOP" "$DEPLOYMENT"; do [ -f "$f" ] || { echo "check-signed-live-fixtures: no $f" >&2; exit 2; }; done
for d in "$DEFINITIONS/recipe" "$DEFINITIONS/identity" "$UNSIGNED/recipe" "$REGISTRY/mappings/heads"; do
  [ -d "$d" ] || { echo "check-signed-live-fixtures: no $d" >&2; exit 2; }
done
[ "$(cd "$DEFINITIONS" && pwd)" != "$(cd "$REGISTRY" && pwd)" ] || { echo "check-signed-live-fixtures: the recipe and hierarchy registries must be separate directories" >&2; exit 2; }
if [ -e "$OUT" ] && [ -n "$(ls -A "$OUT" 2>/dev/null)" ]; then echo "check-signed-live-fixtures: $OUT exists and is not empty" >&2; exit 2; fi
mkdir -p "$OUT/logs" "$OUT/cases"

# Nothing may answer at the endpoints: an accepted input must stop at its first connection attempt.
for url in "$MQTT" "$OPCUA"; do
  hp="${url#*://}"; host="${hp%%:*}"; port="${hp##*:}"; port="${port%%/*}"
  if (exec 3<> "/dev/tcp/$host/$port") 2> /dev/null; then
    echo "check-signed-live-fixtures: something listens at $url; give an endpoint where nothing does" >&2; exit 2
  fi
done

native() { if command -v cygpath > /dev/null; then cygpath -m "$1"; else printf '%s\n' "$1"; fi; }
json_str() { printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g' | tr -d '\r' | tr '\n' ' '; }
RESULTS="$OUT/results.jsonl"; : > "$RESULTS"
PASSED=0; FAILED=0; N=0

# feed <log> <definitions> <ref> <version> <edge> <ns> <node> [<stream> <instance>]: one Muninn feed; the exit code is echoed.
feed() {
  local log="$1" defs="$2" ref="$3" version="$4" edge="$5" ns="$6" node="$7" h=()
  [ $# -lt 9 ] || h=(--hierarchy "$(native "$REGISTRY/mappings")" "$8" "$9")
  set +e
  java -jar "$(native "$MUNINN_JAR")" feed "$(native "$defs")" "$ref" "$version" "$OPCUA" "$ns" "$node" "$MQTT" line2 "$edge" "${h[@]}" > "$log" 2>&1
  local code=$?
  set -e
  echo "$code"
}

# record <id> <case> <expect> <passed:0|1> <exit> <detail> <log>
record() {
  N=$((N + 1))
  local outcome=passed
  if [ "$4" -eq 1 ]; then PASSED=$((PASSED + 1)); else FAILED=$((FAILED + 1)); outcome=failed; fi
  printf '{"id": "%s", "case": "%s", "expect": "%s", "outcome": "%s", "exit": %s, "detail": "%s", "log": "%s"}\n' \
    "$1" "$(json_str "$2")" "$3" "$outcome" "$5" "$(json_str "$6")" "$7" >> "$RESULTS"
  echo "$outcome  $1  $2"
}

# refused <id> <case> <log> <exit> <reason pattern>: exit 1, the reason named, and no connection attempted.
refused() {
  local ok=0 line
  line="$(grep -m1 '^\[MUNINN\] refuse: ' "$3" || true)"
  if [ "$4" -eq 1 ] && printf '%s' "$line" | grep -qF -- "$5" && ! grep -q '^\[MUNINN\] error: \|session up\|birthed' "$3"; then ok=1; fi
  record "$1" "$2" refuse "$ok" "$4" "${line:-no refusal logged}" "$3"
}

# accepted <id> <case> <log> <exit> <pattern...>: every pattern verified, then stopped at the connection (exit 2, no refusal).
accepted() {
  local id="$1" what="$2" log="$3" code="$4" ok=1 p; shift 4
  [ "$code" -eq 2 ] || ok=0
  grep -q '^\[MUNINN\] refuse: ' "$log" && ok=0
  grep -q '^\[MUNINN\] error: ' "$log" || ok=0
  for p in "$@"; do grep -qF -- "$p" "$log" || ok=0; done
  record "$id" "$what" verified "$ok" "$code" "$(grep '^\[MUNINN\]' "$log" | grep -v '^\[MUNINN\] error: ' | tr '\n' ' ')" "$log"
}

ref_version() { local d="${1%/}"; printf '%s\t%s\n' "$(basename "$(dirname "$d")")" "$(basename "$d")"; }
RECIPES=()
for d in "$DEFINITIONS"/recipe/*/*/; do RECIPES+=("$(ref_version "$d")"); done
PUBLISHERS="$(sed -n 's/.*"principal" *: *"\([^"]*\)".*/\1/p' "$DEFINITIONS/identity/authorized-keys.jsonl" | sort -u)"
[ "$(printf '%s\n' "$PUBLISHERS" | grep -c .)" -eq 1 ] || { echo "check-signed-live-fixtures: expected one registered publisher in $DEFINITIONS/identity" >&2; exit 2; }

# The streams and the devices their deployments route: one edge line per device (forseti-loop deployment).
STREAMS=()
for h in "$REGISTRY"/mappings/heads/*.json; do STREAMS+=("$(basename "$h" .json)"); done
placement() { case "$1" in *-shared|*-shared-*) echo shared;; *) echo dedicated;; esac; }
declare -A EDGES_OF=()
for s in "${STREAMS[@]}"; do
  java -jar "$LOOP" deployment --registry "$REGISTRY" --definitions "$DEFINITIONS" --deployment "$DEPLOYMENT" --stream "$s" \
    --routing "fixtures/live/routing/$(placement "$s").json" --pins-out "$OUT/logs/pins-$s.json" > "$OUT/logs/deployment-$s.tsv" 2> "$OUT/logs/deployment-$s.log" \
    || { cat "$OUT/logs/deployment-$s.log" >&2; echo "check-signed-live-fixtures: forseti-loop deployment for $s failed" >&2; exit 1; }
  EDGES_OF[$s]="$(awk -F'\t' '$1 == "edge"' "$OUT/logs/deployment-$s.tsv")"
done
FIRST_STREAM="${STREAMS[0]}"
first_edge_of() {   # first_edge_of <ref>: an edge line of the first stream whose device runs <ref>
  printf '%s\n' "${EDGES_OF[$FIRST_STREAM]}" | awk -F'\t' -v r="$1" '$4 == r' | head -1
}

echo "== unsigned: the committed unsigned definitions under the latest Muninn"
for r in "${RECIPES[@]}"; do
  IFS=$'\t' read -r ref version <<< "$r"
  IFS=$'\t' read -r _ edge _ _ _ ns node instance <<< "$(first_edge_of "$ref")"
  log="$OUT/logs/unsigned-$ref.log"
  code="$(feed "$log" "$UNSIGNED" "$ref" "$version" "$edge" "$ns" "$node" "$FIRST_STREAM" "$instance")"
  refused unsigned "unsigned $ref@$version" "$log" "$code" "$ref@$version is an unsigned publication"
done

echo "== signed: the signed definitions on every stream and device"
declare -A PUB_OK=() HEAD_OK=()
DEV_OK=0; DEV_ALL=0
for s in "${STREAMS[@]}"; do
  stream_failed="$FAILED"
  while IFS=$'\t' read -r _ edge device ref version ns node instance; do
    [ -n "$edge" ] || continue
    DEV_ALL=$((DEV_ALL + 1))
    log="$OUT/logs/signed-$s-$edge.log"
    code="$(feed "$log" "$DEFINITIONS" "$ref" "$version" "$edge" "$ns" "$node" "$s" "$instance")"
    before="$FAILED"
    accepted signed "$s $device ($ref@$version, instance $instance)" "$log" "$code" \
      "[MUNINN] $ref@$version attested by $PUBLISHERS" "[MUNINN] hierarchy $s: approval " " attested; head version " " attested by "
    if [ "$FAILED" -eq "$before" ]; then
      DEV_OK=$((DEV_OK + 1)); PUB_OK[$ref@$version]=1
    fi
  done <<< "${EDGES_OF[$s]}"
  # A stream's approval and head count as verified when every device routed on it passed.
  [ -z "${EDGES_OF[$s]}" ] || [ "$FAILED" -ne "$stream_failed" ] || HEAD_OK[$s]=1
done

echo "== refused: refusals for the named reason"
# case <name> <recipe dir edit...>: a fresh copy of the signed definitions, edited, then fed for the first recipe and the second.
TARGET_REF="$(printf '%s\n' "${RECIPES[0]}" | cut -f1)"; TARGET_VERSION="$(printf '%s\n' "${RECIPES[0]}" | cut -f2)"
OTHER=""; [ "${#RECIPES[@]}" -lt 2 ] || OTHER="${RECIPES[1]}"
copy() { rm -rf "$OUT/cases/$1"; mkdir -p "$OUT/cases/$1"; cp -R "$DEFINITIONS/." "$OUT/cases/$1/"; echo "$OUT/cases/$1"; }
run_case() {   # run_case <name> <defs dir> <reason>
  local name="$1" defs="$2" reason="$3" edge ns node instance log code
  IFS=$'\t' read -r _ edge _ _ _ ns node instance <<< "$(first_edge_of "$TARGET_REF")"
  log="$OUT/logs/refused-$name.log"
  code="$(feed "$log" "$defs" "$TARGET_REF" "$TARGET_VERSION" "$edge" "$ns" "$node" "$FIRST_STREAM" "$instance")"
  refused refused "$name: $TARGET_REF@$TARGET_VERSION" "$log" "$code" "$reason"
  [ -n "$OTHER" ] || return 0
  local oref over
  IFS=$'\t' read -r oref over <<< "$OTHER"
  IFS=$'\t' read -r _ edge _ _ _ ns node instance <<< "$(first_edge_of "$oref")"
  log="$OUT/logs/refused-$name-untouched-$oref.log"
  code="$(feed "$log" "$defs" "$oref" "$over" "$edge" "$ns" "$node" "$FIRST_STREAM" "$instance")"
  if [ "$name" = unregistered-key ]; then
    refused refused "$name: $oref@$over (the same key)" "$log" "$code" "has no registered key"
  else
    accepted refused "$name: the untouched $oref@$over still verifies" "$log" "$code" "[MUNINN] $oref@$over attested by $PUBLISHERS"
  fi
}
body() { echo "$1/recipe/$TARGET_REF/$TARGET_VERSION/recipe-setpoints.yaml"; }
manifest() { echo "$1/recipe/$TARGET_REF/$TARGET_VERSION/manifest.json"; }

d="$(copy tampered-body)"
sed -i 's/"Running"/"Runnin9"/' "$(body "$d")"
cmp -s "$(body "$d")" "$(body "$DEFINITIONS")" && { echo "check-signed-live-fixtures: the tamper did not change $(body "$d")" >&2; exit 1; }
run_case tampered-body "$d" "provenance mismatch"

d="$(copy tampered-body-rehashed)"
sed -i 's/"Running"/"Runnin9"/' "$(body "$d")"
new="$(sha256sum "$(body "$d")" | cut -c1-64)"
sed -i "s/\"contentSha256\" *: *\"[0-9a-f]*\"/\"contentSha256\" : \"$new\"/" "$(manifest "$d")"
run_case tampered-body-rehashed "$d" "signed subject does not match"

d="$(copy signature-missing)"
rm "$d/recipe/$TARGET_REF/$TARGET_VERSION/manifest.dsse.json"
run_case signature-missing "$d" "is an unsigned publication"

d="$(copy grant-revoked)"
grep -v "\"ref\": \"$TARGET_REF\"" "$DEFINITIONS/identity/activation-policy.json" | sed -z 's/,\n  \]/\n  ]/' > "$d/identity/activation-policy.json"
grep -q "\"ref\": \"$TARGET_REF\"" "$d/identity/activation-policy.json" && { echo "check-signed-live-fixtures: the grant was not removed" >&2; exit 1; }
run_case grant-revoked "$d" "policy does not grant"

d="$(copy unregistered-key)"
: > "$d/identity/authorized-keys.jsonl"
run_case unregistered-key "$d" "has no registered key"

{
  printf '{\n  "kind": "forseti-signed-live-fixtures-check",\n  "muninnJarSha256": "%s",\n  "definitions": "%s",\n  "registry": "%s",\n' \
    "$(sha256sum "$MUNINN_JAR" | cut -c1-64)" "$DEFINITIONS" "$REGISTRY"
  printf '  "publishersVerified": "%s/%s",\n  "streamsVerified": "%s/%s",\n  "devicesResolved": "%s/%s",\n' \
    "${#PUB_OK[@]}" "${#RECIPES[@]}" "${#HEAD_OK[@]}" "${#STREAMS[@]}" "$DEV_OK" "$DEV_ALL"
  printf '  "cases": %s,\n  "passed": %s,\n  "failed": %s\n}\n' "$N" "$PASSED" "$FAILED"
} > "$OUT/summary.json"
cat "$OUT/summary.json"
[ "$FAILED" -eq 0 ] && [ "${#PUB_OK[@]}" -eq "${#RECIPES[@]}" ] && [ "${#HEAD_OK[@]}" -eq "${#STREAMS[@]}" ] && [ "$DEV_OK" -eq "$DEV_ALL" ]
