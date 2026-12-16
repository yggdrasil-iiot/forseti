#!/usr/bin/env bash
# Publishes the live loop's recipe definitions again, signed, for a candidate run against a Muninn that refuses unsigned input:
#
#   scripts/prepare-signed-live-fixtures.sh --gates-jar build/live-jars-candidate/bifrost-gates.jar --out build/signed-fixtures/<run>
#       [--source fixtures/live/definitions] [--principal recipe-publisher]
#
# What it does, in order:
#   1. reads every recipe/<ref>/<version>/ under the source (the committed, unsigned definitions) and checks that its manifest's
#      contentSha256 is the SHA-256 of its recipe-setpoints.yaml;
#   2. commits those exact bytes, at the manifest's sourcePath, into a temporary git repository (fixed author, committer and dates, so
#      the commit, the defRef, is the same on every run with the same bytes);
#   3. makes a throwaway Ed25519 key with Bifrost's CLI (identity keygen) in a temporary directory, registers only its public key in
#      <out>/definitions/identity/authorized-keys.jsonl and grants it publish on each recipe in identity/activation-policy.json;
#   4. publishes each recipe with Bifrost's CLI (provenance publish ... --by --by-key), which writes recipe-setpoints.yaml, manifest.json
#      and manifest.dsse.json, then checks the attestation with provenance verify-attestation;
#   5. checks that every published body is byte-identical to the source body (same contentSha256), and writes <out>/fixtures.json.
#
# <out>/definitions is a recipe publication registry only; the hierarchy registry (fixtures/live/registry, its keys and its policy) is
# not read or written here and stays a separate directory. The private key never leaves the temporary directory, which is removed on
# exit; the public key, the defRef, the publication times and the signatures are per-run evidence in <out>. Nothing is committed.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

GATES_JAR=""; OUT=""; SOURCE=fixtures/live/definitions; PRINCIPAL=recipe-publisher
usage() { sed -n '2,5p' "$0" >&2; exit 2; }
while [ $# -gt 0 ]; do
  [ $# -ge 2 ] || usage
  case "$1" in
    --gates-jar) GATES_JAR="$2";; --out) OUT="$2";; --source) SOURCE="$2";; --principal) PRINCIPAL="$2";;
    *) usage;;
  esac
  shift 2
done
[ -n "$GATES_JAR" ] && [ -n "$OUT" ] || usage
[ -f "$GATES_JAR" ] || { echo "prepare-signed-live-fixtures: no $GATES_JAR" >&2; exit 2; }
[ -d "$SOURCE/recipe" ] || { echo "prepare-signed-live-fixtures: no $SOURCE/recipe" >&2; exit 2; }
[[ "$PRINCIPAL" =~ ^[A-Za-z0-9_.-]{1,64}$ ]] || { echo "prepare-signed-live-fixtures: --principal is [A-Za-z0-9_.-]{1,64}" >&2; exit 2; }
if [ -e "$OUT" ] && [ -n "$(ls -A "$OUT" 2>/dev/null)" ]; then echo "prepare-signed-live-fixtures: $OUT exists and is not empty" >&2; exit 2; fi

# Paths handed to the JVM: mixed (C:/...) form under Git Bash on Windows, unchanged elsewhere.
native() { if command -v cygpath > /dev/null; then cygpath -m "$1"; else printf '%s\n' "$1"; fi; }
sha() { sha256sum "$1" | cut -c1-64; }
field() {   # field <manifest.json> <name>: one string field
  sed -n "s/^ *\"$2\" *: *\"\(.*\)\",\{0,1\}$/\1/p" "$1"
}

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
KEYS="$TMP/keys"; SRC="$TMP/source"
DEFS="$OUT/definitions"
mkdir -p "$KEYS" "$SRC" "$DEFS/identity"

# 1. The committed definitions.
RECIPES=()
for dir in "$SOURCE"/recipe/*/*/; do
  dir="${dir%/}"
  m="$dir/manifest.json"; body="$dir/recipe-setpoints.yaml"
  [ -f "$m" ] && [ -f "$body" ] || { echo "prepare-signed-live-fixtures: $dir has no manifest.json and recipe-setpoints.yaml" >&2; exit 1; }
  ref="$(field "$m" ref)"; version="$(field "$m" version)"; kind="$(field "$m" kind)"; path="$(field "$m" sourcePath)"; want="$(field "$m" contentSha256)"
  [ "$dir" = "$SOURCE/recipe/$ref/$version" ] || { echo "prepare-signed-live-fixtures: $m names $ref $version" >&2; exit 1; }
  [ -n "$kind" ] && [ -n "$path" ] || { echo "prepare-signed-live-fixtures: $m has no kind or sourcePath" >&2; exit 1; }
  [ "$(sha "$body")" = "$want" ] || { echo "prepare-signed-live-fixtures: $body is not the contentSha256 of $m" >&2; exit 1; }
  RECIPES+=("$ref"$'\t'"$version"$'\t'"$kind"$'\t'"$path"$'\t'"$want")
done
[ "${#RECIPES[@]}" -gt 0 ] || { echo "prepare-signed-live-fixtures: no recipe under $SOURCE" >&2; exit 1; }

# 2. The exact bytes, committed. No line-ending or filter conversion: the blob is the file.
git -c init.defaultBranch=main init -q "$SRC"
git -C "$SRC" config core.autocrlf false
git -C "$SRC" config core.safecrlf false
printf '* -text\n' > "$SRC/.gitattributes"
for r in "${RECIPES[@]}"; do
  IFS=$'\t' read -r ref version _ path _ <<< "$r"
  mkdir -p "$SRC/$(dirname "$path")"
  cp "$SOURCE/recipe/$ref/$version/recipe-setpoints.yaml" "$SRC/$path"
done
git -C "$SRC" add -A
GIT_AUTHOR_NAME=forseti-fixtures GIT_AUTHOR_EMAIL=fixtures@forseti.invalid GIT_AUTHOR_DATE='2026-01-01T00:00:00Z' \
GIT_COMMITTER_NAME=forseti-fixtures GIT_COMMITTER_EMAIL=fixtures@forseti.invalid GIT_COMMITTER_DATE='2026-01-01T00:00:00Z' \
  git -C "$SRC" -c commit.gpgsign=false commit -q -m "live loop recipe definitions"
DEF_REF="$(git -C "$SRC" rev-parse HEAD)"

# 3. A key for this run only, and a policy that grants it publish on these recipes and nothing else.
java -jar "$(native "$GATES_JAR")" identity keygen "$PRINCIPAL" --out "$(native "$KEYS")" > "$TMP/keygen.out" 2> "$TMP/keygen.err" \
  || { cat "$TMP/keygen.err" >&2; echo "prepare-signed-live-fixtures: identity keygen failed" >&2; exit 1; }
head -1 "$TMP/keygen.out" > "$DEFS/identity/authorized-keys.jsonl"
grep -q "\"principal\" *: *\"$PRINCIPAL\"" "$DEFS/identity/authorized-keys.jsonl" \
  || { echo "prepare-signed-live-fixtures: keygen did not print an authorized-keys line for $PRINCIPAL" >&2; exit 1; }
[ -f "$KEYS/$PRINCIPAL.key" ] || { echo "prepare-signed-live-fixtures: keygen wrote no $PRINCIPAL.key" >&2; exit 1; }
{
  printf '{\n  "version": "1",\n  "default": "deny",\n  "rules": [\n'
  n=0
  for r in "${RECIPES[@]}"; do
    IFS=$'\t' read -r ref _ kind _ _ <<< "$r"
    [ "$n" -eq 0 ] || printf ',\n'
    printf '    {"id": "publish-%s", "principal": "%s", "action": "publish", "target": "recipe-publication", "kind": "%s", "ref": "%s"}' \
      "$ref" "$PRINCIPAL" "$kind" "$ref"
    n=$((n + 1))
  done
  printf '\n  ]\n}\n'
} > "$DEFS/identity/activation-policy.json"

# 4. Publish, signed, and check each attestation with the publisher's own verifier.
for r in "${RECIPES[@]}"; do
  IFS=$'\t' read -r ref version kind path _ <<< "$r"
  java -jar "$(native "$GATES_JAR")" provenance publish "$(native "$DEFS")" "$(native "$SRC")" "$path" "$ref" "$version" --kind "$kind" \
    --by "$PRINCIPAL" --by-key "$(native "$KEYS/$PRINCIPAL.key")" > "$TMP/publish.out" 2> "$TMP/publish.err" \
    || { cat "$TMP/publish.out" "$TMP/publish.err" >&2; echo "prepare-signed-live-fixtures: provenance publish $ref $version failed" >&2; exit 1; }
  cat "$TMP/publish.out"
  [ -f "$DEFS/recipe/$ref/$version/manifest.dsse.json" ] || { echo "prepare-signed-live-fixtures: no manifest.dsse.json for $ref $version" >&2; exit 1; }
  java -jar "$(native "$GATES_JAR")" provenance verify-attestation "$(native "$DEFS")" "$ref" "$version" \
    || { echo "prepare-signed-live-fixtures: provenance verify-attestation $ref $version failed" >&2; exit 1; }
done

# 5. The bodies are the committed ones, byte for byte; only the manifest's defRef and publishedAt and the attestation are new.
{
  printf '{\n  "kind": "forseti-signed-live-fixtures",\n  "source": "%s",\n  "gatesJarSha256": "%s",\n  "publisher": "%s",\n' \
    "$SOURCE" "$(sha "$GATES_JAR")" "$PRINCIPAL"
  printf '  "authorizedKeysSha256": "%s",\n  "activationPolicySha256": "%s",\n  "defRef": "%s",\n  "recipes": [\n' \
    "$(sha "$DEFS/identity/authorized-keys.jsonl")" "$(sha "$DEFS/identity/activation-policy.json")" "$DEF_REF"
  n=0
  for r in "${RECIPES[@]}"; do
    IFS=$'\t' read -r ref version kind path want <<< "$r"
    d="$DEFS/recipe/$ref/$version"
    cmp -s "$SOURCE/recipe/$ref/$version/recipe-setpoints.yaml" "$d/recipe-setpoints.yaml" \
      || { echo "prepare-signed-live-fixtures: the published body of $ref $version differs from the source" >&2; exit 1; }
    [ "$(field "$d/manifest.json" contentSha256)" = "$want" ] || { echo "prepare-signed-live-fixtures: $ref $version: contentSha256 changed" >&2; exit 1; }
    [ "$(field "$d/manifest.json" defRef)" = "$DEF_REF" ] || { echo "prepare-signed-live-fixtures: $ref $version: defRef is not $DEF_REF" >&2; exit 1; }
    [ "$n" -eq 0 ] || printf ',\n'
    printf '    {"ref": "%s", "version": "%s", "kind": "%s", "sourcePath": "%s", "contentSha256": "%s", "manifestSha256": "%s", "attestationSha256": "%s"}' \
      "$ref" "$version" "$kind" "$path" "$want" "$(sha "$d/manifest.json")" "$(sha "$d/manifest.dsse.json")"
    n=$((n + 1))
  done
  printf '\n  ]\n}\n'
} > "$OUT/fixtures.json"
echo "signed definitions: $DEFS (${#RECIPES[@]} recipes, publisher $PRINCIPAL, defRef $DEF_REF)"
