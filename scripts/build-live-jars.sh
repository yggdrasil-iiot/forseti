#!/usr/bin/env bash
# Builds the upstream jars of the full loop from the commits a stack lock locks, and checks them against the lock:
#   scripts/build-live-jars.sh [--lock live/stack-lock.json] [--write-lock] <bifrost checkout> <muninn checkout> [<out dir>]
# Every jar the lock names is built, from the checkout of its repository (yggdrasil-iiot/bifrost or yggdrasil-iiot/muninn). Each
# checkout must be at its locked commit with a clean tree (the script refuses otherwise; it never switches branches). The build is
# reproducible: project.build.outputTimestamp is the commit's own time, so the same commit, JDK, Maven version (3.9.16), LF checkout and live/mvn-repro.args give the same jar bytes on every
# host, and the lock can pin the jar's SHA-256. Extra Maven arguments (e.g. -Dmaven.repo.local=...) come from MVN_ARGS.
#
# The pinned baseline is live/stack-lock.json (out dir build/live-jars); the latest candidate is live/stack-lock.candidate.json (out dir
# build/live-jars-candidate), which also locks Bifrost's gates jar, the CLI that signs the candidate's recipe definitions
# (scripts/prepare-signed-live-fixtures.sh). --write-lock builds each checkout's HEAD instead and rewrites the commit and sha256 of
# every jar in the given lock from that build: how a candidate lock is moved to newer upstream commits. Its images are not touched.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOCK="$ROOT/live/stack-lock.json"; WRITE_LOCK=0
while [ $# -gt 0 ]; do
  case "$1" in
    --lock) [ $# -ge 2 ] || { echo "build-live-jars: --lock needs a file" >&2; exit 2; }; LOCK="$(cd "$(dirname "$2")" && pwd)/$(basename "$2")"; shift 2;;
    --write-lock) WRITE_LOCK=1; shift;;
    *) break;;
  esac
done
[ $# -ge 2 ] || { echo "usage: $0 [--lock <stack lock>] [--write-lock] <bifrost checkout> <muninn checkout> [<out dir>]" >&2; exit 2; }
[ -f "$LOCK" ] || { echo "build-live-jars: no $LOCK" >&2; exit 2; }
BIFROST="$1"; MUNINN="$2"
DEFAULT_OUT="$ROOT/build/live-jars"
[ "$LOCK" = "$ROOT/live/stack-lock.json" ] || DEFAULT_OUT="$ROOT/build/live-jars-$(basename "$LOCK" .json | sed 's/^stack-lock\.//')"
OUT="${3:-$DEFAULT_OUT}"
ARGS="$ROOT/live/mvn-repro.args"
command -v cygpath > /dev/null && ARGS="$(cygpath -w "$ARGS")"
mkdir -p "$OUT"

field() {   # field <jar name> <field>: one string field of a locked jar
  sed -n '/"jars": {/,$p' "$LOCK" | sed -n "/\"$1\": {/,/}/p" | sed -n "s/^ *\"$2\": \"\(.*\)\",\{0,1\}$/\1/p"
}
jars() {    # the names of the locked jars, in lock order
  sed -n '/"jars": {/,$p' "$LOCK" | sed -n 's/^    "\([a-z0-9][a-z0-9._-]*\)": {$/\1/p'
}
checkout_of() {   # checkout_of <repository>
  case "$1" in
    yggdrasil-iiot/bifrost) echo "$BIFROST";; yggdrasil-iiot/muninn) echo "$MUNINN";;
    *) echo "build-live-jars: no checkout for $1" >&2; exit 1;;
  esac
}

build() {   # build <jar name> <checkout>
  local name="$1" dir="$2" commit module path head ts
  commit="$(field "$name" commit)"; module="$(field "$name" module)"; path="$(field "$name" path)"
  [ -n "$commit" ] && [ -n "$module" ] && [ -n "$path" ] || { echo "build-live-jars: $name is not in $LOCK" >&2; exit 1; }
  head="$(git -C "$dir" rev-parse HEAD)"
  if [ "$WRITE_LOCK" -eq 1 ]; then commit="$head"; fi
  [ "$head" = "$commit" ] || { echo "build-live-jars: $dir is at $head, the lock names $commit for $name" >&2; exit 1; }
  git -C "$dir" diff --quiet HEAD || { echo "build-live-jars: $dir has local changes" >&2; exit 1; }
  # A CRLF working copy of an LF file (core.autocrlf on Windows) changes text resources inside the jar.
  if git -C "$dir" ls-files --eol | grep -q '^i/lf .*w/crlf'; then
    echo "build-live-jars: $dir has CRLF working copies of LF files; check it out with: git -c core.autocrlf=false clone ..." >&2; exit 1
  fi
  ts="$(git -C "$dir" log -1 --format=%ct)"
  local pl=()
  [ "$module" = "." ] || pl=(-pl "$module" -am)
  # live/mvn-repro.args sets user.timezone=UTC (zip entry times) and an LF line.separator (pom.properties) for the Maven JVM.
  # shellcheck disable=SC2086
  (cd "$dir" && MAVEN_OPTS="@$ARGS" mvn -B -ntp -q ${MVN_ARGS:-} -Dproject.build.outputTimestamp="$ts" -DskipTests "${pl[@]}" clean package)
  cp "$dir/$path" "$OUT/$name.jar"
  local sha
  sha="$(sha256sum "$OUT/$name.jar" | cut -c1-64)"
  echo "$name $sha (from $commit)"
  if [ "$WRITE_LOCK" -eq 1 ]; then
    sed -i "/\"jars\": {/,\$ { /\"$name\": {/,/}/ { s/\"commit\": \"[0-9a-f]*\"/\"commit\": \"$commit\"/; s/\"sha256\": \"[0-9a-f]*\"/\"sha256\": \"$sha\"/ } }" "$LOCK"
  fi
}

mapfile -t JARS < <(jars)
[ "${#JARS[@]}" -gt 0 ] || { echo "build-live-jars: $LOCK locks no jar" >&2; exit 1; }
CHECK=()
for name in "${JARS[@]}"; do
  build "$name" "$(checkout_of "$(field "$name" repository)")"
  CHECK+=(--jar "$name=$OUT/$name.jar")
done
java -jar "$ROOT/loop/target/forseti-loop.jar" stack-check --lock "$LOCK" "${CHECK[@]}"
