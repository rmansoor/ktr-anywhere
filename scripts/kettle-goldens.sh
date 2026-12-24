#!/usr/bin/env bash
# Runs every example transformation with a real Kettle (Pan) and stores its output in examples/<name>/kettle/.
# The parity test uses these files, when they exist, instead of the hand-written ones in examples/<name>/expected.
#
# usage: scripts/kettle-goldens.sh /path/to/data-integration
# Needs a PDI install that can run (licensed or community) and the Java version it requires.
set -euo pipefail

PDI_HOME="${1:?usage: $0 /path/to/data-integration}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
[ -x "$PDI_HOME/pan.sh" ] || { echo "No pan.sh in $PDI_HOME" >&2; exit 2; }

WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

for ktr in "$ROOT"/examples/*/*.ktr; do
  dir="$(dirname "$ktr")"
  name="$(basename "$dir")"
  out="$WORK/$name"
  mkdir -p "$out"
  echo "== $name"
  "$PDI_HOME/pan.sh" -file="$ktr" -param:INPUT_DIR="$dir" -param:OUTPUT_DIR="$out" -level=Basic
  rm -rf "$dir/kettle"
  mkdir -p "$dir/kettle"
  cp "$out"/*.txt "$dir/kettle/"
  ls "$dir/kettle"
done
echo "Done. Review the diff in examples/*/kettle, then run: mvn -pl ktra-parity -am test"
