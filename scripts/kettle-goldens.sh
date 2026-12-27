#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Runs the example transformations with a real Kettle (Pan) and stores what Kettle writes in examples/<name>/kettle/.
# The parity tests then compare ktra's output with these files instead of the hand-written ones in
# examples/<name>/expected.
#
# usage: scripts/kettle-goldens.sh /path/to/data-integration
# Needs a PDI install that runs (licensed or community) and the Java it needs.
#
# Only the examples that plain Kettle can run are used: table (needs a Databricks connection), stream (reads a
# watched folder) and kafka (needs a broker) are skipped.
set -euo pipefail

PDI_HOME="${1:?usage: $0 /path/to/data-integration}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
[ -x "$PDI_HOME/pan.sh" ] || { echo "No pan.sh in $PDI_HOME" >&2; exit 2; }

EXAMPLES=(orders join clean route concat formats lines select sequence lookup joinnull)
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
FAILED=0

for name in "${EXAMPLES[@]}"; do
  dir="$ROOT/examples/$name"
  out="$WORK/$name"
  mkdir -p "$out"
  echo "== $name"
  # Every transformation of the example, into one output folder.
  ok=1
  for ktr in "$dir"/*.ktr; do
    if ! "$PDI_HOME/pan.sh" -file="$ktr" -param:INPUT_DIR="$dir" -param:OUTPUT_DIR="$out" -level=Basic \
        > "$WORK/$name.log" 2>&1; then
      echo "   Pan failed on $(basename "$ktr"). Last lines of its log:"
      tail -20 "$WORK/$name.log" | sed 's/^/   /'
      ok=0
    fi
  done
  if [ "$ok" -eq 0 ]; then
    FAILED=1
    continue
  fi
  rm -rf "$dir/kettle"
  mkdir -p "$dir/kettle"
  # Kettle writes one file per output step, named as in the step (no extension in these examples).
  for f in "$out"/*; do
    [ -f "$f" ] || continue
    base="$(basename "$f")"
    cp "$f" "$dir/kettle/${base%.*}.txt"
    echo "   $base"
  done
done

if [ "$FAILED" -ne 0 ]; then
  echo "Some examples failed in Kettle. See above."
  exit 1
fi
echo "Done. Review: git diff examples/*/kettle   Then: mvn -B -pl ktra-parity,ktra-parity-flink -am test"
