#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Adds Kettle's default values for the elements a step lacks, to the given .ktr files (default: all examples), so that
# Spoon and Pan can open and run them. It asks a real PDI install what a new step of each type looks like.
#
# usage: scripts/kettle-defaults.sh /path/to/data-integration [file.ktr ...]
# Needs Java 17 or later.
set -euo pipefail
PDI_HOME="$(cd "${1:?usage: $0 /path/to/data-integration [file.ktr ...]}" && pwd)"
shift
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
if [ "$#" -eq 0 ]; then set -- "$ROOT"/examples/*/*.ktr; fi
FILES=()
for f in "$@"; do FILES+=("$(cd "$(dirname "$f")" && pwd)/$(basename "$f")"); done
cd "$PDI_HOME"   # Kettle finds its step plugins in ./plugins
java --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
  -cp "$PDI_HOME/classes:$PDI_HOME/lib/*" "$ROOT/scripts/FillKettleDefaults.java" "${FILES[@]}" 2>&1 \
  | grep -vE '^(SLF4J|WARNING)|log4j' || true
