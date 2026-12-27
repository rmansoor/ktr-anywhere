#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Writes the default value of every setting of every step type of a PDI install to
# ktra-compiler/src/main/resources/io/github/rmansoor/ktra/compiler/kettle-step-defaults.tsv.
# The compiler reads that file to report only the step settings that were changed from Kettle's default and that ktra
# does not read. Run it again for another PDI version and look at the diff.
#
# usage: scripts/kettle-step-defaults.sh /path/to/data-integration
# Needs Java 17 or later.
set -euo pipefail
PDI_HOME="$(cd "${1:?usage: $0 /path/to/data-integration}" && pwd)"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$ROOT/ktra-compiler/src/main/resources/io/github/rmansoor/ktra/compiler/kettle-step-defaults.tsv"
mkdir -p "$(dirname "$OUT")"
cd "$PDI_HOME"   # Kettle finds its step plugins in ./plugins
java --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED \
  -cp "$PDI_HOME/classes:$PDI_HOME/lib/*" "$ROOT/scripts/DumpKettleDefaults.java" "$OUT" 2>&1 \
  | grep -vE '^(SLF4J|WARNING)|log4j|InaccessibleObject' || true
