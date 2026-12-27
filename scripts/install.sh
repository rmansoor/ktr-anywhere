#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Installs ktra into a PDI (Spoon) install, and into your shell.
#
#   scripts/install.sh --pdi /path/to/data-integration [options]
#
# What it does, in order (use --dry-run to see the list for your machine without changing anything):
#   1. checks Java 21, Maven, the PDI folder and that Spoon is closed
#   2. builds the Spoon plugin against the jars of that PDI (or uses --zip)
#   3. moves an existing ktra plugin to ~/.ktra/backups, then unpacks the new one into PDI/plugins
#   4. puts the command line tool at ~/.ktra/ktra.jar, with a launcher at ~/.ktra/bin/ktra
#   5. keeps your Databricks token in a file only you can read (never on a command line) and, if asked,
#      saves a run target that points at it
#   6. runs `ktra check` on an example to prove the tool works
#
# Nothing else in PDI is changed. Remove everything again with: scripts/install.sh --pdi DIR --uninstall
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
KTRA_DIR="$HOME/.ktra"

usage() {
  cat <<'EOF'
usage: scripts/install.sh --pdi DIR [options]

  --pdi DIR            The data-integration folder of your PDI (needs spoon.sh and lib/kettle-core-*.jar).
                       Or set PDI in the environment.
  --zip FILE           Install this ktra-spoon-plugin.zip instead of building one.
  --build-only         Build the plugin zip and stop. Changes nothing in PDI or in your home folder.
  --run-tests          Build with `mvn verify` (runs every test, including the one that starts PDI; it needs
                       your PDI license in your Kettle folder). Default is a build without tests.
  --java21 DIR         The Java 21 home to use. Default: JAVA_HOME if it is 21 or later, else the macOS
                       java_home, else `java` on the PATH.
  --token-file PATH    Where the Databricks token is kept. Default ~/.ktra/databricks-token.
  --prompt-token       Ask for the token (hidden) and write it to the token file with mode 600.
  --target NAME        Also save a run target with this name (appears in Spoon's Run dialog).
  --kind databricks|flink   Kind of that target. Default databricks.
  --host URL           Databricks workspace URL (for a databricks target).
  --warehouse ID       Databricks SQL warehouse ID (for a databricks target).
  --gateway URL        Flink SQL Gateway URL (for a flink target).
  --mode streaming     Flink target mode (default is batch).
  --replace            Replace the target if one with that name exists.
  --uninstall          Remove the plugin from PDI and the tool from ~/.ktra (backups are kept; the token file
                       and saved targets are left alone, the last lines tell you how to remove them).
  --dry-run            Show what would be done. Changes nothing.
  --yes                Do not ask before changing things.
  -h, --help           This text.
EOF
}

info() { printf '%s\n' "$*"; }
warn() { printf 'WARNING: %s\n' "$*" >&2; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

PDI="${PDI:-}"
ZIP=""
BUILD_ONLY=0
RUN_TESTS=0
JAVA21=""
TOKEN_FILE="$KTRA_DIR/databricks-token"
PROMPT_TOKEN=0
TARGET=""
KIND="databricks"
HOST=""
WAREHOUSE=""
GATEWAY=""
MODE=""
REPLACE=0
UNINSTALL=0
DRY=0
YES=0

need() { [ -n "${2:-}" ] || die "$1 needs a value (see --help)"; }
while [ $# -gt 0 ]; do
  case "$1" in
    --pdi) need "$1" "${2:-}"; PDI="$2"; shift 2 ;;
    --zip) need "$1" "${2:-}"; ZIP="$2"; shift 2 ;;
    --build-only) BUILD_ONLY=1; shift ;;
    --run-tests) RUN_TESTS=1; shift ;;
    --java21) need "$1" "${2:-}"; JAVA21="$2"; shift 2 ;;
    --token-file) need "$1" "${2:-}"; TOKEN_FILE="$2"; shift 2 ;;
    --prompt-token) PROMPT_TOKEN=1; shift ;;
    --target) need "$1" "${2:-}"; TARGET="$2"; shift 2 ;;
    --kind) need "$1" "${2:-}"; KIND="$2"; shift 2 ;;
    --host) need "$1" "${2:-}"; HOST="$2"; shift 2 ;;
    --warehouse) need "$1" "${2:-}"; WAREHOUSE="$2"; shift 2 ;;
    --gateway) need "$1" "${2:-}"; GATEWAY="$2"; shift 2 ;;
    --mode) need "$1" "${2:-}"; MODE="$2"; shift 2 ;;
    --replace) REPLACE=1; shift ;;
    --uninstall) UNINSTALL=1; shift ;;
    --dry-run) DRY=1; shift ;;
    --yes|-y) YES=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown option '$1' (see --help)" ;;
  esac
done

# Runs a command, or only shows it with --dry-run.
run() {
  if [ "$DRY" = 1 ]; then
    printf '  [dry run] '
    printf '%q ' "$@"
    printf '\n'
    return 0
  fi
  "$@"
}

[ -n "$PDI" ] || die "give the PDI folder: --pdi /path/to/data-integration"
PDI="$(cd "$PDI" 2>/dev/null && pwd)" || die "the PDI folder does not exist"
[ -f "$PDI/spoon.sh" ] || die "$PDI has no spoon.sh. It must be the data-integration folder"
core=("$PDI"/lib/kettle-core-*.jar)
[ -f "${core[0]}" ] && [ "${#core[@]}" -eq 1 ] || die "expected one lib/kettle-core-*.jar in $PDI/lib"
PDI_VERSION="$(basename "${core[0]}" .jar)"
PDI_VERSION="${PDI_VERSION#kettle-core-}"
case "$PDI_VERSION" in
  10.1.*) ;;
  *) warn "this PDI is $PDI_VERSION. ktra was written for and checked against PDI 10.1.0.0-1 only. The plugin may not compile or load, and Kettle behavior can differ" ;;
esac

spoon_running() { pgrep -f 'org.pentaho.di.ui.spoon.Spoon' >/dev/null 2>&1; }

java_major() { "$1" -version 2>&1 | sed -n '1s/.*version "\([0-9][0-9]*\).*/\1/p'; }

# Sets JAVA21_BIN and JAVA21_HOME.
find_java21() {
  local c cand
  cand=()
  if [ -n "$JAVA21" ]; then
    # An explicit choice is used or refused, never replaced by another Java.
    [ -x "$JAVA21/bin/java" ] || die "--java21 $JAVA21 has no bin/java"
    m="$(java_major "$JAVA21/bin/java")"
    [ -n "$m" ] && [ "$m" -ge 21 ] || die "--java21 $JAVA21 is Java ${m:-?}. Give a Java 21 or later home"
    JAVA21_BIN="$JAVA21/bin/java"
    JAVA21_HOME="$(cd "$JAVA21" && pwd)"
    return 0
  fi
  [ -n "${JAVA_HOME:-}" ] && cand+=("$JAVA_HOME/bin/java")
  if [ -x /usr/libexec/java_home ]; then
    c="$(/usr/libexec/java_home -v 21 2>/dev/null || true)"
    [ -n "$c" ] && cand+=("$c/bin/java")
  fi
  c="$(command -v java 2>/dev/null || true)"
  [ -n "$c" ] && cand+=("$c")
  for c in ${cand[@]+"${cand[@]}"}; do
    if [ -x "$c" ]; then
      m="$(java_major "$c")"
      if [ -n "$m" ] && [ "$m" -ge 21 ]; then
        JAVA21_BIN="$c"
        JAVA21_HOME="$(cd "$(dirname "$c")/.." && pwd)"
        return 0
      fi
    fi
  done
  die "no Java 21 or later found. Install one, or pass --java21 /path/to/jdk-21 (ktra needs Java 21; Spoon itself can stay on Java 17)"
}

file_mode() { stat -f '%Lp' "$1" 2>/dev/null || stat -c '%a' "$1"; }

# --- uninstall ---------------------------------------------------------------------------------------------
if [ "$UNINSTALL" = 1 ]; then
  spoon_running && die "Spoon is running. Close it first"
  stamp="$(date +%Y%m%d-%H%M%S)"
  info "Uninstall from $PDI"
  if [ -d "$PDI/plugins/ktra-spoon" ]; then
    if [ "$DRY" = 0 ] && [ "$YES" = 0 ]; then
      [ -t 0 ] || die "not a terminal: pass --yes"
      read -r -p "Remove $PDI/plugins/ktra-spoon and $KTRA_DIR/{ktra.jar,bin/ktra}? [y/N] " a
      case "$a" in y|Y|yes) ;; *) die "stopped, nothing changed" ;; esac
    fi
    run mkdir -p "$KTRA_DIR/backups"
    run mv "$PDI/plugins/ktra-spoon" "$KTRA_DIR/backups/ktra-spoon-$stamp"
  else
    info "  no ktra plugin in $PDI/plugins"
  fi
  run rm -f "$KTRA_DIR/ktra.jar" "$KTRA_DIR/bin/ktra"
  info ""
  info "Left alone: $TOKEN_FILE (delete it if you do not need it), the saved targets"
  info "  (ktra target list / ktra target remove NAME, file ~/.kettle/ktra-targets.json), and $KTRA_DIR/backups."
  exit 0
fi

# --- checks ------------------------------------------------------------------------------------------------
find_java21
if [ "$BUILD_ONLY" = 0 ] && [ "$DRY" = 0 ]; then
  spoon_running && die "Spoon is running. Close it first, then run this again"
fi
if [ -z "$ZIP" ]; then
  command -v mvn >/dev/null 2>&1 || die "Maven (mvn) is not on the PATH. Install Maven 3.9 or later, or pass --zip"
  [ -f "$ROOT/pom.xml" ] && [ -d "$ROOT/ktra-spoon" ] || die "this script must stay in the ktr-anywhere checkout (scripts/install.sh)"
else
  [ -f "$ZIP" ] || die "the zip $ZIP does not exist"
  ZIP="$(cd "$(dirname "$ZIP")" && pwd)/$(basename "$ZIP")"
fi
NEEDS_TOKEN=0
[ -n "$TARGET" ] && [ "$KIND" = "databricks" ] && NEEDS_TOKEN=1
[ "$PROMPT_TOKEN" = 1 ] && NEEDS_TOKEN=1
# Check this before anything is changed, so that a missing token does not leave a half-finished install.
if [ "$NEEDS_TOKEN" = 1 ] && [ "$PROMPT_TOKEN" = 0 ] && [ "$DRY" = 0 ] && [ ! -f "$TOKEN_FILE" ]; then
  die "the token file $TOKEN_FILE does not exist. Create it first: mkdir -p $(dirname "$TOKEN_FILE") && umask 077 && printf '%s' 'YOUR_TOKEN' > $TOKEN_FILE   or add --prompt-token. Nothing was changed"
fi
if [ -n "$TARGET" ]; then
  case "$KIND" in
    databricks) [ -n "$HOST" ] && [ -n "$WAREHOUSE" ] || die "a databricks target needs --host and --warehouse" ;;
    flink) [ -n "$GATEWAY" ] || die "a flink target needs --gateway" ;;
    *) die "--kind must be databricks or flink" ;;
  esac
fi

# Names of the PDI jars the plugin compiles against. They differ between PDI builds.
pick() { # glob -> basename of the one match
  local n=0 m="" f
  while IFS= read -r f; do n=$((n + 1)); m="$f"; done < <(compgen -G "$1" || true)
  [ "$n" -eq 1 ] || die "expected exactly one file matching $1 (found $n). Pass the build options by hand, see docs/try-it.md"
  basename "$m"
}

build_plugin() {
  local jackson jface commands equinox swt
  jackson="$(pick "$PDI/lib/jackson-databind-[0-9]*.jar")"
  jackson="${jackson#jackson-databind-}"; jackson="${jackson%.jar}"
  jface="$(pick "$PDI/lib/org.eclipse.jface-[0-9]*.jar")"
  commands="$(pick "$PDI/lib/org.eclipse.core.commands-[0-9]*.jar")"
  equinox="$(pick "$PDI/lib/org.eclipse.equinox.common-[0-9]*.jar")"
  for j in kettle-engine kettle-ui-swt commons-xul-core metastore pentaho-metastore-locator-api; do
    [ -f "$PDI/lib/$j-$PDI_VERSION.jar" ] || die "lib/$j-$PDI_VERSION.jar is missing in $PDI. This is not a full PDI install"
  done
  [ -f "$PDI/plugins/pdi-engine-configuration-plugin/pdi-engine-configuration-impl-$PDI_VERSION.jar" ] \
    || die "plugins/pdi-engine-configuration-plugin/pdi-engine-configuration-impl-$PDI_VERSION.jar is missing in $PDI"
  case "$(uname -s)-$(uname -m)" in
    Darwin-arm64) swt="$PDI/libswt/osx64_aarch/swt.jar" ;;
    Darwin-*) swt="$PDI/libswt/osx64/swt.jar" ;;
    Linux-x86_64) swt="$PDI/libswt/linux/x86_64/swt.jar" ;;
    *) swt="" ;;
  esac
  # Any platform's SWT jar is enough to compile.
  [ -f "$swt" ] || swt="$(find "$PDI/libswt" -name swt.jar 2>/dev/null | head -1)"
  [ -f "$swt" ] || die "no swt.jar under $PDI/libswt"
  local goal="package"
  local args=(-B -Pspoon "-Dpdi.home=$PDI" "-Dpdi.version=$PDI_VERSION" "-Dpdi.jackson.version=$jackson"
    "-Dpdi.jface.jar=$jface" "-Dpdi.commands.jar=$commands" "-Dpdi.equinox.jar=$equinox" "-Dswt.jar.path=$swt")
  if [ "$RUN_TESTS" = 1 ]; then goal="verify"; else args+=(-DskipTests); fi
  info "Building the plugin (a few minutes the first time)"
  ( cd "$ROOT" && run env "JAVA_HOME=$JAVA21_HOME" mvn "${args[@]}" -pl ktra-spoon -am "$goal" )
  BUILT_ZIP="$ROOT/ktra-spoon/target/ktra-spoon-plugin.zip"
  if [ "$DRY" = 0 ]; then
    [ -f "$BUILT_ZIP" ] || die "the build did not produce $BUILT_ZIP"
  fi
}

# --- build only ----------------------------------------------------------------------------------------------
if [ "$BUILD_ONLY" = 1 ]; then
  [ -z "$ZIP" ] || die "--build-only and --zip do not go together"
  build_plugin
  info "Built: $BUILT_ZIP"
  exit 0
fi

# --- plan ----------------------------------------------------------------------------------------------------
info "PDI:      $PDI ($PDI_VERSION)"
info "Java 21:  $JAVA21_HOME"
if [ -n "$ZIP" ]; then info "Plugin:   $ZIP"; else info "Plugin:   build from $ROOT"; fi
info "Tool:     $KTRA_DIR/ktra.jar, launcher $KTRA_DIR/bin/ktra"
[ "$NEEDS_TOKEN" = 1 ] && info "Token:    $TOKEN_FILE ($([ "$PROMPT_TOKEN" = 1 ] && echo "asked for now" || echo "must exist"))"
[ -n "$TARGET" ] && info "Target:   $TARGET ($KIND)"
[ "$DRY" = 1 ] && info "(dry run: nothing is changed)"
info ""
if [ "$DRY" = 0 ] && [ "$YES" = 0 ]; then
  [ -t 0 ] || die "not a terminal: pass --yes"
  read -r -p "Go ahead? [y/N] " a
  case "$a" in y|Y|yes) ;; *) die "stopped, nothing changed" ;; esac
fi

# --- 1. plugin ----------------------------------------------------------------------------------------------
if [ -z "$ZIP" ]; then
  build_plugin
  ZIP="$BUILT_ZIP"
fi
stamp="$(date +%Y%m%d-%H%M%S)"
info "Installing the plugin"
if [ -d "$PDI/plugins/ktra-spoon" ]; then
  run mkdir -p "$KTRA_DIR/backups"
  run mv "$PDI/plugins/ktra-spoon" "$KTRA_DIR/backups/ktra-spoon-$stamp"
  info "  the previous plugin is in $KTRA_DIR/backups/ktra-spoon-$stamp"
fi
run unzip -q -o "$ZIP" -d "$PDI/plugins"
if [ "$DRY" = 0 ]; then
  compgen -G "$PDI/plugins/ktra-spoon/ktra-spoon-*.jar" >/dev/null && [ -f "$PDI/plugins/ktra-spoon/cli/ktra.bin" ] \
    || die "the plugin did not unpack as expected into $PDI/plugins/ktra-spoon"
fi

# --- 2. command line tool -------------------------------------------------------------------------------------
info "Installing the command line tool"
run mkdir -p "$KTRA_DIR/bin"
run chmod 700 "$KTRA_DIR"
run cp "$PDI/plugins/ktra-spoon/cli/ktra.bin" "$KTRA_DIR/ktra.jar"
if [ "$DRY" = 1 ]; then
  info "  [dry run] write the launcher $KTRA_DIR/bin/ktra (java: $JAVA21_BIN)"
else
  {
    # -Duser.home keeps Java on the same home folder as the shell (~/.kettle/ktra-targets.json, file:~/... paths).
    printf '#!/usr/bin/env bash\n'
    printf 'if [ -n "${HOME:-}" ]; then exec %q -Duser.home="$HOME" -jar %q "$@"; fi\n' "$JAVA21_BIN" "$KTRA_DIR/ktra.jar"
    printf 'exec %q -jar %q "$@"\n' "$JAVA21_BIN" "$KTRA_DIR/ktra.jar"
  } > "$KTRA_DIR/bin/ktra"
  chmod 755 "$KTRA_DIR/bin/ktra"
fi
KTRA_BIN="$KTRA_DIR/bin/ktra"

# --- 3. token ----------------------------------------------------------------------------------------------
if [ "$PROMPT_TOKEN" = 1 ]; then
  info "Saving the token"
  if [ "$DRY" = 1 ]; then
    info "  [dry run] ask for the token (hidden) and write it to $TOKEN_FILE with mode 600"
  else
    [ -t 0 ] || die "--prompt-token needs a terminal. Create $TOKEN_FILE yourself (chmod 600) and drop the option"
    read -r -s -p "Databricks token (not shown): " tok
    printf '\n'
    [ -n "$tok" ] || die "empty token, nothing saved"
    mkdir -p "$(dirname "$TOKEN_FILE")"
    ( umask 077; printf '%s' "$tok" > "$TOKEN_FILE" )
    chmod 600 "$TOKEN_FILE"
    unset tok
  fi
elif [ "$NEEDS_TOKEN" = 1 ]; then
  if [ -f "$TOKEN_FILE" ]; then
    mode="$(file_mode "$TOKEN_FILE")"
    case "$mode" in
      600|400) ;;
      *) warn "$TOKEN_FILE can be read by others (mode $mode). Setting it to 600"; run chmod 600 "$TOKEN_FILE" ;;
    esac
  elif [ "$DRY" = 1 ]; then
    warn "$TOKEN_FILE does not exist yet. Before a real run, create it or add --prompt-token"
  else
    die "the token file $TOKEN_FILE does not exist. Create it with: mkdir -p $(dirname "$TOKEN_FILE") && umask 077 && printf '%s' 'YOUR_TOKEN' > $TOKEN_FILE, or run this again with --prompt-token. (Plugin and tool are installed already.)"
  fi
fi

# --- 4. target ---------------------------------------------------------------------------------------------
if [ -n "$TARGET" ]; then
  info "Saving the run target '$TARGET'"
  targs=(target add "$TARGET" --kind "$KIND")
  if [ "$KIND" = "databricks" ]; then
    targs+=(--host "$HOST" --warehouse "$WAREHOUSE" --token-ref "file:$TOKEN_FILE")
  else
    targs+=(--gateway "$GATEWAY")
    [ -n "$MODE" ] && targs+=(--mode "$MODE")
  fi
  [ "$REPLACE" = 1 ] && targs+=(--replace true)
  if [ "$DRY" = 1 ]; then
    run "$KTRA_BIN" "${targs[@]}"
  else
    "$KTRA_BIN" "${targs[@]}" || die "the target was not saved. If one named '$TARGET' exists, add --replace to overwrite it. (The plugin and the tool are installed.)"
  fi
fi

# --- 5. proof ----------------------------------------------------------------------------------------------
if [ "$DRY" = 0 ]; then
  info "Checking the tool"
  if [ -f "$ROOT/examples/orders/orders.ktr" ]; then
    res="$("$KTRA_BIN" check "$ROOT/examples/orders/orders.ktr" 2>&1 || true)"
    printf '%s\n' "$res" | grep -q '^OK:' || die "ktra check did not say OK:
$res"
    info "  $(printf '%s\n' "$res" | tail -1)"
  else
    "$KTRA_BIN" help >/dev/null 2>&1 || die "$KTRA_BIN does not run"
    info "  the tool runs"
  fi
fi

info ""
if [ "$DRY" = 1 ]; then
  info "Dry run finished. Nothing was changed. Run the same command without --dry-run to install."
  exit 0
fi
info "Done. Next:"
info "  1. Start Spoon ($PDI/spoon.sh). Tools > Databricks and Flink targets (ktra)... should be in the menu."
info "     If its dialog asks for a Java 21 folder, enter: $JAVA21_HOME"
[ -z "$TARGET" ] && info "  2. Add a target there (name, workspace URL, SQL warehouse ID, token location file:$TOKEN_FILE)."
info "  Then open a transformation, press Run and choose the target as the run configuration."
info "  Command line: $KTRA_BIN check FILE.ktr   (add $KTRA_DIR/bin to your PATH to type just: ktra)"
info "  Remove again: scripts/install.sh --pdi \"$PDI\" --uninstall"
