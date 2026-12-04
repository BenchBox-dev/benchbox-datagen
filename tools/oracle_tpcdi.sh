#!/usr/bin/env bash
# Runs the TPC-DI DIGen 1.1.0 oracle (Java 8) at one or more scale factors and writes
# SHA-256 + row-count goldens. Only digests and counts leave the run; DIGen output stays
# in the output directory and is never committed.
#
# DIGen has no worker option and starts PDGF with the CPU count it sees, so the worker
# count is pinned with -XX:ActiveProcessorCount (needs Java 8u191+) and confirmed from
# PDGF's own "Worker count" log line. Output has to be generated with the same worker
# count that produced the goldens; see tests/data/tpcdi_digen_sha256.json.
set -euo pipefail

usage() {
    cat >&2 <<'EOF'
usage: tools/oracle_tpcdi.sh --zip <TPC-DI_Tools_v1.1.0.zip> --out <dir> [--workers N]
                             [--java-home DIR] [--json FILE] [--heap SIZE] <scale factor>...

  --zip        the DIGen distribution (SHA-256 is checked)
  --out        output directory; DIGen data lands in <out>/sf<SF>-w<N>/ and is kept
  --workers    PDGF worker count (default 10, the reference)
  --java-home  Java 8 home (default: JAVA_HOME, then java on PATH)
  --json       merge goldens into this file (default: <out>/tpcdi_digen_sha256.json)
  --heap       PDGF heap (default 1g, DIGen's own default)
EOF
    exit 2
}

ZIP_SHA256=d9c10de5dafa781ddd4df72453f50af2f0c9c7ccfa0cbae99ed0be70a2ede22b
zip=
out=
workers=10
java_home=${JAVA_HOME:-}
json=
heap=1g
sfs=()
while [ "$#" -gt 0 ]; do
    case $1 in
        --zip) zip=${2:?}; shift 2 ;;
        --out) out=${2:?}; shift 2 ;;
        --workers) workers=${2:?}; shift 2 ;;
        --java-home) java_home=${2:?}; shift 2 ;;
        --json) json=${2:?}; shift 2 ;;
        --heap) heap=${2:?}; shift 2 ;;
        -h | --help) usage ;;
        -*) echo "unknown option $1" >&2; usage ;;
        *) sfs+=("$1"); shift ;;
    esac
done
[ -n "$zip" ] && [ -n "$out" ] && [ "${#sfs[@]}" -gt 0 ] || usage
case $workers in '' | *[!0-9]* | 0) echo "--workers must be a positive integer" >&2; exit 2 ;; esac

if [ -n "$java_home" ]; then java=$java_home/bin/java; else java=$(command -v java); fi
[ -x "$java" ] || { echo "no java found; pass --java-home" >&2; exit 2; }
version_line=$("$java" -version 2>&1 | head -1)
case $version_line in
    *'"1.8.'*) ;;
    *) echo "DIGen needs Java 8, found: $version_line" >&2; exit 2 ;;
esac

actual=$(python3 -c 'import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],"rb").read()).hexdigest())' "$zip")
[ "$actual" = "$ZIP_SHA256" ] || { echo "unexpected DIGen zip SHA-256 $actual" >&2; exit 2; }

mkdir -p "$out"
out=$(cd "$out" && pwd)
json=${json:-$out/tpcdi_digen_sha256.json}
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
holder=
cleanup() {
    [ -z "$holder" ] || kill "$holder" 2>/dev/null || true
    rm -rf "$tmp"
}
trap cleanup EXIT

for sf in "${sfs[@]}"; do
    case $sf in '' | *[!0-9]*) echo "scale factor must be a whole number >= 3, got $sf" >&2; exit 2 ;; esac
    run=$tmp/run-$sf
    mkdir -p "$run"
    unzip -q "$zip" -d "$run"
    [ -e "$run/Tools/pdgf" ] || ln -s PDGF "$run/Tools/pdgf"
    data=$out/sf$sf-w$workers
    rm -rf "$data"
    log=$out/sf$sf-w$workers.log
    # DIGen asks for the licence on stdin, then relays further stdin to PDGF; keep the pipe open.
    exec 3< <(printf '\nYES\n'; exec sleep 86400)
    holder=$!
    started=$(date +%s)
    (cd "$run/Tools" && "$java" -jar DIGen.jar -sf "$sf" -o "$data" \
        -jvm "-Xmx$heap -XX:ActiveProcessorCount=$workers") <&3 >"$log" 2>&1 || {
        tail -20 "$log" >&2
        echo "DIGen failed at SF $sf" >&2
        exit 1
    }
    kill "$holder" 2>/dev/null || true
    holder=
    exec 3<&-
    echo "SF $sf: DIGen finished in $(($(date +%s) - started))s" >&2
    # PDGF's own log carries the worker count line.
    pdgf_log=$run/Tools/PDGF/logs/pdgf.log
    if ! grep -h "Worker count" "$log" "$pdgf_log" 2>/dev/null | grep -q "Worker count.*\b$workers\b"; then
        tail -40 "$log" >&2
        [ ! -f "$pdgf_log" ] || tail -40 "$pdgf_log" >&2
        echo "PDGF did not report 'Worker count' $workers for SF $sf (see $log)" >&2
        exit 1
    fi
    grep -h "Worker count" "$log" "$pdgf_log" 2>/dev/null | head -1 >&2
    [ ! -f "$pdgf_log" ] || cp "$pdgf_log" "$out/sf$sf-w$workers.pdgf.log"
    python3 "$here/oracle_tpcdi_digest.py" --data "$data" --sf "$sf" --workers "$workers" --json "$json"
    rm -rf "$run"
done
echo "goldens: $json" >&2
