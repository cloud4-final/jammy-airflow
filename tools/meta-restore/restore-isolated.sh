#!/usr/bin/env bash
set -euo pipefail
umask 077

usage() {
    echo "Usage: PGSERVICE=restore $0 BUNDLE HOST PORT DB [16|17] --trusted-manifest PATH --transfer direct|s3 --log-dir PATH [--s3-verdict PATH]" >&2
    exit 2
}
[[ $# -ge 4 && "$3" =~ ^[0-9]{1,5}$ ]] || usage
bundle="$(cd -- "$1" && pwd)"
expected_host="$2"
expected_port="$3"
expected_db="$4"
shift 4
major=16
if [[ "${1:-}" == 16 || "${1:-}" == 17 ]]; then
    major="$1"
    shift
fi
trusted_manifest=
transfer=
s3_verdict=
log_dir=
while [[ $# -gt 0 ]]; do
    [[ $# -ge 2 && -n "$2" && "$2" != --* ]] || usage
    case "$1" in
        --trusted-manifest) [[ -z "$trusted_manifest" ]] || usage; trusted_manifest="$2" ;;
        --transfer) [[ -z "$transfer" ]] || usage; transfer="$2" ;;
        --s3-verdict) [[ -z "$s3_verdict" ]] || usage; s3_verdict="$2" ;;
        --log-dir) [[ -z "$log_dir" ]] || usage; log_dir="$2" ;;
        *) usage ;;
    esac
    shift 2
done
[[ -n "$trusted_manifest" && -n "$log_dir" ]] || usage
[[ ( "$transfer" == s3 && -n "$s3_verdict" ) || ( "$transfer" == direct && -z "$s3_verdict" ) ]] || usage
if [[ "$trusted_manifest" -ef "$bundle/dump-manifest.json" ]]; then
    echo "Use the independently retained source manifest." >&2
    exit 1
fi
: "${PGSERVICE:?Set the approved restore service name}"
tool_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/b1-meta-restore.XXXXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT
cp -- "$bundle/airflow-meta.dump" "$scratch/"
cp -- "$trusted_manifest" "$scratch/trusted-source.json"
verify_args=("$scratch" "$scratch/trusted-source.json")
if [[ "$transfer" == s3 ]]; then
    verify_args+=("$s3_verdict")
fi
bash "$tool_dir/verify-copy.sh" "${verify_args[@]}"
log_dir="$(cd -- "$log_dir" && pwd)"
private_run="$(mktemp -d "$log_dir/restore.XXXXXXXX")"
restore_log="$private_run/restore.log"

# Generate SQL offline so the identity check and the restore share one DB connection.
if ! pg_restore --no-owner --no-acl --file="$scratch/restore.sql" "$scratch/airflow-meta.dump" >"$restore_log" 2>&1; then
    echo "Restore archive could not generate SQL. Private log: $restore_log" >&2
    exit 1
fi
if ! psql -XqAt --single-transaction --set=ON_ERROR_STOP=1 \
    --set="expected_host=$expected_host" --set="expected_port=$expected_port" \
    --set="expected_database=$expected_db" --set="expected_major=$major" \
    --file="$tool_dir/guard-target.psql" --file="$scratch/restore.sql" >>"$restore_log" 2>&1; then
    if grep -qx B1_META_RESTORE_TARGET_APPROVED "$restore_log"; then
        echo "Restore SQL failed after target approval. Private log: $restore_log" >&2
    else
        echo "Restore target connection or guard failed. Private log: $restore_log" >&2
    fi
    exit 1
fi
python3 - "$scratch/trusted-source.json" "$private_run/restore-receipt.json" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

raw = Path(sys.argv[1]).read_bytes()
manifest = json.loads(raw)
with Path(sys.argv[2]).open("x", encoding="utf-8") as output:
    json.dump({
        "manifest_sha256": hashlib.sha256(raw).hexdigest(),
        "snapshot_id": manifest["snapshot_id"],
        "dump_sha256": manifest["sha256"],
    }, output)
    output.write("\n")
PY
echo "Isolated database restored."
echo "Restore receipt: $private_run/restore-receipt.json"
