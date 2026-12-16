#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# -lt 4 || $# -gt 5 || ! "$3" =~ ^[0-9]{1,5}$ || ( "${5:-16}" != 16 && "${5:-16}" != 17 ) ]]; then
    echo "Usage: PGSERVICE=restore $0 BUNDLE_DIRECTORY EXPECTED_HOST EXPECTED_PORT EXPECTED_DB [16|17]" >&2
    exit 2
fi
: "${PGSERVICE:?Set the approved restore service name}"
tool_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
bundle="$(cd -- "$1" && pwd)"
scratch="$(mktemp -d "${TMPDIR:-/tmp}/b1-meta-restore.XXXXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT
cp -- "$bundle/airflow-meta.dump" "$bundle/dump-manifest.json" "$scratch/"
bash "$tool_dir/verify-copy.sh" "$scratch"

# Generate SQL offline so the identity check and the restore share one DB connection.
pg_restore --no-owner --no-acl --file="$scratch/restore.sql" "$scratch/airflow-meta.dump"
if ! psql -XqAt --single-transaction --set=ON_ERROR_STOP=1 \
    --set="expected_host=$2" --set="expected_port=$3" \
    --set="expected_database=$4" --set="expected_major=${5:-16}" \
    --file="$tool_dir/guard-target.psql" --file="$scratch/restore.sql" > /dev/null 2>&1; then
    echo "Restore did not report success. Check the approved target and inspect it before retrying." >&2
    exit 1
fi
echo "Isolated database restored."
