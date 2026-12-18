#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# -ne 3 || ! "$1" =~ ^[0-9A-Fa-f]+-[0-9A-Fa-f]+-[0-9]+$ ]]; then
    echo "Usage: PGSERVICE=source $0 SNAPSHOT_ID NEW_DIRECTORY SOURCE_EVIDENCE" >&2
    exit 2
fi
: "${PGSERVICE:?Set the approved source service name}"
tool_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
dump_version="$(pg_dump --version)"

mkdir -m 700 -- "$2"
bundle="$(cd -- "$2" && pwd)"
incomplete="$bundle/.airflow-meta.dump.partial"
trap 'rm -f -- "$incomplete"' EXIT
pg_dump --snapshot="$1" --format=custom --file="$incomplete"
pg_restore --list "$incomplete" >/dev/null
mv -- "$incomplete" "$bundle/airflow-meta.dump"
if ! python3 "$tool_dir/archive-manifest.py" "$bundle" --create "$dump_version" \
    --snapshot-id "$1" --source-evidence "$3"; then
    rm -f -- "$bundle/airflow-meta.dump"
    exit 1
fi
echo "Archive and manifest created."
