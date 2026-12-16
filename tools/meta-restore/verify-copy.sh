#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 ]]; then
    echo "Usage: $0 BUNDLE_DIRECTORY" >&2
    exit 2
fi
tool_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
exec python3 "$tool_dir/archive-manifest.py" -- "$1"
