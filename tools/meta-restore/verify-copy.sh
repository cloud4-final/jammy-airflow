#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 || $# -gt 3 ]]; then
    echo "Usage: $0 BUNDLE_DIRECTORY TRUSTED_MANIFEST [S3_VERDICT]" >&2
    exit 2
fi
tool_dir="$(cd -- "$(dirname -- "$0")" && pwd)"
if [[ $# -eq 3 ]]; then
    exec python3 "$tool_dir/archive-manifest.py" --trusted-manifest "$2" --s3-verdict "$3" -- "$1"
fi
exec python3 "$tool_dir/archive-manifest.py" --trusted-manifest "$2" -- "$1"
