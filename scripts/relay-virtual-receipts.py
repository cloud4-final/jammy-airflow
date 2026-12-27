"""Relay completed virtual receipts from an approved operations host to B1."""

import argparse
import json
from pathlib import Path
import shlex
import subprocess


MAX_EXPORT_BYTES = 4 * 1024 * 1024
REMOTE_SOURCE = "/home/daji/.local/share/jammy-virtual-settlement/read-only/scripts/export-completed-virtual-instructions.py"
RECEIVE = """
import json
import sys

from jammy_b1_settlement.inputs import required_env
from jammy_b1_settlement.virtual_closeout import MAX_DOCUMENT, KEY_PREFIX, canonical_bytes, document_key
from jammy_b1_settlement.virtual_metering import Archive, parse_time, validated_window

data = sys.stdin.buffer.read(4 * 1024 * 1024 + 1)
if len(data) > 4 * 1024 * 1024:
    raise ValueError("Virtual receipt export exceeds its size limit")
documents = json.loads(data)
if not isinstance(documents, dict):
    raise ValueError("Expected a map of virtual receipts")
archive = Archive(required_env("B1_VIRTUAL_RECEIPT_BUCKET"))
existing = set(archive.keys(KEY_PREFIX))
saved = 0
for key, document in documents.items():
    profile, receipt = document["profile"], document["receipt"]
    if document_key(profile, receipt) != key or document["schema_version"] != 1:
        raise ValueError("Virtual receipt key or schema differs")
    _, end, _, _ = validated_window(profile, receipt)
    if receipt["status"] != "completed" or parse_time(receipt["finished_at"]) < end:
        raise ValueError("Virtual receipt lacks verified completion")
    body = canonical_bytes(document)
    if len(body) > MAX_DOCUMENT:
        raise ValueError("Virtual receipt exceeds its size limit")
    if key not in existing:
        saved += archive.put_once(key, body)
print(f"virtual_receipts discovered={len(documents)} new={saved}")
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tailscale", type=Path, required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--ssh-config", type=Path, required=True)
    parser.add_argument("--b1-control", required=True)
    args = parser.parse_args()

    export = subprocess.run(
        [str(args.tailscale), "ssh", args.source, shlex.join(["/usr/bin/python3", REMOTE_SOURCE, "--stdout"])],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, timeout=60, check=True,
    ).stdout
    if len(export) > MAX_EXPORT_BYTES or not isinstance(json.loads(export), dict):
        raise ValueError("Invalid or oversized receipt export")

    base = 'k3s kubectl --kubeconfig="$HOME/airflow-test.kubeconfig" --request-timeout=60s -n airflow-test '
    command = base + shlex.join(["exec", "-i", "airflow-b1-scheduler-0", "-c", "scheduler",
                                 "--", "python", "-c", RECEIVE])
    subprocess.run(
        ["/usr/bin/ssh", "-F", str(args.ssh_config), "-T", args.b1_control, command],
        input=export, timeout=75, check=True,
    )


if __name__ == "__main__":
    main()
