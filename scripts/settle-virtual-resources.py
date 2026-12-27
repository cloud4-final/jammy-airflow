"""Read a virtual settlement bundle from stdin and emit an operating report."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from jammy_b1_settlement.virtual_metering import ASSETS, TENANT, Archive, compute, digest, validated_window, verified_rows

def main():
    bundle = json.load(sys.stdin)
    archive = Archive()
    results = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        for profile in ASSETS:
            command = bundle["receipts"][profile]
            start, end = validated_window(profile, command)[:2]
            rows, seals, files = verified_rows(archive, pool, profile, start, end)
            result = compute(profile, command, bundle["datacenter_baselines"], rows)
            result["input"] = {"seals": seals, "files": files,
                               "receipts_sha256": digest(json.dumps(command, sort_keys=True).encode()),
                               "datacenter_baseline_sha256": digest(json.dumps(
                                   bundle["datacenter_baselines"], sort_keys=True).encode())
                               if profile == "datacenter" else None}
            results.append(result)
    print(json.dumps({"tenant_id": TENANT, "report": {"schema_version": 1, "sample_only": True,
                      "virtual_only": True, "operating_results": results}},
                     ensure_ascii=False, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
