"""Register the two approved read-only B1 settlement samples in the iMac catalog."""
import json
import re
import sys
from pathlib import Path
from urllib.error import URLError
from uuid import NAMESPACE_URL, uuid5

from catalog_client import Catalog, CatalogHTTPError, PIPELINE_SERVICE, SETTINGS, complete_event

LOCAL = Path.home() / ".local/share/jammy-lineage"
PROOFS = LOCAL / "config/settlements.json"
RECEIPT = LOCAL / "config/graph-receipt.json"
SITE_BUCKET = {"A": "jammy-meter", "B": "jammy-hybrid-files-2026"}
OUTPUT_NAMESPACE = "s3://jammy-lineage-local"


def source_route(key):
    if key.startswith(("jammy-a/", "jammy-meter/jammy-a/")):
        return "A", key.removeprefix("jammy-meter/")
    if key.startswith("jammy-meter/jammy-b/"):
        return "B", key
    raise ValueError("Seal location is outside the configured A/B archive prefixes")


def seal_entity(catalog, service, key, sha, parquet):
    site, key = source_route(key)
    directory, filename = key.rsplit("/", 1)
    ingest = filename.removeprefix("_SEALED-").removesuffix(".json")
    partition = re.search(r"/dt=(\d{4}-\d{2}-\d{2})/hour=(\d\d)$", directory)
    if partition is None or not filename.startswith("_SEALED-"):
        raise ValueError("Unexpected seal location")
    prefix = f"{directory}/{ingest}-"
    file_count = sum(1 for path in parquet if source_route(path)[1].startswith(prefix) and path.endswith(".parquet"))
    if file_count < 1:
        raise ValueError("Seal has no matching files in the settlement inputs")
    namespace = f"s3://{SITE_BUCKET[site]}"
    name = uuid5(NAMESPACE_URL, f"jammy:seal:{site}:{key}:{sha}").hex
    full_path = f"{namespace}/{key}"
    label = f"{site} {partition[1]} {partition[2]}:00 UTC · {ingest}"
    entity = catalog.put(
        "containers", name="seal_" + name, service=service["fullyQualifiedName"],
        displayName=label, fullPath=full_path,
        description=f"Source partition: `{full_path}`\n\n"
        f"SHA-256: `{sha}`\n\nParquet files used by this settlement: {file_count}.",
    )
    assert entity["fullPath"] == full_path and sha in entity["description"]
    return entity["id"], {"namespace": namespace, "name": key}, file_count


def edges_for(catalog, container_id):
    graph = catalog.call("GET", f"lineage/container/{container_id}?upstreamDepth=1&downstreamDepth=0")
    return {(item["fromEntity"], item["toEntity"]): item for item in graph["upstreamEdges"]}


def register(catalog, row, service, pipeline):
    site = "·".join(sorted({source_route(key)[0] for key in row["seals"]}))
    selected = [
        seal_entity(catalog, service, key, value, row["parquet"])
        for key, value in sorted(row["seals"].items())
    ]
    suffix = row["input_id"].split(":", 1)[1]
    output_path = f"settlements/{suffix}.json"
    container = catalog.put(
        "containers", name="settlement_" + suffix, service=service["fullyQualifiedName"],
        displayName=f"B1 정산 · {site} 계량",
        fullPath=f"{OUTPUT_NAMESPACE}/{output_path}",
        description=f"Instruction: `{row['instruction_id']}`\n\nAsset: `{row['asset_id']}`\n\n"
        f"Window: `{row['valid_from']}` to `{row['valid_until']}`\n\nDecision: `{row['decision']}`\n\n"
        f"Input: `{row['input_id']}`\n\nSupersedes: `{row['supersedes_input_id'] or '—'}`\n\n"
        f"Airflow Run: `{row['first_run_id']}`",
    )
    identifier = str(uuid5(NAMESPACE_URL, "jammy:b1_settlement:" + row["input_id"]))
    payload = complete_event(identifier, [item[1] for item in selected],
                    [{"namespace": OUTPUT_NAMESPACE, "name": output_path}])
    posted = catalog.call("POST", "openlineage/lineage", payload)
    expected = {(item[0], container["id"]) for item in selected}
    graph = edges_for(catalog, container["id"])
    assert set(graph) == expected, f"Graph upstream mismatch ({len(graph)} vs {len(expected)})"
    for link in graph.values():
        detail = link["lineageDetails"]
        assert detail["source"].lower() == "openlineage" and detail["pipeline"]["id"] == pipeline["id"]
    repeated = catalog.call("POST", "openlineage/lineage", payload)
    assert set(edges_for(catalog, container["id"])) == expected
    return {"site":site, "fqn":container["fullyQualifiedName"], "container_id":container["id"],
            "source_ids":[item[0] for item in selected], "parquet_files":sum(item[2] for item in selected),
            "edges_created":posted.get("lineageEdgesCreated"), "replay_new_edges":0,
            "replay_reported_edges":repeated.get("lineageEdgesCreated")}


def main():
    catalog = Catalog("admin@open-metadata.org", (LOCAL / "admin-password").read_text().strip())
    service = catalog.put("services/storageServices", name="jammy_settlement_lineage", serviceType="S3")
    catalog.put("services/pipelineServices", name=PIPELINE_SERVICE, serviceType="Airflow")
    pipeline = catalog.put("pipelines", name="b1_settlement", service=PIPELINE_SERVICE,
                           displayName="B1 Airflow 정산", tasks=[])
    prior = catalog.call("GET", f"{SETTINGS}/openLineageSettings")
    settings = {**prior["config_value"], "autoCreateEntities": False, "eventTypeFilter": ["COMPLETE"],
                "defaultPipelineService": PIPELINE_SERVICE}
    catalog.call("PUT", SETTINGS, {**prior, "config_value":settings})
    receipts = []
    for row in json.loads(PROOFS.read_text()):
        try:
            receipt = register(catalog, row, service, pipeline)
        except CatalogHTTPError as failure:
            receipt = {"site": "·".join(row["sites"]), "status": "rejected", "http": failure.status}
        except (AssertionError, ValueError) as failure:
            receipt = {"site": "·".join(row["sites"]), "status": "failed", "detail": str(failure)}
        receipts.append(receipt)
    RECEIPT.write_text(json.dumps(receipts, indent=2) + "\n")
    for item in receipts:
        safe = {k: v for k, v in item.items() if k not in ("fqn", "container_id", "source_ids", "detail")}
        print(json.dumps(safe))
    return 1 if any("status" in item for item in receipts) else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except CatalogHTTPError as failure:
        sys.exit("Catalog setup stopped at HTTP " + str(failure.status))
    except URLError as failure:
        sys.exit("Catalog connection failed: " + str(failure.reason))
