"""Publish a verified B1 virtual trial to the authenticated test tenant's report."""

import hashlib
import json
import os
import sys

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


SOURCE_TENANT = "tenant-demo"
PORTAL_TENANT = "tenant-test"
ASSETS = {"ess-test-01", "dc-test-01"}
BUCKET = "jammy-reports"
KEY = f"settlement/{PORTAL_TENANT}/virtual-results.json"
LIMIT = 1_048_576


def digest(content):
    return hashlib.sha256(content).hexdigest()


def read_report(s3):
    try:
        result = s3.get_object(Bucket=BUCKET, Key=KEY)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        return None
    with result["Body"] as body:
        data = body.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise ValueError("Existing virtual report exceeds the portal size limit")
    return data


def main():
    source = sys.stdin.buffer.read(LIMIT + 1)
    if len(source) > LIMIT:
        raise ValueError("B1 report exceeds the portal size limit")
    document = json.loads(source)
    report = document["report"]
    rows = report["operating_results"]
    if (document["tenant_id"] != SOURCE_TENANT or report["schema_version"] != 1
            or report["sample_only"] is not True or report["virtual_only"] is not True
            or len(rows) != len(ASSETS) or {row["asset_id"] for row in rows} != ASSETS
            or any(row["virtual"] is not True for row in rows)):
        raise ValueError("Expected the approved virtual trial for both assets")
    envelope = {"tenant_id": PORTAL_TENANT, "source_tenant_id": SOURCE_TENANT,
                "source_report_sha256": digest(source), "report": report}
    body = (json.dumps(envelope, ensure_ascii=False, sort_keys=True, allow_nan=False) + "\n").encode()
    if len(body) > LIMIT:
        raise ValueError("Virtual report envelope exceeds the portal size limit")
    s3 = boto3.client(
        "s3", endpoint_url=os.environ["B1_GARAGE_ENDPOINT"], region_name=os.environ["B1_GARAGE_REGION"],
        config=Config(s3={"addressing_style": "path"}, connect_timeout=5, read_timeout=10,
                      retries={"total_max_attempts": 1}),
    )
    writes = 0
    if read_report(s3) is None:
        try:
            s3.put_object(Bucket=BUCKET, Key=KEY, Body=body, ContentType="application/json", IfNoneMatch="*")
            writes = 1
        except ClientError as error:
            if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
    if read_report(s3) != body:
        raise RuntimeError("Portal object has different contents")
    print(json.dumps({"key": KEY, "bytes": len(body), "sha256": digest(body),
                      "source_sha256": digest(source), "puts": writes}))


if __name__ == "__main__":
    main()
