"""Generate a Helm overlay for the B1 scheduler's approved B archive hours."""

import argparse
import json
import re
from datetime import datetime


AIRFLOW_REPOSITORY = "ghcr.io/cloud4-final/jammy-airflow"
HELPER_REPOSITORY = "ghcr.io/cloud4-final/jammy-application/archiver-go"
ARCHIVE_BUCKET = "jammy-hybrid-files-2026"
REGION = "ap-northeast-2"
ROLE_NAME = "jammy-airflow-reader-b1"
CERTIFICATE_VOLUME = "aws-archive-reader"
ARCHIVE_PREFIX_ENV = "B1_AWS_ARCHIVE_PREFIX"
B_SOLAR_ARCHIVE = "jammy-meter/jammy-b/raw/profile=solar/"


def typed_digest(value):
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", value):
        raise argparse.ArgumentTypeError("expected a sha256 image digest")
    return value


def archive_prefix(hour):
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}", hour):
        raise ValueError("archive hour must be YYYY-MM-DDTHH in UTC")
    datetime.strptime(hour, "%Y-%m-%dT%H")
    return f"{B_SOLAR_ARCHIVE}dt={hour[:10]}/hour={hour[11:]}/"


def archive_scope(hours):
    return ",".join(sorted({archive_prefix(hour) for hour in hours}))


def add_named(existing, new_items, field):
    if not isinstance(existing, list):
        raise ValueError(f"{field} must be a list")
    indexed = {}
    for item in existing:
        name = item.get("name") if isinstance(item, dict) else None
        if not name or name in indexed:
            raise ValueError(f"{field} contains a missing or duplicate name")
        indexed[name] = item
    for item in new_items:
        name = item["name"]
        if name in indexed and indexed[name] != item:
            raise ValueError(f"{field} already has a different entry named {name}")
        indexed.setdefault(name, item)
    return list(indexed.values())


def archive_env(existing, expected_scope, target_scope):
    target = {"name": ARCHIVE_PREFIX_ENV, "value": target_scope}
    required = [{"name": "B1_AWS_ARCHIVE_BUCKET", "value": ARCHIVE_BUCKET}]
    if expected_scope is None:
        return add_named(existing, [*required, target], "scheduler.env")

    expected = {"name": ARCHIVE_PREFIX_ENV, "value": expected_scope}
    entries = add_named(existing, required, "scheduler.env")
    if expected not in entries:
        raise ValueError("deployed B archive hours do not match --expected-archive-hour or --expected-all-b-solar-hours")
    return [target if item == expected else item for item in entries]


def build_overlay(values, args):
    if values.get("executor") != "LocalExecutor":
        raise ValueError("this overlay is for the existing LocalExecutor release")
    scheduler = values.get("scheduler", {})
    if not isinstance(scheduler, dict) or scheduler.get("hostNetwork", False):
        raise ValueError("the AWS helper requires the scheduler's private Pod network")
    if values.get("hostNetwork", False):
        raise ValueError("host networking is unsupported for the AWS helper")

    account = re.fullmatch(
        rf"arn:aws:iam::(\d{{12}}):role/{ROLE_NAME}", args.role_arn
    )
    if not account:
        raise ValueError("use the existing dedicated B1 AWS archive reader role")
    prefix = f"arn:aws:rolesanywhere:{REGION}:{account.group(1)}:"
    for kind, arn in (
        ("trust-anchor", args.trust_anchor_arn),
        ("profile", args.profile_arn),
    ):
        if not re.fullmatch(re.escape(prefix + kind + "/") + "[0-9a-f-]{36}", arn):
            raise ValueError(f"{kind} must identify the B1 reader account in {REGION}")

    mounts = scheduler.get("extraVolumeMounts", [])
    if any(mount.get("name") == CERTIFICATE_VOLUME for mount in mounts):
        raise ValueError("the certificate must not be mounted in the Airflow container")

    volume = {
        "name": CERTIFICATE_VOLUME,
        "secret": {"secretName": "jammy-airflow-reader-b1-cert", "defaultMode": 0o444},
    }
    helper = {
        "name": "b1-aws-archive-helper",
        "restartPolicy": "Always",
        "image": f"{HELPER_REPOSITORY}@{args.helper_digest}",
        "command": ["/usr/local/bin/aws_signing_helper"],
        "args": [
            "serve", "--certificate", "/cert/tls.crt", "--private-key", "/cert/tls.key",
            "--trust-anchor-arn", args.trust_anchor_arn, "--profile-arn", args.profile_arn,
            "--role-arn", args.role_arn, "--port", "9911", "--hop-limit", "1",
        ],
        "securityContext": {
            "runAsNonRoot": True,
            "runAsUser": 65532,
            "allowPrivilegeEscalation": False,
            "capabilities": {"drop": ["ALL"]},
            "readOnlyRootFilesystem": True,
        },
        "resources": {
            "requests": {"cpu": "10m", "memory": "24Mi"},
            "limits": {"cpu": "100m", "memory": "96Mi"},
        },
        "volumeMounts": [{"name": CERTIFICATE_VOLUME, "mountPath": "/cert", "readOnly": True}],
    }

    target_scope = archive_scope(args.archive_hour) if args.archive_hour else B_SOLAR_ARCHIVE
    expected_scope = None
    if args.expected_archive_hour:
        expected_scope = archive_scope(args.expected_archive_hour)
    elif args.expected_all_b_solar_hours:
        expected_scope = B_SOLAR_ARCHIVE

    return {
        "images": {
            "airflow": {"repository": AIRFLOW_REPOSITORY, "digest": args.airflow_digest},
        },
        "scheduler": {
            "env": archive_env(
                scheduler.get("env", []), expected_scope, target_scope
            ),
            "extraVolumes": add_named(
                scheduler.get("extraVolumes", []), [volume], "scheduler.extraVolumes"
            ),
            "extraInitContainers": add_named(
                scheduler.get("extraInitContainers", []),
                [helper],
                "scheduler.extraInitContainers",
            ),
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("current_values", type=argparse.FileType("r", encoding="utf-8"))
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--archive-hour", action="append", help="approved UTC hour; repeat to set several")
    scope.add_argument("--all-b-solar-hours", action="store_true", help="allow UTC hours under the fixed B solar archive root")
    expected_scope = parser.add_mutually_exclusive_group()
    expected_scope.add_argument(
        "--expected-archive-hour", action="append",
        help="existing approved UTC hour to replace; repeat for every currently installed hour",
    )
    expected_scope.add_argument("--expected-all-b-solar-hours", action="store_true")
    parser.add_argument("--airflow-digest", required=True, type=typed_digest)
    parser.add_argument("--helper-digest", required=True, type=typed_digest)
    parser.add_argument("--trust-anchor-arn", required=True)
    parser.add_argument("--profile-arn", required=True)
    parser.add_argument("--role-arn", required=True)
    args = parser.parse_args()
    try:
        values = json.load(args.current_values)
        if not isinstance(values, dict):
            raise ValueError("Helm user values must be a JSON object")
        overlay = build_overlay(values, args)
    except (ValueError, TypeError, AttributeError) as error:
        parser.exit(2, f"{error}\n")
    print(json.dumps(overlay, indent=2))


if __name__ == "__main__":
    main()
