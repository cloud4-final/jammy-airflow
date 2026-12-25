"""Import one approved S3 model version into the existing B1 forecast volume."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import shlex
import subprocess
from tempfile import TemporaryDirectory

from verify_release import MAX_COMPRESSED, SHA256, qualified_bundle


NAMESPACE = "jammy-model"
CRONJOB = "b1-rf-forecast"
PACKAGE = Path(__file__).resolve().parent
RUN = re.compile(r"mwgl27-rf-cpu-([0-9]{8}T[0-9]{6}Z)")
BUCKET = "jammy-hybrid-files-2026"


def run(command, *, content=None, timeout=40):
    child = subprocess.run(command, input=content, stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, check=True, timeout=timeout)
    return child.stdout


class B1:
    def __init__(self, config):
        self.ssh = ["ssh", "-F", str(config), "-oBatchMode=yes", "-oConnectTimeout=8", "-T", "cp-b2"]

    def kubectl(self, *args, content=None, timeout=40):
        shell = shlex.join(["sudo", "-n", "k3s", "kubectl", "-n", NAMESPACE, *args])
        return run([*self.ssh, shell], content=content, timeout=timeout)


def source_artifact(args):
    manifest = json.loads(args.receipt.read_text())
    run_id = RUN.fullmatch(manifest["run"])
    if not run_id or manifest["state"] != "completed":
        raise ValueError("An AWS RF training receipt with a complete run is required")
    key = f"gpu-test/output/{manifest['run']}/forest-batch.json.gz"
    digest = manifest["result"]["bundle_sha256"]
    if key != manifest["model_key"] or not SHA256.fullmatch(digest):
        raise ValueError("The training report and AWS release key do not match")
    version = manifest["model_version_id"]
    if not isinstance(version, str) or not 1 <= len(version) <= 1024:
        raise ValueError("An immutable S3 object version is required")
    with TemporaryDirectory() as directory:
        path = Path(directory) / "model.json.gz"
        command = [str(args.aws), "s3api", "get-object", "--bucket", BUCKET,
                   "--key", key, "--version-id", version, "--profile", args.profile,
                   "--region", "ap-northeast-2", "--no-cli-pager", str(path)]
        meta = json.loads(run(command, timeout=60))
        if meta["VersionId"] != version or path.stat().st_size > MAX_COMPRESSED:
            raise ValueError("The fetched AWS object is too large or has the wrong version")
        content = path.read_bytes()
    if qualified_bundle(content, digest) != manifest["result"]["input_sha256"]:
        raise ValueError("The qualification input does not match the training report")
    return "rf-" + run_id[1], version, digest, content


def importer_pod(job, name):
    template = job["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    container, = template["containers"]
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {
        "name": name, "labels": {"app": "b1-rf-forecast"},
    }, "spec": {
        "restartPolicy": "Never", "activeDeadlineSeconds": 150,
        "automountServiceAccountToken": False, "nodeSelector": template["nodeSelector"],
        "securityContext": template["securityContext"], "volumes": [
            volume for volume in template["volumes"] if volume["name"] in {"program", "data"}
        ],
        "containers": [{"name": "import", "image": container["image"], "imagePullPolicy": "IfNotPresent",
            "resources": container["resources"], "securityContext": container["securityContext"],
            "command": ["python", "-c", "import time; time.sleep(140)"],
            "volumeMounts": [
                {"name": "program", "mountPath": "/opt/b1-rf", "readOnly": True},
                {"name": "data", "mountPath": "/forecast-model", "subPath": "model"},
            ],
        }],
    }}


def stage(b1, job, release, digest, data):
    pod_name = "b1-model-" + release.lower()
    pod = importer_pod(job, pod_name)
    b1.kubectl("create", "-f", "-", content=json.dumps(pod).encode())
    try:
        b1.kubectl("wait", "--for=condition=Ready", "pod/" + pod_name, "--timeout=50s", timeout=60)
        adapter = """
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, "/opt/b1-rf")
with TemporaryDirectory(dir="/forecast-model") as scratch:
    archive = Path(scratch) / "artifact"
    archive.write_bytes(sys.stdin.buffer.read(16 * 1024**2 + 1))
    source = __import__("os").environ.pop("IMPORTER_SOURCE")
    sys.argv = ["verify_release.py", str(archive), "/forecast-model", *sys.argv[1:]]
    exec(compile(source, "verify_release.py", "exec"), {"__name__": "__main__"})
"""
        verifier = (PACKAGE / "verify_release.py").read_text()
        result = b1.kubectl("exec", "-i", pod_name, "--", "env", "IMPORTER_SOURCE=" + verifier,
                            "python", "-c", adapter, release, digest, content=data)
        return json.loads(result)
    finally:
        b1.kubectl("delete", "pod", pod_name, "--ignore-not-found=true", "--wait=false")


def promote(b1, job, release, digest):
    if job.get("status", {}).get("active"):
        raise ValueError("Wait for the active forecast Job before changing its next model")
    job_spec = job["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    container, = job_spec["containers"]
    arguments = container["args"]
    base = "/spec/jobTemplate/spec/template/spec/containers/0/args"
    patches = [{"op": "test", "path": "/metadata/resourceVersion", "value": job["metadata"]["resourceVersion"]}]
    for flag, value in (("--bundle", "/forecast-model/" + release + ".json.gz"), ("--model-sha", digest)):
        index = arguments.index(flag) + 1
        patches.append({"op": "replace", "path": f"{base}/{index}", "value": value})
    b1.kubectl("patch", "cronjob", CRONJOB, "--type=json", "-p", json.dumps(patches))
    current = json.loads(b1.kubectl("get", "cronjob", CRONJOB, "-o", "json"))
    arguments = current["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["args"]
    if (arguments[arguments.index("--bundle") + 1], arguments[arguments.index("--model-sha") + 1]) != (
        "/forecast-model/" + release + ".json.gz", digest,
    ):
        raise ValueError("The B1 CronJob did not retain the new release pin")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("--aws", type=Path, required=True)
    parser.add_argument("--profile", default="jammy-admin")
    parser.add_argument("--ssh-config", type=Path, required=True)
    parser.add_argument("--promote", action="store_true", help="Use the qualified release on the next B1 Job.")
    args = parser.parse_args()
    release, version, digest, data = source_artifact(args)
    b1 = B1(args.ssh_config)
    cronjob = json.loads(b1.kubectl("get", "cronjob", CRONJOB, "-o", "json"))
    result = stage(b1, cronjob, release, digest, data)
    if result["sha256"] != digest or result["file"] != release + ".json.gz" or sha256(data).hexdigest() != digest:
        raise ValueError("B1 reported a different staged release")
    if args.promote:
        promote(b1, cronjob, release, digest)
    print(json.dumps({**result, "s3_version_id": version, "active_on_next_schedule": args.promote}, sort_keys=True))
