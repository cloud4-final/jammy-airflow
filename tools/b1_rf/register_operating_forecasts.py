"""Register published B1 forecast files in MLflow and save a reference report."""

import argparse
from datetime import datetime
import fcntl
import hashlib
import json
import math
from pathlib import Path
import re
import shlex
import subprocess
from zoneinfo import ZoneInfo

from mlflow.tracking import MlflowClient


EXPERIMENT = "jammy-b1-operating-forecast"
COLLECT = r"""
import json, pathlib, re, sys
root = pathlib.Path(sys.argv[1])
if not root.is_dir():
    sys.exit("forecast volume is unavailable")
paths = sorted((p for p in root.iterdir() if p.is_file() and not p.is_symlink()
                and re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}-KST\.json", p.name)), reverse=True)
results = {}
for path in paths[:3]:
    with path.open("rb") as handle:
        raw = handle.read(65537)
    if len(raw) > 65536:
        sys.exit("forecast receipt exceeds the size limit")
    results[path.name] = raw.decode("utf-8")
print(json.dumps(results))
"""


def reference(name, raw):
    forecast = json.loads(raw)
    target = datetime.fromisoformat(forecast["target_utc"])
    if target.tzinfo is None or target.astimezone(ZoneInfo("Asia/Seoul")).strftime("%Y-%m-%dT%H-KST.json") != name:
        raise ValueError("Forecast target does not match its published filename")
    if forecast["purpose"] != "shadow_forecast" or forecast["unit"] != "kW":
        raise ValueError("Unexpected forecast purpose or units")
    for key in ("model_sha256", "input_sha256"):
        if not re.fullmatch("[0-9a-f]{64}", forecast[key]):
            raise ValueError(f"Invalid {key}")
    rows = forecast["predictions"]
    if not rows or len({item["asset"] for item in rows}) != len(rows):
        raise ValueError("Expected one prediction per asset")
    if any(type(item["power_kw"]) not in {float, int}
           or not math.isfinite(item["power_kw"]) or item["power_kw"] < 0 for item in rows):
        raise ValueError("Invalid forecast power value")
    return {
        "target_utc": forecast["target_utc"],
        "forecast_sha256": hashlib.sha256(raw.encode()).hexdigest(),
        "model": forecast["model"],
        "model_sha256": forecast["model_sha256"],
        "input_sha256": forecast["input_sha256"],
        "assets": len(rows),
        "forecast_total_kw": math.fsum(item["power_kw"] for item in rows),
        "dispatch_status": "hold",
        "dispatch_hold_reasons": ["verified_lower_quantile_missing", "current_asset_constraints_missing"],
    }


def register(client, report, raw):
    experiment = client.get_experiment_by_name(EXPERIMENT)
    experiment_id = experiment.experiment_id if experiment else client.create_experiment(EXPERIMENT)
    digest = report["forecast_sha256"]
    matching = client.search_runs([experiment_id], f"tags.forecast_sha256 = '{digest}'", max_results=1)
    run = matching[0] if matching else client.create_run(
        experiment_id, tags={"forecast_sha256": digest, "mlflow.runName": report["target_utc"]})
    run_id = run.info.run_id
    if run.info.status != "FINISHED":
        for name in ("target_utc", "model", "model_sha256", "input_sha256", "dispatch_status"):
            client.log_param(run_id, name, report[name])
        client.log_metric(run_id, "forecast_total_kw", report["forecast_total_kw"])
        client.log_metric(run_id, "assets", report["assets"])
        client.log_text(run_id, raw, "forecast.json")
        client.log_dict(run_id, report, "reference-report.json")
        client.set_terminated(run_id)
    return {"run_id": run_id, "reused": bool(matching), **report}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ssh-config", type=Path, required=True)
    parser.add_argument("--forecast-dir", type=Path, required=True)
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--state", type=Path, required=True)
    args = parser.parse_args()
    if not args.store.is_file():
        raise ValueError("Existing MLflow tracking database is required")
    args.state.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (args.state / "register.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        command = shlex.join(["sudo", "-n", "python3", "-c", COLLECT, str(args.forecast_dir)])
        reply = subprocess.run(["/usr/bin/ssh", "-F", str(args.ssh_config), "-T", "b1-forecast-source", command],
                               capture_output=True, text=True, check=True, timeout=30)
        forecasts = json.loads(reply.stdout)
        client = MlflowClient(tracking_uri=f"sqlite:///{args.store.resolve()}")
        results = [register(client, reference(name, raw), raw) for name, raw in forecasts.items()]
        if results:
            staged = args.state / "latest.json.tmp"
            staged.write_text(json.dumps(results[0], ensure_ascii=False, indent=2) + "\n")
            staged.replace(args.state / "latest.json")
        print(json.dumps(results))


if __name__ == "__main__":
    main()
