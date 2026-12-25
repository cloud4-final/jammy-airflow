"""Write the scheduled forecast only when the delivered input matches its slot."""

import argparse
from datetime import datetime, timedelta
import json
from pathlib import Path

from predict_live import KST, at_hour, predict, scheduled_target, write_once


def load_input(folder, target):
    # A ConfigMap update switches the projected directory atomically. Read
    # both keys from the same projection rather than across two generations.
    projection = folder / "..data"
    generation = projection.resolve(strict=True) if projection.is_symlink() else folder
    if at_hour((generation / "target.txt").read_text().strip()) != target:
        raise ValueError("Input target does not match the scheduled forecast hour")
    return generation / "observations.csv"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--model-sha", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--target", type=at_hour)
    args = parser.parse_args()
    now = datetime.now(KST)
    target = args.target or scheduled_target(now)
    if args.target is None and not target - timedelta(hours=1) <= now < target:
        raise SystemExit("Scheduled forecast missed its publication window")
    try:
        observations = load_input(args.input, target)
        report = predict(args.bundle, args.model_sha, observations, target, "rf_3m")
        args.output.mkdir(exist_ok=True)
        path = args.output / (target.strftime("%Y-%m-%dT%H-KST") + ".json")
        write_once(path, (json.dumps(report, ensure_ascii=False, allow_nan=False) + "\n").encode())
    except (FileNotFoundError, ValueError) as error:
        raise SystemExit(f"B1_RF_INPUT_OR_RESULT_BLOCKED: {error}") from None
    print(json.dumps({"status": "forecast_available", "target": report["target_utc"],
                      "assets": len(report["predictions"]), "file": path.name}))


if __name__ == "__main__":
    main()
