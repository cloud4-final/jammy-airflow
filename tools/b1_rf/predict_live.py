"""Run a pinned RF forecast over complete, measured hourly solar inputs."""

import argparse
import csv
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
from io import StringIO
import json
import math
import os
from pathlib import Path
import struct
from tempfile import NamedTemporaryFile

from forest import predict_forest


KST = timezone(timedelta(hours=9))
HISTORY = 24
FIRST_FORECAST_HOUR = 8
LAST_FORECAST_HOUR = 17


def scheduled_target(now):
    local = now.astimezone(KST)
    first = local.replace(hour=FIRST_FORECAST_HOUR, minute=0, second=0, microsecond=0)
    if local.hour < FIRST_FORECAST_HOUR:
        return first
    if local.hour >= LAST_FORECAST_HOUR:
        return first + timedelta(days=1)
    return local.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)


def at_hour(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None or stamp.minute or stamp.second or stamp.microsecond:
        raise ValueError("Hourly observations require an explicit UTC offset")
    return stamp.astimezone(KST)


def float32(value):
    return struct.unpack("f", struct.pack("f", value))[0]


def inputs(payload, target, lag):
    capacity_by_asset = {}
    observations = {}
    hours = [target - timedelta(hours=h) for h in range(lag + HISTORY - 1, lag - 1, -1)]
    for record in csv.DictReader(StringIO(payload.decode("utf-8-sig"))):
        asset = record["plant_id"]
        stamp = at_hour(record["interval_start_utc"])
        if stamp not in hours:
            continue
        capacity = float(record["capacity_kw"])
        power = float(record["interval_avg_power_kw"])
        if (
            not asset or record["provenance"] != "observed"
            or not math.isfinite(capacity) or capacity <= 0
            or not math.isfinite(power) or power < 0
            or capacity_by_asset.setdefault(asset, capacity) != capacity
            or (asset, stamp) in observations
        ):
            raise ValueError(f"Invalid capacity, provenance, or repeated observation for {asset}")
        observations[asset, stamp] = power
    for asset, capacity in sorted(capacity_by_asset.items()):
        missing = [stamp.isoformat() for stamp in hours if (asset, stamp) not in observations]
        if missing:
            raise ValueError(f"Incomplete hourly input for {asset}: {', '.join(missing)}")
        history = [float32(observations[asset, stamp] / capacity) for stamp in hours]
        period = [float(target.hour == hour) for hour in range(FIRST_FORECAST_HOUR, LAST_FORECAST_HOUR + 1)]
        yield asset, (history + period, capacity)


def predict(bundle_path, expected_sha, observation_path, target, model_name):
    model_payload = bundle_path.read_bytes()
    actual_sha = hashlib.sha256(model_payload).hexdigest()
    if actual_sha != expected_sha:
        raise ValueError("Model bundle SHA-256 mismatch")
    bundle = json.loads(gzip.decompress(model_payload))
    lag = bundle["lag_hours"]
    if lag not in (1, 2) or not FIRST_FORECAST_HOUR <= target.hour <= LAST_FORECAST_HOUR:
        raise ValueError("Forecast target is outside the trained daylight hours or lag")
    observation_payload = observation_path.read_bytes()
    units = list(inputs(observation_payload, target, lag))
    if not units:
        raise ValueError("No measured solar assets have input for this interval")
    forests = bundle["models"]
    if model_name == "rf_3m":
        forecast = predict_forest(forests["rf_3m"]["trees"], [row for _, row in units])
    else:
        short = predict_forest(forests["rf_1m"]["trees"], [row for _, row in units])
        long = predict_forest(forests["rf_3m"]["trees"], [row for _, row in units])
        forecast = [(a + b) / 2 for a, b in zip(short, long)]
    return {
        "purpose": "shadow_forecast",
        "unit": "kW",
        "target_utc": target.astimezone(timezone.utc).isoformat(),
        "model": model_name,
        "model_sha256": actual_sha,
        "input_sha256": hashlib.sha256(observation_payload).hexdigest(),
        "predictions": [{"asset": asset, "power_kw": kw} for (asset, _), kw in zip(units, forecast)],
    }


def write_once(path, payload):
    with NamedTemporaryFile(mode="wb", dir=path.parent, delete=False) as stream:
        stream.write(payload)
        temporary = Path(stream.name)
    try:
        os.link(temporary, path)
    except FileExistsError:
        if path.read_bytes() != payload:
            raise ValueError(f"Different forecast already published at {path}")
    finally:
        temporary.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("model_sha")
    parser.add_argument("observations", type=Path)
    parser.add_argument("forecast_hour", type=at_hour)
    parser.add_argument("output", type=Path)
    parser.add_argument("--model", choices=("rf_3m", "rf_1m_rf_3m"), default="rf_3m")
    args = parser.parse_args()
    report = predict(args.bundle, args.model_sha, args.observations, args.forecast_hour, args.model)
    write_once(args.output, (json.dumps(report, ensure_ascii=False, allow_nan=False) + "\n").encode())
    print(f"{len(report['predictions'])} solar forecasts written")


if __name__ == "__main__":
    main()
