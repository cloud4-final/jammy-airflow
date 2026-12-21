"""Evaluate day-ahead facility power forecasts on the BodenType backfill."""

import argparse
from datetime import datetime, timedelta
from hashlib import sha256
import json
from math import ceil, isfinite
from pathlib import Path
from statistics import mean, median


HOURS_PER_DAY = 24
HOURS_PER_WEEK = 7 * HOURS_PER_DAY
WINDOW_HOURS = 28 * HOURS_PER_DAY


def load_series(records_path, manifest_path):
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    raw = records_path.read_bytes()
    digest = sha256(raw).hexdigest()
    if manifest["records_sha256"] != digest:
        raise ValueError("Records SHA-256 does not match the backfill manifest")
    if manifest["schema_version"] != 1 or manifest["time_basis"] != "workbook_clock":
        raise ValueError("Expected a version 1 workbook-clock backfill")

    first = None
    power = []
    for index, line in enumerate(raw.splitlines()):
        row = json.loads(line)
        observed = datetime.fromisoformat(row["observed_at_source"])
        first = observed if first is None else first
        kw = float(row["facility_power_kw"])
        if (
            row["asset_id"] != manifest["asset_id"] or row["profile"] != "datacenter"
            or row["time_basis"] != "workbook_clock" or row["interval_seconds"] != 3600
            or observed.tzinfo is not None or observed.minute or observed.second or observed.microsecond
            or observed != first + timedelta(hours=index) or not isfinite(kw) or kw < 0
        ):
            raise ValueError(f"Invalid or missing facility hour at record {index + 1}")
        power.append(kw)

    if first is None or first.hour or len(power) % HOURS_PER_DAY:
        raise ValueError("Expected complete workbook-calendar days")
    last = first + timedelta(hours=len(power) - 1)
    if (len(power) != manifest["counts"]["observed_hours"]
            or first.isoformat() != manifest["first_source_hour"]
            or last.isoformat() != manifest["last_source_hour"]):
        raise ValueError("Recorded coverage does not match the backfill manifest")
    if len(power) < 2 * WINDOW_HOURS + 4 * HOURS_PER_WEEK:
        raise ValueError("Expected at least 12 complete weeks of facility power")
    return manifest["asset_id"], digest, first, power


def forecast(power, index):
    # All three candidates can be issued at the start of the target day.
    return {
        "previous_day": power[index - HOURS_PER_DAY],
        "previous_week": power[index - HOURS_PER_WEEK],
        "same_weekday_median_4_weeks": median(
            power[index - week * HOURS_PER_WEEK] for week in range(1, 5)
        ),
    }


def score_window(power, start, stop):
    predictions = {name: [] for name in forecast(power, start)}
    for index in range(start, stop):
        for name, prediction in forecast(power, index).items():
            predictions[name].append(prediction)

    actual = power[start:stop]
    results = {}
    for name, predicted in predictions.items():
        errors = sorted(abs(value - expected) for value, expected in zip(predicted, actual))
        peak_errors = [
            abs(max(predicted[day:day + HOURS_PER_DAY]) - max(actual[day:day + HOURS_PER_DAY]))
            for day in range(0, len(actual), HOURS_PER_DAY)
        ]
        results[name] = {
            "mae_kw": mean(errors),
            "p95_absolute_error_kw": errors[ceil(0.95 * len(errors)) - 1],
            "daily_peak_mae_kw": mean(peak_errors),
        }
    return results


def backtest(asset, digest, first, power):
    holdout_start = len(power) - WINDOW_HOURS
    validation_start = holdout_start - WINDOW_HOURS

    def window(start, stop):
        scores = score_window(power, start, stop)
        return {
            "start_inclusive": (first + timedelta(hours=start)).isoformat(),
            "end_exclusive": (first + timedelta(hours=stop)).isoformat(),
            "hours": stop - start,
            "scores": scores,
        }

    validation = window(validation_start, holdout_start)
    selected = min(validation["scores"], key=lambda name: validation["scores"][name]["mae_kw"])
    return {
        "asset_id": asset,
        "input_sha256": digest,
        "input_hours": len(power),
        "time_basis": "workbook_clock",
        "forecast_horizon_hours": HOURS_PER_DAY,
        "selection_metric": "validation_mae_kw",
        "selected_model": selected,
        "validation": validation,
        "holdout": window(holdout_start, len(power)),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("records", type=Path, help="facility power JSON Lines from the backfill")
    parser.add_argument("manifest", type=Path, help="matching backfill manifest")
    args = parser.parse_args()
    try:
        report = backtest(*load_series(args.records, args.manifest))
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as error:
        parser.exit(2, f"Facility forecast unavailable: {error}\n")
    print(json.dumps(report, indent=2, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
