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
FIXED_START_HOUR = 12
ELIGIBLE_START_HOURS = range(FIXED_START_HOUR, 19)
TEST_WORKLOADS_KW = (10, 20, 40)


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


def peak_after_workload(day, hour, workload_kw):
    return max(max(day), day[hour] + workload_kw)


def planned_day(power, start, model):
    return [forecast(power, start + hour)[model] for hour in range(HOURS_PER_DAY)]


def scheduling_policy_comparison(power, model, workload_kw):
    """Compare equal, simulated one-hour jobs against historical metered load."""
    holdout_start = len(power) - WINDOW_HOURS
    validation_days = range(holdout_start - WINDOW_HOURS, holdout_start, HOURS_PER_DAY)
    fixed_hour = min(
        ELIGIBLE_START_HOURS,
        key=lambda hour: (
            mean(peak_after_workload(power[start:start + HOURS_PER_DAY], hour, workload_kw)
                 for start in validation_days),
            abs(hour - FIXED_START_HOUR),
        ),
    )
    errors = []
    for start in validation_days:
        day = power[start:start + HOURS_PER_DAY]
        predicted = planned_day(power, start, model)
        base = peak_after_workload(day, fixed_hour, workload_kw)
        predicted_base = peak_after_workload(predicted, fixed_hour, workload_kw)
        errors.extend(
            abs((base - peak_after_workload(day, hour, workload_kw))
                - (predicted_base - peak_after_workload(predicted, hour, workload_kw)))
            for hour in ELIGIBLE_START_HOURS if hour != fixed_hour
        )
    move_threshold = sorted(errors)[ceil(0.9 * len(errors)) - 1]
    forecast_peaks, guarded_peaks, noon_peaks, fixed_peaks, best_peaks = [], [], [], [], []
    changed_starts = guarded_moves = 0
    for start in range(holdout_start, len(power), HOURS_PER_DAY):
        day = power[start:start + HOURS_PER_DAY]
        predicted = planned_day(power, start, model)
        start_hour = min(
            ELIGIBLE_START_HOURS,
            key=lambda hour: (
                peak_after_workload(predicted, hour, workload_kw),
                abs(hour - fixed_hour),
                hour,
            ),
        )
        changed_starts += start_hour != fixed_hour
        forecast_peaks.append(peak_after_workload(day, start_hour, workload_kw))
        saving = (peak_after_workload(predicted, fixed_hour, workload_kw)
                  - peak_after_workload(predicted, start_hour, workload_kw))
        guarded_start = start_hour if saving > move_threshold else fixed_hour
        guarded_moves += guarded_start != fixed_hour
        guarded_peaks.append(peak_after_workload(day, guarded_start, workload_kw))
        noon_peaks.append(peak_after_workload(day, FIXED_START_HOUR, workload_kw))
        fixed_peaks.append(peak_after_workload(day, fixed_hour, workload_kw))
        best_peaks.append(min(peak_after_workload(day, hour, workload_kw) for hour in ELIGIBLE_START_HOURS))

    def compare(baseline, candidate):
        savings = [before - after for before, after in zip(baseline, candidate)]
        return {
            "baseline_mean_peak_kw": mean(baseline),
            "mean_peak_reduction_kw": mean(savings),
            "improved_days": sum(value > 0 for value in savings),
            "worse_days": sum(value < 0 for value in savings),
            "unchanged_days": sum(value == 0 for value in savings),
        }

    return {
        "workload_kw": workload_kw,
        "workload_kwh": workload_kw,
        "days": len(forecast_peaks),
        "deadline_met_by_all_policies_days": len(forecast_peaks),
        "calibrated_fixed_hour": fixed_hour,
        "changed_starts_vs_calibrated_fixed": changed_starts,
        "forecast_mean_peak_kw": mean(forecast_peaks),
        "versus_fixed_noon": compare(noon_peaks, forecast_peaks),
        "versus_calibrated_fixed": compare(fixed_peaks, forecast_peaks),
        "guarded_forecast": {
            "move_threshold_kw": move_threshold,
            "changed_starts": guarded_moves,
            "versus_calibrated_fixed": compare(fixed_peaks, guarded_peaks),
        },
        "mean_remaining_peak_above_hindsight_best_kw": mean(
            after - best for after, best in zip(forecast_peaks, best_peaks)
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("records", type=Path, help="facility power JSON Lines from the backfill")
    parser.add_argument("manifest", type=Path, help="matching backfill manifest")
    parser.add_argument("--evaluate-scheduling", action="store_true", help="compare held-out scheduling policies")
    args = parser.parse_args()
    try:
        series = load_series(args.records, args.manifest)
        report = backtest(*series)
        if args.evaluate_scheduling:
            report["decision_evaluation"] = {
                "scope": "historical_metered_facility_load_with_simulated_incremental_workload",
                "time_basis": "workbook_clock",
                "eligible_start_hours": list(ELIGIBLE_START_HOURS),
                "runtime_hours": 1,
                "finish_by_hour": ELIGIBLE_START_HOURS.stop,
                "fixed_baseline_hour": FIXED_START_HOUR,
                "results": [
                    scheduling_policy_comparison(series[-1], report["selected_model"], kw)
                    for kw in TEST_WORKLOADS_KW
                ],
            }
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as error:
        parser.exit(2, f"Facility forecast unavailable: {error}\n")
    print(json.dumps(report, indent=2, sort_keys=True, allow_nan=False))


if __name__ == "__main__":
    main()
