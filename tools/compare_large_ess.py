"""Prepare actual home-storage measurements and compare hourly aggregation engines."""
import argparse
from collections import defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import sys
from time import monotonic
import zipfile


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def prepare(archive, members, output):
    import pyarrow as pa
    import pyarrow.compute as pc
    from pyarrow import csv, parquet

    output.mkdir()
    files = []
    with zipfile.ZipFile(archive) as source:
        for member in members:
            info = source.getinfo(member)
            destination = output / (Path(member).stem + ".parquet")
            rows = CounterRows()
            start = monotonic()
            schema = pa.schema([("hour", pa.int64()), ("power_mw", pa.int64()), ("observed", pa.int64())])
            with source.open(info) as stream, parquet.ParquetWriter(destination, schema, compression="snappy") as writer:
                columns = {"Time": pa.string(), "P_in_W": pa.float64(), "Interpolated": pa.int64()}
                batches = csv.open_csv(stream, read_options=csv.ReadOptions(block_size=4 * 1024**2),
                                       convert_options=csv.ConvertOptions(column_types=columns,
                                                                         include_columns=list(columns)))
                for batch in batches:
                    before = batch.num_rows
                    stamp = pc.strptime(batch["Time"], format="%d-%b-%Y %H:%M:%S", unit="s")
                    hours = pc.divide(pc.cast(stamp, pa.int64()), 3600)
                    power = batch["P_in_W"]
                    observed = pc.and_(pc.is_finite(power), pc.equal(batch["Interpolated"], 0))
                    observed = pc.fill_null(observed, False)
                    watts = pc.if_else(observed, power, 0.0)
                    power_mw = pc.cast(pc.round(pc.multiply(watts, 1000)), pa.int64())
                    writer.write_table(pa.Table.from_arrays([hours, power_mw, pc.cast(observed, pa.int64())],
                                                            schema=schema))
                    rows.total += before
                    rows.observed += pc.sum(pc.cast(observed, pa.int64())).as_py()
            files.append({"member": member, "source_crc32": f"{info.CRC:08x}", "source_bytes": info.file_size,
                          "parquet_file": destination.name, "parquet_bytes": destination.stat().st_size,
                          "sha256": sha256(destination.read_bytes()).hexdigest(), "rows": rows.total,
                          "measured_rows": rows.observed, "prepare_seconds": round(monotonic() - start, 3)})
    (output / "input.json").write_text(json.dumps(files, indent=2) + "\n")


class CounterRows:
    def __init__(self):
        self.total = 0
        self.observed = 0


def arrow_hourly(paths):
    import pyarrow as pa
    import pyarrow.compute as pc
    from pyarrow import parquet

    totals = defaultdict(lambda: [0, 0, 0, 0])
    for path in paths:
        for batch in parquet.ParquetFile(path).iter_batches(batch_size=131072, use_threads=False):
            power = batch["power_mw"]
            arrays = (batch["hour"], batch["observed"], pc.max_element_wise(power, 0),
                      pc.min_element_wise(power, 0))
            values = pa.table(dict(zip(("hour", "observed", "positive", "negative"), arrays)))
            grouped = values.group_by("hour", use_threads=False).aggregate(
                [("hour", "count"), ("observed", "sum"), ("positive", "sum"), ("negative", "sum")]
            )
            for hour, total, observed, positive, negative in zip(*(column.to_pylist() for column in grouped.columns)):
                cell = totals[hour]
                cell[0] += total
                cell[1] += observed
                cell[2] += positive
                cell[3] += negative
    return [tuple([hour, *values]) for hour, values in sorted(totals.items())]


def worker(engine, paths, sizes):
    setup_started = monotonic()
    if engine == "spark":
        from pyspark.sql import SparkSession, functions as f

        backend = (SparkSession.builder.master("local[1]").appName("jammy-large-ess")
                   .config("spark.driver.bindAddress", "127.0.0.1").config("spark.driver.host", "127.0.0.1")
                   .config("spark.driver.memory", "1536m").config("spark.ui.enabled", "false")
                   .config("spark.sql.shuffle.partitions", 4).getOrCreate())
        backend.sparkContext.setLogLevel("ERROR")

        def collect(selected):
            rows = (backend.read.parquet(*map(str, selected)).groupBy("hour")
                    .agg(f.count("*"), f.sum("observed"), f.sum(f.greatest("power_mw", f.lit(0))),
                         f.sum(f.least("power_mw", f.lit(0)))).orderBy("hour").collect())
            return [tuple(row) for row in rows]

        cleanup = backend.stop
        version = backend.version
    elif engine == "duckdb":
        import duckdb

        backend = duckdb.connect(config={"threads": 1})

        def collect(selected):
            return backend.execute(
                """SELECT hour, count(*), sum(observed), sum(greatest(power_mw, 0)),
                          sum(least(power_mw, 0))
                   FROM read_parquet(?) GROUP BY hour ORDER BY hour""",
                [list(map(str, selected))],
            ).fetchall()

        cleanup = backend.close
        version = duckdb.__version__
    else:
        import pyarrow

        collect = arrow_hourly
        cleanup = None
        version = pyarrow.__version__
    setup = round(monotonic() - setup_started, 4)
    measures = {}
    try:
        for size in sizes:
            trials = []
            fingerprints = []
            for _ in range(4):
                start = monotonic()
                output = collect(paths[:size])
                trials.append(round(monotonic() - start, 4))
                fingerprints.append(sha256(encode(output)).hexdigest())
            if len(set(fingerprints)) != 1:
                raise ValueError(f"Inconsistent output for {engine}")
            measures[size] = {"rows": sum(row[1] for row in output), "measured_rows": sum(row[2] for row in output),
                              "hours_with_rows": len(output), "output_sha256": fingerprints[0],
                              "seconds": trials, "repeat_median_seconds": median(trials[1:])}
        return {"version": version, "setup_seconds": setup, "measures": measures}
    finally:
        if cleanup:
            cleanup()


def compare(directory):
    files = json.loads((directory / "input.json").read_text())
    paths = [directory / entry["parquet_file"] for entry in files]
    for path, entry in zip(paths, files):
        if sha256(path.read_bytes()).hexdigest() != entry["sha256"]:
            raise ValueError("Input parity check failed")
    sizes = sorted({1, len(paths)})
    results = {}
    for engine in ("python", "duckdb", "spark"):
        command = [sys.executable, __file__, "worker", engine, str(directory), *map(str, sizes)]
        completed = subprocess.run(command, env=os.environ.copy(), text=True, capture_output=True)
        if completed.returncode:
            raise RuntimeError(f"{engine} failed: {completed.stderr}")
        results[engine] = json.loads(completed.stdout)
    for size in map(str, sizes):
        fingerprint = {entry["measures"][size]["output_sha256"] for entry in results.values()}
        expected_rows = sum(entry["rows"] for entry in files[:int(size)])
        if len(fingerprint) != 1 or any(entry["measures"][size]["rows"] != expected_rows
                                        for entry in results.values()):
            raise ValueError(f"Different outputs for {size} inputs")
    return {"sources": files, "sizes": sizes, "engines": results,
            "scope": "1 worker per engine on iMac; normalized Parquet; OS file caches not evicted"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prep = commands.add_parser("prepare")
    prep.add_argument("archive", type=Path)
    prep.add_argument("output", type=Path)
    prep.add_argument("members", nargs="+")
    bench = commands.add_parser("compare")
    bench.add_argument("directory", type=Path)
    child = commands.add_parser("worker")
    child.add_argument("engine")
    child.add_argument("directory", type=Path)
    child.add_argument("sizes", type=int, nargs="+")
    args = parser.parse_args()
    if args.command == "prepare":
        prepare(args.archive, args.members, args.output)
    elif args.command == "compare":
        print(json.dumps(compare(args.directory), indent=2))
    else:
        files = json.loads((args.directory / "input.json").read_text())
        print(json.dumps(worker(args.engine, [args.directory / row["parquet_file"] for row in files],
                                args.sizes)))
