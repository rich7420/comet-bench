"""Extract Spark task metrics per submitted stage attempt from pilot event logs."""

import argparse
import csv
import io
import json
import sys
from pathlib import Path

from pilot import cells, label
from report import read


def events(folder):
    files = sorted(
        folder.glob("eventlog_v2_*/events_*.zstd"), key=lambda p: int(p.name.split("_")[1])
    )
    if not files:
        files = [*folder.glob("local-*"), *folder.glob("app-*")]
        if len(files) != 1 or files[0].suffix:
            raise ValueError(f"Expected a completed Spark event log in {folder}")
    for path in files:
        with path.open("rb") as src:
            raw = src
            if path.suffix:
                import zstandard

                raw = zstandard.ZstdDecompressor().stream_reader(src)
            with io.TextIOWrapper(raw, encoding="utf-8") as stream:
                for line in stream:
                    yield json.loads(line)


def summarize(records, app, groups):
    stages = {}
    started = ended = False
    for record in records:
        kind = record["Event"]
        if kind == "SparkListenerApplicationStart":
            if started or record["App ID"] != app:
                raise ValueError("Mismatched application")
            started = True
        elif kind == "SparkListenerStageSubmitted":
            info = record["Stage Info"]
            key = (info["Stage ID"], info["Stage Attempt ID"])
            group = (record.get("Properties") or {}).get("spark.jobGroup.id")
            if key in stages or (group and group not in groups):
                raise ValueError(f"Unexpected stage {key} or group {group}")
            stages[key] = dict(
                group=group,
                stage=key[0],
                attempt=key[1],
                tasks=0,
                failed=0,
                executor_cpu_ns=0,
                shuffle_read_bytes=0,
                shuffle_write_bytes=0,
                memory_spill_bytes=0,
                disk_spill_bytes=0,
            )
        elif kind == "SparkListenerTaskEnd":
            row = stages[record["Stage ID"], record["Stage Attempt ID"]]
            metrics = record.get("Task Metrics")
            if not metrics:
                task = record["Task Info"]["Task ID"]
                raise ValueError(
                    f"Missing metrics for task {task} in stage {row['stage']} of {app}"
                )
            row["tasks"] += 1
            row["failed"] += record["Task End Reason"]["Reason"] != "Success"
            row["executor_cpu_ns"] += metrics["Executor CPU Time"]
            shuffle = metrics["Shuffle Read Metrics"]
            row["shuffle_read_bytes"] += shuffle["Local Bytes Read"] + shuffle["Remote Bytes Read"]
            row["shuffle_write_bytes"] += metrics["Shuffle Write Metrics"]["Shuffle Bytes Written"]
            row["memory_spill_bytes"] += metrics["Memory Bytes Spilled"]
            row["disk_spill_bytes"] += metrics["Disk Bytes Spilled"]
        elif kind == "SparkListenerApplicationEnd":
            ended = True
    if (
        not started
        or not ended
        or not groups <= {r["group"] for r in stages.values() if r["tasks"]}
    ):
        raise ValueError(f"Incomplete event log for {app}")
    return list(stages.values())


def collect(folder):
    read(folder / "complete.json")
    m = read(folder / "matrix.json")
    groups = {f"{q}_{i}" for q in m["queries"] for i in range(-m["warmup"], m["repeats"])}
    output = []
    for config in cells(m["name"]):
        tag = label(*config)
        app = read(folder / tag / "meta.json")["app"]
        for row in summarize(events(folder / tag / "events"), app, groups):
            output.append(dict(cell=tag, app=app, **row))
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    rows = collect(parser.parse_args().folder)
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
