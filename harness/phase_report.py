"""Check identities, records and plans before summarizing the rehearsals."""

import argparse
import csv
import json
import re
import sys
from pathlib import Path
from statistics import median, quantiles

from maintenance import ENGINES, PARTS, TABLES, saving
from phases import EXTRA, FILTER, Q95, SPLIT, WRITE, matrix
from pilot import COMMON
from prepare import PINS, digest
from report import JOIN, observations, outer_plans, read
from stages import events, summarize
from worker import TABLES as BASE_TABLES


def lines(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def csv_file(path, rows):
    with path.open("x") as f:
        out = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        out.writeheader()
        out.writerows(rows)


def check_runtime(meta, versions):
    version = meta["spark"]
    runtime = (meta["scala"], meta["java"])
    if (
        versions.setdefault(version, runtime) != runtime
        or not meta["java"].startswith("17.")
        or not meta["scala"].startswith("2.12." if version.startswith("3.") else "2.13.")
    ):
        raise ValueError(f"Inconsistent runtime for Spark {version}: {runtime}")


def validate(folder, reverse, apps, versions):
    read(folder / "complete.json")
    m = read(folder / "matrix.json")
    phase = m["phase"]
    pairs = matrix(phase, m["slots"], reverse)
    pins = dict(PINS)
    if phase in ("patch", "screen"):
        pins["sql"] = dict(PINS["sql"], q95=Q95)
    if m["sf"] == 1000:
        audit = read(folder / "audited.json")
        if (
            phase not in ("patch", "screen", "scan")
            or m["slots"] != 32
            or not m["host"]["lease"]
            or m["host"] != audit["host"]
            or audit["code"] != m["code"]
            or digest(folder / "audited.json") != m["audit"]
        ):
            raise ValueError("Wrong host, lease or audit")
    elif phase == "screen":
        raise ValueError("Wrong screening scale")
    if (
        m["pins"] != pins
        or m["warmup"] != (0 if phase == "screen" else 1)
        or m["repeats"] != {"screen": 1, "scan": 5, "patch": 5}.get(phase, 3)
        or list(map(tuple, m["cells"])) != pairs
        or len(set(m["cpus"])) != m["slots"]
    ):
        raise ValueError(f"Unexpected setup {folder}")
    for version, mode in pairs:
        d = folder / (version + "-" + mode)
        meta, job = read(d / "meta.json"), read(d / "job.json")
        app = meta["app"]
        check_runtime(meta, versions)
        if (
            read(d / "exit.json")["code"]
            or app in apps
            or meta["spark"] != version
            or job["spark"] != version
            or job["storage"] != "iceberg"
            or job.get("host") != m.get("host")
            or job.get("audit") != m.get("audit")
            or meta["comet"] != (mode != "plain")
            or job["variant"] != mode
            or job["comet"] != meta["comet"]
            or job["common"] != meta["common"]
            or meta["cpus"] != m["cpus"]
            or any(
                job[k] != m[k]
                for k in (
                    "name",
                    "code",
                    "phase",
                    "sf",
                    "slots",
                    "queries",
                    "warmup",
                    "repeats",
                    "pins",
                )
            )
        ):
            raise ValueError(d)
        apps.add(app)
        common = COMMON.copy()
        if m["sf"] == 1000 and phase == "patch":
            common["spark.sql.shuffle.partitions"] = "1024"
        if phase in ("scan", "screen"):
            common.update(
                {
                    "spark.executor.memory": "8g",
                    "spark.memory.offHeap.size": "8g",
                    "spark.executor.cores": str(m["slots"] // 4),
                    "spark.cores.max": str(m["slots"]),
                    "spark.task.cpus": "1",
                    "spark.driver.memory": "16g",
                    "spark.sql.shuffle.partitions": "1024",
                }
            )
            if (
                not meta["master"].startswith("spark://")
                or len(meta["executors"]) != 4
                or any(
                    x["cpus"] != m["cpus"] or x["cores"] * 4 != m["slots"]
                    for x in meta["executors"]
                )
            ):
                raise ValueError("Executor allocation")
        elif meta["master"] != "local[32]":
            raise ValueError(meta["master"])
        if phase == "patch" and mode != "plain":
            common[FILTER] = "false" if mode == "fallback" else "true"
            libs = read(d / "libraries.json")
            if job["native_sha256"] not in libs.values():
                raise ValueError(f"Check library identity in {d}")
        if mode in ("split", "native"):
            common.update({SPLIT: "true", WRITE: "true" if mode == "native" else "false"})
        if any(job["common"].get(k) != v for k, v in common.items()):
            raise ValueError(f"Settings changed for {d}")
        yield d, job, meta


def q95(plan):
    final, _ = outer_plans(plan)
    if "isFinalPlan=false" in final:
        return "unknown"
    hits = set()
    for line in final.splitlines():
        match = JOIN.search(line)
        if not match or line.count("ws_order_number") < 2 or "Inner" not in line:
            continue
        predicate = re.fullmatch(
            r"\s*\[ws_order_number#(\d+)L?\], \[ws_order_number#(\d+)L?\], Inner, "
            r"NOT\s*\(ws_warehouse_sk#(\d+)L? = ws_warehouse_sk#(\d+)L?\)\s*",
            line[match.end() :],
        )
        if not predicate or len(set(predicate.groups())) != 4:
            return "unknown"
        hits.add(match[0])
    return hits.pop() if len(hits) == 1 else "unknown"


def metrics(d, app, groups, output):
    records = summarize(events(d / "events"), app, set(groups))
    csv_file(output / (d.parent.name + "-" + d.name + "-stages.csv"), records)
    return {
        g: {
            k: sum(r[k] for r in records if r["group"] == g)
            for k in (
                "executor_cpu_ns",
                "shuffle_read_bytes",
                "shuffle_write_bytes",
                "disk_spill_bytes",
                "memory_spill_bytes",
                "failed",
            )
        }
        for g in groups
    }


def expected_join(mode, join):
    return join == ("CometSortMergeJoin" if mode not in ("plain", "fallback") else "SortMergeJoin")


def read_status(engine, samples):
    if engine == "plain":
        return "REVIEW" if any(r["comet"] for r in samples) else "OK"
    return "OK" if all(r["comet"] and r["native_scan"] for r in samples) else "REVIEW"


def comparisons(folders, output):
    expected, apps, builds, versions = {}, set(), {}, {}
    rows = []
    first = read(folders[0] / "matrix.json")
    phase = first["phase"]
    if len(folders) != (1 if phase == "screen" else 2) or phase not in ("scan", "patch", "screen"):
        raise ValueError("Pass forward and reverse together")
    for order, folder in enumerate(folders):
        m = read(folder / "matrix.json")
        tables = read(folder / "ready.json")
        if set(tables) != set(BASE_TABLES):
            raise ValueError("Incomplete input")
        queries = ["q72","q95","q50"] if phase=="patch" else ["q72","q50"]
        if phase == "screen":
            queries = ["q72", "q50", "q95"]
        if phase in ("patch", "screen"):
            extra = read(folder / "q95-ready.json")
            if set(extra) != set(EXTRA):
                raise ValueError("Incomplete Q95 inputs")
            tables.update(extra)
        source = read(folder / "source.json")
        if source["sf"] != m["sf"] or any(t["source"] != source["id"] for t in tables.values()):
            raise ValueError("Mismatched source")
        if m["sf"] == 1000:
            audit = read(folder / "audited.json")
            if source["id"] != audit["source"] or any(
                audit["tables"][k] != t for k, t in tables.items()
            ):
                raise ValueError("Unaudited input")
        snapshots = {k: t["snapshot"] for k, t in tables.items()}
        if order == 0:
            frozen = snapshots
            frozen_input = source, tables
        if (
            snapshots != frozen
            or frozen_input != (source, tables)
            or m.get("host") != first.get("host")
            or m.get("audit") != first.get("audit")
            or m["queries"] != queries
            or any(m[k] != first[k] for k in ("code", "cpus", "sf", "slots", "limits", "phase"))
        ):
            raise ValueError("Mismatched passes")
        for d, job, meta in validate(folder, bool(order), apps, versions):
            mode = job["variant"]
            if meta["snapshots"] != frozen or meta["adaptive_threshold"] is not None:
                raise ValueError("Snapshot or broadcast threshold changed")
            if phase == "patch" and job["comet"]:
                key = "stock" if mode in ("repeat","endstock","fallback") else mode
                hashes = (job["sha256"], job["native_sha256"])
                if builds.setdefault(key, hashes) != hashes:
                    raise ValueError("Build changed")
            iterations = range(m["repeats"])
            groups = [f"{q}_{i}" for q in queries for i in range(-m["warmup"], m["repeats"])]
            data = metrics(d, meta["app"], groups, output)
            for r in observations(d, job, expected):
                q = r["query"]
                if q == "q95":
                    joins = {q95((d / f"q95_{i}.plan").read_text()) for i in iterations}
                    r["final_join"] = "|".join(sorted(joins))
                samples = [data[f"{q}_{i}"] for i in iterations]
                stats = {k: median(s[k] for s in samples) for k in samples[0]}
                attempts = sum(v["failed"] for v in samples)
                if (
                    r["status"] != "OK"
                    or "unknown" in r["final_join"]
                    or attempts
                    or "|" in r["final_join"]
                    or phase == "patch"
                    and q != "q50" and not expected_join(mode, r["final_join"])
                ):
                    r["status"] = "REVIEW"
                rows.append(
                    dict(
                        pass_name=folder.name,
                        slots=m["slots"],
                        sf=m["sf"],
                        variant=mode,
                        **r,
                        **stats,
                        failed_attempts=attempts,
                    )
                )
    if phase == "patch" and len({x[1] for x in builds.values()}) != 4:
        raise ValueError("Identical native libraries")
    csv_file(output / "queries.csv", rows)


def writer(plan):
    final = plan.partition("== Initial Plan ==")[0].strip()
    if "isFinalPlan=false" in final:
        return "unknown"
    if re.match(r"!?AppendData(?:Exec)?\b", final):
        return "Spark"
    if not re.match(r"!?IcebergCommit(?:Exec)?\b", final):
        return "unknown"
    nodes = re.findall(
        r"(?m)^[ :|]*(?:\+-|:-) +!?(CometIcebergWrite|IcebergWrite)(?:Exec)?\b", final
    )
    return nodes[0] if len(nodes) == 1 else "unknown"


def writes(folder, output):
    expected = dict(
        plain="Spark", release="Spark", split="IcebergWrite", native="CometIcebergWrite"
    )
    result = []
    inputs = read(folder / "4.1.4-plain" / "inputs.json")["tables"]
    for d, job, meta in validate(folder, False, set(), {}):
        rows = lines(d / "writes.jsonl")
        if [(r["schema"], r["trial"]) for r in rows] != [
            (s, i) for s in ("flat", "nested") for i in range(-1, 3)
        ]:
            raise ValueError("Write trials")
        data = metrics(d, meta["app"], [r["group"] for r in rows], output)
        for r in rows:
            if (
                not r["verified"]
                or r["rows"] != 7500000
                or r["source_snapshot"] != inputs[r["schema"]]["snapshot"]
            ):
                raise ValueError(r)
            group = r["group"]
            plan = (d / (group + ".plan")).read_text()
            observed = writer(plan)
            result.append(
                dict(
                    variant=job["variant"],
                    writer=observed,
                    status="OK" if observed == expected[job["variant"]] else "REVIEW",
                    **{k: v for k, v in r.items() if k != "sql"},
                    **data[group],
                )
            )
    csv_file(output / "writes.csv", result)


def drift(folder, output):
    apps = {job["variant"]: meta["app"] for _, job, meta in validate(folder, False, set(), {})}
    d = folder / "4.1.4-plain"
    reads = lines(d / "reads.jsonl")
    cycles = lines(d / "cycles.jsonl")
    if len(cycles) != PARTS or len(reads) != (PARTS + PARTS // 5) * 16:
        raise ValueError("Incomplete cycles")
    rows = []
    payback = []
    for i, c in enumerate(cycles, 1):
        if i != c["cycle"]:
            raise ValueError(c)
        for phase in ["before", "after"] if i % 5 == 0 else ["before"]:
            files = read(d / f"{phase}{i}.json")
            for table in TABLES:
                table_files = list(files[table].values())
                for engine in ENGINES:
                    samples = [
                        r
                        for r in reads
                        if r["engine"] == engine
                        and r["request"]["cycle"] == i
                        and r["request"]["phase"] == phase
                        and r["request"]["table"].endswith("." + table)
                    ]
                    if (
                        [r["request"]["trial"] for r in samples] != [-1, 0, 1, 2]
                        or len({r["request"]["snapshot"] for r in samples}) != 1
                        or any(
                            r["result"] != reads[0]["result"] or r["app"] != apps[engine]
                            for r in samples
                        )
                    ):
                        raise ValueError((i, phase, table, engine))
                    timed = samples[1:]
                    seconds = median(r["seconds"] for r in timed)
                    if seconds != c[phase][engine][table]:
                        raise ValueError("Median changed")
                    lo, hi = quantiles([r["seconds"] for r in timed], n=4, method="inclusive")[::2]
                    rows.append(
                        dict(
                            cycle=i,
                            phase=phase,
                            table=table,
                            engine=engine,
                            seconds=seconds,
                            planning=median(r["planning"] for r in timed),
                            iqr_s=hi - lo,
                            status=read_status(engine, samples),
                            comet=all(r["comet"] for r in samples),
                            native_scan=all(r["native_scan"] for r in samples),
                            files=sum(p["files"] for p in table_files),
                            bytes=sum(p["bytes"] for p in table_files),
                            retained_bytes=c["retained_bytes"],
                        )
                    )
        if i % 5 == 0:
            for engine in ENGINES:
                if (
                    saving(c["before"][engine], c["after"][engine], c["seconds"])
                    != c["savings"][engine]
                ):
                    raise ValueError("Payback changed")
                valid = all(
                    r["status"] == "OK" for r in rows if r["cycle"] == i and r["engine"] == engine
                )
                payback.append(
                    dict(
                        cycle=i,
                        engine=engine,
                        status="OK" if valid else "REVIEW",
                        compaction_s=c["seconds"],
                        **c["savings"][engine],
                    )
                )
    csv_file(output / "payback.csv", payback)
    csv_file(output / "drift.csv", rows)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folders", type=Path, nargs="+")
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    args.out.mkdir(parents=True)
    phase = read(args.folders[0] / "matrix.json")["phase"]
    if phase in ("patch", "scan", "screen"):
        comparisons(args.folders, args.out)
    elif len(args.folders) == 1 and phase in ("etl", "maintenance"):
        {"etl": writes, "maintenance": drift}[phase](args.folders[0], args.out)
    else:
        sys.exit("Choose a query pair, one ETL run or one maintenance run")
