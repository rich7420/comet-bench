"""Validate the complete matrix before reporting per-query observations."""

import argparse
import csv
import json
import math
import re
import sys
from pathlib import Path
from statistics import median, quantiles

from pilot import COMMON, cells, label, specification
from prepare import PINS
from worker import TABLES

TARGETS = {
    "q50": (
        "ss_ticket_number",
        "sr_ticket_number",
        "ss_item_sk",
        "sr_item_sk",
        "ss_customer_sk",
        "sr_customer_sk",
    ),
    "q72": ("cs_item_sk", "inv_item_sk", "inv_quantity_on_hand", "cs_quantity"),
}
JOIN = re.compile(r"\b(?:Comet)?(?:BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin)\b")


def read(path):
    return json.loads(path.read_text())


def target(q, plan):
    if q not in TARGETS:
        return ""
    hits = [
        m[0]
        for line in plan.splitlines()
        if (m := JOIN.search(line)) and all(k in line for k in TARGETS[q])
    ]
    if len(hits) != 1:
        return "unknown"
    if q == "q72" and not re.search(
        r"\b" + hits[0] + r" \[cs_item_sk#\d+L?\], \[inv_item_sk#\d+L?\], Inner, "
        r"\((?:cast\(inv_quantity_on_hand#\d+L? as bigint\)|inv_quantity_on_hand#\d+L?)"
        r" < cs_quantity#\d+L?\)\s*$",
        plan,
        re.M,
    ):
        return "unknown"
    return hits[0]


def outer_plans(plan):
    """Return the outer final and initial trees, omitting embedded AQE subplans."""
    final, initial = [], []
    current = final
    nested = None
    for line in plan.splitlines():
        depth = re.match(r"(?:[ :|]  )*", line).end()
        if nested is not None and depth > nested:
            continue
        nested = None
        marker = re.fullmatch(r"(?:\+- |:- )?== (Initial|Final) Plan ==", line[depth:])
        if marker:
            if depth:
                nested = depth
            elif marker[1] == "Initial":
                current = initial
        else:
            current.append(line)
    return "\n".join(final), "\n".join(initial)


def operators(q, plan):
    final, initial = outer_plans(plan)
    valid = bool(final.strip()) and "isFinalPlan=false" not in final
    native = bool(re.search(r"\bComet[A-Z]", final))
    return (
        target(q, initial),
        target(q, final) if valid else "unknown",
        native,
        "CometIceberg" in final,
        valid,
    )


def same(a, b):
    if type(a) is not type(b):
        return False
    if isinstance(a, list):
        return len(a) == len(b) and all(same(x, y) for x, y in zip(a, b, strict=True))
    if isinstance(a, float):
        return math.isclose(a, b, rel_tol=1e-8, abs_tol=1e-10)
    return a == b


def observations(folder, job, expected):
    records = [json.loads(s) for s in (folder / "records.jsonl").read_text().splitlines()]
    order = [(q, i) for i in range(-job["warmup"], job["repeats"]) for q in job["queries"]]
    if [(r["query"], r["iteration"]) for r in records] != order:
        raise ValueError(f"Missing or reordered executions in {folder}")
    times = {q: [] for q in job["queries"]}
    plans = {q: set() for q in job["queries"]}
    for r in records:
        q, i, elapsed = r["query"], r["iteration"], r["seconds"]
        if not math.isfinite(elapsed) or elapsed <= 0:
            raise ValueError("Invalid duration")
        tag = f"{q}_{i}"
        result = read(folder / f"{tag}.json")
        ref = expected.setdefault(q, result)
        if ref["schema"] != result["schema"] or not same(ref["rows"], result["rows"]):
            raise ValueError(f"Result mismatch for {folder}/{tag}")
        info = operators(q, (folder / f"{tag}.plan").read_text())
        if not job["comet"] and info[2]:
            raise ValueError(f"Comet in plain Spark plan for {folder}/{tag}")
        if i >= 0:
            times[q].append(elapsed)
            plans[q].add(info)

    for q, values in times.items():
        kinds = plans[q]
        initial, final, native, scan, valid = zip(*kinds, strict=True)
        count = len(expected[q]["rows"])
        if not count:
            status = "EMPTY"
        elif not all(valid) or "unknown" in final or (job["comet"] and not all(native)):
            status = "CHECK_PLAN"
        elif len(set(zip(final, scan, strict=True))) > 1:
            status = "PLAN_CHANGED"
        elif job["name"] in ("smoke", "check"):
            status = "SMOKE"
        else:
            status = "OK"
        spread = ""
        if len(values) > 1:
            low, _, high = quantiles(values, n=4, method="inclusive")
            spread = high - low
        yield dict(
            query=q,
            storage=job["storage"],
            spark=job["spark"],
            comet=job["comet"],
            rows=count,
            status=status,
            timed=len(values),
            median_s=median(values),
            iqr_s=spread,
            max_s=max(values),
            initial_join="|".join(sorted(set(initial))),
            final_join="|".join(sorted(set(final))),
            native_scan=all(scan),
        )


def validate(folder, expected, versions, apps):
    read(folder / "complete.json")
    m = read(folder / "matrix.json")
    name = m["name"]
    spec = specification(name, m["sf"])
    if tuple(m[k] for k in ("sf", "queries", "warmup", "repeats")) != spec:
        raise ValueError("Incorrect pass specification")
    if m["pins"] != PINS or m["common"] != COMMON or list(map(tuple, m["cells"])) != cells(name):
        raise ValueError("Wrong pins, settings or matrix order")
    data = read(folder / "ready.json")
    if set(data) != set(TABLES):
        raise ValueError("Incomplete snapshot set")
    snapshots = {t: v["snapshot"] for t, v in data.items()}
    base = {k: v for k, v in m.items() if k not in ("cells", "started", "argv", "platform")}
    rows = {}
    for storage, spark, comet in cells(name):
        d = folder / label(storage, spark, comet)
        job = read(d / "job.json")
        meta = read(d / "meta.json")
        if (
            job != dict(**base, storage=storage, spark=spark, comet=comet)
            or read(d / "exit.json")["code"]
        ):
            raise ValueError(f"Unexpected job or failed process in {d}")
        if meta["app"] in apps:
            raise ValueError(f"Repeated application in {d}")
        apps.add(meta["app"])
        runtime = (meta["scala"], meta["java"])
        if (
            versions.setdefault(spark, runtime) != runtime
            or not meta["java"].startswith("17.")
            or not meta["scala"].startswith("2.12." if spark.startswith("3.") else "2.13.")
        ):
            raise ValueError(f"Wrong runtime in {d}")
        if (
            meta["spark"] != spark
            or meta["comet"] != comet
            or meta["common"] != COMMON
            or meta["snapshots"] != snapshots
            or meta["cpus"] != m["cpus"]
            or len(m["cpus"]) != m["slots"]
            or meta["master"] != f"local[{m['slots']}]"
            or meta["adaptive_threshold"] is not None
        ):
            raise ValueError(f"Unexpected effective settings or snapshots in {d}")
        for row in observations(d, job, expected):
            rows[row["query"], storage, spark, comet] = row
    return {**base, "data": data, "platform": m["platform"]}, rows


def decision(x, y):
    if x == "" or y == "":
        return "INCONCLUSIVE"
    if min(x, y) > 1.10:
        return "INVESTIGATE"
    return "BELOW_THRESHOLD_OR_MIXED"


def report(folders):
    expected, versions, apps = {}, {}, set()
    passes = [validate(p, expected, versions, apps) for p in folders]
    names = [meta.pop("name") for meta, _ in passes]
    if names in (["smoke"], ["check"], ["controls"]):
        return list(passes[0][1].values())
    if names != ["forward", "reverse"] or passes[0][0] != passes[1][0]:
        raise ValueError("Need matched forward and reverse passes")
    result = []
    for key in passes[0][1]:
        q, storage, spark, comet = key
        if not comet:
            continue
        summary = dict(sf=passes[0][0]["sf"], query=q, spark=spark)
        for name, (_, rows) in zip(names, passes, strict=True):
            on = rows[key]
            off = rows[q, storage, spark, False]
            eligible = on["status"] == off["status"] == "OK"
            summary[name] = on["median_s"] / off["median_s"] if eligible else ""
            for engine, r in (("plain", off), ("comet", on)):
                for k in (
                    "status",
                    "median_s",
                    "iqr_s",
                    "initial_join",
                    "final_join",
                    "native_scan",
                ):
                    summary[f"{name}_{engine}_{k}"] = r[k]
        summary["decision"] = decision(summary["forward"], summary["reverse"])
        summary["plan_changed"] = any(
            summary[f"forward_{e}_{k}"] != summary[f"reverse_{e}_{k}"]
            for e in ("plain", "comet")
            for k in ("final_join", "native_scan")
        )
        result.append(summary)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folders", nargs="+", type=Path)
    rows = report(parser.parse_args().folders)
    writer = csv.DictWriter(sys.stdout, fieldnames=rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
