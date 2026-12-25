#!/usr/bin/env python3
"""Union of three shuffled outer joins under AQE (the shape of TPC-DS q75).

Prints, for one arm (plain Spark, Comet, or Comet with its union operator off), the
partition count of every shuffle read under the union, the union stage's task count,
and a checksum of the query result.

  gen:  python union_coalesce_repro.py gen  --data DIR
  run:  python union_coalesce_repro.py run  --data DIR --arm spark|comet|comet-nounion \
            [--jar COMET_JAR] --out OUT.json [--query q75|scan_branch] [--log-coalesce-rules]
  cmp:  python union_coalesce_repro.py cmp  OUT1.json OUT2.json ...
"""
import argparse
import hashlib
import json
import sys

# Rows per "sales" table of each union branch; each "returns" table has a tenth as many.
SIZES = {"1": 4_000_000, "2": 1_600_000, "3": 400_000}

QUERIES = {
    # Every leaf under the union is a hash shuffle that AQE can coalesce.
    "q75": """
SELECT g, SUM(x) AS sx, COUNT(*) AS c FROM (
  SELECT s.g AS g, s.v - COALESCE(r.w, 0) AS x FROM s1 s LEFT JOIN r1 r ON s.k = r.k
  UNION ALL
  SELECT s.g, s.v - COALESCE(r.w, 0) FROM s2 s LEFT JOIN r2 r ON s.k = r.k
  UNION ALL
  SELECT s.g, s.v - COALESCE(r.w, 0) FROM s3 s LEFT JOIN r3 r ON s.k = r.k
) u
GROUP BY g
""",
    # Control for the rule logging: one branch is a scan, the case Comet's rule handles.
    "scan_branch": """
SELECT g, SUM(x) AS sx, COUNT(*) AS c FROM (
  SELECT s.g AS g, s.v - COALESCE(r.w, 0) AS x FROM s1 s LEFT JOIN r1 r ON s.k = r.k
  UNION ALL
  SELECT g, v AS x FROM s3
) u
GROUP BY g
""",
}

COMMON_CONF = {
    "spark.ui.enabled": "false",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    # Respect the advisory size instead of spark.default.parallelism.
    "spark.sql.adaptive.coalescePartitions.parallelismFirst": "false",
    "spark.sql.adaptive.coalescePartitions.minPartitionSize": "1k",
    "spark.sql.shuffle.partitions": "200",
    # Sort-merge joins over hash shuffles, as in q75's sales/returns joins.
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
}

COMET_CONF = {
    "spark.plugins": "org.apache.spark.CometPlugin",
    "spark.shuffle.manager": "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager",
    "spark.comet.shuffle.enabled": "true",
    "spark.memory.offHeap.enabled": "true",
    "spark.memory.offHeap.size": "2g",
    "spark.comet.explainFallback.enabled": "true",
}


def session(master, conf):
    from pyspark.sql import SparkSession

    b = SparkSession.builder.master(master).appName("q75-union-repro")
    for k, v in conf.items():
        b = b.config(k, v)
    return b.getOrCreate()


def gen(args):
    spark = session(args.master, {"spark.ui.enabled": "false"})
    for i, n in SIZES.items():
        spark.range(0, n, 1, 4).selectExpr(
            "id AS k", "CAST(id % 97 AS INT) AS g", "(id * 7919) % 100003 AS v"
        ).write.mode("overwrite").parquet(f"{args.data}/s{i}")
        spark.range(0, n // 10, 1, 4).selectExpr(
            "id * 10 AS k", "(id * 31) % 1009 AS w"
        ).write.mode("overwrite").parquet(f"{args.data}/r{i}")
    spark.stop()


def seq(s):
    return [s.apply(i) for i in range(s.size())]


def cls(node):
    return node.getClass().getSimpleName()


def walk(node, fn):
    """Visit every node of the final plan, going into query stages."""
    fn(node)
    if cls(node).endswith("QueryStageExec"):
        walk(node.plan(), fn)
    for c in seq(node.children()):
        walk(c, fn)


def stage_bytes(stage):
    stats = stage.mapStats()
    if stats.isEmpty():
        return None
    return int(sum(stats.get().bytesByPartitionId()))


def reads_below(node):
    """Shuffle reads under `node`, not going into the query stages they read."""
    out = []

    def rec(n):
        c = cls(n)
        if c == "AQEShuffleReadExec":
            st = n.child()
            specs = seq(n.partitionSpecs())
            starts = [s.startReducerIndex() if cls(s) == "CoalescedPartitionSpec" else None
                      for s in specs]
            out.append({
                "read": c,
                "shuffle_stage_id": st.id(),
                "partitions": len(specs),
                "spec_start_indices": starts,
                "coalesced": n.isCoalescedRead(),
                "skew_split": n.hasSkewedPartition(),
                "local": n.isLocalRead(),
                "shuffle_class": cls(st.shuffle()),
                "pre_shuffle_partitions": st.shuffle().numPartitions(),
                "map_output_bytes": stage_bytes(st),
            })
            return
        if c == "ShuffleQueryStageExec":
            out.append({
                "read": "direct (no AQEShuffleReadExec)",
                "shuffle_stage_id": n.id(),
                "partitions": n.shuffle().numPartitions(),
                "shuffle_class": cls(n.shuffle()),
                "map_output_bytes": stage_bytes(n),
            })
            return
        if c.endswith("QueryStageExec"):
            out.append({"read": c, "stage_id": n.id()})
            return
        for ch in seq(n.children()):
            rec(ch)

    rec(node)
    return out


def contains(node, pred):
    found = []
    walk(node, lambda n: found.append(n) if pred(n) else None)
    return bool(found)


def run(args):
    conf = dict(COMMON_CONF)
    conf["spark.sql.adaptive.advisoryPartitionSizeInBytes"] = args.advisory
    if args.log_coalesce_rules:
        # Log every plan change made by Spark's or Comet's coalescing rule, at WARN.
        conf["spark.sql.planChangeLog.level"] = "WARN"
        conf["spark.sql.planChangeLog.rules"] = (
            "org.apache.spark.sql.execution.adaptive.CoalesceShufflePartitions,"
            "org.apache.comet.rules.CometCoalesceShufflePartitions")
        conf["spark.sql.planChangeLog.batches"] = "none"
    if args.arm != "spark":
        if not args.jar:
            sys.exit("--jar is required for the Comet arms")
        conf.update(COMET_CONF)
        conf["spark.driver.extraClassPath"] = args.jar
        conf["spark.executor.extraClassPath"] = args.jar
        conf["spark.comet.exec.union.enabled"] = "false" if args.arm == "comet-nounion" else "true"
    spark = session(args.master, conf)
    sc = spark.sparkContext
    jvm = spark._jvm

    for name in ("s1", "r1", "s2", "r2", "s3", "r3"):
        spark.read.parquet(f"{args.data}/{name}").createOrReplaceTempView(name)

    group = f"q75-union-{args.arm}"
    sc.setJobGroup(group, group)
    df = spark.sql(QUERIES[args.query])
    rows = sorted((r["g"], r["sx"], r["c"]) for r in df.collect())

    aqe = df._jdf.queryExecution().executedPlan()
    final = aqe.executedPlan() if cls(aqe) == "AdaptiveSparkPlanExec" else aqe
    plan_text = aqe.toString()

    node_classes = set()
    walk(final, lambda n: node_classes.add(cls(n)))

    unions = []

    def find_union(n):
        if cls(n) in ("UnionExec", "CometUnionExec"):
            branches = [reads_below(ch) for ch in seq(n.children())]
            unions.append({"union_class": cls(n), "branches": branches})

    walk(final, find_union)

    # The shuffle stage whose map side contains the union: its mapper count is the
    # number of tasks of the union stage.
    union_stages = []

    def find_union_stage(n):
        if cls(n) == "ShuffleQueryStageExec" and contains(
            n.plan(), lambda m: cls(m) in ("UnionExec", "CometUnionExec")
        ):
            union_stages.append({
                "stage_id": n.id(),
                "shuffle_class": cls(n.shuffle()),
                "num_mappers": n.shuffle().numMappers(),
            })

    walk(final, find_union_stage)

    tracker = sc.statusTracker()
    stages = []
    for jid in sorted(tracker.getJobIdsForGroup(group)):
        info = tracker.getJobInfo(jid)
        for sid in sorted(info.stageIds):
            si = tracker.getStageInfo(sid)
            if si is not None:
                stages.append({"job": jid, "stage": sid, "num_tasks": si.numTasks,
                               "completed": si.numCompletedTasks, "failed": si.numFailedTasks})

    def comet_attr(name):
        try:
            return getattr(jvm.org.apache.comet.package, name)()
        except Exception as e:  # noqa: BLE001
            return f"unavailable: {type(e).__name__}"

    result_json = json.dumps(rows, separators=(",", ":"))
    out = {
        "arm": args.arm,
        "query": args.query,
        "spark_version": spark.version,
        "java_version": jvm.java.lang.System.getProperty("java.version"),
        "comet_version": comet_attr("COMET_VERSION") if args.arm != "spark" else None,
        "comet_revision": comet_attr("COMET_REVISION") if args.arm != "spark" else None,
        "jar": args.jar if args.arm != "spark" else None,
        "conf_effective": {k: spark.conf.get(k, None) for k in sorted(conf)},
        "shuffle_manager_effective": sc.getConf().get("spark.shuffle.manager", None),
        "final_plan_node_classes": sorted(node_classes),
        "unions": unions,
        "union_stage": union_stages,
        "stages": stages,
        "result_rows": len(rows),
        "result_sha256": hashlib.sha256(result_json.encode()).hexdigest(),
        "result_total_count": sum(r[2] for r in rows),
        "result_total_sum": sum(r[1] for r in rows),
    }
    with open(args.out, "w") as f:
        json.dump(out, f, indent=1)
    with open(args.out.replace(".json", ".plan.txt"), "w") as f:
        f.write(plan_text)
    with open(args.out.replace(".json", ".rows.json"), "w") as f:
        f.write(result_json)

    print(f"== arm={args.arm} query={args.query} spark={out['spark_version']} comet={out['comet_version']} "
          f"rev={out['comet_revision']}")
    for u in unions:
        parts = ["/".join(str(r.get("partitions")) for r in b) for b in u["branches"]]
        total = sum(b[0].get("partitions") or 0 for b in u["branches"] if b)
        print(f"{u['union_class']}: reads per branch {' | '.join(parts)}; "
              f"union output partitions (sum of branch reads) = {total}")
        layouts = {json.dumps(r.get("spec_start_indices")) for b in u["branches"] for r in b}
        print(f"  distinct coalesced layouts among the {sum(len(b) for b in u['branches'])} "
              f"reads: {len(layouts)}")
        for i, b in enumerate(u["branches"]):
            print(f"  branch {i}: map output bytes per read "
                  f"{[r.get('map_output_bytes') for r in b]}")
    for s in union_stages:
        print(f"union stage: shuffle stage {s['stage_id']} ({s['shuffle_class']}), "
              f"tasks (numMappers) = {s['num_mappers']}")
    print("tasks of stages that ran (skipped stages left out):",
          [s["num_tasks"] for s in stages if s["completed"] > 0])
    print(f"result: {out['result_rows']} rows, count={out['result_total_count']}, "
          f"sum={out['result_total_sum']}, sha256={out['result_sha256']}")
    spark.stop()


def cmp(args):
    outs = [json.load(open(p)) for p in args.files]
    shas = {o["result_sha256"] for o in outs}
    for o in outs:
        print(f"{o['arm']:>14} comet={o['comet_version']} sha256={o['result_sha256']}")
    print("results identical across arms:", len(shas) == 1)
    sys.exit(0 if len(shas) == 1 else 1)


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("gen")
    g.add_argument("--data", required=True)
    g.add_argument("--master", default="local[4]")
    r = sub.add_parser("run")
    r.add_argument("--data", required=True)
    r.add_argument("--arm", choices=["spark", "comet", "comet-nounion"], required=True)
    r.add_argument("--jar")
    r.add_argument("--out", required=True)
    r.add_argument("--master", default="local[4]")
    r.add_argument("--advisory", default="1m")
    r.add_argument("--log-coalesce-rules", action="store_true")
    r.add_argument("--query", choices=sorted(QUERIES), default="q75")
    c = sub.add_parser("cmp")
    c.add_argument("files", nargs="+")
    args = p.parse_args()
    {"gen": gen, "run": run, "cmp": cmp}[args.cmd](args)


if __name__ == "__main__":
    main()
