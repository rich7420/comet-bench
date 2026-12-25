import json
import tempfile
import unittest
from pathlib import Path

from pilot import COMMON, PASSES, cells, label, specification
from prepare import PINS, sql_text
from report import decision, operators, read, report
from stages import summarize
from worker import TABLES, write_json

JOIN = {
    "q72": (
        "SortMergeJoin [cs_item_sk#1], [inv_item_sk#2], Inner, "
        "(inv_quantity_on_hand#3 < cs_quantity#4)"
    ),
    "q50": (
        "BroadcastHashJoin ss_ticket_number sr_ticket_number "
        "ss_item_sk sr_item_sk ss_customer_sk sr_customer_sk"
    ),
}


def fixture(folder, name):
    sf, queries, warmup, repeats = PASSES[name]
    folder.mkdir()
    base = dict(
        name=name,
        sf=sf,
        queries=queries,
        warmup=warmup,
        repeats=repeats,
        pins=PINS,
        common=COMMON,
        cpus=list(range(32)),
        slots=32,
    )
    write_json(folder / "matrix.json", dict(**base, cells=cells(name), platform="linux"))
    write_json(folder / "complete.json", {"finished": "done"})
    snapshots = {t: n for n, t in enumerate(TABLES, 1)}
    write_json(folder / "ready.json", {k: dict(snapshot=v) for k, v in snapshots.items()})
    for storage, spark, comet in cells(name):
        d = folder / label(storage, spark, comet)
        d.mkdir()
        job = dict(**base, storage=storage, spark=spark, comet=comet)
        write_json(d / "job.json", job)
        write_json(d / "exit.json", {"code": 0})
        write_json(
            d / "meta.json",
            dict(
                app=name + d.name,
                spark=spark,
                comet=comet,
                java="17.0.1",
                scala="2.12.1" if spark[0] == "3" else "2.13.2",
                master="local[32]",
                common=COMMON,
                cpus=base["cpus"],
                snapshots=snapshots,
                adaptive_threshold=None,
            ),
        )
        with (d / "records.jsonl").open("w") as out:
            for i in range(-warmup, repeats):
                for q in queries:
                    elapsed = 100 if i < 0 else (1.2 if comet else 1)
                    print(json.dumps(dict(query=q, iteration=i, seconds=elapsed)), file=out)
                    tag = f"{q}_{i}"
                    plan = ("Comet" if comet else "") + JOIN.get(q, "Project")
                    (d / f"{tag}.plan").write_text("AdaptiveSparkPlan isFinalPlan=true\n" + plan)
                    write_json(
                        d / f"{tag}.json",
                        dict(schema=[["x", "int"]], rows=[] if q == "q17" else [[1]]),
                    )
    return folder


class ReporterTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def pair(self):
        return [fixture(self.root / n, n) for n in ("forward", "reverse")]

    def test_sizes(self):
        self.assertEqual(
            [len(cells(n)) * len(q) * (w + r) for n, (_, q, w, r) in PASSES.items()],
            [35, 24, 48, 32, 32],
        )
        self.assertEqual(cells("forward"), cells("reverse")[::-1])
        self.assertEqual(specification("forward", 10), (10, ["q72", "q50"], 1, 3))
        self.assertEqual(specification("reverse")[0], 100)
        with self.assertRaises(ValueError):
            specification("controls", 10)

    def test_changed_sql(self):
        sql = self.root / "q72.sql"
        sql.write_text("SELECT 1")
        with self.assertRaisesRegex(ValueError, "q72.sql"):
            sql_text(sql)

    def test_smoke_and_cross_storage(self):
        smoke = fixture(self.root / "sf1", "smoke")
        rows = report([smoke])
        self.assertEqual(len(rows), 35)
        self.assertEqual(sum(r["status"] == "EMPTY" for r in rows), 7)
        self.assertTrue(all("decision" not in r for r in rows))
        bad = smoke / "parquet-4.3.0-plain" / "q72_0.json"
        write_json(bad, {**read(bad), "rows": [[2]]})
        with self.assertRaisesRegex(ValueError, "Result mismatch"):
            report([smoke])

    def test_orders(self):
        pair = self.pair()
        for row in report(pair):
            self.assertEqual(row["decision"], "INVESTIGATE")
            self.assertEqual(row["forward"], 1.2)
        with self.assertRaises(ValueError):
            report(pair[::-1])
        self.assertEqual(decision(1.10, 1.3), "BELOW_THRESHOLD_OR_MIXED")
        self.assertEqual(decision(1.1000001, 1.3), "INVESTIGATE")
        self.assertEqual(decision("", 1.3), "INCONCLUSIVE")

    def test_incomplete_second_pass(self):
        pair = self.pair()
        cell = pair[1] / "iceberg-3.5.10-comet"
        for file, keys in [
            ("meta.json", ["snapshots", "store"]),
            ("job.json", ["pins", "sql", "q72"]),
        ]:
            p = cell / file
            original = p.read_text()
            obj = read(p)
            node = obj
            for k in keys[:-1]:
                node = node[k]
            del node[keys[-1]]
            write_json(p, obj)
            with self.assertRaises(ValueError):
                report(pair)
            p.write_text(original)
        p = cell / "records.jsonl"
        p.write_text("\n".join(p.read_text().splitlines()[1:]))
        with self.assertRaisesRegex(ValueError, "Missing"):
            report(pair)

    def test_final_joins(self):
        self.assertEqual(operators("q72", JOIN["q72"].replace("<", "="))[1], "unknown")
        for q, join in JOIN.items():
            plan = "Comet" + join + "\n== Initial Plan ==\n" + join
            self.assertEqual(operators(q, plan)[:2], (join.split()[0], "Comet" + join.split()[0]))
            self.assertEqual(operators(q, join + "\n" + join)[1], "unknown")
            self.assertEqual(operators(q, "isFinalPlan=false\n" + join)[1], "unknown")
        pair = self.pair()
        for i in range(3):
            path = pair[1] / "iceberg-4.1.4-comet" / f"q72_{i}.plan"
            path.write_text("CometProject\n== Initial Plan ==\n" + JOIN["q72"])
        rows = report(pair)
        self.assertEqual(sum(r["decision"] == "INCONCLUSIVE" for r in rows), 1)

    def test_stage_attempts(self):
        stage = {"Stage ID": 1, "Stage Attempt ID": 0}
        events = [
            {"Event": "SparkListenerApplicationStart", "App ID": "local-1"},
            {
                "Event": "SparkListenerStageSubmitted",
                "Stage Info": stage,
                "Properties": {"spark.jobGroup.id": "q72_0"},
            },
            {
                "Event": "SparkListenerTaskEnd",
                **stage,
                "Task End Reason": {"Reason": "Success"},
                "Task Metrics": {
                    "Executor CPU Time": 10,
                    "Memory Bytes Spilled": 1,
                    "Disk Bytes Spilled": 2,
                    "Shuffle Read Metrics": {"Local Bytes Read": 3, "Remote Bytes Read": 4},
                    "Shuffle Write Metrics": {"Shuffle Bytes Written": 5},
                },
            },
            {"Event": "SparkListenerApplicationEnd"},
        ]
        rows = summarize(events, "local-1", {"q72_0"})
        self.assertEqual(rows[0]["shuffle_read_bytes"], 7)
        with self.assertRaises(ValueError):
            summarize(events[:-1], "local-1", {"q72_0"})
        del events[2]["Task Metrics"]
        events[2]["Task Info"] = {"Task ID": 87}
        events[2]["Task End Reason"]["Reason"] = "TaskKilled"
        with self.assertRaisesRegex(ValueError, "task 87 in stage 1"):
            summarize(events, "local-1", {"q72_0"})
