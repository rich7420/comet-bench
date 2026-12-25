import unittest
from pathlib import Path

from maintenance import PARTS, ROWS, check_change, saving
from phase_report import q95, writer
from phases import matrix
from pilot import COMMON, settings


class RehearsalTest(unittest.TestCase):
    def test_matrix(self):
        for phase, slots, apps in [
            ("scan", 32, 4),
            ("scan", 16, 2),
            ("scan", 64, 2),
            ("patch", 32, 8),
        ]:
            pair = matrix(phase, slots, False)
            self.assertEqual(len(pair), apps)
            self.assertEqual(pair[::-1], matrix(phase, slots, True))
        self.assertEqual(len(matrix("etl", 32, False)), 4)

    def test_master_and_jar(self):
        cfg = {**COMMON, "spark.driver.memory": "16g"}
        job = dict(
            spark="4.1.4",
            storage="iceberg",
            comet=True,
            slots=32,
            master="spark://example",
            common=cfg,
            jar="/test/patched.jar",
            phase="patch",
        )
        p = Path("/test")
        cmd = settings(p, p, p, job)
        self.assertEqual(cmd[:4], ["--master", "spark://example", "--driver-memory", "16g"])
        self.assertTrue(cmd[cmd.index("--jars") + 1].endswith(",/test/patched.jar"))
        self.assertNotIn("spark.driver.memory=48g", cmd)
        self.assertIn("--driver-class-path", cmd)
        self.assertEqual(cmd[cmd.index("--driver-class-path") + 1], "/test/patched.jar")

    def test_q95_final_filter(self):
        target = (
            "CometSortMergeJoin [ws_order_number#2], [ws_order_number#3], Inner, "
            "NOT(ws_warehouse_sk#1 = ws_warehouse_sk#4)"
        )
        self.assertEqual(q95(target), "CometSortMergeJoin")
        self.assertEqual(q95(target.split("NOT")[0] + "\n== Initial Plan ==\n" + target), "unknown")
        self.assertEqual(q95(target.replace("Comet", "")), "SortMergeJoin")

    def test_q95_requires_filtered_order_join(self):
        keys = "CometSortMergeJoin [ws_order_number#2L], [ws_order_number#3L], Inner, "
        predicate = "(ws_warehouse_sk#1 = ws_warehouse_sk#4)"
        equality = keys + predicate
        wrong_keys = (
            "CometSortMergeJoin [ws_order_number#2L, ws_warehouse_sk#1], "
            "[ws_order_number#3L, ws_warehouse_sk#4], Inner"
        )
        actual = keys + "NOT " + predicate
        self.assertEqual(q95(actual), "CometSortMergeJoin")
        for bad in (
            equality,
            wrong_keys,
            actual + "\n" + equality,
            actual + "\n" + keys,
            actual + "\n" + actual.replace("Comet", ""),
            actual.replace("#4", "#1"),
            actual.replace("#3L", "#2L"),
            "isFinalPlan=false\n" + actual,
        ):
            with self.subTest(bad=bad):
                self.assertEqual(q95(bad), "unknown")

    def test_consistent_runtime(self):
        from phase_report import check_runtime

        versions = {}
        meta = dict(spark="4.1.4", scala="2.13.17", java="17.0.15")
        check_runtime(meta, versions)
        check_runtime(dict(meta, spark="3.5.10", scala="2.12.20"), versions)
        for other in [dict(meta, scala="2.13.18"), dict(meta, java="17.0.16")]:
            with self.assertRaises(ValueError):
                check_runtime(other, versions)

    def test_nested_adaptive_plan(self):
        from report import operators

        header = "AdaptiveSparkPlan isFinalPlan=true\n+- == Final Plan ==\n"
        nested = (
            "   :- Subquery\n   :  +- AdaptiveSparkPlan isFinalPlan=true\n"
            "         +- == Final Plan ==\n            CometIcebergNativeScan\n"
            "         +- == Initial Plan ==\n"
        )
        join = (
            "SortMergeJoin [ws_order_number#2L], [ws_order_number#3L], Inner, "
            "NOT (ws_warehouse_sk#1 = ws_warehouse_sk#4)"
        )
        plan = header + nested + "            Comet" + join + "\n"
        self.assertEqual(q95(plan), "unknown")
        plan += nested + "            Filter\n   :- " + join + "\n   +- " + join
        plan += "\n+- == Initial Plan ==\n   +- Comet" + join
        self.assertEqual(q95(plan), "SortMergeJoin")
        self.assertEqual(operators("q95", plan)[2:], (False, False, True))
        initial = (
            "SortMergeJoin [cs_item_sk#1], [inv_item_sk#2], Inner, "
            "(inv_quantity_on_hand#3 < cs_quantity#4)"
        )
        only_initial = (
            header + nested + "            " + initial + "\n+- == Initial Plan ==\n   " + initial
        )
        self.assertEqual(operators("q72", only_initial)[:2], ("SortMergeJoin", "unknown"))

    def test_fallback(self):
        plan = "IcebergCommit\n+- IcebergWrite\n== Initial Plan ==\nCometIcebergWrite"
        self.assertEqual(writer(plan), "IcebergWrite")
        self.assertEqual(writer("IcebergCommit\n+- CometIcebergWrite"), "CometIcebergWrite")
        self.assertEqual(writer("AppendData\n+- CometIcebergScan"), "Spark")
        self.assertEqual(writer("CometIcebergWrite"), "unknown")

    def test_changed_partitions(self):
        before = {i: dict(files=512, rows=ROWS) for i in range(1, PARTS + 1)}
        after = {**before, 1: dict(files=4, rows=ROWS)}
        check_change(before, after, [1])
        for bad in ({**after, 2: after[1]}, {**after, 1: dict(files=4, rows=ROWS - 1)}, before):
            with self.assertRaises(ValueError):
                check_change(before, bad, [1])

    def test_control_adjusted_payback(self):
        baseline = dict(compact=10, control=9)
        self.assertEqual(
            saving(baseline, dict(compact=6, control=8), 7), dict(net_seconds=3, reads=3)
        )
        for compact in (9, 10):
            self.assertIsNone(saving(baseline, dict(compact=compact, control=8), 7)["reads"])

    def test_mixed_and_fallback(self):
        import phase_report

        for value in ("unknown", "CometSortMergeJoin|unknown", "SortMergeJoin"):
            self.assertFalse(phase_report.expected_join("patched", value))
        self.assertTrue(phase_report.expected_join("stock", "CometSortMergeJoin"))
        self.assertTrue(phase_report.expected_join("fallback", "SortMergeJoin"))
        self.assertFalse(phase_report.expected_join("fallback", "CometSortMergeJoin"))

    def test_native_read(self):
        import phase_report

        native = dict(comet=True, native_scan=True)
        for row in (dict(comet=True, native_scan=False), dict(comet=False, native_scan=False)):
            self.assertEqual(phase_report.read_status("release", [native, row]), "REVIEW")
        self.assertEqual(phase_report.read_status("release", [native, native]), "OK")

    def test_peer_stops_subprocess(self):
        import subprocess
        import sys

        import pilot

        child = subprocess.Popen(
            [sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True
        )
        try:
            pilot.stop_group(child)
            self.assertLess(child.returncode, 0)
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()

    def test_interrupted_monitor_reaps_child(self):
        import subprocess
        import sys
        import tempfile
        from unittest.mock import patch

        import pilot

        start = subprocess.Popen
        running = []

        def spawn(*args, **kwargs):
            proc = start([sys.executable, "-c", "import time; time.sleep(60)"], **kwargs)
            running.append(proc)
            return proc

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dest = root / "out"
            dest.mkdir()
            job = dict(spark="4.1.4", storage="iceberg", comet=False, slots=32, common=COMMON)
            try:
                with (
                    patch.object(pilot, "check_space"),
                    patch.object(pilot.subprocess, "Popen", side_effect=spawn),
                    patch.object(pilot.shutil, "disk_usage", side_effect=KeyboardInterrupt),
                    self.assertRaises(KeyboardInterrupt),
                ):
                    pilot.launch(root, root, dest, job)
                self.assertIsNotNone(running[0].poll())
                self.assertTrue((dest / "iceberg-4.1.4-plain" / "disk.csv").exists())
            finally:
                for child in running:
                    if child.poll() is None:
                        child.kill()
                        child.wait()

    def test_writer_requires_a_final_operator(self):
        header = "IcebergCommit IcebergWrite(table=target, format=PARQUET)\n"
        native = "      +- !CometIcebergWriteExec [message]\n"
        self.assertEqual(writer(header + native), "CometIcebergWrite")
        for plan in [
            header + "+- Project",
            "Project AppendData",
            header + native + "   +- IcebergWrite",
            header + "+- AdaptiveSparkPlan isFinalPlan=false\n" + native,
            header + "   +- == Initial Plan ==\n" + native,
        ]:
            with self.subTest(plan=plan):
                self.assertEqual(writer(plan), "unknown")
