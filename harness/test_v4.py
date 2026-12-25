import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import v4
from phases import matrix
from prepare import digest
from warehouse import restore
from worker import write_json


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()
        self.source = dict(id="source", sf=1)

    def test_restart_rejects_damaged_parquet(self):
        folder = self.root / "stage/catalog_sales_1_1"
        dest = folder / "1"
        dest.mkdir(parents=True)
        tables = {}
        for name in ("catalog_sales", "catalog_returns"):
            raw = dest / (name + ".dat")
            raw.write_bytes(b"1|\n")
            staged = dest / (name + ".parquet")
            staged.write_bytes(b"original")
            tables[name] = dict(
                file=str(staged),
                bytes=8,
                parquet_sha256=digest(staged),
                rows=1,
                raw_bytes=3,
                sha256=digest(raw),
            )
        record = dict(
            child=1,
            command=[
                "./dsdgen",
                "-scale",
                "1",
                "-RNGSEED",
                "100",
                "-table",
                "catalog_sales",
                "-dir",
                str(dest),
                "-quiet",
                "Y",
            ],
            tables=tables,
        )
        write_json(folder / "staged.json", dict(source="source", children=[record]))
        args = (self.root, self.source, "catalog_sales", 1, [1])
        self.assertEqual(v4.stage(*args), [record])
        staged.write_bytes(b"modified")
        with self.assertRaises(ValueError):
            v4.stage(*args)

    def test_malformed_field_width(self):
        p = self.root / "input.dat"
        p.write_bytes(b"1|2|\n3|4|")
        with self.assertRaises(ValueError):
            v4.raw_stats(p, 2)

    def test_child_coverage(self):
        source = {"id": "one", "sf": 10}
        folder = self.root / "stage" / "inventory_1_4"
        children = []
        for i in range(1, 5):
            d = folder / str(i)
            data = dict(
                file=str(d / "inventory.parquet"),
                rows=3,
                raw_bytes=12,
                bytes=12,
                sha256=str(i) * 64,
            )
            children.append(
                dict(
                    child=i,
                    command=v4.command(d, source, "inventory", 4, i),
                    tables={"inventory": data},
                )
            )

        def check(records):
            return v4.validate_children(
                folder,
                source,
                "inventory",
                4,
                [1, 2, 3, 4],
                dict(source="one", children=records),
                staged=False,
            )

        self.assertEqual(check(children), children)
        for wrong in [children[:-1], children[:3] + [children[0]], children[::-1]]:
            with self.assertRaises(ValueError):
                check(wrong)
        children[2]["command"][-1] = "2"
        with self.assertRaises(ValueError):
            check(children)

    def test_screen(self):
        self.assertEqual(matrix("screen", 32, False), [("4.1.4", "plain"), ("4.1.4", "release")])

    def test_restart_scale(self):
        self.assertEqual(
            list(v4.waves(10))[:4],
            [
                (t, n, list(range(1, n + 1)))
                for t, n in [
                    ("catalog_sales", 4),
                    ("web_sales", 1),
                    ("store_sales", 4),
                    ("inventory", 4),
                ]
            ],
        )

    @patch("warehouse.RESERVE", 0)
    def test_restore_rejects_changes(self):
        dest = self.root / "data"
        src = self.root / "checkpoint"
        src.mkdir()
        p = src / "sample"
        p.write_bytes(b"abcdef")
        info = dict(root=str(dest), files={"sample": dict(bytes=6, sha256=digest(p))})
        (src / "sealed.json").write_text(json.dumps(info))
        with self.assertRaises(ValueError):
            restore(self.root / "other", src)
        p.write_bytes(b"abcdet")
        with self.assertRaises(ValueError):
            restore(dest, src)
        self.assertFalse(dest.exists())
        p.write_bytes(b"abcdef")
        restore(dest, src)
        self.assertEqual((dest / "sample").read_bytes(), b"abcdef")
        with self.assertRaises(FileExistsError):
            restore(dest, src)
