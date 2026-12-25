"""Add the eight TPC-DS tables the v4 subset lacks, with v4's own generator, seed and Iceberg commit checks.

Runs inside the Spark driver (worker.main, storage "extra8"). Tables go to the same catalog namespace
lake.sf{sf}; stage files and receipts go to a separate root so the v4 receipt set stays unchanged.
"""

import hashlib
import json
import time
from pathlib import Path

import v4
from prepare import digest
from worker import signature, snapshot, write_json

MISSING = ["call_center", "catalog_page", "customer", "income_band", "reason", "ship_mode", "time_dim", "web_page"]
# Row counts in the TPC-DS v4 specification (recorded next to the measured counts, not used as a gate).
SPEC = {
    1000: dict(call_center=42, catalog_page=30000, customer=12000000, income_band=20, reason=65,
               ship_mode=20, time_dim=86400, web_page=3000),
    1: dict(call_center=6, catalog_page=11718, customer=100000, income_band=20, reason=35,
            ship_mode=20, time_dim=86400, web_page=60),
}


def source_extra(home, sf):
    v4.NAMES = MISSING  # v4.schema() parses only the tables in NAMES
    kit = home / "kit/tools"
    info = dict(sf=sf, generator="dsdgen-4.0.0", revision=v4.KIT, seed=100, binary=digest(kit / "dsdgen"),
                index=digest(kit / "tpcds.idx"), schema=v4.schema(home / "TPCDSTables.scala"),
                batches=[[t, 1, [1]] for t in MISSING], set="extra8")
    info["id"] = hashlib.sha256(json.dumps(info).encode()).hexdigest()
    return info


def load_extra8(spark, root, out, job):
    sf = job["sf"]
    home = root.parent
    xroot = Path(job["extra_root"])
    source = source_extra(home, sf)
    if source["id"] != job["source_id"]:
        raise ValueError("extra8 source changed")
    before = {}
    for manifest in ("ready.json", "q95-ready.json"):
        for t, data in json.loads((root / manifest).read_text()).items():
            before[t] = data["snapshot"]
    (xroot / "receipts").mkdir(parents=True, exist_ok=True)
    write_json(xroot / "source.json", source)
    tables, report = {}, {}
    for t in MISSING:
        started = time.monotonic()
        children = v4.stage(xroot, source, t, 1, [1])
        sid = v4.commit(spark, xroot, source, t, children, 1, False)
        receipt = json.loads((xroot / "receipts" / f"{t}-1-1.json").read_text())
        name = f"lake.sf{sf}.{t}"
        files = spark.sql(f"SELECT file_path,file_size_in_bytes,content FROM {name}.files").collect()
        sig = signature(spark.table(name))
        declared = [[k, {"VARCHAR": "string", "BIGINT": "bigint"}.get(v, v)] for k, v in source["schema"][t].items()]
        head = snapshot(spark, name)
        raw_rows = children[0]["tables"][t]["rows"]
        if (
            head != sid
            or receipt["snapshot"] != sid
            or sorted(r[0] for r in files) != sorted(receipt["files"])
            or any(r[2] != 0 for r in files)
            or sum(r[1] for r in files) != receipt["bytes"]
            or sig[1] != receipt["rows"]
            or sig[1] != raw_rows
            or sig[2] != str(receipt["hash_sum"])
            or [list(c) for c in sig[0]] != declared
        ):
            raise ValueError(f"Full table mismatch for {t}")
        tables[t] = dict(source=source["id"], rows=sig[1], hash_sum=sig[2], schema=declared, snapshot=head,
                         file_count=len(files), bytes=receipt["bytes"])
        report[t] = dict(rows=sig[1], raw_rows=raw_rows, spec_rows=SPEC.get(sf, {}).get(t),
                         spec_match=SPEC.get(sf, {}).get(t) == sig[1], seconds=round(time.monotonic() - started, 2))
        print("extra8 validated", t, sig[1], flush=True)
    after = {t: snapshot(spark, f"lake.sf{sf}.{t}") for t in before}
    if after != before:
        raise ValueError(f"Existing tables changed: {[t for t in before if after[t] != before[t]]}")
    write_json(root / "extra8-ready.json", tables)
    write_json(out / "extra8-ready.json", tables)
    write_json(out / "extra8-report.json", dict(source=source["id"], tables=report, existing_unchanged=sorted(before)))
