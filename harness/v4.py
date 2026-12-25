"""Generate a frozen, restartable subset of TPC-DS v4 on one Linux host."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

from phases import EXTRA, Q95
from pilot import COMMON, affinity, launch
from prepare import PINS, ROOT, digest, verify
from worker import RESERVE, TABLES, signature, snapshot, write_json

KIT = "12c98350ad3c90c05aef9138822b016d53e0fe7b"
SCALA = "5584d9e4a98e400142e192a5facfe37b8871076bb77ec89cbf4a441addc7ebd1"
WIDTH = int(os.environ.get("V4_WIDTH", "32"))
FACTS = {"catalog_sales": 256, "web_sales": 128, "store_sales": 256, "inventory": 64}
NAMES = TABLES + EXTRA


def schema(path):
    if digest(path) != SCALA:
        raise ValueError("Unexpected TPCDSTables.scala")
    result = {}
    for name, body in re.findall(r'Table\("(\w+)",(.*?)(?=Table\("|\Z)', path.read_text(), re.S):
        if name in NAMES:
            cols = re.findall(
                r"^\s*'(\w+)\s*\.(int|long|string|date|decimal\(\d+,\d+\))", body, re.M
            )
            result[name] = {k: {"long": "BIGINT", "string": "VARCHAR"}.get(t, t) for k, t in cols}
    if set(result) != set(NAMES) or not all(result.values()):
        raise ValueError("Missing v4 fields")
    return result


def waves(sf):
    for table, n in FACTS.items():
        count = n
        if sf == 1:
            count = 4 if table == "inventory" else 1
        elif sf == 10:
            count = 1 if table == "web_sales" else 4
        elif sf == 3000:
            count = 3 * n
        for start in range(1, count + 1, WIDTH):
            yield table, count, list(range(start, min(start + WIDTH, count + 1)))
    for t in NAMES:
        if t not in FACTS and not t.endswith("_returns"):
            yield t, 1, [1]


def raw_stats(file, width):
    h = hashlib.sha256()
    rows = fields = 0
    with file.open("rb") as f:
        while chunk := f.read(4 * 1024**2):
            h.update(chunk)
            rows += chunk.count(b"\n")
            fields += chunk.count(b"|")
    if not rows or fields != width * rows:
        raise ValueError((file, rows, fields, width))
    return dict(raw_bytes=file.stat().st_size, rows=rows, sha256=h.hexdigest())


def command(dest, source, table, n, i):
    cmd = [
        "./dsdgen",
        "-scale",
        str(source["sf"]),
        "-RNGSEED",
        "100",
        "-table",
        table,
        "-dir",
        str(dest),
        "-quiet",
        "Y",
    ]
    if n > 1:
        cmd += ["-parallel", str(n), "-child", str(i)]
    return cmd


def outputs(table):
    if table.endswith("_sales"):
        return [table, table.replace("_sales", "_returns")]
    return [table]


def raw_name(t, i, n):
    return t + (f"_{i}_{n}" if n > 1 else "") + ".dat"


def generate(folder, source, table, n, i):
    import duckdb

    if duckdb.__version__ != "1.4.4":
        raise ValueError(duckdb.__version__)
    dest = folder / str(i)
    dest.mkdir()
    kit = Path(os.environ["PILOT_HOME"]) / "kit/tools"
    cmd = command(dest, source, table, n, i)
    start = time.monotonic()
    subprocess.run(cmd, cwd=kit, check=True)
    generated = {}
    with duckdb.connect(config={"threads": 1, "memory_limit": "1200MB"}) as con:
        for t in outputs(table):
            file = dest / raw_name(t, i, n)
            cols = source["schema"][t]
            info = raw_stats(file, len(cols))
            parquet = dest / (t + ".parquet")
            spec = dict(cols, trailer="VARCHAR")
            stmt = f"""COPY (SELECT * EXCLUDE(trailer) FROM read_csv($1,
                columns={spec},auto_detect=false,delim='|',header=false,quote='',
                escape='',nullstr='',strict_mode=true,parallel=false))
                TO $2 (FORMAT PARQUET,COMPRESSION ZSTD)"""
            con.execute(stmt, [str(file), str(parquet)])
            if (
                con.execute("SELECT count(*) FROM read_parquet(?)", [str(parquet)]).fetchone()[0]
                != info["rows"]
            ):
                raise ValueError(file)
            generated[t] = dict(
                **info,
                file=str(parquet),
                bytes=parquet.stat().st_size,
                parquet_sha256=digest(parquet),
            )
    return dict(child=i, command=cmd, seconds=time.monotonic() - start, tables=generated)


def validate_children(folder, source, table, n, ids, state, *, staged):
    if state["source"] != source["id"] or [r["child"] for r in state["children"]] != ids:
        raise ValueError(folder)
    for child in state["children"]:
        i = child["child"]
        dest = folder / str(i)
        if child["command"] != command(dest, source, table, n, i) or set(child["tables"]) != set(
            outputs(table)
        ):
            raise ValueError(f"Wrong generator invocation or files for {dest}")
        for t, data in child["tables"].items():
            parquet = dest / (t + ".parquet")
            if (
                data["file"] != str(parquet)
                or min(data["rows"], data["raw_bytes"], data["bytes"]) <= 0
                or not re.fullmatch("[0-9a-f]{64}", data["sha256"])
            ):
                raise ValueError(f"Invalid child record for {parquet}")
            if staged:
                raw = dest / raw_name(t, i, n)
                if (
                    parquet.stat().st_size != data["bytes"]
                    or digest(parquet) != data.get("parquet_sha256")
                    or raw.stat().st_size != data["raw_bytes"]
                    or digest(raw) != data["sha256"]
                ):
                    raise ValueError(f"Staged input changed for {parquet}")
    return state["children"]


def stage(root, source, table, n, ids):
    label = f"{table}_{ids[0]}_{ids[-1]}"
    folder = root / "stage" / label
    meta = folder / "staged.json"
    if meta.exists():
        state = json.loads(meta.read_text())
        return validate_children(folder, source, table, n, ids, state, staged=True)
    if folder.exists():
        folder.rename(folder.with_name(label + "-incomplete-" + str(time.time_ns())))
    folder.mkdir(parents=True)
    if shutil.disk_usage(root).free < RESERVE + 400 * 1024**3:
        raise RuntimeError("Insufficient temporary and output space")
    with ThreadPoolExecutor(max_workers=WIDTH) as pool:
        records = list(pool.map(lambda i: generate(folder, source, table, n, i), ids))
    write_json(meta, dict(source=source["id"], children=records))
    return records


def source_info(home, sf):
    kit = home / "kit/tools"
    info = dict(
        sf=sf,
        generator="dsdgen-4.0.0",
        revision=KIT,
        seed=100,
        binary=digest(kit / "dsdgen"),
        index=digest(kit / "tpcds.idx"),
        schema=schema(home / "TPCDSTables.scala"),
        batches=list(waves(sf)),
    )
    info["id"] = hashlib.sha256(json.dumps(info).encode()).hexdigest()
    return info


def batch_info(source, table, children):
    parts = [r["tables"][table] for r in children]
    batch = f"{table}-{children[0]['child']}-{children[-1]['child']}"
    identity = hashlib.sha256(
        (source["id"] + batch + "".join(r["sha256"] for r in parts)).encode()
    ).hexdigest()
    return batch, identity, parts


def commit(spark, root, source, table, children, n, pause):
    name = f"lake.sf{source['sf']}.{table}"
    batch, identity, parts = batch_info(source, table, children)
    marker = root / "receipts" / (batch + ".json")
    frame = spark.read.parquet(*(Path(p["file"]).as_uri() for p in parts))
    if not spark.catalog.tableExists(name):
        frame.createOrReplaceTempView("incoming")
        spark.sql(f"""CREATE TABLE {name} USING iceberg TBLPROPERTIES (
          'pilot.source'='{source["id"]}', 'format-version'='2',
          'write.parquet.compression-codec'='zstd',
          'write.target-file-size-bytes'='134217728') AS SELECT * FROM incoming WHERE false""")
    if spark.sql(f"SHOW TBLPROPERTIES {name} ('pilot.source')").first()[-1] != source["id"]:
        raise ValueError(f"Unrelated table {name}")

    def lookup():
        rows = spark.sql(f"""SELECT snapshot_id,summary['v4_batch'] AS token
            FROM {name}.snapshots WHERE summary['v4_label']='{batch}'""").collect()
        if len(rows) > 1 or (rows and rows[0].token != identity):
            raise ValueError(f"Unexpected commit for {batch}")
        return rows[0].snapshot_id if rows else None

    sid = lookup()
    if marker.exists() and json.loads(marker.read_text())["snapshot"] != sid:
        raise ValueError(f"Commit missing or replaced for {batch}")
    resumed = sid is not None
    if not resumed:
        (
            frame.writeTo(name)
            .option("snapshot-property.v4_batch", identity)
            .option("snapshot-property.v4_label", batch)
            .append()
        )
        sid = lookup()
        if sid is None:
            raise ValueError(f"Missing batch identity {batch}")
    if snapshot(spark, name) != sid:
        raise ValueError(f"Unexpected head for {batch}")
    if pause:
        return sid
    refs = spark.sql(f"""SELECT data_file.file_path,data_file.file_size_in_bytes
      FROM {name}.entries WHERE snapshot_id={sid} AND status=1""").collect()
    if not refs:
        raise ValueError("Missing data files")
    sig = signature(frame)
    if sig[1] != sum(r["rows"] for r in parts) or sig != signature(
        spark.read.parquet(*(r[0] for r in refs))
    ):
        raise ValueError(f"Mismatch on readback of {batch}")
    if source["sf"] in (1, 10):
        from pyspark.sql.types import StringType

        raw = [
            Path(p["file"]).with_name(raw_name(table, child["child"], n)).as_uri()
            for child, p in zip(children, parts, strict=True)
        ]
        parsed = spark.read.csv(
            raw,
            schema=frame.schema.add("_trailer", StringType()),
            sep="|",
            quote="",
            mode="FAILFAST",
            nullValue="",
        )
        if signature(parsed.drop("_trailer")) != sig:
            raise ValueError(f"Independent CSV conversion mismatch for {batch}")
    if snapshot(spark, name) != sid:
        raise ValueError("Concurrent write")
    write_json(
        marker,
        dict(
            batch=batch,
            identity=identity,
            table=table,
            snapshot=sid,
            rows=sig[1],
            hash_sum=sig[2],
            schema=sig[0],
            resumed=resumed,
            files=[r[0] for r in refs],
            bytes=sum(r[1] for r in refs),
        ),
    )
    return sid


def receipts_for(root, source):
    directory = root / "receipts"
    expected = set()
    groups = {t: [] for t in NAMES}
    fingerprints = set()
    for table, n, ids in waves(source["sf"]):
        label = f"{table}_{ids[0]}_{ids[-1]}"
        done = directory / (label + ".done.json")
        expected.add(done)
        children = validate_children(
            root / "stage" / label,
            source,
            table,
            n,
            ids,
            json.loads(done.read_text()),
            staged=False,
        )
        for t in outputs(table):
            batch, identity, parts = batch_info(source, t, children)
            marker = directory / (batch + ".json")
            expected.add(marker)
            receipt = json.loads(marker.read_text())
            if (
                receipt["batch"] != batch
                or receipt["table"] != t
                or receipt["identity"] != identity
                or receipt["rows"] != sum(p["rows"] for p in parts)
                or not receipt["files"]
            ):
                raise ValueError(f"Invalid batch receipt {batch}")
            for p in parts:
                key = t, p["sha256"]
                if key in fingerprints:
                    raise ValueError(f"Duplicate child data for {batch}")
                fingerprints.add(key)
            groups[t].append(receipt)
    if expected != set(directory.glob("*.json")):
        raise ValueError("Unexpected receipt set")
    return groups


def finalize(spark, root, source, *, audit=False):
    if json.loads((root / "source.json").read_text()) != source:
        raise ValueError("Source manifest changed")
    tables = {}
    for table, receipts in receipts_for(root, source).items():
        name = f"lake.sf{source['sf']}.{table}"
        if spark.sql(f"SHOW TBLPROPERTIES {name} ('pilot.source')").first()[-1] != source["id"]:
            raise ValueError(f"Source changed for {table}")
        records = spark.sql(f"""SELECT snapshot_id,summary['v4_label'],summary['v4_batch']
            FROM {name}.snapshots WHERE summary['v4_label'] IS NOT NULL""").collect()
        commits = {(r["snapshot"], r["batch"], r["identity"]) for r in receipts}
        head = snapshot(spark, name)
        if (
            not receipts
            or {tuple(r) for r in records} != commits
            or head != receipts[-1]["snapshot"]
        ):
            raise ValueError(f"Commit mismatch for {table}")
        paths = [p for r in receipts for p in r["files"]]
        files = spark.sql(
            f"SELECT file_path,file_size_in_bytes,content FROM {name}.files"
        ).collect()
        size = sum(r["bytes"] for r in receipts)
        if (
            sorted(paths) != sorted(r[0] for r in files)
            or len(set(paths)) != len(paths)
            or any(r[2] != 0 for r in files)
            or sum(r[1] for r in files) != size
        ):
            raise ValueError(f"File coverage mismatch for {table}")
        count = sum(r["rows"] for r in receipts)
        total = str(sum(int(r["hash_sum"]) for r in receipts))
        sig = signature(spark.table(name))
        declared = [
            [k, {"VARCHAR": "string", "BIGINT": "bigint"}.get(t, t)]
            for k, t in source["schema"][table].items()
        ]
        if (
            sig[1:] != [count, total]
            or [list(c) for c in sig[0]] != declared
            or any(r["schema"] != declared for r in receipts)
            or snapshot(spark, name) != head
        ):
            raise ValueError(f"Full table mismatch for {table}")
        tables[table] = dict(
            source=source["id"],
            rows=count,
            hash_sum=total,
            schema=declared,
            snapshot=head,
            file_count=len(paths),
            bytes=size,
        )
        print("validated", table, count, flush=True)
    for names, filename in [(TABLES, "ready.json"), (EXTRA, "q95-ready.json")]:
        expected = {t: tables[t] for t in names}
        if audit:
            if json.loads((root / filename).read_text()) != expected:
                raise ValueError(f"Manifest mismatch for {filename}")
        else:
            write_json(root / filename, expected)
    return tables


def audit_v4(spark, root, out, job):
    source = json.loads((root / "source.json").read_text())
    if source != json.loads(json.dumps(source_info(root.parent, job["sf"]))):
        raise ValueError("Generator, seed, schema or plan changed")
    tables = finalize(spark, root, source, audit=True)
    write_json(out / "verified.json", dict(source=source["id"], tables=tables))


def load_v4(spark, root, out, job):
    source = job["source"]
    sf = source["sf"]
    if source_info(root.parent, sf)["id"] != source["id"]:
        raise ValueError("Source changed")
    (root / "receipts").mkdir(exist_ok=True)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.sf{sf}")
    for table, n, ids in waves(sf):
        label = f"{table}_{ids[0]}_{ids[-1]}"
        completed = root / "receipts" / (label + ".done.json")
        if completed.exists():
            if json.loads(completed.read_text())["source"] != source["id"]:
                raise ValueError(label)
            continue
        started = time.monotonic()
        children = stage(root, source, table, n, ids)
        for t in children[0]["tables"]:
            sid = commit(spark, root, source, t, children, n, job["pause"])
            if job["pause"]:
                write_json(out / "paused.json", dict(table=t, snapshot=sid))
                return
        write_json(completed, dict(source=source["id"], children=children))
        for child in children:
            for t in child["tables"]:
                folder = root / "stage" / label / str(child["child"])
                parquet = folder / (t + ".parquet")
                raw = folder / raw_name(t, child["child"], n)
                parquet.unlink()
                raw.unlink()
        print(
            datetime.now(UTC).isoformat(),
            label,
            "verified",
            round(time.monotonic() - started, 2),
            flush=True,
        )
    finalize(spark, root, source)


def main(args, home):
    root = home / (f"v4-sf{args.sf}" if args.sf not in (1000, 3000) else f"sf{args.sf}")
    root.mkdir(exist_ok=True)
    PINS["sql"]["q95"] = Q95
    verify(home)
    dest = args.out.resolve()
    dest.mkdir(parents=True)
    source = source_info(home, args.sf)
    if (root / "source.json").exists():
        if json.loads((root / "source.json").read_text()) != json.loads(json.dumps(source)):
            raise ValueError("Use a fresh root for a different generator")
    else:
        write_json(root / "source.json", source)
    if args.pause and args.sf == 1000:
        raise ValueError("Use SF1 or SF10 to rehearse the restart")
    job = dict(
        name=dest.name,
        root=str(root),
        source=source,
        storage="v4",
        spark="4.1.4",
        comet=False,
        slots=int(os.environ.get("V4_SLOTS", "32")),
        cpus=affinity(int(os.environ.get("V4_SLOTS", "32"))),
        common=COMMON,
        pause=args.pause,
        argv=sys.argv,
        code={p.name: digest(p) for p in [*ROOT.glob("*.py"), ROOT / "pins.json"]},
    )
    write_json(dest / "matrix.json", job)
    try:
        launch(home, root, dest, job)
    finally:
        if (root / "receipts").exists():
            shutil.copytree(root / "receipts", dest / "receipts")
    if not args.pause:
        for f in ("source.json", "ready.json", "q95-ready.json"):
            shutil.copy2(root / f, dest / f)
    write_json(
        dest / "complete.json", dict(finished=datetime.now(UTC).isoformat(), pause=args.pause)
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sf", type=int, choices=[1, 10, 1000, 3000], required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--pause", action="store_true")
    home = Path(os.environ["PILOT_HOME"]).resolve()
    with (home / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        main(parser.parse_args(), home)
