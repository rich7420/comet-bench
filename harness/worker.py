"""Spark driver. Invoked in a separate JVM by pilot.py for each configuration."""

import json
import os
import shutil
import sys
import threading
import time
import uuid
from pathlib import Path

from prepare import sql_text

TABLES = """warehouse item date_dim promotion household_demographics
customer_demographics inventory catalog_sales catalog_returns
store store_sales store_returns""".split()
RESERVE = 200 * 1024**3


def write_json(path, obj):
    partial = path.with_suffix(".partial")
    partial.write_text(json.dumps(obj, default=str, allow_nan=False, indent=2))
    partial.replace(path)


def check_space(root):
    if shutil.disk_usage(root).free < RESERVE:
        raise RuntimeError("Less than 200 GiB free on pilot volume")


def snapshot(spark, name):
    util = spark._jvm.org.apache.iceberg.spark.Spark3Util
    table = util.loadIcebergTable(spark._jsparkSession, name)
    table.refresh()
    return table.currentSnapshot().snapshotId()


def signature(frame):
    from pyspark.sql import functions as F

    hashes = frame.select(F.xxhash64(*frame.columns).cast("decimal(38,0)").alias("h"))
    count, total = hashes.agg(F.count("*"), F.sum("h")).first()
    return [frame.dtypes, count, str(total)]


def load(spark, root, sf, tables_to_load=TABLES, manifest="ready.json"):
    import duckdb
    import duckdb_extension_tpcds

    if duckdb.__version__ != "1.4.4":
        raise ValueError(duckdb.__version__)
    db = root / "source.duckdb"
    source = root / "source.json"
    if not source.exists():
        if db.exists():
            raise ValueError("Incomplete generation. Preserve this home and select another.")
        ext = (
            Path(duckdb_extension_tpcds.__file__).parent
            / "extensions/v1.4.4/tpcds.duckdb_extension"
        )
        start = time.monotonic()
        with duckdb.connect(str(db), config={"threads": 4, "memory_limit": "16GB"}) as con:
            con.execute("LOAD '" + str(ext).replace("'", "''") + "'")
            con.execute(f"CALL dsdgen(sf={sf})")
        write_json(
            source,
            dict(
                sf=sf,
                generator=duckdb.__version__,
                bytes=db.stat().st_size,
                seconds=time.monotonic() - start,
                id=uuid.uuid4().hex,
            ),
        )
    src = json.loads(source.read_text())
    if (src["sf"], src["generator"], src["bytes"]) != (sf, duckdb.__version__, db.stat().st_size):
        raise ValueError("Source changed")
    namespace = f"lake.sf{sf}"
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    tables = {}
    with duckdb.connect(
        str(db), read_only=True, config={"threads": 4, "memory_limit": "16GB"}
    ) as con:
        for t in tables_to_load:
            name = f"{namespace}.{t}"
            checkpoint = root / f"{t}.json"
            if checkpoint.exists():
                saved = json.loads(checkpoint.read_text())
                if saved["source"] != src["id"] or saved["snapshot"] != snapshot(spark, name):
                    raise ValueError(f"Invalid checkpoint {name}")
                tables[t] = saved
                continue
            check_space(root)
            start = time.monotonic()
            path = root / f"{t}-{uuid.uuid4().hex}.parquet"
            rows = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
            con.execute(f"COPY {t} TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(path)])
            staged = spark.read.parquet(path.as_uri())
            staged.createOrReplaceTempView("incoming")
            if not spark.catalog.tableExists(name):
                spark.sql(f"""CREATE TABLE {name} USING iceberg TBLPROPERTIES (
                    'pilot.source'='{src["id"]}', 'format-version'='2',
                    'write.parquet.compression-codec'='zstd',
                    'write.target-file-size-bytes'='134217728') AS SELECT * FROM incoming""")
            owner = spark.sql(f"SHOW TBLPROPERTIES {name} ('pilot.source')").first()[-1]
            if owner != src["id"]:
                raise ValueError(f"Unexpected source for {name}")
            sid = snapshot(spark, name)
            sig = signature(staged)
            if sig[1] != rows or sig != signature(spark.table(name)):
                raise ValueError(f"Incorrect import of {name}")
            files = spark.sql(
                f"SELECT file_path, file_size_in_bytes FROM {name}.files "
                "WHERE content=0 ORDER BY file_path"
            ).collect()
            if not files or snapshot(spark, name) != sid:
                raise ValueError(f"Unstable or empty table {name}")
            tables[t] = dict(
                source=src["id"],
                snapshot=sid,
                rows=rows,
                hash_sum=sig[2],
                schema=sig[0],
                staged_bytes=path.stat().st_size,
                files=[r[0] for r in files],
                bytes=sum(r[1] for r in files),
                seconds=time.monotonic() - start,
            )
            write_json(checkpoint, tables[t])
            path.unlink()
            print("Loaded", t, rows, flush=True)
    write_json(root / manifest, tables)


def measure(spark, job, root, out, meta):
    tables = json.loads((root / "ready.json").read_text())
    if set(tables) != set(TABLES):
        raise ValueError("Missing tables")
    if "q95" in job["queries"]:
        tables.update(json.loads((root / "q95-ready.json").read_text()))
    if job.get("isolate") and (root / "extra8-ready.json").exists():
        tables.update(json.loads((root / "extra8-ready.json").read_text()))
    namespace = f"lake.sf{job['sf']}"
    parquet = job["storage"] == "parquet"
    if parquet:
        for t, data in tables.items():
            spark.read.parquet(*data["files"]).createOrReplaceTempView(t)
    else:
        spark.sql("USE " + namespace)

    def check_snapshots():
        for t, data in tables.items():
            if not parquet and snapshot(spark, namespace + "." + t) != data["snapshot"]:
                raise ValueError(f"Snapshot changed for {t}")

    check_snapshots()
    meta["snapshots"] = {t: data["snapshot"] for t, data in tables.items()}
    meta["adaptive_threshold"] = spark.conf.get("spark.sql.adaptive.autoBroadcastJoinThreshold")
    write_json(out / "meta.json", meta)
    queries = {q: sql_text(root.parent / (q + ".sql")).rstrip(";") for q in job["queries"]}
    for q, text in job.get("override", {}).items():
        queries[q] = text
        (out / f"submitted_{q}.sql").write_text(text)
    with (out / "records.jsonl").open("x") as log:
        for i in range(-job["warmup"], job["repeats"]):
            for q, stmt in queries.items():
                check_space(root)
                label = f"{q}_{i}"
                spark.sparkContext.setJobGroup(label, label)
                limit = job.get("query_timeout") if job.get("isolate") else None
                timer = threading.Timer(limit, spark.sparkContext.cancelJobGroup, args=(label,)) if limit else None
                start = time.perf_counter()
                try:
                    if timer:
                        timer.start()
                    frame = spark.sql(stmt)
                    rows = frame.collect()
                except Exception as exc:
                    from py4j.protocol import Py4JNetworkError

                    if not job.get("isolate") or isinstance(exc, Py4JNetworkError):
                        raise
                    elapsed = time.perf_counter() - start
                    record = dict(query=q, iteration=i, seconds=elapsed, error=(type(exc).__name__ + ": " + str(exc))[:4000],
                                  timeout=bool(limit) and elapsed >= limit)
                    print(json.dumps(record), file=log, flush=True)
                    print(label, "ERROR", elapsed, flush=True)
                    continue
                finally:
                    if timer:
                        timer.cancel()
                elapsed = time.perf_counter() - start
                plan = frame._jdf.queryExecution().executedPlan().toString()
                (out / f"{label}.plan").write_text(plan)
                write_json(out / f"{label}.json", dict(schema=frame.dtypes, rows=rows))
                print(json.dumps(dict(query=q, iteration=i, seconds=elapsed)), file=log, flush=True)
                print(label, elapsed, len(rows), flush=True)
    check_snapshots()


def pregrow_subquery_map(spark, keys=8192):
    jvm = spark._jvm
    cls = jvm.java.lang.Class.forName("org.apache.spark.sql.comet.CometScalarSubquery")
    field = cls.getDeclaredField("subqueryMap")
    field.setAccessible(True)
    m = field.get(None)
    before = m.size()
    for k in range(keys):
        m.put(-1 - k, None)
    for k in range(keys):
        m.remove(-1 - k)
    info = dict(keys=keys, size_before=before, size_after=m.size(), map_class=m.getClass().getName())
    table = jvm.java.lang.Class.forName("java.util.HashMap").getDeclaredField("table")
    table.setAccessible(True)
    info["table_length"] = jvm.java.lang.reflect.Array.getLength(table.get(m))
    if info["size_after"] != before:
        raise ValueError(f"subquery map pregrow left entries: {info}")
    return info


def main():
    from pyspark.sql import SparkSession

    out = Path(sys.argv[1])
    job = json.loads((out / "job.json").read_text())
    root = Path(job["root"])
    spark = SparkSession.builder.getOrCreate()
    try:
        sc = spark.sparkContext
        sc.setLogLevel("WARN")
        plugin = "org.apache.spark.CometPlugin" in sc.getConf().get("spark.plugins", "").split(",")
        if spark.version != job["spark"] or job["comet"] != plugin:
            raise ValueError("Spark version or Comet registration mismatch")
        conf = {
            k: spark.conf.get(k) if k.startswith("spark.sql.") else sc.getConf().get(k)
            for k in job["common"]
        }
        if conf != job["common"]:
            raise ValueError(f"Effective settings changed: {conf}")
        meta = dict(
            app=sc.applicationId,
            master=sc.master,
            spark=spark.version,
            comet=plugin,
            scala=spark._jvm.scala.util.Properties.versionNumberString(),
            java=spark._jvm.java.lang.System.getProperty("java.version"),
            cpus=sorted(os.sched_getaffinity(0)),
            common=conf,
        )
        if plugin and (job.get("pregrow") or job.get("isolate")):
            meta["subquery_map"] = pregrow_subquery_map(spark)
        write_json(out / "meta.json", meta)
        if job["storage"] == "extra8":
            from extra8 import load_extra8

            load_extra8(spark, root, out, job)
        elif job["storage"] == "v4":
            from v4 import load_v4

            load_v4(spark, root, out, job)
        elif "phase" in job:
            from phases import execute

            execute(spark, job, root, out, meta)
        elif job["storage"] == "load":
            load(spark, root, job["sf"])
        else:
            measure(spark, job, root, out, meta)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
