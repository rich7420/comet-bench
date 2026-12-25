"""Iceberg preparation and ETL exercises. Run inside the Spark driver."""

import json
import shutil
import time

from worker import RESERVE, check_space, signature, snapshot, write_json


def namespace(job):
    import hashlib

    return "lake.bench_" + hashlib.sha256(job["name"].encode()).hexdigest()[:16]


def shard(spark, job, root, out):
    import duckdb

    ns = namespace(job)
    fresh = job["variant"] == "pause"
    if fresh:
        spark.sql(f"CREATE NAMESPACE {ns}")
    else:
        previous = out.parent / "4.1.4-pause"
        if (
            json.loads((previous / "meta.json").read_text())["app"]
            == spark.sparkContext.applicationId
        ):
            raise ValueError("Expected a new JVM")
    base = json.loads((root / "ready.json").read_text())
    pairs = (("store_sales", "ss_ticket_number"), ("store_returns", "sr_ticket_number"))
    history = []
    with duckdb.connect(str(root / "source.duckdb"), read_only=True, config={"threads": 4}) as db:
        for i in range(4):
            for table, key in pairs:
                name = f"{ns}.{table}"
                check_space(root)
                predicate = f"{key} % 4 = {i}"
                file = root / f"{ns}-{table}-{i}.parquet"
                if not file.exists():
                    db.execute(
                        f"COPY (SELECT * FROM {table} WHERE {predicate}) "
                        "TO ? (FORMAT PARQUET, COMPRESSION ZSTD)",
                        [str(file)],
                    )
                size = file.stat().st_size
                projected = max(4 * size, sum(base[t]["bytes"] for t, _ in pairs)) + 2 * size
                if shutil.disk_usage(root).free < RESERVE + projected:
                    raise RuntimeError("Insufficient space including shard and warehouse")
                staged = spark.read.parquet(file.as_uri())
                staged.createOrReplaceTempView("incoming")
                if not spark.catalog.tableExists(name):
                    spark.sql(
                        f"CREATE TABLE {name} USING iceberg AS SELECT * FROM incoming WHERE false"
                    )
                resumed = not fresh and i == 0 and table == "store_sales"
                if not resumed:
                    spark.sql(f"INSERT INTO {name} SELECT * FROM incoming").collect()
                sid = snapshot(spark, name)
                state = dict(
                    table=table,
                    shard=i,
                    snapshot=sid,
                    bytes=size,
                    projected=projected,
                    resumed=resumed,
                )
                if fresh:
                    write_json(out / "interrupted.json", state)
                    return
                if (
                    resumed
                    and json.loads((previous / "interrupted.json").read_text())["snapshot"] != sid
                ):
                    raise ValueError("Snapshot changed during restart")
                sig = signature(staged)
                if (
                    sig != signature(spark.table(name).where(predicate))
                    or snapshot(spark, name) != sid
                ):
                    raise ValueError(state)
                history.append(dict(**state, signature=sig))
                write_json(out / "shards.json", history)
                file.unlink()
    totals = {}
    for table, _ in pairs:
        name = f"{ns}.{table}"
        sig = signature(spark.table(name))
        if sig[1:] != [base[table]["rows"], base[table]["hash_sum"]]:
            raise ValueError("Whole table mismatch")
        totals[table] = dict(signature=sig, snapshot=snapshot(spark, name))
    write_json(out / "totals.json", totals)


def run(spark, job, root, out):
    if job["phase"] == "shard":
        shard(spark, job, root, out)
    elif job["phase"] == "etl":
        etl(spark, job, root, out)
    else:
        from maintenance import maintain

        maintain(spark, job, root, out)


PREDICATE = "id % 4 <> 0"


def etl_inputs(spark, root, ns, out):
    import duckdb

    source = json.loads((root / "ready.json").read_text())["store_sales"]
    if snapshot(spark, "lake.sf100.store_sales") != source["snapshot"]:
        raise ValueError("Unexpected SF100 source")
    spark.sql(f"CREATE NAMESPACE {ns}")
    sample = root / f"{ns}.parquet"
    sql = """SELECT row_number() OVER () AS id, ss_ticket_number AS k, ss_item_sk AS item,
        ss_quantity AS qty, ss_customer_sk AS customer, ss_sales_price AS price
        FROM (SELECT * FROM store_sales LIMIT 10000000)"""
    with duckdb.connect(str(root / "source.duckdb"), read_only=True, config={"threads": 1}) as db:
        db.execute(f"COPY ({sql}) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(sample)])
    spark.read.parquet(sample.as_uri()).createOrReplaceTempView("sample")
    spark.sql(f"""CREATE TABLE {ns}.flat USING iceberg AS
        SELECT /*+ REPARTITION(32,k) */ * FROM sample""")
    spark.sql(f"""CREATE TABLE {ns}.nested USING iceberg AS
        SELECT /*+ REPARTITION(32,k) */ id,k,
        IF(id%17=0,NULL,named_struct('item',item,'customer',customer,'price',price)) AS details,
        CASE id%7 WHEN 0 THEN NULL WHEN 1 THEN array() ELSE array(qty,item) END AS items,
        CASE id%11 WHEN 0 THEN NULL WHEN 1 THEN map()
        ELSE map('qty',qty,'item',item) END AS attrs FROM {ns}.flat""")
    state = {}
    for schema in ("flat", "nested"):
        name = f"{ns}.{schema}"
        extra = (
            ""
            if schema == "flat"
            else """,count_if(details IS NULL),count_if(items IS NULL),
            count_if(size(items)=0),count_if(attrs IS NULL),count_if(size(attrs)=0)"""
        )
        counts = spark.sql(f"SELECT count(*),count_if({PREDICATE}){extra} FROM {name}").first()
        if list(counts[:2]) != [10000000, 7500000] or not all(counts):
            raise ValueError(counts)
        state[schema] = dict(
            snapshot=snapshot(spark, name), counts=list(counts), schema=spark.table(name).dtypes
        )
    write_json(out / "inputs.json", dict(sql=sql, source=source["source"], tables=state))
    sample.unlink()


def compare(spark, source, dest, nested):
    if spark.table(source).dtypes != spark.table(dest).dtypes:
        raise ValueError("Schema changed on readback")
    cols = "id,k,details,items,array_sort(map_entries(attrs)) AS attrs" if nested else "*"
    diff = spark.sql(f"""SELECT count(*) FROM (
        SELECT * EXCEPT (delta), sum(delta) AS balance FROM (
            SELECT {cols},1 AS delta FROM {source} WHERE {PREDICATE}
            UNION ALL SELECT {cols},-1 AS delta FROM {dest}
        ) GROUP BY ALL HAVING sum(delta) <> 0)""").first()[0]
    if diff:
        raise ValueError(f"{diff} mismatched groups for {dest}")


def etl(spark, job, root, out):
    ns = namespace(job)
    if job["variant"] == "plain":
        etl_inputs(spark, root, ns, out)
    inputs = json.loads((out.parent / "4.1.4-plain" / "inputs.json").read_text())["tables"]
    sc = spark.sparkContext
    with (out / "writes.jsonl").open("x") as log:
        for schema in ["flat", "nested"]:
            source = f"{ns}.{schema}"
            if snapshot(spark, source) != inputs[schema]["snapshot"]:
                raise ValueError("Input snapshot changed")
            for trial in range(-1, 3):
                check_space(root)
                group = f"{schema}_{trial + 1}"
                dest = f"{ns}.{job['variant']}_{group}"
                spark.sql(f"""CREATE TABLE {dest} USING iceberg
                    TBLPROPERTIES ('format-version'='2','write.distribution-mode'='none',
                    'write.parquet.compression-codec'='zstd')
                    AS SELECT * FROM {source} WHERE false""")
                stmt = (
                    f"INSERT INTO {dest} SELECT /*+ REPARTITION(32,k) */ "
                    f"* FROM {source} WHERE {PREDICATE}"
                )
                sc.setJobGroup(group, group)
                started = time.perf_counter()
                frame = spark.sql(stmt)
                frame.collect()
                seconds = time.perf_counter() - started
                sc.setLocalProperty("spark.jobGroup.id", None)
                qe = frame._jdf.queryExecution()
                command = qe.commandExecuted()
                plan = (
                    command.commandPhysicalPlan().toString()
                    if command.nodeName() == "CommandResult"
                    else qe.executedPlan().toString()
                )
                (out / f"{group}.plan").write_text(plan)
                sid = snapshot(spark, dest)
                n, b, rows = spark.sql(
                    "SELECT count(*),sum(file_size_in_bytes),sum(record_count) "
                    f"FROM {dest}.files WHERE content=0"
                ).first()
                if rows != 7500000 or not b or not n:
                    raise ValueError((rows, b, n))
                if job["comet"]:
                    spark.conf.set("spark.comet.enabled", "false")
                try:
                    compare(spark, source, dest, schema == "nested")
                finally:
                    if job["comet"]:
                        spark.conf.set("spark.comet.enabled", "true")
                if (
                    snapshot(spark, dest) != sid
                    or snapshot(spark, source) != inputs[schema]["snapshot"]
                ):
                    raise ValueError("Snapshot changed during validation")
                row = dict(
                    group=group,
                    trial=trial,
                    schema=schema,
                    seconds=seconds,
                    rows=rows,
                    files=n,
                    bytes=b,
                    rows_per_second=rows / seconds,
                    sql=stmt,
                    snapshot=sid,
                    source_snapshot=inputs[schema]["snapshot"],
                    verified=True,
                )
                print(json.dumps(row), file=log, flush=True)
                print(group, seconds, n, b, flush=True)
