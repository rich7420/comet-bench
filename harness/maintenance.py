"""Paired small-file drift and compaction with two independent Spark drivers."""

import json
import math
import shutil
import time
from concurrent.futures import ThreadPoolExecutor
from statistics import median

from pilot import launch
from worker import check_space, snapshot, write_json
from workloads import namespace

PARTS = 30
FILES = 512
ROWS = FILES * 14336
ENGINES = ["plain", "release"]
TABLES = ["control", "compact"]


def saving(before, after, seconds):
    net = (before["compact"] - after["compact"]) - (before["control"] - after["control"])
    return dict(net_seconds=net, reads=math.ceil(seconds / net) if net > 0 else None)


def campaign(home, root, dest, job):
    folder = root / "runs" / dest.name
    folder.mkdir(parents=True)
    job["common"]["spark.sql.catalog.lake.cache-enabled"] = "false"
    reader = dict(job, variant="release", tag="4.1.4-release", comet=True)
    write_json(folder / "started.json", dict(name=dest.name))

    def participant(spec):
        try:
            launch(home, root, dest, spec)
        except BaseException:
            (folder / "failed").touch()
            raise

    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(participant, reader)
        try:
            participant(job)
        finally:
            (folder / "stop").touch()
        pending.result()


def wait(path, seconds):
    start = time.monotonic()
    while not path.is_file():
        if (path.parent / "failed").exists():
            raise RuntimeError("The other driver failed")
        if (path.parent / "stop").exists():
            return None
        if time.monotonic() - start > seconds:
            raise TimeoutError(path)
        time.sleep(0.05)
    return json.loads(path.read_text())


def read(spark, request, out):
    name = request["table"]
    sid = request["snapshot"]
    if snapshot(spark, name) != sid:
        raise ValueError(request)
    stmt = f"""SELECT count(*),sum(id),sum(crc32(payload))
        FROM {name} VERSION AS OF {sid} WHERE id % 10 = 3"""
    group = "read_" + str(request["seq"])
    spark.sparkContext.setJobGroup(group, group)
    start = time.perf_counter()
    df = spark.sql(stmt)
    qe = df._jdf.queryExecution()
    qe.executedPlan()
    planned = time.perf_counter()
    result = list(df.collect()[0])
    end = time.perf_counter()
    spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)
    plan = qe.executedPlan().toString()
    (out / f"{group}.plan").write_text(plan)
    final = plan.partition("== Initial Plan ==")[0]
    if "isFinalPlan=false" in final or snapshot(spark, name) != sid:
        raise ValueError("Unstable read")
    return dict(
        request=request,
        sql=stmt,
        app=spark.sparkContext.applicationId,
        result=result,
        planning=planned - start,
        seconds=end - start,
        native_scan="CometIceberg" in final,
        comet="Comet" in final,
    )


def serve(spark, out):
    for seq in range((PARTS + PARTS // 5) * len(TABLES) * 4):
        req = wait(out.parent / f"request{seq}.json", 1200)
        if req is None:
            raise RuntimeError("Reader stopped before final request")
        if req["seq"] != seq or req["run"] != out.parent.name:
            raise ValueError(req)
        reply = read(spark, req, out)
        write_json(out.parent / f"response{seq}.json", reply)
    wait(out.parent / "finished.json", 600)


def data(spark, i, files):
    offset = (i - 1) * ROWS
    return spark.range(offset, offset + ROWS, numPartitions=files).selectExpr(
        "id", "sha2(cast(id AS string),256) AS payload", f"{i} AS part"
    )


def inventory(spark, name):
    rows = spark.sql(f"""SELECT partition.part, count(*),sum(record_count),
        min(file_size_in_bytes),percentile_disc(0.5) WITHIN GROUP (ORDER BY file_size_in_bytes),
        max(file_size_in_bytes),sum(file_size_in_bytes),
        sum(cast(xxhash64(file_path) AS decimal(38,0)))
        FROM {name}.files WHERE content=0 GROUP BY partition.part""").collect()
    return {
        r[0]: dict(
            files=r[1],
            rows=r[2],
            minimum=r[3],
            median=r[4],
            maximum=r[5],
            bytes=r[6],
            paths=str(r[7]),
        )
        for r in rows
    }


def check_change(before, after, parts, files=None):
    changed = {p for p in after if after[p] != before.get(p)}
    if set(after) != set(range(1, PARTS + 1)) or changed != set(parts):
        raise ValueError(f"Changed partitions {changed}")
    for p in parts:
        if after[p]["rows"] != ROWS or (files is not None and after[p]["files"] != files):
            raise ValueError((p, after[p]))
        if files is None and after[p]["files"] >= before[p]["files"]:
            raise ValueError("No file reduction")


def initialize(spark, ns, out):
    spark.sql(f"CREATE NAMESPACE {ns}")
    state = {}
    for table in TABLES:
        name = f"{ns}.{table}"
        spark.sql(f"""CREATE TABLE {name} (id BIGINT,payload STRING,part INT)
          USING iceberg PARTITIONED BY (part) TBLPROPERTIES (
          'write.distribution-mode'='none','write.parquet.compression-codec'='uncompressed',
          'write.target-file-size-bytes'='268435456')""")
        for i in range(1, PARTS + 1):
            data(spark, i, 4).writeTo(name).append()
        contents = inventory(spark, name)
        check_change({}, contents, range(1, PARTS + 1), 4)
        state[table] = contents
        write_json(
            out / f"{table}-initial.json", dict(snapshot=snapshot(spark, name), files=contents)
        )
    return state


def fingerprint(spark, name, lo, hi):
    return [
        list(r)
        for r in spark.sql(f"""SELECT part,count(*),sum(id),sum(crc32(payload))
        FROM {name} WHERE part BETWEEN {lo} AND {hi} GROUP BY part ORDER BY part""").collect()
    ]


def maintain(spark, job, root, out):
    if job["comet"]:
        serve(spark, out)
        return
    ns = namespace(job)
    state = initialize(spark, ns, out)
    expected = None
    seq = 0
    warehouse = root / "warehouse" / ns.split(".")[1]

    def observe(cycle, phase):
        nonlocal seq, expected
        times = {k: {} for k in ENGINES}
        for pos, table in enumerate(TABLES[:: 1 if cycle % 2 else -1]):
            name = f"{ns}.{table}"
            sid = snapshot(spark, name)
            totals = {k: [] for k in ENGINES}
            for trial in range(-1, 3):
                req = dict(
                    run=job["name"],
                    seq=seq,
                    cycle=cycle,
                    table=name,
                    snapshot=sid,
                    trial=trial,
                    phase=phase,
                )
                for engine in ENGINES[:: 1 if (cycle + pos + trial) % 2 else -1]:
                    if engine == "plain":
                        row = read(spark, req, out)
                    else:
                        write_json(out.parent / f"request{seq}.json", req)
                        row = wait(out.parent / f"response{seq}.json", 600)
                    if row["request"] != req or (engine == "plain" and row["comet"]):
                        raise ValueError(row)
                    if expected is None:
                        expected = row["result"]
                    if not expected[0] or expected != row["result"]:
                        raise ValueError(row)
                    if trial >= 0:
                        totals[engine].append(row["seconds"])
                    with (out / "reads.jsonl").open("a") as f:
                        print(json.dumps(dict(engine=engine, **row)), file=f)
                seq += 1
            for engine in ENGINES:
                times[engine][table] = median(totals[engine])
        return times

    for cycle in range(1, PARTS + 1):
        check_space(root)
        for table in TABLES:
            name = f"{ns}.{table}"
            prior = fingerprint(spark, name, cycle, cycle)
            data(spark, cycle, FILES).writeTo(name).overwritePartitions()
            current = inventory(spark, name)
            check_change(state[table], current, [cycle], FILES)
            if fingerprint(spark, name, cycle, cycle) != prior:
                raise ValueError("Rewrite changed rows")
            state[table] = current
        write_json(out / f"before{cycle}.json", state)
        before = observe(cycle, "before")
        result = dict(cycle=cycle, before=before)
        if cycle % 5 == 0:
            name = f"{ns}.compact"
            lo = cycle - 4
            prior = fingerprint(spark, name, lo, cycle)
            stmt = f"""CALL lake.system.rewrite_data_files(
             table => '{name.removeprefix("lake.")}',
             where => 'part >= {lo} AND part <= {cycle}',
             options => map('target-file-size-bytes','134217728','rewrite-all','true'))"""
            start = time.perf_counter()
            stats = spark.sql(stmt).collect()
            seconds = time.perf_counter() - start
            current = inventory(spark, name)
            check_change(state["compact"], current, range(lo, cycle + 1))
            if fingerprint(spark, name, lo, cycle) != prior:
                raise ValueError("Compaction changed rows")
            state["compact"] = current
            write_json(out / f"after{cycle}.json", state)
            after = observe(cycle, "after")
            result.update(
                sql=stmt,
                stats=stats,
                seconds=seconds,
                after=after,
                savings={k: saving(before[k], after[k], seconds) for k in ENGINES},
            )
        retained = sum(p.stat().st_size for p in warehouse.rglob("*") if p.is_file())
        result.update(retained_bytes=retained, free_bytes=shutil.disk_usage(root).free)
        with (out / "cycles.jsonl").open("a") as f:
            print(json.dumps(result), file=f)
        print("completed cycle", cycle, retained, flush=True)
    write_json(out.parent / "finished.json", {"reads_per_engine": seq})
