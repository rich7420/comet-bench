"""Launch one pilot pass on the local Linux host."""

import argparse
import fcntl
import os
import platform
import shutil
import signal
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from prepare import PARQUET, PINS, ROOT, SPARK, digest, verify
from worker import check_space, write_json

PASSES = {
    "smoke": (1, ["q72", "q50", "q17", "q21", "q67"], 0, 1),
    "check": (10, ["q72", "q50", "q17"], 1, 1),
    "controls": (100, ["q17", "q21", "q67"], 1, 3),
    "forward": (100, ["q72", "q50"], 1, 3),
    "reverse": (100, ["q72", "q50"], 1, 3),
}
COMMON = {
    "spark.sql.shuffle.partitions": "256",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.autoBroadcastJoinThreshold": "10485760",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.ansi.enabled": "false",
    "spark.sql.files.maxPartitionBytes": "134217728",
    "spark.memory.offHeap.enabled": "true",
    "spark.memory.offHeap.size": "32g",
    "spark.dynamicAllocation.enabled": "false",
    "spark.driver.memory": "48g",
}


def specification(name, sf=None):
    scale, queries, warmup, repeats = PASSES[name]
    if name in ("forward", "reverse") and sf == 10:
        scale = 10
    if sf is not None and sf != scale:
        raise ValueError(f"Invalid scale for {name}")
    return scale, queries, warmup, repeats


def cells(name):
    if name == "load":
        return [("load", "4.1.4", False)]
    matrix = [("iceberg", v, c) for v in SPARK for c in (False, True)]
    if name == "smoke":
        matrix.extend(("parquet", v, False) for v in PARQUET)
    return matrix[::-1] if name == "reverse" else matrix


def label(storage, spark, comet):
    return f"{storage}-{spark}-" + ("comet" if comet else "plain")


def affinity(slots):
    cores = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        path = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list")
        cores.setdefault(path.read_text().strip(), []).append(cpu)
    if len(cores) not in (32, 64) or slots > sum(len(c) for c in cores.values()):
        raise RuntimeError("Unexpected host topology")
    mask = [c[i] for i in range(2) for c in cores.values() if len(c) > i][:slots]
    os.sched_setaffinity(0, mask)
    return sorted(mask)


def settings(home, root, folder, job):
    spark = job["spark"]
    args = [
        "--master",
        job.get("master", f"local[{job['slots']}]"),
        "--driver-memory",
        job["common"]["spark.driver.memory"],
    ]
    conf = {
        **job["common"],
        "spark.ui.enabled": "false",
        "spark.eventLog.enabled": "true",
        "spark.eventLog.dir": (folder / "events").as_uri(),
    }
    if job["storage"] != "parquet":
        suffix = SPARK[spark]
        jars = [home / f"iceberg-spark-runtime-{suffix}-1.11.0.jar"]
        conf.update(
            {
                "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
                "spark.sql.catalog.lake.type": "hadoop",
                "spark.sql.catalog.lake.warehouse": (root / "warehouse").as_uri(),
                "spark.sql.extensions": (
                    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
                ),
            }
        )
        if job["comet"]:
            jars.append(
                Path(job["jar"]) if "jar" in job else home / f"comet-spark-spark{suffix}-1.2.0.jar"
            )
            if job.get("phase") in ("patch", "etl", "maintenance"):
                # SpillSorter uses Spark package-private shuffle classes.
                args.extend(["--driver-class-path", str(jars[-1])])
            conf["spark.sql.extensions"] += ",org.apache.comet.CometSparkSessionExtensions"
            conf.update(
                {
                    "spark.plugins": "org.apache.spark.CometPlugin",
                    "spark.shuffle.manager": (
                        "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager"
                    ),
                    "spark.comet.exec.enabled": "true",
                    "spark.comet.shuffle.enabled": "true",
                    "spark.comet.explain.fallback.enabled": "true",
                }
            )
        args.extend(["--jars", ",".join(map(str, jars))])
    for k, v in conf.items():
        args.extend(["--conf", f"{k}={v}"])
    return args


def stop_group(proc):
    for sig in (signal.SIGTERM, signal.SIGKILL):
        try:
            os.killpg(proc.pid, sig)
        except ProcessLookupError:
            break
        try:
            proc.wait(timeout=10)
            break
        except subprocess.TimeoutExpired:
            pass
    return proc.wait(timeout=10)


def launch(home, root, dest, job):
    check_space(root)
    tag = job.get("tag") or label(job["storage"], job["spark"], job["comet"])
    folder = root / "runs" / dest.name / tag
    folder.mkdir(parents=True)
    (folder / "events").mkdir()
    scratch = root / "scratch"
    if job.get("phase") == "maintenance":
        scratch = root / ("scratch-" + tag)
    scratch.mkdir(exist_ok=True)
    sp = home / job["spark"] / "pyspark"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("SPARK_", "PYSPARK_"))}
    env.update(
        SPARK_HOME=str(sp),
        SPARK_LOCAL_IP="127.0.0.1",
        SPARK_LOCAL_DIRS=str(scratch),
        PYSPARK_PYTHON=sys.executable,
        PYTHONPATH=os.pathsep.join([str(ROOT), str(home / "helpers")]),
    )
    cmd = [
        str(sp / "bin/spark-submit"),
        *settings(home, root, folder, job),
        str(ROOT / "worker.py"),
        str(folder),
    ]
    write_json(folder / "job.json", job)
    write_json(folder / "command.json", cmd)
    print(datetime.now(UTC).isoformat(), tag, flush=True)
    try:
        with (folder / "spark.log").open("x") as log, (folder / "disk.csv").open("x") as disk:
            print("epoch_seconds,free_bytes", file=disk)
            proc = subprocess.Popen(
                cmd,
                cwd=scratch,
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            try:
                while True:
                    print(time.time(), shutil.disk_usage(root).free, sep=",", file=disk, flush=True)
                    try:
                        status = proc.wait(timeout=2)
                        break
                    except subprocess.TimeoutExpired:
                        if (
                            job.get("phase") == "maintenance"
                            and (folder.parent / "failed").exists()
                        ):
                            status = stop_group(proc)
                            break
            except BaseException:
                try:
                    if job.get("phase") == "maintenance":
                        (folder.parent / "failed").touch()
                finally:
                    stop_group(proc)
                raise
            if status and job.get("phase") == "maintenance":
                (folder.parent / "failed").touch()
        write_json(folder / "exit.json", dict(code=status, finished=datetime.now(UTC).isoformat()))
        if status != 0:
            raise RuntimeError(f"{tag} failed. See {dest / tag / 'spark.log'}")
    finally:
        shutil.copytree(folder, dest / tag)


def run(args, home):
    name = args.name
    if name == "load":
        if not args.sf:
            raise ValueError("load needs --sf")
        sf, queries, warmup, repeats = args.sf, [], 0, 0
    else:
        sf, queries, warmup, repeats = specification(name, args.sf)
    root = home / f"sf{sf}"
    root.mkdir(exist_ok=True)
    check_space(root)
    verify(home)
    java = subprocess.check_output(
        [Path(os.environ["JAVA_HOME"]) / "bin/java", "-version"],
        stderr=subprocess.STDOUT,
        text=True,
    )
    if 'version "17.' not in java:
        raise ValueError("Set JAVA_HOME to JDK 17")
    limits = {
        k: (Path("/sys/fs/cgroup") / k).read_text().strip()
        for k in ("cpu.max", "memory.max", "cpuset.cpus.effective")
    }
    quota, period = limits["cpu.max"].split()
    if quota != "max" and int(quota) / int(period) < args.slots:
        raise ValueError("CPU quota below requested slots")
    if limits["memory.max"] != "max" and int(limits["memory.max"]) < 96 * 1024**3:
        raise ValueError("Insufficient memory for the pilot")
    cpus = affinity(args.slots)
    dest = args.out.resolve()
    if (root / "runs" / dest.name).exists() or dest.is_relative_to(root):
        raise ValueError("Use a fresh output label outside the scale directory")
    dest.mkdir(parents=True)
    versions = {
        p.name: digest(p)
        for p in [ROOT / "pins.json", ROOT / "prepare.py", ROOT / "pilot.py", ROOT / "worker.py"]
    }
    job = dict(
        name=name,
        root=str(root),
        sf=sf,
        slots=args.slots,
        cpus=cpus,
        limits=limits,
        java=java,
        host=platform.node(),
        python=sys.version,
        common=COMMON,
        queries=queries,
        warmup=warmup,
        repeats=repeats,
        pins=PINS,
        code=versions,
    )
    write_json(
        dest / "matrix.json",
        dict(
            **job,
            cells=cells(name),
            started=datetime.now(UTC).isoformat(),
            argv=sys.argv,
            platform=platform.platform(),
        ),
    )
    (dest / "cpu.txt").write_bytes(subprocess.check_output(["lscpu"]))

    def copy_data():
        for filename in ("source.json", "ready.json"):
            shutil.copy2(root / filename, dest / filename)

    if name != "load":
        copy_data()
    for storage, spark, comet in cells(name):
        launch(home, root, dest, dict(**job, storage=storage, spark=spark, comet=comet))
    if name == "load":
        copy_data()
    write_json(dest / "complete.json", {"finished": datetime.now(UTC).isoformat()})


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("name", choices=["load", *PASSES])
    p.add_argument("--sf", type=int, choices=(1, 10, 100))
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--slots", type=int, default=32, choices=(16, 32, 64))
    home = Path(os.environ["PILOT_HOME"]).resolve()
    with (home / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(p.parse_args(), home)
