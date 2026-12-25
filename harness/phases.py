"""Run the five single-host rehearsals. Use a fresh output label per invocation."""

import argparse
import fcntl
import json
import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import time
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from pathlib import Path

from pilot import COMMON, affinity, launch
from prepare import PINS, ROOT, SPARK, digest, verify
from worker import TABLES, check_space, load, measure, write_json

EXTRA = ["web_sales", "web_returns", "customer_address", "web_site"]
Q95 = "f0434fe8a339b0db4c4b11ac7f6002bd87deb76fe2a3faca6884f138d85eaf4b"
FILTER = "spark.comet.exec.sortMergeJoinWithJoinFilter.enabled"
SPLIT = "spark.comet.write.iceberg.splitOperator.enabled"
WRITE = "spark.comet.write.iceberg.enabled"
PATHS = {
    "audit": ["plain"],
    "screen": ["plain", "release"],
    "extra": ["plain"],
    "shard": ["pause", "resume"],
    "scan": ["plain", "release"],
    "patch": ["repeat", "stock", "plain", "projection", "fallback", "early", "both", "endstock"],
    "etl": ["plain", "release", "split", "native"],
    "maintenance": ["plain", "release"],
}


def matrix(phase, slots, reverse):
    versions = list(SPARK) if phase == "scan" and slots == 32 else ["4.1.4"]
    pairs = [(version, path) for version in versions for path in PATHS[phase]]
    return pairs[::-1] if reverse else pairs


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextmanager
def standalone(home, job, dest):
    version, slots = job["spark"], job["slots"]
    log = dest / (job["tag"] + "-cluster")
    log.mkdir()
    sp = home / version / "pyspark"
    work = home / "clusters" / dest.name / job["tag"]
    work.mkdir(parents=True)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("SPARK_", "PYSPARK_"))}
    env.update(SPARK_HOME=str(sp), SPARK_LOCAL_IP="127.0.0.1", SPARK_LOCAL_DIRS=str(work))
    master_port = port()
    master = f"spark://127.0.0.1:{master_port}"
    job["master"] = master
    job["common"].update(
        {
            "spark.executor.cores": str(slots // 4),
            "spark.cores.max": str(slots),
            "spark.executor.memory": "8g",
            "spark.memory.offHeap.size": "8g",
            "spark.driver.memory": "16g",
            "spark.sql.shuffle.partitions": "1024",
            "spark.task.cpus": "1",
            "spark.driver.host": "127.0.0.1",
        }
    )
    if job["comet"]:
        job["common"]["spark.executor.extraClassPath"] = str(
            home / f"comet-spark-spark{SPARK[version]}-1.2.0.jar"
        )
    procs = []
    try:
        for role, args in [
            ("master.Master", ["--port", str(master_port)]),
            (
                "worker.Worker",
                ["--cores", str(slots), "--memory", "128g", "--work-dir", str(work), master],
            ),
        ]:
            cmd = [
                str(sp / "bin/spark-class"),
                "org.apache.spark.deploy." + role,
                "--host",
                "127.0.0.1",
                "--webui-port",
                str(port()),
                *args,
            ]
            write_json(log / (role + ".json"), cmd)
            path = log / (role + ".log")
            with path.open("x") as f:
                proc = subprocess.Popen(
                    cmd,
                    stdout=f,
                    stderr=subprocess.STDOUT,
                    env=env,
                    cwd=work,
                    start_new_session=True,
                )
            procs.append(proc)
            start = time.monotonic()
            while True:
                text = path.read_text()
                if proc.poll() is not None or time.monotonic() - start > 75:
                    raise RuntimeError(text[-1200:])
                if (
                    "Starting Spark master at"
                    if role.startswith("master")
                    else "Successfully registered"
                ) in text:
                    break
                time.sleep(0.4)
        yield
    finally:
        for p in reversed(procs):
            if p.poll() is None:
                os.killpg(p.pid, signal.SIGTERM)
                p.wait(timeout=30)
        for f in work.glob("app-*/*/std*"):
            shutil.copyfile(f, log / (f.parent.name + "-" + f.name))


def executors(spark, job):
    sc = spark.sparkContext
    for _ in range(120):
        if sc._jsc.sc().getExecutorMemoryStatus().size() == 5:
            break
        time.sleep(0.5)
    else:
        raise RuntimeError("Expected four registered executors and driver")
    found = []
    for p in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            argv = p.read_bytes().decode(errors="replace").split("\0")
            if sc.applicationId not in argv or not any(
                x.endswith(".CoarseGrainedExecutorBackend") for x in argv
            ):
                continue
            pid = int(p.parent.name)
            cpu = sorted(os.sched_getaffinity(pid))
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
        cores = int(argv[argv.index("--cores") + 1])
        heap = next(x for x in argv if x.startswith("-Xmx"))
        if (
            cpu != job["cpus"]
            or cores * 4 != job["slots"]
            or heap.lower() not in ("-xmx8192m", "-xmx8g")
        ):
            raise ValueError((cpu, cores, heap))
        found.append(dict(pid=pid, cpus=cpu, cores=cores, heap=heap))
    if len(found) != 4:
        raise RuntimeError(found)
    return found


def execute(spark, job, root, out, meta):
    phase = job["phase"]
    if meta["cpus"] != job["cpus"] or meta["master"] != job.get("master", f"local[{job['slots']}]"):
        raise ValueError(meta)
    if phase == "audit":
        from v4 import audit_v4

        audit_v4(spark, root, out, job)
        return
    if phase == "extra":
        load(spark, root, job["sf"], EXTRA, "q95-ready.json")
        return
    if phase in ("scan", "screen"):
        meta["executors"] = executors(spark, job)
    if phase in ("patch", "screen"):
        PINS["sql"]["q95"] = Q95
        if phase == "patch" and job["comet"]:
            loader = spark._jvm.java.lang.Thread.currentThread().getContextClassLoader()
            meta["resource"] = loader.getResource(
                "org/apache/comet/linux/amd64/libcomet.so"
            ).toString()
            if Path(job["jar"]).name not in meta["resource"]:
                raise ValueError(meta["resource"])
    if phase in ("scan", "screen", "patch"):
        measure(spark, job, root, out, meta)
        if phase in ("scan", "screen"):
            after = executors(spark, job)
            if sorted(x["pid"] for x in after) != sorted(x["pid"] for x in meta["executors"]):
                raise RuntimeError("Executor replacement")
        if phase == "patch" and job["comet"]:
            pid = spark._jvm.java.lang.ProcessHandle.current().pid()
            libs = {
                line.split()[-1]
                for line in Path(f"/proc/{pid}/maps").read_text().splitlines()
                if "comet" in line.lower() and ".so" in line and "/lib/" not in line
            }
            write_json(
                out / "libraries.json",
                {lib: digest(Path(lib)) if Path(lib).is_file() else None for lib in libs},
            )
    else:
        from workloads import run

        run(spark, job, root, out)


def host_info():
    lease = os.environ["PILOT_LEASE"].strip()
    if not lease:
        raise ValueError("Set PILOT_LEASE to a unique allocation label")
    model = next(
        line.split(":", 1)[1].strip()
        for line in Path("/proc/cpuinfo").read_text().splitlines()
        if line.startswith("model name")
    )
    topology = subprocess.check_output(["lscpu", "-p=CPU,CORE,SOCKET,NODE"], text=True)
    return dict(
        lease=lease,
        node=platform.node(),
        cpu=model,
        topology=topology,
        boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
    )


def check_audit(root, audit, host, code):
    from v4 import receipts_for, source_info

    source = json.loads((root / "source.json").read_text())
    if source != json.loads(json.dumps(source_info(root.parent, 1000))):
        raise ValueError("Source changed after audit")
    receipts_for(root, source)
    tables = {}
    for filename, names in [("ready.json", TABLES), ("q95-ready.json", EXTRA)]:
        records = json.loads((root / filename).read_text())
        if set(records) != set(names):
            raise ValueError(filename)
        tables.update(records)
    if (
        audit["host"] != host
        or audit["code"] != code
        or audit["source"] != source["id"]
        or audit["tables"] != tables
    ):
        raise ValueError("Run a fresh audit on this host with this code and dataset")


def main(args):
    home = Path(os.environ["PILOT_HOME"]).resolve()
    phase, sf, slots = args.phase, args.sf, args.slots
    root = home / f"sf{sf}"
    allowed = {
        10: ("extra", "shard", "patch"),
        100: ("extra", "scan", "patch", "etl", "maintenance"),
        1000: ("audit", "screen", "scan", "patch"),
    }
    if phase not in allowed[sf] or (slots != 32 and (phase != "scan" or sf != 100)):
        raise ValueError("Invalid scale or slots")
    if phase == "shard" and sf != 10 or args.reverse and phase not in ("patch", "scan"):
        raise ValueError("Use SF10 for shard restart and reverse only query comparisons")
    if phase in ("extra", "patch", "screen", "audit"):
        PINS["sql"]["q95"] = Q95
    verify(home, download=phase == "extra")
    cpus = affinity(slots)
    if len(cpus) != slots:
        raise RuntimeError("CPU mask too small")
    check_space(root)
    dest = args.out.resolve()
    dest.mkdir(parents=True)
    code = {p.name: digest(p) for p in [*ROOT.glob("*.py"), ROOT / "pins.json"]}
    limits = {
        k: (Path("/sys/fs/cgroup") / k).read_text().strip()
        for k in ("cpu.max", "memory.max", "cpuset.cpus.effective")
    }
    pairs = matrix(phase, slots, args.reverse)
    base = dict(
        phase=phase,
        name=dest.name,
        root=str(root),
        cpus=cpus,
        slots=slots,
        sf=sf,
        code=code,
        limits=limits,
        pins=PINS,
        warmup=0 if phase in ("screen", "audit") else 1,
        repeats={"screen": 1, "audit": 0, "scan": 5, "patch": 5}.get(phase, 3),
        queries={"screen": ["q72", "q50", "q95"], "audit": [], "patch": ["q72", "q95", "q50"]}.get(
            phase, ["q72", "q50"]
        ),
        storage="iceberg",
    )
    if sf == 1000:
        base["host"] = host_info()
        if phase != "audit":
            marker = root / "audited.json"
            audit = json.loads(marker.read_text())
            check_audit(root, audit, base["host"], code)
            base["audit"] = digest(marker)
            shutil.copy2(marker, dest / "audited.json")
    write_json(
        dest / "matrix.json",
        dict(**base, cells=pairs, started=datetime.now(UTC).isoformat(), argv=sys.argv),
    )
    for version, path in pairs:
        common = COMMON.copy()
        if sf == 1000 and phase == "patch":
            common["spark.sql.shuffle.partitions"] = "1024"
        job = dict(
            **base,
            spark=version,
            comet=path not in ("plain", "pause", "resume"),
            variant=path,
            common=common,
            tag=version + "-" + path,
        )
        if phase == "patch" and job["comet"]:
            common[FILTER] = "false" if path == "fallback" else "true"
            jar = home / "build" / ("stock.jar" if path in ("repeat","endstock","fallback") else path + ".jar")
            job.update(
                jar=str(jar), sha256=digest(jar), native_sha256=digest(jar.with_suffix(".so"))
            )
        if path in ("split", "native"):
            common.update({SPLIT: "true", WRITE: "true" if path == "native" else "false"})
        with ExitStack() as stack:
            if phase in ("scan", "screen"):
                stack.enter_context(standalone(home, job, dest))
            if phase == "maintenance":
                from maintenance import campaign

                campaign(home, root, dest, job)
                break
            launch(home, root, dest, job)
    for fn in ["ready.json", "source.json"] + (
        ["q95-ready.json"] if phase in ("extra", "patch", "screen", "audit") else []
    ):
        shutil.copy2(root / fn, dest / fn)
    finished = datetime.now(UTC).isoformat()
    if phase == "audit":
        checked = json.loads((dest / "4.1.4-plain" / "verified.json").read_text())
        checked.update(host=base["host"], code=code, finished=finished, name=dest.name)
        check_audit(root, checked, base["host"], code)
        write_json(dest / "audited.json", checked)
        write_json(root / "audited.json", checked)
    write_json(dest / "complete.json", dict(finished=finished))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("phase", choices=PATHS)
    p.add_argument("--slots", type=int, choices=(16, 32, 64), default=32)
    p.add_argument("--sf", type=int, choices=(10, 100, 1000), default=100)
    p.add_argument("--reverse", action="store_true")
    p.add_argument("--out", type=Path, required=True)
    with (Path(os.environ["PILOT_HOME"]) / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        main(p.parse_args())
