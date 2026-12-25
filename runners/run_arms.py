"""Interleaved-arm runner (ABBA designs): selected TPC-DS queries at one scale factor, one fresh Spark JVM per arm in
the order given by --plan, e.g. --plan N8,NL,NL,N8.

Arms are defined in configs/arms.json (jar, COMET_MEMORY_CHUNK_BYTES, whether async-profiler is attached, extra Spark
confs, on-heap mode). Arm P is plain Spark; with --ref self the plan must start with P and P's timed results become the
reference. Profiled arms (async-profiler, wall 20 ms + Java lock waits over 100 us) run one pass and are not meant for
timing comparisons. Every Comet JVM grows CometScalarSubquery's static plan map before any query (harness/worker.py,
pregrow_subquery_map), which avoids an unlocked HashMap resize race seen in Comet at the measured commit.
Every query result is compared cell by cell with Spark's output (--ref). One JSON line per event goes to
$BENCH_DIR/runs/<label>.status.jsonl; per-JVM outputs go to $BENCH_DIR/runs/<label>/<tag>/."""
import argparse, hashlib, json, os, re, statistics, subprocess, sys, threading, time, traceback
from decimal import Decimal
from collections import Counter
from datetime import datetime, UTC
from pathlib import Path

Q = Path(os.environ["BENCH_DIR"]).resolve()
REPO = Path(__file__).resolve().parent.parent
ROOT = REPO / "harness"
sys.path.insert(0, str(ROOT))
from pilot import affinity, launch
from prepare import PINS, digest, sql_text
from phases import Q95
from report import read, same

PINS["sql"]["q95"] = Q95
ap = argparse.ArgumentParser()
ap.add_argument("--sf", type=int, choices=[1, 1000], required=True)
ap.add_argument("--slots", type=int, choices=[32, 64, 128], required=True)
ap.add_argument("--offheap", type=int, default=0, help="off-heap GiB per JVM; 0 = slots GiB")
ap.add_argument("--label", required=True)
ap.add_argument("--deadline", required=True)
ap.add_argument("--ref", required=True, help="folder with Spark's q72_0.json, q95_0.json, q50_0.json, or 'self' when the plan starts with P")
ap.add_argument("--plan", required=True, help="comma-separated arms in run order, e.g. D0,F,M8,M8,F")
ap.add_argument("--gate-first", action="store_true", help="stop if the first arm fails or any of its checks is false")
ap.add_argument("--queries", default="q72,q95,q50", help="comma-separated; each must be pinned in harness/pins.json")
ap.add_argument("--repeats", type=int, default=3, help="timed runs per query in each unprofiled JVM")
ap.add_argument("--arms-file", type=Path, default=REPO / "configs" / "arms.json", help="arm and jar definitions")
args = ap.parse_args()
deadline = datetime.fromisoformat(args.deadline)

home = Path(os.environ["PILOT_HOME"]).resolve()
root = home / f"sf{args.sf}"
assert (root / "ready.json").exists() and (root / "q95-ready.json").exists()
cpus = affinity(args.slots)
assert cpus == list(range(args.slots)), cpus
template = read(REPO / "configs" / "job_template.json")
code = {p.name: digest(p) for p in sorted(ROOT.iterdir()) if p.is_file() and p.suffix in (".py", ".json")}
base = {
    "spark.sql.shuffle.partitions": "1024",
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.autoBroadcastJoinThreshold": "10485760",
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.ansi.enabled": "false",
    "spark.sql.files.maxPartitionBytes": "134217728",
    "spark.memory.offHeap.enabled": "true",
    "spark.memory.offHeap.size": f"{args.offheap or args.slots}g",
    "spark.dynamicAllocation.enabled": "false",
    "spark.driver.memory": f"{args.slots * 3 // 2}g",
    "spark.sql.iceberg.data-planning-mode": "local",
    "spark.sql.iceberg.delete-planning-mode": "local",
}
comet_conf = {"spark.comet.exec.sortMergeJoinWithJoinFilter.enabled": "true",
              "spark.comet.exec.join.dynamicFilter.enabled": "true",
              "spark.comet.exec.join.rangeFilter.enabled": "false"}
W = home / "build"
EVIDENCE = Path(os.environ.get("BENCH_EVIDENCE", Q / "evidence"))
CFG = json.loads(args.arms_file.read_text())
jars = {}
for name in CFG["jars"]:
    f, rc = EVIDENCE / f"{name}.sha256", EVIDENCE / f"build_{name}.rc"
    if f.exists() and rc.exists() and rc.read_text().strip() == "0":
        h = {line.split()[1]: line.split()[0] for line in f.read_text().splitlines()}
        jars[name] = (h[name + ".jar"], h[name + ".so"])
ALL = [q for q in args.queries.split(",") if q]
assert ALL and len(set(ALL)) == len(ALL) and all(q in PINS["sql"] for q in ALL), ALL
MIB = 1 << 20
CHUNK = "COMET_MEMORY_CHUNK_BYTES"
ONHEAP_ARMS = {a for a, v in CFG["arms"].items() if v.get("onheap")}
ONHEAP_CONF = CFG["onheap_conf"]
ARM_CONF = {a: v["conf"] for a, v in CFG["arms"].items() if v.get("conf")}
COUNTER_JARS = {j for j, v in CFG["jars"].items() if v.get("counters")}  # jars whose native library prints COMETMEM lines
# arm: (jar, chunk bytes, profiled)
arms = {a: (v["jar"], v["chunk_bytes"], v["profiled"]) for a, v in CFG["arms"].items()}
plan = [a for a in args.plan.split(",") if a]
assert plan and all(a in arms for a in plan), plan
assert (args.ref == "self") == (plan[0] == "P"), "--ref self needs a plan that starts with P"
ASPROF = Path(os.environ["JAVA_HOME"]) / "bin" / "asprof"
assert ASPROF.exists() or not any(arms[a][2] for a in plan)  # async-profiler is needed only for profiled arms
dest = Q / "runs" / args.label
LIB_PREFIX = os.environ.get("BENCH_LIB_PREFIX", str(Q) + "/")
status = Q / "runs" / f"{args.label}.status.jsonl"
dest.mkdir(parents=True)
log = status.open("x")
RACE = re.compile(r'CometRuntimeException: Subquery \d+ not found for plan \d+|NullPointerException: Cannot invoke "java\.util\.HashMap\.get\(Object\)" because the return value of "java\.util\.HashMap\.get\(Object\)" is null')
MEM = re.compile(r"COMETMEM task=(-?\d+) end_ms=(\d+) life_ms=([\d.]+) chunk=(\d+) acquires=(\d+) kept_acquires=(\d+) "
                 r"releases=(\d+) spark_acquires=(\d+) spark_releases=(\d+) spark_ms=([\d.]+) spark_max_ms=([\d.]+)")
MEM_KEYS = ("task", "end_ms", "life_ms", "chunk", "acquires", "kept_acquires", "releases", "spark_acquires",
            "spark_releases", "spark_ms", "spark_max_ms")


def race_only(spark_log):
    """True if the first job abort in the log was caused by CometScalarSubquery's unlocked lookup (see docs/method.md)."""
    try:
        aborts = [x for x in spark_log.read_text(errors="replace").splitlines() if "Job aborted due to stage failure" in x]
    except OSError:
        return False
    return bool(aborts) and RACE.search(aborts[0]) is not None


INTS = ("tinyint", "smallint", "int", "bigint")


def numeric(got, exp):
    """Cell-by-cell check of every numeric value against the reference, in row order, plus per-column totals.
    Integers and decimals must be exactly equal; float/double within 1e-9 relative."""
    if exp is None or got["schema"] != exp["schema"] or len(got["rows"]) != len(exp["rows"]):
        return dict(ok=False, reason="schema or row count differs")
    cells = bad = nulls = 0
    max_abs, max_rel = Decimal(0), 0.0
    sums = {}
    for rg, rx in zip(got["rows"], exp["rows"]):
        for (name, kind), a, b in zip(exp["schema"], rg, rx):
            floating = kind in ("double", "float")
            if not (kind in INTS or kind.startswith("decimal") or floating):
                continue
            cells += 1
            if a is None or b is None:
                nulls += 1
                bad += (a is None) != (b is None)
                continue
            x, y = Decimal(repr(a) if floating else str(a)), Decimal(repr(b) if floating else str(b))
            d = abs(x - y)
            rel = float(d) / max(abs(float(y)), 1e-300) if d else 0.0
            bad += (rel > 1e-9) if floating else (d != 0)
            max_abs, max_rel = max(max_abs, d), max(max_rel, rel)
            s = sums.setdefault(name, [Decimal(0), Decimal(0), floating])
            s[0] += x
            s[1] += y
    totals_equal = all(abs(g - e) <= Decimal("1e-9") * max(abs(e), Decimal(1)) if fl else g == e for g, e, fl in sums.values())
    return dict(ok=bad == 0 and totals_equal, cells=cells, nulls=nulls, bad=bad, max_abs=str(max_abs), max_rel=max_rel,
                totals_equal=totals_equal, totals={k: str(v[0]) for k, v in sums.items()})


def note(**kw):
    kw["utc"] = datetime.now(UTC).isoformat()
    print(json.dumps(kw), file=log, flush=True)
    print(json.dumps(kw), flush=True)


def idle_wait():
    def cpu():
        return [list(map(int, x.split()[1:9])) for x in Path("/proc/stat").read_text().splitlines()
                if re.fullmatch(r"cpu\d+", x.split()[0])]
    v = 0.0
    end = time.time() + 600
    while time.time() < end:
        a = cpu(); time.sleep(2); b = cpu()
        v = sum(y[3] - x[3] for x, y in zip(a, b)) / sum(sum(y) - sum(x) for x, y in zip(a, b))
        if v >= 0.95:
            return v, True
        time.sleep(5)
    return v, False


def others():
    me = os.getuid()
    busy = []
    for p in Path("/proc").iterdir():
        if p.name.isdigit():
            try:
                uid = p.stat().st_uid
                if uid >= 1000 and uid not in (me, 65534):
                    busy.append(p.name)
            except OSError:
                pass
    return len(busy)



def scan_log(spark_log):
    """COMETMEM lines (exact matches), lines that mention COMETMEM but do not match, and memory warning lines."""
    mem, bad = [], 0
    warn = Counter()
    for line in spark_log.read_text(errors="replace").splitlines():
        if "COMETMEM" in line:
            m = MEM.fullmatch(line)
            if m:
                mem.append(dict(zip(MEM_KEYS, (float(x) if "." in x else int(x) for x in m.groups()))))
            else:
                bad += 1
        for key in ("Managed memory leak", "used memory is negative", "failed to hand back", "still reserved",
                    "OutOfMemoryError", "Job aborted"):
            if key in line:
                warn[key] += 1
    return mem, bad, dict(warn)


def mem_totals(mem):
    t = {k: sum(r[k] for r in mem) for k in ("acquires", "kept_acquires", "releases", "spark_acquires", "spark_releases", "spark_ms", "life_ms")}
    t["tasks"] = len(mem)
    t["spark_max_ms"] = max((r["spark_max_ms"] for r in mem), default=0.0)
    t["chunks"] = sorted({r["chunk"] for r in mem})
    t["spark_ms"] = round(t["spark_ms"], 3)
    t["life_ms"] = round(t["life_ms"], 3)
    return t


def find_jvm(folder):
    """The Spark JVM running this arm: argv[0] is java and the command names SparkSubmit and the arm folder."""
    want = str(folder).encode()
    for p in Path("/proc").iterdir():
        if not p.name.isdigit():
            continue
        try:
            argv = (p / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if argv and argv[0].endswith(b"/java") and b"org.apache.spark.deploy.SparkSubmit" in argv and any(want in a for a in argv):
            return int(p.name)
    return None


def profile(folder, out, done, info):
    """Attach async-profiler once the arm's JVM is up; the JVM writes `out` when it exits."""
    while not done.is_set():
        pid = find_jvm(folder)
        if pid:
            break
        time.sleep(1)
    else:
        info["error"] = "jvm not found"
        return
    time.sleep(10)
    cmd = [str(ASPROF), "start", "-e", "wall", "-i", "20ms", "--lock", "100us", "-f", str(out), str(pid)]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
        info.update(pid=pid, cmd=cmd, rc=r.returncode, out=(r.stdout + r.stderr)[-500:], started=datetime.now(UTC).isoformat())
    except Exception as exc:
        info.update(pid=pid, cmd=cmd, error=repr(exc))


note(event="setup", sf=args.sf, slots=args.slots, cpus=f"0-{args.slots - 1}", jars=jars, base=base, plan=plan,
     arms={a: arms[a] for a in set(plan)}, code=code, runner=digest(Path(__file__)), arms_file=digest(args.arms_file), offheap=args.offheap or args.slots, repeats=args.repeats, queries=ALL, arm_conf=ARM_CONF, onheap_conf=ONHEAP_CONF, deadline=args.deadline, ref=args.ref)
ref = {} if args.ref == "self" else {q: read(Path(args.ref) / f"{q}_0.json") for q in ALL}
for i, arm in enumerate(plan):
    tag = f"{i:02d}{arm}"
    jar, chunk, profiled = arms[arm]
    if datetime.now(UTC) > deadline:
        note(event="skipped", tag=tag, reason="deadline")
        continue
    if jar is not None and jar not in jars:
        note(event="skipped", tag=tag, reason=f"{jar} not built")
        if args.gate_first and i == 0:
            break
        continue
    j = json.loads(json.dumps(template))
    j.update(name=dest.name, tag=tag, sf=args.sf, root=str(root), warmup=0 if profiled else 1, repeats=1 if profiled else args.repeats,
             variant=arm, code=code, comet=jar is not None, queries=ALL, slots=args.slots, cpus=cpus,
             limits={"host": os.environ.get("BENCH_HOST_LABEL", "unspecified")})
    for k in ("jar", "sha256", "native_sha256", "override"):
        j.pop(k, None)
    common = dict(base)
    if jar is not None:
        common.update(comet_conf)
        if arm in ONHEAP_ARMS:
            common.update(ONHEAP_CONF)
        common.update(ARM_CONF.get(arm, {}))
        path = W / (jar + ".jar")
        assert (digest(path), digest(W / (jar + ".so"))) == jars[jar]
        j.update(jar=str(path), sha256=jars[jar][0], native_sha256=jars[jar][1], pregrow=True)
    j["common"] = common
    os.environ.pop(CHUNK, None)
    if chunk:
        os.environ[CHUNK] = str(chunk)
    idle, ok = idle_wait()
    note(event="start", tag=tag, arm=arm, chunk_env=os.environ.get(CHUNK), profiled=profiled, idle=round(idle, 4), idle_ok=ok,
         other_users=others(), load=os.getloadavg())
    d = dest / tag
    live = root / "runs" / dest.name / tag  # where pilot runs the arm; launch copies it to d at the end
    done, info, prof = threading.Event(), {}, None
    if profiled:
        prof = threading.Thread(target=profile, args=(live, live / "profile.jfr", done, info), daemon=True)
        prof.start()
    try:
        launch(home, root, dest, j)
    except Exception as exc:
        done.set()
        note(event="failed", tag=tag, error=repr(exc), trace=traceback.format_exc()[-2000:], race=race_only(d / "spark.log"))
        if args.gate_first and i == 0:
            break
        continue
    finally:
        done.set()
        os.environ.pop(CHUNK, None)
    if prof:
        prof.join(timeout=150)
    m = read(d / "meta.json")
    checks = dict(common=m["common"] == common, cpus=m["cpus"] == cpus, comet=m["comet"] is (jar is not None))
    mem, bad_mem, warn = scan_log(d / "spark.log")
    if jar is not None:
        checks["resource"] = m.get("resource") == "jar:file:" + str(Path(j["jar"]).resolve()) + "!/org/apache/comet/linux/amd64/libcomet.so"
        libs = read(d / "libraries.json")
        checks["library"] = list(libs.values()) == [j["native_sha256"]]
        checks["library_on_data"] = all(k.startswith(LIB_PREFIX) for k in libs)
        sm = m.get("subquery_map") or {}
        checks["subquery_map"] = sm.get("table_length", 0) >= 16384 and sm.get("size_before") == 0 and sm.get("size_after") == 0
    checks["counters"] = (bad_mem == 0 and len(mem) > 0 and all(r["chunk"] == chunk for r in mem)) if jar in COUNTER_JARS else (bad_mem == 0 and not mem)
    checks["no_leak"] = not warn.get("Managed memory leak") and not warn.get("used memory is negative") and not warn.get("failed to hand back")
    if profiled:
        checks["profile"] = info.get("rc") == 0 and (d / "profile.jfr").exists() and (d / "profile.jfr").stat().st_size > 0
    records = [json.loads(x) for x in (d / "records.jsonl").read_text().splitlines()]
    if tag == "00P" and args.ref == "self":
        ref = {q: read(d / f"{q}_0.json") for q in ALL}
        note(event="reference", rows={q: len(ref[q]["rows"]) for q in ALL})
    times = {}
    for r in records:
        q = r["query"]; g = f"{q}_{r['iteration']}"
        got = read(d / (g + ".json"))
        exp = ref.get(q)
        ordered = exp is not None and got["schema"] == exp["schema"] and same(got["rows"], exp["rows"])
        multiset = exp is not None and got["schema"] == exp["schema"] and Counter(map(json.dumps, got["rows"])) == Counter(map(json.dumps, exp["rows"]))
        plan_text = (d / (g + ".plan")).read_text()
        note(event="query", tag=tag, arm=arm, query=g, seconds=r["seconds"], rows=len(got["rows"]), ordered=ordered,
             multiset=multiset, numeric=numeric(got, exp), smj=plan_text.count("CometSortMergeJoin"))
        if r["iteration"] >= 0:
            times.setdefault(q, []).append(r["seconds"])
    note(event="done", tag=tag, arm=arm, chunk=chunk, profiled=profiled, profiler=info, other_users=others(), checks=checks,
         warn=warn, mem_bad_lines=bad_mem, mem=mem_totals(mem), median={q: statistics.median(v) for q, v in times.items()})
    if args.gate_first and i == 0 and not (all(checks.values()) and len(records) == len(ALL) * (j["warmup"] + j["repeats"])):
        note(event="gate_failed", tag=tag)
        break
note(event="all_done")
