"""Tie check: the suite runner (run_suite.py without M8 and --ref) restricted to --queries, each query sent as an
override whose final ORDER BY ... LIMIT n gets every output column appended by ordinal, so the LIMIT cannot pick
different tied rows (total_order below; also in analysis/tieorder.py). Use it when a query's result differs between
engines, or between two passes of plain Spark, only in which tied rows a LIMIT keeps. --ncols-from names an earlier
suite run whose P-1/<q>_0.json gives the output column count. --dry prints the rewritten queries and exits."""
import argparse, hashlib, json, os, re, sys, time, traceback, zipfile
from collections import Counter
from datetime import datetime, UTC
from decimal import Decimal
from pathlib import Path

Q = Path(os.environ["BENCH_DIR"]).resolve()
REPO = Path(__file__).resolve().parent.parent
ROOT = REPO / "harness"
EVIDENCE = Path(os.environ.get("BENCH_EVIDENCE", Q / "evidence"))
LIB_PREFIX = os.environ.get("BENCH_LIB_PREFIX", str(Q) + "/")
sys.path.insert(0, str(ROOT))
from pilot import affinity, launch
from prepare import PINS, digest
from phases import Q95
from report import read, same

PINS["sql"]["q95"] = Q95
ap = argparse.ArgumentParser()
ap.add_argument("--sf", type=int, choices=[1, 1000], required=True)
ap.add_argument("--slots", type=int, required=True)
ap.add_argument("--label", required=True)
ap.add_argument("--deadline", required=True)
ap.add_argument("--arms", default="P,S,F,R")
ap.add_argument("--timeout", type=float, default=1200)
ap.add_argument("--warmup", type=int, default=1)
ap.add_argument("--repeats", type=int, default=1)
ap.add_argument("--queries", required=True)
ap.add_argument("--ncols-from", required=True, help="run dir whose P-1/<q>_0.json gives the output column count")
ap.add_argument("--dry", action="store_true", help="print the rewritten queries and exit")
args = ap.parse_args()
deadline = datetime.fromisoformat(args.deadline)

home = Path(os.environ["PILOT_HOME"]).resolve()
root = home / f"sf{args.sf}"
for f in ("ready.json", "q95-ready.json", "extra8-ready.json"):
    assert (root / f).exists(), f
cpus = affinity(args.slots)
assert cpus == list(range(args.slots)), cpus
template = read(REPO / "configs" / "job_template.json")
code = {p.name: digest(p) for p in sorted(ROOT.iterdir()) if p.is_file() and p.suffix in (".py", ".json")}
QUERIES = list(PINS["sql"])
assert len(QUERIES) == 103 and QUERIES[0] == "q1" and QUERIES[-1] == "q99", QUERIES

# ---- tieorder.py (verbatim) ----

import re

TAIL = re.compile(r"\border\s+by\s+(?P<keys>.+?)\s+limit\s+(?P<n>\d+)\s*;?\s*$", re.I | re.S)


def total_order(text, ncols):
    text = text.strip()
    starts = [m.start() for m in re.finditer(r"\border\s+by\b", text, re.I)]
    if not starts:
        raise ValueError("no ORDER BY")
    last = starts[-1]
    m = TAIL.match(text, last)
    if not m:
        raise ValueError("last ORDER BY is not followed by LIMIT n at the end")
    keys = m.group("keys")
    if keys.count("(") != keys.count(")") or re.search(r"\bselect\b", keys, re.I):
        raise ValueError("ORDER BY keys are not a plain list")
    head = text[:last]
    if head.count("(") != head.count(")"):
        raise ValueError("last ORDER BY sits inside parentheses")
    extra = ", ".join(str(i) for i in range(1, ncols + 1))
    return f"{head}order by {keys.strip()}, {extra}\nlimit {m.group('n')}"
# ---- end tieorder.py ----
from prepare import sql_text
QUERIES = [q for q in args.queries.split(",") if q]
assert QUERIES and set(QUERIES) <= set(PINS["sql"]), QUERIES
OVERRIDE = {q: total_order(sql_text(home / (q + ".sql")).rstrip(";"),
                           len(read(Path(args.ncols_from) / "P-1" / f"{q}_0.json")["schema"])) for q in QUERIES}
if args.dry:
    print(json.dumps(OVERRIDE, indent=1)); sys.exit(0)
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
    "spark.memory.offHeap.size": f"{args.slots}g",
    "spark.dynamicAllocation.enabled": "false",
    "spark.driver.memory": f"{args.slots * 3 // 2}g",
    "spark.sql.iceberg.data-planning-mode": "local",
    "spark.sql.iceberg.delete-planning-mode": "local",
}
comet_conf = {"spark.comet.exec.sortMergeJoinWithJoinFilter.enabled": "true",
              "spark.comet.exec.join.dynamicFilter.enabled": "true",
              "spark.comet.exec.join.rangeFilter.enabled": "false"}
W = home / "build"
jars = {}
for name in ("stock", "filters"):  # a build is used only if build_<name>.rc exists and holds 0
    rc = EVIDENCE / f"build_{name}.rc"
    if rc.exists() and rc.read_text().strip() == "0":
        h = {line.split()[1]: line.split()[0] for line in (EVIDENCE / f"{name}.sha256").read_text().splitlines()}
        jars[name] = (str(W / (name + ".jar")), h[name + ".jar"], h[name + ".so"])
release = home / "comet-spark-spark4.1_2.13-1.2.0.jar"
with zipfile.ZipFile(release) as z:
    so = hashlib.sha256(z.read("org/apache/comet/linux/amd64/libcomet.so")).hexdigest()
assert digest(release) == PINS["jars"][release.name]
jars["release120"] = (str(release), PINS["jars"][release.name], so)
arms = {"P": None, "S": "stock", "F": "filters", "R": "release120"}
order = [a for a in args.arms.split(",") if a]
assert set(order) <= set(arms) and order[0] == "P", order
assert all(arms[a] is None or arms[a] in jars for a in order), ("jar not built", order)

dest = Q / "runs" / args.label
dest.mkdir(parents=True)
(dest / "override.json").write_text(json.dumps(OVERRIDE, indent=1))
log = (Q / "runs" / f"{args.label}.status.jsonl").open("a")
RACE = re.compile(r'Subquery \d+ not found for plan \d+|NullPointerException: Cannot invoke "java\.util\.HashMap\.get\(Object\)" because the return value of "java\.util\.HashMap\.get\(Object\)" is null')
INTS = ("tinyint", "smallint", "int", "bigint")


def numeric(got, exp):
    """Cell-by-cell numeric check in row order: integers and decimals exact, float/double within 1e-9 relative."""
    cells = bad = 0
    max_abs, max_rel = Decimal(0), 0.0
    for rg, rx in zip(got["rows"], exp["rows"]):
        for (name, kind), a, b in zip(exp["schema"], rg, rx):
            floating = kind in ("double", "float")
            if not (kind in INTS or kind.startswith("decimal") or floating):
                continue
            cells += 1
            if a is None or b is None:
                bad += (a is None) != (b is None)
                continue
            x, y = Decimal(repr(a) if floating else str(a)), Decimal(repr(b) if floating else str(b))
            d = abs(x - y)
            rel = float(d) / max(abs(float(y)), 1e-300) if d else 0.0
            bad += (rel > 1e-9) if floating else (d != 0)
            max_abs, max_rel = max(max_abs, d), max(max_rel, rel)
    return dict(ok=bad == 0, cells=cells, bad=bad, max_abs=str(max_abs), max_rel=max_rel)


def compare(got, exp):
    """exact: same multiset of rows; float_tolerance: after sorting, all non-float cells equal and floats within 1e-9;
    otherwise DIFF. ordered tells whether the row order is also the same."""
    if exp is None:
        return dict(verdict="no_reference")
    if got["schema"] != exp["schema"]:
        return dict(verdict="DIFF", reason="schema", got=got["schema"], exp=exp["schema"])
    if len(got["rows"]) != len(exp["rows"]):
        return dict(verdict="DIFF", reason="row count", got=len(got["rows"]), exp=len(exp["rows"]))
    ordered = same(got["rows"], exp["rows"])
    if Counter(map(json.dumps, got["rows"])) == Counter(map(json.dumps, exp["rows"])):
        return dict(verdict="exact", ordered=ordered, rows=len(exp["rows"]))
    flt = [k in ("double", "float") for _, k in exp["schema"]]

    def key(r):
        return json.dumps([float(f"{v:.9g}") if f and isinstance(v, (int, float)) else v for v, f in zip(r, flt)])

    gs, es = sorted(got["rows"], key=key), sorted(exp["rows"], key=key)
    n = numeric(dict(schema=exp["schema"], rows=gs), dict(schema=exp["schema"], rows=es))
    numk = [k in INTS or k.startswith("decimal") or k in ("double", "float") for _, k in exp["schema"]]
    other_equal = all(a == b for rg, rx in zip(gs, es) for a, b, nk in zip(rg, rx, numk) if not nk)
    if n["ok"] and other_equal:
        return dict(verdict="float_tolerance", ordered=ordered, rows=len(exp["rows"]), numeric=n)
    return dict(verdict="DIFF", reason="values", ordered=ordered, numeric=n, other_equal=other_equal)


def note(**kw):
    kw["utc"] = datetime.now(UTC).isoformat()
    print(json.dumps(kw, default=str), file=log, flush=True)
    print(json.dumps(kw, default=str)[:300], flush=True)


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
    n = 0
    for p in Path("/proc").iterdir():
        if p.name.isdigit():
            try:
                uid = p.stat().st_uid
                n += uid >= 1000 and uid not in (me, 65534)
            except OSError:
                pass
    return n


note(event="setup", sf=args.sf, slots=args.slots, cpus=f"0-{args.slots - 1}", arms=order, jars=jars, base=base,
     queries=QUERIES, timeout=args.timeout, warmup=args.warmup, repeats=args.repeats, code=code,
     runner=digest(Path(__file__)), deadline=args.deadline, override=OVERRIDE, ncols_from=args.ncols_from,
     extra8=digest(root / "extra8-ready.json"))
ref = {}          # query -> P timed result
p_warm = {}       # query -> P warm-up result (self-consistency of plain Spark)


def run_jvm(arm, tag, queries):
    """One JVM over `queries`. Returns (records, crashed) where crashed is True if the JVM ended abnormally."""
    jar = arms[arm]
    j = json.loads(json.dumps(template))
    j.update(name=dest.name, tag=tag, sf=args.sf, root=str(root), warmup=args.warmup, repeats=args.repeats,
             variant=arm, code=code, comet=jar is not None, queries=queries, slots=args.slots, cpus=cpus,
             isolate=True, query_timeout=args.timeout, limits={"host": os.environ.get("BENCH_HOST_LABEL", "unspecified")})
    for k in ("jar", "sha256", "native_sha256", "override"):
        j.pop(k, None)
    j["override"] = {q: OVERRIDE[q] for q in queries}
    common = dict(base)
    if jar is not None:
        common.update(comet_conf)
        path, jsha, nsha = jars[jar]
        assert digest(Path(path)) == jsha
        j.update(jar=path, sha256=jsha, native_sha256=nsha)
    j["common"] = common
    idle, ok = idle_wait()
    note(event="start", arm=arm, tag=tag, queries=len(queries), idle=round(idle, 4), idle_ok=ok,
         other_users=others(), load=os.getloadavg())
    crashed = False
    try:
        launch(home, root, dest, j)
    except Exception as exc:
        crashed = True
        note(event="jvm_failed", arm=arm, tag=tag, error=repr(exc), trace=traceback.format_exc()[-2000:])
    d = dest / tag
    records = [json.loads(x) for x in (d / "records.jsonl").read_text().splitlines()] if (d / "records.jsonl").exists() else []
    checks = {}
    if (d / "meta.json").exists():
        m = read(d / "meta.json")
        checks = dict(common=m["common"] == common, cpus=m["cpus"] == cpus, comet=m["comet"] is (jar is not None))
        if jar is not None:
            sm = m.get("subquery_map") or {}
            checks["subquery_map"] = sm.get("table_length", 0) >= 16384 and sm.get("size_before") == 0 and sm.get("size_after") == 0
            checks["resource"] = m.get("resource") == "jar:file:" + str(Path(j["jar"]).resolve()) + "!/org/apache/comet/linux/amd64/libcomet.so"
            if (d / "libraries.json").exists():
                libs = read(d / "libraries.json")
                checks["library"] = list(libs.values()) == [j["native_sha256"]]
                checks["library_on_data"] = all(k.startswith(LIB_PREFIX) for k in libs)
            else:
                checks["library"] = checks["library_on_data"] = False
    for r in records:
        q, i = r["query"], r["iteration"]
        if "error" in r:
            note(event="query", arm=arm, tag=tag, query=q, iteration=i, seconds=r["seconds"], error=r["error"][-1500:],
                 timeout=r.get("timeout", False), race=bool(RACE.search(r["error"])))
            continue
        got = read(d / f"{q}_{i}.json")
        if arm == "P":
            if i < 0:
                p_warm[q] = got
                cmp = dict(verdict="reference_warmup")
            else:
                ref[q] = got
                cmp = compare(p_warm[q], got) if q in p_warm else dict(verdict="no_warmup")
                cmp["kind"] = "p_self"
        else:
            cmp = compare(got, ref.get(q))
        plan_text = (d / f"{q}_{i}.plan").read_text() if (d / f"{q}_{i}.plan").exists() else ""
        note(event="query", arm=arm, tag=tag, query=q, iteration=i, seconds=r["seconds"], rows=len(got["rows"]),
             compare=cmp, comet_nodes=len(re.findall(r"\bComet\w+", plan_text)))
    note(event="done", arm=arm, tag=tag, crashed=crashed, records=len(records), checks=checks)
    return records, crashed


for arm in order:
    todo = list(QUERIES)
    timed_ok, timed_err = {}, {}
    for k in range(1, 5):
        if not todo:
            break
        if datetime.now(UTC) > deadline:
            note(event="skipped", arm=arm, reason="deadline", queries=todo)
            break
        tag = f"{arm}-{k}"
        records, crashed = run_jvm(arm, tag, todo)
        for r in records:
            if r["iteration"] == args.repeats - 1:
                (timed_err if "error" in r else timed_ok)[r["query"]] = r
                if "error" not in r:
                    timed_err.pop(r["query"], None)
        if not crashed:
            break
        seen = [(r["iteration"], r["query"]) for r in records]
        sequence = [(i, q) for i in range(-args.warmup, args.repeats) for q in todo]
        lost = next((x for x in sequence if x not in seen), None) if records else None  # no record: JVM never reached a query
        if lost is not None:
            note(event="crashed_query", arm=arm, tag=tag, query=lost[1], iteration=lost[0])
            timed_err[lost[1]] = dict(query=lost[1], error="JVM ended while this query ran", crashed=True)
        todo = [q for q in todo if q not in timed_ok and q not in timed_err]
    race = [q for q, r in timed_err.items() if RACE.search(r.get("error", ""))]
    if race and datetime.now(UTC) <= deadline:
        note(event="race_retry", arm=arm, queries=race)
        run_jvm(arm, f"{arm}-retry", race)
note(event="all_done")
