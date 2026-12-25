#!/usr/bin/env python3
"""Facts: result stability and timing noise across every run in a folder of *.status.jsonl files.
A. results: per run and arm, how many query results equal Spark's and which do not.
B. timing noise: (1) spread of the 3 timed runs inside one JVM; (2) two JVMs of the same arm in one session;
(3) warm-up vs timed in the 103-query runs; (4) the same build in different sessions.
Value of a (JVM, query) = median of its timed runs (iteration >= 0). usage: python3 stability.py STATUS_DIR"""
import json, math, re, statistics, sys
from collections import defaultdict
from pathlib import Path

D = Path(sys.argv[1])
# arm code -> build (docs/reproducibility.md); run_suite.py tags are <nn><f|r><arm>, run_arms.py tags <nn><arm>.
# B2 takes every unprofiled arm except D0 and D8, including arms of the first runs that are not listed here;
# B4 takes only the arms listed here with a build name.
BUILD = {"P": "P", "S": "stock", "F": "filters", "R": "release120", "M8": "chunks-v1+8MiB", "N8": "chunks+8MiB", "M0": "chunks-v1+0", "M64": "chunks-v1+64MiB",
         "U": "filters onheap", "C": "filters conf C", "I": "filters conf I", "L": "stock-release", "D0": None, "D8": None}


def slots_of(p):
    """Slot count from the run's setup event; the label decides only for a file without one."""
    for l in open(p):
        r = json.loads(l)
        if r["event"] == "setup" and "slots" in r:
            return int(r["slots"])
    return 128 if "128" in p.name else 64
# Labels of setup and dry runs that are not timing data; the published runs never use them.
SKIP = re.compile(r"^(smoke|dry|d1[235])")


def load(p):
    rows = [json.loads(l) for l in open(p)]
    jv = {}  # tag -> dict(arm, vals{q: [s]}, warm{q: s}, equal{q: bool}, done, profiled)
    for r in rows:
        t = r.get("tag")
        if r["event"] == "start":
            jv.setdefault(t, dict(arm=r.get("arm") or re.sub(r"^\d+[fr]?", "", t), vals=defaultdict(list), warm={}, eq={}, done=False, profiled=r.get("profiled", False)))
        if r["event"] == "query":
            j = jv.setdefault(t, dict(arm=r.get("arm") or re.sub(r"^\d+[fr]?", "", t), vals=defaultdict(list), warm={}, eq={}, done=False, profiled=False))
            if "iteration" in r:
                q, it = r["query"], r["iteration"]
                ok = "error" not in r and (r.get("compare") or {}).get("verdict") in ("exact", "reference_warmup")
            else:
                q, it = r["query"].rsplit("_", 1); it = int(it)
                ok = bool(r["ordered"] and r["multiset"] and r["numeric"].get("ok"))
            if "error" in r:
                j["eq"][(q, it)] = None; continue
            j["eq"][(q, it)] = ok
            (j["vals"][q].append(r["seconds"]) if it >= 0 else j["warm"].__setitem__(q, r["seconds"]))
        if r["event"] == "done":
            jv[t]["done"] = True
    return jv


files = [p for p in sorted(D.glob("*.status.jsonl")) if not SKIP.match(p.name)]
runs = {p.name.replace(".status.jsonl", ""): load(p) for p in files}
SLOT = {p.name.replace(".status.jsonl", ""): slots_of(p) for p in files}
SLOTS = SLOT.__getitem__
lg = lambda x: abs(math.log(x))
def summ(xs):
    xs = sorted(xs)
    if not xs: return "n=0"
    pct = lambda p: xs[min(len(xs) - 1, int(p * len(xs)))]
    return f"n={len(xs)} median {math.exp(pct(.5)) - 1:+.1%} p90 {math.exp(pct(.9)) - 1:+.1%} max {math.exp(xs[-1]) - 1:+.1%}"

print("== A. results equal to Spark's (per run: arm -> equal / not equal / error; not-equal queries listed)")
for name, jv in runs.items():
    per = defaultdict(lambda: [0, 0, 0]); bad = set()
    for t, j in jv.items():
        for (q, it), ok in j["eq"].items():
            k = 2 if ok is None else (0 if ok else 1)
            per[j["arm"]][k] += 1
            if k: bad.add((j["arm"], q, "error" if ok is None else "not equal"))
    print(f"{name:12} " + "  ".join(f"{a}:{v[0]}/{v[1]}/{v[2]}" for a, v in sorted(per.items())) + (f"  | {sorted(bad)}" if bad else ""))

print("\n== B1. spread of the 3 timed runs inside one JVM: (max-min)/median, by slot count")
sp = defaultdict(list); spq = defaultdict(list)
for name, jv in runs.items():
    for t, j in jv.items():
        if j["profiled"]: continue
        for q, v in j["vals"].items():
            if len(v) >= 3:
                x = (max(v) - min(v)) / statistics.median(v); sp[SLOTS(name)].append(x); spq[(SLOTS(name), q)].append(x)
for s in sorted(sp):
    xs = sorted(sp[s]); print(f"slots {s}: n={len(xs)} median {statistics.median(xs):.1%} p90 {xs[int(.9 * len(xs))]:.1%} max {xs[-1]:.1%}")
for k in sorted(spq):
    xs = spq[k]; print(f"   {k}: n={len(xs)} median {statistics.median(xs):.1%} max {max(xs):.1%}")

print("\n== B2. two JVMs of the same arm in one session: later/earlier of the JVM values")
b2 = defaultdict(list)
for name, jv in runs.items():
    arms = defaultdict(list)
    for t, j in jv.items():
        if j["done"] and not j["profiled"] and j["arm"] not in ("D0", "D8"):
            arms[j["arm"]].append(t)
    for a, tags in arms.items():
        tags = sorted(tags, key=lambda x: int(re.match(r"\d+", x).group()) if re.match(r"\d+", x) else 0)
        if len(tags) < 2: continue
        t1, t2 = tags[0], tags[-1]
        for q in jv[t1]["vals"]:
            if q in jv[t2]["vals"] and jv[t1]["vals"][q] and jv[t2]["vals"][q]:
                r = statistics.median(jv[t2]["vals"][q]) / statistics.median(jv[t1]["vals"][q])
                b2[SLOTS(name)].append((name, a, q, r))
for s in sorted(b2):
    xs = [math.log(r) for *_, r in b2[s]]
    print(f"slots {s}: |later/earlier| {summ([abs(x) for x in xs])}; mean later/earlier {math.exp(statistics.mean(xs)) - 1:+.1%}; later slower in {sum(x > 0 for x in xs)}/{len(xs)}")
    for n, a, q, r in sorted(b2[s], key=lambda z: -abs(math.log(z[3])))[:8]:
        print(f"   largest: {n} {a} {q} {r - 1:+.1%}")

print("\n== B3. 103-query runs: timed / warm-up per query (one timed run), by timed length")
b3 = defaultdict(list)
for name in ("suite64", "suite128", "suite-chunks64", "suite-chunks128"):  # the 103-query runs, by label
    if name not in runs:
        continue
    for t, j in runs[name].items():
        for q, v in j["vals"].items():
            if v and q in j["warm"]:
                L = v[0]; b = "<5s" if L < 5 else ("5-30s" if L < 30 else ">=30s")
                b3[(SLOTS(name), b)].append(math.log(v[0] / j["warm"][q]))
for k in sorted(b3):
    xs = b3[k]; print(f"{k}: |timed/warm-up| {summ([abs(x) for x in xs])}; mean {math.exp(statistics.mean(xs)) - 1:+.1%}; share beyond 10%: {sum(abs(x) > math.log(1.1) for x in xs) / len(xs):.0%}")

print("\n== B4. the same build in different sessions (per query: session values; max/min)")
sess = defaultdict(lambda: defaultdict(list))  # (build, slots, q) -> run -> [values]
for name, jv in runs.items():
    for t, j in jv.items():
        b = BUILD.get(j["arm"])
        if not b or j["profiled"] or not j["done"]: continue
        for q, v in j["vals"].items():
            if v and all(j["eq"].get((q, i)) for i in range(len(v))):
                sess[(b, SLOTS(name), q)][name].append(statistics.median(v))
b4 = []
for k, d in sorted(sess.items()):
    if len(d) < 2: continue
    m = {n: statistics.mean(v) for n, v in d.items()}
    ratio = max(m.values()) / min(m.values()); b4.append((k, ratio))
    print(f"{k[0]:12} {k[1]:>3} {k[2]:5} max/min {ratio - 1:+6.1%}  " + "  ".join(f"{n}={x:.2f}" for n, x in m.items()))
