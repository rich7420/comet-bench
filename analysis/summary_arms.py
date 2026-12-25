"""Summary of one run_arms.py status file: checks, cell-by-cell correctness, per-JVM medians, arm ratios and
the COMETMEM counter totals. Prints COMPLETE when every planned tag finished with all checks true and every query
result equal to Spark's; exit code 0 only then."""
import json, statistics, sys
from collections import defaultdict

rows = [json.loads(x) for x in open(sys.argv[1])]
setup = next(r for r in rows if r["event"] == "setup")
plan = setup["plan"]
QS = tuple(setup.get("queries", ("q72", "q95", "q50")))
tags = [f"{i:02d}{a}" for i, a in enumerate(plan)]
done = {r["tag"]: r for r in rows if r["event"] == "done"}
fails = [r for r in rows if r["event"] in ("failed", "skipped", "gate_failed")]
queries = [r for r in rows if r["event"] == "query"]
print(f"slots {setup['slots']} sf {setup['sf']} plan {','.join(plan)} ref {setup['ref']}")
for r in fails:
    print("NOT DONE", r["event"], r["tag"], r.get("reason") or r.get("error", "")[:300])
bad_q = [q for q in queries if not (q["ordered"] and q["multiset"] and q["numeric"].get("ok"))]
print(f"query results {len(queries)}, not equal to Spark {len(bad_q)}")
for q in bad_q:
    print("  DIFF", q["tag"], q["query"], q["numeric"])
cells = sum(q["numeric"].get("cells", 0) for q in queries)
print(f"numeric cells compared {cells}, bad {sum(q['numeric'].get('bad', 0) for q in queries)}")
print()
print("tag     arm  chunk      checks  " + "".join(f"{q:8}" for q in QS) + "tasks  spark_acq  spark_rel  spark_ms/life_ms  max_ms   warn")
for t in tags:
    r = done.get(t)
    if not r:
        print(f"{t:7} missing")
        continue
    m = r["mem"]
    share = m["spark_ms"] / m["life_ms"] if m.get("life_ms") else 0.0
    med = r["median"]
    bad = [k for k, v in r["checks"].items() if not v]
    print(f"{t:7} {r['arm']:4} {r['chunk']:<10} {'OK' if not bad else 'BAD ' + ','.join(bad):7} "
          + "".join(f"{med.get(q, 0):7.2f} " for q in QS) +
          f"{m['tasks']:6} {m['spark_acquires']:10} {m['spark_releases']:10} {share:16.4f}  {m['spark_max_ms']:7.1f}  {r['warn']}")
print()
by_arm = defaultdict(lambda: defaultdict(list))
for t in tags:
    r = done.get(t)
    if r and not r["profiled"]:
        for q, v in r["median"].items():
            by_arm[r["arm"]][q].append(v)
print("arm  query  JVM medians (s)            mean")
for a in by_arm:
    for q in QS:
        v = by_arm[a][q]
        print(f"{a:4} {q:5}  {', '.join(f'{x:.2f}' for x in v):25}  {statistics.mean(v):.2f}")
for x, y in (("U", "F"), ("M8", "F"), ("M64", "F"), ("M0", "F"), ("M64", "M0"), ("M8", "M0")):
    if x in by_arm and y in by_arm:
        for q in QS:
            a, b = statistics.mean(by_arm[x][q]), statistics.mean(by_arm[y][q])
            print(f"{x} vs {y} {q}: {100 * (a / b - 1):+.2f}%")
ok = (all(t in done for t in tags) and not fails and not bad_q
      and all(all(done[t]["checks"].values()) for t in tags))
print("COMPLETE" if ok else "INCOMPLETE")
sys.exit(0 if ok else 1)
