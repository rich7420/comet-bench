"""Summarize one run_suite.py or run_tie.py status file (TPC-DS v4 queries x arms). argv: status.jsonl [--csv out.csv]. Facts only."""
import csv, json, math, sys
from collections import Counter, defaultdict

rows = [json.loads(l) for l in open(sys.argv[1])]
setup = next(r for r in rows if r["event"] == "setup")
QUERIES, ARMS, last = setup["queries"], setup["arms"], setup["repeats"] - 1
ev = Counter(r["event"] for r in rows)
print("events", dict(ev))
timed = {}   # (arm, query) -> last timed query event (a later race retry replaces an earlier error)
for r in rows:
    if r["event"] == "query" and r["iteration"] == last:
        timed[(r["arm"], r["query"])] = r
for r in rows:
    if r["event"] in ("jvm_failed", "crashed_query", "skipped", "race_retry"):
        print(r["event"], {k: v for k, v in r.items() if k not in ("trace", "event")})
badchk = [(r["tag"], r["checks"]) for r in rows if r["event"] == "done" and (not r["checks"] or not all(r["checks"].values()))]
print("checks not all true:", badchk)
starts = [r for r in rows if r["event"] == "start"]
print("idle min", min([r["idle"] for r in starts] or [0]), "idle_ok all", all(r["idle_ok"] for r in starts))
print()
print("| arm | timed ok | errors | timeouts | race | missing | exact | float_tol | DIFF | no_ref |")
status = {}
for a in ARMS:
    c = Counter()
    for q in QUERIES:
        r = timed.get((a, q))
        if r is None:
            c["missing"] += 1
        elif "error" in r:
            c["errors"] += 1
            c["timeouts"] += bool(r.get("timeout"))
            c["race"] += bool(r.get("race"))
        else:
            c["ok"] += 1
            v = r["compare"]["verdict"]
            c[{"exact": "exact", "float_tolerance": "float_tol", "DIFF": "DIFF"}.get(v, "no_ref")] += 1
    status[a] = c
    print(f"| {a} | {c['ok']} | {c['errors']} | {c['timeouts']} | {c['race']} | {c['missing']} | {c['exact']} | {c['float_tol']} | {c['DIFF']} | {c['no_ref']} |")
print("(for P, exact/float_tol/DIFF compare P's warm-up with P's timed result)")
print()
for a in ARMS:
    for q in QUERIES:
        r = timed.get((a, q))
        if r and "error" in r:
            print("ERROR", a, q, "timeout" if r.get("timeout") else "", r["error"][-300:].replace("\n", " "))
        elif r and r["compare"]["verdict"] == "DIFF":
            print("DIFF", a, q, json.dumps(r["compare"])[:400])
print()
both = [q for q in QUERIES if all((a, q) in timed and "error" not in timed[(a, q)] for a in ARMS)]
print("queries timed ok in every arm:", len(both))
tot = {a: sum(timed[(a, q)]["seconds"] for q in both) for a in ARMS}
print("sum of timed seconds over those:", {a: round(v, 1) for a, v in tot.items()})
for a in (ARMS[1:] if "P" in ARMS else []):
    g = math.exp(sum(math.log(timed[(a, q)]["seconds"] / timed[("P", q)]["seconds"]) for q in both) / max(len(both), 1))
    print(f"{a} vs P: total {(tot[a] / tot['P'] - 1) * 100:+.2f}%  geomean ratio {g:.4f}")
if "F" in ARMS and "S" in ARMS:
    g = math.exp(sum(math.log(timed[("F", q)]["seconds"] / timed[("S", q)]["seconds"]) for q in both) / max(len(both), 1))
    print(f"F vs S: total {(tot['F'] / tot['S'] - 1) * 100:+.2f}%  geomean ratio {g:.4f}")
if "--csv" in sys.argv:
    with open(sys.argv[sys.argv.index("--csv") + 1], "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["query"] + [f"{a}_{k}" for a in ARMS for k in ("seconds", "rows", "verdict", "error")])
        for q in QUERIES:
            line = [q]
            for a in ARMS:
                r = timed.get((a, q), {})
                line += [round(r["seconds"], 3) if "seconds" in r else "", r.get("rows", ""),
                         r.get("compare", {}).get("verdict", ""), ("timeout" if r.get("timeout") else (r.get("error", "")[:120]))]
            w.writerow(line)
complete = all(status[a]["ok"] == len(QUERIES) and status[a]["DIFF"] == 0 for a in ARMS) and not badchk and ev["all_done"] == 1
print("COMPLETE" if complete else "INCOMPLETE")
