"""Facts only: the 103-query runs at two slot counts side by side.
argv: SUITE128.status.jsonl SUITE64.status.jsonl [--csv out.csv]   (run_suite.py status files at 128 and 64 slots)
Per arm: queries timed OK at both slot counts, summed seconds, geometric mean of per-query ratios 128/64.
Per query: timed seconds per arm and slot count, and the 128/64 ratio per arm. Uses the last timed record of each
(arm, query), as summary_suite.py does (a later race retry replaces an earlier error)."""
import csv, json, math, sys


def load(path):
    rows = [json.loads(l) for l in open(path)]
    setup = next(r for r in rows if r["event"] == "setup")
    last = setup["repeats"] - 1
    timed = {}
    for r in rows:
        if r["event"] == "query" and r["iteration"] == last:
            timed[(r["arm"], r["query"])] = r
    return setup, timed


def ok(r):
    return r is not None and "error" not in r


hi_path, lo_path = sys.argv[1], sys.argv[2]
sh, th = load(hi_path)
sl, tl = load(lo_path)
assert sh["queries"] == sl["queries"], "query lists differ"
Q = sh["queries"]
arms = [a for a in sh["arms"] if a in sl["arms"]]
print(f"high={hi_path} slots={sh['slots']}  low={lo_path} slots={sl['slots']}  arms={arms}")
geo = {}
for a in arms:
    both = [q for q in Q if ok(th.get((a, q))) and ok(tl.get((a, q)))]
    hs = sum(th[(a, q)]["seconds"] for q in both)
    ls = sum(tl[(a, q)]["seconds"] for q in both)
    g = math.exp(sum(math.log(th[(a, q)]["seconds"] / tl[(a, q)]["seconds"]) for q in both) / len(both)) if both else float("nan")
    geo[a] = g
    slower = sum(th[(a, q)]["seconds"] > tl[(a, q)]["seconds"] for q in both)
    print(f"arm {a}: ok at both {len(both)}  sum_s high {hs:.1f} low {ls:.1f}  sum ratio {hs / ls if ls else float('nan'):.3f}"
          f"  geomean ratio {g:.3f}  queries slower at high {slower}")
print()
hdr = ["query"] + [f"{a}{s}" for a in arms for s in (sh["slots"], sl["slots"])] + [f"{a}_ratio" for a in arms]
print("| " + " | ".join(hdr) + " |")
table = []
for q in Q:
    line = [q]
    for a in arms:
        for t in (th, tl):
            r = t.get((a, q))
            line.append(f"{r['seconds']:.2f}" if ok(r) else ("ERR" if r else "-"))
    for a in arms:
        rh, rl = th.get((a, q)), tl.get((a, q))
        line.append(f"{rh['seconds'] / rl['seconds']:.3f}" if ok(rh) and ok(rl) else "-")
    table.append(line)
    print("| " + " | ".join(line) + " |")
if "--csv" in sys.argv:
    with open(sys.argv[sys.argv.index("--csv") + 1], "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(hdr)
        w.writerows(table)
