#!/usr/bin/env python3
"""Facts per query of the 103-query runs (in STATUS_DIR: suite64/suite128 for P,S,F,R; suite-chunks64/suite-chunks128 for M8): timed value, warm-up value,
whether every result equals Spark's, and the largest |timed/warm-up - 1| over the arms. Then, per comparison M8 vs X,
how many queries differ by more than that query's own warm-up/timed spread (the larger of the two arms', at least 10%).
usage: python3 perquery.py STATUS_DIR OUT.csv"""
import csv, json, math, sys
from pathlib import Path

D = Path(sys.argv[1])
def load(name):
    out = {}
    for l in open(D / f"{name}.status.jsonl"):
        r = json.loads(l)
        if r["event"] != "query": continue
        k = (r["arm"], r["query"])
        d = out.setdefault(k, {"t": None, "w": None, "ok": True})
        ok = "error" not in r and (r.get("compare") or {}).get("verdict") in ("exact", "reference_warmup")
        d["ok"] &= ok
        if "error" in r: continue
        d["t" if r["iteration"] == 0 else "w"] = r["seconds"]
    return out
rows = []
qs = None
for s in (64, 128):
    base, m8 = load(f"suite{s}"), load(f"suite-chunks{s}")
    allq = sorted({q for _, q in base}, key=lambda q: (int(''.join(c for c in q if c.isdigit())), q))
    qs = allq
    for q in allq:
        row = {"slots": s, "query": q}
        spread = 0.0
        for a, src in (("P", base), ("S", base), ("F", base), ("R", base), ("M8", m8)):
            d = src.get((a, q))
            row[f"{a}_timed"] = None if not d or d["t"] is None else round(d["t"], 2)
            row[f"{a}_ok"] = bool(d and d["ok"])
            if d and d["t"] and d["w"]:
                x = abs(math.log(d["t"] / d["w"])); row[f"{a}_tw"] = round(math.exp(x) - 1, 3); spread = max(spread, x)
        row["max_tw_spread"] = round(math.exp(spread) - 1, 3)
        rows.append(row)
with open(sys.argv[2], "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=sorted({k for r in rows for k in r}, key=lambda k: (k not in ("slots", "query"), k)))
    w.writeheader(); w.writerows(rows)
for s in (64, 128):
    R = [r for r in rows if r["slots"] == s]
    noisy = [r["query"] for r in R if r["max_tw_spread"] > 0.10]
    print(f"slots {s}: queries whose warm-up and timed differ by >10% in some arm: {len(noisy)}/{len(R)}")
    print("   ", " ".join(noisy))
    bad = [(r["query"], a) for r in R for a in ("P", "S", "F", "R", "M8") if not r[f"{a}_ok"]]
    print(f"   results not equal / errors: {bad}")
    for x in ("P", "S", "F", "R"):
        fast = slow = within = 0; fast10 = slow10 = 0
        for r in R:
            a, b = r["M8_timed"], r[f"{x}_timed"]
            if not (a and b and r["M8_ok"] and r[f"{x}_ok"]): continue
            e = math.log(a / b)
            thr = max(math.log(1.10), *(math.log(1 + r.get(f"{k}_tw", 0)) for k in ("M8", x)))
            fast += e < -thr; slow += e > thr; within += abs(e) <= thr
            fast10 += e < -math.log(1.1); slow10 += e > math.log(1.1)
        print(f"   M8 vs {x}: >10% faster {fast10}, slower {slow10} | beyond own spread: faster {fast}, slower {slow}, within {within}")
