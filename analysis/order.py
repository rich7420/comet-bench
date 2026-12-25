#!/usr/bin/env python3
"""Facts: within-JVM order effect, timed run 3 / timed run 1, per slot count and arm (runs with >= 3 timed runs, not suite*). usage: python3 order.py STATUS_DIR"""
import json, math, re, statistics, sys
from collections import defaultdict
from pathlib import Path
d = defaultdict(list)
for p in sorted(Path(sys.argv[1]).glob("*.status.jsonl")):
    if re.match(r"(smoke|dry|d1[235]|suite)", p.name): continue  # setup and dry runs, and the 103-query runs
    s = 128 if "128" in p.name else 64  # replaced by the setup event's slot count when the file has one
    v = defaultdict(dict); arm = {}
    for l in open(p):
        r = json.loads(l)
        if r["event"] == "setup" and "slots" in r: s = int(r["slots"])
        if r["event"] == "start": arm[r["tag"]] = r.get("arm") or re.sub(r"^\d+[fr]?", "", r["tag"])
        if r["event"] == "query" and "iteration" not in r:
            q, it = r["query"].rsplit("_", 1); v[r["tag"]].setdefault(q, {})[int(it)] = r["seconds"]
    for t, qs in v.items():
        for q, its in qs.items():
            if 0 in its and 2 in its: d[(s, arm.get(t, "?"))].append(math.log(its[2] / its[0]))
for k in sorted(d):
    xs = d[k]; print(k, f"n={len(xs)} mean run3/run1 {math.exp(statistics.mean(xs)) - 1:+.1%}  run3 slower in {sum(x > 0 for x in xs)}/{len(xs)}")
