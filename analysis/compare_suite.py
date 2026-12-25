#!/usr/bin/env python3
"""Facts: an M8 (or --arm) 103-query run against an earlier suite run with P, S, F, R at the same slot count, and,
given both slot counts, M8's 128/64 ratio next to P's and F's over the same queries. Uses the last timed record of each
(arm, query) as summary_suite.py does. Prints the pre-registered rule outcome for the 128/64 ratio but no other reading.
usage: compare_suite.py M8_128_STATUS SUITE128_STATUS [M8_64_STATUS SUITE64_STATUS] [--csv out.csv] [--arm N8]
--arm names the arm of the first status files (default M8; output still labels it M8)."""
import csv, json, math, sys
from collections import Counter


def load(path):
    rows = [json.loads(l) for l in open(path)]
    setup = next(r for r in rows if r["event"] == "setup")
    last = setup["repeats"] - 1
    timed = {}
    for r in rows:
        if r["event"] == "query" and r["iteration"] == last:
            timed[(r["arm"], r["query"])] = r
    done = [r for r in rows if r["event"] == "done"]
    return setup, timed, done


def ok(r):
    return r is not None and "error" not in r


def gm(xs):
    return math.exp(sum(math.log(x) for x in xs) / len(xs)) if xs else float("nan")


ARM = sys.argv[sys.argv.index("--arm") + 1] if "--arm" in sys.argv else "M8"
args = [a for i, a in enumerate(sys.argv[1:], 1) if a not in ("--csv", "--arm") and sys.argv[i - 1] != "--arm"]
out_csv = sys.argv[sys.argv.index("--csv") + 1] if "--csv" in sys.argv else None
if out_csv:
    args.remove(out_csv)
pairs = [(args[0], args[1])] + ([(args[2], args[3])] if len(args) >= 4 else [])
per = {}
for m_path, q_path in pairs:
    sm, tm, dm = load(m_path)
    tm = {("M8" if k[0] == ARM else k[0], k[1]): v for k, v in tm.items()}
    sq, tq, _ = load(q_path)
    assert sm["queries"] == sq["queries"] and sm["slots"] == sq["slots"] and sm["sf"] == sq["sf"], "runs do not match"
    Q, s = sm["queries"], sm["slots"]
    per[s] = (Q, tm, tq)
    print(f"== {s} slots: M8 {m_path} vs {q_path} (arms {sq['arms']})")
    for d in dm:
        mem = d.get("mem") or {}
        ratio = (mem.get("spark_ms", 0) / mem["life_ms"]) if mem.get("life_ms") else 0
        print(f"   JVM {d['tag']}: crashed={d['crashed']} checks={d['checks']} tasks={mem.get('tasks')} spark_acquires={mem.get('spark_acquires')}"
              f" spark_ms/life_ms={ratio:.5f} spark_max_ms={mem.get('spark_max_ms')} leak={mem.get('leak')}")
    v = Counter()
    for q in Q:
        r = tm.get(("M8", q))
        v["missing" if r is None else "error" if "error" in r else r["compare"]["verdict"]] += 1
    print("   M8 verdicts:", dict(v))
    for q in Q:
        r = tm.get(("M8", q))
        if r is None or "error" in r or r["compare"]["verdict"] not in ("exact", "float_tolerance"):
            print("   not equal:", q, "missing" if r is None else (r.get("error", "")[-200:] if "error" in r else json.dumps(r["compare"])[:200]))
    for x in sq["arms"]:
        both = [q for q in Q if ok(tm.get(("M8", q))) and ok(tq.get((x, q)))]
        tM, tX = sum(tm[("M8", q)]["seconds"] for q in both), sum(tq[(x, q)]["seconds"] for q in both)
        rat = [tm[("M8", q)]["seconds"] / tq[(x, q)]["seconds"] for q in both]
        print(f"   M8 vs {x}: n={len(both)} total {tM:.1f} vs {tX:.1f} s ({(tM / tX - 1) * 100:+.2f}%), geomean ratio {gm(rat):.4f},"
              f" faster >10%: {sum(r < 1 / 1.1 for r in rat)}, slower >10%: {sum(r > 1.1 for r in rat)}")
    both = [q for q in Q if ok(tm.get(("M8", q))) and ok(tq.get(("F", q)))]
    top = sorted(both, key=lambda q: tm[("M8", q)]["seconds"] - tq[("F", q)]["seconds"])
    print("   largest savings vs F:", ", ".join(f"{q} {tq[('F', q)]['seconds']:.1f}->{tm[('M8', q)]['seconds']:.1f}" for q in top[:12]))
    print("   largest losses vs F:", ", ".join(f"{q} {tq[('F', q)]['seconds']:.1f}->{tm[('M8', q)]['seconds']:.1f}" for q in top[::-1][:6]))
if len(per) == 2:
    (Qh, mh, qh), (Ql, ml, ql) = per[max(per)], per[min(per)]
    common = [q for q in Qh if ok(mh.get(("M8", q))) and ok(ml.get(("M8", q))) and all(ok(qh.get((a, q))) and ok(ql.get((a, q))) for a in ("P", "F"))]
    print(f"== {max(per)}/{min(per)} over {len(common)} queries ok for M8, P and F at both slot counts")
    for a, hi, lo in (("M8", mh, ml), ("P", qh, ql), ("F", qh, ql)):
        th, tl = sum(hi[(a, q)]["seconds"] for q in common), sum(lo[(a, q)]["seconds"] for q in common)
        g = gm([hi[(a, q)]["seconds"] / lo[(a, q)]["seconds"] for q in common])
        print(f"   {a}: total {th:.1f} / {tl:.1f} = {th / tl:.3f}, geomean of per-query ratios {g:.3f}")
    r = sum(mh[("M8", q)]["seconds"] for q in common) / sum(ml[("M8", q)]["seconds"] for q in common)
    print("   pre-set rule on M8 128/64 total:", "fixed (<=1.05)" if r <= 1.05 else "partly (1.05-1.20)" if r < 1.20 else "not fixed (>=1.20)")
if out_csv:
    with open(out_csv, "w", newline="") as f:
        w = csv.writer(f)
        slots = sorted(per, reverse=True)
        arms = ["P", "S", "F", "R"]
        w.writerow(["query"] + [f"{a}_{s}" for s in slots for a in arms + ["M8"]] + [f"M8_{s}_verdict" for s in slots])
        for q in per[slots[0]][0]:
            line = [q]
            for s in slots:
                _, tm, tq = per[s]
                for a in arms:
                    r = tq.get((a, q)); line.append(round(r["seconds"], 3) if ok(r) else "")
                r = tm.get(("M8", q)); line.append(round(r["seconds"], 3) if ok(r) else "")
            for s in slots:
                r = per[s][1].get(("M8", q)); line.append("" if r is None else "error" if "error" in r else r["compare"]["verdict"])
            w.writerow(line)
