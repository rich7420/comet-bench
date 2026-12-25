"""Rewrite a TPC-DS query so its final ORDER BY ... LIMIT n is a total order on the output.

The final ORDER BY keeps its own keys and gets every output column appended by ordinal
(", 1, 2, ..., k"), so the LIMIT picks the same rows on any correct engine. Refuses (raises)
when the last ORDER BY is not clearly the outermost one."""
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
