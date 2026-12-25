#!/usr/bin/env python3
"""Scan a tree for text that must not be published. Exit 0 if clean, 1 on any hit, 2 on a usage error.

Two kinds of checks run on every file name and every file's text (.git is skipped):
1. Generic patterns built in below: e-mail addresses, IPv4-like strings (except those in ALLOWED_IPS:
   127.0.0.1, 0.0.0.0 and two version numbers), home-directory
   paths, SSH key file names and private-key headers, common cloud and API token formats, cloud project flags, and
   CJK characters (the repository is English-only).
2. Private terms (host names, user names, personal names, paths) that the repository must not contain, so they are
   not listed here. They live in a terms file kept outside the repository, given with --terms FILE or $SCRUB_TERMS.
   Each line of that file is "<sha256 of the lower-cased term> <length> <word|sub>"; make lines with
   `scrub_check.py --hash-term TERM [--sub]`. A "word" term matches only between non-word characters; a "sub" term
   matches anywhere. Matching is case-insensitive.

usage: scrub_check.py [--terms FILE | --generic-only] [PATH ...]   (directories or files; default: the repository root)
       scrub_check.py --hash-term TERM [--sub]"""
import hashlib
import os
import re
import sys
from collections import defaultdict
from pathlib import Path

GENERIC = {
    "email": r"[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}",
    "ipv4": r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])",
    "home path": r"/(?:Users|home)/[A-Za-z0-9._-]+|~/",
    "ssh key": r"\bid_(?:rsa|dsa|ecdsa|ed25519)\b|_ed25519\b|\.pem\b|\.ssh/|-----BEGIN [A-Z ]*PRIVATE KEY-----",
    "token": r"AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_|xox[abposr]-|AIza[0-9A-Za-z_-]{35}|\bsk-[A-Za-z0-9]{20,}",
    "cloud project": r"--project[= ]|\bgcloud\b|projects/[a-z][a-z0-9-]{4,}",
    "cjk": r"[\u3040-\u30ff\u3400-\u9fff\uf900-\ufaff]",
}
ALLOWED_IPS = {"127.0.0.1", "0.0.0.0", "0.10.9.9", "21.0.13.1"}  # the last two are version numbers (py4j, a JDK)


def term_line(term, sub):
    t = term.lower()
    return f"{hashlib.sha256(t.encode()).hexdigest()} {len(t)} {'sub' if sub else 'word'}"


def load_terms(path):
    groups = defaultdict(set)  # (length, mode) -> hashes
    for n, line in enumerate(Path(path).read_text().splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        h, length, mode = line.split()
        if mode not in ("word", "sub") or len(h) != 64:
            raise ValueError(f"{path}:{n}: bad line")
        groups[(int(length), mode)].add(h)
    return groups


def word_char(c):
    return c.isalnum() or c == "_"


def private_hits(text, groups):
    low = text.lower()
    hits = set()
    for (length, mode), hashes in groups.items():
        for i in range(len(low) - length + 1):
            if mode == "word" and ((i > 0 and word_char(low[i - 1])) or (i + length < len(low) and word_char(low[i + length]))):
                continue
            if hashlib.sha256(low[i:i + length].encode()).hexdigest() in hashes:
                line = low.count("\n", 0, i) + 1
                hits.add((line, f"private term ({length} chars, {mode})"))
    return hits


def generic_hits(text):
    hits = set()
    for name, pattern in GENERIC.items():
        for m in re.finditer(pattern, text):
            if name == "ipv4" and m.group(0) in ALLOWED_IPS:
                continue
            hits.add((text.count("\n", 0, m.start()) + 1, f"{name}: {m.group(0)!r}"))
    return hits


def main(argv):
    if argv[:1] == ["--hash-term"]:
        if len(argv) < 2:
            print(__doc__)
            return 2
        print(term_line(argv[1], "--sub" in argv[2:]))
        return 0
    terms = os.environ.get("SCRUB_TERMS")
    generic_only = False
    rest = []
    i = 0
    while i < len(argv):
        if argv[i] == "--terms" and i + 1 < len(argv):
            terms = argv[i + 1]
            i += 2
            continue
        if argv[i] == "--generic-only":
            generic_only = True
        else:
            rest.append(argv[i])
        i += 1
    if not terms and not generic_only:
        print("give --terms FILE (or set SCRUB_TERMS), or --generic-only to run only the built-in patterns", file=sys.stderr)
        return 2
    groups = load_terms(terms) if terms else {}
    roots = [Path(r).resolve() for r in rest] or [Path(__file__).resolve().parent.parent]
    missing = [str(r) for r in roots if not r.exists()]
    if missing:
        print(f"no such path: {', '.join(missing)}", file=sys.stderr)
        return 2
    self_path = Path(__file__).resolve()
    files = []
    for root in roots:
        if root.is_file():
            files.append((root, root.name))
        else:
            files += [(p, str(p.relative_to(root))) for p in sorted(root.rglob("*"))
                      if p.is_file() and ".git" not in p.relative_to(root).parts]
    total = 0
    for p, rel in files:
        found = {(0, h) for _, h in private_hits(rel, groups) | generic_hits(rel)}
        try:
            text = p.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            found.add((0, "binary file (not scanned; binaries should not be published)"))
            text = ""
        found |= private_hits(text, groups)
        if p != self_path:  # the pattern table above would match itself
            found |= generic_hits(text)
        for line, what in sorted(found):
            print(f"{rel}:{line}: {what}")
        total += len(found)
    print(f"scanned {len(files)} files under {', '.join(map(str, roots))}; {sum(len(v) for v in groups.values())} private terms; "
          f"{len(GENERIC)} generic patterns; hits: {total}")
    return 1 if total else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
