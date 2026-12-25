"""Mirror immutable Iceberg files during loading and seal a verified local-disk checkpoint."""

import argparse
import hashlib
import json
import os
import shutil
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import unquote, urlsplit

from prepare import digest
from worker import RESERVE, write_json


def sync(src, dest, entries, expected=None):
    def transfer(rel):
        if rel.is_absolute() or ".." in rel.parts or not rel.parts:
            raise ValueError(rel)
        source = src / rel
        target = dest / rel
        if source.resolve() != source or target.resolve() != target:
            raise ValueError(f"Unexpected link in {rel}")
        size = source.stat().st_size
        if not target.exists():
            target.parent.mkdir(exist_ok=True, parents=True)
            with NamedTemporaryFile(dir=target.parent, delete=False, prefix=".transfer-") as f:
                with source.open("rb") as r:
                    h = hashlib.sha256()
                    while block := r.read(4 * 1024**2):
                        h.update(block)
                        f.write(block)
                f.flush()
                os.fsync(f.fileno())
            partial = Path(f.name)
            sha = h.hexdigest()
        else:
            partial = target
            sha = digest(source)
        info = {"bytes": size, "sha256": sha}
        if expected is not None and expected[str(rel)] != info:
            raise ValueError(f"Source mismatch for {rel}")
        if partial.stat().st_size != size or digest(partial) != sha:
            raise ValueError(f"Conflicting file {target}")
        if partial != target:
            partial.replace(target)
        return str(rel), info

    with ThreadPoolExecutor(max_workers=4) as pool:
        return dict(pool.map(transfer, entries))


def mirror(root, dest, load):
    if (dest / "sealed.json").exists() or dest.is_relative_to(root) or root.is_relative_to(dest):
        raise ValueError("Use a fresh checkpoint outside the source tree")
    dest.mkdir(parents=True, exist_ok=True)
    copied = {}
    seen = set()
    start = time.monotonic()
    while True:
        paths = set()
        receipts = root / "receipts"
        for marker in sorted(receipts.glob("*-*-*.json")):
            if marker.name in seen:
                continue
            data = json.loads(marker.read_text())
            for uri in data["files"]:
                url = urlsplit(uri)
                if url.scheme != "file" or url.netloc:
                    raise ValueError(uri)
                file = Path(unquote(url.path)).resolve()
                paths.add(Path("warehouse") / file.relative_to(root / "warehouse"))
            seen.add(marker.name)
        if paths:
            if (
                shutil.disk_usage(dest).free
                < sum((root / p).stat().st_size for p in paths) + RESERVE
            ):
                raise RuntimeError("Insufficient space on checkpoint volume")
            copied.update(sync(root, dest, sorted(paths)))
            print(
                len(copied),
                sum(v["bytes"] for v in copied.values()),
                round(time.monotonic() - start, 2),
                flush=True,
            )
        if (load / "complete.json").is_file():
            break
        if (load / "v4-4.1.4-plain" / "exit.json").is_file():
            if json.loads((load / "v4-4.1.4-plain" / "exit.json").read_text())["code"]:
                raise RuntimeError("Load failed")
        time.sleep(5)
    files = set()
    for directory in ("warehouse", "receipts"):
        files.update(p.relative_to(root) for p in (root / directory).rglob("*") if p.is_file())
    files.update(map(Path, ["source.json", "ready.json", "q95-ready.json"]))
    copied.update(sync(root, dest, sorted(f for f in files if str(f) not in copied)))
    if set(copied) != set(map(str, files)):
        raise ValueError("Files changed during checkpoint")
    write_json(
        dest / "sealed.json", dict(root=str(root), files=copied, seconds=time.monotonic() - start)
    )
    print("sealed", len(files), sum(v["bytes"] for v in copied.values()), flush=True)


def restore(root, checkpoint):
    manifest = json.loads((checkpoint / "sealed.json").read_text())
    if str(root) != manifest["root"]:
        raise ValueError("Iceberg metadata requires the original absolute path")
    files = manifest["files"]
    if root.exists():
        raise FileExistsError(root)
    if not files or any(str(Path(rel)) != rel for rel in files):
        raise ValueError("Empty or ambiguous checkpoint")
    if shutil.disk_usage(root.parent).free < sum(v["bytes"] for v in files.values()) + RESERVE:
        raise RuntimeError("Insufficient free space")
    with tempfile.TemporaryDirectory(dir=root.parent, prefix=".restoring-") as tmp:
        staging = Path(tmp)
        sync(checkpoint, staging, map(Path, files), files)
        staging.rename(root)
    print("verified", len(files))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("checkpoint", type=Path)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--load", type=Path)
    mode.add_argument("--restore", action="store_true")
    args = p.parse_args()
    root = Path(os.environ["PILOT_HOME"]).resolve() / "sf1000"
    if args.restore:
        restore(root, args.checkpoint.resolve())
    else:
        mirror(root, args.checkpoint.resolve(), args.load)
