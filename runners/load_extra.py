"""Load the eight TPC-DS tables that the v4 SF1000 load (16 tables) lacks, for one SF, in its own JVM
(harness/extra8.py, storage "extra8"). Needed before run_suite.py, which reads extra8-ready.json."""
import argparse, json, os, shutil, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent / "harness"
sys.path.insert(0, str(ROOT))
from pilot import COMMON, affinity, launch
from prepare import digest
import extra8

ap = argparse.ArgumentParser()
ap.add_argument("--sf", type=int, choices=[1, 1000], required=True)
ap.add_argument("--slots", type=int, default=64)
ap.add_argument("--out", type=Path, required=True)
args = ap.parse_args()
home = Path(os.environ["PILOT_HOME"]).resolve()
root = home / ("sf1000" if args.sf == 1000 else "sf1")
root = root.resolve()
assert (root / "ready.json").exists() and (root / "q95-ready.json").exists() and not (root / "extra8-ready.json").exists()
out = args.out.resolve()
out.mkdir(parents=True)
source = extra8.source_extra(home, args.sf)
job = dict(name=out.name, root=str(root), storage="extra8", spark="4.1.4", comet=False, sf=args.sf,
           slots=args.slots, cpus=affinity(args.slots), common=COMMON, extra_root=str(root.parent / f"{root.name}-extra8"),
           source_id=source["id"], argv=sys.argv,
           code={p.name: digest(p) for p in [*ROOT.glob("*.py"), ROOT / "pins.json"]})
(out / "matrix.json").write_text(json.dumps(job, indent=1))
launch(home, root, out, job)
shutil.copy2(root / "extra8-ready.json", out / "extra8-ready.json")
print((out / "extra8-4.1.4-plain" / "extra8-report.json").read_text())
