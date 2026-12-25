#!/bin/bash
# One entry point for comet-bench. Each step only calls the scripts named below; run them directly for other options.
# Source configs/env.sh first.
#
#   ./bench.sh prepare                 fetch and hash-check the pinned jars and query files; install PySpark 4.1.4,
#                                      DuckDB 1.4.4 (helpers) and zstandard (analysis) under $PILOT_HOME
#   ./bench.sh kit                     build the TPC-DS v4 generator (dsdgen) and fetch TPCDSTables.scala
#   ./bench.sh data SF                 SF = 1 or 1000: harness/v4.py (16 tables), then runners/load_extra.py (8 tables)
#   ./bench.sh build NAME SRC BASE_JAR [bench|release]
#                                      build/build_native.sh: libcomet.so from SRC, swapped into BASE_JAR as NAME.jar
#   ./bench.sh suite ARGS...           runners/run_suite.py   (all 103 queries, one JVM per arm)
#   ./bench.sh arms ARGS...            runners/run_arms.py    (selected queries, interleaved arms)
#   ./bench.sh tie ARGS...             runners/run_tie.py     (queries with tied ORDER BY ... LIMIT, total order)
#   ./bench.sh summary STATUS.jsonl    analysis/summary_arms.py or analysis/summary_suite.py, chosen by the run type
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
: "${BENCH_DIR:?source configs/env.sh first}" "${PILOT_HOME:?source configs/env.sh first}"
stamp() { date -u +%Y%m%dT%H%M%SZ; }
cmd=${1:-}
[ -n "$cmd" ] || { sed -n '2,16p' "$0"; exit 2; }
shift
case $cmd in
  prepare)
    mkdir -p "$PILOT_HOME"
    cd "$HERE/harness"
    python3 -B - <<'PY'
import os
from pathlib import Path
import prepare as p
home = Path(os.environ["PILOT_HOME"])
p.verify(home, download=True)
p.install(home / "helpers", ["duckdb==1.4.4", "duckdb-extension-tpcds==1.4.4"])
p.install(home / "analysis", ["zstandard==0.25.0"])
p.install(home / "4.1.4", ["pyspark==4.1.4"])
print("prepared", home)
PY
    ;;
  kit)
    cd "$PILOT_HOME"
    curl -fLsS https://codeload.github.com/heyujiao99/tpcds-kit/tar.gz/12c98350ad3c90c05aef9138822b016d53e0fe7b -o kit.tar.gz
    echo 'f2c697935ea00af0bf12badc77f1ea095e1b70efbfa5fabf49ff7ed07bcbe8ce  kit.tar.gz' | sha256sum -c -
    mkdir kit
    tar xzf kit.tar.gz -C kit --strip-components=1
    make -C kit/tools -j4 OS=LINUX CFLAGS="-D_FILE_OFFSET_BITS=64 -D_LARGEFILE_SOURCE -DYYDEBUG -DLINUX -g -Wall -fcommon" dsdgen
    curl -fLsS https://raw.githubusercontent.com/KubedAI/spark-sql-perf/17f7b1b898a6d22c10798ad3c447687de35e31df/src/main/scala/com/databricks/spark/sql/perf/tpcds/TPCDSTables.scala -o TPCDSTables.scala
    echo '5584d9e4a98e400142e192a5facfe37b8871076bb77ec89cbf4a441addc7ebd1  TPCDSTables.scala' | sha256sum -c -
    chmod u+x kit/tools/dsdgen
    sha256sum kit/tools/dsdgen kit/tools/tpcds.idx
    ;;
  data)
    sf=${1:?SF (1 or 1000)}
    slots=${V4_SLOTS:-64}
    V4_WIDTH=${V4_WIDTH:-64} V4_SLOTS=$slots python3 -B "$HERE/harness/v4.py" --sf "$sf" --out "$BENCH_DIR/runs/load-v4-sf$sf-$(stamp)"
    if [ "$sf" = 1 ]; then ln -sfn "$PILOT_HOME/v4-sf1" "$PILOT_HOME/sf1"; fi  # v4.py writes SF1 to v4-sf1; runners read sf1
    python3 -B "$HERE/runners/load_extra.py" --sf "$sf" --slots "$slots" --out "$BENCH_DIR/runs/load-extra8-sf$sf-$(stamp)"
    ;;
  build) exec bash "$HERE/build/build_native.sh" "$@" ;;
  suite) exec python3 -B "$HERE/runners/run_suite.py" "$@" ;;
  arms) exec python3 -B "$HERE/runners/run_arms.py" "$@" ;;
  tie) exec python3 -B "$HERE/runners/run_tie.py" "$@" ;;
  summary)
    status=${1:?STATUS.jsonl}
    if head -1 "$status" | python3 -c 'import json, sys; sys.exit(0 if "plan" in json.loads(sys.stdin.readline()) else 1)'; then
      exec python3 -B "$HERE/analysis/summary_arms.py" "$@"
    else
      exec python3 -B "$HERE/analysis/summary_suite.py" "$@"
    fi
    ;;
  *) sed -n '2,16p' "$0"; exit 2 ;;
esac
