#!/usr/bin/env bash
# Runs every arm of union_coalesce_repro.py twice and compares the results.
# Usage: run_all.sh ROOT   (ROOT holds venv/, jars/, data/ and union_coalesce_repro.py)
set -euo pipefail
ROOT=${1:?usage: run_all.sh ROOT}
cd "$ROOT"
export JAVA_HOME=${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}
PY="venv/bin/python -I union_coalesce_repro.py"
OUT=out/final
mkdir -p "$OUT"

{
  echo "date_utc: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "uname: $(uname -srm)"
  echo "cpu: $(lscpu | sed -n 's/^Model name: *//p')"
  echo "nproc: $(nproc)"
  "$JAVA_HOME/bin/java" -version 2>&1 | sed 's/^/java: /'
  echo "python: $(venv/bin/python --version 2>&1)"
  venv/bin/pip freeze | sed 's/^/pip: /'
  sha256sum union_coalesce_repro.py jars/*.jar
  for f in jars/*.jar.sha1; do echo "maven sha1 $(basename "$f" .sha1): $(cat "$f")"; done
  sha1sum jars/*.jar
  find data -name '*.parquet' | sort | xargs sha256sum | sha256sum | sed 's/^/data parquet files combined sha256: /'
} > "$OUT/env.txt" 2>&1

J120=jars/comet-spark-spark4.1_2.13-1.2.0.jar
J130=jars/comet-spark-spark4.1_2.13-1.3.0.jar
for rep in 1 2; do
  $PY run --data data --arm spark --out "$OUT/spark_r$rep.json" > "$OUT/spark_r$rep.log" 2>&1
  for v in 120 130; do
    jar_var=J$v
    $PY run --data data --arm comet --jar "${!jar_var}" \
      --out "$OUT/comet${v}_r$rep.json" > "$OUT/comet${v}_r$rep.log" 2>&1
    $PY run --data data --arm comet-nounion --jar "${!jar_var}" \
      --out "$OUT/comet${v}nounion_r$rep.json" > "$OUT/comet${v}nounion_r$rep.log" 2>&1
  done
done
$PY cmp "$OUT"/*_r[12].json > "$OUT/cmp.txt" 2>&1 || true

# Diagnostic runs: log each plan change made by Spark's CoalesceShufflePartitions or by
# Comet's CometCoalesceShufflePartitions.
$PY run --data data --arm spark --log-coalesce-rules --out "$OUT/diag_spark.json" > "$OUT/diag_spark.log" 2>&1
for v in 120 130; do
  jar_var=J$v
  $PY run --data data --arm comet --jar "${!jar_var}" --log-coalesce-rules \
    --out "$OUT/diag_comet$v.json" > "$OUT/diag_comet$v.log" 2>&1
  $PY run --data data --arm comet-nounion --jar "${!jar_var}" --log-coalesce-rules \
    --out "$OUT/diag_comet${v}nounion.json" > "$OUT/diag_comet${v}nounion.log" 2>&1
  # Control: a union with a scan branch, which Comet's rule is known to coalesce, so its
  # plan change must show up in the log.
  $PY run --data data --arm comet --jar "${!jar_var}" --log-coalesce-rules --query scan_branch \
    --out "$OUT/diag_comet${v}_scanbranch.json" > "$OUT/diag_comet${v}_scanbranch.log" 2>&1
done
$PY run --data data --arm spark --log-coalesce-rules --query scan_branch \
  --out "$OUT/diag_spark_scanbranch.json" > "$OUT/diag_spark_scanbranch.log" 2>&1
for f in "$OUT"/diag_*.log; do
  echo "== $(basename "$f")"
  grep -o '=== Applying Rule [^ ]* ===' "$f" | sort | uniq -c || echo "   (no plan change logged)"
done > "$OUT/diag_rules.txt"
