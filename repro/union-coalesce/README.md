# AQE coalesces every branch of a Comet union as one group

A small PySpark query shaped like TPC-DS q75: three left outer sort-merge joins under a `UNION ALL`, with a
`GROUP BY` above it. Every leaf of the union is a hash shuffle with 200 partitions. All arms use the same data and
settings, in local mode with 4 task slots. This page records facts only.

## What it shows

| Arm | Union operator | Reads per branch (partitions) | Coalesced layouts among the 6 reads | Union stage tasks | Branch shuffle bytes | Bytes per union task |
| --- | --- | --- | ---: | ---: | --- | ---: |
| Spark 4.1.4 | `UnionExec` | 67/67, 29/29, 7/7 | 3 | 103 | 65.9 MB, 26.9 MB, 7.0 MB | 0.97 MB |
| Comet 1.2.0 | `CometUnionExec` | 100/100, 100/100, 100/100 | 1 | 300 | 50.0 MB, 20.2 MB, 5.7 MB | 0.25 MB |
| Comet 1.3.0 | `CometUnionExec` | 100/100, 100/100, 100/100 | 1 | 300 | 50.0 MB, 20.1 MB, 5.6 MB | 0.25 MB |
| Comet 1.2.0, `spark.comet.exec.union.enabled=false` | `UnionExec` | 50/50, 20/20, 6/6 | 3 | 76 | same as Comet 1.2.0 | 1.00 MB |
| Comet 1.3.0, `spark.comet.exec.union.enabled=false` | `UnionExec` | 50/50, 20/20, 6/6 | 3 | 76 | same as Comet 1.3.0 | 1.00 MB |

- Reads per branch: `AQEShuffleReadExec.partitionSpecs.length` for the two shuffle reads under each sort-merge
  join, in union child order. Every read is a coalesced read. None is a skew-split or local read.
- Coalesced layouts: the number of distinct lists of `CoalescedPartitionSpec.startReducerIndex` among the six reads.
  With Comet's union, all six reads have the same list (0, 2, 4, …, 198).
- Union stage tasks: `numMappers` of the shuffle whose map side holds the union. It equals the task count of that
  stage from `SparkStatusTracker` and the sum of the branch read counts.
- Branch shuffle bytes: the sum of `MapOutputStatistics.bytesByPartitionId` over a branch's two shuffles. Comet's
  shuffle writes fewer bytes than Spark's for the same rows.
- In the `union.enabled=false` arms, only the union and the partial aggregate above it run in Spark (`UnionExec`,
  `HashAggregateExec`, and the `ShuffleExchangeExec` above the union). The joins, sorts, scans and the six shuffles
  under the union still run in Comet (`CometSortMergeJoinExec`, `CometSortExec`, `CometNativeScanExec`,
  `CometShuffleExchangeExec`). Their shuffle bytes equal those of the Comet arm.
- The final aggregate stage ran 1 task with Spark and in both `union.enabled=false` arms, 10 tasks with Comet 1.2.0,
  and 9 with Comet 1.3.0.

Each arm ran twice. All ten runs exited 0, none was excluded, and both runs of each arm gave the same counts. The
results are identical in all ten runs: 97 rows, `count = 6000000`, `sum = 299703426828`, sha256 of the sorted rows
`414c3c8c99e830cc24e994c6b62992982ffa81ba2c531d855300ea13be73f5c4` (`output/cmp.txt`).

### Which rule coalesced the reads

Diagnostic runs log every plan change made by Spark's `CoalesceShufflePartitions` or by Comet's
`CometCoalesceShufflePartitions` (`spark.sql.planChangeLog.level=WARN`, filtered to those two rules). Counts of
logged changes (`output/diag_rules.txt`):

| Run | `CoalesceShufflePartitions` (Spark) | `CometCoalesceShufflePartitions` |
| --- | ---: | ---: |
| q75 shape, Spark | 2 | – |
| q75 shape, Comet 1.2.0 | 2 | 0 |
| q75 shape, Comet 1.3.0 | 2 | 0 |
| q75 shape, Comet 1.2.0 and 1.3.0, union disabled | 2 | 0 |
| control (one union branch is a scan), Comet 1.2.0 | 1 | 1 |
| control (one union branch is a scan), Comet 1.3.0 | 1 | 1 |
| control (one union branch is a scan), Spark | 2 | – |

- In the Comet q75-shape runs, the first change logged by Spark's rule is to the union stage. The plan before it is
  `CometHashAggregate [Partial]` over `CometUnion`, and the plan after it has six `AQEShuffleRead coalesced` nodes.
  Comet's rule logs no change.
- The control query (`--query scan_branch`) is a union of the first join and a scan of `s3`. It is the case of
  apache/datafusion-comet#6454. There Comet's rule logs a change with both jars, so the logging does capture that
  rule when it changes a plan.
- Control results: Spark reads 67 partitions from the join branch, and the union stage has 71 tasks (67 + 4 scan
  splits). Comet reads 50, and the union stage has 54 tasks (50 + 4). The three control runs return the same rows
  (sha256 `2b39b09f71543e543bf5fdbdbf94ad2dae475a258f6529f144ea4a4c9ae9471f`).

## Related code

- Spark v4.1.4, `CoalesceShufflePartitions.scala`, lines 180–187: `childrenNeedCompatiblePartitioning` returns
  false only for `UnionExec`, `CartesianProductExec`, `BroadcastHashJoinExec` and `BroadcastNestedLoopJoinExec`,
  matched by class. Otherwise `collectCoalesceGroups` (lines 151–178) makes one group of all shuffle stages below
  the node when every leaf is an exchange stage (lines 166–176).
- Spark v4.1.4, `AdaptiveSparkPlanExec.scala`, lines 137–145: `CoalesceShufflePartitions` runs before the query
  stage optimizer rules that extensions inject.
- Comet `CometSparkSessionExtensions.scala` injects `CometCoalesceShufflePartitions` as a query stage optimizer
  rule (1.2.0 line 114, 1.3.0 line 108).
- Comet `CometCoalesceShufflePartitions.scala`, lines 61–63 (same text in 1.2.0 and 1.3.0): "When every leaf below
  such an operator is an exchange stage, Spark's rule already coalesces its shuffles, together rather than child by
  child, and this leaves them as they are." The rule came with apache/datafusion-comet#6459, whose description lists
  the same case under "Limits".
- The file is the same blob (`d840fb96`) at tag 1.3.0, at commit `d30f5a871` and at commit `6cbd07f8d` on `main`
  (2026-12-22). At tag 1.2.0 it is blob `731ff1ea`.

## Data and query

`union_coalesce_repro.py gen` writes the data with plain Spark. It is deterministic and uses no random numbers.
Branch *i* joins `s`*i* (`k = id`, `g = id % 97`, `v = (id * 7919) % 100003`) with `r`*i* (`k = 10 * id`,
`w = (id * 31) % 1009`, a tenth as many rows). Each table is 4 Parquet files.

| Branch | `s` rows | `r` rows |
| --- | ---: | ---: |
| 1 | 4,000,000 | 400,000 |
| 2 | 1,600,000 | 160,000 |
| 3 | 400,000 | 40,000 |

```sql
SELECT g, SUM(x) AS sx, COUNT(*) AS c FROM (
  SELECT s.g AS g, s.v - COALESCE(r.w, 0) AS x FROM s1 s LEFT JOIN r1 r ON s.k = r.k
  UNION ALL
  SELECT s.g, s.v - COALESCE(r.w, 0) FROM s2 s LEFT JOIN r2 r ON s.k = r.k
  UNION ALL
  SELECT s.g, s.v - COALESCE(r.w, 0) FROM s3 s LEFT JOIN r3 r ON s.k = r.k
) u
GROUP BY g
```

The union's columns are not the join keys. In every run the union stage's task count equals the sum of its
branches' partition counts, so the union concatenates its children's partitions, as in q75.

Settings in all arms: `spark.sql.adaptive.enabled=true`, `spark.sql.adaptive.coalescePartitions.enabled=true`,
`spark.sql.adaptive.coalescePartitions.parallelismFirst=false`,
`spark.sql.adaptive.advisoryPartitionSizeInBytes=1m`, `spark.sql.adaptive.coalescePartitions.minPartitionSize=1k`,
`spark.sql.shuffle.partitions=200`, `spark.sql.autoBroadcastJoinThreshold=-1`,
`spark.sql.adaptive.autoBroadcastJoinThreshold=-1`, `spark.sql.session.timeZone=UTC`, `spark.ui.enabled=false`.
Skew join handling is at its default (on).

The Comet arms add `spark.plugins=org.apache.spark.CometPlugin`,
`spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager`,
`spark.comet.shuffle.enabled=true`, `spark.memory.offHeap.enabled=true`, `spark.memory.offHeap.size=2g`,
`spark.comet.explainFallback.enabled=true`, the jar on `spark.driver.extraClassPath` and
`spark.executor.extraClassPath`, and `spark.comet.exec.union.enabled=true` or `false`. Each run reads the effective
values back from the session into its JSON (`conf_effective`).

## How to run

Linux with Java 21 and Python 3. `run_all.sh` uses `lscpu`, `nproc`, `sha256sum` and `sha1sum`.

```bash
mkdir -p union-repro/jars && cd union-repro
cp path/to/comet-bench/repro/union-coalesce/{union_coalesce_repro.py,run_all.sh,requirements.txt} .
python3 -m venv venv
venv/bin/pip install --require-hashes -r requirements.txt
B=https://repo1.maven.org/maven2/org/apache/datafusion/comet-spark-spark4.1_2.13
for v in 1.2.0 1.3.0; do
  curl -sSfo jars/comet-spark-spark4.1_2.13-$v.jar      $B/$v/comet-spark-spark4.1_2.13-$v.jar
  curl -sSfo jars/comet-spark-spark4.1_2.13-$v.jar.sha1 $B/$v/comet-spark-spark4.1_2.13-$v.jar.sha1
done
sha256sum jars/*.jar        # compare with the table below
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
venv/bin/python -I union_coalesce_repro.py gen --data data
bash run_all.sh .           # writes out/final/
```

One arm by hand:

```bash
venv/bin/python -I union_coalesce_repro.py run --data data --arm comet \
  --jar jars/comet-spark-spark4.1_2.13-1.3.0.jar --out out/comet.json
```

Each run prints a summary like this one (Comet 1.3.0, first run):

```text
CometUnionExec: reads per branch 100/100 | 100/100 | 100/100; union output partitions (sum of branch reads) = 300
  distinct coalesced layouts among the 6 reads: 1
union stage: shuffle stage 6 (CometShuffleExchangeExec), tasks (numMappers) = 300
tasks of stages that ran (skipped stages left out): [4, 4, 4, 4, 4, 4, 300, 9]
result: 97 rows, count=6000000, sum=299703426828, sha256=414c3c8c99e830cc24e994c6b62992982ffa81ba2c531d855300ea13be73f5c4
```

## Environment

- WSL2, Linux kernel 6.18 (x86_64), 12th Gen Intel Core i5-12500, 12 logical CPUs. Spark ran in `local[4]`.
- OpenJDK 21, Ubuntu build (the exact version is `java_version` in each run's JSON). Python 3.12.3.
- pyspark 4.1.4 and py4j from PyPI, pinned with hashes in `requirements.txt` and installed with
  `--require-hashes`. Spark reported version 4.1.4.
- Comet release jars from Maven Central, `org.apache.datafusion:comet-spark-spark4.1_2.13`. No Comet build was made.

| Version | Revision reported by the jar | sha1 (equals Maven Central's `.sha1`) | sha256 |
| --- | --- | --- | --- |
| 1.2.0 | `ab46419fcc99bcd34aa4d89f7b545d5d51694a88` | `0353906ed7ac1b65ea00c5669045cf3c55dbd364` | `5055c43dca9e8cce83c33b1ff25646d1436c94698ca48beb3475bf60843b8d37` |
| 1.3.0 | `3a9ee45bf80ddd51521ea2e92df779a8a04d5910` | `abb74b53792469658aca09b7c85f179a9979d68a` | `31b7dc8e3ecb941109ab2d2bbe7748cd8a86beca1c8d99688fbac4320c659e01` |

- Combined sha256 of the generated Parquet files (as `run_all.sh` computes it):
  `868fac2d8cde21326d5dea17c68c0676218cd4c152e0837af74cf49f57472d43`.
- The runs used a copy of the script with sha256 `91a0eb078e5745bfa85a61dfa870bfa4d866661ed49a03c1bca3f366df9f86aa`.
  It differs from `union_coalesce_repro.py` here only in the script's file name, in three usage lines of the
  docstring. `run_all.sh` differs from the one used only in that file name.

## Files in `output/`

- `<arm>_r<1|2>.json`: the ten counted runs. Per read: partition count, spec start indices and shuffle bytes; stage
  task counts, effective settings, versions and the result checksum. Arm names: `spark`, `comet120`, `comet130`,
  `comet120nounion`, `comet130nounion`.
- `diag_<arm>_scanbranch.json`: the three control runs.
- `cmp.txt`: the result checksums of the ten counted runs.
- `diag_rules.txt`: counts of logged plan changes per diagnostic run.

These files are unchanged from the test machine. `run_all.sh` also writes other files, which are not included:

- per run, a `.log` (the printed summary and the Spark and Comet log lines) and a `.plan.txt` (the final AQE plan).
  They hold local paths, and the logs hold the host name.
- per run, a `.rows.json` with the result rows. Their sha256 is in each run's JSON.
- the JSON of the five q75-shape diagnostic runs. Their read counts, union stage tasks and result checksum equal
  those of the counted runs of the same arm.
- `env.txt`. Its contents are given under Environment above.

Run `run_all.sh` to produce them.

## Notes

This repro measures partition counts, task counts and results. It does not measure run time. Comet `main` was not
built; only the file `CometCoalesceShufflePartitions.scala` was compared with `main`.
