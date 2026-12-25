# Harness notes from the original single-host pilot

These are the notes written for the first version of this harness (a 32-core pilot host, SF1 to SF100 with DuckDB
data, then the TPC-DS v4 generator at SF1000). They document `pilot.py`, `phases.py`, `v4.py` and `warehouse.py`,
which are unchanged in `harness/` except for the changes listed in `docs/reproducibility.md`. The campaign summarized
in `results/` used `v4.py` for data and the runners in `runners/` for measurement; the pilot passes and phases below
were not part of it. Run commands from `harness/`.

---


Does Apache DataFusion Comet 1.2.0 slow down TPC-DS Q72 on Iceberg when
plain Spark reads the same snapshots on the same host? The pilot notes
describe a separate AWS plain Spark run with S3 Analytics Accelerator.
This project will measure the difference locally and check which join ran.

This runner compares selected queries on a single Linux host. It does
not produce an audited TPC-DS score. Keep run records and interpretations
in private storage outside the source tree.

## What to look for

| Query | Role | Check in the final adaptive plan or result |
| --- | --- | --- |
| Q72 | Primary | How does the join on item key apply `inv_quantity_on_hand < cs_quantity` between `inventory` and `catalog_sales`? |
| Q50 | Secondary | Identify the `store_sales`–`store_returns` join by ticket, item and customer. Track broadcast and sort-merge cases separately. |
| Q17 | Stack control | Compare plain Spark stacks first. Scala and the Iceberg runtime change too. Empty results only check correctness. |
| Q21, Q67 | Workload controls | Check short-query latency and sort/aggregation work separately. |

## Pilot protocol

Pair plain Spark with Comet 1.2.0 on Spark 3.5.10 (Scala 2.12) and again
on 4.1.4 (Scala 2.13). Use Java 17 and Iceberg 1.11.0. Generate data once
per scale with DuckDB 1.4.4. Validate counts, types and row hashes before
freezing the 12 Iceberg snapshots. SF100 corresponds to roughly 100 GB of
raw data for the full dataset. Measure actual source, staging, table and peak
disk use for this subset.

Start with 32 physical cores, one thread per core, Spark `local[32]`, 48 GiB
heap, 32 GiB off heap and 256 shuffle partitions. Enable AQE, skew handling
and coalescing. Use UTC, ANSI off and a 10 MiB broadcast threshold. Keep
data and spill on local storage and monitor the 200 GiB free-space reserve.

| Pass | Queries and configurations | Warm-ups + timed per query, configuration and order | Executions |
| --- | --- | --- | ---: |
| SF1 | All five on four Iceberg configurations and three plain Spark Parquet controls | 0 + 1 | 35 |
| SF10 | Q72, Q50, Q17 on Iceberg | 1 + 1 | 24 |
| SF100 controls | Q17, Q21, Q67 on Iceberg | 1 + 3 | 48 |
| SF100 screen | Q72 then Q50 on Iceberg, two configuration orders | 1 + 3 | 64 |

The Parquet controls read the same data files on Spark 3.5.10, 4.1.4 and
4.3.0. Keep their timings separate from the Iceberg comparisons.

Start a fresh JVM for each configuration in each pass. In the second screen
pass reverse only the four configurations. Keep Q72 before Q50. Time
`spark.sql` through `collect` and exclude warm-ups. Reject mismatched rows,
schemas, SQL revisions, snapshots or common settings. Preserve failures,
final plans and event logs for stage CPU, shuffle and spill analysis.

For each query and Spark version, divide the Comet median by the plain Spark
median within each pass. Report the spread and both ratios. **Investigate
if both exceed 1.10.** Repeated queries in one JVM share process state.
This screen alone cannot establish statistical significance or explain a
slowdown. Check fallback and the target join before attributing a cause.

## Run the pilot

Use a quiet Linux x86-64 host with the pilot topology, cgroup v2, Python
3.12 with pip and JDK 17. Check CPU placement, quota, RAM and local free
space before starting. Use fresh absolute paths without spaces. Put
`PILOT_HOME` on a local volume. The output directory `OUT` can be on a
persistent network volume. The runner copies the results after each JVM
exits. Both paths must be outside this checkout.

```bash
set -e
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PILOT_HOME=/mnt/local/comet-pilot
export OUT=/mnt/reports/comet-pilot/run01
mkdir -p "$PILOT_HOME" "$OUT"
df -hT "$PILOT_HOME" "$OUT"
lscpu -e=CPU,CORE,NODE,ONLINE
cat /sys/fs/cgroup/{cpu.max,memory.max,cpuset.cpus.effective}
python3 prepare.py
python3 pilot.py load --sf 1 --out "$OUT/load1"
python3 pilot.py smoke --out "$OUT/smoke"
python3 report.py "$OUT/smoke" > "$OUT/sf1.csv"
```

Setup fetches versioned PySpark distributions, DuckDB and its TPC-DS
extension from PyPI. It verifies the four Maven JARs and five SQL files
against [pins.json](../harness/pins.json). Each JVM reads the same SQL revision.
Keep inputs and code unchanged throughout a campaign. The Parquet path
uses the file list from the fresh, unpartitioned Iceberg load. Never
compact, delete or rewrite data under the pilot warehouse.

Verify the SF1 results and target joins before moving on. SF10 estimates
load time and storage needs. Include headroom for Spark scratch files
and monitor free space during generation. The reserve check runs between
steps and cannot prevent one job from filling the disk.

```bash
set -e
python3 pilot.py load --sf 10 --out "$OUT/load10"
python3 pilot.py check --out "$OUT/check"
python3 report.py "$OUT/check" > "$OUT/sf10.csv"
```

At SF100 the two screen passes must share a host, snapshots, settings,
SQL, code and CPU mask. Both default to 32 slots. An optional
`--slots 64` uses both hardware threads per core on the pilot. Keep each
slot count in a separate comparison. To rehearse the paired screen at
SF10, pass `--sf 10` to both `forward` and `reverse` with fresh output names.

```bash
set -e
python3 pilot.py load --sf 100 --out "$OUT/load100"
python3 pilot.py controls --out "$OUT/controls"
python3 report.py "$OUT/controls" > "$OUT/controls.csv"
python3 pilot.py forward --out "$OUT/forward"
python3 pilot.py reverse --out "$OUT/reverse"
python3 report.py "$OUT/forward" "$OUT/reverse" > "$OUT/paired.csv"
```

The reporter validates the full execution order, including warm-ups,
against the pass definition. It compares ordered rows and column names
and types across configurations. Floating-point comparisons use relative
tolerance 1e-8 and absolute tolerance 1e-10. Review ties if row order differs.
An empty result, unknown target join, missing Comet operators or a change
in the final join or native scan within a cell excludes that pair from
the timing screen. A cross-pass change is flagged separately. Inspect the
saved plans before drawing conclusions about a specific operator.

For stage metrics, install `zstandard==0.25.0` in the analysis environment
and run `python3 stages.py "$OUT/forward" > "$OUT/forward-stages.csv"`.
Repeat for other query passes. Group labels end in the iteration number.
Negative numbers mark warm-ups. Count task attempts including failures.
Blank groups are unattributed. Spark's executor CPU metric may omit work
on native worker threads. Keep it separate from total host CPU time.

Use a unique output basename for every attempt. After an interrupted
table import, repeat `load` with a new output basename to check completed
snapshots and resume. If DuckDB generation stopped mid-write, preserve
that directory and start with a new home. Keep private run folders intact.
Logs and plans can include local paths and environment details.

Run the offline tests with `python3 -m unittest -v`.

## After the pilot

1. Repeat SF100 on hosts A and B at 32 slots. At 1 TB, use the AWS image's
   v4 generator and Spark Standalone with 16 executors of 8 cores each.
   Compare engines within each scale. Test restartable sharded loading first.
2. Isolate DataFusion #27278 with matched stock and patched Comet builds on
   Spark 4.1.4. Require equal results and matching filtered native joins.
   Target at least 10% less time for Q72 and at most 5% more for Q95 in
   both orders. Use the disabled join only as a diagnostic.
3. On B, measure 64 to 128 physical cores, then 256 threads with SMT.
   Verify CPU affinity and NUMA placement while holding executor count fixed.
4. Compare flat and nested Iceberg writes on the same ten million source rows.
   Isolate the native writer, time through commit and verify readback.
5. Track two tables for 30 fragmentation cycles. Compact one every fifth
   cycle. Estimate reads to pay back compaction from the time saved per read
   after subtracting the control's improvement. Report no observed payback
   if the net saving is nonpositive.

After these phases, test a separate Spark 4.3.0 Comet build against plain
4.3.0 on Parquet first. Add Iceberg only after validating a matching runtime,
snapshot reads, scans and results.

## Rehearse phases 1–5 on the pilot

Use the same environment and load SF10 and SF100 first. Install
`zstandard` in the Python environment running the reports. Choose a new
output directory for each command. Preserve the code and dependency pins
used for both orders. Run one measurement at a time.

### 1 and 3. Standalone scans and CPU placement

The scaled rehearsal uses four executors with 8 GiB heap and 8 GiB off heap
each, a 16 GiB driver and 1,024 shuffle partitions. On this single NUMA node
the masks use 16 cores, then all 32 cores, then both threads on all 32.
Each JVM inherits the selected mask. Each executor has 4, 8 or 16 task
slots respectively. Keep one CPU per task. Run on an isolated host that
permits Spark Standalone and has free local ports.

```bash
python3 phases.py shard --sf 10 --out "$OUT/restart"
for slots in 32 16 64
do
    base="$OUT/scan-$slots"
    python3 phases.py scan --slots "$slots" --out "$base-f"
    python3 phases.py scan --slots "$slots" --reverse --out "$base-r"
    python3 phase_report.py "$base-f" "$base-r" --out "$base-report"
done
```

The restart exercise stages a single shard at a time. It exits after the
first sales commit, resumes in a new application and verifies that snapshot
before processing returns. The full tables must match the SF10 reference.
This exercises a planned restart at one boundary. Production recovery from
a crash at an arbitrary instruction remains untested.

Each order measures Q72 and Q50 once for warm-up and five times for timing.
The 32-slot pass covers both Spark versions. The other passes use 4.1.4.
Compare times only after checking final join types and the same snapshot IDs
across all three masks. Divide the 16-slot median by the 32-slot median for
core scaling and the 32-slot median by the 64-slot median for SMT.

### 2. Filtered sort-merge join

Supply matched `stock` and `patched` builds under `$PILOT_HOME/build`.
Each needs a `.jar` and the corresponding uncompressed native `.so` with
the same basename. Build both from the same Comet 1.2.0 source, compiler,
flags and DataFusion 55.2.0 lockfile. Keep the port of #27278, source hashes
and logs with private run evidence. This runner does not supply the patch.
The report checks the loaded Linux library against each supplied binary.

```bash
for scale in 10 100
do
    base="$OUT/patch-$scale"
    python3 phases.py extra --sf "$scale" --out "$base-load"
    python3 phases.py patch --sf "$scale" --out "$base-f"
    python3 phases.py patch --sf "$scale" --reverse --out "$base-r"
    python3 phase_report.py "$base-f" "$base-r" --out "$base-report"
done
```

Compare patched to stock separately for each order, scale and query.
Check the item/quantity predicate for Q72 and the order/warehouse self-join
for Q95 in both native plans. A fallback or join change limits interpretation.
Use the stock build with filtered SMJ disabled only to diagnose fallback.

### 4 and 5. Inserts and maintenance

```bash
python3 phases.py etl --out "$OUT/etl"
python3 phase_report.py "$OUT/etl" --out "$OUT/etl-report"
python3 phases.py maintenance --out "$OUT/drift"
python3 phase_report.py "$OUT/drift" --out "$OUT/drift-report"
```

ETL freezes flat and nested inputs derived from the same 10 million SF100
store sales rows. Each timed insert filters rows, repartitions by ticket
and commits into a fresh unsorted, unpartitioned table. Verify values as
multisets with sorted map entries. Check the actual writer in each plan.
Only compare writer costs for matched split plans under IcebergCommit.

The maintenance exercise uses deterministic synthetic rows. Two independent
Spark applications share a warehouse and take turns reading a named snapshot.
The plain application also rewrites partitions and compacts one table every
five cycles. Reads measure planning through the initial physical plan and
total time through collect. Both timers start at SQL submission. Planning
may include work deferred to Spark's adaptive execution in the total timer.
Keep the first trial as warm-up and use medians of the next three.
Report actual file sizes, retained snapshots and the disk trace alongside
the per-engine payback estimates. Repeated trials share a JVM and OS caches.

## SF1000 on the 32-core pilot

This extension covers the 16 tables for Q72, Q50 and Q95 at scale factor
1000. The scale describes the full raw dataset. The selected tables and
the compressed warehouse have different sizes. Keep results separate from
DuckDB-generated data.

Use the Linux environment above. Build the pinned v4 generator used by
the [AWS benchmark image](https://github.com/awslabs/data-on-eks/blob/main/data-stacks/spark-on-eks/benchmarks/datafusion-comet-benchmarks/Dockerfile-comet)
in a fresh home. Review the upstream terms before downloading the kit.
Record the resulting executable and index hashes. Keep the same binaries
for recovery. The schema and fixed generator seed follow the pinned
spark-sql-perf revision. DuckDB 1.4.4 converts the pipe-delimited files to
Parquet. It does not generate these rows.

```bash
set -euo pipefail
export PILOT_LEASE=allocation-01  # use a new label on each allocation
(
  cd "$PILOT_HOME"
  curl -fLsS https://codeload.github.com/heyujiao99/tpcds-kit/tar.gz/12c98350ad3c90c05aef9138822b016d53e0fe7b -o kit.tar.gz
  echo 'f2c697935ea00af0bf12badc77f1ea095e1b70efbfa5fabf49ff7ed07bcbe8ce  kit.tar.gz' | sha256sum -c -
  mkdir kit
  tar xzf kit.tar.gz -C kit --strip-components=1
  make -C kit/tools -j4 OS=LINUX CFLAGS="-D_FILE_OFFSET_BITS=64 -D_LARGEFILE_SOURCE -DYYDEBUG -DLINUX -g -Wall -fcommon" dsdgen
  curl -fLsS https://raw.githubusercontent.com/KubedAI/spark-sql-perf/17f7b1b898a6d22c10798ad3c447687de35e31df/src/main/scala/com/databricks/spark/sql/perf/tpcds/TPCDSTables.scala -o TPCDSTables.scala
  sha256sum kit/tools/{dsdgen,tpcds.idx} TPCDSTables.scala
)
python3 -c 'import os, prepare, phases; prepare.PINS["sql"]["q95"]=phases.Q95; prepare.verify(prepare.Path(os.environ["PILOT_HOME"]),download=True)'
python3 v4.py --sf 10 --out "$OUT/pause" --pause
python3 v4.py --sf 10 --out "$OUT/resume"
```

Check the pause snapshot against the resumed sales receipt. At SF10 the
loader also parses raw data independently in Spark and checks typed row
counts, schemas and sums of row hashes. These signatures can detect many
errors but cannot prove equality. Small parent tables may emit only child
one. For a serial control use SF10 for catalog, store and inventory and
SF20 for web. Compare a serial output to the ordered concatenation of
four nonempty child outputs with the same seed.

Stage up to 32 children per batch on local disk. Size the volume from a
sample shard, allowing for the remaining warehouse, staging, shuffle and
200 GiB of reserve. The loader checks for at least 600 GiB free before a
new batch. Sales and returns commit separately. A restart uses the same
home and a fresh output label. It checks the staged raw and Parquet hashes
and reconciles each snapshot token before appending. Preserve failed
attempts. Never reuse an incomplete warehouse as a timing input.

```bash
python3 v4.py --sf 1000 --out "$OUT/load-v4"
python3 warehouse.py "$OUT/checkpoint" --load "$OUT/load-v4"
python3 phases.py audit --sf 1000 --out "$OUT/audit"
python3 phases.py screen --sf 1000 --out "$OUT/screen"
python3 phase_report.py "$OUT/screen" --out "$OUT/screen-report"
```

The checkpoint command may run alongside the loader. It copies immutable
data files as receipts appear and seals the metadata only after the load
completes. Before sealing, a restart requires the original local home.
Allow time for the final copy and verification before releasing the host.
Retain the seal hash separately. After a host change, restore
the environment and generator files at the original absolute paths.
Check the saved seal hash, then run
`python3 warehouse.py "$OUT/checkpoint" --restore` into a fresh home.
Run the audit again with a new allocation label and output directory.
It checks every child command, receipt, snapshot token, current file set,
schema and table signature before permitting queries.

The screen runs each query once on Spark 4.1.4 plain and release Comet.
Check output equality and final plans before continuing. Stop unrelated
I/O before timing. Keep both orders of each comparison under the same
audit, CPU placement, code and lease. The scan uses Standalone with four
8-core executors. The patch comparison uses the separate matched builds
described above with local[32]. Both use 1,024 shuffle partitions. Each
order starts a fresh JVM per configuration with one warm-up and five
measurements per query. Exclude incomplete orders and inspect REVIEW rows
before drawing any conclusion.

```bash
for phase in scan patch
do
    base="$OUT/$phase-1000"
    python3 phases.py "$phase" --sf 1000 --out "$base-f"
    python3 phases.py "$phase" --sf 1000 --reverse --out "$base-r"
    python3 phase_report.py "$base-f" "$base-r" --out "$base-report"
done
```
