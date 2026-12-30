# comet-bench

A harness for measuring [Apache DataFusion Comet](https://github.com/apache/datafusion-comet) against plain
Apache Spark on TPC-DS-derived queries at scale factor 1000, on Iceberg tables, in Spark local mode on one large
Linux host. Every query result from Comet is compared cell by cell with Spark's result for the same query, so a
timing is only reported next to a correctness verdict.

It was built to answer three questions about Comet on one large host: how its time compares with Spark's on all 103
queries, how its time changes when the task slots grow from the physical cores to all hardware threads, and how much
Q72 gains when join filters run before the sorts.

The repository holds the harness, the run configurations, the pinned query hashes, the correctness checker, the
analysis scripts, the Comet patches that were measured (`patches/`), small repros of problems found on the way
(`repro/`) and facts-only summaries of the runs (`results/`). It holds no data, no jars, no query text and no raw
outputs of the benchmark runs (the repros keep their own small outputs). These results are not TPC-DS benchmark results; see [NOTICE](NOTICE).

## Contents

| Path | What it is |
| --- | --- |
| `harness/` | Code that runs inside each Spark JVM (`worker.py`) and the launcher around it (`pilot.py`), data loading (`v4.py`, `extra8.py`, `warehouse.py`), input pinning (`prepare.py`, `pins.json`), plan checks (`report.py`, `phase_report.py`), Spark event-log metrics (`stages.py`), and the original pilot phases (`phases.py`, `workloads.py`, `maintenance.py`). Offline tests: `test_*.py`. |
| `runners/` | `run_suite.py`: all 103 queries, one JVM per arm. `run_arms.py`: selected queries, arms in an explicit interleaved order (ABBA). `run_tie.py`: re-run queries whose `ORDER BY ... LIMIT` has ties, with a total order. `load_extra.py`: the 8 tables the 16-table load lacks. |
| `configs/` | `arms.json` (arm definitions for `run_arms.py`), `job_template.json` (fields every job inherits), `env.example.sh`. |
| `build/` | `build_native.sh` builds `libcomet.so` with a chosen Cargo profile and swaps it into a Comet jar (`swap_native.py`). |
| `analysis/` | Summaries and comparisons of run status files, timing-noise analysis. |
| `results/` | Facts-only summaries of the runs, one page per topic (`results/README.md` lists them), and the SF1000 table signatures. |
| `patches/` | The Comet patches behind the patched builds, with base commit and apply order. |
| `repro/` | `union-coalesce/`: a small PySpark query where AQE coalesces every branch of a Comet union as one group. `subquery-race/`: a harness for the unlocked read in `CometScalarSubquery.getSubquery`. `smj-full-join/`: the tables and query of a full sort-merge join with a condition. |
| `docs/` | `method.md` (measurement protocol), `reproducibility.md` (versions, pins, builds and arm codes, hardware), `harness-notes.md` (the original pilot notes for `pilot.py`, `phases.py`, `v4.py`, `warehouse.py`). |
| `tools/` | `scrub_check.py` (pre-publication scan), `setup_host.sh` (toolchain install on Ubuntu). |
| `bench.sh` | One entry point for the steps below. |

## Requirements

- Linux x86-64, cgroup v2, a host with 32 or 64 physical cores (`pilot.affinity` accepts only these), Python 3 with
  `venv` and pip (the published runs used the `python3` of Ubuntu 24.04.5; its exact version was not recorded), JDK 17,
  local disk for the warehouse and Spark scratch space (see `configs/env.example.sh`).
- Spark 4.1.4 (PySpark distribution), Iceberg 1.11.0, DuckDB 1.4.4 and the Comet 1.2.0 release jar are fetched and
  checked against `harness/pins.json` by `harness/prepare.py`. The TPC-DS v4 generator is built from source (below).
- To build Comet jars: the Comet source at the measured commit, Maven, Rust 1.100.1, protoc 4.29.3.
- `run_arms.py` needs `$JAVA_HOME/bin/asprof` (async-profiler) only when the plan contains a profiled arm.

## Quick start

```bash
cp configs/env.example.sh configs/env.sh   # edit the paths
source configs/env.sh
./bench.sh prepare      # jars and the 103 query files checked against harness/pins.json; PySpark, DuckDB by version
./bench.sh kit          # build the TPC-DS v4 generator (dsdgen) into $PILOT_HOME/kit
./bench.sh data 1000    # generate and load the 16 tables, then the 8 extra tables
./bench.sh build stock /src/comet /src/comet/spark/target/comet-spark-spark4.1_2.13-<version>.jar bench
./bench.sh build filters /src/comet-filters /src/comet-filters/spark/target/comet-spark-spark4.1_2.13-<version>.jar bench
./bench.sh build stock-release /src/comet /src/comet/spark/target/comet-spark-spark4.1_2.13-<version>.jar release
./bench.sh suite --sf 1000 --slots 64 --label suite64 --deadline 2030-01-01T00:00:00+00:00 --arms P,S,F,R
./bench.sh summary $BENCH_DIR/runs/suite64.status.jsonl
```

`bench.sh` only dispatches to the scripts listed above; run them directly for other options. Rehearse on SF1 first
(`./bench.sh data 1` and `--sf 1`). Every runner writes one JSON line per event to
`$BENCH_DIR/runs/<label>.status.jsonl` and checks the inputs, hashes and settings. A build is usable only when
`$BENCH_EVIDENCE/build_<name>.rc` holds 0. `run_suite.py` and `run_tie.py` refuse to start when a selected arm's build
is missing. `run_arms.py` records such a JVM as `skipped` and goes on, and it stops with an error when a jar's hash
no longer matches its build record. Builds, arm codes and jar names are listed in `docs/reproducibility.md`;
`/src/comet-filters` above is a Comet tree at `d30f5a871` with `patches/join-filters.patch` applied.
Compare the generated tables with `results/sf1000_tables.tsv` (row counts and row-hash sums in
`$PILOT_HOME/sf1000/ready.json`, `q95-ready.json`).

An interleaved comparison of Comet main built with the `bench` and the release profile on
three queries, with Spark's results from an earlier suite run as the reference:

```bash
./bench.sh arms --sf 1000 --slots 64 --label ab64 --deadline 2030-01-01T00:00:00+00:00 \
    --plan S,L,L,S --queries q72,q95,q50 --repeats 3 --ref $BENCH_DIR/runs/suite64/P-1
./bench.sh summary $BENCH_DIR/runs/ab64.status.jsonl
```

## Method

The unit of measurement is the JVM. Each arm (a build plus its settings) runs in a fresh `spark-submit` JVM in local
mode with `local[N]`, pinned to N CPUs (one hardware thread per physical core first, then the SMT siblings). Inside
a JVM each query runs warm-up passes and then timed passes; a timing is the wall time of `spark.sql(...)` through
`collect()` in the driver. Before each JVM the runner waits up to 10 minutes for the host to be at least 95% idle,
then starts the JVM either way and records the idle fraction, the load and the number of other users' processes.

- `run_suite.py` runs all 103 queries per arm, arms in consecutive blocks. It gives broad coverage but confounds
  arm with time. Use its per-query numbers only for differences larger than that query's own noise.
- `run_arms.py` runs arms in the order given, such as A, B, B, A, so each arm has at least two JVMs and arm order is
  balanced in time. Comparisons are made on per-JVM values (median of the timed passes).
- Comparisons across sessions are labeled as such. Where plain Spark ran in both sessions, how much it moved is
  reported, and per-query values are read against the session-to-session spread in `results/timing-noise.md`.
- Decision rules are written before the data exist; see `docs/method.md`.

Every JVM also checks that the effective Spark settings equal the intended ones, that the CPU mask is the intended
one, that the Comet plugin is or is not registered as intended, that the loaded `libcomet.so` came from the intended
jar and has the built sha256, and that every Iceberg table snapshot is unchanged before and after the queries.
A JVM that fails a check is not counted.

## How correctness is judged

Spark's own result is the reference: the timed pass of the plain Spark arm in the same or an earlier run on the same
snapshots.

- `run_suite.py` gives each result one verdict: `exact` (same schema and the same multiset of rows), `float_tolerance`
  (same rows after sorting, with float and double values within 1e-9 relative and all other cells equal), or `DIFF`.
  It also checks Spark's warm-up result against Spark's timed result, which shows when a query is not deterministic
  in Spark.
- `run_arms.py` requires three checks per result: the same rows in the same order (`report.same`: floats within
  1e-8 relative or 1e-10 absolute), the same multiset of rows, and a cell-by-cell numeric check (integers and
  decimals exactly equal, floats within 1e-9 relative, per-column totals equal).
- A query whose final `ORDER BY ... LIMIT` has ties can return different rows on correct engines. `run_tie.py`
  appends every output column to that `ORDER BY` and runs the query again on every arm.

## How to read results

`analysis/summary_suite.py` and `analysis/summary_arms.py` print, per run, the checks, the correctness counts and the
timings, and end with `COMPLETE` only when every JVM finished, every check passed and every result equals Spark's.
`analysis/compare_slots.py` and `analysis/compare_suite.py` compare runs; `analysis/stability.py`,
`analysis/perquery.py` and `analysis/order.py` measure timing noise (within a JVM, between JVMs of one session,
warm-up against timed, and across sessions). Read a per-query difference against that query's own noise, not against
a fixed threshold. `results/README.md` lists what was measured.

## Upstream issues and pull requests

| Topic | apache/datafusion-comet | In this repository |
| --- | --- | --- |
| Unlocked read in `CometScalarSubquery.getSubquery` | issue [#8066](https://github.com/apache/datafusion-comet/issues/8066), fix [#8067](https://github.com/apache/datafusion-comet/pull/8067) | `repro/subquery-race/` |
| Filters below a sort-merge join, before its sorts (Q72) | issue [#8070](https://github.com/apache/datafusion-comet/issues/8070), PR [#8068](https://github.com/apache/datafusion-comet/pull/8068) | `patches/join-filters.patch`, `results/q72-datafusion-joins.md`, `results/pr-8068-threadripper.md` |
| Asking Spark for memory in chunks | draft PR [#8069](https://github.com/apache/datafusion-comet/pull/8069), follows [#5383](https://github.com/apache/datafusion-comet/issues/5383) (closed as not planned) | `patches/chunked-reservation.patch`, `results/memory-manager-calls.md`, `results/pr-8069-threadripper.md` |
| Radix sort for several keys, with small batches combined first | asked for in [#8070](https://github.com/apache/datafusion-comet/issues/8070); [apache/arrow-rs#9683](https://github.com/apache/arrow-rs/pull/9683) and [apache/datafusion#26931](https://github.com/apache/datafusion/pull/26931) are others' pull requests | `patches/radix-sort.patch`, `results/radix-sort-epyc.md` |

The pull requests are based on Comet main at `6cbd07f8d` (2026-12-22), not `d30f5a871`, so their diffs differ from
the patches here. #8069 reads the chunk size from the Spark setting `spark.comet.exec.memoryPool.acquireChunkSize`
(bytes, default 0) instead of the `COMET_MEMORY_CHUNK_BYTES` environment variable, and it writes no `COMETMEM` line.
The results in this repository were measured with the patches in `patches/`, except `results/pr-8069-threadripper.md`
and `results/pr-8068-threadripper.md`, which measured the pull requests' own commits against `6cbd07f8d`.

## Limitations

- Three hosts, one at a time, in Spark local mode (`results/radix-sort-epyc.md` also has eight executors on one host); no network
  shuffle, no object storage.
- The 103-query numbers come from one JVM per arm with one timed pass. Per-query claims use interleaved runs with at
  least two JVMs per arm.
- Most Comet builds used a Cargo profile with LTO off and 16 codegen units (`bench`). Rebuilt with Comet's release
  profile (thin LTO, one codegen unit), times changed by −23% to +6% per query on the Xeon host, and Q72 took 14.6%
  less time for Comet main and 11.3% less for join filters on the Threadripper host (`results/build-profile-xeon.md`,
  `results/build-profile-threadripper.md`). So
  absolute Comet-against-Spark gaps measured with `bench` builds may differ from those of release builds.
- The runners were not run again from this repository layout after the changes listed in `docs/reproducibility.md`.
- The queries come from a public Spark port of the TPC-DS v4 queries at a pinned revision; the data come from the
  TPC-DS v4 generator with a fixed seed. Neither is audited, and the runs do not follow the TPC-DS run rules.

## License

Apache License 2.0; see [LICENSE](LICENSE). TPC-DS is a trademark of the Transaction Processing Performance Council;
see [NOTICE](NOTICE).
