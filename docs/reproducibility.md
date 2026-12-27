# Reproducibility

## Software

| Component | Version and pin |
| --- | --- |
| Spark | 4.1.4 (`pyspark==4.1.4` from PyPI; Scala 2.13.17 as reported by the JVM) |
| JDK | Amazon Corretto 17.0.21.1.2, tarball `amazon-corretto-17.0.21.1.2-linux-x64.tar.gz`, sha256 `d8a350b5988f58e6186ddc1db584af170e9d56862816d4a578e9570d85307e2c` |
| Iceberg | `iceberg-spark-runtime-4.1_2.13-1.11.0.jar`, sha256 in `harness/pins.json`; Hadoop catalog on local disk |
| Comet 1.2.0 | `comet-spark-spark4.1_2.13-1.2.0.jar` from Maven Central, sha256 in `harness/pins.json` |
| Comet source (every other Comet build, except those of `results/pr-8069-threadripper.md` and `results/pr-8068-threadripper.md`, which list their own commits) | apache/datafusion-comet commit `d30f5a871f09cad54f686d06963552253493fccc` (GitHub tarball sha256 `b4c1d90924a5429c3921ed0c97b7cc66f9f5051571fce29f1450b728ee0e824b`), `native/Cargo.lock` sha256 `c784c0ec8e1e032c2d3bca8d22c483883a9c44b7122b02c313e38c20e14a38bd`, DataFusion 56.0.0 |
| Rust / protoc | rustc 1.100.1; protoc 4.29.3 (Maven `com.google.protobuf:protoc:4.29.3`, linux-x86_64) |
| Python packages | DuckDB 1.4.4 and `duckdb-extension-tpcds` 1.4.4, zstandard 0.25.0 |
| OS | Ubuntu 24.04.5 |
| Queries | KubedAI/spark-sql-perf revision `17f7b1b898a6d22c10798ad3c447687de35e31df`, `src/main/resources/tpcds_4_0/`, 103 queries; sha256 of each file in `harness/pins.json` (q95 also in `harness/phases.py`, `Q95`) |
| Data generator | tpcds-kit revision `12c98350ad3c90c05aef9138822b016d53e0fe7b` (tarball sha256 `f2c697935ea00af0bf12badc77f1ea095e1b70efbfa5fabf49ff7ed07bcbe8ce`), `dsdgen`, seed 100; `TPCDSTables.scala` sha256 `5584d9e4a98e400142e192a5facfe37b8871076bb77ec89cbf4a441addc7ebd1` (pinned in `harness/v4.py`). The `dsdgen` binary used had sha256 `4a2fef0f3cdedf438a24e1e54285a1e27fa2de35f9df51d4691276b2d21e452c` and `tpcds.idx` `19c11f3bc9745b342346ae3f5982f9fac33f8dcf0dd88f71db86f737489a2e5a`; a rebuilt binary can differ, so check the loaded tables against `results/sf1000_tables.tsv`. |

The Python version on the measurement host is not recorded in the run summaries.

## Comet builds

The result pages use the build names in the first column, except the two PR pages, which name their own builds.
The runners and `configs/arms.json` use the arm codes; `./bench.sh build NAME ...` writes the jar name.
Patches are in `patches/` (apply order in `patches/README.md`).

| Build | Arm code | Jar name | Native library source | Cargo profile |
| --- | --- | --- | --- | --- |
| Spark | `P` | none (plain Spark) | none | none |
| Comet 1.2.0 | `R` | `release120` | the release jar from Maven Central, unchanged | as shipped |
| Comet main | `S` | `stock` | `d30f5a871` | `bench` |
| Comet main + release profile | `L` | `stock-release` | `d30f5a871` | `release` |
| join filters | `F` | `filters` | `d30f5a871` + `join-filters.patch` | `bench` |
| join filters + release profile | `FL` | `filters-release` | as join filters | `release` |
| chunks v1 (chunk 0, 8 MiB, 64 MiB) | `M0`, `M8`, `M64` | `chunks-v1` | join filters + `chunked-reservation-v1.patch` | `bench` |
| chunks (8 MiB) | `N8` | `chunks` | join filters + `chunked-reservation.patch` | `bench` |
| chunks + release profile | `NL` | `chunks-release` | as chunks | `release` |
| chunks + pool logging (chunk 0, 8 MiB) | `N0log`, `N8log` | `chunks-logging` | as chunks; Java side + `pool-logging.patch` | `bench` |
| join filters, Comet's on-heap mode | `U` | `filters` | as join filters | `bench` |
| join filters with extra settings (not in the published results) | `C`, `I` | `filters` | as join filters | `bench` |
| chunks v1 under async-profiler (chunk 0, 8 MiB) | `D0`, `D8` | `chunks-v1` | as chunks v1 | `bench` |

The chunk size comes from `COMET_MEMORY_CHUNK_BYTES`; unset means chunk 0, where every reservation goes to Spark
as in unpatched Comet.

Java side of the jars (not re-checked when this repository was assembled):

- `stock` and the builds made from it: Java classes from a Maven build of unmodified `d30f5a871`
  The Maven command that built these base jars is not in the records. Other Maven builds in the campaign used
  `./mvnw -B -ntp install -Prelease,spark-4.1 -DskipTests -Dmaven.gitcommitid.skip=true`.
- `filters` and the `chunks` builds: Java classes from a Maven build of `d30f5a871` that also carried a Scala rule
  behind `spark.comet.exec.join.rangeFilter.enabled`. Every run set that setting to false. The rule is not
  published.
- `chunks-logging`: the `chunks` jar with the `CometTaskMemoryManager` classes recompiled from
  `pool-logging.patch` (`javac --release 17`).

Where the native libraries were built: on the measurement host with `RUSTFLAGS=-Ctarget-cpu=native`, except
`stock-release` for the Xeon host, which was built on a second host with `-Ctarget-cpu=icelake-server` and
`--target x86_64-unknown-linux-gnu`.

Profiles (`build/build_native.sh`):

- `bench`: `CARGO_PROFILE_RELEASE_LTO=off`, `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16`, `CARGO_PROFILE_RELEASE_DEBUG=false`.
- `release`: `[profile.release]` of `native/Cargo.toml` at `d30f5a871`: `lto = "thin"`, `codegen-units = 1`,
  `debug = true`, `strip = "debuginfo"`, `overflow-checks = false`.

Each build replaces only
`org/apache/comet/linux/amd64/libcomet.so` in its base jar (`build/swap_native.py` asserts that every other entry is
unchanged), so two arms built on one base jar differ only in the native library.

## Spark settings

Every JVM (`runners/run_suite.py`, `runners/run_arms.py`):

| Setting | Value |
| --- | --- |
| master | `local[N]`, N = slots |
| `spark.driver.memory` | 1.5 × N GiB (48g at 32 slots, 96g at 64, 192g at 128) |
| `spark.memory.offHeap.enabled` / `size` | true / N GiB, or the value of `run_arms.py --offheap` |
| `spark.sql.shuffle.partitions` | 1024 |
| `spark.sql.adaptive.enabled`, `.skewJoin.enabled`, `.coalescePartitions.enabled` | true |
| `spark.sql.autoBroadcastJoinThreshold` | 10485760 |
| `spark.sql.files.maxPartitionBytes` | 134217728 |
| `spark.sql.session.timeZone` / `spark.sql.ansi.enabled` | UTC / false |
| `spark.dynamicAllocation.enabled` | false |
| `spark.sql.iceberg.data-planning-mode`, `delete-planning-mode` | local |

Comet arms add (`harness/pilot.py`, `settings`): the Comet session extension and plugin, `CometShuffleManager`,
`spark.comet.exec.enabled=true`, `spark.comet.shuffle.enabled=true`, `spark.comet.explain.fallback.enabled=true`; and
(runners) `spark.comet.exec.sortMergeJoinWithJoinFilter.enabled=true`, `spark.comet.exec.join.dynamicFilter.enabled=true`,
`spark.comet.exec.join.rangeFilter.enabled=false`. Arm-specific settings are in `configs/arms.json`.

Tables: Iceberg format version 2, unpartitioned, Parquet with zstd, 128 MiB target file size (`harness/v4.py`).

## Hardware

The Xeon host (the 103-query runs and most interleaved runs, 2026-12-23 and 2026-12-24):

- Google Cloud `n2-standard-128`: Intel Xeon (Ice Lake) at 2.60 GHz, 2 sockets × 32 cores × 2 SMT threads
  (128 vCPUs), 2 NUMA nodes, L3 108 MiB, 503 GiB memory. CPU n and n+64 are SMT siblings.
- Data and Spark scratch on a RAID0 of 16 local NVMe SSDs (375 GB each; 5.9 TB, ext4).
- 64 slots = CPUs 0–63 (one thread on each of the 64 physical cores, both sockets); 128 slots = CPUs 0–127.

The Threadripper host (the first SF1000 load, earlier SF1000 runs, the runs from 2026-12-24 20:18 UTC to
2026-12-25 01:02 UTC, and the runs of `results/pr-8069-threadripper.md` and `results/pr-8068-threadripper.md`,
2026-12-25 12:33 to 20:25 UTC):

- AMD Ryzen Threadripper PRO 9975WX, 32 cores / 64 threads, 251 GiB memory.
- 32 slots = one thread on each physical core; 64 slots adds the SMT siblings.
- The SF1000 tables generated on this host and on the Xeon host have identical row counts, schemas and row-hash
  sums (`results/sf1000_tables.tsv`).

## Harness history

The harness started as a single-host pilot (`docs/harness-notes.md`) and was changed in small, asserted text edits
for each step of the campaign. The changes that reached `harness/`:

1. `worker.py`: `job["override"]` replaces a query's text (used by `run_tie.py`).
2. `pilot.py`: `affinity` accepts hosts with 32 or 64 physical cores.
3. `v4.py`: SF3000 child counts; batch width `V4_WIDTH` and load slots `V4_SLOTS` from the environment.
4. `worker.py`: with `job["isolate"]` (`run_suite.py`, `run_tie.py`) each query runs under try/except, an error or a
   `query_timeout` is recorded and the next query runs, a lost JVM connection still ends the JVM, and storage
   `extra8` loads the 8 extra tables (`extra8.py`).
5. `worker.py`: Comet JVMs pre-grow the scalar-subquery plan map (`docs/method.md`).
6. `pins.json`: the sha256 of all 103 queries at the pinned revision.
7. `phases.py`, `phase_report.py`: the pilot's `patch` phase compares eight builds (not used by the runners).

Changes made for publication (behaviour unchanged unless stated):

- Two copies of the harness were merged into one. They differed only in `worker.py` (item 4 present in one) and in
  the order and coverage of `pins.json`. In the merged `worker.py` the subquery map is pre-grown when the job sets
  `pregrow` (as `run_arms.py` does) or `isolate` (as `run_suite.py` does), which is what each runner got before.
  `pins.json` is the 103-query file, whose q95 hash equals `phases.Q95`.
- Runners: the hard-coded state directory became `$BENCH_DIR`; the harness, job template and arm file are found
  relative to the repository; build records are read from `$BENCH_EVIDENCE` (default `$BENCH_DIR/evidence`); the
  `library_on_data` check compares against `$BENCH_LIB_PREFIX` (default `$BENCH_DIR/`) instead of a fixed mount
  point; the host label recorded in each job comes from `$BENCH_HOST_LABEL`; the runner's own hash is recorded as
  `runner` in the setup event.
- `run_arms.py`: the arm table, jar list, on-heap arms, per-arm settings and the set of builds with memory counters
  moved from code into `configs/arms.json` (same values); `--arms-file` selects another file, whose hash is recorded.
- `configs/job_template.json` keeps only the template fields that reach the worker unchanged (`phase`, `pins`,
  `storage`, `spark`); the runners overwrite every other field.
- The Cargo profile overrides moved from the shared environment file into `build/build_native.sh` (`bench` profile).
- Jar names: the campaign's working names were replaced by `filters`, `filters-release`, `stock-release`,
  `chunks-v1`, `chunks`, `chunks-release` and `chunks-logging` in the runners, `configs/arms.json` and
  `analysis/stability.py`. Some arm codes, run labels and options of the Threadripper runs were also renamed to the
  ones above. The status files and run scripts of the published runs carry the old names.
- `run_suite.py` and `run_tie.py` load only the builds whose `build_<name>.rc` exists and holds 0, and refuse to start
  when a selected arm's jar is missing. Before, they required the `stock` and `filters` records whatever arms were
  selected, and `run_suite.py` required `build_chunks-v1.rc` to exist.
- `run_arms.py` gained the edits made for the Threadripper runs: 32 slots, `--offheap` (off-heap GiB per JVM, recorded
  in the setup event), and async-profiler required only when a profiled arm is in the plan. `configs/arms.json` gained
  the arms of those runs that it lacked (join filters + release profile, and chunks + pool logging at chunk 0 and at
  8 MiB). Their Comet main + release profile arm is the existing one.
- `run_arms.py` no longer stops with an error when a build's `.sha256` record exists without its `build_<name>.rc`;
  it treats that build as not built.
- `analysis/stability.py` skips run labels that are missing. It and `analysis/order.py` take the slot count of a run
  from its setup event instead of its label.
- `analysis/`: the 103-query runs are found by the labels `suite64` and `suite128` (chunks v1: `suite-chunks64`,
  `suite-chunks128`); the published runs used other labels. Printed rule text no longer names the campaign's plan.
- `harness/test_phases.py`: the expected number of builds in the pilot's `patch` phase is 8, matching `phases.py`
  (the test had not been updated when the phase grew).
