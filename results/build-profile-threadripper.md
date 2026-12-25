# Q72 with Comet's release profile (Threadripper host)

Facts only. These runs used the Threadripper host (`docs/reproducibility.md`, Hardware), not the Xeon host of the
103-query runs. Times are seconds of wall time, `spark.sql`
through `collect()`; percentages are ratio − 1. These are not TPC-DS benchmark results (see `../NOTICE`).

## Setup

- Host: the Threadripper host, an AMD Ryzen Threadripper PRO 9975WX with 32 cores / 64 threads (CPU n and n + 32
  are SMT siblings) and 251 GiB of memory. Data on local disk.
- Spark 4.1.4 local mode, Corretto 17.0.21.1.2, Iceberg 1.11.0.
- Data: SF1000, an Iceberg snapshot of 16 of the 24 TPC-DS tables, the same snapshot as the earlier SF1000 runs on
  this host (`docs/reproducibility.md`, Hardware).
- 32 slots: `local[32]` on CPUs 0–31, one hardware thread per physical core. Off-heap 32 GiB, driver 48 GiB. The
  other Spark and Comet settings are those in `docs/reproducibility.md`.
- Runner: an earlier form of `runners/run_arms.py`, edited for this host (32 slots, an off-heap option, the builds
  below). Query q72 only. Each JVM ran 1 warm-up pass and 3 timed passes. A JVM's value is the median of its 3 timed
  passes. A build's value is the mean of its JVMs' values.
- Every JVM started after the host passed the idle gate of `docs/method.md` (at least 95% idle), with no processes
  of other users.

## Builds

All native libraries were built on this host with rustc 1.100.1 and `RUSTFLAGS=-Ctarget-cpu=native`. Each Comet
build replaces only `libcomet.so` in its base jar; the build script asserted that every other jar entry was
unchanged. Comet main builds use the stock `d30f5a871` jar as base; join filters builds use the join-filter patch's
jar.

| Build | Native source | Cargo profile |
| --- | --- | --- |
| Spark | Spark 4.1.4 without Comet | – |
| Comet main | Comet commit `d30f5a871` | `bench` |
| Comet main + release profile | Comet commit `d30f5a871` | `release` |
| join filters | Comet main + our native join-filter patch (not in upstream Comet) | `bench` |
| join filters + release profile | Comet main + our native join-filter patch | `release` |

- `bench`: `CARGO_PROFILE_RELEASE_LTO=off`, `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16`,
  `CARGO_PROFILE_RELEASE_DEBUG=false`. Cargo reported `release` profile `[optimized]`.
- `release`: Comet's own `[profile.release]` in `native/Cargo.toml` at `d30f5a871` (`debug = true`,
  `overflow-checks = false`, `lto = "thin"`, `codegen-units = 1`, `strip = "debuginfo"`), with no
  `CARGO_PROFILE_RELEASE_*` overrides. Cargo reported `release` profile `[optimized + debuginfo]`.

## Sessions

| Session | Date (UTC) | Time (UTC) | JVM order |
| --- | --- | --- | --- |
| A | 2026-12-24 | 20:18:04 to 20:41:56 | 0 Spark, 1 Comet main, 2 Comet main + release profile, 3–6 (see below), 7 Comet main + release profile, 8 Comet main |
| B | 2026-12-24 | 22:55:36 to 23:04:53 | 0 Spark, 1 join filters, 2 join filters + release profile, 3 join filters + release profile, 4 join filters |

JVMs 3–6 of session A ran one more build, in both profiles. It is not reported here. JVMs are numbered in run order
from 0.

Session B was added to the plan at 20:51:51 UTC on 2026-12-24. That was after session A had ended and before any
data of session B existed.

## Correctness

Every JVM of both sessions ended `done`. In every JVM, each q72 result (warm-up and timed) equalled the timed result
of the same session's Spark JVM in all three result checks of `run_arms.py` (`ordered`, `multiset`, `numeric`). Every check was
true except `library_on_data`, which was false for every Comet JVM (see Deviations).

## Session A: Comet main, both profiles

| JVM | Build | Warm-up | Timed passes | Median |
| --- | --- | ---: | --- | ---: |
| 0 | Spark | 48.24 | 40.93, 41.36, 41.53 | 41.364 |
| 1 | Comet main | 58.54 | 56.36, 57.72, 56.75 | 56.747 |
| 2 | Comet main + release profile | 50.63 | 48.56, 48.65, 48.21 | 48.562 |
| 7 | Comet main + release profile | 51.00 | 48.81, 48.32, 48.66 | 48.662 |
| 8 | Comet main | 58.19 | 57.10, 57.07, 56.56 | 57.074 |

Build means: Spark 41.364 (one JVM), Comet main 56.911, Comet main + release profile 48.612. The two JVMs of a build
differed by 0.57% (Comet main) and 0.21% (Comet main + release profile).

| Comparison, same session | Ratio | Change |
| --- | ---: | ---: |
| Comet main / Spark | 1.3759 | +37.59% |
| Comet main + release profile / Spark | 1.1752 | +17.52% |
| Comet main + release profile / Comet main | 0.8542 | −14.58% |

## Session B: join filters, both profiles

| JVM | Build | Warm-up | Timed passes | Median |
| --- | --- | ---: | --- | ---: |
| 0 | Spark | 48.46 | 41.15, 40.89, 41.12 | 41.120 |
| 1 | join filters | 23.96 | 21.98, 21.78, 21.91 | 21.913 |
| 2 | join filters + release profile | 21.47 | 19.35, 19.09, 19.39 | 19.352 |
| 3 | join filters + release profile | 21.60 | 19.60, 19.41, 18.99 | 19.411 |
| 4 | join filters | 23.09 | 21.17, 21.80, 22.03 | 21.799 |

Build means: Spark 41.120 (one JVM), join filters 21.856, join filters + release profile 19.382.

| Comparison, same session | Ratio | Change |
| --- | ---: | ---: |
| join filters / Spark | 0.5315 | −46.85% |
| join filters + release profile / Spark | 0.4713 | −52.87% |
| join filters + release profile / join filters | 0.8868 | −11.32% |

## Rule written before the runs

For each source, with two JVMs per profile: if both release-profile JVMs are faster than both `bench`-profile JVMs,
record "release profile faster"; if both are slower, "release profile slower"; otherwise "not separable". The plan
marks this as exploratory.

- Comet main: release 48.56 and 48.66 against `bench` 56.75 and 57.07. Outcome: release profile faster.
- join filters: release 19.35 and 19.41 against `bench` 21.91 and 21.80. Outcome: release profile faster.

## Across the two sessions

Session B started 2 h 14 min after session A ended, on the same host. Spark's median was 41.364 in session A and
41.120 in session B (−0.59%).

| Comparison, across sessions | Ratio | Change |
| --- | ---: | ---: |
| join filters / Comet main (both `bench`) | 21.856 / 56.911 = 0.3840 | −61.60% |
| join filters + release profile / Comet main + release profile | 19.382 / 48.612 = 0.3987 | −60.13% |

## Deviations

- `library_on_data` was false for every Comet JVM. On this host Comet extracted `libcomet.so` under `/tmp`, because
  `java.io.tmpdir` was `/tmp`, and the check expected another directory. The check was dropped from the validity
  rule after the first two JVMs of session A had run. The `library` check (sha256 of the loaded library equals the
  built one) and the `resource` check stayed in force and were true.
- During session A, the `javac` compile of the pool-logging class used in `q14-threadripper.md` ran from 20:25:07 to
  20:25:22 UTC, at nice 19 and pinned to CPU 63. That CPU is outside the JVMs' CPUs 0–31; it is the SMT sibling of CPU 31. JVM 2 (Comet main + release
  profile) started at 20:25:09. The compile ended during that JVM's warm-up pass, before its timed passes.
- The join filters + release profile build was compiled from 22:50:36 UTC, just before session B. The last
  `rustc` or `cc1` process in the host's CPU sampler appeared at 22:55:01. Session B started at 22:55:36.
