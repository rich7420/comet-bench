# 32 and 64 slots on the Threadripper host

Facts only. These runs used the Threadripper host (`docs/reproducibility.md`, Hardware), not the Xeon host of the
103-query runs. Times are seconds of wall time, `spark.sql`
through `collect()`; percentages are ratio − 1. These are not TPC-DS benchmark results (see `../NOTICE`).

## Setup

- Host: the Threadripper host, an AMD Ryzen Threadripper PRO 9975WX with 32 cores / 64 threads and 251 GiB of
  memory. CPU n and n + 32 are SMT siblings.
- 32 slots: `local[32]` on CPUs 0–31, one hardware thread per physical core; off-heap 32 GiB, driver 48 GiB.
  64 slots: `local[64]` on CPUs 0–63, which adds the SMT siblings; off-heap 64 GiB, driver 96 GiB.
- Software, data, runner and the other settings as in `build-profile-threadripper.md`, Setup.
- Builds, each built on this host with the `bench` Cargo profile (`build-profile-threadripper.md`, Builds):
  - Spark: Spark 4.1.4 without Comet.
  - join filters: Comet main (`d30f5a871`) + our native join-filter patch.
  - chunks, 8 MiB: join filters + our chunked-reservation patch, with `COMET_MEMORY_CHUNK_BYTES=8388608`.
  Neither patch is in upstream Comet.
- Queries q72, q95, q50, q17, q75, q78, in that order. Each JVM ran 1 warm-up pass and 1 timed pass. The tables show
  the timed pass.

## Sessions

| Session | Slots | Date (UTC) | Time (UTC) | JVM order |
| --- | ---: | --- | --- | --- |
| 1 | 64 | 2026-12-24 | 21:05:53 to 21:49:46 | Spark, join filters, chunks, chunks, join filters |
| 2 | 32 | 2026-12-24 | 21:49:46 to 22:31:12 | Spark, join filters, chunks, chunks, join filters |
| 3 | 64 | 2026-12-24 | 23:05:13 to 23:45:36 | Spark, chunks, join filters, join filters, chunks |
| 4 | 32 | 2026-12-24 to 2026-12-25 | 23:45:36 to 00:25:24 | Spark, chunks, join filters, join filters, chunks |

JVMs are numbered in run order from 0. Sessions 3 and 4 were added to the plan at 22:13:52 UTC on 2026-12-24, while
session 2 was running: after session 1's data had been seen and before any data of session 2 had been seen. Spark's
JVM is still first; the order of the Comet JVMs is the reverse of sessions 1 and 2.

## Correctness

All 20 JVMs ended `done`. Every result (warm-up and timed) equalled the timed result of the same session's Spark
JVM in all three result checks of `run_arms.py` (`ordered`, `multiset`, `numeric`). Every check was true except
`library_on_data`, which does not apply on this host (`build-profile-threadripper.md`, Deviations). Every JVM started after the host passed the idle gate of
`docs/method.md`, with no processes of other users.

## Timed passes

Session 1, 64 slots ("Idle" is the host's idle fraction measured just before the JVM started):

| JVM | Build | Idle | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | Spark | 0.9984 | 39.13 | 77.15 | 57.49 | 16.67 | 51.34 | 102.78 | 344.56 |
| 1 | join filters | 0.9977 | 30.41 | 29.02 | 39.08 | 25.66 | 90.07 | 71.60 | 285.84 |
| 2 | chunks, 8 MiB | 0.9987 | 49.78 | 13.05 | 41.39 | 18.42 | 40.39 | 52.47 | 215.50 |
| 3 | chunks, 8 MiB | 0.9991 | 25.91 | 11.58 | 29.68 | 13.39 | 25.75 | 62.36 | 168.66 |
| 4 | join filters | 0.9986 | 30.13 | 30.15 | 38.53 | 23.21 | 91.91 | 78.82 | 292.75 |

Session 2, 32 slots:

| JVM | Build | Idle | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | Spark | 0.9912 | 42.81 | 78.78 | 61.14 | 18.20 | 57.32 | 112.51 | 370.76 |
| 1 | join filters | 0.9936 | 22.21 | 30.41 | 36.17 | 25.53 | 78.00 | 67.23 | 259.53 |
| 2 | chunks, 8 MiB | 0.9990 | 18.09 | 13.44 | 26.23 | 15.89 | 29.03 | 57.49 | 160.18 |
| 3 | chunks, 8 MiB | 0.9990 | 18.31 | 13.16 | 25.53 | 15.93 | 29.82 | 55.49 | 158.25 |
| 4 | join filters | 0.9984 | 22.32 | 30.83 | 35.95 | 26.20 | 77.79 | 65.86 | 258.95 |

Session 3, 64 slots:

| JVM | Build | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | Spark | 36.81 | 78.08 | 56.50 | 16.06 | 50.72 | 99.64 | 337.81 |
| 1 | chunks, 8 MiB | 22.77 | 11.91 | 25.09 | 12.25 | 25.99 | 50.99 | 149.00 |
| 2 | join filters | 27.62 | 26.36 | 35.68 | 22.56 | 71.53 | 63.26 | 247.01 |
| 3 | join filters | 28.35 | 29.79 | 35.29 | 25.52 | 89.88 | 76.56 | 285.38 |
| 4 | chunks, 8 MiB | 22.85 | 11.57 | 26.89 | 13.01 | 25.82 | 56.76 | 156.91 |

Session 4, 32 slots:

| JVM | Build | q72 | q95 | q50 | q17 | q75 | q78 | Sum |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | Spark | 42.42 | 70.76 | 59.41 | 17.87 | 57.06 | 109.27 | 356.79 |
| 1 | chunks, 8 MiB | 17.92 | 13.61 | 25.36 | 15.81 | 28.97 | 51.42 | 153.10 |
| 2 | join filters | 21.19 | 26.61 | 33.99 | 24.14 | 76.39 | 65.18 | 247.51 |
| 3 | join filters | 21.24 | 26.26 | 36.61 | 25.79 | 68.37 | 66.74 | 245.02 |
| 4 | chunks, 8 MiB | 18.15 | 13.08 | 25.10 | 15.62 | 29.59 | 53.16 | 154.70 |

Difference between the two JVMs of one build on one query (|a − b| / mean; 12 pairs per session, 6 queries × 2
builds):

| Session | Median | Largest |
| --- | ---: | ---: |
| 1 (64 slots) | 11.0% | 63.1% (chunks, q72) |
| 2 (32 slots) | 1.7% | 3.5% |
| 3 (64 slots) | 6.5% | 22.7% |
| 4 (32 slots) | 2.2% | 11.1% |

## chunks against join filters, per query

Ratio of the build means (chunks, 8 MiB / join filters). "Pooled" uses all 4 JVMs of each build at that slot count,
from both sessions.

| Query | Session 1 (64) | Session 2 (32) | Session 3 (64) | Session 4 (32) | Pooled 64 | Pooled 32 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| q72 | 1.2502 | 0.8175 | 0.8152 | 0.8500 | 1.0412 | 0.8334 |
| q95 | 0.4163 | 0.4345 | 0.4180 | 0.5048 | 0.4171 | 0.4671 |
| q50 | 0.9156 | 0.7177 | 0.7325 | 0.7147 | 0.8282 | 0.7162 |
| q17 | 0.6509 | 0.6153 | 0.5255 | 0.6294 | 0.5887 | 0.6222 |
| q75 | 0.3634 | 0.3777 | 0.3210 | 0.4045 | 0.3435 | 0.3906 |
| q78 | 0.7634 | 0.8489 | 0.7707 | 0.7928 | 0.7669 | 0.8209 |

As changes, pooled at 32 / 64 slots: q72 −16.66% / +4.12%, q95 −53.29% / −58.29%, q50 −28.38% / −17.18%,
q17 −37.78% / −41.13%, q75 −60.94% / −65.65%, q78 −17.91% / −23.31%.

## 64 slots against 32 slots

Metric: for each build, the mean over its JVMs of the 6-query sum at 64 slots, divided by the same at 32 slots. Each
ratio compares separate sessions on this host: session 1 with session 2, and session 3 with session 4, each pair
run back to back.

| Scope | Spark 64 / 32 | join filters 64 / 32 | chunks 64 / 32 |
| --- | --- | --- | --- |
| Sessions 1 and 2 | 344.56 / 370.76 = 0.9293 | 289.30 / 259.24 = 1.1159 | 192.08 / 159.21 = 1.2064 |
| Sessions 3 and 4 | 337.81 / 356.79 = 0.9468 | 266.20 / 246.27 = 1.0809 | 152.95 / 153.90 = 0.9939 |
| Pooled (all four sessions) | 341.18 / 363.78 = 0.9379 | 277.75 / 252.76 = 1.0989 | 172.52 / 156.55 = 1.1020 |

Per query, pooled (64 / 32):

| Build | q72 | q95 | q50 | q17 | q75 | q78 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Spark | 0.891 | 1.038 | 0.946 | 0.907 | 0.892 | 0.913 |
| join filters | 1.340 | 1.011 | 1.041 | 0.954 | 1.143 | 1.095 |
| chunks, 8 MiB | 1.674 | 0.903 | 1.204 | 0.902 | 1.005 | 1.023 |

Per query, sessions 1 and 2 only (64 / 32):

| Build | q72 | q95 | q50 | q17 | q75 | q78 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Spark | 0.914 | 0.979 | 0.940 | 0.916 | 0.896 | 0.913 |
| join filters | 1.359 | 0.966 | 1.076 | 0.945 | 1.168 | 1.130 |
| chunks, 8 MiB | 2.079 | 0.926 | 1.373 | 1.000 | 1.124 | 1.016 |

## Rules and their outcome

The plan for sessions 1 and 2 was written before any data. It asked whether adding the SMT siblings slows join
filters down and chunks not. On the Xeon host, the 128/64 ratio over 102 queries was 1.283 for join filters and
0.970 for chunks v1 8 MiB (`103-queries.md`); the chunks build has no 128/64 result there. With r = the 64 / 32
ratio above:

- "join filters slows with SMT, chunks does not": r(join filters) ≥ r(chunks) + 0.10, and r(chunks) ≤ r(Spark) + 0.05.
- "not reproduced": r(join filters) ≤ r(chunks) + 0.03.
- Otherwise "not separable". The plan marks the reading as exploratory.

The addition for sessions 3 and 4 was written at 22:13:52 UTC on 2026-12-24, after session 1's data had been seen
and before any data of session 2. It made the pooled result (all four sessions) the primary reading, with the same
thresholds. It asked for sessions 3 and 4 alone to be reported too, and said that when the pooled result and the
result of sessions 1 and 2 alone differ, the pooled result governs and both are reported.

| Scope | r(Spark) | r(join filters) | r(chunks) | r(join filters) − r(chunks) | Outcome |
| --- | ---: | ---: | ---: | ---: | --- |
| Sessions 1 and 2 | 0.9293 | 1.1159 | 1.2064 | −0.0905 | not reproduced |
| Sessions 3 and 4 | 0.9468 | 1.0809 | 0.9939 | 0.0871 | not separable |
| Pooled (primary) | 0.9379 | 1.0989 | 1.1020 | −0.0031 | not reproduced |

## The slow chunks JVM in session 1

JVM 2 (chunks, 8 MiB) of session 1 ran q72 in 29.72 s in its warm-up pass and 49.78 s in its timed pass. JVM 3, the
other chunks JVM of that session, took 26.95 s and 25.91 s. The other two chunks JVMs at 64 slots (session 3) took
22.77 s and 22.85 s in their timed passes.

From the Spark event logs of the two timed q72 passes, JVM 2 against JVM 3:

| Measure | JVM 2 | JVM 3 |
| --- | ---: | ---: |
| Stage durations, summed | 161.9 s | 73.0 s |
| Stages with a single task (13 in each pass), summed | 91.7 s | 38.6 s |
| Most common duration of those stages | 10.2 s (6 stages) | 4.3 s (7 stages) |
| Executor Run Time, summed over tasks | 2,982 s | 1,464 s |
| Executor CPU Time, summed over tasks | 1,956 s | 953 s |
| JVM GC Time, summed over tasks | 5.5 s | 5.2 s |
| Tasks | 1,207 | 1,207 |

The host's idle fraction before JVM 2 started was 0.9987. No CPU sampling ran during session 1. The cause is not
known. The sampler described below was added after this run; it changed no run's settings, order or rules.

Warm-up q72 times in session 1, for reference: Spark 42.12; join filters 29.59 and 29.79; chunks 29.72 and 26.95.

Computed after the data, not part of the rule: without this JVM, the pooled r(chunks) is 158.19 / 156.55 = 1.0105,
r(join filters) − r(chunks) is 0.0884 and r(Spark) + 0.05 is 0.9879. That would fall under "not separable". Without
it, q72's pooled 64 / 32 ratio for chunks is 1.316 (join filters 1.340).

## Host CPU sampling

A sampler ran in the background from 22:12:52 UTC on 2026-12-24 (during session 2) to 00:47:47 UTC on 2026-12-25, at
nice 19. Every 5 s it recorded `/proc/stat` and `/proc/loadavg`; every 60 s it recorded the top 5 processes by CPU.
Busy CPUs for each 5 s interval are 64 × (1 − (idle + iowait) / total) from `/proc/stat`.

| Session | Busy CPUs, median | 90th percentile | Maximum |
| --- | ---: | ---: | ---: |
| 3 (64 slots) | 44.3 | 61.7 | 64.0 |
| 4 (32 slots) | 26.8 | 31.3 | 32.7 |

During sessions 3 and 4 the per-minute process lists showed no process above 5% CPU other than `java` and `python3`,
except one sample of the sampler's own `ps` and one `rm` at 23:45:32 UTC, in the last seconds of session 3 (which
ended at 23:45:36 UTC).
