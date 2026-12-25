# Timing noise on the Xeon host

Facts only. Host, slot counts and Spark settings are in `103-queries.md`; build names are defined there and in
`memory-manager-calls.md`. Dates and times are UTC. Script: `analysis/stability.py` (per-query thresholds:
`analysis/perquery.py`).

## Data

- The status files of every measurement run on the Xeon host, copied at about 18:06 UTC on 2026-12-24. Smoke tests,
  dry runs and the profile-only runs are left out. That leaves 18 runs.
- The second interleaved q14 run (`q14-xeon.md`) was still running at the copy: 4 of its 12 JVMs had ended.
- A (JVM, query) value is the median of that JVM's timed passes.
- The pooled values also include JVMs of the DataFusion backport builds (`q72-datafusion-joins.md`) and of builds no
  page reports: join filters with extra settings (`../docs/reproducibility.md`), and two builds of the first runs
  that ran only q72 with a changed query text.
- Correctness in these 18 runs: every query result equals Spark's except q65 in the 103-query runs (every build,
  Spark included), the q14a/q14b allocation failures of Comet 1.2.0 and chunks v1 8 MiB at 64 slots, and the failed
  JVMs of the two q14 runs. The first two tables use only JVMs whose query results all equal Spark's. The warm-up
  table includes q65 and leaves out failed executions. The cross-session table uses only JVMs whose timed passes all
  equal Spark's.

Runs referred to below:

| Run | Slots | Date and time | Builds compared | Queries |
| --- | ---: | --- | --- | --- |
| first runs | 64 | 2026-12-23, 10:47–16:40 | Spark, Comet main, join filters, the backport builds of `q72-datafusion-joins.md` and two q72-only builds with a changed query text, each in a forward and a reverse order | q72, q95, q50 |
| first runs | 128 | 2026-12-23, 16:41–21:10 | as above | q72, q95, q50 |
| 103-query run | 128 | 2026-12-23 21:13 to 2026-12-24 04:28 | Spark, Comet main, join filters, Comet 1.2.0 | 103 |
| 103-query run | 64 | 2026-12-24, 04:28–10:19 | as above | 103 |
| q17, extra settings | 128 | 2026-12-24, 10:40–11:01 | join filters, and join filters with two extra Comet settings not reported here | q17 |
| q17, on-heap | 128 | 2026-12-24, 11:23–11:37 | join filters, chunks v1 8 MiB, join filters on-heap | q17 |
| join filters against chunks v1 | 128 | 2026-12-24, 11:37–12:34 | join filters, chunks v1 8 MiB | q72, q95, q50 |
| on-heap | 128 | 2026-12-24, 12:34–13:16 | join filters, join filters on-heap | q72, q95, q50 |
| chunks v1 on 103 queries | 128 | 2026-12-24, 13:19–14:04 | chunks v1 8 MiB | 103 |
| chunks v1 against chunks | 128 | 2026-12-24, 14:04–14:25 | chunks v1 8 MiB, chunks 8 MiB | q72, q95, q50 |
| join filters against chunks v1 | 64 | 2026-12-24, 14:25–15:07 | join filters, chunks v1 8 MiB | q72, q95, q50 |
| chunks v1 on 103 queries | 64 | 2026-12-24, 15:07–15:52 | chunks v1 8 MiB | 103 |
| build profile | 64 | 2026-12-24, 15:53–16:14 | Comet main, Comet main + release profile | 8 queries |
| first q14 run | 64 | 2026-12-24, 16:14–16:54 | chunks v1 chunk 0 and 8 MiB, chunks 8 MiB | q14a, q14b |
| q72/q95/q50, extra setting | 128 | 2026-12-24, 16:54–17:53 | join filters, and join filters with an extra Comet setting not reported here | q72, q95, q50 |
| second q14 run | 64 | 2026-12-24, from 17:53 | chunks v1 chunk 0 and 64 MiB, chunks 8 MiB | q14a, q14b |

The 18 runs are these 16 and the two q65 tie re-runs (one timed pass each).

## Spread of the three timed passes inside one JVM

(max − min) / median, over every unprofiled JVM with three timed passes, per query.

| Slots | n | Median | p90 | Max |
| --- | ---: | ---: | ---: | ---: |
| 64 | 58 | 3.5% | 16.3% | 27.7% |
| 128 | 106 | 11.6% | 32.7% | 58.3% |

By query:

| Slots | Query | n | Median | Max |
| --- | --- | ---: | ---: | ---: |
| 64 | q50 | 18 | 3.5% | 26.5% |
| 64 | q72 | 22 | 2.2% | 16.3% |
| 64 | q95 | 18 | 5.6% | 27.7% |
| 128 | q17 | 12 | 11.6% | 23.1% |
| 128 | q50 | 30 | 10.2% | 40.6% |
| 128 | q72 | 34 | 8.6% | 36.3% |
| 128 | q95 | 30 | 17.9% | 58.3% |

## Two JVMs of the same build in one run

For each run and build with at least two finished, unprofiled JVMs: the first and the last JVM of that build, per
query. The difference is the larger of later / earlier and earlier / later, − 1. The signed mean is the geometric mean
of later / earlier, − 1.

| Slots | n | Median | p90 | Max | Mean (signed) | Later JVM slower |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 51 | 1.9% | 5.0% | 57.1% | −0.9% | 21 of 51 |
| 128 | 53 | 7.5% | 23.8% | 34.3% | +1.4% | 33 of 53 |

The 64-slot maximum is q82 in Comet main + release profile (build-profile run). The 128-slot values include the
first Comet main JVM of the 128-slot first runs, whose timed passes overlapped an SF1 test on the same host
(2026-12-23, 16:55 to 17:00:45 UTC).

## Timed pass against warm-up pass in the 103-query runs

Per query and build: the larger of timed / warm-up and warm-up / timed, − 1. Over the four 103-query runs (Spark,
Comet main, join filters, Comet 1.2.0 and chunks v1 8 MiB), grouped by the length of the timed pass.

| Slots | Timed pass | n | Median | p90 | Share above 10% |
| --- | --- | ---: | ---: | ---: | ---: |
| 64 | < 5 s | 138 | 2.1% | 16.1% | 17% |
| 64 | 5–30 s | 268 | 2.0% | 12.8% | 12% |
| 64 | ≥ 30 s | 105 | 3.3% | 12.1% | 15% |
| 128 | < 5 s | 130 | 2.9% | 20.7% | 24% |
| 128 | 5–30 s | 260 | 2.5% | 21.0% | 20% |
| 128 | ≥ 30 s | 125 | 4.6% | 18.8% | 30% |

In at least one of these five builds, that difference is more than 10% on 44 of 103 queries at 64 slots and 68 of 103
at 128 slots.

## The same build in different runs

A run's value is the mean of its JVMs' values. The last column is the largest run value over the smallest, − 1.

| Build | Slots | Query | Values by run (s) | Max / min |
| --- | ---: | --- | --- | ---: |
| Spark | 64 | q72 | 103-query run 47.44; first runs 47.05 | +0.8% |
| Spark | 64 | q95 | 103-query run 69.22; first runs 71.65 | +3.5% |
| Spark | 64 | q50 | 103-query run 60.26; first runs 61.85 | +2.6% |
| Spark | 128 | q72 | 103-query run 45.57; first runs 45.55 | +0.1% |
| Spark | 128 | q95 | 103-query run 68.71; first runs 69.51 | +1.2% |
| Spark | 128 | q50 | 103-query run 61.62; first runs 62.22 | +1.0% |
| Comet main | 64 | q72 | 103-query run 94.49; first runs 95.91; build profile 95.64 | +1.5% |
| Comet main | 64 | q95 | 103-query run 42.86; first runs 47.82 | +11.6% |
| Comet main | 64 | q50 | 103-query run 44.35; first runs 46.94 | +5.8% |
| Comet main | 64 | q2 | 103-query run 5.59; build profile 5.58 | +0.1% |
| Comet main | 64 | q28 | 103-query run 21.54; build profile 21.44 | +0.5% |
| Comet main | 64 | q33 | 103-query run 7.84; build profile 8.04 | +2.5% |
| Comet main | 64 | q37 | 103-query run 4.65; build profile 4.83 | +3.8% |
| Comet main | 64 | q66 | 103-query run 5.56; build profile 5.65 | +1.6% |
| Comet main | 64 | q82 | 103-query run 7.46; build profile 9.01 | +20.7% |
| Comet main | 64 | q99 | 103-query run 3.63; build profile 3.57 | +1.7% |
| Comet main | 128 | q72 | 103-query run 90.44; first runs 96.58 | +6.8% |
| Comet main | 128 | q95 | 103-query run 62.68; first runs 78.75 | +25.6% |
| Comet main | 128 | q50 | 103-query run 73.67; first runs 82.13 | +11.5% |
| join filters | 64 | q72 | 103-query run 35.08; first runs 36.04; against chunks v1 36.69 | +4.6% |
| join filters | 64 | q95 | 103-query run 41.58; first runs 47.56; against chunks v1 49.92 | +20.0% |
| join filters | 64 | q50 | 103-query run 44.32; first runs 48.07; against chunks v1 49.40 | +11.4% |
| join filters | 128 | q72 | 103-query run 40.99; first runs 47.52; against chunks v1 52.41; on-heap 47.32; extra setting 50.31 | +27.9% |
| join filters | 128 | q95 | 103-query run 70.64; first runs 96.37; against chunks v1 91.97; on-heap 76.67; extra setting 91.24 | +36.4% |
| join filters | 128 | q50 | 103-query run 65.64; first runs 86.74; against chunks v1 86.42; on-heap 82.10; extra setting 89.37 | +36.2% |
| join filters | 128 | q17 | 103-query run 48.81; q17 on-heap 65.40; q17 extra settings 69.18 | +41.7% |
| chunks v1, 8 MiB | 64 | q72 | chunks v1 on 103 queries 25.21; against join filters 25.16 | +0.2% |
| chunks v1, 8 MiB | 64 | q95 | chunks v1 on 103 queries 15.52; against join filters 15.53 | +0.1% |
| chunks v1, 8 MiB | 64 | q50 | chunks v1 on 103 queries 25.40; against join filters 24.71 | +2.8% |
| chunks v1, 8 MiB | 128 | q72 | chunks v1 on 103 queries 23.58; against join filters 23.49; against chunks 23.71 | +1.0% |
| chunks v1, 8 MiB | 128 | q95 | chunks v1 on 103 queries 18.09; against join filters 18.13; against chunks 18.20 | +0.6% |
| chunks v1, 8 MiB | 128 | q50 | chunks v1 on 103 queries 25.28; against join filters 25.93; against chunks 25.70 | +2.6% |
| chunks v1, 8 MiB | 128 | q17 | chunks v1 on 103 queries 12.39; q17 on-heap 13.76 | +11.1% |
| chunks v1, 8 MiB | 64 | q14b | chunks v1 on 103 queries 43.61; first q14 run 41.93 | +4.0% |
| chunks v1, chunk 0 | 64 | q14a | first q14 run 65.09; second q14 run 64.46 | +1.0% |
| chunks v1, chunk 0 | 64 | q14b | first q14 run 64.81; second q14 run 64.41 | +0.6% |
| chunks, 8 MiB | 64 | q14a | first q14 run 42.10; second q14 run 41.91 | +0.5% |
| chunks, 8 MiB | 64 | q14b | first q14 run 41.67; second q14 run 41.79 | +0.3% |

- The 103-query runs have one timed pass per JVM. The first runs and the interleaved q72/q95/q50 and q17 runs have
  three. The build-profile run and the q14 runs have one.
- The Comet main values at 128 slots for the first runs include a JVM whose timed passes overlapped an SF1 test on
  the same host (2026-12-23, 16:55 to 17:00:45 UTC).
- At 128 slots, join filters has its fastest q72, q95, q50 and q17 in the 103-query run.
- The second q14 run's values come from the JVMs that had ended at the copy.

## Third timed pass against the first, inside one JVM

Runs with three timed passes. n counts (JVM, query) pairs. The table lists some of the builds; `analysis/order.py`
prints all of them.

| Slots | Build | n | Geometric mean of third / first, − 1 | Third slower |
| --- | --- | ---: | ---: | ---: |
| 128 | join filters | 28 | +2.6% | 14 of 28 |
| 128 | chunks v1, 8 MiB | 14 | −1.3% | 4 of 14 |
| 128 | Spark | 6 | −0.6% | 2 of 6 |
| 64 | join filters | 12 | +0.8% | 6 of 12 |
| 64 | chunks v1, 8 MiB | 6 | −1.9% | 1 of 6 |
| 64 | Spark | 6 | +1.5% | 4 of 6 |
| 64 | Comet main | 6 | +8.2% | 6 of 6 |
