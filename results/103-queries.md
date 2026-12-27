# 103 queries on the Xeon host, 64 and 128 slots

Facts only. Times are seconds of wall time from `spark.sql` to the end of `collect()`. Percentages are ratio − 1.
Dates and times are UTC. The warm-up and timed passes of the 103-query runs and of the chunks v1 runs, with each
pass's result, are in `103-queries-times.tsv`.

## Setup

- The Xeon host: Google Cloud n2-standard-128, 2 sockets × 32 cores × 2 SMT threads, Intel Xeon (Ice Lake) at
  2.60 GHz, 503 GiB memory, local NVMe RAID0.
- 64 slots: `local[64]` on CPUs 0–63, one hardware thread on each physical core. Driver 96 GiB, off-heap 64 GiB.
- 128 slots: `local[128]` on CPUs 0–127, which adds the SMT siblings. Driver 192 GiB, off-heap 128 GiB.
- Spark 4.1.4 in local mode, JDK 17 (Amazon Corretto), SF1000 data. 1024 shuffle partitions, AQE on, broadcast
  threshold 10 MiB, ANSI off. All settings are in `docs/reproducibility.md`.
- Builds:
  - **Spark**: Spark 4.1.4 without Comet.
  - **Comet 1.2.0**: the Comet 1.2.0 release jar.
  - **Comet main**: Comet at commit `d30f5a871`, built with our `bench` Cargo profile (LTO off, 16 codegen units).
  - **join filters**: Comet main plus our native join-filter patch.
  - **chunks v1, 8 MiB**: join filters plus the first chunked-reservation patch, chunk size 8 MiB.

## The two 103-query runs

One run per slot count, with `runners/run_suite.py`. Each run used one JVM per build, with the builds in consecutive
blocks. Each query ran one warm-up pass and one timed pass. The query timeout was 1200 s.

| Slots | Build | Start | End |
| --- | --- | --- | --- |
| 128 | Spark | 2026-12-23 21:13 | 23:00 |
| 128 | Comet main | 23:00 | 2026-12-24 00:47 |
| 128 | join filters | 00:47 | 02:36 |
| 128 | Comet 1.2.0 | 02:36 | 04:28 |
| 64 | Spark | 2026-12-24 04:28 | 06:18 |
| 64 | Comet main | 06:18 | 07:39 |
| 64 | join filters | 07:39 | 09:01 |
| 64 | Comet 1.2.0 | 09:01 | 10:19 |

Every JVM passed every check in `docs/method.md`. Before each JVM started, the host was at least 99.88% idle in the
128-slot run and at least 99.99% idle in the 64-slot run. In the 128-slot run, no process of another user was
running when a JVM started.

## Correctness

Verdict of each build's timed pass against Spark's timed pass. For Spark, the row compares its warm-up pass with its
timed pass. No query timed out.

| Slots | Build | Timed OK | Errors | exact | float_tolerance | DIFF |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 128 | Spark | 103 | 0 | 102 | 0 | 1 (q65) |
| 128 | Comet main | 103 | 0 | 102 | 0 | 1 (q65) |
| 128 | join filters | 103 | 0 | 102 | 0 | 1 (q65) |
| 128 | Comet 1.2.0 | 103 | 0 | 102 | 0 | 1 (q65) |
| 64 | Spark | 103 | 0 | 102 | 0 | 1 (q65) |
| 64 | Comet main | 103 | 0 | 102 | 0 | 1 (q65) |
| 64 | join filters | 103 | 0 | 102 | 0 | 1 (q65) |
| 64 | Comet 1.2.0 | 101 | 2 (q14a, q14b) | 100 | 0 | 1 (q65) |

### q65

- q65 ends with `ORDER BY s_store_name, i_item_desc LIMIT 100`.
- 128 slots: Spark's two passes differ in 251 of 300 numeric cells (largest absolute difference 84.93). In both
  passes, all 100 rows have the same sort key (`s_store_name` 'able', `i_item_desc` NULL), and 45 rows appear in
  both passes. Both passes of Comet main, join filters and Comet 1.2.0 differ from Spark's timed pass, each in 245 of
  300 cells (largest absolute difference 86.77).
- 64 slots: Spark's two passes differ in 249 of 300 cells (largest absolute difference 84.93). Comet main, join
  filters and Comet 1.2.0 differ from Spark's timed pass in 241 of 300 cells (largest absolute difference 94.69).
- Tie re-run (`runners/run_tie.py`, 2026-12-24): every output column was appended, by ordinal, to the `ORDER BY`,
  and q65 ran again in Spark, Comet main, join filters and Comet 1.2.0, one warm-up and one timed pass per build.
  At 128 slots and at 64 slots, Spark's warm-up pass equals its timed pass (`exact`), and both passes of Comet main,
  join filters and Comet 1.2.0 are `exact` against Spark's timed pass.
- chunks v1, 8 MiB was not in the tie re-run.

### Comet 1.2.0 at 64 slots: q14a and q14b

Comet 1.2.0 failed q14a and q14b in both passes at 64 slots, with "Additional allocation failed for
ExternalSorterMerge[0]" and "Failed to acquire ... bytes plus 0 bytes overcommitted, only got ... bytes". It passed
both queries in both passes at 128 slots. Comet main and join filters passed both queries in both passes at 64
slots. Error text and task data are in `q14-xeon.md`.

## Time

Sum of timed passes over the queries that succeeded in every build of the run. "Geomean" is the geometric mean of
the per-query ratios. Each build ran in its own block of time, so build and time of day are confounded. Correctness
of these passes is in the table above: every result is `exact` except q65 (`DIFF` in every build, Spark included).
At 64 slots the 101 queries leave out q14a and q14b. Comet 1.2.0 is the release jar as shipped; the other Comet
builds use the `bench` Cargo profile (the effect of the profile is in `build-profile-xeon.md`).

| Slots | Queries | Spark | Comet main | join filters | Comet 1.2.0 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 128 | 103 | 3189.5 | 3169.4 | 3141.4 | 3286.1 |
| 64 | 101 | 3094.1 | 2296.4 | 2331.0 | 2294.1 |

| Slots | Comparison | Total | Geomean |
| --- | --- | ---: | ---: |
| 128 | Comet main against Spark | −0.63% | 0.8546 |
| 128 | join filters against Spark | −1.51% | 0.8492 |
| 128 | Comet 1.2.0 against Spark | +3.03% | 0.8314 |
| 128 | join filters against Comet main | −0.88% | 0.9937 |
| 64 | Comet main against Spark | −25.78% | 0.6676 |
| 64 | join filters against Spark | −24.66% | 0.6676 |
| 64 | Comet 1.2.0 against Spark | −25.86% | 0.6304 |
| 64 | join filters against Comet main | +1.51% | 1.0001 |

## chunks v1, 8 MiB on 103 queries

Two more runs, one JVM each, one warm-up and one timed pass per query, same settings:

- 128 slots, 2026-12-24 13:19–14:04.
- 64 slots, 2026-12-24 15:07–15:52.

Each run compared its results with Spark's timed results from the 103-query run at the same slot count. The numbers
for Spark, Comet main, join filters and Comet 1.2.0 below come from those earlier runs, not from the same session,
so every comparison in this section is across sessions. `timing-noise.md` gives how much the same build moved between
sessions. The host was 100% idle when each JVM started.

Correctness:

- 128 slots: 103 timed OK, 102 `exact`, q65 `DIFF` (245 of 300 cells, largest absolute difference 86.77, the same
  as the other Comet builds). Every check passed except `no_leak`: the Spark log has 32 "Managed memory leak" lines.
- 64 slots: 102 timed OK, 101 `exact`, q65 `DIFF` (241 of 300 cells, largest absolute difference 94.69). q14a failed
  in both passes and q14b in the warm-up pass, with "Additional allocation failed for ExternalSorterMerge[0]". q14b's
  timed pass was `exact` (43.6 s). Every check passed.

"Faster by > 10%" means other / chunks v1 > 1.1. "Slower by > 10%" means chunks v1 / other > 1.1. The query sets
are the queries that succeeded in both builds; they include q65.

| Slots | chunks v1, 8 MiB against | Queries | chunks v1 total | Other total | Change | Geomean | Faster by > 10% | Slower by > 10% |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | Spark | 103 | 1337.8 | 3189.5 | −58.05% | 0.4664 | 102 | 0 |
| 128 | Comet main | 103 | 1337.8 | 3169.4 | −57.79% | 0.5458 | 71 | 0 |
| 128 | join filters | 103 | 1337.8 | 3141.4 | −57.41% | 0.5492 | 71 | 0 |
| 128 | Comet 1.2.0 | 103 | 1337.8 | 3286.1 | −59.29% | 0.5610 | 69 | 19 |
| 64 | Spark | 102 | 1338.9 | 3168.1 | −57.74% | 0.4492 | 102 | 0 |
| 64 | Comet main | 102 | 1338.9 | 2353.2 | −43.10% | 0.6719 | 64 | 0 |
| 64 | join filters | 102 | 1338.9 | 2391.6 | −44.02% | 0.6714 | 64 | 0 |
| 64 | Comet 1.2.0 | 101 | 1295.2 | 2294.1 | −43.54% | 0.7105 | 58 | 26 |

The same counts with each query's own threshold instead of 10%. The threshold is the larger of the two builds'
warm-up/timed differences for that query, and at least 10%. Only queries where both builds succeeded and both passes
equal Spark's are counted: 100 queries at 64 slots and 102 at 128 slots.

| Slots | chunks v1, 8 MiB against | Faster beyond threshold | Slower beyond threshold | Within threshold |
| --- | --- | ---: | ---: | ---: |
| 64 | Spark | 99 | 0 | 1 |
| 64 | Comet main | 59 | 0 | 41 |
| 64 | join filters | 59 | 0 | 41 |
| 64 | Comet 1.2.0 | 56 | 25 | 19 |
| 128 | Spark | 98 | 0 | 4 |
| 128 | Comet main | 69 | 0 | 33 |
| 128 | join filters | 69 | 0 | 33 |
| 128 | Comet 1.2.0 | 68 | 15 | 19 |

## 128 slots against 64 slots

Same build, queries that succeeded at both slot counts. For every build, the 128-slot and 64-slot values come from
separate runs, so these ratios are across sessions (`timing-noise.md`). Correctness is as in the sections above.

From the two 103-query runs:

| Build | Queries | 128 total | 64 total | 128/64 total | 128/64 geomean | Queries slower at 128 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Spark | 103 | 3189.5 | 3246.2 | 0.983 | 0.946 | 35 |
| Comet main | 103 | 3169.4 | 2411.1 | 1.314 | 1.208 | 84 |
| join filters | 103 | 3141.4 | 2451.9 | 1.281 | 1.199 | 81 |
| Comet 1.2.0 | 101 | 3157.3 | 2294.1 | 1.376 | 1.245 | 91 |

Over the 102 queries where chunks v1 8 MiB, Spark and join filters succeeded at both slot counts:

| Build | 128 total | 64 total | 128/64 total | 128/64 geomean |
| --- | ---: | ---: | ---: | ---: |
| chunks v1, 8 MiB | 1299.3 | 1338.9 | 0.970 | 0.981 |
| Spark | 3114.5 | 3168.1 | 0.983 | 0.945 |
| join filters | 3069.5 | 2391.6 | 1.283 | 1.199 |

## Selected queries

Timed pass, 128 slots / 64 slots. Every value in this table is an `exact` result.

| Query | Spark | Comet main | join filters | Comet 1.2.0 | chunks v1, 8 MiB |
| --- | --- | --- | --- | --- | --- |
| q72 | 45.57 / 47.44 | 90.44 / 94.49 | 40.99 / 35.08 | 123.16 / 137.28 | 23.58 / 25.21 |
| q95 | 68.71 / 69.22 | 62.68 / 42.86 | 70.64 / 41.58 | 83.04 / 49.10 | 18.09 / 15.52 |
| q50 | 61.62 / 60.26 | 73.67 / 44.35 | 65.64 / 44.32 | 56.40 / 43.84 | 25.28 / 25.40 |
| q75 | 53.95 / 53.82 | 172.18 / 127.75 | 174.63 / 139.26 | 172.34 / 129.70 | 27.86 / 29.46 |
| q17 | 16.47 / 20.38 | 49.31 / 38.02 | 48.81 / 36.50 | 51.18 / 41.79 | 12.39 / 15.55 |
| q9 | 80.24 / 91.09 | 20.50 / 20.14 | 21.25 / 20.25 | 31.24 / 29.91 | 20.54 / 20.25 |
| q67 | 127.75 / 132.14 | 60.10 / 50.18 | 54.67 / 50.40 | 51.56 / 44.83 | 44.97 / 47.68 |

The chunks v1 column comes from the runs of 2026-12-24 afternoon; the other columns come from the two 103-query runs.
