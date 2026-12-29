# #8068 against Comet main on the Threadripper host

Facts only. These runs measured the code of PR apache/datafusion-comet#8068 ("perf: filter a sort-merge join's inputs
before their sorts") against the Comet main it is based on. Times are seconds of wall time, `spark.sql` through
`collect()`; percentages are ratio − 1. Dates and times are UTC. These are not TPC-DS benchmark results (see
`../NOTICE`).

## Setup

- Host, data, Spark settings, runner and idle gate as in `pr-8069-threadripper.md`, Setup, at 64 slots:
  `local[64]` on CPUs 0–63, off-heap 64 GiB, driver 96 GiB. Every Comet JVM set
  `spark.comet.exec.join.dynamicFilter.enabled=true`, so main ran with its hash join key filter and #8068 with its
  filters below the sort-merge join as well.
- Each JVM ran 1 warm-up pass and 3 timed passes of each query. A JVM's value for a query is the median of its 3 timed
  passes.

## Builds

Both compiled on this host with rustc 1.100.1, Comet's release Cargo profile (thin LTO, 1 codegen unit) and
`RUSTFLAGS=-Ctarget-cpu=native`, and packaged with Maven `-Prelease,spark-4.1 -DskipTests`.

| Name | What it is |
| --- | --- |
| main | apache/datafusion-comet `6cbd07f8d` (2026-12-22), the parent of #8068's first commit; the same jar as `pr-8069-threadripper.md` |
| #8068 | `f8bce4cc1`: `9367d300f` (the first commit) + `9669077c9` (native-shuffle gate, placement below `SortInputCoalesceExec`) + a merge of upstream main at `14346dbdc` |

#8068 adds two filters below a sort-merge join: the hash join's key filter, which now crosses the merge join onto its
streamed input before the sort, and the streamed input's end-of-input max, which filters the other input before its
sort. `f8bce4cc1` was built from GitHub's source archive of that commit. The PR's head later moved to `362618089`, an
empty commit on top of `f8bce4cc1` with the same tree. `14346dbdc` is three commits after `6cbd07f8d`, described in
`pr-8069-threadripper.md`, Builds; it was not run on its own.

## Sessions

| Session | Date | Time | Queries | JVM order |
| --- | --- | --- | --- | --- |
| 1 | 2026-12-25 | 19:22:47 to 19:40:21 | q72 | main, #8068, #8068, main, #8068, main |
| 2 | 2026-12-25 | 19:58:27 to 20:24:41 | q95, q50 | main, #8068, #8068, main, #8068, main |

Between the sessions the host's environment was restarted (19:47:44). Before session 2 the SF1000 snapshot was
restored and checked (6,565 files), and both jars were checked against the sha256 sums of session 1. The idle
fraction at JVM start was 0.9944 to 0.9992, with no processes of other users.

## Correctness

Every JVM ended `done`. Every query execution, warm-up and timed, equalled the result of the Spark JVM of
`pr-8069-threadripper.md`, session 1, in all three checks of the runner (`ordered`, `multiset`, `numeric`):

| Session | Executions | Numeric cells compared | Cells that differ |
| --- | ---: | ---: | ---: |
| 1 | 24 | 9,600 | 0 |
| 2 | 48 | 14,472 | 0 |

Every check of every JVM was true except `library_on_data`, which was false for every JVM and does not apply on this
host (`build-profile-threadripper.md`, Deviations).

## Rule

Written before each session's data, the same as in `pr-8069-threadripper.md`: for each query, "lower" if every #8068
JVM has a lower value than every main JVM, "higher" if every one is higher, otherwise "not separable". The change is
the mean of the #8068 JVM values divided by the mean of main's, minus 1. With no real difference, 3 JVMs against 3
separate completely in either direction with probability about 0.1. The plan named q72 as the main number and q95
and q50 as a check for slowdowns. It first had q95 and q50 in session 1; it was changed at 19:15:46, before any data,
to run them later.

## Session 1: q72

| JVM | Build | Warm-up | Timed 1 | Timed 2 | Timed 3 | Median |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 0 | main | 57.95 | 56.22 | 55.35 | 55.84 | 55.84 |
| 1 | #8068 | 28.28 | 26.26 | 26.55 | 25.95 | 26.26 |
| 2 | #8068 | 28.85 | 27.08 | 26.88 | 26.50 | 26.88 |
| 3 | main | 58.56 | 56.13 | 56.14 | 54.92 | 56.13 |
| 4 | #8068 | 28.13 | 26.65 | 26.49 | 26.56 | 26.56 |
| 5 | main | 58.37 | 55.87 | 56.48 | 55.45 | 55.87 |

Change −52.5%; rule: lower.

For reference only, from other sessions on this host: the Spark JVM of `pr-8069-threadripper.md`, session 1, ran q72
in 38.16 s; main's q72 values there and in its session 4 were 55.51 to 58.16 s.

## Session 2: q95 and q50

| JVM | Build | q95 | q50 |
| --- | --- | ---: | ---: |
| 0 | main | 26.93 | 33.70 |
| 1 | #8068 | 23.01 | 32.25 |
| 2 | #8068 | 23.23 | 38.05 |
| 3 | main | 26.85 | 38.89 |
| 4 | #8068 | 23.06 | 37.47 |
| 5 | main | 23.30 | 36.38 |

| | q95 | q50 |
| --- | ---: | ---: |
| Change | −10.1% | −1.1% |
| Rule | lower | not separable |

On q95 the highest #8068 value (23.23) is 0.07 s below the lowest main value (23.30, the last main JVM; the other two
were 26.93 and 26.85). Single timed q50 passes ranged from 31.75 to 38.74 s for #8068 and from 33.33 to 41.64 s for
main.

## Not measured

- The two filters of #8068 separately, a query where the filter before the sort keeps most rows, and 128 slots.
- #8068's first commit against `f8bce4cc1`.
- q72 with the sort-merge join operator of apache/datafusion-comet#8045.

`pr-8045-epyc.md` has q72 with each filter alone and with #8045's join, on another host.
