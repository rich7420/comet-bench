# Calls into Spark's memory manager on the Xeon host

Facts only. Host, slot counts and Spark settings are in `103-queries.md`. Times are seconds of wall time from
`spark.sql` to the end of `collect()`. Percentages are ratio − 1. Dates and times are UTC.

## Builds and counters

- **join filters**: Comet at commit `d30f5a871` (our `bench` Cargo profile) plus our native join-filter patch.
- **chunks v1**: join filters plus the first chunked-reservation patch. The chunk size comes from
  `COMET_MEMORY_CHUNK_BYTES`: chunk 0 (unset) or 8 MiB on this page.
- **chunks**: join filters plus the final chunked-reservation patch, which hands its chunks back to Spark once the
  pool has returned everything it took. Chunk size 8 MiB.
- **join filters, on-heap**: the join filters build with `spark.memory.offHeap.enabled=false` and
  `spark.comet.exec.onHeap.enabled=true`.
- The chunks v1 and chunks builds print one line per task with the number of acquire and release calls into Spark's
  memory manager, the time spent in those calls, and the task's lifetime. "Share of task time in Spark calls" below
  is the time in those calls summed over tasks, divided by the task lifetimes summed over tasks.
- A "profiled" JVM ran with async-profiler attached and ran one pass of its queries. Profiled JVMs are not used for
  time comparisons.

## q17 and q75 under async-profiler (2026-12-24)

Build: chunks v1, chunk 0, profiled. For q17, async-profiler ran in wall mode at 20 ms plus lock mode, which records
waits of 100 µs or more. One JVM per slot count and query, one timed pass, no warm-up. q17 ran at 128 slots from
10:26 and at 64 slots from 10:30; q75 at 128 slots from 11:01 and at 64 slots from 11:13. Correctness: q17 equals
Spark's result in all 1,200 cells at each slot count, and q75 in all 1,000 cells at each slot count.

| q17 | 128 slots | 64 slots |
| --- | ---: | ---: |
| Wall time with the profiler (query window in the profile analysis) | 240.5 s | 178.9 s |
| Timed pass without the profiler (join filters, 103-query runs) | 48.81 s | 36.50 s |
| Tasks | 2,014 | 1,875 |
| Spark acquires per task | 1,957.3 | 1,983.5 |
| Spark releases per task | 1,941.8 | 1,967.8 |
| Spark acquires, all tasks | 3,941,960 | 3,719,053 |
| Time in Spark calls per task | 12,407.8 ms | 5,035.7 ms |
| Share of task time in Spark calls | 0.8870 | 0.8802 |
| Longest single Spark call | 87.2 ms | 37.4 ms |
| Lock wait, sum over threads (waits of 100 µs or more) | 25,888.65 s | 9,430.15 s |
| Mean number of threads waiting | 107.64 | 52.70 |
| Lock wait with `CometTaskMemoryManager` on the stack | 24,773.95 s | 9,293.77 s |
| Lock wait on the `UnifiedMemoryManager` monitor | 24,776.378 s | 9,294.189 s |

- With the profiler, q17 took 4.9 times as long as without it, at both slot counts. The comparison times come from
  another build (join filters) and other runs (the 103-query runs).
- Every count, time and share in this section was measured with the profiler attached.

Wall samples, share of each thread group's samples, q17:

| Thread group | Top of stack | 128 slots | 64 slots |
| --- | --- | ---: | ---: |
| Task threads | waiting for the monitor in `UnifiedMemoryManager.acquireExecutionMemory` | 45.7% | 47.5% |
| Task threads | waiting for the monitor in `MemoryManager.releaseExecutionMemory` | 27.5% | 28.9% |
| Task threads | tokio park | 14.2% | 9.3% |
| Tokio threads | syscall (futex) in `CometFairMemoryPool` | 51.5% | 22.3% |
| Tokio threads | `park_condvar` (idle) | 32.0% | 58.0% |
| Tokio threads | waiting in `MemoryManager.releaseExecutionMemory` | 6.9% | 4.3% |

The two monitor waits of the task threads add up to 73.2% of task-thread samples at 128 slots and 76.4% at 64 slots.

| q75 | 128 slots | 64 slots |
| --- | ---: | ---: |
| Wall time with the profiler (timed pass) | 731.26 s | 586.55 s |
| Timed pass without the profiler (join filters, 103-query runs) | 174.6 s | 139.3 s |
| Tasks | 5,914 | 5,666 |
| Spark acquires, all tasks | 13,211,499 | 13,201,966 |
| Spark releases, all tasks | 11,885,352 | 11,878,282 |
| Spark acquires per task | 2,234 | 2,330 |
| Share of task time in Spark calls | 0.8764 | 0.8873 |
| Longest single Spark call | 77.6 ms | 38.6 ms |

## join filters against chunks v1, interleaved, q72, q95 and q50

### 64 slots (2026-12-24, 14:25–15:07)

Six JVMs in the order below, one warm-up and three timed passes per unprofiled JVM. A JVM's value is the median of
its timed passes. All 54 query results equal Spark's (18,054 numeric cells compared, 0 different). Every check passed
in all six JVMs, `no_leak` included.

| JVM | Build | q72 | q95 | q50 | Spark acquires per task | Share of task time in Spark calls |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | chunks v1, chunk 0, profiled | 100.71 | 230.17 | 186.45 | 1,994.6 | 0.8471 |
| 2 | join filters | 37.59 | 50.99 | 49.86 | no counters | no counters |
| 3 | chunks v1, 8 MiB | 25.14 | 15.59 | 24.70 | 13.24 | 0.0022 |
| 4 | chunks v1, 8 MiB | 25.17 | 15.48 | 24.72 | 13.24 | 0.0023 |
| 5 | join filters | 35.80 | 48.85 | 48.94 | no counters | no counters |
| 6 | chunks v1, 8 MiB, profiled | 32.76 | 29.00 | 113.46 | 13.25 | 0.0007 |

Means of the two unprofiled JVMs: join filters 36.69 / 49.92 / 49.40, chunks v1 8 MiB 25.16 / 15.53 / 24.71 (q72 /
q95 / q50). chunks v1 8 MiB against join filters: q72 −31.44%, q95 −68.88%, q50 −49.98%.

### 128 slots (2026-12-24, 11:37–12:34)

Same order of builds and same passes as at 64 slots. All query results equal Spark's. In both unprofiled chunks v1
8 MiB JVMs, `no_leak` was false: the Spark logs have 8 and 1 "Managed memory leak" lines, of 14.3–14.7 MB each.
Every other check passed in all six JVMs.

Means of the two unprofiled JVMs (q72 / q95 / q50): join filters 52.41 / 91.97 / 86.42, chunks v1 8 MiB
23.49 / 18.13 / 25.93.

The two profiled JVMs, per query:

| | q72, chunk 0 | q72, 8 MiB | q95, chunk 0 | q95, 8 MiB | q50, chunk 0 | q50, 8 MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Spark acquires per task | 1,280.0 | 4.5 | 4,314.1 | 12.9 | 1,353.0 | 17.5 |
| Share of task time in Spark calls | 0.7928 | 0.0014 | 0.9336 | 0.0012 | 0.7558 | 0.0006 |

### 128 slots against 64 slots, these two runs

Mean at 128 slots divided by mean at 64 slots. The two runs are separate sessions on the same day.

| Build | q72 | q95 | q50 | Sum of the three |
| --- | ---: | ---: | ---: | ---: |
| join filters | 1.428 | 1.842 | 1.749 | 1.697 |
| chunks v1, 8 MiB | 0.934 | 1.167 | 1.049 | 1.033 |

### q17 at 128 slots, with the on-heap build (2026-12-24, 11:23–11:37)

Order: join filters, chunks v1 8 MiB, join filters on-heap, join filters on-heap, chunks v1 8 MiB, join filters. One
warm-up and three timed passes per JVM. All 24 results equal Spark's (28,800 numeric cells compared, 0 different).
Every check passed in all six JVMs.

| Build | Two JVMs (medians) | Mean | Against join filters |
| --- | --- | ---: | ---: |
| join filters | 72.27, 58.53 | 65.40 | — |
| chunks v1, 8 MiB | 13.60, 13.92 | 13.76 | −78.96% |
| join filters, on-heap | 13.94, 12.93 | 13.43 | −79.46% |

Each chunks v1 8 MiB JVM made 15,610 Spark acquires over 8,059 tasks, about 1.9 per task. The profiled chunks v1
chunk 0 JVM above made 1,957.3 per q17 task at 128 slots (another run, with the profiler attached).

## Counters in the 103-query runs of chunks v1, 8 MiB

One JVM per slot count, 103 queries, one warm-up and one timed pass (see `103-queries.md` for times and correctness).

| | 128 slots (2026-12-24, 13:19–14:04) | 64 slots (2026-12-24, 15:07–15:52) |
| --- | ---: | ---: |
| Tasks | 404,475 | 361,925 |
| Spark acquires, all tasks | 1,829,479 | 1,757,576 |
| Share of task time in Spark calls | 0.00283 | 0.00097 |
| Longest single Spark call | 444.472 ms | 389.93 ms |
| "Managed memory leak" lines in the Spark log | 32 | 0 |

## chunks v1 against chunks, interleaved (2026-12-24, 14:04–14:25)

128 slots, q72, q95 and q50, one warm-up and three timed passes per JVM. The Spark reference is a Spark JVM from the
first q72/q95/q50 runs at 128 slots (2026-12-23). All query results of the four JVMs equal Spark's. `no_leak` was
false in the second chunks v1 JVM and true in the other three. Every other check passed in all four JVMs.

| JVM | Build | q72 | q95 | q50 | "Managed memory leak" lines |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | chunks v1, 8 MiB | 23.62 | 18.28 | 25.63 | 0 |
| 2 | chunks, 8 MiB | 23.49 | 18.11 | 25.59 | 0 |
| 3 | chunks, 8 MiB | 23.80 | 18.47 | 25.70 | 0 |
| 4 | chunks v1, 8 MiB | 23.80 | 18.13 | 25.78 | 7 |

- Mean of chunks against mean of chunks v1: q72 −0.28%, q95 +0.47%, q50 −0.23%.
- Spark acquires per task, all three queries: chunks v1 12.52 and 12.52, chunks 12.78 and 12.78. Share of task time
  in Spark calls: chunks v1 0.0095 and 0.0106, chunks 0.0103 and 0.0129.
- The rules, written before any data of the chunks build existed: (1) the leak is fixed if both chunks JVMs have
  `no_leak` and the counter check true and results equal to Spark's; (2) speed is unchanged if, per query, the mean
  of chunks is within ±5% of the mean of chunks v1; (3) report Spark acquires per task. Outcome: (1) true; (2) all
  three queries within ±5%.
- The chunks build also ran in the build-profile run at 64 slots (`build-profile-xeon.md`) and in the q14 runs at 64
  slots (`q14-xeon.md`). Every chunks JVM there that finished its queries had `no_leak` true.

## 128 slots against 64 slots, 102 queries

Totals of the timed pass over the 102 queries where chunks v1 8 MiB, Spark and join filters succeeded at both slot
counts. Correctness is in `103-queries.md` (q65 `DIFF` in every build, Spark included; every other query in this set
`exact`).

| Build | 128 total | 64 total | 128/64 total | 128/64 geomean |
| --- | ---: | ---: | ---: | ---: |
| Spark | 3114.5 | 3168.1 | 0.983 | 0.945 |
| join filters | 3069.5 | 2391.6 | 1.283 | 1.199 |
| chunks v1, 8 MiB | 1299.3 | 1338.9 | 0.970 | 0.981 |

- Every ratio compares separate sessions. Spark and join filters: the 128-slot 103-query run (2026-12-23 to
  2026-12-24) against the 64-slot one (2026-12-24, morning). chunks v1 8 MiB: two runs on 2026-12-24 afternoon.
- The rule, written before the chunks v1 103-query runs: the 128-slot slowdown counts as fixed if the 128/64 total of
  chunks v1 8 MiB is at most 1.05, as partly fixed between 1.05 and 1.20, and as not fixed at 1.20 or more. Outcome:
  fixed (0.970).
