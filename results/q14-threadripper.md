# q14a and q14b at 64 slots: pool logging and off-heap series (Threadripper host)

Facts only. These runs used the Threadripper host (`docs/reproducibility.md`, Hardware), not the Xeon host of the
103-query runs. Times are seconds of wall time, `spark.sql`
through `collect()`. These are not TPC-DS benchmark results (see `../NOTICE`).

## Setup

- Host, software, data and runner as in `build-profile-threadripper.md`, Setup.
- 64 slots: `local[64]` on CPUs 0–63, driver 96 GiB. The off-heap size (`spark.memory.offHeap.size`) was set per
  session: 64, 63, 54 and 46 GiB. The other settings are those in `docs/reproducibility.md`.
- Queries q14a, then q14b. Each JVM ran 1 warm-up pass and 1 timed pass.
- Builds, all with the `bench` Cargo profile (`build-profile-threadripper.md`, Builds):
  - Spark: Spark 4.1.4 without Comet (64 GiB session only).
  - chunks, chunk 0 + pool logging: Comet main + our native join-filter patch + our chunked-reservation patch, with
    `COMET_MEMORY_CHUNK_BYTES` unset (chunk size 0), plus pool logging.
  - chunks, 8 MiB + pool logging: the same jar with `COMET_MEMORY_CHUNK_BYTES=8388608`.
  - Comet main: `d30f5a871` without patches and without pool logging (46 GiB session only).
- Pool logging is our instrumentation, not part of any proposal. It is the chunks jar with its two
  `CometTaskMemoryManager` classes replaced by an instrumented copy, compiled on this host with `javac --release 17`.
  The native library is the chunks build's. The build script asserted that every other jar entry was unchanged.
- A JVM counts as failed when it ends `failed` and its Spark log contains
  `Additional allocation failed for ExternalSorterMerge`. A JVM ends at its first failed query. A failed JVM has no
  recorded query results or times.
- Correctness reference: the timed results of the Spark JVM in the 64 GiB session.

In the tables below, "chunk 0" and "8 MiB" are the two pool-logging builds. JVMs are numbered in run order from 0.

## Sessions

| Off-heap | Date (UTC) | Time (UTC) | JVM order |
| --- | --- | --- | --- |
| 64 GiB | 2026-12-24 | 20:41:56 to 21:05:53 | Spark, chunk 0, 8 MiB, 8 MiB, chunk 0, 8 MiB, chunk 0, chunk 0, 8 MiB |
| 63 GiB | 2026-12-24 | 22:31:15 to 22:50:26 | chunk 0, 8 MiB, 8 MiB, chunk 0, 8 MiB, chunk 0, chunk 0, 8 MiB |
| 54 GiB | 2026-12-25 | 00:25:35 to 00:47:06 | chunk 0, 8 MiB, 8 MiB, chunk 0, 8 MiB, chunk 0, chunk 0, 8 MiB, 8 MiB, chunk 0, chunk 0, 8 MiB |
| 46 GiB | 2026-12-25 | 00:58:52 to 01:02:27 | chunk 0, Comet main, Comet main, chunk 0, Comet main, chunk 0, chunk 0, Comet main |

Every JVM started after the host passed the idle gate of `docs/method.md`, with no processes of other users.

## What the pool logging records

Each log line records the following. The pool fields (n to free bytes) are read under Spark's memory manager lock.

- the task id and stage, the bytes requested and granted, and the bytes the task holds through Comet after the grant
  ("held");
- n: the number of tasks that Spark counts in the off-heap execution pool;
- le8, le16, le64: how many of those n tasks hold at most 8, 16 and 64 MiB;
- the sum and the maximum of their holdings, the execution pool's current size and its free bytes.

A task writes a line in two cases:

- On every short grant, where Spark grants less than requested. The cap is 200 lines per task memory manager; no
  JVM wrote more than 135.
- Each time its holding crosses the next 32 MiB mark at or above 512 MiB. A grant that passes several marks writes
  one line.

The execution pool size in the lines was 34,359,738,368 bytes (32 GiB) at 64 GiB off-heap and 33,822,867,456 bytes at
63 GiB. Spark's `maxPoolSize` is not logged.

## Largest q14 task at 64 GiB

Spark's `Peak Off Heap Execution Memory` task metric, from the event logs of the 64 GiB session:

- chunk 0, q14a: the largest task is in stage 16 (warm-up) and stage 122 (timed), 69 tasks each. Its peak is
  1,154,570,770 bytes (1101.1 MiB, 1.0753 GiB). The next-largest q14a stage peaked at 584.6 MiB.
- chunk 0, q14b: 1,154,570,449 bytes.
- 8 MiB, q14a: 1,156,502,371 bytes (1.0771 GiB).

## Active tasks while the largest task grew (64 and 63 GiB)

This measure was fixed before the runs. For each JVM and each pass of q14a and q14b, take the task with the largest
holding and its mark lines at the 19 marks from 512 to 1088 MiB that both builds reached. At each mark, take the
median over the build's lines; then take the median over the 19 marks.

| Off-heap | Build | n | le16 | le64 |
| --- | --- | ---: | ---: | ---: |
| 64 GiB | chunk 0 | 44.0 | 0.0 | 1.0 |
| 64 GiB | 8 MiB | 60.5 | 0.0 | 0.0 |
| 63 GiB | chunk 0 | 44.0 | 0.0 | 1.0 |
| 63 GiB | 8 MiB | 62.0 | 0.0 | 0.0 |

Differences, 8 MiB minus chunk 0: at 64 GiB, n +16.5, le16 0, n − le64 +17.5; at 63 GiB, n +18.0, le16 0,
n − le64 +19.0.

The rule written before the runs had two branches. The plan marks it as exploratory.

- More counted tasks that hold little: the le16 difference is at least 4, and is at least half the n difference.
- More counted tasks that hold over 64 MiB: the le16 difference is below 2, and the n − le64 difference is at least
  half the n difference.
- If neither holds: not separable.

Outcome in both sessions: the second branch.

Described after the data, 64 GiB session: at the last three marks (about 1024 to 1094 MiB), n for the largest task
was 33–40 in the chunk 0 JVMs and 48–60 in the 8 MiB JVMs. The highest was in JVM 5 (chunks, 8 MiB + pool logging),
timed q14a: n = 60 at 1030.6 and 1062.6 MiB, and n = 57 at 1094.6 MiB.

## Headroom under a per-task cap (computed after the data)

These numbers take the cap as off-heap ÷ n. That assumes Spark's `maxPoolSize` equals the whole off-heap, with no
storage memory in use; `maxPoolSize` was not logged. Headroom is cap − held, over all mark lines of all tasks.

At 64 and 63 GiB, every headroom was positive. The smallest per build:

| Off-heap | Build | Smallest headroom (MiB) | JVM | Held (MiB) | n | Cap (MiB) |
| --- | --- | ---: | --- | ---: | ---: | ---: |
| 64 GiB | chunk 0 | 255.9 | all 4 | 768 | 64 | 1024 |
| 64 GiB | 8 MiB | 29.6 | 5 | 1062.6 | 60 | 1092.3 |
| 63 GiB | chunk 0 | 239.9 | all 4 | 768 | 64 | 1008 |
| 63 GiB | 8 MiB | 37.3 | 4 | 1094.5 | 57 | 1131.8 |

Off-heap needed: for each mark line, held × n is the off-heap at which the cap equals the holding. Per JVM, take the
largest value over its mark lines. In the 64 and 63 GiB sessions this was 48.0 GiB in all 8 chunk 0 JVMs (from
lines with held 768 MiB and n = 64) and 58.1 to 62.3 GiB in the 8 MiB JVMs.

## Off-heap series

| Off-heap | chunk 0 failed | 8 MiB failed | Comet main failed |
| --- | --- | --- | --- |
| 64 GiB | 0 of 4 | 0 of 4 | – |
| 63 GiB | 0 of 4 | 0 of 4 | – |
| 54 GiB | 0 of 6 | 6 of 6 | – |
| 46 GiB | 4 of 4 | – | 4 of 4 |

The Spark JVM of the 64 GiB session completed.

Rules, each written before its session:

- 63 GiB, written before the 64 GiB session. Let p be the largest `Peak Off Heap Execution Memory` of any q14a task
  in the chunk 0 JVMs at 64 GiB. If p < 1.077 GiB (the largest task peak of that stage on the Xeon host at 64 slots,
  measured for chunks v1 8 MiB in its q14b timed pass, `q14-xeon.md`; join filters peaked at 1.075 GiB there),
  rerun at floor(64 × p ÷ 1.077 GiB) GiB, so that off-heap ÷ 64 stands to p about as 1 GiB stands to 1.077 GiB.
  p was 1.0753 GiB, which gave 63 GiB. A further session, with more off-heap for a chunks build, was planned only
  if a JVM failed at 64 or 63 GiB. None failed, so it was not run.
- 54 GiB, written at 22:54:29 UTC on 2026-12-24, after the 64 and 63 GiB sessions and before any 54 GiB data. It
  used the needs above and assumed that timing and holdings stay about the same at a smaller off-heap. Prediction:
  8 MiB fails and chunk 0 does not. Supported if at least 4 of 6 8 MiB JVMs fail and at most 1 of 6 chunk 0 JVMs;
  not supported if at most 2 of 6 8 MiB JVMs fail or at least 3 of 6 chunk 0 JVMs; otherwise partly supported.
  Outcome: supported (6 of 6 and 0 of 6).
- 46 GiB, written at 00:55:30 UTC on 2026-12-25, before any 46 GiB data. In all 14 chunk 0 JVMs of the 64, 63 and
  54 GiB sessions, the need of 48.0 GiB came from lines with held 768 MiB at n = 64. With n = 64, 46 GiB gives a cap
  of 736 MiB, below 768 MiB. The rule covers chunk 0 only: at least 3 of 4 fail, supported; at most 1 of 4, not
  supported; 2 of 4, partly supported. Comet main was to be described only. Outcome: supported
  (4 of 4). Comet main also failed in 4 of 4 JVMs.

## Completed runs

64 GiB. All 9 JVMs ended `done`; every result equalled Spark's. No pool-logging line was malformed, and there
were no short-grant lines.

| JVM | Build | q14a, timed | q14b, timed | Pool-logging lines |
| --- | --- | ---: | ---: | ---: |
| 0 | Spark | 70.06 | 67.04 | – |
| 1 | chunk 0 | 38.23 | 37.96 | 816 |
| 2 | 8 MiB | 28.37 | 28.35 | 835 |
| 3 | 8 MiB | 27.90 | 28.28 | 836 |
| 4 | chunk 0 | 34.56 | 36.31 | 816 |
| 5 | 8 MiB | 28.33 | 28.22 | 835 |
| 6 | chunk 0 | 38.48 | 35.87 | 816 |
| 7 | chunk 0 | 34.44 | 34.20 | 816 |
| 8 | 8 MiB | 28.56 | 28.20 | 835 |

63 GiB. All 8 JVMs ended `done`; every result equalled Spark's. There were no short-grant lines.

| JVM | Build | q14a, timed | q14b, timed | Pool-logging lines |
| --- | --- | ---: | ---: | ---: |
| 0 | chunk 0 | 36.83 | 38.43 | 812 |
| 1 | 8 MiB | 28.31 | 28.72 | 830 |
| 2 | 8 MiB | 28.27 | 28.63 | 831 |
| 3 | chunk 0 | 36.09 | 38.50 | 812 |
| 4 | 8 MiB | 28.64 | 28.43 | 832 |
| 5 | chunk 0 | 36.02 | 36.01 | 812 |
| 6 | chunk 0 | 35.79 | 36.00 | 812 |
| 7 | 8 MiB | 28.11 | 28.64 | 833 |

54 GiB: see the next section. The 6 chunk 0 JVMs ended `done` and every result equalled Spark's. Their warm-up
passes took 40.13–42.44 s (q14a) and 36.55–38.19 s (q14b).

46 GiB: no JVM completed.

## 54 GiB, per JVM

The headroom and need columns use mark lines only, which are 32 MiB apart. A failed JVM failed between two marks, so
for it the need is a lower bound and the smallest headroom an upper bound.

| JVM | Build | State | q14a | q14b | Smallest headroom (MiB) | Held (MiB) | n | Need (GiB) | Short-grant lines |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | chunk 0 | done | 36.24 | 38.65 | 95.9 | 768 | 64 | 48.0 | 0 |
| 1 | 8 MiB | failed | – | – | 18.6 | 935 | 58 | 52.9 | 23 |
| 2 | 8 MiB | failed | – | – | 0.6 | 1063 | 52 | 54.0 | 91 |
| 3 | chunk 0 | done | 36.88 | 38.32 | 95.9 | 768 | 64 | 48.0 | 0 |
| 4 | 8 MiB | failed | – | – | 0.4 | 1063 | 52 | 54.0 | 43 |
| 5 | chunk 0 | done | 38.93 | 38.28 | 95.9 | 768 | 64 | 48.0 | 0 |
| 6 | chunk 0 | done | 38.72 | 38.52 | 95.9 | 768 | 64 | 48.0 | 0 |
| 7 | 8 MiB | failed | – | – | 0.5 | 1063 | 52 | 54.0 | 63 |
| 8 | 8 MiB | failed | – | – | 3.3 | 967 | 57 | 53.8 | 135 |
| 9 | chunk 0 | done | 36.34 | 38.21 | 95.9 | 768 | 64 | 48.0 | 0 |
| 10 | chunk 0 | done | 36.44 | 38.30 | 95.9 | 768 | 64 | 48.0 | 0 |
| 11 | 8 MiB | failed | – | – | 21.4 | 1063 | 51 | 52.9 | 56 |

## 54 GiB, short grants

- There were 411 short-grant lines, all in the 6 failed JVMs.
- In every line, held equalled 54 GiB ÷ n to within 0.01 MiB.
- The requests were 8.0 MiB, plus some of 0.06 and 0.09 MiB. The grants were 0 to 5.5 MiB.
- le16 was 0 in every line. le64 was at most 2.
- The execution pool size in these lines was 27.0 to 28.1 GiB.

| JVM | First short grant: TID | n | Held (MiB) | 54 GiB ÷ n (MiB) | Pool free over its short-grant lines (MiB) |
| --- | ---: | ---: | ---: | ---: | --- |
| 1 | 8406 | 58 | 953.4 | 953.4 | 625–667 |
| 2 | 14123 | 63 | 877.7 | 877.7 | 46–2,733 |
| 4 | 8416 | 63 | 877.7 | 877.7 | 0–44 |
| 7 | 2777 | 51 | 1084.2 | 1084.2 | 1,336–1,446 |
| 8 | 8406 | 56 | 987.4 | 987.4 | 1,036–1,883 |
| 11 | 2777 | 51 | 1084.2 | 1084.2 | 1,730–1,763 |

## 54 GiB, where the failures happened

| JVM | Query and pass | Stage | Failed task (TID) | n in the short-grant lines |
| --- | --- | ---: | ---: | --- |
| 7 | q14a warm-up | 16 | 2777 | 51 |
| 11 | q14a warm-up | 16 | 2777 | 51 |
| 1 | q14b warm-up | 77 | 8406 | 58 |
| 4 | q14b warm-up | 77 | 8416 | 63 |
| 8 | q14b warm-up | 77 | 8406 | 56 (two tasks had short grants) |
| 2 | q14a timed | 122 | 14123 | 63 and 53 (two tasks had short grants) |

Each failed JVM's Spark log has this error for its failed task, with different numbers. JVM 7, task 2777:

```
org.apache.comet.CometNativeException: Additional allocation failed for ExternalSorterMerge[0] with top memory consumers (across reservations) as:
  ExternalSorterMerge[0]#4920(can spill: false) consumed 1077.2 MB, peak 1077.2 MB,
  ExternalSorter[0]#4919(can spill: true) consumed 7.0 MB, peak 645.6 MB,
  ExternalSorter[0]#4911(can spill: true) consumed 6.5 KB, peak 272.5 KB,
  SMJStream[0]#4925(can spill: true) consumed 0.0 B, peak 0.0 B.
Error: Failed to acquire 59832 bytes plus 0 bytes overcommitted, only got 42304 bytes. Reserved: 1136860803 bytes
```

## 46 GiB

All 8 JVMs failed in q14a's warm-up pass, in stage 16. The runner recorded each failure 24.4 to 25.1 s after the JVM
started. In every JVM the failed task was TID 2798, task 25 of stage 16. Every Spark log has the
`Additional allocation failed for ExternalSorterMerge[0]` error.

Each chunk 0 JVM wrote one short-grant line, from task 2798 in stage 16. After the failed task, each
chunk 0 JVM also wrote 6 to 26 `COMETPROBE error` lines: the logging code got a
`NullPointerException` because `SparkEnv.get()` returned null. These lines carry no pool values.

| JVM | n | Held (MiB) | 46 GiB ÷ 64 (MiB) | Requested (MiB) | Granted (MiB) | le16 | le64 | Pool free (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | 64 | 736.0 | 736.0 | 0.09 | 0.09 | 0 | 1 | 9,746 |
| 3 | 64 | 736.0 | 736.0 | 0.23 | 0.11 | 0 | 3 | 9,793 |
| 5 | 64 | 736.0 | 736.0 | 0.09 | 0.07 | 1 | 3 | 9,802 |
| 6 | 64 | 736.0 | 736.0 | 0.09 | 0.01 | 1 | 4 | 10,119 |

The pool free column is 9.5 to 9.9 GiB. The execution pool size in these lines was 24,696,061,952 bytes (23 GiB).

Comet main has no pool logging. The error of every JVM reports a "Reserved" value; 46 GiB ÷ 64 is 771,751,936 bytes:

| JVM | Build | Reserved (bytes) |
| --- | --- | ---: |
| 0 | chunk 0 | 771,654,942 |
| 1 | Comet main | 771,714,807 |
| 2 | Comet main | 771,709,060 |
| 3 | chunk 0 | 771,632,645 |
| 4 | Comet main | 771,619,812 |
| 5 | chunk 0 | 771,678,583 |
| 6 | chunk 0 | 771,739,655 |
| 7 | Comet main | 771,732,073 |

JVM 1 (Comet main), task 2798:

```
org.apache.comet.CometNativeException: Additional allocation failed for ExternalSorterMerge[0] with top memory consumers (across reservations) as:
  ExternalSorterMerge[0]#4757(can spill: false) consumed 716.1 MB, peak 716.1 MB,
  ExternalSorter[0]#4756(can spill: true) consumed 19.8 MB, peak 461.0 MB,
  SMJStream[0]#4759(can spill: true) consumed 0.0 B, peak 0.0 B,
  ExternalSorter[0]#4753(can spill: true) consumed 0.0 B, peak 158.2 KB.
Error: Failed to acquire 99328 bytes plus 0 bytes overcommitted, only got 37129 bytes. Reserved: 771714807 bytes
```

## Deviations

- `library_on_data` does not apply on this host (`build-profile-threadripper.md`, Deviations). It was false for every Comet
  JVM that ended `done` (a failed JVM records no checks) and is left out of the validity rule; every other check was
  true for the JVMs that ended `done`.
- Before the class swap, an unmodified `CometTaskMemoryManager` compiled from the `d30f5a871` source was compared with
  the class in the chunks jar using `javap -c -p`. The plan required identical output. The script removed
  constant-pool indices but not the alignment spaces after them, and it reported differing lines (23 pairs in the main
  class, 4 in the inner class). With runs of spaces collapsed, both listings were identical line by line, and both
  class files have major version 61. This was recorded as a deviation before the 64 GiB session, and the q14 runs
  went ahead.
- No host CPU sampling ran during the 64 and 46 GiB sessions.
