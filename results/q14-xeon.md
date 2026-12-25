# q14a and q14b allocation failures on the Xeon host

Facts only. Host, slot counts and Spark settings are in `103-queries.md`; build names are defined there and in
`memory-manager-calls.md`. At 64 slots off-heap is 64 GiB, at 128 slots 128 GiB. Times are seconds of wall time. Dates and
times are UTC.

## Comet 1.2.0 at 64 slots (103-query run, 2026-12-24)

Comet 1.2.0 failed q14a and q14b in both passes (warm-up and timed). The full error of the q14a warm-up failure
(TID 35101):

```
CometNativeException: Additional allocation failed for ExternalSorterMerge[0] with top memory consumers (across reservations) as:
  ExternalSorterMerge[0]#71390(can spill: false) consumed 1023.9 MB, peak 1023.9 MB,
  ExternalSorter[0]#71387(can spill: true) consumed 7.2 KB, peak 283.5 KB,
  ExternalSorter[0]#71389(can spill: true) consumed 0.0 B, peak 687.7 MB,
  SMJStream[0]#71391(can spill: false) consumed 0.0 B, peak 0.0 B.
Error: Failed to acquire 98304 bytes plus 0 bytes overcommitted, only got 79401 bytes. Reserved: 1073662423 bytes
```

The four failures:

| Query and pass | Stage, task index (TID) | Requested | Granted | Reserved | Seconds until the query failed |
| --- | --- | ---: | ---: | ---: | ---: |
| q14a warm-up | stage 398, task 52 (35101) | 98,304 B | 79,401 B | 1,073,662,423 B | 23.1 |
| q14b warm-up | stage 420, task 52 (37730) | 237,648 B | 125,856 B | 1,073,615,968 B | 24.1 |
| q14a timed | stage 3252, task 52 (213347) | 237,648 B | 159,822 B | 1,073,582,002 B | 20.6 |
| q14b timed | stage 3274, task 52 (215972) | 30,791 B | 742 B | 1,073,741,082 B | 25.1 |

- In all four, the consumer list is the same: ExternalSorterMerge[0] (can spill: false) consumed and peaked at
  1023.8–1024.0 MB; one ExternalSorter[0] consumed 7.2 KB with a peak of 283.5 KB; another ExternalSorter[0] consumed
  0.0 B with a peak of 687.7 MB; SMJStream[0] (can spill: false) consumed 0.0 B with a peak of 0.0 B.
- In all four, Reserved plus the granted bytes equals 1,073,741,824 bytes (1 GiB).
- Every failure is task index 52 of its stage. The stage has 69 planned tasks. Task 52 reads 29,529,746 rows, the
  most of any task; the median task reads about 9.75 million. The second-largest task, index 4 (28,138,313 rows),
  succeeded in all four executions.
- The failed stages 398 and 420 updated the metrics of three plan nodes: CometExchange, CometSort and
  CometSortMergeJoin.
- Spark stopped each query with `[STAGE_MATERIALIZATION_MULTIPLE_FAILURES]`: 6 failures for the q14a warm-up, 4 for
  each of the other three.
- Tasks of that stage running at the same time, estimated from task start and end times (timestamp granularity can
  add a few): about 64–74 at 64 slots and 129–130 at 128 slots.

The same two queries in the other builds of the 103-query runs:

| Build | Slots | Off-heap | q14a | q14b |
| --- | ---: | ---: | --- | --- |
| Comet 1.2.0 | 128 | 128 GiB | both passes succeeded (62.9 s, 66.3 s) | both passes succeeded (62.2 s, 62.4 s) |
| Comet main | 64 | 64 GiB | both passes succeeded | both passes succeeded |
| join filters | 64 | 64 GiB | both passes succeeded | both passes succeeded |
| Comet 1.2.0 | 64 | 64 GiB | both passes failed | both passes failed |

Every successful pass in this table is `exact` against Spark (`103-queries.md`).

## Task sizes in that stage

Rows per task, from the Spark event logs of the 103-query runs:

| Build | Slots | Planned tasks | Median rows per task | Largest task |
| --- | ---: | ---: | ---: | --- |
| Comet 1.2.0 | 64 | 69 | about 9.75M | 29,529,746 rows (index 52), failed in all four executions |
| join filters | 64 | 69 | 9,752,712 | 29,529,746 rows, succeeded in all four executions |
| Comet 1.2.0 | 128 | 140 | 4,188,115 | 25,349,120 rows (index 104), succeeded in all four executions |

Peak off-heap execution memory per task in that stage ("Peak Off Heap Execution Memory" in the event log). Comet
1.2.0's stage failed in all four executions at 64 slots, so its peaks come from failed tasks and are not listed.
Comet main's event log at 64 slots was not kept.

| Build | Slots | Executions | Tasks | Largest task peak | Second largest | Tasks at 0.9 GiB or more | Result |
| --- | ---: | --- | ---: | ---: | ---: | ---: | --- |
| join filters | 64 | q14a and q14b, both passes | 69 | 1101.1 MiB (1.075 GiB) | 1022.6 MiB | 2 | all succeeded |
| chunks v1, 8 MiB | 64 | q14b timed pass | 69 | 1102.9 MiB (1.077 GiB) | 1029.9 MiB | 3 | succeeded |
| chunks v1, 8 MiB | 64 | the other three | 69 | — | — | — | failed (57–59 tasks failed or killed) |
| join filters | 128 | q14a and q14b, both passes | 140 | 991.8 MiB (0.969 GiB) | 901.0 MiB | 1 | all succeeded |
| chunks v1, 8 MiB | 128 | q14a and q14b, both passes | 140 | 998.6 MiB (0.975 GiB) | 902.2 MiB | 1 | all succeeded |

## chunks v1, 8 MiB at 64 slots (103-query run, 2026-12-24)

- q14a failed in both passes (17.2 s and 16.8 s). q14b failed in the warm-up pass (19.2 s). q14b's timed pass
  succeeded and was `exact` (43.6 s).
- Each failure was "Additional allocation failed for ExternalSorterMerge[0]". The two failures quoted below had 0
  bytes overcommitted.
- The first failure (q14a warm-up) was stage 397, task index 4 (TID 35035). Its consumers:

| Consumer | Can spill | Consumed | Peak |
| --- | --- | ---: | ---: |
| ExternalSorterMerge[0] | false | 1063.3 MB | 1063.3 MB |
| ExternalSorter[0] | true | 11.1 MB | 645.6 MB |
| ExternalSorter[0] | true | 6.5 KB | 272.5 KB |
| SMJStream[0] | true | 0.0 B | 0.0 B |

- Requested / granted / Reserved: 31,778 / 25,636 / 1,126,523,162 bytes in that failure, and 53,290 / 51,186 /
  1,090,734,159 bytes in the q14a timed-pass failure that the run summary quotes. Reserved plus granted is 64 GiB ÷ 61 and
  64 GiB ÷ 63, rounded down to whole bytes.
- At 128 slots, chunks v1 8 MiB passed both queries in both passes (`103-queries.md`).

## Interleaved q14 runs with chunks, 64 slots (2026-12-24)

Two runs, q14a and q14b only. Each JVM ran one warm-up and one timed pass of each query (four executions). The runner
ends a JVM at its first failed execution.

- A JVM counts as failed when it ended that way and its Spark log contains "Additional allocation failed for
  ExternalSorterMerge".
- A JVM counts as successful when all four executions finished and each equals Spark's result.
- No JVM fell in neither group, and no JVM was excluded.
- In the interleaved tables, N is the whole number with Reserved + granted = 64 GiB ÷ N, rounded down to whole bytes.

Builds: chunks v1 with chunk 0, chunks v1 with 8 MiB or 64 MiB, and chunks with 8 MiB.

In the run tables, "Finished before the failure" lists the times the driver printed in the Spark log for the
executions that ended before the failure. A failed JVM records no query results, so those executions were not
compared with Spark's.

Both runs together:

| Build | Failed JVMs |
| --- | --- |
| chunks v1, chunk 0 | 0 of 8 |
| chunks v1, 8 MiB | 2 of 4 |
| chunks, 8 MiB | 3 of 8 |
| chunks v1, 64 MiB | 2 of 4 |

### First run (16:14–16:54)

| JVM | Build | Result | Finished before the failure | Failed at | Reserved + granted (bytes) | N | ExternalSorterMerge[0] in the error |
| --- | --- | --- | --- | --- | ---: | ---: | ---: |
| 1 | chunks v1, 8 MiB | succeeded | | | | | |
| 2 | chunks v1, chunk 0 | succeeded | | | | | |
| 3 | chunks, 8 MiB | failed | q14a warm-up 49 s, q14b warm-up 42 s | q14a timed; stage 122, task 4 | 1,090,785,345 | 63 | 1015.0 MB |
| 4 | chunks, 8 MiB | succeeded | | | | | |
| 5 | chunks v1, chunk 0 | succeeded | | | | | |
| 6 | chunks v1, 8 MiB | failed | q14a warm-up 48 s, q14b warm-up 43 s, q14a timed 44 s | q14b timed; stage 183, task 4 | 1,126,548,798 | 61 | 1063.3 MB |
| 7 | chunks v1, 8 MiB | succeeded | | | | | |
| 8 | chunks v1, chunk 0 | succeeded | | | | | |
| 9 | chunks, 8 MiB | failed | q14a warm-up 48 s, q14b warm-up 42 s | q14a timed; stage 122, task 4 | 1,108,378,657 | 62 | 1038.7 MB |
| 10 | chunks, 8 MiB | succeeded | | | | | |
| 11 | chunks v1, chunk 0 | succeeded | | | | | |
| 12 | chunks v1, 8 MiB | failed | q14a warm-up 49 s | q14b warm-up; stage 77, task 4 | 1,145,324,612 | 60 | 1088.6 MB |

- Every failure: "Additional allocation failed for ExternalSorterMerge[0]", 0 bytes overcommitted. In the same task,
  ExternalSorter's peak was 645.6 MB and SMJStream held 0 B.
- The 8 successful JVMs passed every check.
- JVM durations: about 4.7–4.8 minutes for each chunk 0 JVM, about 3.1 minutes for each successful 8 MiB JVM.
- The rule, written before this run: "chunks make q14 fail" if chunk 0 has 0 of 4 failed and the two 8 MiB builds
  together at least 6 of 8; "at the edge with or without chunks" if chunk 0 has at least 1 failed and the 8 MiB builds
  at least 1; "not reproduced" if the 8 MiB builds have 0 failed; otherwise "partial". Outcome: partial (chunk 0 0 of
  4, chunks v1 8 MiB 2 of 4, chunks 8 MiB 2 of 4).

### Second run (17:53–18:35)

| JVM | Build | Result | Finished before the failure | Failed at | Reserved + granted (bytes) | N | ExternalSorterMerge[0] in the error |
| --- | --- | --- | --- | --- | ---: | ---: | ---: |
| 1 | chunks, 8 MiB | succeeded | | | | | |
| 2 | chunks v1, chunk 0 | succeeded | | | | | |
| 3 | chunks v1, 64 MiB | succeeded | | | | | |
| 4 | chunks v1, 64 MiB | failed | q14a warm-up 48.6 s, q14b warm-up 42.9 s | q14a timed; stage 122, task 4 | 1,108,378,657 | 62 | 1038.7 MB |
| 5 | chunks v1, chunk 0 | succeeded | | | | | |
| 6 | chunks, 8 MiB | succeeded | | | | | |
| 7 | chunks, 8 MiB | succeeded | | | | | |
| 8 | chunks v1, chunk 0 | succeeded | | | | | |
| 9 | chunks v1, 64 MiB | succeeded | | | | | |
| 10 | chunks v1, 64 MiB | failed | q14a warm-up 48.8 s, q14b warm-up 42.9 s | q14a timed; stage 122, task 4 | 1,090,785,345 | 63 | 1015.0 MB |
| 11 | chunks v1, chunk 0 | succeeded | | | | | |
| 12 | chunks, 8 MiB | failed | q14a warm-up 48.9 s, q14b warm-up 42.9 s, q14a timed 42.0 s | q14b timed; stage 183, task 4 | 1,108,378,657 | 62 | 1038.7 MB |

- Every failure: "Additional allocation failed for ExternalSorterMerge[0]", 0 bytes overcommitted, ExternalSorterMerge
  can spill: false.
- All 12 JVMs ended before the run's deadline. The 9 successful JVMs passed every check, and every execution in them
  equals Spark's result.
- Timed pass in the successful JVMs:

| Build | q14a | q14b |
| --- | --- | --- |
| chunks, 8 MiB | 41.8–42.1 s | 41.4–42.0 s |
| chunks v1, 64 MiB | 42.5–42.9 s | 41.9–42.2 s |
| chunks v1, chunk 0 | 64.5–66.7 s | 64.4–65.6 s |

- JVM durations: about 3.1 minutes for each successful chunks 8 MiB and chunks v1 64 MiB JVM, 4.7–4.8 minutes for
  each chunk 0 JVM.
- The rules, written before this run. The decision to pool chunks 8 MiB over both runs was made after the first run's
  results were known.
  - chunks 8 MiB against chunk 0, both runs pooled: "raises the failure rate" if chunk 0 has 0 failed in total and
    chunks 8 MiB has at least 6 JVMs counted and at least half failed; "no sign" if the chunks 8 MiB failure share is at
    most the chunk 0 share plus 0.125; otherwise "unclear". Outcome: unclear (3 of 8 against 0 of 8).
  - chunk size, this run only: a dose-response if chunks v1 64 MiB has at least 2 JVMs counted and all failed; no
    dose-response if at least 2 are counted and the failure share is at most 0.5; otherwise unclear. Outcome: no
    dose-response (2 of 4).
