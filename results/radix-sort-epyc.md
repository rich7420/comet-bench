# Radix sort and combined batches in Comet's sorts on the EPYC host

Facts only, 29 December 2026 (UTC). Times are seconds of wall time, `spark.sql` through `collect()`; percentages are
ratio − 1. These are not TPC-DS benchmark results (see `../NOTICE`).

## What was compared

One build of Comet main `8af7727f5` (DataFusion 56.0.0) with `arrow_row::radix` from
[apache/arrow-rs#9683](https://github.com/apache/arrow-rs/pull/9683) at `f693cddd9`, and two switches in DataFusion's
in-memory sort. Both only touch sorts by two or more keys.

| Name | Sorting a run | Runs |
| --- | --- | --- |
| Today | `lexsort_to_indices` | one per input batch |
| Radix | row encoding + `radix_sort_to_indices` | one per input batch |
| Combined | `lexsort_to_indices` | batches combined up to 1 MiB of reservation, as DataFusion does for one key |
| Both | row encoding + `radix_sort_to_indices` | as Combined |

"Combined" is not [apache/datafusion#26931](https://github.com/apache/datafusion/pull/26931), which combines batches until a
run has at least `batch_size` rows (8,192 here). That code was not run. In the synthetic `SortExec` test at the end of this
page, 1 MiB holds about 12,500 rows with q93's columns and 18,800 with q50's. The radix sort's scratch memory is not
reserved in this build. The switches are in `../patches/radix-sort.patch`, and `../patches/README.md` says how to build it.

## TPC-DS q50 and q93 at SF1000

AMD EPYC 9575F, 32 cores / 64 threads of one socket, 64 tasks at a time, 1,024 shuffle partitions, AQE on. Both queries sort
by several keys below sort-merge joins. A shuffle partition of `store_sales` arrives in 775 shuffle blocks of about 3,500
rows. The order was Today, Radix, Combined, Both, then the same backwards, each in a fresh Spark application with one
warm-up pass and two timed passes. Every result, warm-ups included, equals Spark's, and no sort spilled.

Median of four passes (lowest to highest), change against Today, and in brackets the change in each of the two orders.

### Eight executors with eight cores (`local-cluster[8,8,12288]`), 8 GiB of off-heap memory each

| Build | q50 | | q93 | |
| --- | ---: | --- | ---: | --- |
| Today | 17.6 (17.4 to 17.8) |  | 30.3 (30.2 to 30.5) |  |
| Radix | 17.6 (17.3 to 17.7) | −0.1% [−0.0%, −0.8%] | 30.2 (29.9 to 30.4) | −0.3% [−0.2%, −0.9%] |
| Combined | 16.9 (16.8 to 17.0) | −4.1% [−4.1%, −4.1%] | 27.3 (27.2 to 27.4) | −9.9% [−9.7%, −10.1%] |
| Both | 16.1 (15.9 to 16.4) | −8.5% [−9.1%, −7.7%] | 26.4 (26.2 to 27.0) | −12.9% [−12.3%, −12.9%] |

Adding radix to Combined cut q50's time by 4.6% and q93's by 3.3%. Only q50 cleared 3% in both orders. In two of the
eight applications an executor logged a lost connection to its worker while Spark was shutting down, after the last query.

### One JVM with 64 tasks, on-heap mode

| Build | q50 | | q93 | |
| --- | ---: | --- | ---: | --- |
| Today | 17.7 (17.5 to 18.7) |  | 30.5 (30.3 to 31.4) |  |
| Radix | 18.1 (17.7 to 18.4) | +2.3% [−0.9%, +2.7%] | 30.8 (30.2 to 31.3) | +1.0% [+0.0%, +0.5%] |
| Combined | 16.8 (16.3 to 17.1) | −5.5% [−8.1%, −5.3%] | 27.3 (27.1 to 27.6) | −10.6% [−10.4%, −11.6%] |
| Both | 16.3 (15.9 to 16.5) | −7.9% [−9.4%, −9.1%] | 27.2 (27.0 to 27.3) | −11.0% [−11.0%, −12.0%] |

### One JVM with 64 tasks, 64 GiB of off-heap memory

| Build | q50 | | q93 | |
| --- | ---: | --- | ---: | --- |
| Today | 34.0 (29.8 to 36.3) |  | 41.1 (39.5 to 42.6) |  |
| Radix | 36.2 (35.5 to 37.0) | +6.6% [+0.1%, +17.5%] | 42.2 (41.6 to 42.6) | +2.8% [−0.9%, +6.5%] |
| Combined | 21.1 (20.4 to 22.2) | −37.9% [−42.5%, −29.9%] | 34.8 (34.4 to 37.7) | −15.2% [−18.1%, −9.0%] |
| Both | 21.8 (20.8 to 22.1) | −35.7% [−41.3%, −28.4%] | 34.9 (34.1 to 35.4) | −15.0% [−18.1%, −12.0%] |

In on-heap mode Comet's memory pool never calls Spark's memory manager. That mode is for Spark's own tests, not for
production. In one JVM with 64 tasks and off-heap memory, thread dumps every 1.5 s of a q50 pass found 27.6 of 65 task threads
waiting for that manager's lock on average with Today, and 19.6 with Combined. `memory-manager-calls.md` has more on it.

## How large should a run be?

One shuffle partition through DataFusion's `SortExec`: 2.8 million generated rows in 900 batches of about 3,125,
mimicking a shuffle of `store_sales`. 16 partitions at a time on 8 cores / 16 threads, four such
groups busy. Nanoseconds per row are wall time × 16 divided by all rows, mean over two placements on different cores (four
for one batch per run with integer keys in session 1). The warm-up output of every variant was sorted and had the same
checksum for each set of keys. The two sessions were 100 minutes apart. Compare within a session: q50's numbers moved by
about 15% between them.

| Keys | Session | Rows per run | lexsort | radix |
| --- | ---: | ---: | ---: | ---: |
| (INT, BIGINT), q93's | 1 | 3,125 (one batch) | 292 | 269 |
|  | 1 | 12,500 | 254 | 229 |
|  | 1 | 56,000 | 252 | 219 |
|  | 1 | 225,000 | 260 | 211 |
|  | 1 | 899,000 | 361 | 219 |
|  | 1 | all 2.8 million | 418 | 213 |
|  | 2 | 3,125 (one batch) | 294 | 269 |
|  | 2 | 9,400 | 244 | 222 |
| (BIGINT, INT, INT), q50's, almost in order | 1 | 3,125 (one batch) | 165 | 139 |
|  | 1 | 18,800 | 140 | 110 |
|  | 1 | 81,000 | 146 | 111 |
|  | 1 | 331,000 | 144 | 128 |
|  | 1 | 1,327,000 | 149 | 154 |
|  | 1 | all 2.8 million | 139 | 175 |
|  | 2 | 3,125 (one batch) | 139 | 112 |
|  | 2 | 9,400 | 136 | 111 |
| two strings and an INT | 1 | 3,125 (one batch) | 605 | 508 |
|  | 1 | 141,000 | 838 | 427 |
|  | 2 | 3,125 (one batch) | 571 | 527 |
|  | 2 | 9,400 | 485 | 384 |
|  | 2 | 34,000 | 548 | 409 |
|  | 2 | 569,000 | 1242 | 458 |

DataFusion closes a run by bytes, so the sizes were set as 1, 4, 16, 64 and 256 MiB of reservation, about twice the data, and
the 9,400 rows (three batches, what "at least 8,192 rows" gives here) as 768 KiB, 512 KiB and 1,200 KiB. The table has the rows
of a typical run. These are calculated from the generated batches. The runs weren't logged. The program is
`../patches/radix-sort-exp.rs`, an example for Comet's `native/operators/examples/`.
