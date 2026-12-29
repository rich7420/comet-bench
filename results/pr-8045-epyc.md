# #8045's sort-merge join on the EPYC host

Facts only. These runs measured apache/datafusion-comet#8045 (Comet's own sort-merge join, which contains #7895) and
the changes suggested in its review and in #7895's, on 28 and 29 December 2026 (UTC). Times are seconds of wall time, `spark.sql` through
`collect()`; percentages are ratio − 1. These are not TPC-DS benchmark results (see `../NOTICE`).

## Setup

- AMD EPYC 9575F, 32 cores / 64 threads of one socket, `local[64]`. Spark 4.1.4, Iceberg 1.11.0, driver 96 GiB,
  off-heap 64 GiB, 1,024 shuffle partitions, AQE on. The SF1000 tables of q72 have the row counts and hashes of
  `sf1000_tables.tsv`.
- Every JVM ran one warm-up pass first, which is left out. Every pass, warm-ups included, equals Spark's result.
  Nothing spilled in the q72 passes.
- Every Comet JVM set `spark.comet.exec.join.dynamicFilter.enabled=true` (off by default). "New join on" is
  `spark.comet.exec.sortMergeJoin.cometImpl.enabled=true`. With it off, #8045 runs DataFusion 56.0.0's join with
  apache/datafusion#27278.
- Builds: release profile, `-Ctarget-cpu=native`, rustc 1.100.1. Comet main is `14346dbdc`, #8068 is `362618089`. The
  builds with one filter, and with the filters on #8045's join, are test builds that aren't in either pull request.
- The micro benchmarks ran one process per L3 cache, in three rounds on rotated cores.

## q72 at SF1000

#8045 at `f35d73ead`. Medians over the timed passes, task-seconds are summed over all tasks.

| Build | Seconds | Passes | Join, task-s | Sorts, task-s |
| --- | ---: | ---: | ---: | ---: |
| Spark | 36.4 | 2 | - | - |
| Comet main | 56.6 | 4 | 1,507 | 133 |
| #8068 | 22.7 | 6 | 56 | 22 |
| #8045, new join off | 36.3 | 2 | 632 | 130 |
| #8045, new join on | 29.5 | 6 | 239 | 135 |
| #8068, key filter only | 29.2 | 4 | 316 | 134 |
| #8068, max filter only | 27.5 | 4 | 231 | 36 |
| #8045 on + key filter | 23.1 | 12 | 58 | 128 |
| #8045 on + max filter | 24.3 | 4 | 97 | 37 |
| #8045 on + both filters | 22.4 | 12 | 25 | 21 |

With an earlier version of the suggestions on both pull requests it took 28.6 s (27.8 to 29.8), and 27.7 s (27.4 to 29.7) without
them in the same run, 4 passes each, new join on.

## The key filter in other TPC-DS queries

Counted in the final adaptive plans of the 103 queries at SF1000, from the 64-slot run with join filters in
`103-queries.md` (another host, broadcast threshold 10 MiB). A candidate joins on one key, and
above it is an inner hash join on one of its streamed columns, with one key and no other condition. The candidate's own
condition is ignored, #8068 itself needs a `<`.

| Inner sort-merge joins | Joins | Queries |
| --- | ---: | --- |
| All | 155 | |
| Candidates for the key filter | 23 | 15 |
| and a selective dimension has no Spark Bloom filter | 4 | q60 (3), q72 (1) |

q60's catalog branch as a query of its own on the EPYC, with test builds that also take joins without a condition.
Medians of 6 passes in 2 JVMs, #8045 at `f35d73ead`. The whole q60 was not run, `store_sales` was not on that host.

| Join | Without the key filter, s | With it, s | Streamed rows sorted without | Streamed rows sorted with |
| --- | ---: | ---: | ---: | ---: |
| DataFusion 56.0.0 | 1.525 | 1.475 | 30,895,904 | 5,786,875 |
| #8045 | 1.500 | 1.500 | 30,895,904 | 5,786,875 |

Another 6 passes on DataFusion's join took 1.42 s without the filter and 1.39 s with it.

## Full join on unique keys

#8045 at `9acdbdee0`, 2^27 unique keys a side, about a quarter of the pairs pass. Tables and query are in `../repro/smj-full-join/`.

| Build | Seconds | Passes |
| --- | ---: | --- |
| Spark | 6.07 | 6.11, 6.07, 5.97 |
| #8045, new join off | 3.22 | 3.28, 3.22, 3.23, 3.29, 3.18, 3.21 |
| #8045, new join on | 8.11 | 8.06, 8.22, 8.17, 8.20, 7.98, 8.00 |
| + the suggestions on #8045 | 2.58 | 2.66, 2.59, 2.52, 2.66, 2.48, 2.56 |
| + the suggestions on #7895 as well | 2.75 | 3.02, 2.69, 2.81, 2.83, 2.63, 2.52 |

## Micro benchmarks

`native/operators/benches/sort_merge_join.rs` of #8045 plus the cases in `../patches/pr-8045-bench-cases.patch` (marked +).
In ms, each number is the median of criterion's medians. The DataFusion column pools three runs of two
builds, `9acdbdee0` (Arrow 60.2.0) and `f35d73ead` (Arrow 60.1.0), which pin the same DataFusion. Each table holds one run.
None of them has the `usize` change.

### Joins with a condition, against DataFusion's join

| Case | Pinned DataFusion | `f35d73ead` | `9acdbdee0` |
| --- | ---: | ---: | ---: |
| `fk_pk_x4_half` | 15.64 | 15.26 | 12.92 |
| `many_to_many_x100_selective` | 2.85 | 2.47 | 2.47 |
| `many_to_many_x100_selective_full` | 28.61 | 3.36 | 3.35 |
| `one_to_one_all` | 4.39 | 7.01 | 3.63 |
| `one_to_one_all_left` | 5.86 | 8.53 | 3.84 |
| `one_to_one_half` | 5.34 | 7.17 | 4.91 |
| `one_to_one_half_left` | 10.30 | 10.94 | 6.21 |
| `q72` | 36.69 | 19.14 | 19.07 |
| `q72_full` | 299.4 | 22.94 | 22.63 |
| `q72_high_pass` | 132.3 | 67.53 | 67.39 |
| `q72_left` | 268.7 | 18.53 | 18.38 |
| `q72_sorted` | 33.90 | 6.63 | 6.54 |
| `fk_pk_x4_all` + | 13.71 | 15.52 | 15.04 |
| `fk_pk_x4_none` + | 10.93 | 6.79 | 8.28 |
| `one_to_half_all` + | 9.82 | 11.13 | 12.43 |
| `one_to_half_all_left` + | 22.52 | 19.24 | 18.32 |
| `one_to_half_half` + | 9.72 | 11.12 | 11.87 |
| `one_to_half_none` + | 8.26 | 8.33 | 9.25 |
| `one_to_half_none_left` + | 15.16 | 13.95 | 12.99 |
| `one_to_one_half_full` + | 13.22 | 299.1 | 298.6 |
| `random_dups_all` + | 8.36 | 10.42 | 11.18 |
| `two_to_two_half_full` + | 21.09 | 79.07 | 78.77 |
| `x256_to_x4_half` + | 6.96 | 9.68 | 8.19 |

### Joins with a condition, with the suggestions

| Case | `9acdbdee0` | + suggestions | + #7895's |
| --- | ---: | ---: | ---: |
| `fk_pk_x4_half` | 13.15 | 13.20 | 11.92 |
| `many_to_many_x100_selective` | 2.46 | 2.43 | 2.40 |
| `many_to_many_x100_selective_full` | 3.38 | 3.25 | 3.18 |
| `one_to_one_all` | 3.64 | 3.65 | 3.41 |
| `one_to_one_all_left` | 3.85 | 3.78 | 3.58 |
| `one_to_one_half` | 4.99 | 4.96 | 4.66 |
| `one_to_one_half_left` | 6.30 | 6.17 | 5.96 |
| `q72` | 19.04 | 19.37 | 18.94 |
| `q72_full` | 22.77 | 18.94 | 19.13 |
| `q72_high_pass` | 67.89 | 69.78 | 68.05 |
| `q72_left` | 18.54 | 18.53 | 18.32 |
| `q72_sorted` | 6.58 | 6.82 | 6.42 |
| `fk_pk_x4_all` + | 15.16 | 15.08 | 13.95 |
| `fk_pk_x4_few` + | 8.79 | 8.50 | 7.41 |
| `fk_pk_x4_none` + | 8.58 | 8.43 | 7.14 |
| `fk_pk_x4_none_left` + | 13.76 | 13.46 | 12.23 |
| `one_to_half_all` + | 12.66 | 12.53 | 11.74 |
| `one_to_half_all_left` + | 18.45 | 18.45 | 17.52 |
| `one_to_half_half` + | 12.02 | 11.89 | 11.06 |
| `one_to_half_none` + | 9.34 | 9.28 | 8.45 |
| `one_to_half_none_left` + | 13.22 | 13.07 | 12.19 |
| `one_to_one_half_full` + | 298.8 | 17.42 | 17.23 |
| `random_dups_all` + | 11.32 | 11.30 | 10.69 |
| `two_to_two_half_full` + | 79.09 | 32.25 | 33.13 |
| `x256_to_x4_alternating` + | 8.03 | 7.31 | 7.25 |
| `x256_to_x4_half` + | 8.30 | 5.74 | 5.55 |
| `x8_to_x4_alternating` + | 8.50 | 7.00 | 6.52 |
| `x8_to_x4_half` + | 8.83 | 7.31 | 6.86 |

### Joins without a condition, with the suggestions

| Case | `9acdbdee0` | + suggestions | + #7895's |
| --- | ---: | ---: | ---: |
| `fk_pk_x4 Inner` | 8.06 | 8.10 | 6.90 |
| `fk_pk_x4 LeftAnti` | 3.06 | 3.02 | 2.04 |
| `fk_pk_x4 LeftSemi` | 4.24 | 4.22 | 3.15 |
| `fk_pk_x4 Right` | 8.04 | 8.21 | 7.00 |
| `group_spans_small_batches Inner` | 1.35 | 1.41 | 1.35 |
| `many_to_many_x100 Full` | 7.25 | 7.27 | 7.15 |
| `many_to_many_x100 Inner` | 7.32 | 7.23 | 7.17 |
| `one_to_one Inner` | 14.05 | 14.05 | 13.28 |
| `project_above fk_pk_x4_Inner` | 7.63 | 7.69 | 6.56 |
| `project_above many_to_many_x100_Inner` | 3.87 | 3.81 | 3.95 |
| `project_above random_dups_Full` | 47.52 | 46.70 | 44.47 |
| `project_above sparse_pk_fk_x4_Inner` | 32.21 | 31.21 | 24.18 |
| `project_above string_key_fk_pk_x4_Inner` | 13.68 | 14.19 | 13.98 |
| `project_pushed fk_pk_x4_Inner` | 5.29 | 5.36 | 4.25 |
| `project_pushed many_to_many_x100_Inner` | 1.51 | 1.53 | 1.48 |
| `project_pushed random_dups_Full` | 27.42 | 26.96 | 25.06 |
| `project_pushed sparse_pk_fk_x4_Inner` | 20.09 | 19.14 | 12.48 |
| `project_pushed string_key_fk_pk_x4_Inner` | 9.29 | 9.16 | 9.75 |
| `random_dups Full` | 49.89 | 49.56 | 46.94 |
| `random_dups Inner` | 36.44 | 36.21 | 34.09 |
| `sparse_1_in_10 Inner` | 4.79 | 4.70 | 3.59 |
| `sparse_1_in_10 Left` | 5.73 | 5.63 | 4.46 |
| `sparse_pk_fk_x4 Inner` | 33.31 | 32.35 | 25.61 |
| `string_key_fk_pk_x4 Inner` | 14.44 | 14.90 | 14.81 |
| `x256_to_x4 Inner` + | 8.53 | 4.01 | 3.64 |

`fk_pk_x4_none` went from 6.79 to 8.28 ms between the two heads. Two changes that brought it to 6.9 ms made the same
join as a left join 16% and 13% slower (13.4 to 15.6 and 15.2 ms). Neither is among the suggestions.

The first table is from 28 December, the other two from 29 December. The numbers of `9acdbdee0` differ by at most 4%
between the two runs. No case got more than about 2% slower with a set of suggestions once the flagged cases had run
again (8 runs each, next to two control builds that differ only in a branch that is never taken).

## Peak memory reservation of the join

| Case | `f35d73ead` | `9acdbdee0` | + suggestions |
| --- | ---: | ---: | ---: |
| Full join, one key with 320,000 buffered rows, 256 KiB pool | 11,506 KiB | 11,506 KiB | 255 KiB |
| Left join, no pair passes, 64 buffered batches of 2 MiB | 18,831 KiB | 34,953 KiB | 18,831 KiB |
| Left join, all pairs pass in every eighth of 64 buffered batches, none in the others | not run | 34,953 KiB | 20,734 KiB |
| Inner join, all pairs pass in every eighth of 64 buffered batches, none in the others | not run | 34,953 KiB | 30,843 KiB |

The inner join of the last row outputs 8 batches of 1,000 rows at `9acdbdee0` and one of 8,000 with the suggestions.

## More than 4.29 billion buffered rows of one key

`../repro/smj-full-join/offset_past_u32.rs` is a full join with the condition `l_v < r_v`. 2 streamed rows meet
4,296,015,872 buffered rows of their key, and only the buffered row at position 2^32 + 7 passes, with both. The buffered
batches share their arrays, so the input takes little memory. It ran at `9acdbdee0` with the 16 suggestions of the first
review, in a debug build on another machine with 24 GB of memory.

| `Track::buffered_offset` | Rows joined | Rows with nulls | The passing row with nulls | The row at position 7 with nulls | Peak RSS |
| --- | ---: | ---: | ---: | ---: | ---: |
| expected | 2 | 4,296,015,871 | 0 | 1 | |
| `u32` | 2 | 4,296,015,871 | 1 | 0 | 317 MiB |
| `usize` | 2 | 4,296,015,871 | 0 | 1 | 830 MiB |

A full join marks each buffered row that passed by its position in the key group, and at the end of the group outputs
the others with nulls. With `u32` the position 4,294,967,296 became 0, so the mark for the passing row went to the row
at position 7. The number of rows stays the same.

The 513 MiB between the two fit the size of these marks, one bit a row, which the join doesn't reserve. Without the
suggestions, a run with one streamed row passed 23 GB and was killed.

## Tests

| Tree | Join tests of `datafusion-comet-operators` | `CometJoinSuite`, new join on by default |
| --- | ---: | ---: |
| `9acdbdee0` | 22 passed | 130 passed |
| + the 16 suggestions of the first review | 24 passed | 130 passed |
| + #7895's as well | 25 passed | 130 passed |
| + the first 16 and the 7 of the second review | 24 passed | 130 passed (without the change in the docs) |

`cargo fmt` and `cargo clippy` pass with every set. `sort_merge_join_comet_impl.sql` gives the join 5,506 batches in its
four configurations at `9acdbdee0`, none with a dictionary column.

## Not measured

q72 at `9acdbdee0`, the whole q60, the micro benchmarks with `usize`, joins that spill in Spark, more than one
executor, other CPUs.
