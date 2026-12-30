# Comet patches

The patched builds in `results/` were made from apache/datafusion-comet commit
`d30f5a871f09cad54f686d06963552253493fccc` (2026-12-19) and the patches in this folder. None of them is merged
upstream. The pull requests that carry join filters and chunks are listed in the main README ("Upstream issues and pull
requests").
The Java side of the join-filters and chunks jars also carried a Scala rule that is not published; it sits behind
`spark.comet.exec.join.rangeFilter.enabled`, and every run set that setting to false. Build names, jar names and the
Java side of each jar are listed in `docs/reproducibility.md` ("Comet builds").

## The patches

| File | Files changed | What it does |
| --- | --- | --- |
| `join-filters.patch` | `native/core/src/execution/operators/dynamic_filter/{early,join,mod}.rs`, `native/core/src/execution/planner.rs`, `native/core/src/execution/planner/join.rs` | Lets the runtime key filter of a hash join (`spark.comet.exec.join.dynamicFilter.enabled`) also be placed below an inner sort-merge join, before the sort on its streamed side, when that merge join has one signed-integer key and a residual `<` between integer columns. Where it can, it also filters the merge join's other side with the largest value seen on the streamed side. |
| `chunked-reservation-v1.patch` | `native/core/src/execution/memory_pools/spark_memory.rs` | Puts a manager between Comet's native memory pool and Spark that asks Spark for at least `COMET_MEMORY_CHUNK_BYTES` bytes at a time and keeps up to two unused chunks, so most reservation changes need no JNI call. After Spark grants less than asked, it keeps nothing until Spark grants a whole request again. |
| `chunked-reservation.patch` | `native/core/src/execution/memory_pools/spark_memory.rs` | The same manager, which also counts the bytes the pool has taken and not given back. When that count reaches zero, it hands its kept chunks back to Spark at once, not only when it is dropped. |
| `pool-logging.patch` | `spark/src/main/java/org/apache/spark/CometTaskMemoryManager.java` | Logs the state of Spark's off-heap execution pool at WARN, in lines that start with `COMETPROBE`. It is measurement instrumentation, not a proposed change. |
| `memory-call-counts.patch` | `native/core/src/execution/memory_pools/{count_pool,mod,spark_memory}.rs` | Applies to `9c07148ec`, the first commit of #8069, not to `d30f5a871`. Wraps each plan's outermost native memory pool and counts, per consumer kind, the pool's grow and shrink calls and the JNI calls into Spark's memory manager made during them, and per consumer instance the grows and JNI acquires; prints one `COMETCONS` line per plan. Measurement instrumentation, not a proposed change (`results/pr-8069-threadripper.md`, session 2). |
| `pr-8045-bench-cases.patch` | `native/operators/benches/sort_merge_join.rs` | Applies to `9acdbdee0`, the head of #8045, not to `d30f5a871`. Adds the cases marked + in `results/pr-8045-epyc.md`. |
| `radix-sort.patch` | `arrow-row/src/lib.rs`, `datafusion-physical-plan/src/sorts/{exp,mod,sort,stream}.rs` | Applies to the crates.io sources of `arrow-row` 60.2.0 and `datafusion-physical-plan` 56.0.0 in one folder, not to Comet. It leaves out `radix.rs`: copy [the file of apache/arrow-rs#9683 at `f693cddd9`](https://github.com/apache/arrow-rs/blob/f693cddd97fc709c652ce34acbef7429be21a39b/arrow-row/src/radix.rs) to `arrow-row/src/radix.rs` first. For sorts by two or more keys, `COMET_EXP_RADIX=1` picks the radix sort and `COMET_EXP_RUN_BYTES=N` combines batches into runs targeting N reserved bytes. Unset, nothing changes. Comet `8af7727f5` was built with both folders in `[patch.crates-io]`. An experiment, not a proposed change (`results/radix-sort-epyc.md`). |
| `radix-sort-exp.rs` | new file `native/operators/examples/sort_exp.rs` | The program behind the run sizes in `results/radix-sort-epyc.md`. Copy it there in the Comet tree built with `radix-sort.patch` and build it from `native/` with `cargo build --release -p datafusion-comet-operators --example sort_exp`. |

Details from the code:

- `join-filters.patch` does not place the filter below a merge join when the hash join has its own residual
  condition, or anywhere in a subtree under a limit, a sort with a limit, a window group limit or a sort-merge join.
  Both inputs of the merge join must be blocking sorts over a scan, a shuffle read or an in-memory source.
- `COMET_MEMORY_CHUNK_BYTES` is read once per process. Unset or 0 means chunk 0: every reservation change goes to
  Spark, as in unpatched Comet.
  Draft PR apache/datafusion-comet#8069 replaces this environment variable with the Spark setting
  `spark.comet.exec.memoryPool.acquireChunkSize` (bytes, default 0) and does not write the `COMETMEM` line below.
- With either chunked patch, each manager writes one line to stderr when it is dropped, also with chunk 0. The line
  starts with `COMETMEM` and holds the task attempt id, the chunk size, its call counts and the time spent in calls
  to Spark.
- `pool-logging.patch` logs a line when Spark grants a `CometTaskMemoryManager` less than it asked (the first 200
  such grants per manager), and each time the bytes the manager holds cross a 32 MiB step above 512 MiB. Each line
  has the request, the grant, the bytes held, the number of tasks in Spark's pool and how many of them hold at most
  8, 16 and 64 MiB, the sum and maximum held, and the pool size and free bytes. It reads Spark's pool through
  reflection while holding the memory manager's lock.

## Apply order

```bash
git clone https://github.com/apache/datafusion-comet.git
cd datafusion-comet
git checkout d30f5a871f09cad54f686d06963552253493fccc
git apply path/to/comet-bench/patches/join-filters.patch
git apply path/to/comet-bench/patches/chunked-reservation.patch     # or chunked-reservation-v1.patch, not both
git apply path/to/comet-bench/patches/pool-logging.patch
```

The two chunked patches are alternatives. Each is a diff against the unpatched `spark_memory.rs`, so the final
version does not apply on top of the first one.

`git apply --check` results on a tree of `d30f5a871` exported with `git archive` (2026-12-25):

| Patch | Applied on | Result |
| --- | --- | --- |
| `join-filters.patch` | `d30f5a871` | applies |
| `chunked-reservation-v1.patch` | `d30f5a871` + join-filters | applies |
| `chunked-reservation.patch` | `d30f5a871` + join-filters | applies |
| `chunked-reservation.patch` | `d30f5a871` + join-filters + chunked-reservation-v1 | does not apply |
| `chunked-reservation-v1.patch` | `d30f5a871` + join-filters + chunked-reservation | does not apply |
| `pool-logging.patch` | `d30f5a871` + join-filters + chunked-reservation | applies |
| `pool-logging.patch` | `d30f5a871` + join-filters + chunked-reservation-v1 | applies |

Each of the four patches also applies alone on `d30f5a871`.

## Builds

| Build | Patches on `d30f5a871` |
| --- | --- |
| join filters | `join-filters.patch` |
| chunks v1 | `join-filters.patch`, `chunked-reservation-v1.patch` |
| chunks | `join-filters.patch`, `chunked-reservation.patch` |
| chunks + pool logging | `join-filters.patch`, `chunked-reservation.patch`, `pool-logging.patch` |

The chunks + pool logging jar is the chunks jar with its `CometTaskMemoryManager` classes replaced by ones compiled
from the patched file (`javac --release 17`). Its native library is the chunks library. `pool-logging.patch` was
made for this repository as a diff between the file at `d30f5a871` and the file used in those runs. They differ in
one comment line.

## Known issues

- `join-filters.patch` adds a fourth parameter, `allow_merge: bool`, to `place_early_filter` in
  `dynamic_filter/early.rs`. It does not change the unit tests that call that function. During the campaign,
  `cargo test --locked -j4 -p datafusion-comet --lib` on `d30f5a871` + join-filters stopped at compilation with 13
  errors E0061 ("this function takes 4 arguments but 3 arguments were supplied"), and no native unit test ran. The
  unit tests that the chunked patches add to `spark_memory.rs` are in the same crate, so they cannot run with
  `cargo test --lib` on a tree that also has join-filters.
- In `chunked-reservation-v1.patch`, unless Spark is short of memory, the manager keeps up to two chunks until it is
  dropped, also after the pool has given back everything it took. In runs
  of chunks v1 at 128 slots, Spark logged "Managed memory leak" lines (`results/memory-manager-calls.md`). In the
  interleaved run of chunks against chunks v1, the chunks JVMs logged none.
- With chunking on, q14a and q14b failed in some 64-slot JVMs with "Additional allocation failed for
  ExternalSorterMerge". On the Xeon host with 64 GiB off-heap: chunks v1 at 8 MiB in 2 of 4 JVMs, chunks at 8 MiB in
  3 of 8, chunks v1 at 64 MiB in 2 of 4, and chunk 0 in 0 of 8 (`results/q14-xeon.md`). On the Threadripper host,
  chunks with pool logging: at 64 and 63 GiB nothing failed (4 JVMs per build each); at 54 GiB, 8 MiB failed in 6 of
  6 and chunk 0 in 0 of 6; at 46 GiB, chunk 0 failed in 4 of 4 and Comet main in 4 of 4
  (`results/q14-threadripper.md`).
