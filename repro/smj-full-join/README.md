# A full join on unique keys with a condition

The query and tables behind "Full join on unique keys" in `../../results/pr-8045-epyc.md`.

`synth.py BITS` writes Iceberg tables with 2^BITS rows a side (27 in the measured runs). `lake.synth.l` and
`lake.synth.r` hold the same unique INT keys, each in its own random order, so both sides need a shuffle and a sort.
The values come from `xxhash64` with fixed seeds, so every run writes the same rows. It also writes three dimension
tables that this query doesn't read. It drops `l`, `r`, `dim_all`, `dim_half` and `dim_low` in `lake.synth` first.

```shell
spark-submit --master "local[64]" --driver-memory 64g --jars iceberg-spark-runtime-4.1_2.13-1.11.0.jar \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=file:///path/to/warehouse \
  --conf spark.sql.shuffle.partitions=256 synth.py 27
```

`query.sql` is the join. A quarter of the pairs pass its condition. With 27 bits Spark 4.1.4 returns:

| c | lk | rk | s | q |
| ---: | ---: | ---: | ---: | ---: |
| 234,879,104 | 134,217,728 | 134,217,728 | 67,106,797,670,732 | 67,035,234,755 |

## More rows of one key than a `u32` holds

`offset_past_u32.rs` is a test to append to `native/operators/src/sort_merge_join/tests.rs`. It fails while
`Track::buffered_offset` is a `u32`. The buffered batches share their arrays, so the input itself takes little memory.
On #8045 without the suggestions the join queues the output of the whole key group and passed
23 GB, so limit the memory of the process (`ulimit -v`) first. A debug build takes about seven minutes.

```shell
cat offset_past_u32.rs >> native/operators/src/sort_merge_join/tests.rs
cd native && PROBE_BATCHES=4096 cargo test -p datafusion-comet-operators --lib zz_offset -- --nocapture
```

`PROBE_BATCHES` is the number of batches of 2^20 buffered rows before the one with the passing row. With 8 it passes
either way.
