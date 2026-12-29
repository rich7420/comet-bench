"""Control tables, 2^27 rows a side, one-to-one on k in random order. Values come from xxhash64 with seeds 13, 14, 15... so a rerun gives the same rows."""
import sys
from pyspark.sql import SparkSession
bits = int(sys.argv[1]); n = 1 << bits; mask = n - 1
spark = SparkSession.builder.getOrCreate(); spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.synth")
def perm(x, a, b):  # a bijection on [0, n): xor-shifts and odd multiplications modulo 2^bits
    for m, s in ((a, 13), (b, 11), (a * 5 + 4, 9)):
        x = f"(({x}) ^ shiftright(({x}), {s}))"; x = f"((({x}) * {m | 1}) & {mask})"
    return x
def save(name, sql):
    spark.sql(f"DROP TABLE IF EXISTS lake.synth.{name}")
    spark.sql(f"CREATE TABLE lake.synth.{name} USING iceberg TBLPROPERTIES ('format-version'='2','write.parquet.compression-codec'='zstd') AS {sql}")
    print(name, spark.table(f"lake.synth.{name}").count(), flush=True)
h = lambda seed, m: f"cast(pmod(xxhash64(id, {seed}), {m}) as int)"
def keyed(a, b): return f"(SELECT id, cast(x2 as int) k FROM (SELECT id, {perm('x1', a, b)} x2 FROM (SELECT id, {perm('id', b, a)} x1 FROM range(0, {n}, 1, 256))))"
save("l", f"SELECT k, {h(13, 100000)} d, {h(14, 100000)} d2, {h(15, 100000)} d3, {h(16, 100000)} d4, {h(17, 101)} qty, pmod(xxhash64(id, 18), 1000000) v FROM {keyed(1540483477, 625341585)}")
save("r", f"SELECT k, {h(19, 100)} q_none, {h(20, 200)} q_half, {h(21, 1000)} q_most FROM {keyed(1103515245, 1664525)}")
save("dim_all", "SELECT cast(id as int) d FROM range(100000)")
save("dim_half", f"SELECT cast(id as int) d FROM range(100000) WHERE pmod(xxhash64(id, 22), 2) = 0")
save("dim_low", f"SELECT cast(id as int) d FROM range(100000) WHERE pmod(xxhash64(id, 23), 5) = 0")
print(spark.sql("SELECT count(*), count(distinct k), min(k), max(k), max(qty) FROM lake.synth.l").collect(), spark.sql("SELECT count(*), count(distinct k), max(q_none), avg(cast(q_half >= 100 as int)), avg(cast(q_most >= 100 as int)) FROM lake.synth.r").collect(), flush=True)
spark.stop()
