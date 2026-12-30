//! Experiment only. Shuffle partitions of a big fact table go through DataFusion's SortExec the way Comet runs it, or runs of rows through the two kernels alone.
//! usage: sort_exp sort SHAPE PARTITIONS BLOCKS REPS (COMET_EXP_RADIX, COMET_EXP_RUN_BYTES and COMET_EXP_INPUT pick the arm) | sort_exp kernel SHAPE ROWS_PER_RUN RUNS REPS
use std::sync::{Arc, Barrier};
use std::time::Instant;

use arrow::array::*;
use arrow::compute::{concat_batches, lexsort_to_indices, take_record_batch, SortColumn, SortOptions};
use arrow::row::{radix::radix_sort_to_indices, RowConverter, SortField};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::physical_expr::expressions::col;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_comet_operators::SortInputCoalesceExec;
use futures::StreamExt;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// The keys of the query's biggest sort. `strings` is a window-like sort by two low-cardinality strings and an INT.
fn keys(shape: &str) -> &'static [&'static str] {
    match shape {
        "q93" => &["item", "ticket"],
        "q50" => &["ticket", "item", "customer"],
        "strings" => &["brand", "store", "item"],
        "onekey" => &["item"],
        _ => panic!("{shape}"),
    }
}

/// One block per map task, in random order. A map task reads 3.2 million rows in table order, 12 per ticket with random items, and each row lands in this partition
/// with probability 1/1024. So tickets rise within a block, and the few tickets with two rows here have them in random item order.
fn batches(shape: &str, blocks: usize, seed: u64) -> Vec<RecordBatch> {
    const MAP_ROWS: f64 = 3_200_000.0;
    let mut rng = Rng(seed);
    let mut order: Vec<usize> = (0..blocks).collect();
    for i in (1..blocks).rev() {
        order.swap(i, rng.below(i as u64 + 1) as usize);
    }
    order
        .into_iter()
        .map(|b| {
            let mut ticket: Vec<i64> = vec![];
            let mut at = 0.0f64;
            loop {
                let u = (rng.next() >> 11) as f64 / (1u64 << 53) as f64;
                at += 1.0 + ((1.0 - u).ln() / (1.0f64 - 1.0 / 1024.0).ln()).floor();
                if at > MAP_ROWS {
                    break;
                }
                ticket.push(((b as f64 * MAP_ROWS + at) / 12.0) as i64 + 1);
            }
            let n = ticket.len();
            let mut int = |max: u64| -> Vec<i32> { (0..n).map(|_| rng.below(max) as i32 + 1).collect() };
            let (item, customer, quantity) = (int(300_000), int(12_000_000), int(100));
            let mut c: Vec<(&str, ArrayRef)> = vec![
                ("ticket", Arc::new(Int64Array::from(ticket))),
                ("item", Arc::new(Int32Array::from(item.clone()))),
                ("customer", Arc::new(Int32Array::from(customer))),
                ("quantity", Arc::new(Int32Array::from(quantity))),
            ];
            match shape {
                "strings" => {
                    c.push(("brand", Arc::new(StringArray::from_iter_values(item.iter().map(|i| format!("brandunivamalg #{}", i % 700))))));
                    c.push(("store", Arc::new(StringArray::from_iter_values((0..n).map(|_| format!("store {}", rng.below(500)))))));
                }
                "q50" => c.push(("store", Arc::new(Int32Array::from_iter_values((0..n).map(|_| rng.below(1000) as i32))))),
                _ => {
                    let price = Decimal128Array::from_iter_values((0..n).map(|_| rng.below(20_000) as i128));
                    c.push(("price", Arc::new(price.with_precision_and_scale(7, 2).unwrap())));
                }
            }
            RecordBatch::try_from_iter(c).unwrap()
        })
        .collect()
}

fn sort_columns(batch: &RecordBatch, keys: &[&str]) -> Vec<SortColumn> {
    keys.iter()
        .map(|k| SortColumn { values: Arc::clone(batch.column_by_name(k).unwrap()), options: Some(SortOptions::default()) })
        .collect()
}

fn encode(batch: &RecordBatch, keys: &[&str]) -> arrow::row::Rows {
    let columns = sort_columns(batch, keys);
    let fields = columns.iter().map(|c| SortField::new(c.values.data_type().clone())).collect();
    let values: Vec<_> = columns.into_iter().map(|c| c.values).collect();
    RowConverter::new(fields).unwrap().convert_columns(&values).unwrap()
}

/// Order-independent sum over whole rows, and a check that the output is sorted.
fn check(output: &[RecordBatch], keys: &[&str]) -> u64 {
    let all = concat_batches(&output[0].schema(), output).unwrap();
    assert!(encode(&all, keys).iter().is_sorted(), "output is not sorted");
    let names: Vec<_> = all.schema().fields().iter().map(|f| f.name().clone()).collect();
    let rows = encode(&all, &names.iter().map(String::as_str).collect::<Vec<_>>());
    rows.iter().fold(0u64, |acc, r| {
        let h = r.as_ref().iter().fold(0xcbf29ce484222325u64, |h, b| (h ^ *b as u64).wrapping_mul(0x100000001b3));
        acc.wrapping_add(h)
    })
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    (v[(v.len() - 1) / 2] + v[v.len() / 2]) / 2.0
}

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let (mode, shape) = (a[0].as_str(), a[1].as_str());
    let n: Vec<usize> = a[2..5].iter().map(|v| v.parse().unwrap()).collect();
    let keys = keys(shape);
    if mode == "kernel" {
        let (rows, runs, reps) = (n[0], n[1], n[2]);
        let input: Vec<RecordBatch> = (0..runs)
            .map(|r| {
                let b = batches(shape, rows.div_ceil(2800), 13 + r as u64);
                concat_batches(&b[0].schema(), &b).unwrap().slice(0, rows)
            })
            .collect();
        let (mut lex, mut radix, mut enc, mut take) = (vec![], vec![], vec![], vec![]);
        for _ in 0..reps {
            let t = Instant::now();
            let i: Vec<_> = input.iter().map(|b| lexsort_to_indices(&sort_columns(b, keys), None).unwrap()).collect();
            lex.push(t.elapsed().as_secs_f64());
            let t = Instant::now();
            let j: Vec<_> = input.iter().map(|b| radix_sort_to_indices(&encode(b, keys), None).unwrap()).collect();
            radix.push(t.elapsed().as_secs_f64());
            let t = Instant::now();
            for b in &input {
                std::hint::black_box(encode(b, keys));
            }
            enc.push(t.elapsed().as_secs_f64());
            let t = Instant::now();
            let x: Vec<_> = input.iter().zip(&i).map(|(b, i)| take_record_batch(b, i).unwrap()).collect();
            take.push(t.elapsed().as_secs_f64());
            for ((b, j), x) in input.iter().zip(&j).zip(&x) {
                assert_eq!(check(&[take_record_batch(b, j).unwrap()], keys), check(std::slice::from_ref(x), keys));
            }
        }
        let f = |v| median(v) * 1e9 / (rows * runs) as f64;
        println!("KERNEL {shape} rows={rows} lexsort={:.1} radix_with_encoding={:.1} encoding={:.1} take={:.1} ns/row", f(lex), f(radix), f(enc), f(take));
        return;
    }
    let (partitions, blocks, reps) = (n[0], n[1], n[2]);
    let input: Vec<Vec<RecordBatch>> = std::thread::scope(|s| {
        let made: Vec<_> = (0..partitions).map(|p| s.spawn(move || batches(shape, blocks, 13 + p as u64))).collect();
        made.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let rows: usize = input.iter().flatten().map(|b| b.num_rows()).sum();
    let sorted = input.iter().flatten().filter(|b| encode(b, keys).iter().is_sorted()).count();
    let schema = input[0][0].schema();
    // Comet: one thread per task blocks on its plan, and all of them share one multithreaded runtime.
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(partitions).enable_all().build().unwrap();
    let ordering = LexOrdering::new(keys.iter().map(|k| PhysicalSortExpr::new(col(k, &schema).unwrap(), SortOptions::default()))).unwrap();
    let combine = std::env::var("COMET_EXP_INPUT").as_deref() == Ok("1");
    let (mut times, mut sum) = (vec![], 0u64);
    for r in 0..reps + 1 {
        let gate = Barrier::new(partitions + 1);
        let (t, sums) = std::thread::scope(|s| {
            let jobs: Vec<_> = input
                .iter()
                .map(|batches| {
                    let (gate, rt, schema, ordering) = (&gate, &rt, Arc::clone(&schema), ordering.clone());
                    s.spawn(move || {
                        let config = SessionConfig::new().with_batch_size(8192);
                        let in_place = config.options().execution.sort_in_place_threshold_bytes;
                        let mut source: Arc<dyn ExecutionPlan> = MemorySourceConfig::try_new_exec(&[batches.clone()], schema, None).unwrap();
                        if combine {
                            source = Arc::new(SortInputCoalesceExec::new(source, 8192, in_place));
                        }
                        let sort = Arc::new(SortExec::new(ordering, source));
                        let ctx = SessionContext::new_with_config(config);
                        gate.wait();
                        let mut kept = vec![];
                        rt.block_on(async {
                            let mut stream = sort.execute(0, ctx.task_ctx()).unwrap();
                            while let Some(b) = stream.next().await {
                                let b = std::hint::black_box(b.unwrap());
                                if r == 0 {
                                    kept.push(b);
                                }
                            }
                        });
                        kept
                    })
                })
                .collect();
            gate.wait();
            let t = Instant::now();
            let kept: Vec<_> = jobs.into_iter().map(|j| j.join().unwrap()).collect();
            (t.elapsed().as_secs_f64(), kept)
        });
        if r > 0 {
            times.push(t);
        } else {
            sum = std::thread::scope(|s| {
                let c: Vec<_> = sums.iter().map(|k| s.spawn(move || check(k, keys))).collect();
                c.into_iter().fold(0u64, |a, h| a.wrapping_add(h.join().unwrap()))
            });
        }
    }
    let env = |k| std::env::var(k).unwrap_or_else(|_| "0".into());
    // Thread time per row: with one thread per partition that is the wall time over the rows of one partition.
    let ns = |x: f64| x * 1e9 * partitions as f64 / rows as f64;
    let peak = std::fs::read_to_string("/proc/self/status").unwrap().lines().find(|l| l.starts_with("VmHWM")).unwrap().split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() >> 10;
    println!(
        "SORT {shape} rows={rows} blocks={blocks} presorted={sorted} radix={} run_bytes={} input={} median={:.1} min={:.1} ns/row peak={peak} MiB sum={sum:016x}",
        env("COMET_EXP_RADIX"), env("COMET_EXP_RUN_BYTES"), env("COMET_EXP_INPUT"), ns(median(times.clone())), ns(times.iter().copied().fold(f64::MAX, f64::min))
    );
}
