/// Two streamed rows against more than `u32::MAX` buffered rows of their key. Only the buffered row at
/// 2^32 + 7 passes, with both, so it must come out twice, joined, and every other row once, with nulls.
/// The row at 7, which a position that wrapped marks instead, has a value of its own, -7. Set
/// `PROBE_STREAMED=1` for one streamed row.
#[tokio::test]
async fn zz_offset_past_u32() -> Result<()> {
    use futures::StreamExt;
    let rows = 1usize << 20;
    let batch = |row7: i64| {
        RecordBatch::try_new(
            schema("r"),
            vec![
                Arc::new(Int32Array::from(vec![1; rows])),
                arrow::array::new_null_array(&DataType::Utf8, rows),
                Arc::new(Int64Array::from_iter_values((0..rows).map(|i| {
                    if i == 7 {
                        row7
                    } else {
                        0
                    }
                }))),
            ],
        )
        .unwrap()
    };
    let full: usize = std::env::var("PROBE_BATCHES")
        .map(|v| v.parse().unwrap())
        .unwrap_or(4096);
    let streamed: usize = std::env::var("PROBE_STREAMED")
        .map(|v| v.parse().unwrap())
        .unwrap_or(2);
    let plain = batch(0);
    let mut right = vec![plain; full];
    right[0] = batch(-7);
    right.push(batch(9));
    let left = RecordBatch::try_new(
        schema("l"),
        vec![
            Arc::new(Int32Array::from(vec![1; streamed])),
            arrow::array::new_null_array(&DataType::Utf8, streamed),
            Arc::new(Int64Array::from(vec![5; streamed])),
        ],
    )?;
    let (_, filter) = filters().swap_remove(0);
    let join = Arc::new(
        CometSortMergeJoinExec::try_new(
            source(vec![left], schema("l")),
            source(right, schema("r")),
            keys(1),
            JoinType::Full,
            vec![SortOptions::default()],
        )?
        .with_filter(Some(filter))?
        .with_projection(Some(vec![2, 5]))?,
    );
    let t = std::time::Instant::now();
    let mut out = join.execute(0, context(8192, None))?;
    let (mut joined, mut nulls, mut marked_with_nulls, mut row7_out) =
        (0usize, 0usize, 0usize, 0usize);
    while let Some(b) = out.next().await {
        let b = b?;
        let l = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let r = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        joined += b.num_rows() - l.null_count();
        nulls += l.null_count();
        if arrow::compute::min(r) == Some(-7) {
            row7_out += (0..b.num_rows())
                .filter(|&i| l.is_null(i) && r.value(i) == -7)
                .count();
        }
        if arrow::compute::max(r) == Some(9) {
            marked_with_nulls += (0..b.num_rows())
                .filter(|&i| l.is_null(i) && r.value(i) == 9)
                .count();
        }
    }
    let total = full * rows + rows;
    let peak = std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find(|l| l.starts_with("VmHWM"))
        .unwrap()
        .to_string();
    eprintln!("{total} buffered rows, {:?}, {peak}", t.elapsed());
    assert_eq!(joined, streamed, "joined rows");
    assert_eq!(nulls, total - 1, "rows with nulls");
    assert_eq!(
        (marked_with_nulls, row7_out),
        (0, 1),
        "the passing row and row 7, with nulls"
    );
    Ok(())
}
