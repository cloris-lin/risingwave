
    #[tokio::test]
    async fn test_dynamic_filter_probe_23169() -> StreamExecutorResult<()> {
        use std::fmt::Write;
        for (n, hot, budget) in [(8192i64, true, 1024u32), (200000, false, 8192), (400000, true, 8192)] {
            for limit in [0u32, budget] {
                let mut filter = TemporalFilter::for_probe(MemoryStateStore::new(), limit, 1024).await;
                assert!(filter.epoch(1).await?.is_empty());
                filter.right.push_chunk(StreamChunk::from_pretty("I\n+ 0"));
                filter.right.push_int64_watermark(0, 0);
                assert!(filter.epoch(2).await?.is_empty());
                for lo in (1..=n).step_by(1024) {
                    let mut input = String::from("I I\n");
                    for id in lo..=(lo + 1023).min(n) {
                        let ts = if hot {1000} else {id % 3600};
                        writeln!(&mut input, "+ {ts} {id}").unwrap();
                    }
                    filter.left.push_chunk(StreamChunk::from_pretty(&input));
                }
                assert_eq!(filter.epoch(3).await?.len(), n as usize);
                filter.right.push_chunk(StreamChunk::from_pretty("I\n- 0\n+ 3600"));
                filter.right.push_int64_watermark(0, 3600);
                let mut counts = Vec::new();
                let mut seen = vec![false; n as usize];
                let mut count = 0;
                for epoch in 4..=500 {
                    let rows = filter.epoch(epoch).await?;
                    counts.push(rows.len());
                    for (op, ts, id) in rows {
                        assert_eq!(op, Op::Delete);
                        assert_eq!(ts, if hot {1000} else {id % 3600});
                        assert!(!std::mem::replace(&mut seen[(id-1) as usize],true));
                        count+=1;
                    }
                    if count==n {
                        assert!(filter.epoch(epoch+1).await?.is_empty());
                        break;
                    }
                    assert!(filter.watermark.is_none_or(|x| x<3600));
                }
                println!("RW23169 hot={hot} rows={n} limit={limit} epoch_count={} max={} deleted={count} watermark={:?} counts={counts:?}",counts.len(),counts.iter().max().unwrap(),filter.watermark);
                assert!(seen.iter().all(|x| *x));
                assert_eq!(filter.watermark,Some(3600));
                if limit == 0 { assert_eq!(counts, vec![n as usize]); }
                else { assert!(counts.iter().all(|&x| x<=limit as usize)); }
            }
        }
        Ok(())
    }
