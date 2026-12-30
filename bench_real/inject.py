"""Inject a fork-only virtual-time benchmark into a patched RisingWave v3.1.0 checkout."""
from pathlib import Path

stream = Path("src/stream")
mview = stream / "src/executor/mview"
cache = mview / "cache.rs"
materialize = mview / "materialize.rs"
manifest = stream / "Cargo.toml"
source = cache.read_text()
executor = materialize.read_text()
toml = manifest.read_text()
lookup = "                let row = table.get_row(key_row).await?.map(CompactedRow::from);"
start = "    #[tokio::test]\n    async fn test_materialize_executor()"
assert source.count(lookup) == 1 and ".buffer_unordered(self.lookup_concurrency.get())" in source
assert executor.count(start) == 1 and "test_materialize_cold_delete_comparison" not in executor
assert toml.count('tokio = { workspace = true, features = ["fs"] }') == 1
toml = toml.replace('tokio = { workspace = true, features = ["fs"] }',
                    'tokio = { workspace = true, features = ["fs", "test-util"] }')
source = source.replace(lookup, """                #[cfg(test)]
                let _cold_probe = cold_probe::begin().await;
""" + lookup)
source += r"""
// For the isolated fork test only. Keep counters on the single-threaded test runtime.
#[cfg(test)]
pub(super) mod cold_probe {
    use std::cell::Cell;
    use std::time::Duration;

    use super::*;

    thread_local! {
        static ACTIVE: Cell<bool> = const { Cell::new(false) };
        static STARTED: Cell<usize> = const { Cell::new(0) };
        static BUSY: Cell<usize> = const { Cell::new(0) };
        static PEAK: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) struct Guard;

    impl Drop for Guard {
        fn drop(&mut self) {
            BUSY.set(BUSY.get() - 1);
        }
    }

    pub(super) async fn begin() -> Option<Guard> {
        if !ACTIVE.get() {
            return None;
        }
        STARTED.set(STARTED.get() + 1);
        BUSY.set(BUSY.get() + 1);
        PEAK.set(PEAK.get().max(BUSY.get()));
        let guard = Guard;
        tokio::time::sleep(Duration::from_millis(20)).await;
        Some(guard)
    }

    pub(crate) fn start() {
        assert_eq!(BUSY.get(), 0);
        STARTED.set(0);
        PEAK.set(0);
        ACTIVE.set(true);
    }

    pub(crate) fn stop() -> (usize, usize) {
        ACTIVE.set(false);
        assert_eq!(BUSY.get(), 0);
        (STARTED.get(), PEAK.get())
    }

    pub(crate) fn configure(cache: &mut MaterializeCache, n: usize) {
        assert_eq!(cache.lookup_concurrency.get(), 10);
        if n != 10 {
            cache.lookup_concurrency = NonZeroUsize::new(n).unwrap();
        }
    }
}
"""
fixture = r"""
    /// The delay is synthetic. Wall-clock runtime, GCS and end-to-end production
    /// barrier percentiles are not estimated by this isolated test.
    #[tokio::test]
    async fn test_materialize_cold_delete_comparison() {
        use futures::future::join_all;
        use risingwave_common::row::Row as _;
        use risingwave_common::types::ScalarRefImpl;
        use tokio::time::Instant;

        use crate::executor::mview::cache::cold_probe;

        const ACTORS: usize = 4;
        const ROWS: usize = 311_000 / ACTORS;
        const CHUNK: usize = 1_536;
        const GROUP: usize = CHUNK * 8;
        const REBUILD_AT: usize = GROUP * 3;

        // Isolate each actor's state while distributing distinct keys across actors.
        async fn make_actor(
            store: MemoryStateStore,
            actor: usize,
            limit: usize,
            epoch: u64,
            range: std::ops::Range<usize>,
            op: Op,
        ) -> BoxedMessageStream {
            let mut messages = vec![Message::Barrier(Barrier::new_test_barrier(test_epoch(epoch)))];
            let mut barrier = epoch;
            for start in range.clone().step_by(GROUP) {
                let mut builder = StreamChunkBuilder::new(CHUNK, vec![DataType::Int32, DataType::Int32]);
                for index in start..(start + GROUP).min(range.end) {
                    let key = (actor * ROWS + index) as i32;
                    // Wrong delete payload forces validation against the stored old value.
                    let value = if op == Op::Insert { key + 1 } else { -1 };
                    let row = OwnedRow::new(vec![Some(key.into()), Some(value.into())]);
                    if let Some(chunk) = builder.append_row(op, row) {
                        messages.push(Message::Chunk(chunk));
                    }
                }
                if let Some(chunk) = builder.take() {
                    messages.push(Message::Chunk(chunk));
                }
                barrier += 1;
                messages.push(Message::Barrier(Barrier::new_test_barrier(test_epoch(barrier))));
            }
            let schema = Schema::new(vec![Field::unnamed(DataType::Int32), Field::unnamed(DataType::Int32)]);
            let input = MockSource::with_messages(messages)
                .stop_on_finish(false)
                .into_executor(schema, StreamKey::new());
            let mut executor = MaterializeExecutor::for_test(
                input,
                store,
                TableId::new(1),
                vec![ColumnOrder::new(0, OrderType::ascending())],
                vec![0.into(), 1.into()],
                Arc::new(AtomicU64::new(0)),
                ConflictBehavior::Overwrite,
            ).await;
            cold_probe::configure(executor.materialize_cache.as_mut().unwrap(), limit);
            let mut stream = executor.boxed().execute();
            assert_eq!(stream.expect_barrier().await.epoch.curr, test_epoch(epoch));
            stream
        }

        async fn drain_group(
            stream: &mut BoxedMessageStream,
            actor: usize,
            op: Op,
            range: std::ops::Range<usize>,
            epoch: u64,
        ) {
            let mut seen = vec![false; range.len()];
            loop {
                match stream.next().await.unwrap().unwrap() {
                    Message::Chunk(chunk) => {
                        for (actual_op, row) in chunk.rows() {
                            assert_eq!(actual_op, op);
                            let Some(ScalarRefImpl::Int32(pk)) = row.datum_at(0) else {
                                panic!("expected an integer key")
                            };
                            assert_eq!(row.datum_at(1), Some(ScalarRefImpl::Int32(pk + 1)));
                            let index = pk as usize - actor * ROWS;
                            assert!(range.contains(&index));
                            assert!(!std::mem::replace(&mut seen[index - range.start], true));
                        }
                    }
                    Message::Barrier(b) => {
                        assert_eq!(b.epoch.curr, test_epoch(epoch));
                        break;
                    }
                    _ => panic!("unexpected watermark"),
                }
            }
            assert!(seen.into_iter().all(|x| x));
        }

        tokio::time::pause();
        let mut previous = u128::MAX;
        for limit in [10, 20, 40] {
            let stores = (0..ACTORS).map(|_| MemoryStateStore::new()).collect_vec();
            let mut epoch = 1;
            // Commit all initial values, then discard the executors to guarantee cold caches.
            for (actor, store) in stores.iter().enumerate() {
                let mut stream = make_actor(store.clone(), actor, limit, 1, 0..ROWS, Op::Insert).await;
                let mut next = 1;
                for lo in (0..ROWS).step_by(GROUP) {
                    next += 1;
                    drain_group(&mut stream, actor, Op::Insert, lo..(lo + GROUP).min(ROWS), next).await;
                }
                epoch = next;
            }

            cold_probe::start();
            let mut service_ms = Vec::new();
            // Restart the four executors at a completed in-memory barrier and
            // supply exactly the remaining input. This is not CDC offset recovery.
            for range in [0..REBUILD_AT, REBUILD_AT..ROWS] {
                let mut streams = Vec::new();
                for (actor, store) in stores.iter().enumerate() {
                    streams.push(make_actor(store.clone(), actor, limit, epoch, range.clone(), Op::Delete).await);
                }
                for lo in range.clone().step_by(GROUP) {
                    epoch += 1;
                    let hi = (lo + GROUP).min(range.end);
                    let started = Instant::now();
                    join_all(streams.iter_mut().enumerate().map(|(actor, stream)| {
                        drain_group(stream, actor, Op::Delete, lo..hi, epoch)
                    })).await;
                    service_ms.push(started.elapsed().as_millis());
                }
            }
            let (lookups, peak) = cold_probe::stop();
            assert_eq!(lookups, ROWS * ACTORS);
            assert_eq!(peak, limit * ACTORS);
            let elapsed_ms: u128 = service_ms.iter().sum();
            assert!(elapsed_ms > 0 && elapsed_ms < previous);
            previous = elapsed_ms;

            // Read every key independently from the committed state after the last barrier.
            for (actor, store) in stores.iter().enumerate() {
                let table = BatchTable::for_test(
                    store.clone(), TableId::new(1),
                    vec![ColumnDesc::unnamed(0.into(), DataType::Int32), ColumnDesc::unnamed(1.into(), DataType::Int32)],
                    vec![OrderType::ascending()], vec![0], vec![0, 1],
                );
                for index in 0..ROWS {
                    let pk = (actor * ROWS + index) as i32;
                    let key = OwnedRow::new(vec![Some(pk.into())]);
                    assert_eq!(table.get_row(&key, HummockReadEpoch::NoWait(u64::MAX)).await.unwrap(), None);
                }
            }
            println!(
                "MATERIALIZE_MEMORY_VIRTUAL limit={limit} actors={ACTORS} delay_ms=20 deletes={lookups} peak={peak} virtual_ms={elapsed_ms} virtual_rows_per_s={:.1} group_service_ms={service_ms:?} old_values_ok=true remaining=0 executor_rebuild=true",
                (ROWS * ACTORS * 1000) as f64 / elapsed_ms as f64
            );
        }
    }

"""
executor = executor.replace(start, fixture + start)
cache.write_text(source)
materialize.write_text(executor)
manifest.write_text(toml)
print("Installed virtual-time MemoryStateStore comparison in v3.1.0 checkout")
