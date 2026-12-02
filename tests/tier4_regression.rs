//! Regression tests from the full re-review (tier 4).
//!
//! Every test here was written to assert the *correct* behaviour and failed
//! against the code as it stood before the corresponding fix.

use futures_util::stream::{StreamExt, TryStreamExt};
use rs2_stream::advanced_analytics::*;
use rs2_stream::pipeline::builder::{Pipeline, PipelineConfig};
use rs2_stream::priority_queue::PriorityQueue;
use rs2_stream::queue::Queue;
use rs2_stream::rs2::*;
use rs2_stream::state::*;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::time::timeout;

// ---------------------------------------------------------------------------
// try_bracket_case: a consumer that stops AT the error must still see Errored
// ---------------------------------------------------------------------------

#[tokio::test]
async fn try_bracket_case_reports_errored_to_a_short_circuiting_consumer() {
    let seen: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let seen2 = seen.clone();

    let s = try_bracket_case(
        async { 1u8 },
        |_| from_iter(vec![Ok(1u32), Err("boom".to_string()), Ok(3)]),
        move |_, case: ExitCase<String>| async move {
            *seen2.lock().unwrap() = Some(match case {
                ExitCase::Completed => "completed".into(),
                ExitCase::Canceled => "canceled".into(),
                ExitCase::Errored(e) => format!("errored:{e}"),
            });
        },
    );

    // `try_collect` returns at the first Err and drops the stream without
    // polling again -- the way fallible streams are normally consumed.
    let res: Result<Vec<u32>, String> = s.try_collect().await;
    assert_eq!(res, Err("boom".to_string()));

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(seen.lock().unwrap().as_deref(), Some("errored:boom"));
}

// ---------------------------------------------------------------------------
// PriorityQueue: a waiting consumer must be woken by a buffered enqueue
// ---------------------------------------------------------------------------

#[tokio::test]
async fn priority_queue_wakes_a_parked_consumer() {
    let q = Arc::new(PriorityQueue::<&'static str, u8>::bounded(16, 4));
    let q2 = q.clone();
    let consumer = tokio::spawn(async move {
        let mut s = Box::pin(q2.dequeue());
        s.next().await
    });
    // Let the consumer park on the empty queue.
    tokio::time::sleep(Duration::from_millis(50)).await;
    q.enqueue("job", 9).await.unwrap();

    let got = timeout(Duration::from_secs(2), consumer)
        .await
        .expect("consumer was never woken by the enqueue")
        .unwrap();
    assert_eq!(got, Some("job"));
}

#[tokio::test]
async fn priority_queue_overflow_item_does_not_jump_the_buffer() {
    let q = Arc::new(PriorityQueue::<&'static str, u8>::bounded(16, 2));
    let q2 = q.clone();
    let consumer = tokio::spawn(async move {
        let s = Box::pin(q2.dequeue());
        s.collect::<Vec<_>>().await
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    q.enqueue("hi-1", 9).await.unwrap();
    q.enqueue("hi-2", 9).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    q.close();
    let got = timeout(Duration::from_secs(2), consumer).await.unwrap().unwrap();
    assert_eq!(got, vec!["hi-1", "hi-2"]);
}

// ---------------------------------------------------------------------------
// map_parallel: a live source must not have items held back for a batch
// ---------------------------------------------------------------------------

#[tokio::test]
async fn map_parallel_does_not_withhold_items_on_a_live_source() {
    let q = Arc::new(Queue::<u32>::unbounded());
    let mut out = q.dequeue().boxed().map_parallel_rs2(|x| x * 2);

    for i in 1..=5u32 {
        q.enqueue(i).await.unwrap();
        // Request/response: each result must arrive before the next is sent.
        let got = timeout(Duration::from_secs(2), out.next())
            .await
            .unwrap_or_else(|_| panic!("item {i} was held back waiting for a fuller batch"));
        assert_eq!(got, Some(i * 2));
    }
}

// ---------------------------------------------------------------------------
// zip_with must end as soon as either side ends
// ---------------------------------------------------------------------------

#[tokio::test]
async fn zip_with_ends_when_one_side_ends_and_the_other_is_pending() {
    let right = futures_util::stream::iter(vec![10, 20, 30])
        .chain(futures_util::stream::pending())
        .boxed();
    let out = timeout(
        Duration::from_secs(2),
        zip_with(from_iter(vec![1, 2, 3]), right, |a, b| a + b).collect::<Vec<_>>(),
    )
    .await
    .expect("zip_with hung although the left side had ended");
    assert_eq!(out, vec![11, 22, 33]);
}

// ---------------------------------------------------------------------------
// merge_either must not starve the right side behind a busy left side
// ---------------------------------------------------------------------------

#[tokio::test]
async fn merge_either_does_not_starve_the_right_side() {
    let out = merge_either(repeat(1u32), from_iter(vec!["stop"]))
        .take(1000)
        .collect::<Vec<_>>()
        .await;
    assert!(
        out.iter().any(|e| matches!(e, Either::Right("stop"))),
        "1000 items from the left and the right side was never polled"
    );
}

// ---------------------------------------------------------------------------
// throttle / metered: the period runs from the previous emission
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn metered_does_not_delay_a_source_that_is_already_slower() {
    // Items arrive every 5s; a 2s meter has nothing to do.
    let start = tokio::time::Instant::now();
    let src = tick(Duration::from_secs(5), ()).take(4).boxed();
    let stamps: Vec<u64> = metered(src, Duration::from_secs(2))
        .map(|_| start.elapsed().as_secs())
        .collect()
        .await;
    assert_eq!(stamps, vec![0, 5, 10, 15]);
}

// ---------------------------------------------------------------------------
// group_within: a huge size bound means "flush on timeout", not "allocate it"
// ---------------------------------------------------------------------------

#[tokio::test]
async fn group_within_accepts_an_unbounded_size() {
    let out = group_within(from_iter(vec![1u64, 2, 3]), usize::MAX, Duration::from_millis(50))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(out, vec![vec![1, 2, 3]]);
}

// ---------------------------------------------------------------------------
// Bounded buffers: producer lifecycle
// ---------------------------------------------------------------------------

/// A source that records when it has been dropped.
fn tracked_source(dropped: Arc<AtomicBool>, pulled: Arc<AtomicUsize>) -> RS2Stream<u64> {
    struct Flag(Arc<AtomicBool>);
    impl Drop for Flag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let flag = Flag(dropped);
    futures_util::stream::unfold((0u64, flag), move |(n, flag)| {
        let pulled = pulled.clone();
        async move {
            pulled.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            Some((n, (n + 1, flag)))
        }
    })
    .boxed()
}

#[tokio::test]
async fn dropping_an_unpolled_buffer_stops_its_producer() {
    for which in ["drop_oldest", "watermark", "prefetch"] {
        let dropped = Arc::new(AtomicBool::new(false));
        let pulled = Arc::new(AtomicUsize::new(0));
        let src = tracked_source(dropped.clone(), pulled.clone());
        let s = match which {
            "drop_oldest" => auto_backpressure_drop_oldest(src, 8),
            "watermark" => auto_backpressure_watermark(src, 16, 2, 8),
            _ => prefetch(src, 8),
        };
        drop(s); // never polled
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            dropped.load(Ordering::SeqCst),
            "{which}: the source is still alive after its output was dropped"
        );
    }
}

#[tokio::test]
async fn a_dropped_buffer_releases_an_idle_source() {
    // The source never produces again, so the producer is parked inside
    // `next()` when the consumer goes away.
    for which in ["drop_oldest", "watermark", "prefetch"] {
        let dropped = Arc::new(AtomicBool::new(false));
        struct Flag(Arc<AtomicBool>);
        impl Drop for Flag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let flag = Flag(dropped.clone());
        let src = futures_util::stream::iter(vec![1u64])
            .chain(futures_util::stream::pending())
            .map(move |x| {
                let _keep = &flag;
                x
            })
            .boxed();
        let mut s = match which {
            "drop_oldest" => auto_backpressure_drop_oldest(src, 8),
            "watermark" => auto_backpressure_watermark(src, 16, 2, 8),
            _ => prefetch(src, 8),
        };
        assert_eq!(s.next().await, Some(1));
        drop(s);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            dropped.load(Ordering::SeqCst),
            "{which}: an idle source was kept alive by a detached producer"
        );
    }
}

#[tokio::test]
async fn a_source_panic_reaches_the_consumer_instead_of_hanging() {
    for which in ["watermark", "drop_newest", "prefetch"] {
        let src = from_iter(0..10u64)
            .map(|x| if x == 5 { panic!("bad record") } else { x })
            .boxed();
        let s = match which {
            "watermark" => auto_backpressure(src, BackpressureConfig::default()),
            "drop_newest" => auto_backpressure_drop_newest(src, 64),
            _ => prefetch(src, 4),
        };
        let handle = tokio::spawn(async move { s.collect::<Vec<_>>().await });
        let joined = timeout(Duration::from_secs(2), handle)
            .await
            .unwrap_or_else(|_| panic!("{which}: consumer hung after the source panicked"));
        assert!(
            joined.is_err(),
            "{which}: a source panic was swallowed and the stream ended as if complete"
        );
    }
}

#[tokio::test]
async fn block_buffer_honours_buffer_size_with_default_watermarks() {
    // Raising buffer_size and leaving the rest at default must enlarge the
    // buffer; the fixed 25/75 defaults used to cap it at 75 regardless.
    let pulled = Arc::new(AtomicUsize::new(0));
    let p = pulled.clone();
    let src = from_iter(0..10_000u64)
        .map(move |x| {
            p.fetch_add(1, Ordering::SeqCst);
            x
        })
        .boxed();
    let mut s = auto_backpressure(
        src,
        BackpressureConfig { buffer_size: 1000, ..Default::default() },
    );
    assert_eq!(s.next().await, Some(0));
    tokio::time::sleep(Duration::from_millis(200)).await;
    let ahead = pulled.load(Ordering::SeqCst);
    assert!(ahead > 500, "producer stopped {ahead} items in with a buffer of 1000");
    assert!(ahead <= 1010, "producer ran {ahead} items ahead of a buffer of 1000");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn watermark_buffer_survives_contention() {
    // Tightest hysteresis, so the producer pauses on every item.
    for round in 0..300 {
        let s = auto_backpressure_watermark(from_iter(0..200u64), 4, 0, 1);
        let out = timeout(Duration::from_secs(5), s.collect::<Vec<_>>())
            .await
            .unwrap_or_else(|_| panic!("round {round}: producer and consumer both parked"));
        assert_eq!(out.len(), 200);
    }
}

// ---------------------------------------------------------------------------
// Queue::len must never wrap
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_len_never_wraps_under_contention() {
    let q = Arc::new(Queue::<u32>::bounded(4));
    let worst = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));

    let (q1, w1, s1) = (q.clone(), worst.clone(), stop.clone());
    let monitor = tokio::spawn(async move {
        while !s1.load(Ordering::Relaxed) {
            w1.fetch_max(q1.len(), Ordering::Relaxed);
            tokio::task::yield_now().await;
        }
    });
    let q2 = q.clone();
    let consumer = tokio::spawn(async move {
        let mut s = Box::pin(q2.dequeue());
        let mut n = 0u32;
        while s.next().await.is_some() {
            n += 1;
        }
        n
    });
    for i in 0..50_000u32 {
        q.enqueue(i).await.unwrap();
    }
    q.close();
    assert_eq!(consumer.await.unwrap(), 50_000);
    stop.store(true, Ordering::Relaxed);
    monitor.await.unwrap();
    let worst = worst.load(Ordering::Relaxed);
    assert!(worst <= 8, "Queue::len() reported {worst} for a queue of capacity 4");
}

// ---------------------------------------------------------------------------
// Pipeline::branch must deliver every item to every sink
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pipeline_branch_does_not_lose_items_past_the_buffer() {
    let a = Arc::new(AtomicUsize::new(0));
    let b = Arc::new(AtomicUsize::new(0));
    let (a2, b2) = (a.clone(), b.clone());

    Pipeline::<u32>::new()
        .with_config(PipelineConfig {
            name: "branch-loss".into(),
            buffer_size: 64,
            enable_metrics: false,
        })
        .source(|| from_iter(0..10_000u32))
        .branch(
            "fan-out",
            move |s| {
                let a2 = a2.clone();
                Box::pin(async move {
                    a2.fetch_add(s.count().await, Ordering::SeqCst);
                })
            },
            move |s| {
                let b2 = b2.clone();
                Box::pin(async move {
                    b2.fetch_add(s.count().await, Ordering::SeqCst);
                })
            },
        )
        .run()
        .await
        .expect("pipeline");

    assert_eq!(a.load(Ordering::SeqCst), 10_000, "sink A lost items");
    assert_eq!(b.load(Ordering::SeqCst), 10_000, "sink B lost items");
}

// ---------------------------------------------------------------------------
// Stateful operators
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct Ev {
    user_id: String,
    n: u64,
}

fn by_user() -> CustomKeyExtractor<impl Fn(&Ev) -> String + Send + Sync + Clone + 'static> {
    CustomKeyExtractor::new(|e: &Ev| e.user_id.clone())
}

#[tokio::test]
async fn group_by_does_not_discard_groups_past_ten_thousand_keys() {
    let evs: Vec<Ev> = (0..20_000u64)
        .map(|n| Ev { user_id: format!("u{n}"), n })
        .collect();
    let out = futures_util::stream::iter(evs)
        .stateful_group_by_rs2(StateConfig::default(), by_user(), |key, items, _state| {
            Box::pin(async move { Ok((key, items.len())) })
        })
        .collect::<Vec<_>>()
        .await;
    let total: usize = out.iter().filter_map(|r| r.as_ref().ok()).map(|(_, n)| *n).sum();
    assert_eq!(total, 20_000, "events vanished without being passed to the group function");
}

#[tokio::test]
async fn deduplicate_forever_still_emits_first_occurrences() {
    let evs = vec![
        Ev { user_id: "a".into(), n: 1 },
        Ev { user_id: "b".into(), n: 2 },
        Ev { user_id: "a".into(), n: 3 },
    ];
    let out = futures_util::stream::iter(evs)
        .stateful_deduplicate_rs2(StateConfig::default(), by_user(), Duration::MAX, |e| e)
        .collect::<Vec<_>>()
        .await;
    let ns: Vec<u64> = out.into_iter().filter_map(|r| r.ok()).map(|e| e.n).collect();
    assert_eq!(ns, vec![1, 2]);
}

#[tokio::test]
async fn fold_recovers_after_a_non_finite_accumulator() {
    let evs: Vec<Ev> = (0..4u64).map(|n| Ev { user_id: "u".into(), n }).collect();
    let out = futures_util::stream::iter(evs)
        .stateful_fold_rs2(StateConfig::default(), by_user(), 0.0f64, |acc, e| {
            Box::pin(async move {
                // Event 1 produces NaN; later events produce ordinary numbers.
                Ok(if e.n == 1 { f64::NAN } else { acc.max(0.0) + 1.0 })
            })
        })
        .collect::<Vec<_>>()
        .await;
    // The NaN itself cannot be persisted, so that one event is an error --
    // but it must not wedge the key: later events still fold.
    assert!(out[0].is_ok());
    assert!(out[2].is_ok(), "key wedged after a NaN: {:?}", out[2]);
    assert!(out[3].is_ok(), "key wedged after a NaN: {:?}", out[3]);
}

#[tokio::test]
async fn operators_sharing_a_custom_store_do_not_collide() {
    let store: Arc<dyn StateStorage + Send + Sync> = Arc::new(InMemoryState::new(Duration::from_secs(60)));
    let cfg = StateConfig::new().with_custom_storage(store);
    let evs: Vec<Ev> = (1..=3u64).map(|n| Ev { user_id: "alice".into(), n }).collect();

    let counts = futures_util::stream::iter(evs.clone())
        .stateful_fold_rs2(cfg.clone(), by_user(), 0u64, |acc, _| Box::pin(async move { Ok(acc + 1) }))
        .collect::<Vec<_>>()
        .await;
    let sums = futures_util::stream::iter(evs)
        .stateful_reduce_rs2(cfg, by_user(), 0u64, |acc, e| Box::pin(async move { Ok(acc + e.n) }))
        .collect::<Vec<_>>()
        .await;

    let counts: Vec<u64> = counts.into_iter().filter_map(|r| r.ok()).collect();
    let sums: Vec<u64> = sums.into_iter().filter_map(|r| r.ok()).collect();
    assert_eq!(counts, vec![1, 2, 3]);
    assert_eq!(sums, vec![1, 3, 6], "the reduce started from the fold's state");
}

// ---------------------------------------------------------------------------
// window_by_time: a closed window is never re-emitted, even at the boundary
// ---------------------------------------------------------------------------

#[tokio::test]
async fn window_by_time_does_not_reemit_a_window_at_the_exact_boundary() {
    let base = SystemTime::UNIX_EPOCH + Duration::from_millis(1_700_000_040_000);
    let at = |ms: u64| base + Duration::from_millis(ms);
    let config = TimeWindowConfig {
        window_size: Duration::from_millis(1000),
        slide_interval: Some(Duration::from_millis(1000)),
        watermark_delay: Duration::from_millis(0),
        allowed_lateness: Duration::from_millis(0),
    };
    let windows: Vec<_> = from_iter(vec![at(0), at(1000), at(500)])
        .window_by_time_rs2(config, |t| *t)
        .collect()
        .await;
    let first = windows.iter().filter(|w| w.start_time == base).count();
    assert_eq!(first, 1, "window [0,1s) was emitted {first} times");
}

// ---------------------------------------------------------------------------
// interleave follows FS2: pairs only, no dangling left element
// ---------------------------------------------------------------------------

#[tokio::test]
async fn interleave_emits_only_complete_pairs() {
    let out = interleave(from_iter(vec![1, 3, 5]), from_iter(vec![2]))
        .collect::<Vec<_>>()
        .await;
    assert_eq!(out, vec![1, 2]);
}

// ---------------------------------------------------------------------------
// with_metrics: an early-stopping consumer still gets finalised metrics
// ---------------------------------------------------------------------------

#[tokio::test]
async fn metrics_are_finalised_when_the_consumer_stops_early() {
    let (s, metrics) = with_metrics(
        from_iter(0..1000u32).throttle_rs2(Duration::from_millis(2)),
        "early".to_string(),
        rs2_stream::stream_performance_metrics::HealthThresholds::default(),
    );
    let got = s.take(10).collect::<Vec<_>>().await;
    assert_eq!(got.len(), 10);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let m = metrics.lock().await;
    assert_eq!(m.items_processed, 10);
    assert!(
        m.processing_time > Duration::ZERO,
        "metrics were never finalised: processing_time is zero"
    );
}

// ---------------------------------------------------------------------------
// Second pass: gaps found by the final sweep
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pipeline_run_returns_when_sinks_finish_before_a_quiet_source() {
    // The source goes quiet after three items and never ends. Both sinks take
    // three and return; `run()` must return too rather than wait on a feeder
    // parked in `next()`.
    let res = timeout(
        Duration::from_secs(3),
        Pipeline::<u32>::new()
            .with_config(PipelineConfig {
                name: "early-sinks".into(),
                buffer_size: 8,
                enable_metrics: false,
            })
            .source(|| {
                futures_util::stream::iter(0..3u32)
                    .chain(futures_util::stream::pending())
                    .boxed()
            })
            .branch(
                "fan-out",
                |s| Box::pin(async move { s.take(3).for_each(|_| async {}).await }),
                |s| Box::pin(async move { s.take(3).for_each(|_| async {}).await }),
            )
            .run(),
    )
    .await
    .expect("run() hung after every sink had finished");
    assert!(res.is_ok());
}

#[tokio::test]
async fn priority_queue_keeps_every_accepted_item_across_consumers() {
    // Fill both tiers, then drain with a succession of short-lived consumers.
    // An overflow entry parked inside one consumer's stream would be lost when
    // that stream is dropped.
    let q = Arc::new(PriorityQueue::<u32, u8>::bounded(64, 2));
    for i in 0..20u32 {
        q.enqueue(i, (i % 3) as u8).await.unwrap();
    }
    q.close();
    let mut got = Vec::new();
    loop {
        let mut s = Box::pin(q.dequeue());
        match timeout(Duration::from_secs(2), s.next()).await.expect("dequeue hung") {
            Some(x) => got.push(x),
            None => break,
        }
        // `s` dropped here after a single item.
    }
    got.sort_unstable();
    assert_eq!(got, (0..20).collect::<Vec<_>>());
}

#[tokio::test]
async fn unbounded_durations_do_not_panic() {
    // `Duration::MAX` is how callers say "never" / "no limit".
    let out = group_within(from_iter(vec![1u8, 2, 3]), 2, Duration::MAX)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(out, vec![vec![1, 2], vec![3]]);

    let mut s = throttle(from_iter(vec![1u8, 2]), Duration::MAX);
    assert_eq!(s.next().await, Some(1), "the first item is never delayed");

    let base = SystemTime::UNIX_EPOCH + Duration::from_millis(1_700_000_040_000);
    let windows: Vec<_> = from_iter(vec![base, base + Duration::from_millis(5_000)])
        .window_by_time_rs2(
            TimeWindowConfig {
                window_size: Duration::from_millis(1000),
                slide_interval: Some(Duration::from_millis(1000)),
                watermark_delay: Duration::from_millis(0),
                allowed_lateness: Duration::MAX,
            },
            |t| *t,
        )
        .collect()
        .await;
    assert_eq!(windows.len(), 2, "both windows flush at end of stream");

    let out = par_eval_map_unordered(from_iter(0..4u8), usize::MAX, |x| async move { x })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(out.len(), 4);
}

#[tokio::test]
async fn typed_update_refuses_a_value_that_cannot_be_read_back() {
    let store: Arc<dyn StateStorage + Send + Sync> =
        Arc::new(InMemoryState::new(Duration::from_secs(60)));
    let state = rs2_stream::state::stream_ext::StateAccess::new(store, "k".to_string());

    assert_eq!(state.update(0.0f64, |n| n + 1.0).await.unwrap(), 1.0);
    assert!(state.update(0.0f64, |_| f64::NAN).await.is_err());
    // The key is not wedged: the previous good value is still there.
    assert_eq!(state.update(0.0f64, |n| n + 1.0).await.unwrap(), 2.0);
}

// ---------------------------------------------------------------------------
// Third pass: the design questions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn namespaces_separate_same_kind_operators_on_a_shared_store() {
    let store: Arc<dyn StateStorage + Send + Sync> =
        Arc::new(InMemoryState::new(Duration::from_secs(60)));
    let evs: Vec<Ev> = (1..=3u64).map(|n| Ev { user_id: "alice".into(), n }).collect();

    let count = |cfg: StateConfig, evs: Vec<Ev>| async move {
        futures_util::stream::iter(evs)
            .stateful_fold_rs2(cfg, by_user(), 0u64, |acc, _| Box::pin(async move { Ok(acc + 1) }))
            .filter_map(|r| async move { r.ok() })
            .collect::<Vec<u64>>()
            .await
    };

    // Two folds, same key, same store, different namespaces: independent.
    let a = StateConfig::new().with_custom_storage(store.clone()).namespace("clicks");
    let b = StateConfig::new().with_custom_storage(store.clone()).namespace("views");
    assert_eq!(count(a, evs.clone()).await, vec![1, 2, 3]);
    assert_eq!(count(b, evs.clone()).await, vec![1, 2, 3], "the second fold saw the first one's state");

    // The same namespace again is the same state, deliberately: it resumes.
    let again = StateConfig::new().with_custom_storage(store).namespace("clicks");
    assert_eq!(count(again, evs).await, vec![4, 5, 6]);
}

#[tokio::test]
async fn a_dedup_ttl_longer_than_the_store_ttl_is_honoured() {
    // The store would forget a key after 100ms; the dedup window is 5s.
    let cfg = StateConfig::new()
        .ttl(Duration::from_millis(100))
        .cleanup_interval(Duration::from_millis(50));
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<Ev>();
    let mut out = tokio_stream::wrappers::UnboundedReceiverStream::new(rx)
        .stateful_deduplicate_rs2(cfg, by_user(), Duration::from_secs(5), |e| e);

    tx.send(Ev { user_id: "a".into(), n: 1 }).unwrap();
    assert_eq!(out.next().await.unwrap().unwrap().n, 1);

    // Past the store's TTL, well inside the dedup TTL.
    tokio::time::sleep(Duration::from_millis(400)).await;
    tx.send(Ev { user_id: "a".into(), n: 2 }).unwrap(); // duplicate key
    tx.send(Ev { user_id: "b".into(), n: 3 }).unwrap();

    let next = timeout(Duration::from_secs(2), out.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(next.n, 3, "the duplicate was re-emitted once the store forgot the key");
}
