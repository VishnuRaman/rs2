use futures::future::join_all;
use futures_util::stream::StreamExt;
use rand::{thread_rng, Rng};
use rs2_stream::error::StreamResult;
use rs2_stream::rs2::*;
use rs2_stream::rs2_stream_ext::RS2StreamExt;
use std::collections::{HashMap, HashSet};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Semaphore};
use tokio::time::{sleep, timeout};

// ---------------------------------------------------------------------------
// The ordered contract: par_eval_map_rs2 preserves source order
// ---------------------------------------------------------------------------

#[tokio::test]
async fn par_eval_map_preserves_order_under_skewed_delays() {
    // Earlier items sleep LONGER than later ones, so under any
    // completion-order implementation the tail overtakes the head. The
    // previous version of this file never asserted order at all — every
    // comparison sorted both sides first ("parallel might be out of order"),
    // which is exactly backwards for the ordered variant: par_eval_map's
    // historical bug WAS reordering, and 1300 lines of tests could not see it.
    const N: u64 = 40;
    let out: Vec<u64> = from_iter(0..N)
        .par_eval_map_rs2(8, |x| async move {
            // 0 sleeps 40ms, 39 sleeps 1ms.
            sleep(Duration::from_millis(N - x)).await;
            x * 2
        })
        .collect()
        .await;

    let expected: Vec<u64> = (0..N).map(|x| x * 2).collect();
    assert_eq!(out, expected, "ordered variant must emit in source order");
}

#[tokio::test]
async fn par_eval_map_runs_futures_concurrently() {
    // Real parallelism, measured two ways at once: a semaphore-style gauge of
    // in-flight futures, and a wall-clock bound no sequential run can meet.
    let concurrency = 10usize;
    let n = 40usize;
    let per_item = Duration::from_millis(25);

    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));

    let start = Instant::now();
    let out: Vec<usize> = from_iter(0..n)
        .par_eval_map_rs2(concurrency, {
            let in_flight = Arc::clone(&in_flight);
            let peak = Arc::clone(&peak);
            move |x| {
                let in_flight = Arc::clone(&in_flight);
                let peak = Arc::clone(&peak);
                async move {
                    let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    sleep(per_item).await;
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    x
                }
            }
        })
        .collect()
        .await;
    let elapsed = start.elapsed();

    assert_eq!(out, (0..n).collect::<Vec<_>>());

    let peak = peak.load(Ordering::SeqCst);
    assert!(
        peak > 1,
        "no two futures were ever in flight together — this ran sequentially"
    );
    assert!(
        peak <= concurrency,
        "{} futures in flight exceeds the concurrency limit of {}",
        peak,
        concurrency
    );

    // Sequential is 40 * 25ms = 1s. Ten-way concurrency needs ~100ms; even a
    // heavily loaded machine has no business taking 7x that.
    assert!(
        elapsed < Duration::from_millis(700),
        "40 x 25ms at concurrency 10 took {:?} — not concurrent",
        elapsed
    );
}

#[tokio::test]
async fn par_eval_map_respects_a_semaphore_bounded_resource() {
    // The classic connection-pool shape: 20-way stream concurrency contending
    // for 5 permits. The pool must saturate (proving the stream really runs
    // that wide) and never over-admit.
    let max_connections = 5;
    let pool = Arc::new(Semaphore::new(max_connections));
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));

    let n = 100usize;
    let out: Vec<usize> = from_iter(0..n)
        .par_eval_map_rs2(20, {
            let pool = Arc::clone(&pool);
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            move |x| {
                let pool = Arc::clone(&pool);
                let active = Arc::clone(&active);
                let peak = Arc::clone(&peak);
                let work = Duration::from_millis(thread_rng().gen_range(5..15));
                async move {
                    let _permit = pool.acquire().await.unwrap();
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    sleep(work).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    x * 3
                }
            }
        })
        .collect()
        .await;

    // Order survives the contention as well.
    assert_eq!(out, (0..n).map(|x| x * 3).collect::<Vec<_>>());

    let peak = peak.load(Ordering::SeqCst);
    assert!(peak <= max_connections, "pool over-admitted: {}", peak);
    assert_eq!(
        peak, max_connections,
        "100 items at 20-way concurrency must saturate a 5-permit pool"
    );
}

#[tokio::test]
async fn par_eval_map_parallel_equals_sequential() {
    // Same values, same order — not "same multiset". The old property test
    // sorted both sides before comparing, so it held even while par_eval_map
    // reordered. Shuffled input so order isn't accidentally equal to sorted.
    for size in [1usize, 10, 100, 500] {
        let mut input: Vec<usize> = (0..size).collect();
        for i in (1..input.len()).rev() {
            input.swap(i, thread_rng().gen_range(0..=i));
        }

        let sequential: Vec<usize> = from_iter(input.clone()).map_rs2(|x| x * 2).collect().await;
        let parallel: Vec<usize> = from_iter(input)
            // Each future takes a different number of polls to finish. With
            // futures that are ready on the first poll (as this test had)
            // nothing can complete out of order, so an implementation that
            // emitted in completion order passed just the same.
            .par_eval_map_rs2(4, |x| async move {
                for _ in 0..(x % 5) {
                    tokio::task::yield_now().await;
                }
                x * 2
            })
            .collect()
            .await;

        assert_eq!(
            parallel, sequential,
            "size {}: parallel must equal sequential exactly, order included",
            size
        );
    }
}

#[tokio::test]
async fn par_eval_map_accepts_zero_concurrency() {
    // Degenerate argument: clamps to 1 rather than panicking or hanging.
    let out = timeout(
        Duration::from_secs(5),
        from_iter(0..10u64)
            .par_eval_map_rs2(0, |x| async move { x })
            .collect::<Vec<_>>(),
    )
    .await
    .expect("concurrency 0 must not hang");
    assert_eq!(out, (0..10).collect::<Vec<_>>());
}

// ---------------------------------------------------------------------------
// The unordered contract: par_eval_map_unordered_rs2 emits on completion
// ---------------------------------------------------------------------------

#[tokio::test]
async fn par_eval_map_unordered_does_not_wait_for_a_slow_head() {
    // Item 0 sleeps 500ms; everything else is instant. The ordered variant
    // cannot emit anything until the head finishes; the unordered one must let
    // the fast items past it. Deterministic given the 500ms margin.
    let mut s = from_iter(0..10u64).par_eval_map_unordered_rs2(4, |x| async move {
        if x == 0 {
            sleep(Duration::from_millis(500)).await;
        }
        x
    });

    let first = s.next().await.expect("stream must produce items");
    assert_ne!(
        first, 0,
        "first emission was the slow head — this is completion order's job to avoid"
    );

    // Nothing is lost or duplicated.
    let mut rest: Vec<u64> = s.collect().await;
    rest.push(first);
    rest.sort_unstable();
    assert_eq!(rest, (0..10).collect::<Vec<_>>());
}

#[tokio::test]
async fn par_eval_map_unordered_delivers_everything_under_load() {
    let n = 500usize;
    let counter = Arc::new(AtomicUsize::new(0));
    let out: Vec<usize> = from_iter(0..n)
        .par_eval_map_unordered_rs2(20, {
            let counter = Arc::clone(&counter);
            move |x| {
                let counter = Arc::clone(&counter);
                let d = Duration::from_millis(thread_rng().gen_range(1..5));
                async move {
                    sleep(d).await;
                    counter.fetch_add(1, Ordering::SeqCst);
                    x
                }
            }
        })
        .collect()
        .await;

    assert_eq!(counter.load(Ordering::SeqCst), n);
    let unique: HashSet<usize> = out.iter().copied().collect();
    assert_eq!(unique.len(), n, "every item exactly once, any order");
}

// ---------------------------------------------------------------------------
// Shared state under concurrency
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_side_effects_are_neither_lost_nor_duplicated() {
    // One pass covering what four near-identical tests used to check: an
    // atomic counter, a mutex map, and a mutex vec written from 20-way
    // concurrent futures, then verified exactly — plus the order assertion
    // none of them made.
    let n = 500usize;
    let counter = Arc::new(AtomicUsize::new(0));
    let map = Arc::new(Mutex::new(HashMap::new()));
    let vec = Arc::new(Mutex::new(Vec::new()));

    let out: Vec<usize> = from_iter(0..n)
        .par_eval_map_rs2(20, {
            let counter = Arc::clone(&counter);
            let map = Arc::clone(&map);
            let vec = Arc::clone(&vec);
            move |x| {
                let counter = Arc::clone(&counter);
                let map = Arc::clone(&map);
                let vec = Arc::clone(&vec);
                let d = Duration::from_millis(thread_rng().gen_range(1..5));
                async move {
                    sleep(d).await;
                    counter.fetch_add(1, Ordering::SeqCst);
                    *map.lock().await.entry(x % 10).or_insert(0usize) += 1;
                    vec.lock().await.push(x);
                    x
                }
            }
        })
        .collect()
        .await;

    assert_eq!(out, (0..n).collect::<Vec<_>>(), "output order preserved");
    assert_eq!(counter.load(Ordering::SeqCst), n);

    let map = map.lock().await;
    assert_eq!(map.values().sum::<usize>(), n);
    for bucket in 0..10 {
        assert_eq!(map.get(&bucket), Some(&(n / 10)), "bucket {}", bucket);
    }

    let mut side = vec.lock().await.clone();
    side.sort_unstable();
    assert_eq!(side, (0..n).collect::<Vec<_>>(), "side channel complete");
}

#[tokio::test]
async fn stream_handles_move_across_tasks() {
    // RS2Stream is Send: hand each spawned task its own stream and confirm
    // exactly-once processing across the union. (The old "multiple consumers"
    // test held one Mutex<Stream> across each consumer's whole loop, which
    // serialised everything and mostly exercised tokio's Mutex.)
    let n = 1000usize;
    let tasks = 5usize;

    let handles: Vec<_> = (0..tasks)
        .map(|t| {
            let data: Vec<usize> = (0..n).filter(|x| x % tasks == t).collect();
            tokio::spawn(async move {
                from_iter(data)
                    .map_rs2(|x| x * 2)
                    .collect::<Vec<usize>>()
                    .await
            })
        })
        .collect();

    let mut all: Vec<usize> = join_all(handles)
        .await
        .into_iter()
        .flat_map(|r| r.unwrap())
        .collect();
    all.sort_unstable();

    assert_eq!(all, (0..n).map(|x| x * 2).collect::<Vec<_>>());
}

#[tokio::test]
async fn pipeline_with_cross_stage_locks_completes() {
    // Two par_eval_map stages contending for the same pair of mutexes, both
    // acquiring in the same A-then-B order. Must complete (10s watchdog), and
    // because both stages are the ordered variant, exactly.
    let a = Arc::new(Mutex::new(()));
    let b = Arc::new(Mutex::new(()));
    let n = 50usize;

    let stage = |a: Arc<Mutex<()>>, b: Arc<Mutex<()>>, f: fn(usize) -> usize| {
        move |x: usize| {
            let a = Arc::clone(&a);
            let b = Arc::clone(&b);
            async move {
                let _ga = a.lock().await;
                sleep(Duration::from_millis(1)).await;
                let _gb = b.lock().await;
                f(x)
            }
        }
    };

    let out = timeout(
        Duration::from_secs(10),
        from_iter(0..n)
            .par_eval_map_rs2(10, stage(Arc::clone(&a), Arc::clone(&b), |x| x * 2))
            .par_eval_map_rs2(10, stage(a, b, |x| x + 1))
            .collect::<Vec<_>>(),
    )
    .await
    .expect("deadlocked: same-order lock acquisition must not deadlock");

    assert_eq!(out, (0..n).map(|x| x * 2 + 1).collect::<Vec<_>>());
}

// ---------------------------------------------------------------------------
// Backpressure under concurrent load
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_backpressure_handling() {
    // Block strategy ahead of a slow parallel consumer: everything arrives, in
    // order — Block never drops and par_eval_map is the ordered variant, so
    // sorting before comparing (as this test used to) would mask a reorder.
    let n = 300usize;
    let out: Vec<usize> = from_iter(0..n)
        .auto_backpressure_with_rs2(BackpressureConfig {
            strategy: BackpressureStrategy::Block,
            buffer_size: 10,
            low_watermark: Some(2),
            high_watermark: Some(8),
        })
        .par_eval_map_rs2(5, |x| async move {
            sleep(Duration::from_millis(if x % 10 == 0 { 10 } else { 1 })).await;
            x
        })
        .collect()
        .await;
    assert_eq!(out, (0..n).collect::<Vec<_>>(), "Block must not drop or reorder");

    // DropOldest ahead of a consumer that cannot keep up: items are shed, and
    // what survives is still in source order with the newest retained.
    let n = 1000usize;
    let out: Vec<usize> = from_iter(0..n)
        .auto_backpressure_with_rs2(BackpressureConfig {
            strategy: BackpressureStrategy::DropOldest,
            buffer_size: 5,
            // Watermarks apply only to Block; None keeps this config honest.
            low_watermark: None,
            high_watermark: None,
        })
        .par_eval_map_rs2(3, |x| async move {
            sleep(Duration::from_millis(10)).await;
            x
        })
        .collect()
        .await;

    assert!(
        out.len() < n,
        "a 5-slot DropOldest buffer against a 10ms consumer must shed load"
    );
    assert!(!out.is_empty());
    assert!(
        out.windows(2).all(|w| w[0] < w[1]),
        "dropping must not reorder or duplicate"
    );
    assert_eq!(
        *out.last().unwrap(),
        n - 1,
        "drop-oldest keeps the newest item"
    );
}

// ---------------------------------------------------------------------------
// Resource cleanup under concurrency
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bracket_releases_after_a_completed_parallel_run() {
    let active = Arc::new(AtomicUsize::new(0));

    let stream = bracket(
        {
            let active = Arc::clone(&active);
            async move {
                active.fetch_add(1, Ordering::SeqCst);
                active
            }
        },
        |resource| {
            from_iter(0..100usize).par_eval_map_rs2(10, {
                let resource = Arc::clone(&resource);
                move |x| {
                    let resource = Arc::clone(&resource);
                    async move {
                        assert!(
                            resource.load(Ordering::SeqCst) > 0,
                            "resource must be live while futures run"
                        );
                        sleep(Duration::from_millis(1)).await;
                        x
                    }
                }
            })
        },
        |resource: Arc<AtomicUsize>| async move {
            resource.fetch_sub(1, Ordering::SeqCst);
        },
    );

    let out: Vec<usize> = stream.collect().await;
    assert_eq!(out, (0..100).collect::<Vec<_>>());
    assert_eq!(
        active.load(Ordering::SeqCst),
        0,
        "release must run when the stream completes"
    );
}

#[tokio::test]
async fn bracket_releases_when_the_consumer_stops_early() {
    // The previous version of this test set the counter to 0 by hand
    // ("Manually cleaned up resources after early cancellation") and then
    // asserted it was 0 — an assertion that could not fail. Release-on-drop is
    // library behaviour now, so assert it for real.
    let active = Arc::new(AtomicUsize::new(0));

    {
        let mut stream = bracket(
            {
                let active = Arc::clone(&active);
                async move {
                    active.fetch_add(1, Ordering::SeqCst);
                    active
                }
            },
            |resource| {
                from_iter(0..1000usize).par_eval_map_rs2(10, {
                    let resource = Arc::clone(&resource);
                    move |x| {
                        let resource = Arc::clone(&resource);
                        async move {
                            assert!(resource.load(Ordering::SeqCst) > 0);
                            sleep(Duration::from_millis(5)).await;
                            x
                        }
                    }
                })
            },
            |resource: Arc<AtomicUsize>| async move {
                resource.fetch_sub(1, Ordering::SeqCst);
            },
        );

        let mut taken = Vec::new();
        while let Some(item) = stream.next().await {
            taken.push(item);
            if taken.len() >= 10 {
                break; // walk away mid-stream; the guard must release
            }
        }
        assert_eq!(taken, (0..10).collect::<Vec<_>>());
    } // stream dropped here

    // Release is spawned from Drop; give the runtime a moment to run it.
    for _ in 0..50 {
        if active.load(Ordering::SeqCst) == 0 {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        active.load(Ordering::SeqCst),
        0,
        "release must run when the consumer abandons the stream early"
    );
}

// ---------------------------------------------------------------------------
// Timeouts
// ---------------------------------------------------------------------------

#[tokio::test]
async fn per_item_timeouts_inside_parallel_futures() {
    // Application-level timeout around each future's own work: deterministic
    // split — every 10th item takes 200ms against a 100ms budget, the rest
    // finish in 10ms.
    let n = 100usize;
    let results: Vec<Result<usize, String>> = from_iter(0..n)
        .par_eval_map_rs2(10, |x| async move {
            let work = if x % 10 == 0 {
                Duration::from_millis(200)
            } else {
                Duration::from_millis(10)
            };
            match timeout(Duration::from_millis(100), sleep(work)).await {
                Ok(()) => Ok(x * 2),
                Err(_) => Err(format!("item {} timed out", x)),
            }
        })
        .collect()
        .await;

    assert_eq!(results.len(), n);
    let ok = results.iter().filter(|r| r.is_ok()).count();
    let err = results.iter().filter(|r| r.is_err()).count();
    assert_eq!(err, n / 10, "exactly the 200ms items must time out");
    assert_eq!(ok, n - n / 10);

    // Ordered variant: each slot holds its own item's result.
    for (i, r) in results.iter().enumerate() {
        match r {
            Ok(v) => assert_eq!(*v, i * 2),
            Err(_) => assert_eq!(i % 10, 0, "item {} should not have timed out", i),
        }
    }
}

#[tokio::test]
async fn timeout_rs2_reports_stalls_without_losing_items() {
    // timeout_rs2 is a per-gap watchdog: a stall longer than the budget yields
    // Err(Timeout) and the stream CONTINUES — the delayed item still arrives as
    // a later Ok. The old test asserted `successful + timed_out >= item_count`
    // with a shrug ("might not exactly equal"); this is the actual contract.
    let results: Vec<StreamResult<u64>> = from_iter(0..20u64)
        .par_eval_map_rs2(1, |x| async move {
            if x == 5 {
                sleep(Duration::from_millis(250)).await; // one long stall
            }
            x
        })
        .timeout_rs2(Duration::from_millis(100))
        .collect()
        .await;

    let oks: Vec<u64> = results.iter().filter_map(|r| r.as_ref().ok().copied()).collect();
    let errs = results.iter().filter(|r| r.is_err()).count();

    assert_eq!(
        oks,
        (0..20).collect::<Vec<u64>>(),
        "a stall must not lose or reorder items"
    );
    assert!(errs >= 1, "a 250ms stall against a 100ms budget must be reported");
    assert_eq!(results.len(), oks.len() + errs);
}
