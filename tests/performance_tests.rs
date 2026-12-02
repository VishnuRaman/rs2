use async_stream::stream;
use futures_util::stream::StreamExt;
use rs2_stream::rs2::*;
use rs2_stream::rs2_stream_ext::RS2StreamExt;
use std::time::{Duration, Instant};
use tokio::time::sleep;

// ---------------------------------------------------------------------------
// Throughput combinators
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn test_rate_limit_backpressure_enforces_items_per_window() {
    // 5 items per 100ms, 12 items: burst of 5 at t=0, 5 at t=100, 2 at t=200.
    // The old version of this function took (stream, capacity) and did no
    // rate limiting at all — it was a plain bounded buffer under a
    // misleading name.
    let start = tokio::time::Instant::now();
    let out: Vec<(u64, u64)> = rate_limit_backpressure(
        from_iter(0..12u64),
        5,
        Duration::from_millis(100),
    )
    .map(|v| (v, start.elapsed().as_millis() as u64))
    .collect()
    .await;

    let values: Vec<u64> = out.iter().map(|(v, _)| *v).collect();
    assert_eq!(values, (0..12).collect::<Vec<_>>(), "order preserved, nothing dropped");

    let stamps: Vec<u64> = out.iter().map(|(_, at)| *at).collect();
    assert_eq!(
        stamps,
        vec![0, 0, 0, 0, 0, 100, 100, 100, 100, 100, 200, 200],
        "at most 5 items per 100ms window, each window's burst immediate"
    );
}

#[tokio::test(start_paused = true)]
async fn test_rate_limit_backpressure_idle_stream_gets_a_fresh_burst() {
    // A source idle past a full window must not be punished for it: the next
    // item opens a fresh window with the full allowance.
    let source = stream! {
        yield 1u64;                                  // t=0, window [0,100)
        yield 2;                                     // t=0
        sleep(Duration::from_millis(250)).await;
        for i in 3..=5 { yield i; }                  // t=250: fresh window
    };

    let start = tokio::time::Instant::now();
    let out: Vec<(u64, u64)> = rate_limit_backpressure(source.boxed(), 2, Duration::from_millis(100))
        .map(|v| (v, start.elapsed().as_millis() as u64))
        .collect()
        .await;

    assert_eq!(
        out,
        vec![(1, 0), (2, 0), (3, 250), (4, 250), (5, 350)],
        "burst of 2 at t=0; idle; fresh burst of 2 at t=250; 5th waits a window"
    );
}

#[tokio::test]
async fn test_throttle() {
    let start = Instant::now();
    let result = throttle(from_iter(vec![1, 2, 3, 4, 5]), Duration::from_millis(50))
        .collect::<Vec<_>>()
        .await;
    let elapsed = start.elapsed();

    assert_eq!(result, vec![1, 2, 3, 4, 5]);
    // The delay sits between items (4 gaps), not after the last one.
    assert!(
        elapsed.as_millis() >= 200,
        "expected at least 4 x 50ms of throttling, got {}ms",
        elapsed.as_millis()
    );
}

#[tokio::test]
async fn test_tick() {
    let start = Instant::now();
    let result = tick(Duration::from_millis(50), 42)
        .take(5)
        .collect::<Vec<_>>()
        .await;
    let elapsed = start.elapsed();

    assert_eq!(result, vec![42, 42, 42, 42, 42]);
    // First tick is immediate, so 5 items need 4 periods.
    assert!(
        elapsed.as_millis() >= 200,
        "expected at least 4 x 50ms, got {}ms",
        elapsed.as_millis()
    );
}

// ---------------------------------------------------------------------------
// par_eval_map — ordered: sorting before comparing would hide the exact
// defect this combinator historically had
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_par_eval_map() {
    // Earlier items take MORE polls to finish, so a completion-ordered
    // implementation would emit them last. Instantly-ready futures cannot
    // tell the two apart.
    let result = par_eval_map(from_iter(vec![1, 2, 3, 4, 5]), 2, |n| async move {
        for _ in 0..(6 - n) {
            tokio::task::yield_now().await;
        }
        n * 2
    })
        .collect::<Vec<_>>()
        .await;
    // Exact order: this is the ordered variant. The old test sorted first
    // ("parallel execution might change the order"), which is preciselythe
    // bug it needed to be able to see.
    assert_eq!(result, vec![2, 4, 6, 8, 10]);
}

#[tokio::test]
async fn test_par_eval_map_unordered() {
    let result =
        par_eval_map_unordered(from_iter(vec![1, 2, 3, 4, 5]), 2, |n| async move { n * 2 })
            .collect::<Vec<_>>()
            .await;
    // Unordered: HERE sorting is the correct comparison.
    let mut sorted = result.clone();
    sorted.sort();
    assert_eq!(sorted, vec![2, 4, 6, 8, 10]);
}

#[tokio::test]
async fn test_par_eval_map_with_delays() {
    // Delays are chosen so completion order differs from source order; the
    // output must still be in source order.
    let stream = from_iter(vec![(1, 100u64), (2, 50), (3, 150), (4, 25), (5, 75)]);

    let start = Instant::now();
    let result = par_eval_map(stream, 3, |(n, delay_ms)| async move {
        sleep(Duration::from_millis(delay_ms)).await;
        n * 2
    })
    .collect::<Vec<_>>()
    .await;
    let elapsed = start.elapsed();

    assert_eq!(result, vec![2, 4, 6, 8, 10], "source order must survive skewed delays");

    // Sequential is 400ms; three-way concurrency needs ~175ms.
    assert!(
        elapsed.as_millis() < 400,
        "expected parallel execution, got {}ms",
        elapsed.as_millis()
    );
}

// ---------------------------------------------------------------------------
// prefetch
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_prefetch() {
    let result = prefetch(from_iter(vec![1, 2, 3, 4, 5]), 2)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);

    // 0 is a passthrough, not a hang or a panic.
    let zero = prefetch(from_iter(vec![1, 2, 3]), 0).collect::<Vec<_>>().await;
    assert_eq!(zero, vec![1, 2, 3]);
}

#[tokio::test]
async fn test_prefetch_rs2() {
    let result = from_iter(vec![1, 2, 3, 4, 5])
        .prefetch_rs2(2)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn test_prefetch_overlaps_producer_with_slow_consumer() {
    // The old version of this test measured prefetch ahead of an instant
    // consumer — a shape prefetch cannot help — found no difference, printed
    // both timings, and asserted nothing ("we don't make a strict assertion").
    //
    // Prefetch buys overlap when the CONSUMER is slow: the producer works
    // ahead into the buffer while the consumer digests. Producer 20ms/item,
    // consumer 20ms/item, 10 items:
    //   without prefetch: strict alternation  ~ 10 * (20 + 20) = 400ms
    //   with prefetch(10): producer runs ahead ~ 20 + 10 * 20  = 220ms
    // Comparing the two runs against each other keeps machine load out of it;
    // the margin only assumes overlap saves SOMETHING of the ~180ms gap.
    let produce = || {
        from_iter(0..10u64).eval_map_rs2(|n| async move {
            sleep(Duration::from_millis(20)).await;
            n
        })
    };
    let consume = |s: RS2Stream<u64>| async move {
        let mut out = Vec::new();
        let mut s = s;
        while let Some(v) = s.next().await {
            sleep(Duration::from_millis(20)).await;
            out.push(v);
        }
        out
    };

    let start = Instant::now();
    let without = consume(produce()).await;
    let elapsed_without = start.elapsed();

    let start = Instant::now();
    let with = consume(produce().prefetch_rs2(10)).await;
    let elapsed_with = start.elapsed();

    assert_eq!(without, with, "prefetch must not change the data");
    assert!(
        elapsed_with + Duration::from_millis(60) < elapsed_without,
        "prefetch bought no overlap: {:?} with vs {:?} without",
        elapsed_with,
        elapsed_without
    );
}

// ---------------------------------------------------------------------------
// debounce / sample — on the virtual clock, with emission TIMESTAMPS
//
// The wall-clock versions asserted values only, which cannot see a debounce
// that fires early: the last item of a burst is the same item either way.
// `start_paused` makes every instant exact and the tests immune to load.
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn test_debounce() {
    let debounce_period = Duration::from_millis(20);

    let source = stream! {
        yield 1;                                    // t=0
        sleep(Duration::from_millis(5)).await;
        yield 2;                                    // t=5
        sleep(Duration::from_millis(5)).await;
        yield 3;                                    // t=10  (quiet until 30)
        sleep(Duration::from_millis(50)).await;
        yield 4;                                    // t=60  (quiet until 80)
        sleep(Duration::from_millis(50)).await;
        yield 5;                                    // t=110
        sleep(Duration::from_millis(5)).await;
        yield 6;                                    // t=115 (timer fires at 135,
        sleep(Duration::from_millis(50)).await;     //  before the source ends)
        yield 7;                                    // t=165, source ends at once:
    };                                              //  flushed without a quiet period

    let start = tokio::time::Instant::now();
    let result: Vec<(i32, u64)> = debounce(source.boxed(), debounce_period)
        .map(|v| (v, start.elapsed().as_millis() as u64))
        .collect()
        .await;

    // Values AND instants: 3 exactly one quiet period after the last update of
    // its burst, 4 likewise, 6 flushed when the source ends at t=165.
    assert_eq!(
        result,
        vec![(3, 30), (4, 80), (6, 135), (7, 165)],
        "each emission must come exactly one quiet period after the burst"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_debounce_stale_timer_race() {
    // A timer that has already fired cannot be aborted — its notification is
    // already in the channel. Before the fix, an item arriving while that
    // stale message sat unconsumed was emitted with ZERO quiet period. The
    // race needs a genuinely parallel timer task, so this runs on the
    // multi-thread runtime and wall clock: every arrival lands on the previous
    // item's expiry instant, and any emission earlier than one period after
    // its own last update is the stale notification firing.
    //
    // Against the unfixed code this failed in round 0 ("item 1 emitted only
    // 18.75µs after its last update"). The bound is one-sided in the safe
    // direction: load can only make emissions LATER, never earlier.
    let period = Duration::from_millis(5);
    for round in 0..10 {
        let source = stream! {
            for i in 0..100u64 {
                yield (i, tokio::time::Instant::now());
                sleep(Duration::from_millis(5)).await; // arrive at expiry
            }
        };
        let out: Vec<(u64, Duration)> = debounce(source.boxed(), period)
            .map(|(i, at)| (i, at.elapsed()))
            .collect()
            .await;

        for (i, gap) in &out {
            assert!(
                *gap >= Duration::from_millis(4),
                "round {}: item {} emitted only {:?} after its last update — \
                 stale timer notification consumed",
                round,
                i,
                gap
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn test_sample() {
    let source = stream! {
        yield 1;                                    // t=0
        sleep(Duration::from_millis(10)).await;
        yield 2;                                    // t=10
        sleep(Duration::from_millis(10)).await;
        yield 3;                                    // t=20   tick@50 -> 3
        sleep(Duration::from_millis(40)).await;
        // nothing new in [50,100): that tick emits nothing
        sleep(Duration::from_millis(50)).await;
        yield 4;                                    // t=110  tick@150 -> 4
        sleep(Duration::from_millis(50)).await;
        yield 5;                                    // t=160
        sleep(Duration::from_millis(10)).await;
        yield 6;                                    // t=170  tick@200 -> 6
        sleep(Duration::from_millis(50)).await;     // ends at 220 -> no pending
    };

    let start = tokio::time::Instant::now();
    let result: Vec<(i32, u64)> = sample(source.boxed(), Duration::from_millis(50))
        .map(|v| (v, start.elapsed().as_millis() as u64))
        .collect()
        .await;

    assert_eq!(
        result,
        vec![(3, 50), (4, 150), (6, 200)],
        "one emission per interval that saw a new value, at the interval tick"
    );
}

// ---------------------------------------------------------------------------
// par_join
// ---------------------------------------------------------------------------

/// Positions of `values` inside `haystack`, for relative-order checks.
fn positions(haystack: &[i32], values: &[i32]) -> Vec<usize> {
    values
        .iter()
        .map(|v| haystack.iter().position(|x| x == v).unwrap())
        .collect()
}

#[tokio::test]
async fn test_par_join() {
    let streams = vec![
        from_iter(vec![1, 2, 3]),
        from_iter(vec![4, 5, 6]),
        from_iter(vec![7, 8, 9]),
    ];
    let result = par_join(from_iter(streams), 2).collect::<Vec<_>>().await;

    // Interleaving across streams is free; order WITHIN each source stream
    // must survive (flatten_unordered does not reorder inner streams).
    let mut sorted = result.clone();
    sorted.sort();
    assert_eq!(sorted, vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);
    for group in [[1, 2, 3], [4, 5, 6], [7, 8, 9]] {
        let pos = positions(&result, &group);
        assert!(
            pos.windows(2).all(|w| w[0] < w[1]),
            "items of one inner stream were reordered: {:?} in {:?}",
            group,
            result
        );
    }
}

#[tokio::test]
async fn test_par_join_with_different_sizes() {
    let streams = vec![
        from_iter(vec![1, 2]),
        from_iter(vec![3, 4, 5, 6]),
        from_iter(vec![7]),
        from_iter(vec![8, 9, 10]),
    ];
    let result = par_join(from_iter(streams), 2).collect::<Vec<_>>().await;

    let mut sorted = result.clone();
    sorted.sort();
    assert_eq!(sorted, (1..=10).collect::<Vec<_>>());
}

#[tokio::test]
async fn test_par_join_with_delays() {
    let make = |values: Vec<i32>, delay_ms: u64| {
        stream! {
            for value in values {
                sleep(Duration::from_millis(delay_ms)).await;
                yield value;
            }
        }
        .boxed()
    };

    // Total sequential work: 150 + 200 + 90 + 160 = 600ms.
    let streams = vec![
        make(vec![1, 2, 3], 50),
        make(vec![4, 5], 100),
        make(vec![6, 7, 8], 30),
        make(vec![9, 10], 80),
    ];

    let start = Instant::now();
    let result = par_join(from_iter(streams), 2).collect::<Vec<_>>().await;
    let elapsed = start.elapsed();

    let mut sorted = result.clone();
    sorted.sort();
    assert_eq!(sorted, (1..=10).collect::<Vec<_>>());

    // Two-way concurrency schedules this in ~310ms. The old bound here was
    // 700ms — which fully SEQUENTIAL execution (600ms) also satisfies, so the
    // assertion could not detect par_join running its streams one at a time,
    // which is exactly the defect par_join used to have.
    assert!(
        elapsed.as_millis() < 500,
        "sequential execution takes 600ms; got {}ms — par_join is not concurrent",
        elapsed.as_millis()
    );
}
