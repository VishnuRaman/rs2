use futures_util::stream::StreamExt;
use rs2_stream::rs2::*;
use rs2_stream::rs2_stream_ext::RS2StreamExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// How far the producer is allowed to run ahead of the consumer, measured.
///
/// This is the only externally visible difference between a bounded buffer and
/// an unbounded one: both deliver every item in order, so a test that checks
/// output alone cannot tell them apart. It builds a source that counts what it
/// has yielded, consumes `take` items slowly, and returns the largest gap seen
/// between produced and consumed.
async fn max_producer_lag<F>(apply: F, take: usize) -> usize
where
    F: FnOnce(RS2Stream<u64>) -> RS2Stream<u64>,
{
    const SOURCE_LEN: u64 = 5_000;

    let produced = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&produced);
    let source = from_iter(0..SOURCE_LEN).map_rs2(move |x| {
        counter.fetch_add(1, Ordering::Relaxed);
        x
    });

    let mut s = apply(source);
    let mut consumed = 0usize;
    let mut worst = 0usize;

    while s.next().await.is_some() {
        consumed += 1;
        // Give the producer real time to run ahead if nothing is stopping it.
        tokio::time::sleep(Duration::from_millis(1)).await;
        worst = worst.max(produced.load(Ordering::Relaxed).saturating_sub(consumed));
        if consumed >= take {
            break;
        }
    }
    worst
}

// ---------------------------------------------------------------------------
// Block
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_backpressure_under_load() {
    let result = prefetch(from_iter(0..100), 10)
        .then(|item| async move {
            let delay = if item % 10 == 0 { 5 } else { 1 };
            tokio::time::sleep(Duration::from_millis(delay)).await;
            item
        })
        .collect::<Vec<_>>()
        .await;

    assert_eq!(result, (0..100).collect::<Vec<_>>());
}

#[tokio::test]
async fn test_block_strategy_bounds_the_producer() {
    // The previous timing tests here asserted that consecutive items arrived at
    // least 1ms (later 5ms) apart while the consumer itself slept 2ms (later
    // 10ms) per item inside `.then()`. That gap is created by the consumer, not
    // by backpressure, so both tests passed with the buffer made unbounded —
    // they measured `.then()` and never touched the thing under test.
    let lag = max_producer_lag(|s| prefetch(s, 8), 20).await;

    // Capacity is `buffer_size` plus one slot per sender, plus the item the
    // producer holds while awaiting a free slot.
    assert!(
        lag <= 16,
        "a buffer of 8 let the producer run {} items ahead of the consumer",
        lag
    );
}

#[tokio::test]
async fn test_block_preserves_every_item_in_order() {
    let out = prefetch(from_iter(0..500u64), 4)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(out.len(), 500, "blocking must never drop");
    assert!(out.windows(2).all(|w| w[1] == w[0] + 1), "order preserved");
}

// ---------------------------------------------------------------------------
// Drop-oldest / drop-newest
// ---------------------------------------------------------------------------

/// Drive a dropping strategy with a consumer far slower than the source.
async fn drop_under_load<F>(apply: F) -> Vec<u64>
where
    F: FnOnce(RS2Stream<u64>) -> RS2Stream<u64>,
{
    apply(from_iter(0..100u64))
        .then(|item| async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            item
        })
        .collect::<Vec<_>>()
        .await
}

#[tokio::test]
async fn test_auto_backpressure_drop_oldest() {
    let result = drop_under_load(|s| auto_backpressure_drop_oldest(s, 5)).await;

    assert!(
        result.len() < 100,
        "expected drops under a slow consumer, got {} items",
        result.len()
    );
    // The defining property: the newest item always survives, because an
    // arriving item evicts the front rather than itself.
    assert_eq!(
        *result.last().unwrap(),
        99,
        "drop-oldest must keep the newest item: {:?}",
        result
    );
    assert!(
        result.windows(2).all(|w| w[0] < w[1]),
        "drops must not reorder or duplicate: {:?}",
        result
    );
}

#[tokio::test]
async fn test_auto_backpressure_drop_newest() {
    let result = drop_under_load(|s| auto_backpressure_drop_newest(s, 5)).await;

    assert!(
        result.len() < 100,
        "expected drops under a slow consumer, got {} items",
        result.len()
    );
    // The mirror property: an arriving item is discarded rather than evicting
    // anything, so the earliest items are the ones that survive.
    assert_eq!(result[0], 0, "drop-newest must keep the oldest item");
    assert_ne!(
        *result.last().unwrap(),
        99,
        "drop-newest kept the newest item, which is drop-oldest's behaviour"
    );
    assert!(
        result.windows(2).all(|w| w[0] < w[1]),
        "drops must not reorder or duplicate: {:?}",
        result
    );
}

#[tokio::test]
async fn test_dropping_strategies_disagree_about_which_end_they_keep() {
    // Run both against identical load. If either delegated to the other, or to
    // blocking, these two would agree.
    let oldest = drop_under_load(|s| auto_backpressure_drop_oldest(s, 5)).await;
    let newest = drop_under_load(|s| auto_backpressure_drop_newest(s, 5)).await;

    assert_eq!(*oldest.last().unwrap(), 99);
    assert_ne!(*newest.last().unwrap(), 99);
    assert_ne!(
        oldest, newest,
        "the two dropping strategies produced identical output"
    );
}

/// The full profile of producer lag over time, as `(min_after_peak, max)`.
///
/// The maximum shows how deep the buffer gets. The minimum *after* it first
/// peaks shows how far the consumer drains it before the producer refills,
/// which is the only way to see hysteresis: a producer that resumes at the high
/// watermark instead of the low one keeps the buffer just as shallow, so the
/// maximum alone cannot tell the two apart.
async fn lag_profile<F>(apply: F, take: usize) -> (usize, usize)
where
    F: FnOnce(RS2Stream<u64>) -> RS2Stream<u64>,
{
    let produced = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&produced);
    let source = from_iter(0..5_000u64).map_rs2(move |x| {
        counter.fetch_add(1, Ordering::Relaxed);
        x
    });

    let mut s = apply(source);
    let mut consumed = 0usize;
    let mut samples = Vec::new();

    while s.next().await.is_some() {
        consumed += 1;
        tokio::time::sleep(Duration::from_millis(1)).await;
        samples.push(produced.load(Ordering::Relaxed).saturating_sub(consumed));
        if consumed >= take {
            break;
        }
    }

    let max = samples.iter().copied().max().unwrap_or(0);
    // Everything before the first peak is ramp-up, not steady state.
    let peak_at = samples.iter().position(|v| *v == max).unwrap_or(0);
    let min_after_peak = samples[peak_at..].iter().copied().min().unwrap_or(0);
    (min_after_peak, max)
}

#[tokio::test]
async fn test_watermarks_drain_to_low_before_the_producer_resumes() {
    // The hysteresis itself. With low=8/high=24 the producer fills to 24, then
    // stays asleep until the consumer has taken it down to 8 — so the buffer
    // sawtooths between the two marks. A producer that resumed at the high mark
    // would wake on every single item and hold the buffer pinned near 24, which
    // is the wakeup storm the watermarks exist to avoid. Both keep the depth at
    // 24, so only the trough distinguishes them.
    let (trough, peak) = lag_profile(|s| auto_backpressure_watermark(s, 64, 8, 24), 60).await;

    assert!(
        peak >= 16,
        "the buffer never approached the high watermark; peak was {}",
        peak
    );
    assert!(
        trough <= 16,
        "buffer only drained to {} before the producer refilled; with low=8 and \
         high=24 it must fall to the low mark, not resume at the high one",
        trough
    );
}

// ---------------------------------------------------------------------------
// Error
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_block_config_actually_buffers_rather_than_passing_through() {
    // `Block` routes to `prefetch`, and the giveaway that it is wired up at all
    // is that the producer runs *ahead*. Checking only that nothing is dropped
    // cannot tell a real buffer from returning the stream untouched -- a
    // pull-based pass-through drops nothing either.
    let buffered = max_producer_lag(
        |s| auto_backpressure(s, config(BackpressureStrategy::Block, 32)),
        20,
    )
    .await;
    assert!(
        buffered >= 8,
        "Block produced a lag of {buffered}; the buffer is not being applied"
    );
    // ...and still bounded by roughly the configured size.
    assert!(
        buffered <= 64,
        "producer ran {buffered} ahead of a buffer of 32"
    );

    // A stream with no buffering, for contrast: the consumer pulls one at a
    // time, so the producer never gets ahead.
    let unbuffered = max_producer_lag(|s| s, 20).await;
    assert!(
        unbuffered < buffered,
        "buffered lag {buffered} should exceed unbuffered lag {unbuffered}"
    );
}

#[tokio::test]
async fn test_try_error_backpressure_fails_instead_of_blocking() {
    // A consumer far slower than the source, and a buffer far too small: the
    // producer must report the overflow rather than wait for room.
    let out: Vec<_> = try_auto_backpressure_error(from_iter(0..2_000u64), 4)
        .then(|item| async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            item
        })
        .collect()
        .await;

    let err = out
        .last()
        .expect("stream produced nothing")
        .as_ref()
        .expect_err("overflow was never reported; this is the blocking behaviour");
    assert_eq!(err.buffer_size, 4);

    // Everything accepted before the overflow is still delivered, in order, and
    // the error is the final item rather than one of many.
    let oks: Vec<u64> = out.iter().filter_map(|r| r.as_ref().ok().copied()).collect();
    assert!(!oks.is_empty(), "buffered items must not be discarded");
    assert!(oks.windows(2).all(|w| w[1] == w[0] + 1), "order preserved");
    assert_eq!(
        out.iter().filter(|r| r.is_err()).count(),
        1,
        "exactly one failure, at the end"
    );
    assert!(
        oks.len() < 2_000,
        "nothing overflowed, so this asserted nothing"
    );
}

#[tokio::test]
async fn test_try_error_backpressure_succeeds_when_the_consumer_keeps_up() {
    use futures_util::TryStreamExt;

    // A buffer big enough for the whole source can never overflow, so the
    // stream must complete cleanly with every item.
    let out: Vec<u64> = try_auto_backpressure_error(from_iter(0..500u64), 4096)
        .try_collect()
        .await
        .expect("a buffer larger than the source cannot overflow");

    assert_eq!(out, (0..500).collect::<Vec<u64>>());
}

#[tokio::test]
async fn test_try_error_backpressure_never_blocks_the_producer() {
    // The defining difference from `Block`: the producer does not wait for
    // room. It either places the item or fails, so it is never parked.
    let produced = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&produced);
    let source = from_iter(0..5_000u64).map_rs2(move |x| {
        counter.fetch_add(1, Ordering::Relaxed);
        x
    });

    let mut s = try_auto_backpressure_error(source, 8);
    // Take one item, then stall long enough that a blocking producer would
    // still be parked on a full buffer.
    let first = s.next().await;
    assert!(matches!(first, Some(Ok(0))));
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The producer ran to overflow and stopped; it did not sit waiting.
    let seen = produced.load(Ordering::Relaxed);
    assert!(
        seen < 5_000,
        "the producer drained the whole source ({}), so nothing bounded it",
        seen
    );
    let rest: Vec<_> = s.collect().await;
    assert!(
        rest.iter().any(|r| r.is_err()),
        "a full buffer must surface as an error"
    );
}

// ---------------------------------------------------------------------------
// The `auto_backpressure(config)` dispatcher
// ---------------------------------------------------------------------------

fn config(strategy: BackpressureStrategy, buffer_size: usize) -> BackpressureConfig {
    BackpressureConfig {
        strategy,
        buffer_size,
        low_watermark: None,
        high_watermark: None,
    }
}

#[tokio::test]
async fn test_dispatch_reaches_each_strategy() {
    // Every arm routed to blocking would still deliver everything in order, so
    // each arm is checked by the property only it has.
    let block = auto_backpressure(from_iter(0..100u64), config(BackpressureStrategy::Block, 5))
        .then(|i| async move {
            tokio::time::sleep(Duration::from_millis(2)).await;
            i
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(block.len(), 100, "Block must not drop");

    let oldest = drop_under_load(|s| auto_backpressure(s, config(BackpressureStrategy::DropOldest, 5))).await;
    assert!(oldest.len() < 100, "DropOldest arm did not drop");
    assert_eq!(
        *oldest.last().unwrap(),
        99,
        "DropOldest arm did not route to drop-oldest"
    );

    let newest = drop_under_load(|s| auto_backpressure(s, config(BackpressureStrategy::DropNewest, 5))).await;
    assert!(newest.len() < 100, "DropNewest arm did not drop");
    assert_ne!(
        *newest.last().unwrap(),
        99,
        "DropNewest arm routed to drop-oldest"
    );
}

#[tokio::test]
async fn test_dispatch_routes_a_watermark_config_to_the_watermark_impl() {
    // Watermarks bound the buffer at `high`, well below `buffer_size`; a plain
    // bounded channel fills to `buffer_size` instead. Collecting the output
    // cannot tell the two apart — both deliver everything in order — so this
    // measures how far the producer is allowed to run ahead.
    let cfg = BackpressureConfig {
        strategy: BackpressureStrategy::Block,
        buffer_size: 64,
        low_watermark: Some(8),
        high_watermark: Some(24),
    };
    assert!(cfg.watermarks().is_some(), "config must be usable");

    let lag = max_producer_lag(move |s| auto_backpressure(s, cfg), 20).await;
    assert!(
        lag <= 40,
        "producer ran {} ahead; a 24-item high watermark was ignored and the \
         full 64-slot buffer was used",
        lag
    );
}

#[tokio::test]
async fn test_watermark_hysteresis_is_tighter_than_a_plain_buffer() {
    // Same buffer_size on both sides; only the watermarks differ.
    let watermarked = max_producer_lag(|s| auto_backpressure_watermark(s, 64, 8, 24), 20).await;
    let plain = max_producer_lag(|s| prefetch(s, 64), 20).await;

    assert!(
        watermarked < plain,
        "watermarks bought nothing: watermarked lag {} vs plain lag {}",
        watermarked,
        plain
    );
}

#[tokio::test]
async fn test_invalid_watermarks_fall_back_to_a_plain_buffer() {
    // low >= high is rejected by `watermarks()`, so the dispatcher must use the
    // plain path rather than passing a nonsensical pair through.
    let cfg = BackpressureConfig {
        strategy: BackpressureStrategy::Block,
        buffer_size: 16,
        low_watermark: Some(12),
        high_watermark: Some(4),
    };
    assert_eq!(cfg.watermarks(), None);

    let out = auto_backpressure(from_iter(0..300u64), cfg)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(out.len(), 300);
    assert!(out.windows(2).all(|w| w[1] == w[0] + 1));
}

// ---------------------------------------------------------------------------
// Degenerate arguments
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_zero_buffer_size_does_not_discard_the_stream() {
    // A capacity of zero has no useful reading, and the unclamped arithmetic
    // gave each dropping strategy a different wrong answer: drop-newest could
    // never push, so the stream came out completely empty — every item silently
    // destroyed — while drop-oldest evicted before every push and held one item.
    let newest = auto_backpressure_drop_newest(from_iter(0..10u64), 0)
        .collect::<Vec<_>>()
        .await;
    assert!(
        !newest.is_empty(),
        "a zero buffer discarded the entire stream"
    );

    let oldest = auto_backpressure_drop_oldest(from_iter(0..10u64), 0)
        .collect::<Vec<_>>()
        .await;
    assert!(!oldest.is_empty(), "a zero buffer discarded the entire stream");

    // Both clamp to one slot, so each keeps the end its policy names.
    assert_eq!(*newest.first().unwrap(), 0, "drop-newest keeps the oldest");
    assert_eq!(*oldest.last().unwrap(), 9, "drop-oldest keeps the newest");

    // Nothing below capacity is affected.
    let plenty = auto_backpressure_drop_newest(from_iter(0..10u64), 64)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(plenty.len(), 10);
}

#[tokio::test]
async fn test_direct_watermark_call_validates_like_the_config_path() {
    // `BackpressureConfig::watermarks()` rejects `low >= high` and
    // `high > buffer_size`, but calling `auto_backpressure_watermark` directly
    // accepted anything. An inverted pair meant the producer left its pause
    // loop on the first check — pausing was silently disabled entirely — so the
    // buffer was bounded by nothing at all.
    let inverted = max_producer_lag(|s| auto_backpressure_watermark(s, 32, 24, 8), 20).await;
    assert!(
        inverted <= 64,
        "an inverted watermark pair disabled pausing: producer ran {} ahead",
        inverted
    );

    // `high` beyond the buffer can never be reached, so it must not be used as
    // the pause point either.
    let oversized = max_producer_lag(|s| auto_backpressure_watermark(s, 32, 4, 200), 20).await;
    assert!(
        oversized <= 64,
        "high > buffer_size let the buffer grow to {}",
        oversized
    );

    // A valid pair is still honoured rather than swallowed by the fallback.
    let valid = max_producer_lag(|s| auto_backpressure_watermark(s, 64, 8, 24), 20).await;
    assert!(valid <= 40, "a valid pair stopped working: lag {}", valid);
}
