use futures_util::stream::StreamExt;
use rs2_stream::rs2::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Single-value constructors
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_emit() {
    let result = emit(42).collect::<Vec<_>>().await;
    assert_eq!(result, vec![42]);
}

#[tokio::test]
async fn test_empty() {
    let result = empty::<i32>().collect::<Vec<_>>().await;
    assert_eq!(result, Vec::<i32>::new());
}

#[tokio::test]
async fn test_from_iter() {
    let result = from_iter(vec![1, 2, 3, 4, 5]).collect::<Vec<_>>().await;
    assert_eq!(result, vec![1, 2, 3, 4, 5]);

    // An empty iterator is an empty stream, not an error.
    let none = from_iter(Vec::<i32>::new()).collect::<Vec<_>>().await;
    assert_eq!(none, Vec::<i32>::new());
}

#[tokio::test]
async fn test_eval() {
    let result = eval(async { 42 }).collect::<Vec<_>>().await;
    assert_eq!(result, vec![42]);
}

#[tokio::test]
async fn test_eval_is_lazy() {
    // Streams are descriptions: constructing one must not run its effect. The
    // future runs when the stream is polled, and not at all if it never is.
    let ran = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ran);
    let stream = eval(async move {
        flag.store(true, Ordering::SeqCst);
        42
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !ran.load(Ordering::SeqCst),
        "eval ran its effect before the stream was polled"
    );

    let result = stream.collect::<Vec<_>>().await;
    assert_eq!(result, vec![42]);
    assert!(ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn test_repeat() {
    let result = repeat(42).take(5).collect::<Vec<_>>().await;
    assert_eq!(result, vec![42, 42, 42, 42, 42]);
}

// ---------------------------------------------------------------------------
// Timed constructors
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_emit_after() {
    let start = Instant::now();
    let result = emit_after(42, Duration::from_millis(100))
        .collect::<Vec<_>>()
        .await;
    let elapsed = start.elapsed();

    assert_eq!(result, vec![42]);
    assert!(
        elapsed.as_millis() >= 100,
        "should have waited at least 100ms, waited {:?}",
        elapsed
    );
}

#[tokio::test]
async fn test_emit_after_timer_starts_at_poll_not_construction() {
    // The delay belongs to the subscription, not the description. If the timer
    // started at construction, holding the stream for longer than the delay
    // before polling would make the item arrive instantly.
    let stream = emit_after(42, Duration::from_millis(80));
    tokio::time::sleep(Duration::from_millis(120)).await;

    let start = Instant::now();
    let result = stream.collect::<Vec<_>>().await;
    let elapsed = start.elapsed();

    assert_eq!(result, vec![42]);
    assert!(
        elapsed.as_millis() >= 80,
        "the delay was consumed before the stream was polled ({:?})",
        elapsed
    );
}

#[tokio::test(start_paused = true)]
async fn test_tick_emits_immediately_then_waits() {
    // `tick` emits its first item at once and sleeps *between* items. (FS2's
    // `fixedDelay` makes the opposite choice and sleeps first; RS2's is the
    // deliberate one here, so pin it.) The existing timing tests could not see
    // this: five items in >= 4 periods holds for both orderings.
    //
    // `start_paused` runs on tokio's virtual clock: sleeps complete by
    // advancing virtual time, never by waiting, so the assertions are exact and
    // machine load cannot touch them. An "arrived fast" bound on wall time was
    // the one assertion here that a pathologically loaded box could flake.
    let start = tokio::time::Instant::now();
    let mut stream = tick(Duration::from_millis(200), 7u32);

    let first = stream.next().await;
    assert_eq!(first, Some(7));
    assert_eq!(
        start.elapsed(),
        Duration::ZERO,
        "first tick must be immediate: no virtual time may pass before it"
    );

    let second = stream.next().await;
    assert_eq!(second, Some(7));
    assert_eq!(
        start.elapsed(),
        Duration::from_millis(200),
        "second tick must arrive after exactly one period"
    );
}

// ---------------------------------------------------------------------------
// take / skip
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_take() {
    let result = take(from_iter(vec![1, 2, 3, 4, 5]), 3)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![1, 2, 3]);
}

#[tokio::test]
async fn test_take_edges() {
    // Zero takes nothing.
    let zero = take(from_iter(vec![1, 2, 3]), 0).collect::<Vec<_>>().await;
    assert_eq!(zero, Vec::<i32>::new());

    // More than available takes what there is and terminates — it must not
    // wait for elements that will never come.
    let over = take(from_iter(vec![1, 2, 3]), 10).collect::<Vec<_>>().await;
    assert_eq!(over, vec![1, 2, 3]);

    // Taking from an infinite stream terminates: take bounds the pull.
    let inf = take(repeat(9), 4).collect::<Vec<_>>().await;
    assert_eq!(inf, vec![9, 9, 9, 9]);
}

#[tokio::test]
async fn test_skip() {
    let result = skip(from_iter(vec![1, 2, 3, 4, 5]), 2)
        .collect::<Vec<_>>()
        .await;
    assert_eq!(result, vec![3, 4, 5]);
}

#[tokio::test]
async fn test_skip_edges() {
    // Zero skips nothing.
    let zero = skip(from_iter(vec![1, 2, 3]), 0).collect::<Vec<_>>().await;
    assert_eq!(zero, vec![1, 2, 3]);

    // Skipping more than available yields an empty stream, not an error.
    let over = skip(from_iter(vec![1, 2, 3]), 10).collect::<Vec<_>>().await;
    assert_eq!(over, Vec::<i32>::new());
}

// ---------------------------------------------------------------------------
// concat — previously had no tests anywhere in the suite
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_concat_preserves_stream_order() {
    // Sequential means: everything from the first stream, then everything from
    // the second. Reversing the vec produced no failure before this test.
    let out = concat(vec![
        from_iter(vec![1, 2, 3]),
        from_iter(vec![4, 5]),
        from_iter(vec![6]),
    ])
    .collect::<Vec<_>>()
    .await;
    assert_eq!(out, vec![1, 2, 3, 4, 5, 6]);
}

#[tokio::test]
async fn test_concat_edges() {
    // No streams -> empty stream.
    let none = concat(Vec::<RS2Stream<i32>>::new())
        .collect::<Vec<_>>()
        .await;
    assert_eq!(none, Vec::<i32>::new());

    // Empty members are skipped without ending the concatenation.
    let holes = concat(vec![empty::<i32>(), from_iter(vec![1, 2]), empty::<i32>()])
        .collect::<Vec<_>>()
        .await;
    assert_eq!(holes, vec![1, 2]);
}

#[tokio::test]
async fn test_concat_is_sequential_not_interleaved() {
    // The second stream must not be pulled until the first is exhausted. A
    // side-effecting source records the order it was drained in.
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mk = |tag: char, n: u32, log: Arc<std::sync::Mutex<Vec<String>>>| {
        from_iter(0..n).map_rs2(move |i| {
            log.lock().unwrap().push(format!("{tag}{i}"));
            i
        })
    };
    use rs2_stream::rs2_stream_ext::RS2StreamExt;

    let out = concat(vec![
        mk('a', 3, Arc::clone(&log)),
        mk('b', 2, Arc::clone(&log)),
    ])
    .collect::<Vec<_>>()
    .await;

    assert_eq!(out, vec![0, 1, 2, 0, 1]);
    assert_eq!(
        *log.lock().unwrap(),
        vec!["a0", "a1", "a2", "b0", "b1"],
        "second stream was pulled before the first finished"
    );
}
