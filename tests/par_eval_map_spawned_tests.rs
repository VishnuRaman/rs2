use futures_util::stream::StreamExt;
use rs2_stream::rs2::*;
use rs2_stream::rs2_stream_ext::RS2StreamExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn burn(ms: u64) -> u64 {
    let start = Instant::now();
    let mut acc = 0u64;
    while start.elapsed().as_millis() < ms as u128 {
        acc = acc.wrapping_add(1);
    }
    acc
}

#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
async fn spawned_parallelises_cpu_bound_futures() {
    // The reason this combinator exists. 16 x 30ms of CPU inside async
    // closures serialises to ~480ms under par_eval_map_rs2, because all those
    // futures are polled from one task. Spawning puts them on real workers.
    let start = Instant::now();
    let out: Vec<u64> = from_iter(0..16u64)
        .par_eval_map_spawned_rs2(16, |_| async move { burn(30) })
        .collect()
        .await;
    let elapsed = start.elapsed();

    assert_eq!(out.len(), 16);
    assert!(
        elapsed < Duration::from_millis(250),
        "CPU-bound futures are not running in parallel: {:?} for work that \
         serialises to ~480ms",
        elapsed
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn spawned_preserves_order_and_values() {
    let out: Vec<u64> = from_iter(0..50u64)
        .par_eval_map_spawned_rs2(8, |x| async move {
            // Earlier items sleep longer, so completion order != source order.
            tokio::time::sleep(Duration::from_millis(50 - x)).await;
            x * 3
        })
        .collect()
        .await;
    assert_eq!(out, (0..50u64).map(|x| x * 3).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn spawned_tasks_are_aborted_when_the_consumer_walks_away() {
    // tokio::spawn detaches on handle drop, which would leave work running
    // after the stream is gone. The AbortOnDrop guard is what stops that, and
    // it is the contract the rest of the crate keeps.
    // The first item completes immediately so we can take it and drop; every
    // other item sleeps long enough to still be IN FLIGHT at that moment.
    // Without this the in-flight tasks finish before the drop and the test
    // cannot tell an aborted task from a detached one.
    let ran = Arc::new(AtomicUsize::new(0));
    {
        let r = Arc::clone(&ran);
        let mut s = from_iter(0..2000u64).par_eval_map_spawned_rs2(8, move |x| {
            let r = Arc::clone(&r);
            async move {
                if x > 0 {
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                r.fetch_add(1, Ordering::SeqCst);
                x
            }
        });
        assert_eq!(s.next().await, Some(0));
    } // dropped while items 1..8 are still sleeping

    let at_drop = ran.load(Ordering::SeqCst);
    assert_eq!(at_drop, 1, "only the fast first item should have completed");
    tokio::time::sleep(Duration::from_millis(600)).await;
    let later = ran.load(Ordering::SeqCst);
    assert_eq!(
        at_drop, later,
        "spawned tasks kept running after the stream was dropped ({} -> {}): \
         the JoinHandles detached instead of aborting",
        at_drop, later
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawned_propagates_closure_panics() {
    // A panic inside the closure must surface, exactly as it would if the
    // future ran inline, rather than being swallowed by the JoinError.
    let result = std::panic::AssertUnwindSafe(async {
        let _: Vec<u64> = from_iter(0..4u64)
            .par_eval_map_spawned_rs2(2, |x| async move {
                if x == 2 {
                    panic!("boom");
                }
                x
            })
            .collect()
            .await;
    });
    use futures_util::FutureExt;
    assert!(result.catch_unwind().await.is_err(), "panic must propagate");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawned_tolerates_zero_concurrency() {
    let out: Vec<u64> = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        from_iter(0..5u64)
            .par_eval_map_spawned_rs2(0, |x| async move { x })
            .collect(),
    )
    .await
    .expect("concurrency 0 must not hang");
    assert_eq!(out, vec![0, 1, 2, 3, 4]);
}
