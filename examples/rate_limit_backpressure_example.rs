use async_stream::stream;
use futures_util::stream::StreamExt;
use rs2_stream::rs2::*;
use std::time::Duration;
use tokio::runtime::Runtime;

fn main() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        println!("Demonstrating rate_limit_backpressure: at most N items per window");
        // Real rate limiting: bursts of up to `items` per `per` window,
        // blocking (never dropping). It used to take (stream, capacity) and
        // did no rate limiting at all.

        // Create a stream of results that produces elements faster than they can be consumed
        let fast_stream = stream! {
            for i in 1..=20 {
                yield Ok::<i32, String>(i);
                // Simulate fast production
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        .boxed();

        println!("Stream created. Limiting to 5 items per 100ms...");

        let controlled_stream = rate_limit_backpressure(fast_stream, 5, Duration::from_millis(100));

        // Consume as fast as possible, so the limiter is the only thing
        // pacing the stream. (This example used to sleep 50ms per item in the
        // consumer, which was slower than the limit: the limiter never engaged
        // and removing it changed nothing.)
        let start = std::time::Instant::now();
        let result = controlled_stream.collect::<Vec<_>>().await;
        let elapsed = start.elapsed();

        println!("Processed {} elements in {:?}", result.len(), elapsed);

        // 20 items at 5 per 100ms: the first five pass at once and each later
        // group of five waits for the next window, so three full windows must
        // elapse. That holds on any machine; a slow one only takes longer.
        assert_eq!(result.len(), 20, "a rate limiter delays, it does not drop");
        assert!(
            elapsed >= Duration::from_millis(300),
            "20 items at 5/100ms cannot take less than 300ms, took {:?}",
            elapsed
        );
        println!("The limiter, not the consumer, set the pace: 5 items per 100ms");
    });
}
