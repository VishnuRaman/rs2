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

        // Process elements with a delay to simulate slow consumption
        println!("Processing elements with a delay to simulate slow consumption...");
        let counter = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let start = std::time::Instant::now();

        let result = controlled_stream
            .eval_map_rs2(move |x| {
                let counter = counter.clone();
                async move {
                    // Simulate slow consumption
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    let count = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                    println!("Processed item {}: {:?}", count, x);
                    x
                }
            })
            .collect::<Vec<_>>()
            .await;

        let elapsed = start.elapsed();

        println!(
            "Processed {} elements with backpressure in {:?}",
            result.len(),
            elapsed
        );
        println!(
            "Without backpressure, all elements would have been produced in {:?}",
            Duration::from_millis(10 * 20)
        );
        // Invariants that must hold on any machine, however loaded:
        //  - backpressure paces delivery, it does not discard;
        //  - the consumer sleeps 10ms per item, so the run cannot be faster
        //    than that. The bound is one-sided and generous on purpose: a slow
        //    machine may take much longer, but never less.
        assert_eq!(result.len(), 20, "backpressure must not drop items");
        assert!(
            elapsed >= Duration::from_millis(150),
            "consumption was impossibly fast: {:?}",
            elapsed
        );
        println!("With backpressure, the production rate is limited by the consumption rate");
    });
}
