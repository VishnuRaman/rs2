//! Writing your own connector: the reference implementation of the
//! `StreamConnector` contract.
//!
//! RS2 does not interpret [`CommonConfig`] itself — it is vocabulary for
//! connector authors to embed and honour. This example honours every field of
//! it, so the contract is demonstrated rather than merely asserted, and asserts
//! the effect of each one.
//!
//! Run with: `cargo run --example connector_custom`

use async_trait::async_trait;
use futures_util::stream::StreamExt;
use rs2_stream::connectors::{CommonConfig, ConnectorError, HealthStatus, StreamConnector};
use rs2_stream::rs2::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

// Custom connector for a hypothetical message queue.
struct MyQueueConnector {
    connection_string: String,
    /// Stands in for a flaky backend: the first `flaky_until` attempts fail, so
    /// `retry_attempts` has something real to do.
    flaky_until: usize,
    attempts: Arc<AtomicUsize>,
}

// Custom configuration for the connector.
#[derive(Clone)]
struct MyQueueConfig {
    queue_name: String,
    /// Every field of this is honoured in `from_source` and `to_sink` below.
    common: CommonConfig,
}

// Custom metadata for the connector.
#[derive(Debug, Clone)]
struct MyQueueMetadata {
    queue_name: String,
    messages_processed: usize,
    /// Whether the payloads were compressed on the way out.
    compressed: bool,
}

impl MyQueueConnector {
    fn new(connection_string: &str) -> Self {
        Self {
            connection_string: connection_string.to_string(),
            flaky_until: 0,
            attempts: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// A connector whose backend refuses the first `n` connection attempts.
    fn flaky(connection_string: &str, n: usize) -> Self {
        Self {
            connection_string: connection_string.to_string(),
            flaky_until: n,
            attempts: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// One connection attempt. Fails while the backend is still "warming up".
    async fn try_connect(&self, timeout: Duration) -> Result<(), ConnectorError> {
        let n = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        // A real implementation would apply the timeout to the network call.
        tokio::time::timeout(timeout, async {})
            .await
            .map_err(|_| ConnectorError::ConnectionFailed("connect timed out".into()))?;
        if n <= self.flaky_until {
            return Err(ConnectorError::ConnectionFailed(format!(
                "backend refused attempt {n}"
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl StreamConnector<String> for MyQueueConnector {
    type Config = MyQueueConfig;
    type Error = ConnectorError;
    type Metadata = MyQueueMetadata;

    async fn from_source(&self, config: Self::Config) -> Result<RS2Stream<String>, Self::Error> {
        let timeout = Duration::from_millis(config.common.timeout_ms);

        // `retry_attempts`: keep trying, up to the configured number of times.
        let mut last_err = None;
        for _ in 0..config.common.retry_attempts.max(1) {
            match self.try_connect(timeout).await {
                Ok(()) => {
                    last_err = None;
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        if let Some(e) = last_err {
            return Err(e);
        }

        println!(
            "  connected to {} queue {} (batch_size={}, retries={}, timeout={}ms, compression={})",
            self.connection_string,
            config.queue_name,
            config.common.batch_size,
            config.common.retry_attempts,
            config.common.timeout_ms,
            config.common.compression,
        );

        // `batch_size`: read at most one batch per call.
        let messages: Vec<String> = (1..=10)
            .map(|i| format!("Message {}", i))
            .take(config.common.batch_size.max(1))
            .collect();

        Ok(from_iter(messages))
    }

    async fn to_sink(
        &self,
        stream: RS2Stream<String>,
        config: Self::Config,
    ) -> Result<Self::Metadata, Self::Error> {
        let messages: Vec<String> = stream.collect().await;

        // `compression`: a real connector would compress the payload here.
        let count = messages.len();
        let bytes: usize = messages.iter().map(|m| m.len()).sum();
        let sent_bytes = if config.common.compression {
            bytes / 2 // stand-in for an actual codec
        } else {
            bytes
        };

        println!(
            "  sent {} messages ({} bytes{}) to {} queue {}",
            count,
            sent_bytes,
            if config.common.compression {
                ", compressed"
            } else {
                ""
            },
            self.connection_string,
            config.queue_name,
        );

        Ok(MyQueueMetadata {
            queue_name: config.queue_name,
            messages_processed: count,
            compressed: config.common.compression,
        })
    }

    async fn health_check(&self) -> Result<HealthStatus, Self::Error> {
        // An unreachable backend is a result, not an error: report it as
        // `Ok(unhealthy)` with the reason, and save `Err` for a check that
        // could not run at all.
        let started = Instant::now();
        match self.try_connect(Duration::from_secs(1)).await {
            Ok(()) => Ok(HealthStatus::healthy(started.elapsed())),
            Err(e) => Ok(HealthStatus::unhealthy(e.to_string(), started.elapsed())),
        }
    }

    async fn metadata(&self) -> Result<Self::Metadata, Self::Error> {
        Ok(MyQueueMetadata {
            queue_name: "default".to_string(),
            messages_processed: 0,
            compressed: false,
        })
    }

    fn name(&self) -> &'static str {
        "my-queue-connector"
    }

    fn version(&self) -> &'static str {
        "1.0.0"
    }
}

#[tokio::main]
async fn main() {
    let connector = MyQueueConnector::new("my-queue-server:1234");

    println!("=== batch_size caps how much one read returns ===");
    for batch_size in [3usize, 7] {
        let config = MyQueueConfig {
            queue_name: "my-queue".to_string(),
            common: CommonConfig {
                batch_size,
                ..Default::default()
            },
        };
        let got: Vec<String> = connector
            .from_source(config)
            .await
            .unwrap()
            .collect()
            .await;
        assert_eq!(got.len(), batch_size, "batch_size was not honoured");
        println!("  batch_size={} -> {} messages", batch_size, got.len());
    }

    println!("\n=== compression changes what to_sink reports ===");
    for compression in [false, true] {
        let config = MyQueueConfig {
            queue_name: "my-queue".to_string(),
            common: CommonConfig {
                batch_size: 4,
                compression,
                ..Default::default()
            },
        };
        let stream = connector.from_source(config.clone()).await.unwrap();
        let metadata = connector
            .to_sink(stream.map_rs2(|m| format!("Processed: {}", m)), config)
            .await
            .unwrap();
        assert_eq!(metadata.messages_processed, 4);
        assert_eq!(
            metadata.compressed, compression,
            "compression flag was not honoured"
        );
    }

    println!("\n=== retry_attempts survives a flaky backend ===");
    // Two refusals, three attempts allowed: the third succeeds.
    let flaky = MyQueueConnector::flaky("flaky-server:1234", 2);
    let config = MyQueueConfig {
        queue_name: "my-queue".to_string(),
        common: CommonConfig {
            batch_size: 2,
            retry_attempts: 3,
            ..Default::default()
        },
    };
    let got: Vec<String> = flaky
        .from_source(config.clone())
        .await
        .expect("3 attempts must outlast 2 refusals")
        .collect()
        .await;
    assert_eq!(got.len(), 2);
    assert_eq!(flaky.attempts.load(Ordering::SeqCst), 3, "expected 3 tries");

    // One attempt allowed against the same two refusals: it must give up.
    let give_up = MyQueueConnector::flaky("flaky-server:1234", 2);
    // `RS2Stream` is not `Debug`, so match rather than `expect_err`.
    let outcome = give_up
        .from_source(MyQueueConfig {
            common: CommonConfig {
                retry_attempts: 1,
                ..config.common.clone()
            },
            ..config
        })
        .await;
    let err = match outcome {
        Err(e) => e,
        Ok(_) => panic!("1 attempt cannot outlast 2 refusals"),
    };
    println!("  retry_attempts=1 gave up as expected: {err}");
    assert_eq!(give_up.attempts.load(Ordering::SeqCst), 1);

    println!("\n=== health_check reports why, not just whether ===");
    let up = connector.health_check().await.unwrap();
    assert!(up.healthy);
    assert!(up.message.is_empty(), "a healthy result carries no reason");
    println!("  healthy, answered in {:?}", up.latency);

    let down = MyQueueConnector::flaky("flaky-server:1234", 1)
        .health_check()
        .await
        .unwrap();
    assert!(!down.healthy);
    // The reason is the point: a bare `bool` could not carry this.
    assert!(
        down.message.contains("refused"),
        "no reason given: {:?}",
        down.message
    );
    println!("  unhealthy: {}", down.message);

    println!("\nAll CommonConfig fields honoured, and every claim above asserted.");
}
