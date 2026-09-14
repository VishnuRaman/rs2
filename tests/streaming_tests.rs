use futures_util::StreamExt;
use rs2_stream::media::streaming::{MediaStreamingService, StreamingServiceFactory};
use rs2_stream::media::types::{MediaStream, MediaType, QualityLevel};
use std::collections::HashMap;
use tokio::runtime::Runtime;

#[test]
fn test_streaming_service_creation() {
    // Each factory preset produces a working service with clean initial
    // metrics. (This used to construct three services and `assert!(true)` —
    // a tautology that could never fail.)
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        for service in [
            StreamingServiceFactory::create_live_streaming_service(),
            StreamingServiceFactory::create_file_streaming_service(),
            StreamingServiceFactory::create_low_latency_service(),
        ] {
            let metrics = service.get_metrics().await;
            assert_eq!(metrics.items_processed, 0);
            assert_eq!(metrics.errors, 0);
        }
    });
}

#[test]
fn test_streaming_service_metrics() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create service
        let service = MediaStreamingService::new(512);

        // Get initial metrics
        let metrics = service.get_metrics().await;

        // Verify initial metrics
        assert_eq!(metrics.items_processed, 0);
        assert_eq!(metrics.bytes_processed, 0);
        assert_eq!(metrics.errors, 0);
        assert_eq!(metrics.average_item_size, 0.0);
    });
}

#[test]
fn test_streaming_service_live_stream() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create service
        let service = MediaStreamingService::new(512);

        // Create stream config
        let mut metadata = HashMap::new();
        metadata.insert("max_chunks".to_string(), "10".to_string());

        let stream_config = MediaStream {
            id: "test_live_stream".to_string(),
            user_id: 0,
            content_type: MediaType::Video,
            quality: QualityLevel::Low,
            chunk_size: 1024,
            created_at: Default::default(),
            metadata,
        };

        // Start live stream
        let mut stream = service.start_live_stream(stream_config).await;

        // Five awaited pulls yield exactly five chunks — the consumer drives
        // the pace, so nothing is "lost to backpressure" on this path. (The
        // old hedge `chunks.len() <= 5` also accepted zero chunks.)
        let mut chunks = Vec::new();
        for _ in 0..5 {
            chunks.push(stream.next().await.expect("live stream must keep producing"));
        }

        for (i, chunk) in chunks.iter().enumerate() {
            assert_eq!(chunk.stream_id, "test_live_stream");
            assert_eq!(chunk.sequence_number, i as u64, "sequences in order from 0");
            assert_eq!(chunk.data.len(), 1024, "chunk_size from the config is honoured");
            assert!(!chunk.is_final);
        }

        // The producer may have created more chunks than we pulled; metrics
        // count creation, so >= what we observed.
        let metrics = service.get_metrics().await;
        assert!(metrics.items_processed >= 5);
        assert!(metrics.bytes_processed >= 5 * 1024);
    });
}

#[test]
fn test_streaming_service_metrics_stream() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create service
        let service = MediaStreamingService::new(512);

        // Get metrics stream
        let mut metrics_stream = service.get_metrics_stream();

        // Get first metrics update
        let metrics = metrics_stream.next().await.unwrap();

        // Basic verification
        assert_eq!(metrics.items_processed, 0);
        assert_eq!(metrics.bytes_processed, 0);
    });
}

#[test]
fn test_streaming_service_shutdown() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // Create service
        let service = MediaStreamingService::new(512);

        // Shutdown closes the underlying queue: the chunk stream must
        // TERMINATE, not hang. (The old test fetched the stream, asserted
        // `assert!(true)`, and never polled it — a closed and a hanging
        // stream were indistinguishable.)
        service.shutdown();

        let mut chunk_stream = Box::pin(service.get_chunk_stream());
        let next = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            chunk_stream.next(),
        )
        .await
        .expect("chunk stream must terminate after shutdown, not hang");
        assert!(next.is_none(), "no phantom chunks after shutdown");
    });
}
