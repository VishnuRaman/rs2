use futures_util::StreamExt;
use rs2_stream::connectors::kafka_connector::KafkaConfig;
use rs2_stream::connectors::*;
use rs2_stream::rs2::*;
use serial_test::serial;
use std::time::Duration;
use testcontainers::runners::AsyncRunner;
use testcontainers::*;
use testcontainers_modules::kafka::apache::{Kafka, KAFKA_PORT};
use tokio::time::sleep;

struct KafkaTestEnvironment {
    pub connector: KafkaConnector,
    pub test_topic: String,
    // bootstrap_servers is kept for debugging purposes
    #[allow(dead_code)]
    pub bootstrap_servers: String,
    _container: ContainerAsync<Kafka>,
}

impl KafkaTestEnvironment {
    async fn new() -> Result<Self, Box<dyn std::error::Error>> {
        // Start Kafka container with JVM image
        let kafka_container = Kafka::default().with_jvm_image().start().await?;

        // Get the bootstrap servers
        let bootstrap_servers = format!(
            "0.0.0.0:{}",
            kafka_container.get_host_port_ipv4(KAFKA_PORT).await?
        );

        // Create connector
        let connector = KafkaConnector::new(&bootstrap_servers);

        // Wait for Kafka to be ready
        for i in 0..30 {
            if <KafkaConnector as StreamConnector<String>>::health_check(&connector)
                .await
                .map(|h| h.healthy)
                .unwrap_or(false)
            {
                break;
            }
            if i == 29 {
                return Err("Kafka container failed to start within 30 seconds".into());
            }
            sleep(Duration::from_millis(1000)).await;
        }

        let test_topic = format!("test-topic-{}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());

        Ok(Self {
            connector,
            test_topic,
            bootstrap_servers,
            _container: kafka_container,
        })
    }

    fn producer_config(&self) -> KafkaConfig {
        KafkaConfig {
            topic: self.test_topic.clone(),
            from_beginning: true,
            ..Default::default()
        }
    }

    fn consumer_config(&self, group_id: &str) -> KafkaConfig {
        KafkaConfig {
            topic: self.test_topic.clone(),
            group_id: Some(group_id.to_string()),
            from_beginning: true,
            ..Default::default()
        }
    }

    /// A producer config aimed at an arbitrary topic.
    fn producer_config_for(&self, topic: &str) -> KafkaConfig {
        KafkaConfig {
            topic: topic.to_string(),
            from_beginning: true,
            ..Default::default()
        }
    }

    /// A consumer config aimed at an arbitrary topic.
    fn consumer_config_for(&self, topic: &str, group_id: &str) -> KafkaConfig {
        KafkaConfig {
            topic: topic.to_string(),
            group_id: Some(group_id.to_string()),
            from_beginning: true,
            ..Default::default()
        }
    }

    /// Create a topic with an explicit partition count. Auto-created topics get
    /// one partition, which cannot demonstrate group rebalancing.
    async fn create_topic(&self, name: &str, partitions: i32) {
        use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
        use rdkafka::config::ClientConfig;

        let admin: AdminClient<_> = ClientConfig::new()
            .set("bootstrap.servers", &self.bootstrap_servers)
            .create()
            .expect("admin client");
        let topic = NewTopic::new(name, partitions, TopicReplication::Fixed(1));
        let res = admin
            .create_topics(&[topic], &AdminOptions::new())
            .await
            .expect("create_topics");
        for r in res {
            r.expect("topic creation failed");
        }
    }

    fn unique_topic(prefix: &str) -> String {
        format!(
            "{}-{}",
            prefix,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        )
    }
}

/// Bring up a broker, failing loudly.
///
/// The previous single mega-test returned early (reporting success) when the
/// container could not start, so a broken Docker setup made the whole Kafka
/// suite silently green.
async fn env() -> KafkaTestEnvironment {
    match KafkaTestEnvironment::new().await {
        Ok(e) => e,
        Err(e) => panic!("Kafka container unavailable: {e}"),
    }
}


// ---------------------------------------------------------------------------
// These were once five "PART"s of a single test. Any failure in an early part
// stopped the rest from running, so one broken phase hid four others. They are
// separate tests now, each on its own broker and its own topic -- parts 2 and 3
// used to share `test_topic`, which coupled them by execution order.
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial]
async fn health_check_reports_a_reachable_broker() {
    let env = env().await;
    let health = <KafkaConnector as StreamConnector<String>>::health_check(&env.connector)
        .await
        .expect("health check could not run");
    assert!(health.healthy, "Kafka should be healthy: {}", health.message);
}

#[tokio::test]
#[serial]
async fn produce_then_consume_round_trips_every_message() {
    let env = env().await;
    let test_messages = vec![
        "Hello Kafka!".to_string(),
        "Message 2".to_string(),
        "Final message".to_string(),
    ];

    let metadata = env
        .connector
        .to_sink(from_iter(test_messages.clone()), env.producer_config())
        .await
        .unwrap();

    assert_eq!(metadata.messages_produced, 3);
    assert_eq!(metadata.topic, env.test_topic);
    assert!(metadata.bytes_sent > 0, "Should have sent some bytes");

    sleep(Duration::from_secs(2)).await;

    let consumer_stream = env
        .connector
        .from_source(env.consumer_config("test-group"))
        .await
        .expect("Failed to create consumer stream");

    let received: Vec<String> = tokio::time::timeout(
        Duration::from_secs(10),
        consumer_stream.take(test_messages.len()).collect::<Vec<_>>(),
    )
    .await
    .expect("Timed out waiting for messages");

    // Set equality. Order is asserted separately, in
    // `single_partition_preserves_produce_order`.
    let mut got = received.clone();
    got.sort();
    let mut want = test_messages.clone();
    want.sort();
    assert_eq!(got, want);
}

#[tokio::test]
#[serial]
async fn bulk_produce_lands_the_whole_batch() {
    // Named "backpressure" when this was PART 3, but nothing here exercises a
    // backpressure strategy: it is the bulk throughput path.
    let env = env().await;
    let large_dataset: Vec<String> = (0..500)
        .map(|i| format!("Large message {} with padding: {}", i, "x".repeat(100)))
        .collect();

    let metadata = env
        .connector
        .to_sink(from_iter(large_dataset.clone()), env.producer_config())
        .await
        .unwrap();

    assert_eq!(metadata.messages_produced, 500);
    assert!(
        metadata.bytes_sent > 50000,
        "Should have sent at least 50KB, got {}",
        metadata.bytes_sent
    );

    // The batch must also be *readable* -- `messages_produced` alone is the
    // producer's own count.
    sleep(Duration::from_secs(2)).await;
    let stream = env
        .connector
        .from_source(env.consumer_config("bulk-group"))
        .await
        .expect("consumer");
    let received: Vec<String> =
        tokio::time::timeout(Duration::from_secs(30), stream.take(500).collect::<Vec<_>>())
            .await
            .expect("timed out reading the bulk batch");
    assert_eq!(received.len(), 500, "all 500 must be consumable");
}

#[tokio::test]
#[serial]
async fn separate_consumer_groups_each_see_every_message() {
    let env = env().await;
    let topic = KafkaTestEnvironment::unique_topic("multi-consumer");

    let data: Vec<String> = (0..20).map(|i| format!("Multi-consumer message {}", i)).collect();
    env.connector
        .to_sink(from_iter(data.clone()), env.producer_config_for(&topic))
        .await
        .unwrap();

    sleep(Duration::from_secs(2)).await;

    let s1 = env
        .connector
        .from_source(env.consumer_config_for(&topic, "group-1"))
        .await
        .expect("Failed to create first consumer");
    let s2 = env
        .connector
        .from_source(env.consumer_config_for(&topic, "group-2"))
        .await
        .expect("Failed to create second consumer");

    // `expect`, not `unwrap_or_default`: a timeout here is a failure to report,
    // not an empty result to compare.
    let received_1: Vec<String> =
        tokio::time::timeout(Duration::from_secs(10), s1.take(data.len()).collect::<Vec<_>>())
            .await
            .expect("consumer 1 timed out");
    let received_2: Vec<String> =
        tokio::time::timeout(Duration::from_secs(10), s2.take(data.len()).collect::<Vec<_>>())
            .await
            .expect("consumer 2 timed out");

    let mut expected = data.clone();
    expected.sort();
    for (label, mut got) in [("1", received_1), ("2", received_2)] {
        got.sort();
        assert_eq!(got, expected, "consumer {label} did not see every message");
    }
}

#[tokio::test]
#[serial]
async fn a_consumer_group_resumes_from_its_committed_offset() {
    let env = env().await;
    let topic = KafkaTestEnvironment::unique_topic("offset-test");
    let producer_config = env.producer_config_for(&topic);
    let consumer_config = env.consumer_config_for(&topic, "offset-test-group");

    let initial: Vec<String> = (0..10).map(|i| format!("Initial message {}", i)).collect();
    env.connector
        .to_sink(from_iter(initial.clone()), producer_config.clone())
        .await
        .unwrap();
    sleep(Duration::from_secs(2)).await;

    let stream = env
        .connector
        .from_source(consumer_config.clone())
        .await
        .expect("Failed to create consumer");
    let received_initial: Vec<String> =
        tokio::time::timeout(Duration::from_secs(10), stream.take(10).collect::<Vec<_>>())
            .await
            .expect("Timed out waiting for messages");
    assert_eq!(received_initial.len(), 10);
    drop(received_initial);

    let second: Vec<String> = (10..20).map(|i| format!("Second batch message {}", i)).collect();
    env.connector
        .to_sink(from_iter(second.clone()), producer_config)
        .await
        .unwrap();
    sleep(Duration::from_secs(2)).await;

    // A fresh consumer in the same group must pick up after the committed
    // offset rather than replaying from the beginning.
    let stream = env
        .connector
        .from_source(consumer_config)
        .await
        .expect("Failed to create consumer");
    let received_second: Vec<String> =
        tokio::time::timeout(Duration::from_secs(10), stream.take(10).collect::<Vec<_>>())
            .await
            .expect("Timed out waiting for messages");

    assert_eq!(received_second.len(), 10);
    for msg in &received_second {
        assert!(
            msg.contains("Second batch"),
            "group replayed a committed message: {msg}"
        );
    }
}

// ---------------------------------------------------------------------------
// Scenarios that `kafka_integration_tests_simplified.rs` claimed to cover. That
// file was 646 lines of entirely commented-out code referencing the pre-rename
// `rs2::` path, so it could never compile; it was deleted and the scenarios it
// named are covered here for real.
// ---------------------------------------------------------------------------

/// Drain a stream until it ends or `budget` elapses. Needed where the number of
/// messages a consumer will get is the thing under test, so `take(n)` would beg
/// the question.
async fn drain_for(
    mut s: impl futures_util::Stream<Item = String> + Unpin,
    budget: Duration,
) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + budget;
    let mut out = Vec::new();
    loop {
        match tokio::time::timeout_at(deadline, s.next()).await {
            Ok(Some(item)) => out.push(item),
            Ok(None) | Err(_) => break,
        }
    }
    out
}

#[tokio::test]
#[serial]
async fn single_partition_preserves_produce_order() {
    // Nothing else asserts ordering -- every other test sorts before comparing,
    // which passes for any permutation. Kafka guarantees order within a
    // partition, and an auto-created topic has exactly one.
    let env = env().await;
    let sent: Vec<String> = (0..50).map(|i| format!("ordered-{:03}", i)).collect();

    env.connector
        .to_sink(from_iter(sent.clone()), env.producer_config())
        .await
        .unwrap();
    sleep(Duration::from_secs(2)).await;

    let stream = env
        .connector
        .from_source(env.consumer_config("order-group"))
        .await
        .expect("consumer");
    let received: Vec<String> =
        tokio::time::timeout(Duration::from_secs(20), stream.take(50).collect::<Vec<_>>())
            .await
            .expect("timed out");

    assert_eq!(received, sent, "single-partition order was not preserved");
}

#[tokio::test]
#[serial]
async fn messages_under_the_broker_limit_round_trip_intact() {
    let env = env().await;
    // Comfortably under librdkafka's 1 MB default `message.max.bytes`, and far
    // past anything the rest of the suite sends.
    let big = "A".repeat(700_000);

    let metadata = env
        .connector
        .to_sink(from_iter(vec![big.clone()]), env.producer_config())
        .await
        .unwrap();
    assert_eq!(metadata.messages_produced, 1, "a 700KB message must send");

    sleep(Duration::from_secs(2)).await;
    let stream = env
        .connector
        .from_source(env.consumer_config("large-group"))
        .await
        .expect("consumer");
    let received: Vec<String> =
        tokio::time::timeout(Duration::from_secs(30), stream.take(1).collect::<Vec<_>>())
            .await
            .expect("timed out reading a large message");

    assert_eq!(received.len(), 1);
    assert_eq!(received[0].len(), big.len(), "payload was truncated");
    assert_eq!(received[0], big, "payload came back corrupted");
}

#[tokio::test]
#[serial]
async fn an_oversized_message_is_dropped_and_undercounts() {
    let env = env().await;
    // Over librdkafka's 1 MB default: the client rejects this before it reaches
    // the broker.
    let too_big = "A".repeat(2_000_000);

    let metadata = env
        .connector
        .to_sink(from_iter(vec![too_big]), env.producer_config())
        .await
        .expect("to_sink reports Ok and logs the failure");

    // `to_sink` is the lossy path by design: it logs an undeliverable item and
    // carries on, so the only signal here is the count coming back short.
    // `to_sink_with_errors` is the path that hands the item back -- see
    // `oversized_message_comes_back_from_to_sink_with_errors`.
    assert_eq!(
        metadata.messages_produced, 0,
        "the oversized message should not have been counted as sent"
    );
    assert_eq!(metadata.bytes_sent, 0);

    // And it really is absent, not merely uncounted.
    sleep(Duration::from_secs(2)).await;
    let stream = env
        .connector
        .from_source(env.consumer_config("oversized-group"))
        .await
        .expect("consumer");
    let received = drain_for(stream, Duration::from_secs(8)).await;
    assert!(
        received.is_empty(),
        "expected nothing on the topic, got {} message(s)",
        received.len()
    );
}

#[tokio::test]
#[serial]
async fn an_unreachable_broker_fails_instead_of_hanging() {
    // Nothing listens here. Every entry point must come back with an answer.
    let dead = KafkaConnector::new("127.0.0.1:59999");

    let health = tokio::time::timeout(
        Duration::from_secs(30),
        <KafkaConnector as StreamConnector<String>>::health_check(&dead),
    )
    .await
    .expect("health_check hung against a dead broker");

    // An unreachable broker is a result, not a failure to run the check.
    match health {
        Ok(h) => assert!(!h.healthy, "a dead broker reported healthy"),
        Err(_) => {} // reporting it as an error is acceptable too
    }

    let config = KafkaConfig {
        topic: "unreachable-topic".to_string(),
        message_timeout_ms: Some(3000),
        ..Default::default()
    };
    let metadata = tokio::time::timeout(
        Duration::from_secs(30),
        dead.to_sink(from_iter(vec!["never arrives".to_string()]), config),
    )
    .await
    .expect("to_sink hung against a dead broker");

    // `to_sink` again reports success while delivering nothing; the count is
    // the only tell. `to_sink_with_errors` surfaces the item -- see
    // `unreachable_broker_returns_every_item_via_to_sink_with_errors`.
    match metadata {
        Ok(m) => assert_eq!(
            m.messages_produced, 0,
            "claimed to produce to a broker that does not exist"
        ),
        Err(_) => {} // a surfaced error is the better outcome
    }
}

#[tokio::test]
#[serial]
async fn two_consumers_in_one_group_split_the_partitions() {
    let env = env().await;
    let topic = KafkaTestEnvironment::unique_topic("rebalance");
    // Auto-created topics get a single partition, which one member would own
    // outright -- nothing to rebalance.
    env.create_topic(&topic, 3).await;

    let sent: Vec<String> = (0..60).map(|i| format!("rebalance-{:03}", i)).collect();
    let produced = env
        .connector
        .to_sink(from_iter(sent.clone()), env.producer_config_for(&topic))
        .await
        .unwrap();
    assert_eq!(produced.messages_produced, 60);
    sleep(Duration::from_secs(2)).await;

    let s1 = env
        .connector
        .from_source(env.consumer_config_for(&topic, "shared-group"))
        .await
        .expect("consumer 1");
    let s2 = env
        .connector
        .from_source(env.consumer_config_for(&topic, "shared-group"))
        .await
        .expect("consumer 2");

    // Both must be polled at once: a group member that is never polled holds
    // its assignment without draining it.
    let (got_1, got_2) = tokio::join!(
        drain_for(s1, Duration::from_secs(20)),
        drain_for(s2, Duration::from_secs(20)),
    );

    let mut union: Vec<String> = got_1.iter().chain(got_2.iter()).cloned().collect();
    let total_delivered = union.len();
    union.sort();
    union.dedup();

    let mut expected = sent.clone();
    expected.sort();

    assert_eq!(
        union, expected,
        "the group as a whole must see every message exactly once \
         (consumer 1 got {}, consumer 2 got {})",
        got_1.len(),
        got_2.len()
    );
    assert_eq!(
        total_delivered, 60,
        "a message was delivered to both members: partitions were not split"
    );
    assert!(
        !got_1.is_empty() && !got_2.is_empty(),
        "one member got everything ({} vs {}): no rebalance happened",
        got_1.len(),
        got_2.len()
    );
}

// ---------------------------------------------------------------------------
// to_sink_with_errors: the producer-side counterpart to from_source_with_errors
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial]
async fn to_sink_with_errors_reports_no_failures_on_a_clean_run() {
    let env = env().await;
    let sent: Vec<String> = (0..25).map(|i| format!("clean-{i}")).collect();

    let report = env
        .connector
        .to_sink_with_errors(from_iter(sent.clone()), env.producer_config())
        .await
        .expect("produce");

    assert!(report.all_delivered(), "unexpected failures: {:?}", report.failures);
    assert_eq!(report.failure_count(), 0);
    assert_eq!(report.metadata.messages_produced, 25);
    assert!(report.metadata.bytes_sent > 0);

    // The happy path must still actually deliver.
    sleep(Duration::from_secs(2)).await;
    let stream = env
        .connector
        .from_source(env.consumer_config("clean-group"))
        .await
        .expect("consumer");
    let received: Vec<String> =
        tokio::time::timeout(Duration::from_secs(20), stream.take(25).collect::<Vec<_>>())
            .await
            .expect("timed out");
    assert_eq!(received.len(), 25);
}

#[tokio::test]
#[serial]
async fn oversized_message_comes_back_from_to_sink_with_errors() {
    let env = env().await;
    let too_big = "A".repeat(2_000_000);
    let ok_msg = "small enough".to_string();

    // A mixed batch: the deliverable item must still go through.
    let report = env
        .connector
        .to_sink_with_errors(
            from_iter(vec![ok_msg.clone(), too_big.clone()]),
            env.producer_config(),
        )
        .await
        .expect("produce");

    assert!(!report.all_delivered());
    assert_eq!(report.failure_count(), 1, "exactly one item was undeliverable");
    assert_eq!(report.metadata.messages_produced, 1, "the small one still sent");

    // The item comes back intact, so it can be retried or dead-lettered.
    let failure = &report.failures[0];
    assert_eq!(failure.item, too_big, "the failed item was not returned intact");
    assert!(
        !failure.error.to_string().is_empty(),
        "a failure must carry a reason"
    );

    // And only the deliverable one is on the topic.
    sleep(Duration::from_secs(2)).await;
    let stream = env
        .connector
        .from_source(env.consumer_config("mixed-group"))
        .await
        .expect("consumer");
    let received = drain_for(stream, Duration::from_secs(8)).await;
    assert_eq!(received, vec![ok_msg]);
}

#[tokio::test]
#[serial]
async fn unreachable_broker_returns_every_item_via_to_sink_with_errors() {
    let dead = KafkaConnector::new("127.0.0.1:59999");
    let config = KafkaConfig {
        topic: "unreachable-topic".to_string(),
        message_timeout_ms: Some(3000),
        ..Default::default()
    };
    let items: Vec<String> = (0..5).map(|i| format!("item-{i}")).collect();

    let report = tokio::time::timeout(
        Duration::from_secs(60),
        dead.to_sink_with_errors(from_iter(items.clone()), config),
    )
    .await
    .expect("to_sink_with_errors hung against a dead broker")
    .expect("the call itself succeeds; the failures are in the report");

    assert_eq!(report.metadata.messages_produced, 0);
    assert_eq!(
        report.failure_count(),
        items.len(),
        "every item should have come back"
    );

    // Nothing is lost: the caller can recover the whole batch and retry it.
    let returned: Vec<String> = report.failures.into_iter().map(|f| f.item).collect();
    assert_eq!(returned, items);
}

// ---------------------------------------------------------------------------
// KafkaConfig::partition must restrict a consumer to that partition
// ---------------------------------------------------------------------------

#[tokio::test]
#[serial]
async fn a_consumer_with_an_explicit_partition_reads_only_that_partition() {
    let env = env().await;
    let topic = KafkaTestEnvironment::unique_topic("one-partition");
    env.create_topic(&topic, 3).await;

    // Ten messages written to each partition explicitly, tagged with it.
    for partition in 0..3 {
        let batch: Vec<String> = (0..10).map(|i| format!("p{partition}-{i}")).collect();
        let produced = env
            .connector
            .to_sink(
                from_iter(batch),
                KafkaConfig {
                    partition: Some(partition),
                    ..env.producer_config_for(&topic)
                },
            )
            .await
            .unwrap();
        assert_eq!(produced.messages_produced, 10);
    }
    sleep(Duration::from_secs(2)).await;

    // The consumer used to `subscribe` as well as `assign`; once the group
    // join completed, the rebalance replaced the manual assignment and it read
    // all three partitions. Drain long enough for that rebalance to happen.
    let stream = env
        .connector
        .from_source(KafkaConfig {
            partition: Some(1),
            ..env.consumer_config_for(&topic, "one-partition-group")
        })
        .await
        .expect("consumer");
    let got = drain_for(stream, Duration::from_secs(15)).await;

    assert_eq!(got.len(), 10, "expected exactly partition 1's messages: {got:?}");
    assert!(
        got.iter().all(|m| m.starts_with("p1-")),
        "messages from other partitions leaked in: {got:?}"
    );
}
