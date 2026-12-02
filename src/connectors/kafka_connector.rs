use crate::connectors::{ConnectorError, HealthStatus, StreamConnector};
use crate::RS2Stream;
use async_stream::stream;
use async_trait::async_trait;
use futures_util::StreamExt;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Message, TopicPartitionList};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex; // ← Use Tokio Mutex!

/// Kafka connector for RS2 streams
#[derive(Debug, Clone)]
pub struct KafkaConnector {
    bootstrap_servers: String,
    consumer_group: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KafkaConfig {
    /// Topic name
    pub topic: String,
    /// Consumer group ID (for consumers)
    pub group_id: Option<String>,
    /// Partition to read from/write to (optional)
    pub partition: Option<i32>,
    /// Start from beginning of topic
    pub from_beginning: bool,
    /// Additional Kafka configuration
    pub kafka_config: Option<HashMap<String, String>>,
    /// Enable auto-commit for consumers
    pub enable_auto_commit: bool,
    /// Commit interval in milliseconds
    pub auto_commit_interval_ms: Option<u64>,
    /// Session timeout in milliseconds
    pub session_timeout_ms: Option<u64>,
    /// Message timeout in milliseconds
    pub message_timeout_ms: Option<u64>,
    /// JSON field of the serialized message to use as the Kafka partition key.
    ///
    /// `None` (the default) sends no key, so Kafka partitions round-robin.
    /// Dotted paths are supported (`"user.id"`).
    ///
    /// This replaces an earlier implementation that tried to parse every
    /// payload as a JSON string and split it on `-`, deriving partition keys
    /// from arbitrary user data.
    pub key_field: Option<String>,
}

impl Default for KafkaConfig {
    fn default() -> Self {
        Self {
            topic: String::new(),
            group_id: None,
            partition: None,
            from_beginning: false,
            kafka_config: None,
            enable_auto_commit: true,
            auto_commit_interval_ms: Some(5000),
            session_timeout_ms: Some(30000),
            message_timeout_ms: Some(30000),
            key_field: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct KafkaMetadata {
    pub topic: String,
    pub partition_count: i32,
    pub messages_produced: u64,
    pub messages_consumed: u64,
    pub bytes_sent: u64,
    pub bytes_received: u64,
    pub last_offset: Option<i64>,
    pub consumer_lag: Option<i64>,
    pub throughput: f64,
}

/// An item [`KafkaConnector::to_sink_with_errors`] could not deliver, handed
/// back with the reason so it can be retried or dead-lettered.
#[derive(Debug)]
pub struct SendFailure<T> {
    /// The item itself. It was never sent, so it is yours again.
    pub item: T,
    /// Why it could not be sent: serialization, or the broker rejecting it.
    pub error: ConnectorError,
}

/// What [`KafkaConnector::to_sink_with_errors`] produced, and what it could not.
#[derive(Debug)]
pub struct SinkReport<T> {
    /// Counts and throughput for the items that *were* delivered.
    pub metadata: KafkaMetadata,
    /// Every item that was not delivered. Empty on a fully successful run.
    pub failures: Vec<SendFailure<T>>,
}

impl<T> SinkReport<T> {
    /// True when nothing was dropped.
    pub fn all_delivered(&self) -> bool {
        self.failures.is_empty()
    }

    /// How many items failed to send.
    pub fn failure_count(&self) -> usize {
        self.failures.len()
    }
}

/// Whether a consumer error means the consumer can no longer make progress.
///
/// `recv()` also reports transient conditions librdkafka recovers from by
/// itself — a broker restart, a dropped connection, all brokers briefly down.
/// The source streams used to end on *any* of them, so one blip stopped
/// consumption for good while the pipeline looked as if it had simply
/// finished. Only a fatal error should do that.
fn is_fatal_consumer_error(error: &rdkafka::error::KafkaError) -> bool {
    use rdkafka::error::{KafkaError, RDKafkaErrorCode};
    match error {
        KafkaError::MessageConsumptionFatal(_) => true,
        KafkaError::MessageConsumption(code) => matches!(
            code,
            RDKafkaErrorCode::Fatal
                | RDKafkaErrorCode::Authentication
                | RDKafkaErrorCode::TopicAuthorizationFailed
                | RDKafkaErrorCode::GroupAuthorizationFailed
                | RDKafkaErrorCode::UnknownGroup
        ),
        _ => false,
    }
}

/// Pull `key_field` out of an already-serialized payload.
///
/// Returns `None` when no field is configured, the payload is not a JSON
/// object, or the field is absent — in which case the record is sent without a
/// key and Kafka partitions it round-robin.
pub(crate) fn extract_partition_key(payload: &[u8], key_field: Option<&str>) -> Option<String> {
    let field = key_field?;
    let value: serde_json::Value = serde_json::from_slice(payload).ok()?;

    let mut current = &value;
    for part in field.split('.') {
        current = current.get(part)?;
    }

    match current {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

impl KafkaConnector {
    pub fn new(bootstrap_servers: &str) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.to_string(),
            consumer_group: None,
        }
    }

    pub fn with_consumer_group(mut self, group_id: &str) -> Self {
        self.consumer_group = Some(group_id.to_string());
        self
    }

    fn create_consumer_config(&self, config: &KafkaConfig) -> ClientConfig {
        let mut client_config = ClientConfig::new();

        client_config
            .set("bootstrap.servers", &self.bootstrap_servers)
            .set("enable.auto.commit", &config.enable_auto_commit.to_string())
            .set(
                "session.timeout.ms",
                &config.session_timeout_ms.unwrap_or(30000).to_string(),
            );

        let group_id = config
            .group_id
            .clone()
            .or_else(|| self.consumer_group.clone());
        if let Some(group_id) = group_id {
            client_config.set("group.id", group_id);
        }

        if let Some(interval) = config.auto_commit_interval_ms {
            client_config.set("auto.commit.interval.ms", &interval.to_string());
        }

        if config.from_beginning {
            client_config.set("auto.offset.reset", "earliest");
        } else {
            client_config.set("auto.offset.reset", "latest");
        }

        if let Some(kafka_config) = &config.kafka_config {
            for (key, value) in kafka_config {
                client_config.set(key, value);
            }
        }

        client_config
    }

    /// Real metadata for `topic`, or for the whole cluster when `None`.
    pub async fn fetch_metadata(
        &self,
        topic: Option<&str>,
    ) -> Result<KafkaMetadata, ConnectorError> {
        // librdkafka's metadata call is synchronous and can block for the
        // whole timeout when the broker is unreachable. Run inline it froze an
        // async worker (the entire runtime, on a current-thread one) for up to
        // ten seconds per call.
        let servers = self.bootstrap_servers.clone();
        let topic_owned = topic.map(str::to_string);
        let partition_count = tokio::task::spawn_blocking(move || -> Result<i32, ConnectorError> {
            let consumer: StreamConsumer = ClientConfig::new()
                .set("bootstrap.servers", &servers)
                .set("group.id", "rs2-metadata-probe")
                .create()
                .map_err(|e| ConnectorError::ConnectionFailed(e.to_string()))?;
            let md = consumer
                .fetch_metadata(topic_owned.as_deref(), Duration::from_secs(10))
                .map_err(|e| ConnectorError::ConnectorSpecific(e.to_string()))?;
            Ok(md.topics().iter().map(|t| t.partitions().len() as i32).sum())
        })
        .await
        .map_err(|e| ConnectorError::ConnectorSpecific(format!("metadata task failed: {e}")))??;

        Ok(KafkaMetadata {
            topic: topic.unwrap_or("").to_string(),
            partition_count,
            messages_produced: 0,
            messages_consumed: 0,
            bytes_sent: 0,
            bytes_received: 0,
            last_offset: None,
            consumer_lag: None,
            throughput: 0.0,
        })
    }

    /// Real metadata for a single topic, including its partition count.
    pub async fn topic_metadata(&self, topic: &str) -> Result<KafkaMetadata, ConnectorError> {
        self.fetch_metadata(Some(topic)).await
    }

    /// Build and subscribe a consumer for `config`.
    ///
    /// Kafka requires a consumer group to subscribe. Without one librdkafka
    /// fails with `Local: Unknown group`, which says nothing about the cause —
    /// so check for it up front.
    fn subscribed_consumer(
        &self,
        config: &KafkaConfig,
    ) -> Result<StreamConsumer, ConnectorError> {
        if config.group_id.is_none() && self.consumer_group.is_none() {
            return Err(ConnectorError::InvalidConfiguration(
                "a consumer group is required to consume: set KafkaConfig::group_id \
                 or build the connector with `.with_consumer_group(..)`"
                    .to_string(),
            ));
        }

        let consumer: StreamConsumer = self
            .create_consumer_config(config)
            .create()
            .map_err(|e| ConnectorError::ConnectionFailed(e.to_string()))?;

        match config.partition {
            // An explicit partition is a manual assignment. Subscribing as
            // well leaves the group join pending, and when it completes the
            // rebalance replaces this assignment with the group's — the stream
            // then delivered every partition, not the one asked for.
            Some(partition) => {
                let mut tpl = TopicPartitionList::new();
                if config.from_beginning {
                    tpl.add_partition_offset(&config.topic, partition, rdkafka::Offset::Beginning)
                        .map_err(|e| ConnectorError::ConnectorSpecific(e.to_string()))?;
                } else {
                    // No explicit offset: resume from the group's committed
                    // offset, else `auto.offset.reset`.
                    tpl.add_partition(&config.topic, partition);
                }
                consumer
                    .assign(&tpl)
                    .map_err(|e| ConnectorError::ConnectorSpecific(e.to_string()))?;
            }
            None => {
                consumer
                    .subscribe(&[config.topic.as_str()])
                    .map_err(|e| ConnectorError::ConnectorSpecific(e.to_string()))?;
            }
        }

        Ok(consumer)
    }

    /// Consume a topic, surfacing per-message failures instead of dropping them.
    ///
    /// [`StreamConnector::from_source`] yields bare `T` and has nowhere to put a
    /// decode error, so it logs and skips — a malformed message is invisible to
    /// the caller. This yields `Result` so you can decide.
    pub async fn from_source_with_errors<T>(
        &self,
        config: KafkaConfig,
    ) -> Result<RS2Stream<Result<T, ConnectorError>>, ConnectorError>
    where
        T: for<'de> Deserialize<'de> + Send + 'static,
    {
        let consumer = self.subscribed_consumer(&config)?;
        let topic = config.topic.clone();

        Ok(stream! {
            loop {
                match consumer.recv().await {
                    Ok(message) => {
                        let Some(payload) = message.payload() else { continue };
                        match serde_json::from_slice::<T>(payload) {
                            Ok(item) => yield Ok(item),
                            Err(e) => yield Err(ConnectorError::ConnectorSpecific(format!(
                                "failed to deserialize message from `{}`: {}",
                                topic, e
                            ))),
                        }
                    }
                    Err(e) => {
                        // Report every error, but only a fatal one ends the
                        // stream: see `is_fatal_consumer_error`.
                        let fatal = is_fatal_consumer_error(&e);
                        yield Err(ConnectorError::ConnectionFailed(e.to_string()));
                        if fatal {
                            break;
                        }
                    }
                }
            }
        }
        .boxed())
    }

    /// Consume a topic with manual offset commits.
    ///
    /// Returns the stream plus a [`CommitHandle`]. `KafkaConfig` has always
    /// exposed `enable_auto_commit`, but with no way to commit by hand: setting
    /// it to `false` meant offsets were simply never committed. This forces
    /// `enable.auto.commit=false` and hands back the means to commit.
    pub async fn from_source_manual_commit<T>(
        &self,
        config: KafkaConfig,
    ) -> Result<(RS2Stream<Result<T, ConnectorError>>, CommitHandle), ConnectorError>
    where
        T: for<'de> Deserialize<'de> + Send + 'static,
    {
        let mut config = config;
        config.enable_auto_commit = false;

        let consumer = Arc::new(self.subscribed_consumer(&config)?);
        let handle = CommitHandle {
            consumer: Arc::clone(&consumer),
        };
        let topic = config.topic.clone();
        let stream_consumer = Arc::clone(&consumer);

        let stream = stream! {
            loop {
                match stream_consumer.recv().await {
                    Ok(message) => {
                        let Some(payload) = message.payload() else { continue };
                        match serde_json::from_slice::<T>(payload) {
                            Ok(item) => yield Ok(item),
                            Err(e) => yield Err(ConnectorError::ConnectorSpecific(format!(
                                "failed to deserialize message from `{}`: {}",
                                topic, e
                            ))),
                        }
                    }
                    Err(e) => {
                        // Report every error, but only a fatal one ends the
                        // stream: see `is_fatal_consumer_error`.
                        let fatal = is_fatal_consumer_error(&e);
                        yield Err(ConnectorError::ConnectionFailed(e.to_string()));
                        if fatal {
                            break;
                        }
                    }
                }
            }
        }
        .boxed();

        Ok((stream, handle))
    }

    /// Send every item, handing back the ones that could not be delivered.
    ///
    /// [`StreamConnector::to_sink`] logs a failed send and carries on, so an
    /// undeliverable item — one over the broker's size limit, or any item at
    /// all when the broker is unreachable — vanishes while the call still
    /// returns `Ok`. The only hint is `messages_produced` coming back short.
    ///
    /// This is the producer-side counterpart to
    /// [`from_source_with_errors`](KafkaConnector::from_source_with_errors):
    /// failed items come back in [`SinkReport::failures`] with their reason,
    /// so you can retry them or route them to a dead-letter topic.
    ///
    /// Note that failed items are retained in memory until the call returns.
    ///
    /// ```no_run
    /// # use rs2_stream::connectors::kafka_connector::{KafkaConnector, KafkaConfig};
    /// # use rs2_stream::rs2::*;
    /// # async fn demo(connector: KafkaConnector, config: KafkaConfig) {
    /// let report = connector
    ///     .to_sink_with_errors(from_iter(vec!["a".to_string()]), config)
    ///     .await
    ///     .unwrap();
    ///
    /// if !report.all_delivered() {
    ///     for failure in &report.failures {
    ///         eprintln!("undelivered {:?}: {}", failure.item, failure.error);
    ///     }
    /// }
    /// # }
    /// ```
    pub async fn to_sink_with_errors<T>(
        &self,
        stream: RS2Stream<T>,
        config: KafkaConfig,
    ) -> Result<SinkReport<T>, ConnectorError>
    where
        T: Serialize + Send + 'static,
    {
        let (metadata, failures) = self.produce_all(stream, config, true).await?;
        Ok(SinkReport {
            metadata,
            failures: failures.unwrap_or_default(),
        })
    }

    /// The single producer both sink paths run through.
    ///
    /// `retain_failures` decides what happens to an item that cannot be sent:
    /// keep it (for `to_sink_with_errors`) or log it and move on (for
    /// `to_sink`, which must not accumulate a whole failed stream in memory).
    async fn produce_all<T>(
        &self,
        stream: RS2Stream<T>,
        config: KafkaConfig,
        retain_failures: bool,
    ) -> Result<(KafkaMetadata, Option<Vec<SendFailure<T>>>), ConnectorError>
    where
        T: Serialize + Send + 'static,
    {
        if config.topic.trim().is_empty() {
            return Err(ConnectorError::InvalidConfiguration(
                "Topic name cannot be empty".to_string(),
            ));
        }

        let client_config = self.create_producer_config(&config);
        let producer: FutureProducer = client_config
            .create()
            .map_err(|e| ConnectorError::ConnectionFailed(e.to_string()))?;

        let start = Instant::now();
        let messages_produced = Arc::new(Mutex::new(0u64));
        let bytes_sent = Arc::new(Mutex::new(0u64));
        let failures: Arc<Mutex<Vec<SendFailure<T>>>> = Arc::new(Mutex::new(Vec::new()));

        stream
            .for_each(|item| {
                let producer = producer.clone();
                let topic = config.topic.clone();
                let partition = config.partition;
                let key_field = config.key_field.clone();
                let messages_counter = Arc::clone(&messages_produced);
                let bytes_counter = Arc::clone(&bytes_sent);
                let failures = Arc::clone(&failures);

                async move {
                    let payload = match serde_json::to_vec(&item) {
                        Ok(payload) => payload,
                        Err(e) => {
                            let error = ConnectorError::SerializationError(e.to_string());
                            if retain_failures {
                                failures.lock().await.push(SendFailure { item, error });
                            } else {
                                log::error!("Failed to serialize message for Kafka: {}", error);
                            }
                            return;
                        }
                    };

                    let key_string = extract_partition_key(&payload, key_field.as_deref());
                    let mut record = FutureRecord::to(&topic).payload(&payload);
                    if let Some(ref key) = key_string {
                        record = record.key(key);
                    }
                    if let Some(p) = partition {
                        record = record.partition(p);
                    }

                    match producer.send(record, Duration::from_secs(30)).await {
                        Ok(_) => {
                            *messages_counter.lock().await += 1;
                            *bytes_counter.lock().await += payload.len() as u64;
                            log::debug!("Sent message to Kafka topic: {}", topic);
                        }
                        Err((e, _)) => {
                            let error = ConnectorError::ConnectorSpecific(format!(
                                "failed to send message to `{}`: {}",
                                topic, e
                            ));
                            if retain_failures {
                                failures.lock().await.push(SendFailure { item, error });
                            } else {
                                log::error!("Failed to send message to Kafka: {}", error);
                            }
                        }
                    }
                }
            })
            .await;

        let elapsed = start.elapsed();
        let final_messages_produced = *messages_produced.lock().await;
        let final_bytes_sent = *bytes_sent.lock().await;

        let throughput = if elapsed.as_secs_f64() > 0.0 {
            final_messages_produced as f64 / elapsed.as_secs_f64()
        } else {
            0.0
        };

        let metadata = KafkaMetadata {
            topic: config.topic,
            partition_count: 1,
            messages_produced: final_messages_produced,
            messages_consumed: 0,
            bytes_sent: final_bytes_sent,
            bytes_received: 0,
            last_offset: None,
            consumer_lag: None,
            throughput,
        };

        let failures = if retain_failures {
            Some(Arc::try_unwrap(failures)
                .map(|m| m.into_inner())
                .unwrap_or_default())
        } else {
            None
        };

        Ok((metadata, failures))
    }

    fn create_producer_config(&self, config: &KafkaConfig) -> ClientConfig {
        let mut client_config = ClientConfig::new();

        client_config
            .set("bootstrap.servers", &self.bootstrap_servers)
            .set(
                "message.timeout.ms",
                &config.message_timeout_ms.unwrap_or(30000).to_string(),
            );

        if let Some(kafka_config) = &config.kafka_config {
            for (key, value) in kafka_config {
                client_config.set(key, value);
            }
        }

        client_config
    }
}

/// Commits offsets for a stream created by
/// [`KafkaConnector::from_source_manual_commit`].
#[derive(Clone)]
pub struct CommitHandle {
    consumer: Arc<StreamConsumer>,
}

impl CommitHandle {
    /// Commit the offsets consumed so far.
    ///
    /// `Async` hands the offsets to librdkafka to send in the background;
    /// use [`CommitHandle::commit_sync`] to wait for the broker.
    pub fn commit(&self) -> Result<(), ConnectorError> {
        self.consumer
            .commit_consumer_state(CommitMode::Async)
            .map_err(|e| ConnectorError::ConnectorSpecific(e.to_string()))
    }

    /// Commit the offsets consumed so far and wait for the broker to confirm.
    pub fn commit_sync(&self) -> Result<(), ConnectorError> {
        self.consumer
            .commit_consumer_state(CommitMode::Sync)
            .map_err(|e| ConnectorError::ConnectorSpecific(e.to_string()))
    }
}

#[async_trait]
impl<T> StreamConnector<T> for KafkaConnector
where
    T: for<'de> Deserialize<'de> + Serialize + Send + 'static,
{
    type Config = KafkaConfig;
    type Error = ConnectorError;
    type Metadata = KafkaMetadata;

    async fn from_source(&self, config: Self::Config) -> Result<RS2Stream<T>, Self::Error> {
        let consumer = self.subscribed_consumer(&config)?;
        let topic = config.topic.clone();
        let stream = stream! {
            loop {
                match consumer.recv().await {
                    Ok(message) => {
                        if let Some(payload) = message.payload() {
                            match serde_json::from_slice::<T>(payload) {
                                Ok(item) => {
                                    log::debug!("Received message from Kafka topic: {}", topic);
                                    yield item;
                                }
                                Err(e) => {
                                    log::error!("Failed to deserialize Kafka message: {}", e);
                                    continue;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        log::error!("Kafka consumer error: {}", e);
                        if is_fatal_consumer_error(&e) {
                            break;
                        }
                    }
                }
            }
        };

        Ok(stream.boxed())
    }

    async fn to_sink(
        &self,
        stream: RS2Stream<T>,
        config: Self::Config,
    ) -> Result<Self::Metadata, Self::Error> {
        // Delegates to the same producer as `to_sink_with_errors`, asking it to
        // log failures rather than retain them, so this path keeps its original
        // behaviour and never buffers undelivered items.
        let (metadata, _none) = self.produce_all(stream, config, false).await?;
        Ok(metadata)
    }

    async fn health_check(&self) -> Result<HealthStatus, Self::Error> {
        // The probe is a synchronous librdkafka call that blocks for up to
        // five seconds when the broker is down — exactly when health checks
        // matter — so it runs on the blocking pool, not on an async worker.
        let servers = self.bootstrap_servers.clone();
        tokio::task::spawn_blocking(move || -> Result<HealthStatus, ConnectorError> {
            // A client that cannot even be built is a configuration fault, not
            // a health result, so it stays an `Err`.
            let consumer: StreamConsumer = ClientConfig::new()
                .set("bootstrap.servers", &servers)
                .create()
                .map_err(|e| ConnectorError::ConnectionFailed(e.to_string()))?;

            let started = std::time::Instant::now();
            match consumer.fetch_metadata(Some("__consumer_offsets"), Duration::from_secs(5)) {
                Ok(_) => Ok(HealthStatus::healthy(started.elapsed())),
                // An unreachable broker is what this method exists to report.
                // It used to come back as `Err`, so callers could only learn
                // that something went wrong, never that the broker was down.
                Err(e) => Ok(HealthStatus::unhealthy(
                    format!("failed to fetch metadata from {}: {}", servers, e),
                    started.elapsed(),
                )),
            }
        })
        .await
        .map_err(|e| ConnectorError::ConnectorSpecific(format!("health check task failed: {e}")))?
    }

    /// Cluster-level metadata.
    ///
    /// This trait method takes no topic, so `topic` is empty and
    /// `partition_count` is the total across the cluster. Use
    /// [`KafkaConnector::topic_metadata`] for a specific topic. It previously
    /// returned hardcoded placeholders (`"unknown"` and zeros) without
    /// contacting the broker at all.
    async fn metadata(&self) -> Result<Self::Metadata, Self::Error> {
        self.fetch_metadata(None).await
    }

    fn name(&self) -> &'static str {
        "kafka"
    }

    fn version(&self) -> &'static str {
        "1.0.0"
    }
}

#[cfg(test)]
mod tests {
    use super::extract_partition_key;

    fn key(json: &str, field: Option<&str>) -> Option<String> {
        extract_partition_key(json.as_bytes(), field)
    }

    #[test]
    fn named_field_becomes_the_key() {
        assert_eq!(
            key(r#"{"user_id":"u1","seq":3}"#, Some("user_id")),
            Some("u1".to_string())
        );
    }

    #[test]
    fn dotted_paths_walk_the_whole_path() {
        // Not just the first segment: `user.id` must reach the inner value.
        assert_eq!(
            key(r#"{"user":{"id":"u7"}}"#, Some("user.id")),
            Some("u7".to_string())
        );
        // A path that stops short of a scalar yields no key rather than a
        // stringified object.
        assert_eq!(key(r#"{"user":{"id":"u7"}}"#, Some("user")), None);
    }

    #[test]
    fn numbers_are_stringified() {
        assert_eq!(
            key(r#"{"id":42}"#, Some("id")),
            Some("42".to_string())
        );
    }

    #[test]
    fn no_key_when_unconfigured_absent_or_unparseable() {
        assert_eq!(key(r#"{"user_id":"u1"}"#, None), None, "no key_field");
        assert_eq!(key(r#"{"user_id":"u1"}"#, Some("nope")), None, "absent field");
        assert_eq!(key("not json", Some("user_id")), None, "unparseable payload");
        assert_eq!(key(r#"["a"]"#, Some("user_id")), None, "not an object");
    }
}
