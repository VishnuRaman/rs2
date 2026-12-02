use crate::stream_performance_metrics::{HealthThresholds, StreamMetrics};
use crate::{with_metrics, RS2Stream};
use async_stream::stream;
use futures_util::StreamExt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Debug)]
pub enum PipelineError {
    NoSource,
    NoSink,
    InvalidPipeline(String),
    RuntimeError(Box<dyn std::error::Error + Send + Sync>),
}

impl std::fmt::Display for PipelineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PipelineError::NoSource => write!(f, "Pipeline has no source"),
            PipelineError::NoSink => write!(f, "Pipeline has no sink"),
            PipelineError::InvalidPipeline(msg) => write!(f, "Invalid pipeline: {}", msg),
            PipelineError::RuntimeError(e) => write!(f, "Runtime error: {}", e),
        }
    }
}

impl std::error::Error for PipelineError {}

pub type PipelineResult<T> = Result<T, PipelineError>;

pub enum PipelineNode<T> {
    Source {
        name: String,
        func: Box<dyn Fn() -> RS2Stream<T> + Send + Sync>,
    },
    Transform {
        name: String,
        func: Box<dyn Fn(RS2Stream<T>) -> RS2Stream<T> + Send + Sync>,
    },
    Sink {
        name: String,
        func: Box<dyn Fn(RS2Stream<T>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>,
    },
    Branch {
        name: String,
        sinks: Vec<
            Box<dyn Fn(RS2Stream<T>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>,
        >,
    },
}

#[derive(Debug)]
pub struct PipelineConfig {
    pub name: String,
    pub buffer_size: usize,
    /// Collect throughput metrics for the pipeline.
    ///
    /// When set, [`Pipeline::run`] logs a summary at completion and
    /// [`Pipeline::run_with_metrics`] returns the collected
    /// [`StreamMetrics`]. This flag was previously declared and never read.
    pub enable_metrics: bool,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            name: "unnamed-pipeline".to_string(),
            buffer_size: 1000,
            enable_metrics: false,
        }
    }
}

pub struct Pipeline<T> {
    config: PipelineConfig,
    nodes: Vec<PipelineNode<T>>,
}

impl<T: Send + Clone + 'static> Pipeline<T> {
    pub fn new() -> Self {
        Self {
            config: PipelineConfig::default(),
            nodes: vec![],
        }
    }

    pub fn with_config(mut self, config: PipelineConfig) -> Self {
        self.config = config;
        self
    }

    pub fn named_source<F>(mut self, name: &str, f: F) -> Self
    where
        F: Fn() -> RS2Stream<T> + Send + Sync + 'static,
    {
        self.nodes.push(PipelineNode::Source {
            name: name.to_string(),
            func: Box::new(f),
        });
        self
    }

    pub fn source<F>(self, f: F) -> Self
    where
        F: Fn() -> RS2Stream<T> + Send + Sync + 'static,
    {
        self.named_source("source", f)
    }

    pub fn named_transform<F>(mut self, name: &str, f: F) -> Self
    where
        F: Fn(RS2Stream<T>) -> RS2Stream<T> + Send + Sync + 'static,
    {
        self.nodes.push(PipelineNode::Transform {
            name: name.to_string(),
            func: Box::new(f),
        });
        self
    }

    pub fn transform<F>(self, f: F) -> Self
    where
        F: Fn(RS2Stream<T>) -> RS2Stream<T> + Send + Sync + 'static,
    {
        self.named_transform("transform", f)
    }

    pub fn named_sink<F>(mut self, name: &str, f: F) -> Self
    where
        F: Fn(RS2Stream<T>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
    {
        self.nodes.push(PipelineNode::Sink {
            name: name.to_string(),
            func: Box::new(f),
        });
        self
    }

    pub fn sink<F>(self, f: F) -> Self
    where
        F: Fn(RS2Stream<T>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
    {
        self.named_sink("sink", f)
    }

    pub fn branch<F1, F2>(mut self, name: &str, f1: F1, f2: F2) -> Self
    where
        F1: Fn(RS2Stream<T>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
        F2: Fn(RS2Stream<T>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync + 'static,
    {
        self.nodes.push(PipelineNode::Branch {
            name: name.to_string(),
            sinks: vec![Box::new(f1), Box::new(f2)],
        });
        self
    }

    pub fn validate(&self) -> PipelineResult<()> {
        if self.nodes.is_empty() {
            return Err(PipelineError::InvalidPipeline("Empty pipeline".to_string()));
        }

        let mut has_source = false;
        let mut has_sink_or_branch = false;
        // `run` threads a single stream through the nodes in order, so a second
        // source would discard the first stream and any node after a terminal
        // would silently do nothing. Both used to pass validation.
        let mut consumed = false;

        for node in &self.nodes {
            match node {
                PipelineNode::Source { name, .. } => {
                    if has_source {
                        return Err(PipelineError::InvalidPipeline(format!(
                            "pipeline has more than one source (`{}`); the earlier stream \
                             would be discarded",
                            name
                        )));
                    }
                    has_source = true;
                }
                PipelineNode::Transform { name, .. } => {
                    if !has_source {
                        return Err(PipelineError::InvalidPipeline(format!(
                            "transform `{}` appears before any source",
                            name
                        )));
                    }
                    if consumed {
                        return Err(PipelineError::InvalidPipeline(format!(
                            "transform `{}` appears after a sink, so it would never run",
                            name
                        )));
                    }
                }
                PipelineNode::Sink { name, .. } | PipelineNode::Branch { name, .. } => {
                    if !has_source {
                        return Err(PipelineError::InvalidPipeline(format!(
                            "sink `{}` appears before any source",
                            name
                        )));
                    }
                    if consumed {
                        return Err(PipelineError::InvalidPipeline(format!(
                            "sink `{}` appears after the stream was already consumed",
                            name
                        )));
                    }
                    has_sink_or_branch = true;
                    consumed = true;
                }
            }
        }

        if !has_source {
            return Err(PipelineError::NoSource);
        }

        if !has_sink_or_branch {
            return Err(PipelineError::NoSink);
        }

        Ok(())
    }

    /// Run the pipeline, returning metrics when `enable_metrics` is set.
    pub async fn run_with_metrics(self) -> PipelineResult<Option<StreamMetrics>> {
        let name = self.config.name.clone();
        let enabled = self.config.enable_metrics;
        let collected = self.run_inner().await?;

        if enabled {
            if let Some(metrics) = &collected {
                log::info!(
                    "pipeline `{}`: {} items, {}",
                    name,
                    metrics.items_processed,
                    metrics.throughput_summary()
                );
            }
        }
        Ok(collected)
    }

    pub async fn run(self) -> PipelineResult<()> {
        let enabled = self.config.enable_metrics;
        let name = self.config.name.clone();
        let collected = self.run_inner().await?;

        if enabled {
            if let Some(metrics) = collected {
                log::info!(
                    "pipeline `{}`: {} items, {}",
                    name,
                    metrics.items_processed,
                    metrics.throughput_summary()
                );
            }
        }
        Ok(())
    }

    async fn run_inner(self) -> PipelineResult<Option<StreamMetrics>> {
        self.validate()?;

        let enable_metrics = self.config.enable_metrics;
        let metrics_name = self.config.name.clone();
        let mut collected: Option<Arc<Mutex<StreamMetrics>>> = None;

        let mut stream = None;

        for node in self.nodes {
            match node {
                PipelineNode::Source { name: _name, func } => {
                    let source = func();
                    stream = Some(if enable_metrics {
                        let (s, m) = with_metrics(
                            source,
                            metrics_name.clone(),
                            HealthThresholds::default(),
                        );
                        collected = Some(m);
                        s
                    } else {
                        source
                    });
                }
                PipelineNode::Transform { name: _name, func } => {
                    if let Some(s) = stream.take() {
                        stream = Some(func(s));
                    }
                }
                PipelineNode::Sink { name: _name, func } => {
                    if let Some(s) = stream.take() {
                        func(s).await;
                    }
                }
                PipelineNode::Branch { name: _name, sinks } => {
                    if let Some(s) = stream.take() {
                        // Fan out through one bounded channel per sink, with an
                        // awaited send, so the slowest sink paces the source.
                        //
                        // This used to be a `broadcast` ring fed by a
                        // non-waiting send: whenever the source outran a sink
                        // the oldest entries were overwritten, the sink logged
                        // a warning, and `run()` still returned `Ok` — a source
                        // larger than `buffer_size` delivered only its tail.
                        let capacity = self.config.buffer_size.max(1);
                        let mut tasks = BranchTasks::default();
                        let mut senders = Vec::new();
                        let mut sink_handles = Vec::new();
                        for sink_func in sinks {
                            let (tx, mut rx) = tokio::sync::mpsc::channel::<T>(capacity);
                            senders.push(tx);
                            let sink_stream = stream! {
                                while let Some(item) = rx.recv().await {
                                    yield item;
                                }
                            }
                            .boxed();
                            let handle = tokio::spawn(async move {
                                sink_func(sink_stream).await;
                            });
                            tasks.0.push(handle.abort_handle());
                            sink_handles.push(handle);
                        }

                        // Dropping `senders` when the source is exhausted closes
                        // every channel and lets the sinks finish.
                        let feeder = tokio::spawn(async move {
                            let mut stream = s;
                            while let Some(item) = stream.next().await {
                                // A sink that has finished early just stops
                                // receiving; the others still get every item.
                                senders.retain(|tx| !tx.is_closed());
                                if senders.is_empty() {
                                    break;
                                }
                                let last = senders.len() - 1;
                                for tx in &senders[..last] {
                                    let _ = tx.send(item.clone()).await;
                                }
                                let _ = senders[last].send(item).await;
                            }
                        });
                        tasks.0.push(feeder.abort_handle());

                        // `tasks` aborts whatever is still running if this
                        // future is dropped (a timeout or `select!` around
                        // `run()`) or returns early below.
                        for handle in sink_handles {
                            if let Err(e) = handle.await {
                                return Err(PipelineError::RuntimeError(Box::new(e)));
                            }
                        }

                        // Every sink has finished, so nothing more can be
                        // delivered. Stop the feeder instead of waiting for it:
                        // parked on a quiet source it only notices the closed
                        // channels when another item arrives, which on a live
                        // source may be never.
                        feeder.abort();
                        match feeder.await {
                            Ok(()) => {}
                            Err(e) if e.is_cancelled() => {}
                            Err(e) => return Err(PipelineError::RuntimeError(Box::new(e))),
                        }
                        drop(tasks);
                    }
                }
            }
        }

        let snapshot = match collected {
            Some(m) => Some(m.lock().await.clone()),
            None => None,
        };
        Ok(snapshot)
    }
}

/// Aborts a branch's feeder and sink tasks when dropped, so cancelling
/// `Pipeline::run()` — or returning early because one sink panicked — does not
/// leave the rest running detached. Aborting a finished task is a no-op.
#[derive(Default)]
struct BranchTasks(Vec<tokio::task::AbortHandle>);

impl Drop for BranchTasks {
    fn drop(&mut self) {
        for task in &self.0 {
            task.abort();
        }
    }
}

// Fix the Default implementation to match the trait bounds
impl<T: Send + Clone + 'static> Default for Pipeline<T> {
    fn default() -> Self {
        Self::new()
    }
}
