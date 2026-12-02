//! Advanced analytics for RS2 streams
//!
//! Provides time-based windowed aggregations and advanced stream joins for building sophisticated real-time analytics.

use crate::*;
use async_stream::stream;
use futures_core::Stream;
use futures_util::pin_mut;
use futures_util::stream::StreamExt;
use std::collections::HashMap;
use std::time::{Duration, SystemTime};

// ================================
// Time-based Windowed Aggregations
// ================================

/// Configuration for time-based windowing
#[derive(Debug, Clone)]
pub struct TimeWindowConfig {
    pub window_size: Duration,
    /// Distance between window starts.
    ///
    /// `None` (the default) means tumbling: the slide equals `window_size`, so
    /// windows tile the timeline exactly once. `Some(d)` with `d < window_size`
    /// gives overlapping sliding windows.
    ///
    /// `Some(d)` with `d > window_size` is legal and means sparse *sampling*
    /// windows — a `window_size` sample taken every `d`. Note that events
    /// falling in the gaps between samples are not part of any window and are
    /// dropped.
    ///
    /// This is an `Option` specifically so that
    /// `TimeWindowConfig { window_size: X, ..Default::default() }` stays
    /// tumbling at `X`. A fixed default slide silently turned every such config
    /// into sparse sampling and dropped nearly all events.
    pub slide_interval: Option<Duration>,
    pub watermark_delay: Duration,
    pub allowed_lateness: Duration,
}

impl TimeWindowConfig {
    /// The effective slide: `slide_interval` if set, otherwise `window_size`.
    pub fn effective_slide(&self) -> Duration {
        self.slide_interval.unwrap_or(self.window_size)
    }
}

impl Default for TimeWindowConfig {
    fn default() -> Self {
        Self {
            window_size: Duration::from_secs(60),
            slide_interval: None,
            watermark_delay: Duration::from_secs(10),
            allowed_lateness: Duration::from_secs(5),
        }
    }
}

/// A time-based window of events
#[derive(Debug)]
pub struct TimeWindow<T> {
    pub start_time: SystemTime,
    pub end_time: SystemTime,
    pub events: Vec<T>,
}

impl<T> TimeWindow<T> {
    pub fn new(start_time: SystemTime, end_time: SystemTime) -> Self {
        Self {
            start_time,
            end_time,
            events: Vec::new(),
        }
    }

    pub fn add_event(&mut self, event: T) {
        self.events.push(event);
    }

    pub fn is_complete(&self, watermark: SystemTime) -> bool {
        watermark >= self.end_time
    }
}

/// Create time-based windows from a stream of timestamped events
///
/// Honours every field of [`TimeWindowConfig`]:
///
/// - `window_size` — the span each window covers.
/// - `slide_interval` — how far apart window starts are. When it is smaller
///   than `window_size` the windows overlap and an event lands in every window
///   that covers it (a genuine sliding window). Equal to `window_size` gives
///   tumbling windows, which is the default.
/// - `watermark_delay` — how far behind the watermark a window must fall
///   before it is emitted.
/// - `allowed_lateness` — extra grace on top of `watermark_delay`. Events for a
///   window whose grace has already expired are dropped as too late rather than
///   reopening it.
///
/// `slide_interval` and `allowed_lateness` were previously stored and never
/// read, so sliding windows silently behaved as tumbling ones.
pub fn window_by_time<T, F>(
    stream: RS2Stream<T>,
    config: TimeWindowConfig,
    timestamp_fn: F,
) -> RS2Stream<TimeWindow<T>>
where
    T: Clone + Send + 'static,
    F: Fn(&T) -> SystemTime + Send + 'static,
{
    stream! {
        let mut windows: HashMap<u64, TimeWindow<T>> = HashMap::new();
        let mut watermark = SystemTime::UNIX_EPOCH;
        pin_mut!(stream);

        // Millisecond arithmetic throughout: `as_secs()` truncated sub-second
        // windows to zero and panicked on the division.
        let size_ms = config.window_size.as_millis().max(1) as u64;
        let slide_ms = config.effective_slide().as_millis().max(1) as u64;
        let grace_ms =
            saturating_millis(config.watermark_delay).saturating_add(saturating_millis(config.allowed_lateness));

        while let Some(event) = stream.next().await {
            let event_time = timestamp_fn(&event);
            if event_time > watermark {
                watermark = event_time;
            }
            let t_ms = event_time
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let watermark_ms = watermark
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;

            // Every window start `s` (a multiple of the slide) with s <= t < s + size.
            // For tumbling windows this is exactly one.
            let last_start = (t_ms / slide_ms) * slide_ms;
            let first_start = if t_ms >= size_ms {
                ((t_ms - size_ms) / slide_ms + 1) * slide_ms
            } else {
                0
            };

            let mut start = first_start;
            while start <= last_start {
                let end_ms = start + size_ms;

                // Too late: this window's grace has already expired, so it has
                // been emitted (or will be with the data it had).
                // `>=`, matching the emission test below. With `>` a watermark
                // sitting exactly on `end + grace` had already emitted the
                // window yet still admitted a late event, re-creating it.
                if watermark_ms >= end_ms.saturating_add(grace_ms) {
                    start += slide_ms;
                    continue;
                }

                windows
                    .entry(start)
                    .or_insert_with(|| {
                        TimeWindow::new(
                            SystemTime::UNIX_EPOCH + Duration::from_millis(start),
                            SystemTime::UNIX_EPOCH + Duration::from_millis(end_ms),
                        )
                    })
                    .add_event(event.clone());

                start += slide_ms;
            }

            // Emit windows whose end plus grace the watermark has passed.
            let mut ready: Vec<u64> = windows
                .iter()
                .filter(|(start, _)| watermark_ms >= start.saturating_add(size_ms).saturating_add(grace_ms))
                .map(|(start, _)| *start)
                .collect();
            ready.sort_unstable();

            for id in ready {
                if let Some(window) = windows.remove(&id) {
                    yield window;
                }
            }
        }

        // Emit remaining windows, oldest first.
        let mut leftover: Vec<u64> = windows.keys().copied().collect();
        leftover.sort_unstable();
        for id in leftover {
            if let Some(window) = windows.remove(&id) {
                yield window;
            }
        }
    }
    .boxed()
}

// ================================
// Stream Joins with Time Windows
// ================================

/// Whether two event times fall within `window` of each other, in either direction.
fn within_window(a: SystemTime, b: SystemTime, window: Duration) -> bool {
    let diff = if a > b {
        a.duration_since(b).unwrap_or_default()
    } else {
        b.duration_since(a).unwrap_or_default()
    };
    diff <= window
}

/// Configuration for time-windowed joins
#[derive(Debug, Clone)]
pub struct TimeJoinConfig {
    /// Maximum distance between two events' timestamps for them to join.
    /// The bound is inclusive.
    pub window_size: Duration,
    /// Extra grace, on top of `window_size`, before a buffered event is
    /// evicted — how far out of order events may arrive and still be matched.
    ///
    /// Raising it widens the join's memory; it never widens which pairs match,
    /// which `window_size` alone decides.
    pub watermark_delay: Duration,
}

impl Default for TimeJoinConfig {
    fn default() -> Self {
        Self {
            window_size: Duration::from_secs(60),
            watermark_delay: Duration::from_secs(10),
        }
    }
}

/// Join two streams with time-based windowing
/// If key_selector is provided, only join on matching keys; otherwise, cross join within the window.
pub fn join_with_time_window<T1, T2, F, G1, G2, K, FK1, FK2>(
    stream1: RS2Stream<T1>,
    stream2: RS2Stream<T2>,
    config: TimeJoinConfig,
    timestamp_fn1: G1,
    timestamp_fn2: G2,
    join_fn: F,
    key_selector: Option<(FK1, FK2)>,
) -> RS2Stream<(T1, T2)>
where
    T1: Clone + Send + Sync + 'static,
    T2: Clone + Send + Sync + 'static,
    F: Fn(T1, T2) -> (T1, T2) + Send + 'static,
    G1: Fn(&T1) -> SystemTime + Send + 'static,
    G2: Fn(&T2) -> SystemTime + Send + 'static,
    K: Eq + std::hash::Hash,
    FK1: Fn(&T1) -> K + Send + Sync + 'static,
    FK2: Fn(&T2) -> K + Send + Sync + 'static,
{
    enum Either<L, R> {
        Left(L),
        Right(R),
    }

    /// Bucket key for the join index.
    ///
    /// Indexing on the *hash* of the join key rather than the key itself keeps
    /// the public bounds unchanged (`K: Eq + Hash` already), since the key never
    /// has to be stored. Hash collisions only widen the candidate set — the
    /// existing `fk1(e1) == fk2(e2)` check still decides every match.
    fn bucket_of<K: std::hash::Hash>(key: &K) -> u64 {
        use std::hash::Hasher;
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        hasher.finish()
    }

    /// Drop buffered events that have fallen behind the watermark.
    fn prune<V>(buffer: &mut HashMap<u64, Vec<(V, SystemTime)>>, min_time: SystemTime) {
        buffer.retain(|_, items| {
            items.retain(|(_, t)| *t >= min_time);
            !items.is_empty()
        });
    }

    /// Events between watermark-eviction passes.
    ///
    /// Pruning used to run on every event, which was O(n) per event and
    /// quadratic overall on its own. Correctness does not depend on it —
    /// `within_window` still gates every pair — so it is pure memory hygiene and
    /// safe to amortise.
    const EVICT_INTERVAL: u32 = 256;

    stream! {
        // Bucketed by join-key hash. The unkeyed (cross join) case puts
        // everything in bucket 0, which is the correct behaviour there: every
        // pair genuinely has to be considered.
        let mut buffer1: HashMap<u64, Vec<(T1, SystemTime)>> = HashMap::new();
        let mut buffer2: HashMap<u64, Vec<(T2, SystemTime)>> = HashMap::new();
        let mut watermark = SystemTime::UNIX_EPOCH;
        let mut since_evict: u32 = 0;

        let s1 = stream1.map(Either::Left);
        let s2 = stream2.map(Either::Right);
        let merged = merge(s1, s2);
        pin_mut!(merged);

        while let Some(either) = merged.next().await {
            // Each arriving event is joined against the *opposite* buffer only,
            // so every pair is considered exactly once. With the hash index that
            // is one bucket rather than the whole buffer.
            match either {
                Either::Left(e1) => {
                    let t1 = timestamp_fn1(&e1);
                    if t1 > watermark { watermark = t1; }

                    let bucket = match key_selector {
                        Some((ref fk1, _)) => bucket_of(&fk1(&e1)),
                        None => 0,
                    };

                    if let Some(candidates) = buffer2.get(&bucket) {
                        for (e2, t2) in candidates {
                            if within_window(t1, *t2, config.window_size) {
                                let key_match = match key_selector {
                                    Some((ref fk1, ref fk2)) => fk1(&e1) == fk2(e2),
                                    None => true,
                                };
                                if key_match {
                                    yield join_fn(e1.clone(), e2.clone());
                                }
                            }
                        }
                    }

                    buffer1.entry(bucket).or_default().push((e1, t1));
                }
                Either::Right(e2) => {
                    let t2 = timestamp_fn2(&e2);
                    if t2 > watermark { watermark = t2; }

                    let bucket = match key_selector {
                        Some((_, ref fk2)) => bucket_of(&fk2(&e2)),
                        None => 0,
                    };

                    if let Some(candidates) = buffer1.get(&bucket) {
                        for (e1, t1) in candidates {
                            if within_window(*t1, t2, config.window_size) {
                                let key_match = match key_selector {
                                    Some((ref fk1, ref fk2)) => fk1(e1) == fk2(&e2),
                                    None => true,
                                };
                                if key_match {
                                    yield join_fn(e1.clone(), e2.clone());
                                }
                            }
                        }
                    }

                    buffer2.entry(bucket).or_default().push((e2, t2));
                }
            }

            since_evict += 1;
            if since_evict >= EVICT_INTERVAL {
                since_evict = 0;
                // Evict only what can no longer match. An event may still
                // arrive out of order behind the watermark, so the bound is the
                // window plus `watermark_delay` — the same "how late may an
                // event be" grace the field means in `TimeWindowConfig`. It was
                // declared, defaulted to 10s, and never read: buffers were
                // pruned exactly at the window edge, so an out-of-order event
                // arriving after an eviction pass silently lost its match no
                // matter how much delay the caller allowed for.
                //
                // `checked_sub`: the watermark can sit near the epoch.
                if let Some(min_time) = watermark
                    .checked_sub(config.window_size)
                    .and_then(|t| t.checked_sub(config.watermark_delay))
                {
                    prune(&mut buffer1, min_time);
                    prune(&mut buffer2, min_time);
                }
            }
        }
    }
    .boxed()
}

// ================================
// Extension Traits
// ================================

/// Extension trait for advanced analytics
pub trait AdvancedAnalyticsExt: Stream + Send + Sized + 'static {
    /// Apply time-based windowing to the stream
    fn window_by_time_rs2<F>(
        self,
        config: TimeWindowConfig,
        timestamp_fn: F,
    ) -> RS2Stream<TimeWindow<<Self as Stream>::Item>>
    where
        <Self as Stream>::Item: Clone + Send + 'static,
        F: Fn(&<Self as Stream>::Item) -> SystemTime + Send + 'static,
    {
        window_by_time(self.boxed(), config, timestamp_fn)
    }
    /// Join with another stream using time windows
    fn join_with_time_window_rs2<T2, F, G1, G2, K, FK1, FK2>(
        self,
        other: RS2Stream<T2>,
        config: TimeJoinConfig,
        timestamp_fn1: G1,
        timestamp_fn2: G2,
        join_fn: F,
        key_selector: Option<(FK1, FK2)>,
    ) -> RS2Stream<(Self::Item, T2)>
    where
        Self::Item: Clone + Send + Sync + 'static,
        T2: Clone + Send + Sync + 'static,
        F: Fn(Self::Item, T2) -> (Self::Item, T2) + Send + 'static,
        G1: Fn(&Self::Item) -> SystemTime + Send + 'static,
        G2: Fn(&T2) -> SystemTime + Send + 'static,
        K: Eq + std::hash::Hash,
        FK1: Fn(&Self::Item) -> K + Send + Sync + 'static,
        FK2: Fn(&T2) -> K + Send + Sync + 'static,
    {
        join_with_time_window(
            self.boxed(),
            other,
            config,
            timestamp_fn1,
            timestamp_fn2,
            join_fn,
            key_selector,
        )
    }
}

impl<S> AdvancedAnalyticsExt for S where S: Stream + Send + Sized + 'static {}

/// A duration in whole milliseconds, saturating instead of wrapping:
/// `as_millis()` is a `u128`, and `Duration::MAX` ("unlimited") must not
/// truncate to an arbitrary small number.
fn saturating_millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}
