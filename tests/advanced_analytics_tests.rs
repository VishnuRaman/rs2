use futures_util::stream::StreamExt;
use rs2_stream::advanced_analytics::*;
use rs2_stream::rs2::*;
use std::hash::{Hash, Hasher};
use std::time::{Duration, SystemTime};

#[derive(Debug, Clone, PartialEq)]
struct TestEvent {
    id: u64,
    event_type: String,
    timestamp: SystemTime,
}

impl TestEvent {
    fn new(id: u64, event_type: &str, timestamp: SystemTime) -> Self {
        Self {
            id,
            event_type: event_type.to_string(),
            timestamp,
        }
    }
}

/// A fixed instant, not `SystemTime::now()`.
///
/// Window ids are absolute multiples of the slide since the epoch, so with a
/// wall-clock base the number of windows an event set produces depends on where
/// "now" happens to fall relative to those multiples. This value is divisible by
/// 1000, 30_000 and 60_000, so every window boundary below is exact and the
/// expected output is the same on every run.
fn base() -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_millis(1_700_000_040_000)
}

fn ms(offset: u64) -> SystemTime {
    base() + Duration::from_millis(offset)
}

type IdKey = fn(&TestEvent) -> u64;

fn id_keys() -> Option<(IdKey, IdKey)> {
    fn k(e: &TestEvent) -> u64 {
        e.id
    }
    Some((k as IdKey, k as IdKey))
}

fn no_keys() -> Option<(IdKey, IdKey)> {
    None
}

// ---------------------------------------------------------------------------
// Windowing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_time_windowed_aggregations() {
    let events = vec![
        TestEvent::new(1, "login", ms(0)),
        TestEvent::new(2, "purchase", ms(1000)),
        TestEvent::new(3, "logout", ms(2000)),
    ];

    let config = TimeWindowConfig {
        window_size: Duration::from_secs(60),
        slide_interval: Some(Duration::from_secs(30)),
        watermark_delay: Duration::from_secs(5),
        allowed_lateness: Duration::from_secs(2),
    };

    let windows: Vec<_> = from_iter(events)
        .window_by_time_rs2(config, |event| event.timestamp)
        .collect()
        .await;

    // A 60s window sliding every 30s covers each instant twice, so all three
    // events land in both [base-30s, base+30s) and [base, base+60s).
    // Asserting only `!windows.is_empty()` passed just as happily when
    // slide_interval was ignored entirely and the windows were tumbling.
    assert_eq!(
        windows.len(),
        2,
        "60s/30s sliding windows must overlap: {:?}",
        windows.iter().map(|w| w.events.len()).collect::<Vec<_>>()
    );

    for (i, window) in windows.iter().enumerate() {
        let ids: Vec<u64> = window.events.iter().map(|e| e.id).collect();
        assert_eq!(ids, vec![1, 2, 3], "window {} lost events", i);
        assert!(window.start_time < window.end_time);
        assert_eq!(
            window.end_time.duration_since(window.start_time).unwrap(),
            Duration::from_secs(60),
            "window {} is not window_size wide",
            i
        );
    }

    // Emitted oldest first, one slide apart.
    assert_eq!(windows[0].start_time, base() - Duration::from_secs(30));
    assert_eq!(windows[1].start_time, base());
}

#[tokio::test]
async fn test_watermark_delay_keeps_windows_open_for_late_events() {
    // `watermark_delay` and `allowed_lateness` sum to the grace a window gets
    // past its end before it is emitted and further events for it are dropped.
    // Nothing in the suite read `watermark_delay`: zeroing it changed no test.
    async fn first_window(watermark_delay: Duration) -> Vec<u64> {
        let events = vec![
            TestEvent::new(1, "a", ms(0)),
            // Jumps the watermark 10s past the [0,1s) window.
            TestEvent::new(2, "b", ms(10_000)),
            // Late arrival belonging to that first window.
            TestEvent::new(3, "c", ms(500)),
        ];
        let config = TimeWindowConfig {
            window_size: Duration::from_millis(1000),
            slide_interval: Some(Duration::from_millis(1000)),
            watermark_delay,
            allowed_lateness: Duration::from_millis(0),
        };
        let windows: Vec<_> = from_iter(events)
            .window_by_time_rs2(config, |e| e.timestamp)
            .collect()
            .await;
        let first: Vec<&TimeWindow<TestEvent>> =
            windows.iter().filter(|w| w.start_time == base()).collect();
        // A window that has closed must never be recreated by a later event.
        assert_eq!(
            first.len(),
            1,
            "the [0,1s) window was emitted more than once: {} copies",
            first.len()
        );
        first[0].events.iter().map(|e| e.id).collect()
    }

    // 20s of grace: the window is still open when event 3 arrives 10s late.
    assert_eq!(
        first_window(Duration::from_secs(20)).await,
        vec![1, 3],
        "a 20s watermark_delay must admit an event 10s late"
    );

    // No grace: the window closed the moment the watermark passed its end.
    assert_eq!(
        first_window(Duration::from_millis(0)).await,
        vec![1],
        "with no grace the late event must be dropped"
    );
}

#[tokio::test]
async fn test_allowed_lateness_adds_to_the_same_grace() {
    // Grace is `watermark_delay + allowed_lateness`; either field alone must be
    // able to hold the window open. This is the `allowed_lateness` half.
    async fn first_window(allowed_lateness: Duration) -> Vec<u64> {
        let events = vec![
            TestEvent::new(1, "a", ms(0)),
            TestEvent::new(2, "b", ms(10_000)),
            TestEvent::new(3, "c", ms(500)),
        ];
        let config = TimeWindowConfig {
            window_size: Duration::from_millis(1000),
            slide_interval: Some(Duration::from_millis(1000)),
            watermark_delay: Duration::from_millis(0),
            allowed_lateness,
        };
        let windows: Vec<_> = from_iter(events)
            .window_by_time_rs2(config, |e| e.timestamp)
            .collect()
            .await;
        let first: Vec<&TimeWindow<TestEvent>> =
            windows.iter().filter(|w| w.start_time == base()).collect();
        assert_eq!(first.len(), 1, "the [0,1s) window was emitted twice");
        first[0].events.iter().map(|e| e.id).collect()
    }

    assert_eq!(first_window(Duration::from_secs(20)).await, vec![1, 3]);
    assert_eq!(first_window(Duration::from_millis(0)).await, vec![1]);
}

// ---------------------------------------------------------------------------
// Joins
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_time_windowed_joins() {
    let events1 = vec![
        TestEvent::new(1, "event1", ms(0)),
        TestEvent::new(2, "event2", ms(1000)),
    ];

    let events2 = vec![
        TestEvent::new(1, "event3", ms(0)),
        TestEvent::new(2, "event4", ms(1000)),
        TestEvent::new(1, "event5", ms(1000)),
    ];

    let config = TimeJoinConfig {
        window_size: Duration::from_secs(60),
        watermark_delay: Duration::from_secs(5),
    };

    let results: Vec<_> = from_iter(events1)
        .join_with_time_window_rs2(
            from_iter(events2),
            config,
            |e| e.timestamp,
            |e| e.timestamp,
            |e1, e2| (e1, e2),
            id_keys(),
        )
        .collect()
        .await;

    // Every pair is considered exactly once whichever side arrives first, so
    // the count is deterministic even though the output order is not.
    assert_eq!(results.len(), 3, "expected 3 keyed pairs: {:?}", results);
    assert_eq!(
        results.iter().filter(|(a, b)| a.id == 1 && b.id == 1).count(),
        2
    );
    assert_eq!(
        results.iter().filter(|(a, b)| a.id == 2 && b.id == 2).count(),
        1
    );
    for (e1, e2) in results {
        assert_eq!(e1.id, e2.id);
    }
}

#[tokio::test]
async fn test_join_respects_the_time_window() {
    // Same key on both sides; only the timestamps decide. Deleting the
    // `within_window` check entirely broke no test in the suite.
    async fn joins_at(gap: Duration) -> usize {
        from_iter(vec![TestEvent::new(1, "left", ms(0))])
            .join_with_time_window_rs2(
                from_iter(vec![TestEvent::new(1, "right", base() + gap)]),
                TimeJoinConfig {
                    window_size: Duration::from_secs(60),
                    watermark_delay: Duration::from_secs(0),
                },
                |e| e.timestamp,
                |e| e.timestamp,
                |a, b| (a, b),
                id_keys(),
            )
            .collect::<Vec<_>>()
            .await
            .len()
    }

    assert_eq!(joins_at(Duration::from_secs(30)).await, 1, "30s < 60s window");
    assert_eq!(
        joins_at(Duration::from_secs(60)).await,
        1,
        "the window bound is inclusive"
    );
    assert_eq!(
        joins_at(Duration::from_secs(61)).await,
        0,
        "61s apart is outside a 60s window and must not join"
    );

    // The check above only exercises the arm that runs when the *right* event
    // arrives second. The two sides are merged round-robin, so a left stream
    // that outnumbers the right one puts later left events through the other
    // arm, against an already-populated right buffer.
    let out_of_window: Vec<_> = from_iter(vec![
        TestEvent::new(1, "l", ms(0)),
        TestEvent::new(1, "l", base() + Duration::from_secs(61)),
        TestEvent::new(1, "l", base() + Duration::from_secs(62)),
        TestEvent::new(1, "l", base() + Duration::from_secs(63)),
    ])
    .join_with_time_window_rs2(
        from_iter(vec![TestEvent::new(1, "r", ms(0))]),
        TimeJoinConfig {
            window_size: Duration::from_secs(60),
            watermark_delay: Duration::from_secs(0),
        },
        |e| e.timestamp,
        |e| e.timestamp,
        |a, b| (a, b),
        id_keys(),
    )
    .collect()
    .await;
    assert_eq!(
        out_of_window.len(),
        1,
        "only the left event sharing the right event's timestamp is in window"
    );
}

#[tokio::test]
async fn test_join_cross_joins_when_no_key_selector_is_given() {
    let results: Vec<_> = from_iter(vec![
        TestEvent::new(1, "l1", ms(0)),
        TestEvent::new(2, "l2", ms(0)),
    ])
    .join_with_time_window_rs2(
        from_iter(vec![
            TestEvent::new(8, "r1", ms(0)),
            TestEvent::new(9, "r2", ms(0)),
        ]),
        TimeJoinConfig {
            window_size: Duration::from_secs(60),
            watermark_delay: Duration::from_secs(0),
        },
        |e| e.timestamp,
        |e| e.timestamp,
        |a, b| (a, b),
        no_keys(),
    )
    .collect()
    .await;

    // `None` means cross join: bucketing must not partition the buffers.
    let mut pairs: Vec<(u64, u64)> = results.iter().map(|(a, b)| (a.id, b.id)).collect();
    pairs.sort();
    assert_eq!(pairs, vec![(1, 8), (1, 9), (2, 8), (2, 9)]);
}

#[tokio::test]
async fn test_join_buffer_eviction_does_not_drop_live_matches() {
    // Buffers are pruned every 256 events against `watermark - window_size -
    // watermark_delay`. This drives the stream past that threshold with matches
    // that are all still inside the window, so a prune bound that is too tight
    // shows up as missing pairs rather than as a slow test.
    const N: u64 = 300;

    // Ids ascend on the left and descend on the right, so the two halves of
    // each pair are ~N events apart in the merged stream: the second half of
    // the matches can only happen after eviction has already run. The right
    // stream also jumps the watermark to the far end on its first event, so
    // every buffered entry is behind the watermark when a pass fires.
    let left: Vec<TestEvent> = (0..N)
        .map(|i| TestEvent::new(i, "l", ms(i * 1000)))
        .collect();
    let right: Vec<TestEvent> = (0..N)
        .map(|i| TestEvent::new(N - 1 - i, "r", ms((N - 1 - i) * 1000)))
        .collect();

    let results: Vec<_> = from_iter(left)
        .join_with_time_window_rs2(
            from_iter(right),
            TimeJoinConfig {
                window_size: Duration::from_secs(600),
                watermark_delay: Duration::from_secs(0),
            },
            |e| e.timestamp,
            |e| e.timestamp,
            |a, b| (a, b),
            id_keys(),
        )
        .collect()
        .await;

    assert_eq!(
        results.len(),
        N as usize,
        "eviction dropped events that were still inside the join window"
    );
    for (a, b) in results {
        assert_eq!(a.id, b.id);
    }
}

#[tokio::test]
async fn test_join_watermark_delay_preserves_out_of_order_matches() {
    // The point of the field. A pair 5s apart is well inside a 10s window, but
    // the right half arrives 95s behind the watermark, long after an eviction
    // pass has run. Pruning at the window edge alone throws the left half away
    // and the match is silently lost; the configured delay is what keeps it.
    async fn matches(watermark_delay: Duration) -> usize {
        // Filler pins the watermark 100s ahead and pushes the merged stream
        // past the 256-event eviction interval. Disjoint id ranges per side, so
        // filler never joins anything and only the id-1 pair can match.
        let mut left = vec![TestEvent::new(1, "l", ms(0))];
        left.extend((1000..1300).map(|i| TestEvent::new(i, "lf", ms(100_000))));

        let mut right: Vec<TestEvent> = (2000..2300)
            .map(|i| TestEvent::new(i, "rf", ms(100_000)))
            .collect();
        right.push(TestEvent::new(1, "r", ms(5_000)));

        from_iter(left)
            .join_with_time_window_rs2(
                from_iter(right),
                TimeJoinConfig {
                    window_size: Duration::from_secs(10),
                    watermark_delay,
                },
                |e| e.timestamp,
                |e| e.timestamp,
                |a, b| (a, b),
                id_keys(),
            )
            .collect::<Vec<_>>()
            .await
            .len()
    }

    assert_eq!(
        matches(Duration::from_secs(600)).await,
        1,
        "a 600s delay must keep the left event buffered for its late partner"
    );
    assert_eq!(
        matches(Duration::from_secs(0)).await,
        0,
        "with no delay the entry is evicted at the window edge and the pair is lost"
    );
}

#[tokio::test]
async fn test_join_watermark_delay_widens_eviction_not_matching() {
    // `watermark_delay` buys buffer lifetime for out-of-order arrivals. It must
    // not change which pairs match — that is `window_size` alone.
    let far = base() + Duration::from_secs(3600);
    let results: Vec<_> = from_iter(vec![TestEvent::new(1, "l", ms(0))])
        .join_with_time_window_rs2(
            from_iter(vec![TestEvent::new(1, "r", far)]),
            TimeJoinConfig {
                window_size: Duration::from_secs(60),
                // Generous grace, still far short of making a 1h gap join.
                watermark_delay: Duration::from_secs(7200),
            },
            |e| e.timestamp,
            |e| e.timestamp,
            |a, b| (a, b),
            id_keys(),
        )
        .collect()
        .await;

    assert!(
        results.is_empty(),
        "watermark_delay must not widen the join window: {:?}",
        results.len()
    );
}

// ---------------------------------------------------------------------------
// Config and window value types
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_window_config_default() {
    let config = TimeWindowConfig::default();
    assert_eq!(config.window_size, Duration::from_secs(60));
    // `None` means "tumbling at window_size". A fixed 60s default silently
    // turned `{ window_size: X, ..Default::default() }` into sparse sampling.
    assert_eq!(config.slide_interval, None);
    assert_eq!(config.effective_slide(), Duration::from_secs(60));
    assert_eq!(config.watermark_delay, Duration::from_secs(10));
    assert_eq!(config.allowed_lateness, Duration::from_secs(5));

    // `effective_slide` must track `window_size`, not the default.
    let custom = TimeWindowConfig {
        window_size: Duration::from_secs(5),
        ..Default::default()
    };
    assert_eq!(custom.effective_slide(), Duration::from_secs(5));
}

#[tokio::test]
async fn test_time_join_config_default() {
    let config = TimeJoinConfig::default();
    assert_eq!(config.window_size, Duration::from_secs(60));
    assert_eq!(config.watermark_delay, Duration::from_secs(10));
}

#[tokio::test]
async fn test_time_window_operations() {
    let start_time = base();
    let end_time = start_time + Duration::from_secs(60);

    let mut window = TimeWindow::new(start_time, end_time);
    assert!(window.events.is_empty());

    window.add_event(TestEvent::new(1, "test", start_time));
    window.add_event(TestEvent::new(2, "test", start_time));
    assert_eq!(window.events.len(), 2, "add_event must not overwrite");

    // `is_complete` is `watermark >= end_time`. The boundary is the only
    // interesting case, and it was the one case not covered: end+5s and
    // start+30s pass under `>` just as well as under `>=`.
    assert!(
        window.is_complete(end_time),
        "a watermark exactly at end_time completes the window"
    );
    assert!(
        !window.is_complete(end_time - Duration::from_millis(1)),
        "one millisecond short must not complete the window"
    );
    assert!(window.is_complete(end_time + Duration::from_secs(5)));
    assert!(!window.is_complete(start_time + Duration::from_secs(30)));
}

#[tokio::test]
async fn test_extension_trait_methods() {
    // Previously this only constructed the streams and dropped them, so it was
    // a compile check wearing a test's clothes. Drive them and check the output.
    let windows: Vec<_> = from_iter(vec![TestEvent::new(1, "test", ms(0))])
        .window_by_time_rs2(TimeWindowConfig::default(), |e| e.timestamp)
        .collect()
        .await;
    assert_eq!(windows.len(), 1);
    assert_eq!(windows[0].events[0].id, 1);

    let joined: Vec<_> = from_iter(vec![TestEvent::new(1, "test", ms(0))])
        .join_with_time_window_rs2(
            from_iter(vec![TestEvent::new(2, "test", ms(0))]),
            TimeJoinConfig::default(),
            |e| e.timestamp,
            |e| e.timestamp,
            |e1, e2| (e1, e2),
            no_keys(),
        )
        .collect()
        .await;
    assert_eq!(joined.len(), 1, "unkeyed join of 1x1 yields one pair");
    assert_eq!((joined[0].0.id, joined[0].1.id), (1, 2));
}

#[tokio::test]
async fn test_windows_are_emitted_before_the_source_ends() {
    use futures_util::stream;

    // A source that produces three events and then never finishes. Holding
    // every window until end-of-stream is invisible to `.collect()` on a finite
    // stream, but on a live one it means unbounded memory and no output at all.
    let source = stream::iter(vec![
        TestEvent::new(1, "a", ms(0)),
        TestEvent::new(2, "b", ms(1000)),
        TestEvent::new(3, "c", ms(2000)),
    ])
    .chain(stream::pending());

    let mut windowed = source.window_by_time_rs2(
        TimeWindowConfig {
            window_size: Duration::from_millis(1000),
            slide_interval: Some(Duration::from_millis(1000)),
            watermark_delay: Duration::from_millis(0),
            allowed_lateness: Duration::from_millis(0),
        },
        |e| e.timestamp,
    );

    let first = tokio::time::timeout(Duration::from_secs(2), windowed.next())
        .await
        .expect("no window emitted while the source was still open")
        .expect("stream ended unexpectedly");

    assert_eq!(first.start_time, base(), "oldest window emitted first");
    assert_eq!(
        first.events.iter().map(|e| e.id).collect::<Vec<_>>(),
        vec![1],
        "the [0,1s) window closes once the watermark reaches 2s"
    );
}

/// A join key whose `Hash` is deliberately useless: every value hashes alike,
/// while `Eq` still distinguishes them.
///
/// The join indexes on `hash(key)`, so with a well-behaved `Hash` the bucketing
/// alone keeps different keys apart and the `fk1(e1) == fk2(e2)` check is
/// exercised only by a collision. `K: Eq + Hash` does not promise a good hash —
/// a user-written impl may be this bad — so this makes the collision path the
/// only path and pins the check that has to catch it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CollidingKey(u64);

impl Hash for CollidingKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // Same hash for every key; `Eq` still tells them apart, which is all
        // the Hash/Eq contract requires.
        0u8.hash(state);
    }
}

type CollidingSelector = fn(&TestEvent) -> CollidingKey;

fn colliding_keys() -> Option<(CollidingSelector, CollidingSelector)> {
    fn k(e: &TestEvent) -> CollidingKey {
        CollidingKey(e.id)
    }
    Some((k as CollidingSelector, k as CollidingSelector))
}

#[tokio::test]
async fn test_join_key_equality_decides_matches_under_hash_collisions() {
    // Ids 1..=4 on the left, 1..=4 on the right, all in one bucket and all
    // inside the window. Only key equality can stop 16 pairs becoming matches.
    let left: Vec<TestEvent> = (1..=4).map(|i| TestEvent::new(i, "l", ms(0))).collect();
    let right: Vec<TestEvent> = (1..=4).map(|i| TestEvent::new(i, "r", ms(0))).collect();

    let results: Vec<_> = from_iter(left)
        .join_with_time_window_rs2(
            from_iter(right),
            TimeJoinConfig {
                window_size: Duration::from_secs(60),
                watermark_delay: Duration::from_secs(0),
            },
            |e| e.timestamp,
            |e| e.timestamp,
            |a, b| (a, b),
            colliding_keys(),
        )
        .collect()
        .await;

    let mut pairs: Vec<(u64, u64)> = results.iter().map(|(a, b)| (a.id, b.id)).collect();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![(1, 1), (2, 2), (3, 3), (4, 4)],
        "every key shares a bucket, so only the equality check separates them"
    );
}
