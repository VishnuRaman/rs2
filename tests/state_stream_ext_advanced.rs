use futures::StreamExt;
use rs2_stream::state::stream_ext::StateAccess;
use rs2_stream::state::{StateError, CustomKeyExtractor, KeyExtractor, StateConfig, StatefulStreamExt};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};
use tokio;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TestData {
    id: u32,
    value: String,
    count: u64,
    is_new_session: Option<bool>, // Optional to allow for events without session info
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct TestState {
    total_count: u64,
    last_value: String,
}

impl KeyExtractor<TestData> for fn(&TestData) -> String {
    fn extract_key(&self, item: &TestData) -> Result<String, StateError> {
        Ok(self(item))
    }
}

/// Feed items through a channel with per-item arrival times — unlike a custom
/// poll_next that returns Pending after cloning (which the old DelayedStream
/// here did, silently dropping an item per sleep).
fn timed_stream(
    items: Vec<(u64, TestData)>,
) -> tokio_stream::wrappers::UnboundedReceiverStream<TestData> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let start = tokio::time::Instant::now();
        for (at_ms, item) in items {
            tokio::time::sleep_until(start + Duration::from_millis(at_ms)).await;
            if tx.send(item).is_err() {
                break;
            }
        }
    });
    tokio_stream::wrappers::UnboundedReceiverStream::new(rx)
}

fn td(id: u32, value: &str, count: u64) -> TestData {
    TestData { id, value: value.to_string(), count, is_new_session: None }
}

#[tokio::test]
async fn test_stateful_reduce() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        TestData {
            id: 1,
            value: "a".to_string(),
            count: 10,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "b".to_string(),
            count: 20,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "c".to_string(),
            count: 30,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "d".to_string(),
            count: 5,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "e".to_string(),
            count: 15,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_reduce_rs2(
        config,
        key_extractor,
        0u64, // initial value
        |acc, item| Box::pin(async move { Ok(acc + item.count) }),
    );

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(results.len(), 5);
    assert_eq!(results[0], 10); // First item for id=1
    assert_eq!(results[1], 30); // 10 + 20 for id=1
    assert_eq!(results[2], 60); // 10 + 20 + 30 for id=1
    assert_eq!(results[3], 5); // First item for id=2
    assert_eq!(results[4], 20); // 5 + 15 for id=2
}

#[tokio::test]
async fn test_stateful_group_by() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| (data.id % 2).to_string(); // Group by even/odd

    let data = vec![
        TestData {
            id: 1,
            value: "odd1".to_string(),
            count: 10,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "even1".to_string(),
            count: 20,
            is_new_session: None,
        },
        TestData {
            id: 3,
            value: "odd2".to_string(),
            count: 30,
            is_new_session: None,
        },
        TestData {
            id: 4,
            value: "even2".to_string(),
            count: 40,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_group_by_rs2(
        config,
        key_extractor,
        |group_key, group_items, state_access| {
            let fut = async move {
                let state_bytes = state_access.get().await.unwrap_or(Vec::new());
                let mut state: TestState = if state_bytes.is_empty() {
                    TestState {
                        total_count: 0,
                        last_value: String::new(),
                    }
                } else {
                    serde_json::from_slice(&state_bytes).unwrap()
                };

                // Calculate group statistics
                let total_count: u64 = group_items.iter().map(|item| item.count as u64).sum();
                let avg_count = total_count / group_items.len() as u64;

                state.total_count += total_count;
                state.last_value = format!("group_{}", group_key);

                let state_bytes = serde_json::to_vec(&state).unwrap();
                state_access.set(&state_bytes).await.unwrap();

                Ok(format!(
                    "Group {}: {} items, avg count: {}",
                    group_key,
                    group_items.len(),
                    avg_count
                ))
            };
            Box::pin(fut)
        },
    );

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(results.len(), 2); // Two groups: "0" (even) and "1" (odd)
    assert!(results.iter().any(|r| r.contains("Group 0: 2 items"))); // Even group
    assert!(results.iter().any(|r| r.contains("Group 1: 2 items"))); // Odd group
}

#[tokio::test]
async fn test_stateful_group_by_advanced() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        TestData {
            id: 1,
            value: "item1".to_string(),
            count: 10,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "item2".to_string(),
            count: 20,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "item3".to_string(),
            count: 30,
            is_new_session: None,
        }, // Should trigger size-based emission
        TestData {
            id: 2,
            value: "item4".to_string(),
            count: 40,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "item5".to_string(),
            count: 50,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_group_by_advanced_rs2(
        config,
        key_extractor,
        Some(3), // max_group_size: emit when group reaches 3 items
        None,    // group_timeout: no timeout
        false,   // emit_on_key_change: don't emit on key change
        |group_key, group_items, state_access| {
            let fut = async move {
                let state_bytes = state_access.get().await.unwrap_or(Vec::new());
                let mut state: TestState = if state_bytes.is_empty() {
                    TestState {
                        total_count: 0,
                        last_value: String::new(),
                    }
                } else {
                    serde_json::from_slice(&state_bytes).unwrap()
                };

                let total_count: u64 = group_items.iter().map(|item| item.count as u64).sum();
                state.total_count += total_count;
                state.last_value = group_items.last().unwrap().value.clone();

                let state_bytes = serde_json::to_vec(&state).unwrap();
                state_access.set(&state_bytes).await.unwrap();

                Ok(format!(
                    "Group {}: {} items, total: {}",
                    group_key,
                    group_items.len(),
                    state.total_count
                ))
            };
            Box::pin(fut)
        },
    );

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    // Should have 2 results: one for group "1" (size-based emission) and one for group "2" (end-of-stream)
    assert_eq!(results.len(), 2);

    // Group "1" should have 3 items (size-based emission)
    let group1_result = results.iter().find(|r| r.contains("Group 1:")).unwrap();
    assert!(group1_result.contains("Group 1: 3 items"));

    // Group "2" should have 2 items (end-of-stream emission)
    let group2_result = results.iter().find(|r| r.contains("Group 2:")).unwrap();
    assert!(group2_result.contains("Group 2: 2 items"));
}

#[tokio::test]
async fn test_stateful_deduplicate() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.value.clone();

    let data = vec![
        TestData {
            id: 1,
            value: "duplicate".to_string(),
            count: 10,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "unique".to_string(),
            count: 20,
            is_new_session: None,
        },
        TestData {
            id: 3,
            value: "duplicate".to_string(),
            count: 30,
            is_new_session: None,
        }, // Should be filtered out
        TestData {
            id: 4,
            value: "another".to_string(),
            count: 40,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_deduplicate_rs2(
        config,
        key_extractor,
        Duration::from_millis(100), // TTL is less than sleep, so deduplication should occur for the second item only
        |item| item,                // Identity function for deduplication
    );

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(results.len(), 3);
    assert_eq!(results[0].id, 1);
    assert_eq!(results[1].id, 2);
    assert_eq!(results[2].id, 4);
}

#[tokio::test]
async fn test_stateful_throttle() {
    // Fixed-window shedding: with limit 1 per 300ms, the first item per key is
    // admitted, later ones inside the window are dropped, and an item arriving
    // after the window rolls over is admitted again. The old version drove
    // this through a custom poll_next that cloned an item, returned Pending,
    // and re-polled at the NEXT index — silently dropping an item per sleep —
    // so its assertions passed against an input that never matched its
    // comments. Window rollover was untested entirely.
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let stream = timed_stream(vec![
        (0, td(1, "first", 10)),
        (0, td(2, "other", 40)),
        (50, td(1, "second", 20)),  // inside key 1's 300ms window: dropped
        (450, td(1, "third", 30)),  // window rolled over: admitted
    ]);

    let results: Vec<TestData> = stream
        .stateful_throttle_drop_rs2(
            config,
            key_extractor,
            1,
            Duration::from_millis(300),
            |item| item,
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    let values: Vec<&str> = results.iter().map(|d| d.value.as_str()).collect();
    assert_eq!(
        values,
        vec!["first", "other", "third"],
        "per-key: admit, drop within window, admit after rollover"
    );
}

#[tokio::test]
async fn test_stateful_session() {
    // The session contract: the FIRST event for a key opens a session (true),
    // events within the timeout continue it (false). The old assertions were
    // `is_new_session.is_some()` — "session logic may vary" — which pinned
    // nothing, on the very combinator whose first-event bug was a tier-1 fix.
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        td(1, "session_start", 10),
        td(1, "session_continue", 20),
        td(2, "new_session", 30),
        td(1, "still_continue", 40),
    ];

    let results: Vec<TestData> = futures::stream::iter(data)
        .stateful_session_rs2(
            config,
            key_extractor,
            Duration::from_secs(10),
            |mut item, is_new_session| {
                item.is_new_session = Some(is_new_session);
                item
            },
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    let flags: Vec<(u32, bool)> = results
        .iter()
        .map(|d| (d.id, d.is_new_session.unwrap()))
        .collect();
    assert_eq!(
        flags,
        vec![(1, true), (1, false), (2, true), (1, false)],
        "first event per key opens the session; the rest continue it"
    );
}

#[tokio::test]
async fn test_stateful_pattern() {
    // Pattern semantics: items buffer per key; when the buffer reaches
    // `pattern_size` exactly that many are drained and handed to `f` in
    // arrival order, and other keys' items never leak into the window. The
    // old version asserted `!results.is_empty()` plus a contains-soup that
    // any output satisfied.
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        td(1, "login", 1),
        td(2, "noise", 99), // different key: must not join key 1's window
        td(1, "browse", 2),
        td(1, "purchase", 3), // completes key 1's window of 3
        td(1, "logout", 4),   // starts the next window; never completed
    ];

    let results: Vec<String> = futures::stream::iter(data)
        .stateful_pattern_rs2(
            config,
            key_extractor,
            3,
            |items: Vec<TestData>, _state: StateAccess| {
                Box::pin(async move {
                    let seq: Vec<&str> = items.iter().map(|i| i.value.as_str()).collect();
                    Ok(Some(seq.join(">")))
                })
            },
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(
        results,
        vec!["login>browse>purchase"],
        "exactly one full window for key 1, in arrival order, no cross-key leaks"
    );
}

#[tokio::test]
async fn test_stateful_throttle_shed_everything_but_the_first() {
    // An instant burst: every item lands in each key's first window, so with
    // limit 1 exactly the first item per key survives. (The old version's
    // "DelayedStream" had no delays despite its name, then ran interval
    // checks over at-most-one timestamp per key — vacuously true.)
    let config = StateConfig::new();
    let key_extractor = CustomKeyExtractor::new(|item: &TestData| item.id.to_string());

    let data = vec![
        td(1, "a", 1),
        td(1, "b", 2),
        td(1, "c", 3),
        td(2, "x", 4),
        td(2, "y", 5),
    ];

    let results: Vec<TestData> = futures::stream::iter(data)
        .stateful_throttle_drop_rs2(
            config,
            key_extractor,
            1,
            Duration::from_millis(100),
            |item| item,
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    let values: Vec<&str> = results.iter().map(|d| d.value.as_str()).collect();
    assert_eq!(values, vec!["a", "x"], "exactly the first item per key");
}

#[tokio::test]
async fn test_stateful_operations_with_empty_state() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        TestData {
            id: 1,
            value: "first".to_string(),
            count: 10,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "second".to_string(),
            count: 20,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_map_rs2(config, key_extractor, |item, state_access| {
        let fut = async move {
            let state_bytes = state_access.get().await.unwrap_or(Vec::new());

            // Test with empty state
            if state_bytes.is_empty() {
                Ok(format!("{} (no previous state)", item.value))
            } else {
                let state: TestState = serde_json::from_slice(&state_bytes).unwrap();
                Ok(format!("{} (previous: {})", item.value, state.last_value))
            }
        };
        Box::pin(fut)
    });

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(results.len(), 2);
    assert!(results[0].contains("first (no previous state)"));
    assert!(results[1].contains("second (no previous state)"));
}

#[tokio::test]
async fn test_stateful_operations_with_concurrent_keys() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        TestData {
            id: 1,
            value: "key1_a".to_string(),
            count: 10,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "key2_a".to_string(),
            count: 20,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "key1_b".to_string(),
            count: 30,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "key2_b".to_string(),
            count: 40,
            is_new_session: None,
        },
        TestData {
            id: 3,
            value: "key3_a".to_string(),
            count: 50,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_reduce_rs2(
        config,
        key_extractor,
        0u64, // init value
        |acc, item| Box::pin(async move { Ok(acc + item.count) }),
    );

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    // The stateful_reduce_rs2 yields accumulated values for each item processed
    // With 5 input items, we expect 5 results showing the accumulation
    // Exact per-key accumulation — nothing about these values "depends":
    // key1: 10, then 10+30=40; key2: 20, then 20+40=60; key3: 50.
    assert_eq!(results, vec![10, 20, 40, 60, 50]);
}

#[tokio::test]
async fn test_stateful_window_with_overlapping_windows() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        TestData {
            id: 1,
            value: "a".to_string(),
            count: 1,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "b".to_string(),
            count: 2,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "c".to_string(),
            count: 3,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "d".to_string(),
            count: 4,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "e".to_string(),
            count: 5,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_window_rs2(
        config,
        key_extractor,
        3, // window size
        |window, state_access| {
            let fut = async move {
                let state_bytes = state_access.get().await.unwrap_or(Vec::new());
                let mut state: TestState = if state_bytes.is_empty() {
                    TestState {
                        total_count: 0,
                        last_value: String::new(),
                    }
                } else {
                    serde_json::from_slice(&state_bytes).unwrap()
                };

                let window_sum: u64 = window.iter().map(|item| item.count).sum();
                state.total_count += window_sum;

                let state_bytes = serde_json::to_vec(&state).unwrap();
                state_access.set(&state_bytes).await.unwrap();

                Ok(format!(
                    "window_sum: {}, total: {}",
                    window_sum, state.total_count
                ))
            };
            Box::pin(fut)
        },
    );

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    // Deterministic: tumbling window of 3 over 5 same-key items emits exactly
    // one full window [a,b,c]; the trailing [d,e] partial is dropped by
    // default. (The old assertion allowed "6 or 15" — hedging over behaviour
    // that does not vary.)
    assert_eq!(results, vec!["window_sum: 6, total: 6".to_string()]);
}

#[tokio::test]
async fn test_stateful_session_with_timeout() {
    // The timeout half of the session contract: a gap LONGER than the timeout
    // opens a new session; a gap within it does not. The old version streamed
    // two instant events and asserted `is_some()` — the timeout never elapsed
    // and nothing about it was checked.
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let stream = timed_stream(vec![
        (0, td(1, "opens", 10)),
        (50, td(1, "continues", 20)),   // 50ms gap < 200ms timeout
        (450, td(1, "reopens", 30)),    // 400ms gap > 200ms timeout
    ]);

    let results: Vec<TestData> = stream
        .stateful_session_rs2(
            config,
            key_extractor,
            Duration::from_millis(200),
            |mut item, is_new_session| {
                item.is_new_session = Some(is_new_session);
                item
            },
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    let flags: Vec<bool> = results.iter().map(|d| d.is_new_session.unwrap()).collect();
    assert_eq!(
        flags,
        vec![true, false, true],
        "a gap past the timeout must open a new session"
    );
}

#[tokio::test]
async fn test_stateful_pattern_none_means_no_emission() {
    // `f` returning Ok(None) means "no pattern here": the window is consumed
    // but nothing is emitted. This was the one pattern path with no coverage —
    // and the old test occupying this slot was a 120-line duplicate of the
    // basic one, hedged down to `!results.is_empty()`.
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    // Two full windows of 2 for key 1: [login,browse] has no purchase -> None;
    // [purchase,logout] has one -> Some. Exactly one emission.
    let data = vec![
        td(1, "login", 1),
        td(1, "browse", 2),
        td(1, "purchase", 3),
        td(1, "logout", 4),
    ];

    let results: Vec<String> = futures::stream::iter(data)
        .stateful_pattern_rs2(
            config,
            key_extractor,
            2,
            |items: Vec<TestData>, _state: StateAccess| {
                Box::pin(async move {
                    if items.iter().any(|i| i.value == "purchase") {
                        let seq: Vec<&str> = items.iter().map(|i| i.value.as_str()).collect();
                        Ok(Some(format!("MATCH:{}", seq.join(">"))))
                    } else {
                        Ok(None)
                    }
                })
            },
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(
        results,
        vec!["MATCH:purchase>logout"],
        "the non-matching window must be consumed silently, not emitted"
    );
}

#[tokio::test]
async fn test_stateful_join_with_multiple_matches() {
    // Two lefts and three rights on one key: every right pairs with every
    // buffered left, so with the lefts fully buffered first the output is
    // exactly six pairs in a deterministic order. The old version interleaved
    // with yield_now and hedged ("at least 2", "at least one of").
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let lefts = vec![td(1, "left1", 10), td(1, "left2", 20)];
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        for r in [td(1, "right1", 100), td(1, "right2", 200), td(1, "right3", 300)] {
            tx.send(r).unwrap();
        }
    });
    let rights = tokio_stream::wrappers::UnboundedReceiverStream::new(rx);

    let results: Vec<String> = futures::stream::iter(lefts)
        .stateful_join_rs2(
            Box::pin(rights),
            config,
            key_extractor,
            key_extractor,
            Duration::from_secs(10),
            |left: TestData, right: TestData, _state: StateAccess| {
                Box::pin(async move { Ok(format!("{}+{}", left.value, right.value)) })
            },
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(
        results,
        vec![
            "left1+right1", "left2+right1",
            "left1+right2", "left2+right2",
            "left1+right3", "left2+right3",
        ],
        "each arriving right joins every buffered left, in buffer order"
    );
}

#[tokio::test]
async fn test_stateful_throttle_with_multiple_keys() {
    // Instant burst across two interleaved keys: each key's budget is
    // independent, so exactly the first item per key survives. (The old
    // version ran interval checks over at-most-one timestamp per key —
    // vacuously true — and asserted only "results <= input".)
    let config = StateConfig::new();
    let key_extractor = CustomKeyExtractor::new(|item: &TestData| item.id.to_string());

    let data = vec![
        td(1, "key1_a", 1),
        td(2, "key2_a", 2),
        td(1, "key1_b", 3),
        td(2, "key2_b", 4),
        td(1, "key1_c", 5),
        td(2, "key2_c", 6),
    ];

    let results: Vec<TestData> = futures::stream::iter(data)
        .stateful_throttle_drop_rs2(
            config,
            key_extractor,
            1,
            Duration::from_millis(150),
            |item| item,
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    let values: Vec<&str> = results.iter().map(|d| d.value.as_str()).collect();
    assert_eq!(
        values,
        vec!["key1_a", "key2_a"],
        "per-key budgets are independent; the first item of each key survives"
    );
}

#[tokio::test]
async fn test_stateful_deduplicate_ttl_readmission() {
    // Dedup admits a key again once its TTL has lapsed. The old version slept
    // while BUILDING the input Vec (before anything streamed), so all items
    // arrived instantly, its comments described a scenario that never ran,
    // and the "custom comparison" in its name was an identity function.
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let stream = timed_stream(vec![
        (0, td(1, "admitted", 10)),
        (0, td(2, "unique", 40)),
        (50, td(1, "suppressed", 20)),   // within key 1's 200ms TTL
        (450, td(1, "readmitted", 30)),  // TTL lapsed
    ]);

    let results: Vec<TestData> = stream
        .stateful_deduplicate_rs2(config, key_extractor, Duration::from_millis(200), |item| item)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    let values: Vec<&str> = results.iter().map(|d| d.value.as_str()).collect();
    assert_eq!(
        values,
        vec!["admitted", "unique", "readmitted"],
        "duplicate within TTL suppressed; after TTL the key is admitted again"
    );
}

#[tokio::test]
async fn test_stateful_group_by_with_aggregation() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        TestData {
            id: 1,
            value: "group1_a".to_string(),
            count: 10,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "group2_a".to_string(),
            count: 20,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "group1_b".to_string(),
            count: 30,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "group2_b".to_string(),
            count: 40,
            is_new_session: None,
        },
        TestData {
            id: 3,
            value: "group3_a".to_string(),
            count: 50,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_group_by_rs2(
        config,
        key_extractor,
        |group_key, group_items, state_access| {
            let fut = async move {
                let state_bytes = state_access.get().await.unwrap_or(Vec::new());
                let mut state: TestState = if state_bytes.is_empty() {
                    TestState {
                        total_count: 0,
                        last_value: String::new(),
                    }
                } else {
                    serde_json::from_slice(&state_bytes).unwrap()
                };
                let group_sum: u64 = group_items.iter().map(|item| item.count).sum();
                state.total_count += group_sum;
                state.last_value = group_items.last().unwrap().value.clone();
                let state_bytes = serde_json::to_vec(&state).unwrap();
                state_access.set(&state_bytes).await.unwrap();
                Ok(format!(
                    "group_{}: {} items, total: {}",
                    group_key,
                    group_items.len(),
                    state.total_count
                ))
            };
            Box::pin(fut)
        },
    );

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(results.len(), 3); // 3 groups
    let mut found_1 = false;
    let mut found_2 = false;
    let mut found_3 = false;
    for r in &results {
        if r.contains("group_1: 2 items, total: 40") {
            found_1 = true;
        }
        if r.contains("group_2: 2 items, total: 60") {
            found_2 = true;
        }
        if r.contains("group_3: 1 items, total: 50") {
            found_3 = true;
        }
    }
    assert!(found_1 && found_2 && found_3);
}

#[tokio::test]
async fn test_stateful_window_sliding_overlap() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        TestData {
            id: 1,
            value: "a".to_string(),
            count: 1,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "b".to_string(),
            count: 2,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "c".to_string(),
            count: 3,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "d".to_string(),
            count: 4,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "e".to_string(),
            count: 5,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_window_rs2_advanced(
        config,
        key_extractor,
        3,       // window size
        Some(2), // slide size (creates overlapping windows)
        false,   // don't emit partial
        |window, _state_access| {
            let fut = async move {
                let sum: u64 = window.iter().map(|item| item.count).sum();
                Ok(format!("Sliding window sum: {}", sum))
            };
            Box::pin(fut)
        },
    );

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    // With window_size=3 and slide_size=2 the windows overlap by one item:
    // Window 1: [a, b, c] -> 6
    // Window 2: [c, d, e] -> 12   (c is shared -- that is the overlap)
    // Four items could not show this: sliding and tumbling both emit only
    // [a, b, c], so the test passed with `slide_size` ignored entirely.
    assert_eq!(
        results,
        vec!["Sliding window sum: 6", "Sliding window sum: 12"],
        "the second window must reuse the tail of the first"
    );
}

#[tokio::test]
async fn test_stateful_window_partial_window() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();
    let data = vec![TestData {
        id: 1,
        value: "x".to_string(),
        count: 5,
        is_new_session: None,
    }];
    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_window_rs2_advanced(
        config,
        key_extractor,
        3,       // window size
        Some(1), // slide size
        true,    // emit partial
        |window, _state_access| {
            let fut = async move { Ok(format!("Partial window: {} items", window.len())) };
            Box::pin(fut)
        },
    );
    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(results.len(), 1);
    assert!(results[0].contains("Partial window: 1 items"));
}

#[tokio::test]
async fn test_stateful_window_multi_key() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        TestData {
            id: 1,
            value: "key1_a".to_string(),
            count: 1,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "key2_a".to_string(),
            count: 2,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "key1_b".to_string(),
            count: 3,
            is_new_session: None,
        },
        TestData {
            id: 2,
            value: "key2_b".to_string(),
            count: 4,
            is_new_session: None,
        },
        TestData {
            id: 1,
            value: "key1_c".to_string(),
            count: 5,
            is_new_session: None,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_window_rs2_advanced(
        config,
        key_extractor,
        2,     // window size
        None,  // tumbling window
        false, // don't emit partial
        |window, _state_access| {
            let fut = async move {
                let key = window[0].id;
                let sum: u64 = window.iter().map(|item| item.count).sum();
                Ok(format!(
                    "Key {} window: {} items, sum: {}",
                    key,
                    window.len(),
                    sum
                ))
            };
            Box::pin(fut)
        },
    );

    let results: Vec<_> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    // Should have windows for both keys
    // Key 1: [key1_a, key1_b] -> sum = 4, [key1_c] -> partial, not emitted
    // Key 2: [key2_a, key2_b] -> sum = 6
    assert_eq!(results.len(), 2, "Should have exactly 2 full windows");

    let mut found_key1 = false;
    let mut found_key2 = false;

    for result in &results {
        if result.contains("Key 1 window: 2 items, sum: 4") {
            found_key1 = true;
        }
        if result.contains("Key 2 window: 2 items, sum: 6") {
            found_key2 = true;
        }
    }

    assert!(found_key1, "Should have window for key 1");
    assert!(found_key2, "Should have window for key 2");
}
