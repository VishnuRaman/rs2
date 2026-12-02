use futures::StreamExt;
use rs2_stream::state::stream_ext::StateAccess;
use rs2_stream::state::StateError;
use rs2_stream::state::{CustomKeyExtractor, KeyExtractor, StateConfig, StatefulStreamExt};
use serde::{Deserialize, Serialize};
use serde_json;
use tokio;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct TestData {
    id: u64,
    value: String,
    count: u32,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct UserEvent {
    user_id: String,
    event_type: String,
    timestamp: u64,
    data: std::collections::HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct UserState {
    total_events: u64,
    last_event_type: String,
    event_counts: std::collections::HashMap<String, u64>,
    last_seen: u64,
}

#[tokio::test]
async fn test_stateful_map() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();

    let data = vec![
        TestData {
            id: 1,
            value: "hello".to_string(),
            count: 10,
        },
        TestData {
            id: 1,
            value: "world".to_string(),
            count: 20,
        },
        TestData {
            id: 2,
            value: "test".to_string(),
            count: 30,
        },
    ];

    let stream = futures::stream::iter(data);
    let result_stream =
        stream.stateful_map_rs2(config, key_extractor, |item, state_access: StateAccess| {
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
                state.total_count += item.count as u64;
                state.last_value = item.value.clone();
                let state_bytes = serde_json::to_vec(&state).unwrap();
                state_access.set(&state_bytes).await.unwrap();
                Ok(TestData {
                    id: item.id,
                    value: format!("{} (total: {})", item.value, state.total_count),
                    count: item.count,
                })
            };
            Box::pin(fut)
        });
    let results: Vec<TestData> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].value, "hello (total: 10)");
    assert_eq!(results[1].value, "world (total: 30)");
    assert_eq!(results[2].value, "test (total: 30)");
}

#[tokio::test]
async fn test_stateful_filter() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();
    let data = vec![
        TestData { id: 1, value: "hello".to_string(), count: 10 },
        TestData { id: 1, value: "world".to_string(), count: 20 },
        TestData { id: 1, value: "repeat".to_string(), count: 20 }, // not above the mark
        TestData { id: 1, value: "lower".to_string(), count: 5 },   // below the mark
        TestData { id: 2, value: "test".to_string(), count: 30 },
    ];
    // High-water-mark filter: pass only items strictly above the key's
    // previous maximum, and RECORD the new maximum. The old version of this
    // test read state but never wrote it, so the predicate was always
    // comparing against zero — a completely stateless filter passed it
    // identically, and nothing was ever filtered out.
    let stream = futures::stream::iter(data);
    let result_stream =
        stream.stateful_filter_rs2(config, key_extractor, |item, state_access: StateAccess| {
            let item = item.clone();
            let state_access = state_access.clone();
            Box::pin(async move {
                let high: u32 = state_access.get_as().await?.unwrap_or(0);
                if item.count > high {
                    state_access.set_as(&item.count).await?;
                    Ok(true)
                } else {
                    Ok(false)
                }
            })
        });
    let results: Vec<TestData> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    // Input per key 1: counts 10, 20 — both rising, both pass. A repeat of 20
    // and a lower 5 for key 1 must be dropped; key 2's 30 passes on its own
    // high-water mark.
    let counts: Vec<(u64, u32)> = results.iter().map(|d| (d.id, d.count)).collect();
    assert_eq!(
        counts,
        vec![(1, 10), (1, 20), (2, 30)],
        "rising counts pass; the state write must stick for the NEXT event"
    );
}

#[tokio::test]
async fn test_stateful_fold() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();
    let data = vec![
        TestData {
            id: 1,
            value: "hello".to_string(),
            count: 10,
        },
        TestData {
            id: 1,
            value: "world".to_string(),
            count: 20,
        },
        TestData {
            id: 2,
            value: "test".to_string(),
            count: 30,
        },
    ];
    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_fold_rs2(
        config,
        key_extractor,
        0u64,
        |acc, item| {
            let fut = async move { Ok(acc + item.count as u64) };
            Box::pin(fut)
        },
    );
    let results: Vec<u64> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0], 10);
    assert_eq!(results[1], 30);
    assert_eq!(results[2], 30);
}

#[tokio::test]
async fn test_stateful_window() {
    let config = StateConfig::new();
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();
    let data = vec![
        TestData {
            id: 1,
            value: "hello".to_string(),
            count: 10,
        },
        TestData {
            id: 1,
            value: "world".to_string(),
            count: 20,
        },
        TestData {
            id: 1,
            value: "test".to_string(),
            count: 30,
        },
    ];
    let stream = futures::stream::iter(data);
    let result_stream = stream.stateful_window_rs2(
        config,
        key_extractor,
        2,
        |window, state_access: StateAccess| {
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
                let window_sum: u64 = window.iter().map(|item| item.count as u64).sum();
                state.total_count += window_sum;
                let state_bytes = serde_json::to_vec(&state).unwrap();
                state_access.set(&state_bytes).await.unwrap();
                Ok(format!(
                    "Window sum: {}, Total: {}",
                    window_sum, state.total_count
                ))
            };
            Box::pin(fut)
        },
    );
    let results: Vec<String> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    // Three same-key items, window size 2: one full window [10, 20], and the
    // trailing 30 is DROPPED — the default is emit_partial=false, pinned here
    // explicitly rather than by accident. (`contains("Window sum: 30")` used
    // to pass against "Total: 30" as well.)
    assert_eq!(results, vec!["Window sum: 30, Total: 30".to_string()]);
}

#[tokio::test]
async fn test_stateful_window_partial_flush_is_opt_in() {
    // The _advanced variant's emit_partial flag flushes the trailing partial
    // window at end of stream instead of discarding it. Both modes pinned:
    // opt-in flush sees [10,20] then [30]; the default drops the [30].
    let key_extractor: fn(&TestData) -> String = |data| data.id.to_string();
    let data = vec![
        TestData { id: 1, value: "a".to_string(), count: 10 },
        TestData { id: 1, value: "b".to_string(), count: 20 },
        TestData { id: 1, value: "c".to_string(), count: 30 },
    ];

    let sums = |emit_partial: bool| {
        let data = data.clone();
        async move {
            futures::stream::iter(data)
                .stateful_window_rs2_advanced(
                    StateConfig::new(),
                    key_extractor,
                    2,
                    None,
                    emit_partial,
                    |window: Vec<TestData>, _state: StateAccess| {
                        Box::pin(async move {
                            Ok(window.iter().map(|d| d.count as u64).sum::<u64>())
                        })
                    },
                )
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .map(|r| r.unwrap())
                .collect::<Vec<u64>>()
        }
    };

    assert_eq!(
        sums(true).await,
        vec![30, 30],
        "emit_partial=true must flush the trailing [30] window"
    );
    assert_eq!(
        sums(false).await,
        vec![30],
        "emit_partial=false drops the trailing partial by design"
    );
}

#[tokio::test]
async fn test_stateful_join() {
    // Deterministic: the lefts are an instant stream, the rights are held
    // behind a sleep barrier until every left is buffered. The pair set is
    // then exact — the old version interleaved with yield_now and hedged
    // ("at least one of", "if we got both results, that's great").
    let config = StateConfig::new();
    let key_extractor1 = CustomKeyExtractor::new(|data: &TestData| data.id.to_string());
    let key_extractor2 = CustomKeyExtractor::new(|data: &TestData| data.id.to_string());

    let data1 = vec![
        TestData { id: 1, value: "hello".to_string(), count: 10 },
        TestData { id: 2, value: "world".to_string(), count: 20 },
    ];
    let data2 = vec![
        TestData { id: 1, value: "test".to_string(), count: 30 },
        TestData { id: 2, value: "join".to_string(), count: 40 },
    ];

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        for d in data2 {
            tx.send(d).unwrap();
        }
    });
    let stream2 = tokio_stream::wrappers::UnboundedReceiverStream::new(rx);

    let result_stream = futures::stream::iter(data1).stateful_join_rs2(
        Box::pin(stream2),
        config,
        key_extractor1,
        key_extractor2,
        std::time::Duration::from_secs(10),
        |left: TestData, right: TestData, state_access: StateAccess| {
            let fut = async move {
                // Per-key running total through the typed handle.
                let total = state_access
                    .update(0u64, |t| t + left.count as u64 + right.count as u64)
                    .await?;
                Ok(format!("{} + {} = {}", left.value, right.value, total))
            };
            Box::pin(fut)
        },
    );

    let mut results: Vec<String> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    results.sort();

    assert_eq!(
        results,
        vec!["hello + test = 40".to_string(), "world + join = 60".to_string()],
        "each key pairs exactly once, with per-key state totals"
    );
}

#[tokio::test]
async fn test_stateful_map_user_events() {
    let events = futures::stream::iter(vec![
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "login".to_string(),
            timestamp: 1000,
            data: std::collections::HashMap::new(),
        },
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "purchase".to_string(),
            timestamp: 2000,
            data: std::collections::HashMap::new(),
        },
    ]);

    let config = StateConfig::default();
    let key_extractor = CustomKeyExtractor::new(|event: &UserEvent| event.user_id.clone());

    let results: Vec<Result<UserState, StateError>> = events
        .stateful_map_rs2(config, key_extractor, |event, state_access: StateAccess| {
            let event = event.clone();
            let state_access = state_access.clone();
            Box::pin(async move {
                let state_bytes = state_access.get().await.unwrap_or(Vec::new());
                let mut state: UserState = if state_bytes.is_empty() {
                    UserState {
                        total_events: 0,
                        last_event_type: String::new(),
                        event_counts: std::collections::HashMap::new(),
                        last_seen: 0,
                    }
                } else {
                    serde_json::from_slice(&state_bytes).unwrap()
                };

                state.total_events += 1;
                state.last_event_type = event.event_type.clone();
                state.last_seen = event.timestamp;
                *state
                    .event_counts
                    .entry(event.event_type.clone())
                    .or_insert(0) += 1;

                let state_bytes = serde_json::to_vec(&state).unwrap();
                state_access.set(&state_bytes).await.unwrap();

                Ok(state)
            })
        })
        .collect::<Vec<_>>()
        .await;

    assert_eq!(results.len(), 2);
    assert_eq!(results[0].as_ref().unwrap().total_events, 1);
    assert_eq!(results[1].as_ref().unwrap().total_events, 2);
}

#[tokio::test]
async fn test_stateful_filter_user_events() {
    let events = futures::stream::iter(vec![
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "login".to_string(),
            timestamp: 1000,
            data: std::collections::HashMap::new(),
        },
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "purchase".to_string(),
            timestamp: 2000,
            data: std::collections::HashMap::new(),
        },
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "over_budget".to_string(),
            timestamp: 3000,
            data: std::collections::HashMap::new(),
        },
    ]);

    let config = StateConfig::default();
    let key_extractor = CustomKeyExtractor::new(|event: &UserEvent| event.user_id.clone());

    let results: Vec<Result<UserEvent, StateError>> = events
        .stateful_filter_rs2(config, key_extractor, |event, state_access: StateAccess| {
            let event = event.clone();
            let state_access = state_access.clone();
            Box::pin(async move {
                let state_bytes = state_access.get().await.unwrap_or(Vec::new());
                let state: UserState = if state_bytes.is_empty() {
                    UserState {
                        total_events: 0,
                        last_event_type: String::new(),
                        event_counts: std::collections::HashMap::new(),
                        last_seen: 0,
                    }
                } else {
                    serde_json::from_slice(&state_bytes).unwrap()
                };

                let mut new_state = state;
                new_state.total_events += 1;
                new_state.last_event_type = event.event_type.clone();
                new_state.last_seen = event.timestamp;
                *new_state
                    .event_counts
                    .entry(event.event_type.clone())
                    .or_insert(0) += 1;

                let state_bytes = serde_json::to_vec(&new_state).unwrap();
                state_access.set(&state_bytes).await.unwrap();

                Ok(new_state.total_events <= 2)
            })
        })
        .collect::<Vec<_>>()
        .await;

    // The cap must BITE: with three events and a limit of 2, the third is
    // dropped. (The old input had exactly two events, so the filter never
    // filtered anything and an always-true predicate passed identically.)
    assert!(results.iter().all(|r| r.is_ok()));
    let events: Vec<UserEvent> = results.into_iter().map(|r| r.unwrap()).collect();
    let types: Vec<&str> = events.iter().map(|e| e.event_type.as_str()).collect();
    assert_eq!(
        types,
        vec!["login", "purchase"],
        "the third event exceeds the per-key budget of 2 and must be dropped"
    );
}

#[tokio::test]
async fn test_stateful_fold_user_events() {
    let events = futures::stream::iter(vec![
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "login".to_string(),
            timestamp: 1000,
            data: std::collections::HashMap::new(),
        },
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "purchase".to_string(),
            timestamp: 2000,
            data: std::collections::HashMap::new(),
        },
    ]);

    let config = StateConfig::default();
    let key_extractor = CustomKeyExtractor::new(|event: &UserEvent| event.user_id.clone());

    let results: Vec<Result<u64, StateError>> = events
        .stateful_fold_rs2(
            config,
            key_extractor,
            0u64,
            |acc, _event| Box::pin(async move { Ok(acc + 1) }),
        )
        .collect::<Vec<_>>()
        .await;

    assert_eq!(results.len(), 2);
    assert_eq!(*results[0].as_ref().unwrap(), 1);
    assert_eq!(*results[1].as_ref().unwrap(), 2);
}

#[tokio::test]
async fn test_stateful_window_user_events() {
    let events = futures::stream::iter(vec![
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "login".to_string(),
            timestamp: 1000,
            data: std::collections::HashMap::new(),
        },
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "purchase".to_string(),
            timestamp: 2000,
            data: std::collections::HashMap::new(),
        },
    ]);

    let config = StateConfig::default();
    let key_extractor = CustomKeyExtractor::new(|event: &UserEvent| event.user_id.clone());

    let results: Vec<Result<usize, StateError>> = events
        .stateful_window_rs2(
            config,
            key_extractor,
            2,
            |window, state_access: StateAccess| {
                Box::pin(async move {
                    let state_bytes = state_access.get().await.unwrap_or(Vec::new());
                    let mut state: UserState = if state_bytes.is_empty() {
                        UserState {
                            total_events: 0,
                            last_event_type: String::new(),
                            event_counts: std::collections::HashMap::new(),
                            last_seen: 0,
                        }
                    } else {
                        serde_json::from_slice(&state_bytes).unwrap()
                    };

                    state.total_events += window.len() as u64;
                    if let Some(last_event) = window.last() {
                        state.last_event_type = last_event.event_type.clone();
                        state.last_seen = last_event.timestamp;
                    }

                    let state_bytes = serde_json::to_vec(&state).unwrap();
                    state_access.set(&state_bytes).await.unwrap();

                    Ok(window.len())
                })
            },
        )
        .collect::<Vec<_>>()
        .await;

    assert_eq!(results.len(), 1);
    assert_eq!(*results[0].as_ref().unwrap(), 2);
}

#[tokio::test]
async fn test_stateful_join_user_events() {
    // Keys: 1 on both sides, 2 left-only, 3 right-only — exactly one pair is
    // possible under ANY interleaving, so plain instant streams suffice. (The
    // old version hand-rolled channels and yield_now for a result that was
    // already deterministic.)
    let stream1 = futures::stream::iter(vec![
        TestData { id: 1, value: "test1".to_string(), count: 10 },
        TestData { id: 2, value: "test2".to_string(), count: 20 },
    ]);
    let stream2 = futures::stream::iter(vec![
        TestData { id: 1, value: "join1".to_string(), count: 30 },
        TestData { id: 3, value: "join3".to_string(), count: 40 },
    ]);

    let config = StateConfig::default();
    let key_extractor1 = CustomKeyExtractor::new(|data: &TestData| data.id.to_string());
    let key_extractor2 = CustomKeyExtractor::new(|data: &TestData| data.id.to_string());

    let mut result_stream = stream1.stateful_join_rs2(
        Box::pin(stream2),
        config,
        key_extractor1,
        key_extractor2,
        std::time::Duration::from_secs(10),
        |data1: TestData, data2: TestData, state_access: StateAccess| {
            let fut = async move {
                let state_bytes = state_access.get().await.unwrap_or(Vec::new());
                let mut state: UserState = if state_bytes.is_empty() {
                    UserState {
                        total_events: 0,
                        last_event_type: String::new(),
                        event_counts: std::collections::HashMap::new(),
                        last_seen: 0,
                    }
                } else {
                    serde_json::from_slice(&state_bytes).unwrap()
                };

                state.total_events += 1;
                state.last_event_type = format!("{}:{}", data1.value, data2.value);
                state.last_seen = 0;

                let state_bytes = serde_json::to_vec(&state).unwrap();
                state_access.set(&state_bytes).await.unwrap();

                Ok(format!("{}:{}", data1.value, data2.value))
            };
            Box::pin(fut)
        },
    );

    let mut results = Vec::new();
    while let Some(result) = result_stream.next().await {
        results.push(result);
    }

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].as_ref().unwrap(), "test1:join1");
}
