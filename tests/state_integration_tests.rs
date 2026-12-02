use futures::StreamExt;
use rs2_stream::state::config::StateConfigs;
use rs2_stream::state::stream_ext::StateAccess;
use rs2_stream::state::{CustomKeyExtractor, StatefulStreamExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct UserEvent {
    user_id: String,
    event_type: String,
    timestamp: u64,
    data: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct UserState {
    total_events: u64,
    last_event_type: String,
    event_counts: HashMap<String, u64>,
    last_seen: u64,
}

impl Default for UserState {
    fn default() -> Self {
        UserState {
            total_events: 0,
            last_event_type: String::new(),
            event_counts: HashMap::new(),
            last_seen: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct OrderEvent {
    order_id: String,
    customer_id: String,
    amount: f64,
    status: String,
    timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct CustomerState {
    total_orders: u64,
    total_spent: f64,
    last_order_id: String,
    order_history: Vec<String>,
    last_seen: u64,
}

impl Default for CustomerState {
    fn default() -> Self {
        CustomerState {
            total_orders: 0,
            total_spent: 0.0,
            last_order_id: String::new(),
            order_history: Vec::new(),
            last_seen: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct FraudEvent {
    transaction_id: String,
    user_id: String,
    amount: f64,
    location: String,
    timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct FraudState {
    suspicious_transactions: u64,
    total_amount: f64,
    locations: Vec<String>,
    risk_score: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct SessionEvent {
    session_id: String,
    user_id: String,
    action: String,
    timestamp: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct SessionState {
    total_actions: u64,
    last_action: String,
    session_duration: u64,
    is_active: bool,
}

#[tokio::test]
async fn test_user_activity_tracking() {
    let config = StateConfigs::high_performance();
    let key_extractor = CustomKeyExtractor::new(|event: &UserEvent| event.user_id.clone());

    let events = vec![
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "login".to_string(),
            timestamp: 1000,
            data: HashMap::new(),
        },
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "purchase".to_string(),
            timestamp: 2000,
            data: {
                let mut map = HashMap::new();
                map.insert("amount".to_string(), "100.0".to_string());
                map
            },
        },
        UserEvent {
            user_id: "user2".to_string(),
            event_type: "login".to_string(),
            timestamp: 3000,
            data: HashMap::new(),
        },
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "logout".to_string(),
            timestamp: 4000,
            data: HashMap::new(),
        },
    ];

    let stream = futures::stream::iter(events);
    let result_stream =
        stream.stateful_map_rs2(config, key_extractor, |event, state_access: StateAccess| {
            Box::pin(async move {
                let state: UserState = if let Some(bytes) = state_access.get().await {
                    serde_json::from_slice(&bytes).unwrap()
                } else {
                    UserState::default()
                };

                let mut new_state = state;
                // Update state
                new_state.total_events += 1;
                new_state.last_event_type = event.event_type.clone();
                new_state.last_seen = event.timestamp;

                *new_state
                    .event_counts
                    .entry(event.event_type.clone())
                    .or_insert(0) += 1;

                // Persist state
                let bytes = serde_json::to_vec(&new_state).unwrap();
                state_access.set(&bytes).await.unwrap();

                // Return enriched event
                Ok(format!(
                    "User {}: {} (total events: {}, event count: {})",
                    event.user_id,
                    event.event_type,
                    new_state.total_events,
                    new_state.event_counts[&event.event_type]
                ))
            })
        });

    let results: Vec<String> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(results.len(), 4);
    assert!(results[0].contains("User user1: login (total events: 1, event count: 1)"));
    assert!(results[1].contains("User user1: purchase (total events: 2, event count: 1)"));
    assert!(results[2].contains("User user2: login (total events: 1, event count: 1)"));
    assert!(results[3].contains("User user1: logout (total events: 3, event count: 1)"));
}

#[tokio::test]
async fn test_customer_order_analytics() {
    let config = StateConfigs::high_performance();
    let key_extractor = CustomKeyExtractor::new(|order: &OrderEvent| order.customer_id.clone());

    let orders = vec![
        OrderEvent {
            order_id: "order1".to_string(),
            customer_id: "customer1".to_string(),
            amount: 100.0,
            status: "completed".to_string(),
            timestamp: 1000,
        },
        OrderEvent {
            order_id: "order2".to_string(),
            customer_id: "customer1".to_string(),
            amount: 250.0,
            status: "completed".to_string(),
            timestamp: 2000,
        },
        OrderEvent {
            order_id: "order3".to_string(),
            customer_id: "customer2".to_string(),
            amount: 75.0,
            status: "pending".to_string(),
            timestamp: 3000,
        },
    ];

    let stream = futures::stream::iter(orders);
    let result_stream = stream.stateful_fold_rs2(
        config,
        key_extractor,
        0.0f64,
        |acc, order| Box::pin(async move { Ok(acc + order.amount) }),
    );

    let results: Vec<f64> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(results.len(), 3);
    assert_eq!(results[0], 100.0); // First order for customer1
    assert_eq!(results[1], 350.0); // Second order for customer1 (100 + 250)
    assert_eq!(results[2], 75.0); // First order for customer2
}

#[tokio::test]
async fn test_real_time_fraud_detection() {
    let config = StateConfigs::high_performance();
    let key_extractor = CustomKeyExtractor::new(|order: &OrderEvent| order.customer_id.clone());

    let orders = vec![
        OrderEvent {
            order_id: "order1".to_string(),
            customer_id: "customer1".to_string(),
            amount: 100.0,
            status: "completed".to_string(),
            timestamp: 1000,
        },
        OrderEvent {
            order_id: "order2".to_string(),
            customer_id: "customer1".to_string(),
            amount: 500.0,
            status: "completed".to_string(),
            timestamp: 2000,
        },
        OrderEvent {
            order_id: "order3".to_string(),
            customer_id: "customer1".to_string(),
            amount: 1000.0,
            status: "completed".to_string(),
            timestamp: 3000,
        },
        OrderEvent {
            order_id: "order4".to_string(),
            customer_id: "customer2".to_string(),
            amount: 50.0,
            status: "completed".to_string(),
            timestamp: 4000,
        },
    ];

    let stream = futures::stream::iter(orders);
    let result_stream =
        stream.stateful_filter_rs2(config, key_extractor, |order, state_access: StateAccess| {
            let order = order.clone();
            let state_access = state_access.clone();
            Box::pin(async move {
                let state: CustomerState = if let Some(bytes) = state_access.get().await {
                    serde_json::from_slice(&bytes).unwrap()
                } else {
                    CustomerState::default()
                };

                let mut new_state = state;
                new_state.total_orders += 1;
                new_state.total_spent += order.amount;
                new_state.last_order_id = order.order_id.clone();
                new_state.order_history.push(order.order_id.clone());
                new_state.last_seen = order.timestamp;

                // Persist state
                let bytes = serde_json::to_vec(&new_state).unwrap();
                state_access.set(&bytes).await.unwrap();

                // Flag suspicious activity: orders > 800 or total spent > 1000
                Ok(order.amount > 800.0 || new_state.total_spent > 1000.0)
            })
        });

    let results: Vec<OrderEvent> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(results.len(), 1);
    assert_eq!(results[0].order_id, "order3"); // Amount > 800
}

#[tokio::test]
async fn test_session_management() {
    let config = StateConfigs::session();
    let key_extractor = CustomKeyExtractor::new(|event: &UserEvent| event.user_id.clone());

    let events = vec![
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "login".to_string(),
            timestamp: 1000,
            data: HashMap::new(),
        },
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "page_view".to_string(),
            timestamp: 2000,
            data: HashMap::new(),
        },
        UserEvent {
            user_id: "user1".to_string(),
            event_type: "logout".to_string(),
            timestamp: 3000,
            data: HashMap::new(),
        },
        UserEvent {
            user_id: "user2".to_string(),
            event_type: "login".to_string(),
            timestamp: 4000,
            data: HashMap::new(),
        },
    ];

    let stream = futures::stream::iter(events);
    let result_stream =
        stream.stateful_map_rs2(config, key_extractor, |event, state_access: StateAccess| {
            Box::pin(async move {
                let state: UserState = if let Some(bytes) = state_access.get().await {
                    serde_json::from_slice(&bytes).unwrap()
                } else {
                    UserState::default()
                };

                let mut new_state = state;
                new_state.total_events += 1;
                new_state.last_event_type = event.event_type.clone();
                new_state.last_seen = event.timestamp;

                *new_state
                    .event_counts
                    .entry(event.event_type.clone())
                    .or_insert(0) += 1;

                // Persist state
                let bytes = serde_json::to_vec(&new_state).unwrap();
                state_access.set(&bytes).await.unwrap();

                // Return session info
                Ok(format!(
                    "Session for {}: {} events, last activity: {}",
                    event.user_id, new_state.total_events, new_state.last_seen
                ))
            })
        });

    let results: Vec<String> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(results.len(), 4);
    assert!(results[0].contains("Session for user1: 1 events"));
    assert!(results[1].contains("Session for user1: 2 events"));
    assert!(results[2].contains("Session for user1: 3 events"));
    assert!(results[3].contains("Session for user2: 1 events"));
}

#[tokio::test]
async fn test_multi_stream_join() {
    // The join is symmetric: each arriving item joins everything buffered on
    // the OTHER side under its key within the window, so the pair set is
    // deterministic however the two streams interleave. The old version fed
    // events through channels with yield_now and then hedged its assertions
    // ("at least 1", "at least one of", "If we got both results, that's
    // great") — a test that passed on half the contract. Both feeding orders
    // are pinned exactly here, which also pins BOTH join branches: all-lefts-
    // first exercises only the right-arrival branch, and vice versa.
    fn users() -> Vec<UserEvent> {
        vec![
            UserEvent { user_id: "user1".into(), event_type: "login".into(), timestamp: 1000, data: HashMap::new() },
            UserEvent { user_id: "user1".into(), event_type: "purchase".into(), timestamp: 2000, data: HashMap::new() },
        ]
    }
    fn orders() -> Vec<OrderEvent> {
        vec![
            OrderEvent { order_id: "order1".into(), customer_id: "user1".into(), amount: 100.0, status: "completed".into(), timestamp: 1500 },
            OrderEvent { order_id: "order2".into(), customer_id: "user2".into(), amount: 200.0, status: "completed".into(), timestamp: 2500 },
        ]
    }
    let join_fn = |u: UserEvent, o: OrderEvent, _state: StateAccess| -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<String, rs2_stream::state::StateError>> + Send>> {
        Box::pin(async move { Ok(format!("{}+{}:{}", u.event_type, o.order_id, u.user_id)) })
    };
    let expected = vec![
        "login+order1:user1".to_string(),
        "purchase+order1:user1".to_string(),
    ];

    // Case 1: every left is buffered before the first right arrives, so all
    // pairs fire in the right-arrival branch.
    let delayed_orders = futures::stream::iter(orders()).then(|o| async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        o
    });
    let mut got: Vec<String> = futures::stream::iter(users())
        .stateful_join_rs2(
            Box::pin(delayed_orders),
            StateConfigs::high_performance(),
            CustomKeyExtractor::new(|e: &UserEvent| e.user_id.clone()),
            CustomKeyExtractor::new(|o: &OrderEvent| o.customer_id.clone()),
            std::time::Duration::from_secs(10),
            join_fn,
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    got.sort();
    assert_eq!(got, expected, "right-arrival join branch");

    // Case 2: every right is buffered first; pairs fire in the left-arrival
    // branch. The trait needs Self: Unpin + Sync, which `then`-delayed streams
    // are not — so the delay comes from a channel fed after a sleep barrier.
    // Deterministic, unlike the old yield_now interleave: nothing is sent on
    // the left until the (instant) right side is fully buffered.
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        for u in users() {
            tx.send(u).unwrap();
        }
    });
    let delayed_users = tokio_stream::wrappers::UnboundedReceiverStream::new(rx);
    let mut got: Vec<String> = delayed_users
        .stateful_join_rs2(
            Box::pin(futures::stream::iter(orders())),
            StateConfigs::high_performance(),
            CustomKeyExtractor::new(|e: &UserEvent| e.user_id.clone()),
            CustomKeyExtractor::new(|o: &OrderEvent| o.customer_id.clone()),
            std::time::Duration::from_secs(10),
            join_fn,
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    got.sort();
    assert_eq!(got, expected, "left-arrival join branch");
}

#[tokio::test]
async fn test_error_recovery_and_continuity() {
    // The old version of this test contained no errors at all — it counted
    // three Ok events whose type STRINGS were "error" and "recovery". This is
    // the real contract: a closure error is yielded in-band, the stream
    // CONTINUES, and per-key state is untouched by the failed event.
    use rs2_stream::state::StateError;

    let config = StateConfigs::high_performance();
    let key_extractor = CustomKeyExtractor::new(|event: &UserEvent| event.user_id.clone());

    let events = vec![
        UserEvent { user_id: "user1".into(), event_type: "login".into(), timestamp: 1000, data: HashMap::new() },
        UserEvent { user_id: "user1".into(), event_type: "poison".into(), timestamp: 2000, data: HashMap::new() },
        UserEvent { user_id: "user1".into(), event_type: "recovery".into(), timestamp: 3000, data: HashMap::new() },
    ];

    let stream = futures::stream::iter(events);
    let results: Vec<Result<String, StateError>> = stream
        .stateful_map_rs2(config, key_extractor, |event, state_access: StateAccess| {
            Box::pin(async move {
                // Fail BEFORE touching state, like a real validation failure.
                if event.event_type == "poison" {
                    return Err(StateError::Validation("poison event".to_string()));
                }

                let state: UserState = if let Some(bytes) = state_access.get().await {
                    serde_json::from_slice(&bytes).unwrap()
                } else {
                    UserState::default()
                };
                let mut new_state = state;
                new_state.total_events += 1;
                let bytes = serde_json::to_vec(&new_state).unwrap();
                state_access.set(&bytes).await.unwrap();

                Ok(format!("{} total:{}", event.event_type, new_state.total_events))
            })
        })
        .collect()
        .await;

    assert_eq!(results.len(), 3, "the error must not end the stream");
    assert_eq!(results[0].as_ref().unwrap(), "login total:1");
    assert!(results[1].is_err(), "the poison event must surface as Err");
    assert_eq!(
        results[2].as_ref().unwrap(),
        "recovery total:2",
        "state must continue from 1, unpoisoned by the failed event"
    );
}

#[tokio::test]
async fn test_performance_under_load() {
    let config = StateConfigs::high_performance();
    let key_extractor = CustomKeyExtractor::new(|event: &UserEvent| event.user_id.clone());

    // Create many events for different users
    let mut events = Vec::new();
    for i in 0..100 {
        events.push(UserEvent {
            user_id: format!("user_{}", i % 10), // 10 different users
            event_type: "test".to_string(),
            timestamp: i as u64,
            data: HashMap::new(),
        });
    }

    let stream = futures::stream::iter(events);
    let result_stream =
        stream.stateful_map_rs2(config, key_extractor, |event, state_access: StateAccess| {
            Box::pin(async move {
                let state: UserState = if let Some(bytes) = state_access.get().await {
                    serde_json::from_slice(&bytes).unwrap()
                } else {
                    UserState::default()
                };

                let mut new_state = state;
                new_state.total_events += 1;
                new_state.last_event_type = event.event_type.clone();
                new_state.last_seen = event.timestamp;

                *new_state
                    .event_counts
                    .entry(event.event_type.clone())
                    .or_insert(0) += 1;

                // Persist state
                let bytes = serde_json::to_vec(&new_state).unwrap();
                state_access.set(&bytes).await.unwrap();

                // Return processed event
                Ok(format!(
                    "Processed {} for user {} (count: {})",
                    event.event_type, event.user_id, new_state.total_events
                ))
            })
        });

    let results: Vec<String> = result_stream
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(results.len(), 100);

    // Exact per-user sequences, no string-position parsing: user i's events
    // sit at indices i, i+10, i+20, ... and their counters must read 1..=10 —
    // per-key isolation AND per-key ordering in one assertion.
    for user in 0..10 {
        let expected: Vec<String> = (1..=10)
            .map(|n| format!("Processed test for user user_{} (count: {})", user, n))
            .collect();
        let actual: Vec<String> = (0..10).map(|n| results[user + n * 10].clone()).collect();
        assert_eq!(actual, expected, "user_{} counter sequence", user);
    }
}

#[tokio::test]
async fn test_fold_accumulator_lives_in_the_configured_state_store() {
    // The proof of the rewire: the fold's accumulator is governed by the
    // StateConfig. With a 100ms TTL, a key idle past the TTL restarts from
    // `initial` — the previous implementation kept accumulators in a private
    // side HashMap, so the TTL (and max_size, and the storage backend) had no
    // effect on fold state at all, and this test fails against it.
    use rs2_stream::state::StateConfig;

    let config = StateConfig::new().ttl(std::time::Duration::from_millis(100));
    let key_extractor = CustomKeyExtractor::new(|e: &UserEvent| e.user_id.clone());

    // Feed two quick events, wait past the TTL, feed a third.
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let ev = |t: u64| UserEvent {
            user_id: "user1".into(),
            event_type: "e".into(),
            timestamp: t,
            data: HashMap::new(),
        };
        tx.send(ev(1)).unwrap();
        tx.send(ev(2)).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        tx.send(ev(3)).unwrap();
    });
    let stream = tokio_stream::wrappers::UnboundedReceiverStream::new(rx);

    let results: Vec<u64> = stream
        .stateful_fold_rs2(config, key_extractor, 0u64, |acc, _event| {
            Box::pin(async move { Ok(acc + 1) })
        })
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(
        results,
        vec![1, 2, 1],
        "an accumulator idle past the TTL must expire and restart from initial"
    );
}

#[tokio::test]
async fn test_map_state_honours_the_config_ttl_like_fold() {
    // stateful_map's contract is the raw-handle half of the Spark pair: the
    // closure manages state through StateAccess against the configured store,
    // so the config TTL applies exactly as it does to fold's managed
    // accumulator — an idle key's state expires and get() comes back None.
    use rs2_stream::state::StateConfig;

    let config = StateConfig::new().ttl(std::time::Duration::from_millis(100));
    let key_extractor = CustomKeyExtractor::new(|e: &UserEvent| e.user_id.clone());

    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let ev = |t: u64| UserEvent {
            user_id: "user1".into(),
            event_type: "e".into(),
            timestamp: t,
            data: HashMap::new(),
        };
        tx.send(ev(1)).unwrap();
        tx.send(ev(2)).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        tx.send(ev(3)).unwrap();
    });
    let stream = tokio_stream::wrappers::UnboundedReceiverStream::new(rx);

    let results: Vec<u64> = stream
        .stateful_map_rs2(config, key_extractor, |_event, state_access: StateAccess| {
            Box::pin(async move {
                let count: u64 = state_access
                    .get()
                    .await
                    .map(|b| serde_json::from_slice(&b).unwrap())
                    .unwrap_or(0)
                    + 1;
                state_access
                    .set(&serde_json::to_vec(&count).unwrap())
                    .await
                    .unwrap();
                Ok(count)
            })
        })
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(
        results,
        vec![1, 2, 1],
        "map state idle past the TTL must expire, same contract as fold"
    );
}

#[tokio::test]
async fn test_typed_state_helpers_roundtrip_and_update() {
    // get_as / set_as / update: the serde boilerplate the raw handle imposed,
    // folded into StateAccess. The counter closure that took ~10 lines of
    // manual get/deserialize/mutate/serialize/set is now one `update` call.
    use rs2_stream::state::StateConfig;

    let config = StateConfig::new();
    let key_extractor = CustomKeyExtractor::new(|e: &UserEvent| e.user_id.clone());
    let events: Vec<UserEvent> = [("u1", 1), ("u2", 2), ("u1", 3), ("u1", 4), ("u2", 5)]
        .iter()
        .map(|(u, t)| UserEvent {
            user_id: u.to_string(),
            event_type: "e".into(),
            timestamp: *t,
            data: HashMap::new(),
        })
        .collect();

    let results: Vec<(String, u64)> = futures::stream::iter(events)
        .stateful_map_rs2(config, key_extractor, |event, state: StateAccess| {
            Box::pin(async move {
                let count = state.update(0u64, |n| n + 1).await?;
                Ok((event.user_id, count))
            })
        })
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(
        results,
        vec![
            ("u1".to_string(), 1),
            ("u2".to_string(), 1),
            ("u1".to_string(), 2),
            ("u1".to_string(), 3),
            ("u2".to_string(), 2),
        ],
        "update must load, transform, persist per key"
    );
}

#[tokio::test]
async fn test_typed_state_helpers_surface_corruption_instead_of_resetting() {
    // Present-but-unparsable state is a real fault (corruption or an
    // unmigrated schema change). get_as must report it, not treat it as
    // absent — silently returning None would quietly reset state to default,
    // destroying data with no signal.
    use rs2_stream::state::{StateConfig, StateError};

    let storage = StateConfig::new().create_storage_arc();
    let state = StateAccess::new(storage, "k1".to_string());

    // Absent: cleanly None.
    assert!(matches!(state.get_as::<u64>().await, Ok(None)));

    // Roundtrip.
    state.set_as(&42u64).await.unwrap();
    assert_eq!(state.get_as::<u64>().await.unwrap(), Some(42));

    // Corrupt the bytes under the same key via the raw handle, then read
    // typed: must be an error, not None, and not a default.
    state.set(b"not json at all").await.unwrap();
    match state.get_as::<u64>().await {
        Err(StateError::Serialization(_)) => {}
        other => panic!("corrupted state must surface as Serialization error, got {:?}", other.map(|v| v)),
    }
}
