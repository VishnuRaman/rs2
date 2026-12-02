use rs2_stream::state::traits::StateStorageType;
use rs2_stream::state::{InMemoryState, StateConfig, StateStorage};
use std::sync::Arc;
use std::time::Duration;
use tokio;

#[tokio::test]
async fn test_basic_storage_operations() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    // Test set and get
    storage.set("key1", b"value1").await.unwrap();
    let value = storage.get("key1").await;
    assert_eq!(value, Some(b"value1".to_vec()));

    // Test get non-existent key
    let value = storage.get("nonexistent").await;
    assert_eq!(value, None);

    // Test update
    storage.set("key1", b"updated_value").await.unwrap();
    let value = storage.get("key1").await;
    assert_eq!(value, Some(b"updated_value".to_vec()));
}

#[tokio::test]
async fn test_exists_and_delete() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    // Test exists
    assert!(!storage.exists("key1").await);
    storage.set("key1", b"value1").await.unwrap();
    assert!(storage.exists("key1").await);

    // Test delete
    storage.delete("key1").await.unwrap();
    assert!(!storage.exists("key1").await);
    let value = storage.get("key1").await;
    assert_eq!(value, None);
}

#[tokio::test]
async fn test_ttl_expiration() {
    let storage = InMemoryState::new(Duration::from_millis(100));

    storage.set("expiring_key", b"value").await.unwrap();
    assert!(storage.exists("expiring_key").await);

    // Wait for expiration
    tokio::time::sleep(Duration::from_millis(150)).await;

    assert!(!storage.exists("expiring_key").await);
    let value = storage.get("expiring_key").await;
    assert_eq!(value, None);
}

#[tokio::test]
async fn test_concurrent_access() {
    let storage = Arc::new(InMemoryState::new(Duration::from_secs(60)));

    // Test concurrent writes
    let mut handles = Vec::new();
    for i in 0..10 {
        let storage_clone = Arc::clone(&storage);
        let handle = tokio::spawn(async move {
            let key = format!("key_{}", i);
            let value = format!("value_{}", i);
            storage_clone.set(&key, value.as_bytes()).await.unwrap();
        });
        handles.push(handle);
    }

    for handle in handles {
        handle.await.unwrap();
    }

    // Verify all values were written
    for i in 0..10 {
        let key = format!("key_{}", i);
        let expected_value = format!("value_{}", i);
        let value = storage.get(&key).await;
        assert_eq!(value, Some(expected_value.as_bytes().to_vec()));
    }
}

#[tokio::test]
async fn test_large_values() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    let large_value = vec![b'x'; 1024 * 1024]; // 1MB
    storage.set("large_key", &large_value).await.unwrap();

    let retrieved = storage.get("large_key").await;
    assert_eq!(retrieved, Some(large_value));
}

#[tokio::test]
async fn test_special_characters() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    let special_value = "test@example.com:password123!@#";
    storage
        .set("special_key", special_value.as_bytes())
        .await
        .unwrap();

    let retrieved = storage.get("special_key").await;
    assert_eq!(retrieved, Some(special_value.as_bytes().to_vec()));
}

#[tokio::test]
async fn test_empty_values() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    // Test empty key
    storage.set("", b"empty_key_value").await.unwrap();
    let retrieved = storage.get("").await;
    assert_eq!(retrieved, Some(b"empty_key_value".to_vec()));

    // Test empty value
    storage.set("empty_value_key", b"").await.unwrap();
    let retrieved = storage.get("empty_value_key").await;
    assert_eq!(retrieved, Some(vec![]));
}

#[tokio::test]
async fn test_unicode_values() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    let unicode_value = "Hello, 世界! 🌍";
    storage
        .set("unicode_key", unicode_value.as_bytes())
        .await
        .unwrap();

    let retrieved = storage.get("unicode_key").await;
    assert_eq!(retrieved, Some(unicode_value.as_bytes().to_vec()));
}

#[tokio::test]
async fn test_multiple_operations() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    // Set multiple values
    for i in 0..100 {
        let key = format!("key_{}", i);
        let value = format!("value_{}", i);
        storage.set(&key, value.as_bytes()).await.unwrap();
    }

    // Verify all values
    for i in 0..100 {
        let key = format!("key_{}", i);
        let expected_value = format!("value_{}", i);
        let value = storage.get(&key).await;
        assert_eq!(value, Some(expected_value.as_bytes().to_vec()));
    }

    // Delete some values
    for i in 0..50 {
        let key = format!("key_{}", i);
        storage.delete(&key).await.unwrap();
    }

    // Verify deleted values are gone
    for i in 0..50 {
        let key = format!("key_{}", i);
        let value = storage.get(&key).await;
        assert_eq!(value, None);
    }

    // Verify remaining values still exist
    for i in 50..100 {
        let key = format!("key_{}", i);
        let expected_value = format!("value_{}", i);
        let value = storage.get(&key).await;
        assert_eq!(value, Some(expected_value.as_bytes().to_vec()));
    }
}

#[tokio::test]
async fn test_storage_with_config() {
    // The storage must come FROM the config. The old version of this test
    // built a config, dropped it on the floor, and exercised a hand-made
    // InMemoryState — proving nothing about the config→storage wiring.
    let config = StateConfig {
        storage_type: StateStorageType::InMemory,
        ttl: Duration::from_millis(150),
        cleanup_interval: Duration::from_millis(150),
        max_size: Some(2),
        custom_storage: None,
        namespace: None,
    };
    let storage = config.create_storage_arc();

    // The configured max_size governs the created storage.
    storage.set("a", b"1").await.unwrap();
    storage.set("b", b"2").await.unwrap();
    storage.set("c", b"3").await.unwrap();
    assert!(!storage.exists("a").await, "configured max_size=2 must evict the oldest");
    assert!(storage.exists("b").await);
    assert!(storage.exists("c").await);

    // The configured TTL governs it too.
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(!storage.exists("c").await, "configured 150ms TTL must expire entries");
}

#[tokio::test]
async fn test_custom_storage_type_without_storage_is_rejected() {
    // `Custom` with no storage used to fall back to InMemory silently — the
    // caller asked for their backend and got a different one with no signal.
    let config = StateConfig {
        storage_type: StateStorageType::Custom,
        ttl: Duration::from_secs(30),
        cleanup_interval: Duration::from_secs(5),
        max_size: None,
        custom_storage: None,
        namespace: None,
    };
    assert!(
        config.validate().is_err(),
        "Custom without custom_storage must fail validation"
    );
}

#[tokio::test]
async fn test_rewrite_refreshes_write_order_and_ttl() {
    // Rewriting a key must move it to the BACK of the eviction order and
    // restart its TTL clock. If `insert` failed to replace the old index
    // tuple, the rewritten key would still be evicted as if it were old.
    let storage = InMemoryState::new(Duration::from_secs(60)).with_max_size(2);

    storage.set("a", b"1").await.unwrap();
    storage.set("b", b"2").await.unwrap();
    // Rewrite `a`: now `b` is the oldest by write time.
    storage.set("a", b"1-rewritten").await.unwrap();
    storage.set("c", b"3").await.unwrap();

    assert!(
        storage.exists("a").await,
        "the rewritten key is the NEWER entry and must survive eviction"
    );
    assert!(!storage.exists("b").await, "b is the oldest write and must be evicted");
    assert!(storage.exists("c").await);
    assert_eq!(storage.get("a").await, Some(b"1-rewritten".to_vec()));

    // TTL side of the same contract: a rewrite restarts the clock.
    let storage = InMemoryState::new(Duration::from_millis(600));
    storage.set("k", b"v1").await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    storage.set("k", b"v2").await.unwrap(); // refresh at t=300
    tokio::time::sleep(Duration::from_millis(400)).await; // t=700: 400 < 600 since rewrite
    assert_eq!(
        storage.get("k").await,
        Some(b"v2".to_vec()),
        "rewrite must restart the TTL clock"
    );
    tokio::time::sleep(Duration::from_millis(500)).await; // t=1200: expired
    assert_eq!(storage.get("k").await, None);
}

#[tokio::test]
async fn test_storage_error_handling() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    // Test delete non-existent key (should not error)
    storage.delete("nonexistent").await.unwrap();

    // Test get after delete
    storage.set("test", b"value").await.unwrap();
    let value = storage.get("test").await;
    assert_eq!(value, Some(b"value".to_vec()));

    storage.delete("test").await.unwrap();
    let value = storage.get("test").await;
    assert_eq!(value, None);
}

#[tokio::test]
async fn test_storage_performance() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    // Test bulk operations
    let start = std::time::Instant::now();

    for i in 0..1000 {
        let key = format!("perf_key_{}", i);
        let value = format!("perf_value_{}", i);
        storage.set(&key, value.as_bytes()).await.unwrap();
    }

    let write_duration = start.elapsed();
    println!("Wrote 1000 keys in {:?}", write_duration);

    // Test bulk reads
    let start = std::time::Instant::now();

    for i in 0..1000 {
        let key = format!("perf_key_{}", i);
        let expected_value = format!("perf_value_{}", i);
        let value = storage.get(&key).await;
        assert_eq!(value, Some(expected_value.as_bytes().to_vec()));
    }

    let read_duration = start.elapsed();
    println!("Read 1000 keys in {:?}", read_duration);

    // Performance should be reasonable
    assert!(write_duration.as_millis() < 1000);
    assert!(read_duration.as_millis() < 1000);
}

// Note: Redis and RocksDB tests would require actual instances running
// These are commented out but show the structure for when those backends are available

/*
#[tokio::test]
async fn test_redis_storage_basic_operations() {
    let storage = RedisState::new("redis://localhost:6379").await.unwrap();

    storage.set("redis_key", b"redis_value").await.unwrap();
    let value = storage.get("redis_key").await;
    assert_eq!(value, Some(b"redis_value".to_vec()));

    storage.delete("redis_key").await.unwrap();
    let value = storage.get("redis_key").await;
    assert_eq!(value, None);
}

#[tokio::test]
async fn test_rocksdb_storage_basic_operations() {
    let temp_dir = tempfile::tempdir().unwrap();
    let storage = RocksDBState::new(temp_dir.path()).await.unwrap();

    storage.set("rocksdb_key", b"rocksdb_value").await.unwrap();
    let value = storage.get("rocksdb_key").await;
    assert_eq!(value, Some(b"rocksdb_value".to_vec()));

    storage.delete("rocksdb_key").await.unwrap();
    let value = storage.get("rocksdb_key").await;
    assert_eq!(value, None);
}
*/

#[tokio::test]
async fn test_custom_backend_receives_all_combinator_traffic() {
    // The definitive "can I bring my own storage" test: a user-defined backend
    // that records every call, driven through a real stateful combinator. The
    // combinator's reads AND writes must land here — if any path fell back to
    // the built-in store, the log and the final state would come up empty.
    use async_trait::async_trait;
    use futures::StreamExt as _;
    use rs2_stream::state::stream_ext::StateAccess;
    use rs2_stream::state::{CustomKeyExtractor, StatefulStreamExt};
    use std::collections::HashMap;
    use std::sync::Mutex;

    #[derive(Default)]
    struct RecordingBackend {
        data: Mutex<HashMap<String, Vec<u8>>>,
        log: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl StateStorage for RecordingBackend {
        async fn get(&self, key: &str) -> Option<Vec<u8>> {
            self.log.lock().unwrap().push(format!("get:{key}"));
            self.data.lock().unwrap().get(key).cloned()
        }
        async fn set(
            &self,
            key: &str,
            value: &[u8],
        ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.log.lock().unwrap().push(format!("set:{key}"));
            self.data.lock().unwrap().insert(key.to_string(), value.to_vec());
            Ok(())
        }
        async fn delete(&self, key: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.data.lock().unwrap().remove(key);
            Ok(())
        }
        async fn exists(&self, key: &str) -> bool {
            self.data.lock().unwrap().contains_key(key)
        }
        async fn clear(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.data.lock().unwrap().clear();
            Ok(())
        }
    }

    let backend = Arc::new(RecordingBackend::default());
    let config = StateConfig::new().with_custom_storage(backend.clone());

    // A per-key counter through stateful_map + the typed update helper.
    let items: Vec<String> = vec!["a".into(), "b".into(), "a".into()];
    let counts: Vec<u64> = futures::stream::iter(items)
        .stateful_map_rs2(
            config,
            CustomKeyExtractor::new(|k: &String| k.clone()),
            |_item, state: StateAccess| {
                Box::pin(async move { state.update(0u64, |n| n + 1).await })
            },
        )
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();

    assert_eq!(counts, vec![1, 1, 2], "per-key counting through the custom backend");

    // The backend saw every read and write, in order, under the right keys...
    let log = backend.log.lock().unwrap().clone();
    assert_eq!(
        log,
        vec!["get:a", "set:a", "get:b", "set:b", "get:a", "set:a"],
        "every combinator state operation must reach the user's backend"
    );

    // ...and holds the final state.
    let data = backend.data.lock().unwrap();
    assert_eq!(data.get("a").map(|b| b.as_slice()), Some(&b"2"[..]));
    assert_eq!(data.get("b").map(|b| b.as_slice()), Some(&b"1"[..]));
}
