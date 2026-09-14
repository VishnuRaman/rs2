use rs2_stream::state::traits::StateStorageType;
use rs2_stream::state::{
    CustomKeyExtractor, InMemoryState, KeyExtractor, StateConfig, StateError, StateResult,
    StateStorage, FieldKeyExtractor, TryKeyExtractor,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct TestData {
    id: u64,
    value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct TestState {
    count: u64,
    total: f64,
}

#[derive(Serialize, Deserialize, Debug)]
struct TestEvent {
    user_id: String,
    age: u32,
    is_active: bool,
    metadata: Option<String>,
    tags: Vec<String>,
}

#[derive(Serialize, Deserialize, Debug)]
struct NestedEvent {
    user: TestEvent,
    timestamp: i64,
}

#[derive(Serialize, Deserialize, Debug)]
struct DeepNestedEvent {
    data: NestedEvent,
    metadata: Option<String>,
}

#[test]
fn test_key_extractor_trait() {
    let extractor = CustomKeyExtractor::new(|data: &TestData| format!("key_{}", data.id));

    let data = TestData {
        id: 42,
        value: "test".to_string(),
    };

    let key = extractor.extract_key(&data).unwrap();
    assert_eq!(key, "key_42");
}

#[test]
fn test_custom_key_extractor_with_string() {
    let extractor = CustomKeyExtractor::new(|data: &TestData| data.value.clone());

    let data = TestData {
        id: 1,
        value: "user_123".to_string(),
    };

    let key = extractor.extract_key(&data).unwrap();
    assert_eq!(key, "user_123");
}

#[test]
fn test_custom_key_extractor_with_complex_key() {
    let extractor =
        CustomKeyExtractor::new(|data: &TestData| format!("{}:{}", data.id, data.value));

    let data = TestData {
        id: 100,
        value: "session_abc".to_string(),
    };

    let key = extractor.extract_key(&data).unwrap();
    assert_eq!(key, "100:session_abc");
}

#[tokio::test]
async fn test_state_storage_trait_implementation() {
    let storage = InMemoryState::new(Duration::from_secs(60));

    let key = "test_key";
    let value = TestState {
        count: 42,
        total: 100.5,
    };

    // Test set and get
    let bytes = serde_json::to_vec(&value).unwrap();
    storage.set(key, &bytes).await.unwrap();

    let retrieved_bytes = storage.get(key).await.unwrap();
    let retrieved: TestState = serde_json::from_slice(&retrieved_bytes).unwrap();
    assert_eq!(retrieved, value);

    // Test exists
    assert!(storage.exists(key).await);

    // Test delete
    storage.delete(key).await.unwrap();
    assert!(!storage.exists(key).await);
    assert!(storage.get(key).await.is_none());
}

#[test]
fn test_state_error_from_serde() {
    // The API surface worth pinning here is the `#[from]` conversion: a
    // serde_json error goes through `?` and lands in the right variant. (The
    // old test constructed each variant and matched it back against itself —
    // a tautology — with assert!(true) arms.)
    fn parse(input: &str) -> Result<u32, StateError> {
        Ok(serde_json::from_str::<u32>(input)?)
    }
    assert_eq!(parse("42").unwrap(), 42);
    match parse("not a number") {
        Err(StateError::Serialization(_)) => {}
        other => panic!("`?` must convert into Serialization, got {:?}", other),
    }
}

#[test]
fn test_state_error_display() {
    let error = StateError::Storage("Connection failed".to_string());
    let error_string = format!("{}", error);
    assert!(error_string.contains("Connection failed"));
}

#[test]
fn test_state_config_default() {
    let config = StateConfig::default();
    assert_eq!(config.storage_type, StateStorageType::InMemory);
    assert_eq!(config.ttl, Duration::from_secs(24 * 60 * 60)); // 24 hours
    assert_eq!(config.cleanup_interval, Duration::from_secs(5 * 60)); // 5 minutes
    assert_eq!(config.max_size, None);
}

#[test]
fn test_state_config_validation() {
    let mut config = StateConfig::default();

    // Valid config
    assert!(config.validate().is_ok());

    // Invalid TTL
    config.ttl = Duration::from_secs(0);
    assert!(config.validate().is_err());

    // Reset TTL and test invalid cleanup interval
    config.ttl = Duration::from_secs(60 * 60);
    config.cleanup_interval = Duration::from_secs(2 * 60 * 60); // 2 hours
    assert!(config.validate().is_err());
}

#[test]
fn test_key_extractor_with_different_types() {
    // Test with integer key
    let int_extractor = CustomKeyExtractor::new(|data: &TestData| data.id.to_string());

    let data = TestData {
        id: 123,
        value: "test".to_string(),
    };

    let key = int_extractor.extract_key(&data).unwrap();
    assert_eq!(key, "123");

    // Test with hash-based key
    let hash_extractor = CustomKeyExtractor::new(|data: &TestData| {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();
        data.id.hash(&mut hasher);
        data.value.hash(&mut hasher);
        format!("{:x}", hasher.finish())
    });

    let key = hash_extractor.extract_key(&data).unwrap();
    assert!(!key.is_empty());
    assert!(key.chars().all(|c| c.is_ascii_hexdigit()));
}

#[test]
fn test_state_error_debug() {
    let error = StateError::Validation("Invalid configuration".to_string());
    let debug_string = format!("{:?}", error);
    assert!(debug_string.contains("Validation"));
    assert!(debug_string.contains("Invalid configuration"));
}

#[test]
fn test_field_key_extractor_string() {
    let extractor = FieldKeyExtractor::new("user_id");
    let event = TestEvent {
        user_id: "user123".to_string(),
        age: 25,
        is_active: true,
        metadata: None,
        tags: vec!["tag1".to_string(), "tag2".to_string()],
    };
    
    assert_eq!(extractor.extract_key(&event).unwrap(), "user123");
}

#[test]
fn test_field_key_extractor_number() {
    let extractor = FieldKeyExtractor::new("age");
    let event = TestEvent {
        user_id: "user123".to_string(),
        age: 25,
        is_active: true,
        metadata: None,
        tags: vec!["tag1".to_string(), "tag2".to_string()],
    };
    
    assert_eq!(extractor.extract_key(&event).unwrap(), "25");
}

#[test]
fn test_field_key_extractor_bool() {
    let extractor = FieldKeyExtractor::new("is_active");
    let event = TestEvent {
        user_id: "user123".to_string(),
        age: 25,
        is_active: true,
        metadata: None,
        tags: vec!["tag1".to_string(), "tag2".to_string()],
    };
    
    assert_eq!(extractor.extract_key(&event).unwrap(), "true");
}

#[test]
fn test_field_key_extractor_null() {
    let extractor = FieldKeyExtractor::new("metadata");
    let event = TestEvent {
        user_id: "user123".to_string(),
        age: 25,
        is_active: true,
        metadata: None,
        tags: vec!["tag1".to_string(), "tag2".to_string()],
    };
    
    assert_eq!(extractor.extract_key(&event).unwrap(), "null");
}

#[test]
fn test_field_key_extractor_array() {
    let extractor = FieldKeyExtractor::new("tags");
    let event = TestEvent {
        user_id: "user123".to_string(),
        age: 25,
        is_active: true,
        metadata: None,
        tags: vec!["tag1".to_string(), "tag2".to_string()],
    };
    
    // Should serialize the array to a JSON string
    let result = extractor.extract_key(&event).unwrap();
    assert!(result.contains("tag1"));
    assert!(result.contains("tag2"));
}

#[test]
fn test_field_key_extractor_nested() {
    let extractor = FieldKeyExtractor::new("user");
    let nested_event = NestedEvent {
        user: TestEvent {
            user_id: "user123".to_string(),
            age: 25,
            is_active: true,
            metadata: None,
            tags: vec!["tag1".to_string()],
        },
        timestamp: 1234567890,
    };
    
    // Should serialize the nested object to a JSON string
    let result = extractor.extract_key(&nested_event).unwrap();
    assert!(result.contains("user123"));
    assert!(result.contains("25"));
}

#[test]
fn test_field_key_extractor_missing_field() {
    let extractor = FieldKeyExtractor::new("nonexistent_field");
    let event = TestEvent {
        user_id: "user123".to_string(),
        age: 25,
        is_active: true,
        metadata: None,
        tags: vec!["tag1".to_string()],
    };
    
    // Previously returned the sentinel "missing_field_nonexistent_field", which
    // silently funnelled every malformed event into one shared state bucket.
    let result = extractor.extract_key(&event);
    assert!(
        result.is_err(),
        "a missing key field must be reported, not turned into a sentinel key"
    );
}

#[test]
fn test_field_key_extractor_with_some_metadata() {
    let extractor = FieldKeyExtractor::new("metadata");
    let event = TestEvent {
        user_id: "user123".to_string(),
        age: 25,
        is_active: true,
        metadata: Some("some_metadata".to_string()),
        tags: vec!["tag1".to_string()],
    };
    
    assert_eq!(extractor.extract_key(&event).unwrap(), "some_metadata");
}

#[test]
fn test_field_key_extractor_nested_dot_notation() {
    let extractor = FieldKeyExtractor::new("user.user_id");
    let nested_event = NestedEvent {
        user: TestEvent {
            user_id: "user123".to_string(),
            age: 25,
            is_active: true,
            metadata: None,
            tags: vec!["tag1".to_string()],
        },
        timestamp: 1234567890,
    };
    
    assert_eq!(extractor.extract_key(&nested_event).unwrap(), "user123");
}

#[test]
fn test_field_key_extractor_deep_nested() {
    let extractor = FieldKeyExtractor::new("data.user.age");
    let deep_event = DeepNestedEvent {
        data: NestedEvent {
            user: TestEvent {
                user_id: "user123".to_string(),
                age: 25,
                is_active: true,
                metadata: None,
                tags: vec!["tag1".to_string()],
            },
            timestamp: 1234567890,
        },
        metadata: Some("test_metadata".to_string()),
    };
    
    assert_eq!(extractor.extract_key(&deep_event).unwrap(), "25");
}

#[test]
fn test_field_key_extractor_nested_missing_field() {
    let extractor = FieldKeyExtractor::new("user.nonexistent_field");
    let nested_event = NestedEvent {
        user: TestEvent {
            user_id: "user123".to_string(),
            age: 25,
            is_active: true,
            metadata: None,
            tags: vec!["tag1".to_string()],
        },
        timestamp: 1234567890,
    };
    
    let result = extractor.extract_key(&nested_event);
    assert!(
        result.is_err(),
        "a missing nested key field must be reported, not turned into a sentinel key"
    );
}

#[test]
fn test_field_key_extractor_nested_complex_type() {
    let extractor = FieldKeyExtractor::new("user.tags");
    let nested_event = NestedEvent {
        user: TestEvent {
            user_id: "user123".to_string(),
            age: 25,
            is_active: true,
            metadata: None,
            tags: vec!["tag1".to_string(), "tag2".to_string()],
        },
        timestamp: 1234567890,
    };
    
    // Should serialize the array to a JSON string
    let result = extractor.extract_key(&nested_event).unwrap();
    assert!(result.contains("tag1"));
    assert!(result.contains("tag2"));
}


#[test]
fn test_try_key_extractor_ok_and_err() {
    // TryKeyExtractor wraps a fallible closure as a KeyExtractor — the escape
    // hatch when deriving the key itself can fail. Previously untested in the
    // traits suite that owns extractor coverage.
    let extractor = TryKeyExtractor::new(|data: &TestData| {
        if data.value.is_empty() {
            Err(StateError::Validation("empty value has no key".to_string()))
        } else {
            Ok(format!("{}:{}", data.id, data.value))
        }
    });

    let good = TestData { id: 7, value: "ok".to_string() };
    assert_eq!(extractor.extract_key(&good).unwrap(), "7:ok");

    let bad = TestData { id: 8, value: String::new() };
    match extractor.extract_key(&bad) {
        Err(StateError::Validation(msg)) => assert_eq!(msg, "empty value has no key"),
        other => panic!("the closure's error must pass through unchanged, got {:?}", other),
    }
}
