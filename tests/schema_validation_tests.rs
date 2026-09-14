use rs2_stream::schema_validation::{JsonSchemaValidator, SchemaError, SchemaValidator};
use serde_json::json;

#[tokio::test]
async fn test_valid_json_passes_schema() {
    let schema = json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "value": {"type": "integer"}
        },
        "required": ["id", "value"]
    });
    let validator = JsonSchemaValidator::try_new("test-schema", schema).expect("valid schema");
    let valid = json!({"id": "abc", "value": 42});
    let result = validator
        .validate(&serde_json::to_vec(&valid).unwrap())
        .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_invalid_json_fails_schema() {
    let schema = json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "value": {"type": "integer"}
        },
        "required": ["id", "value"]
    });
    let validator = JsonSchemaValidator::try_new("test-schema", schema).expect("valid schema");
    let invalid = json!({"id": "abc"}); // missing 'value'
    let result = validator
        .validate(&serde_json::to_vec(&invalid).unwrap())
        .await;
    assert!(matches!(result, Err(SchemaError::ValidationFailed(_))));
}

#[tokio::test]
async fn test_wrong_type_fails_schema() {
    let schema = json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "value": {"type": "integer"}
        },
        "required": ["id", "value"]
    });
    let validator = JsonSchemaValidator::try_new("test-schema", schema).expect("valid schema");
    let wrong_type = json!({"id": "abc", "value": "not-an-integer"});
    let result = validator
        .validate(&serde_json::to_vec(&wrong_type).unwrap())
        .await;
    assert!(matches!(result, Err(SchemaError::ValidationFailed(_))));
}

#[tokio::test]
async fn test_parse_error() {
    let schema = json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"}
        },
        "required": ["id"]
    });
    let validator = JsonSchemaValidator::try_new("test-schema", schema).expect("valid schema");
    let not_json = b"not a json";
    let result = validator.validate(not_json).await;
    assert!(matches!(result, Err(SchemaError::ParseError(_))));
}

#[tokio::test]
async fn test_get_schema_id() {
    let schema = json!({"type": "object"});
    let validator = JsonSchemaValidator::try_new("my-schema-id", schema).expect("valid schema");
    assert_eq!(validator.get_schema_id(), "my-schema-id");
}

#[tokio::test]
async fn test_invalid_schema_is_reported_not_panicked() {
    // The tier-2 fix: a bad schema comes back as ParseError. The deprecated
    // `new` aborted the caller instead.
    let bad_schema = json!({"type": "definitely-not-a-type"});
    let result = JsonSchemaValidator::try_new("bad", bad_schema);
    assert!(
        matches!(result, Err(SchemaError::ParseError(_))),
        "an invalid schema must be an error, not a panic"
    );
}

#[tokio::test]
async fn test_stream_integration_drops_invalid_items_only() {
    // with_schema_validation_rs2 is the piece users actually wire into
    // pipelines, and it had no coverage in this file. Its contract: valid
    // items pass through unchanged and in order; invalid items are dropped
    // (logged, not surfaced). Whether silent dropping is the right POLICY is
    // a design question — but it is the implemented contract, so pin it.
    use futures_util::StreamExt;
    use rs2_stream::rs2::from_iter;
    use rs2_stream::rs2_stream_ext::RS2StreamExt;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Event {
        id: String,
        value: i64,
    }

    // Schema requires value >= 0: the -5 event is invalid.
    let schema = json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "value": {"type": "integer", "minimum": 0}
        },
        "required": ["id", "value"]
    });
    let validator = JsonSchemaValidator::try_new("events", schema).unwrap();

    let events = vec![
        Event { id: "a".into(), value: 1 },
        Event { id: "bad".into(), value: -5 },
        Event { id: "b".into(), value: 2 },
    ];

    let out: Vec<Event> = from_iter(events)
        .with_schema_validation_rs2(validator)
        .collect()
        .await;

    assert_eq!(
        out,
        vec![
            Event { id: "a".into(), value: 1 },
            Event { id: "b".into(), value: 2 },
        ],
        "exactly the invalid item is dropped; order and content survive"
    );
}

#[tokio::test]
async fn test_try_stream_integration_keeps_failures_in_band() {
    // The lossless companion: instead of silently dropping the invalid item,
    // it arrives as Err IN ITS POSITION, and everything else as Ok. Nothing
    // is lost, nothing reordered, and the failure is observable — routable to
    // a dead-letter sink instead of a log line.
    use futures_util::StreamExt;
    use rs2_stream::rs2::from_iter;
    use rs2_stream::rs2_stream_ext::RS2StreamExt;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Event {
        id: String,
        value: i64,
    }

    let schema = json!({
        "type": "object",
        "properties": {
            "id": {"type": "string"},
            "value": {"type": "integer", "minimum": 0}
        },
        "required": ["id", "value"]
    });
    let validator = JsonSchemaValidator::try_new("events", schema).unwrap();

    let events = vec![
        Event { id: "a".into(), value: 1 },
        Event { id: "bad".into(), value: -5 },
        Event { id: "b".into(), value: 2 },
    ];

    let out: Vec<Result<Event, SchemaError>> = from_iter(events)
        .try_with_schema_validation_rs2(validator)
        .collect()
        .await;

    assert_eq!(out.len(), 3, "nothing may be dropped");
    assert_eq!(out[0].as_ref().unwrap(), &Event { id: "a".into(), value: 1 });
    assert!(
        matches!(&out[1], Err(SchemaError::ValidationFailed(_))),
        "the invalid item surfaces as Err in its original position"
    );
    assert_eq!(out[2].as_ref().unwrap(), &Event { id: "b".into(), value: 2 });
}

#[tokio::test]
async fn test_try_stream_integration_clean_stream_composes_with_try_collect() {
    use futures_util::TryStreamExt;
    use rs2_stream::rs2::from_iter;
    use rs2_stream::rs2_stream_ext::RS2StreamExt;
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct Event {
        id: String,
    }

    let schema = json!({
        "type": "object",
        "properties": {"id": {"type": "string"}},
        "required": ["id"]
    });
    let validator = JsonSchemaValidator::try_new("events", schema).unwrap();

    let events = vec![Event { id: "a".into() }, Event { id: "b".into() }];
    let out: Vec<Event> = from_iter(events.clone())
        .try_with_schema_validation_rs2(validator)
        .try_collect()
        .await
        .expect("an all-valid stream must collect cleanly");
    assert_eq!(out, events);
}
