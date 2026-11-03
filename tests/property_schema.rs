use proptest::prelude::*;
use schemars::JsonSchema;
use serde_json::{json, Value};
use weft::tools::schema::{validate, Violation};

fn arb_scalar() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(Value::from),
        any::<f64>()
            .prop_filter("finite", |f| f.is_finite())
            .prop_map(Value::from),
        ".*".prop_map(Value::String),
    ]
}

fn arb_value() -> impl Strategy<Value = Value> {
    prop_oneof![
        arb_scalar(),
        prop::collection::vec(arb_scalar(), 0..4).prop_map(Value::Array),
        prop::collection::hash_map("[a-z]{1,4}", arb_scalar(), 0..4)
            .prop_map(|m| Value::Object(m.into_iter().collect())),
    ]
}

#[derive(Debug, JsonSchema, serde::Deserialize)]
struct PairArgs {
    a: i64,
    b: i64,
}

proptest! {
    #[test]
    fn pair_schema_partition(v in arb_value()) {
        let schema = serde_json::to_value(schemars::schema_for!(PairArgs)).unwrap();
        let violations = validate(&v, &schema);
        match &v {
            Value::Object(map) if map.len() == 2 && map.contains_key("a") && map.contains_key("b") && map.values().all(|x| x.is_i64()) => {
                prop_assert!(violations.is_empty(), "valid pair rejected: {:?}", violations);
            }
            Value::Object(_) => {
                prop_assert!(!violations.is_empty(), "malformed object accepted");
            }
            _ => {
                prop_assert!(!violations.is_empty(), "non-object accepted: {:?}", violations);
                prop_assert!(matches!(violations.first(), Some(Violation::WrongType { .. })), "non-object must fail on type: {:?}", violations);
            }
        }
    }
}

#[test]
fn valid_pair_passes() {
    let schema = serde_json::to_value(schemars::schema_for!(PairArgs)).unwrap();
    assert!(validate(&json!({"a": 1, "b": -3}), &schema).is_empty());
}

#[test]
fn float_integer_mismatch_is_caught() {
    let schema = serde_json::to_value(schemars::schema_for!(PairArgs)).unwrap();
    assert!(!validate(&json!({"a": 1.5, "b": 2}), &schema).is_empty());
}
