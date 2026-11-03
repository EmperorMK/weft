//! Minimal, strict JSON Schema subset validator.
//!
//! Weft intentionally validates against a well-defined subset rather than the
//! full spec: object / array / string / number / integer / boolean / null
//! types, `properties`, `required`, `additionalProperties`, `enum`, string
//! length bounds, numeric bounds, and array bounds.
//!
//! Strictness rule: inside an object, `additionalProperties` defaults to
//! **false**. A tool handler must never receive arguments the schema did not
//! declare.

use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub enum Violation {
    NotObject { path: String },
    WrongType { path: String, expected: String, got: String },
    MissingProperty { path: String, prop: String },
    ExtraProperty { path: String, prop: String },
    ViolatesEnum { path: String },
    TooShort { path: String, min: u64, len: u64 },
    TooLong { path: String, max: u64, len: u64 },
    BelowMinimum { path: String, min: f64, got: f64 },
    AboveMaximum { path: String, max: f64, got: f64 },
    TooFewItems { path: String, min: u64, got: u64 },
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Violation::NotObject { path } => write!(f, "{path}: arguments must be a JSON object"),
            Violation::WrongType { path, expected, got } => {
                write!(f, "{path}: expected {expected}, got {got}")
            }
            Violation::MissingProperty { path, prop } => write!(f, "{path}: missing required property `{prop}`"),
            Violation::ExtraProperty { path, prop } => write!(f, "{path}: unexpected property `{prop}`"),
            Violation::ViolatesEnum { path } => write!(f, "{path}: value is not one of the allowed enum values"),
            Violation::TooShort { path, min, len } => write!(f, "{path}: string length {len} is below minimum {min}"),
            Violation::TooLong { path, max, len } => write!(f, "{path}: string length {len} exceeds maximum {max}"),
            Violation::BelowMinimum { path, min, got } => write!(f, "{path}: value {got} is below minimum {min}"),
            Violation::AboveMaximum { path, max, got } => write!(f, "{path}: value {got} is above maximum {max}"),
            Violation::TooFewItems { path, min, got } => write!(f, "{path}: array has {got} items, minimum is {min}"),
        }
    }
}

pub fn validate(value: &Value, schema: &Value) -> Vec<Violation> {
    let mut out = Vec::new();
    validate_at(value, schema, "$", &mut out);
    out
}

pub fn render(violations: &[Violation]) -> String {
    violations
        .iter()
        .map(|v| v.to_string())
        .collect::<Vec<_>>()
        .join("; ")
}

fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn matches_type(v: &Value, t: &str) -> bool {
    match t {
        "object" => v.is_object(),
        "array" => v.is_array(),
        "string" => v.is_string(),
        "boolean" => v.is_boolean(),
        "null" => v.is_null(),
        "number" => v.is_number(),
        // An integer must not carry a fractional part.
        "integer" => v.as_i64().is_some() || v.as_u64().is_some(),
        _ => false,
    }
}

fn validate_at(value: &Value, schema: &Value, path: &str, out: &mut Vec<Violation>) {
    let obj = match schema.as_object() {
        Some(o) => o,
        None => return,
    };

    if let Some(Value::String(t)) = obj.get("type") {
        if !matches_type(value, t) {
            out.push(Violation::WrongType {
                path: path.to_string(),
                expected: t.clone(),
                got: type_name(value).to_string(),
            });
            return; // deeper checks are meaningless for the wrong shape
        }
    }

    if let Some(Value::Array(en)) = obj.get("enum") {
        if !en.contains(value) {
            out.push(Violation::ViolatesEnum { path: path.to_string() });
        }
    }

    match value {
        Value::Object(map) => {
            let props = obj.get("properties").and_then(|p| p.as_object());
            if let Some(props) = props {
                for (k, sub) in props {
                    if let Some(v) = map.get(k) {
                        validate_at(v, sub, &format!("{path}.{k}"), out);
                    }
                }
            }
            if let Some(req) = obj.get("required").and_then(|r| r.as_array()) {
                for r in req.iter().filter_map(|x| x.as_str()) {
                    if !map.contains_key(r) {
                        out.push(Violation::MissingProperty {
                            path: path.to_string(),
                            prop: r.to_string(),
                        });
                    }
                }
            }
            // additionalProperties defaults to false (strict).
            let allow_extra = obj
                .get("additionalProperties")
                .and_then(|a| a.as_bool())
                .unwrap_or(false);
            if !allow_extra {
                for k in map.keys() {
                    let declared = props.map(|p| p.contains_key(k)).unwrap_or(false);
                    if !declared {
                        out.push(Violation::ExtraProperty {
                            path: path.to_string(),
                            prop: k.to_string(),
                        });
                    }
                }
            }
        }
        Value::Array(items) => {
            if let Some(item_schema) = obj.get("items") {
                for (i, it) in items.iter().enumerate() {
                    validate_at(it, item_schema, &format!("{path}[{i}]"), out);
                }
            }
            if let Some(min) = obj.get("minItems").and_then(|m| m.as_u64()) {
                if (items.len() as u64) < min {
                    out.push(Violation::TooFewItems {
                        path: path.to_string(),
                        min,
                        got: items.len() as u64,
                    });
                }
            }
        }
        Value::String(s) => {
            let len = s.chars().count() as u64;
            if let Some(min) = obj.get("minLength").and_then(|m| m.as_u64()) {
                if len < min {
                    out.push(Violation::TooShort { path: path.to_string(), min, len });
                }
            }
            if let Some(max) = obj.get("maxLength").and_then(|m| m.as_u64()) {
                if len > max {
                    out.push(Violation::TooLong { path: path.to_string(), max, len });
                }
            }
        }
        Value::Number(n) => {
            if let (Some(min), Some(got)) = (obj.get("minimum").and_then(|m| m.as_f64()), n.as_f64()) {
                if got < min {
                    out.push(Violation::BelowMinimum { path: path.to_string(), min, got });
                }
            }
            if let (Some(max), Some(got)) = (obj.get("maximum").and_then(|m| m.as_f64()), n.as_f64()) {
                if got > max {
                    out.push(Violation::AboveMaximum { path: path.to_string(), max, got });
                }
            }
        }
        _ => {}
    }
}
