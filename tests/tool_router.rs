use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use schemars::JsonSchema;
use serde_json::{json, Value};
use weft::error::Result;
use weft::tools::{Permission, Registry, Route, Router, Tool, ToolCallRequest, ToolHandler};

#[derive(Debug, JsonSchema, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AddArgs {
    pub a: i64,
    pub b: i64,
}

struct Add;

#[async_trait]
impl ToolHandler for Add {
    async fn call(&self, args: Value) -> Result<Value> {
        let args: AddArgs = serde_json::from_value(args).unwrap();
        Ok(json!({ "sum": args.a + args.b }))
    }
}

struct Explode;

#[async_trait]
impl ToolHandler for Explode {
    async fn call(&self, _args: Value) -> Result<Value> {
        Err(weft::error::WeftError::Llm("handler exploded".into()))
    }
}

struct Slow {
    seen: AtomicU32,
}

#[async_trait]
impl ToolHandler for Slow {
    async fn call(&self, _args: Value) -> Result<Value> {
        self.seen.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(5)).await;
        Ok(json!({ "done": true }))
    }
}

struct Echo;

#[async_trait]
impl ToolHandler for Echo {
    async fn call(&self, args: Value) -> Result<Value> {
        Ok(args)
    }
}

fn registry() -> Arc<Registry> {
    let mut reg = Registry::new();
    let add_schema = serde_json::to_value(schemars::schema_for!(AddArgs)).unwrap();
    reg.register(Tool {
        name: "add".into(),
        description: "adds two integers".into(),
        schema: add_schema,
        handler: Arc::new(Add),
        permission: Permission::Allow,
        timeout: Duration::from_secs(5),
    });
    reg.register(Tool {
        name: "echo".into(),
        description: "echoes args".into(),
        schema: json!({
            "type": "object",
            "properties": { "message": { "type": "string", "minLength": 1 } },
            "required": ["message"]
        }),
        handler: Arc::new(Echo),
        permission: Permission::Allow,
        timeout: Duration::from_secs(5),
    });
    reg.register(Tool {
        name: "admin_wipe".into(),
        description: "dangerous, never allowed".into(),
        schema: json!({ "type": "object" }),
        handler: Arc::new(Echo),
        permission: Permission::Deny,
        timeout: Duration::from_secs(5),
    });
    reg.register(Tool {
        name: "explode".into(),
        description: "always errors".into(),
        schema: json!({ "type": "object" }),
        handler: Arc::new(Explode),
        permission: Permission::Allow,
        timeout: Duration::from_secs(5),
    });
    reg.register(Tool {
        name: "slow".into(),
        description: "takes five seconds".into(),
        schema: json!({ "type": "object" }),
        handler: Arc::new(Slow { seen: AtomicU32::new(0) }),
        permission: Permission::Allow,
        timeout: Duration::from_millis(250),
    });
    Arc::new(reg)
}

fn req(id: &str, name: &str, arguments: &str) -> ToolCallRequest {
    ToolCallRequest {
        id: id.to_string(),
        name: name.to_string(),
        arguments: arguments.to_string(),
    }
}

#[tokio::test]
async fn valid_call_executes() {
    let router = Router::new(registry());
    match router.route(req("1", "add", r#"{"a": 2, "b": 40}"#)).await {
        Route::Executed(out) => {
            assert!(out.ok);
            assert_eq!(out.value, json!({ "sum": 42 }));
        }
        other => panic!("expected execution, got {other:?}"),
    }
}

#[tokio::test]
async fn unknown_tool_is_rejected() {
    let router = Router::new(registry());
    match router.route(req("1", "does_not_exist", "{}")).await {
        Route::Rejected { reason, .. } => assert!(reason.contains("unknown tool")),
        other => panic!("expected rejection, got {other:?}"),
    }
}

#[tokio::test]
async fn malformed_json_is_rejected() {
    let router = Router::new(registry());
    for bad in ["{not json", "{\"a\": 2,}", ""] {
        match router.route(req("1", "add", bad)).await {
            Route::Rejected { reason, .. } => assert!(reason.contains("malformed"), "got: {reason}"),
            other => panic!("expected rejection for `{bad}`, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn missing_arguments_are_rejected() {
    let router = Router::new(registry());
    match router.route(req("1", "add", "{}")).await {
        Route::Rejected { reason, .. } => {
            assert!(reason.contains("missing required property `a`"), "got: {reason}");
            assert!(reason.contains("missing required property `b`"), "got: {reason}");
        }
        other => panic!("expected rejection, got {other:?}"),
    }
}

#[tokio::test]
async fn extra_arguments_are_rejected() {
    let router = Router::new(registry());
    match router.route(req("1", "add", r#"{"a": 1, "b": 2, "evil": "rm -rf"}"#)).await {
        Route::Rejected { reason, .. } => assert!(reason.contains("unexpected property `evil`"), "got: {reason}"),
        other => panic!("expected rejection, got {other:?}"),
    }
}

#[tokio::test]
async fn invalid_types_are_rejected() {
    let router = Router::new(registry());
    for bad in [r#"{"a": "two", "b": 2}"#, r#"{"a": 1.5, "b": 2}"#, r#"{"a": [], "b": 2}"#, r#"{"a": null, "b": 2}"#] {
        match router.route(req("1", "add", bad)).await {
            Route::Rejected { reason, .. } => assert!(reason.contains("expected"), "got: {reason}"),
            other => panic!("expected rejection for `{bad}`, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn arguments_must_be_an_object() {
    let router = Router::new(registry());
    match router.route(req("1", "echo", "[1, 2, 3]")).await {
        Route::Rejected { reason, .. } => assert!(reason.contains("must be a JSON object"), "got: {reason}"),
        other => panic!("expected rejection, got {other:?}"),
    }
}

#[tokio::test]
async fn permission_violations_never_reach_the_handler() {
    let router = Router::new(registry());
    match router.route(req("1", "admin_wipe", "{}")).await {
        Route::Rejected { reason, .. } => assert!(reason.contains("permission denied")),
        other => panic!("expected rejection, got {other:?}"),
    }
}

#[tokio::test]
async fn handler_errors_are_normalized_not_rejections() {
    let router = Router::new(registry());
    match router.route(req("1", "explode", "{}")).await {
        Route::Executed(out) => {
            assert!(!out.ok);
            assert!(out.value["error"].as_str().unwrap().contains("exploded"));
        }
        other => panic!("expected normalized failure, got {other:?}"),
    }
}

#[tokio::test]
async fn timeouts_bounded_the_execution() {
    let router = Router::new(registry());
    let started = std::time::Instant::now();
    match router.route(req("1", "slow", "{}")).await {
        Route::Executed(out) => {
            assert!(!out.ok);
            assert!(out.value["error"].as_str().unwrap().contains("timed out"));
        }
        other => panic!("expected timed-out execution, got {other:?}"),
    }
    assert!(started.elapsed() < Duration::from_secs(2), "timeout must cut the wait short");
}

#[tokio::test]
async fn string_constraints_enforced() {
    let router = Router::new(registry());
    match router.route(req("1", "echo", r#"{"message": ""}"#)).await {
        Route::Rejected { reason, .. } => assert!(reason.contains("below minimum"), "got: {reason}"),
        other => panic!("expected rejection, got {other:?}"),
    }
}
