use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;
use weft::events::EventStore;
use weft::mcp::{self, McpState};
use weft::queue::Queue;
use weft::tools::{queue_tools, Permission, Registry, Router, Tool, ToolHandler};

struct Echo;

#[async_trait::async_trait]
impl ToolHandler for Echo {
    async fn call(&self, args: Value) -> weft::error::Result<Value> {
        Ok(args)
    }
}

struct Deny;

#[async_trait::async_trait]
impl ToolHandler for Deny {
    async fn call(&self, _args: Value) -> weft::error::Result<Value> {
        Ok(json!({ "never": "reached" }))
    }
}

fn app() -> axum::Router {
    let base = std::env::temp_dir().join(format!(
        "weft-mcp-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let queue = Arc::new(Queue::open(base.to_str().unwrap(), 300, 3).unwrap());
    let events =
        Arc::new(EventStore::open(&format!("{}.events", base.to_str().unwrap())).unwrap());

    let mut reg = Registry::new();
    reg.register(Tool {
        name: "echo".into(),
        description: "Echoes its arguments back.".into(),
        schema: json!({ "type": "object", "properties": { "message": { "type": "string" } }, "required": ["message"] }),
        handler: Arc::new(Echo),
        permission: Permission::Allow,
        timeout: Duration::from_secs(5),
    });
    reg.register(Tool {
        name: "blocked".into(),
        description: "Permission-denied on purpose.".into(),
        schema: json!({ "type": "object" }),
        handler: Arc::new(Deny),
        permission: Permission::Deny,
        timeout: Duration::from_secs(5),
    });
    queue_tools::register(Arc::clone(&queue), Arc::clone(&events), &mut reg);

    let tool_router = Arc::new(Router::new(Arc::new(reg)));
    mcp::router(McpState {
        tool_router,
        server_name: "weft".into(),
        server_version: "test".into(),
    })
}

fn rpc(id: i64, method: &str, params: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
}

async fn post(app: axum::Router, body: Value) -> (StatusCode, Value) {
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status();
    let bytes = BodyExt::collect(res.into_body()).await.unwrap().to_bytes();
    let v = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, v)
}

async fn post_raw(app: axum::Router, body: &str) -> (StatusCode, Value) {
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status();
    let bytes = BodyExt::collect(res.into_body()).await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

/// Reads the JSON payload out of a tools/call result's text content.
fn payload(res: &Value) -> Value {
    serde_json::from_str(res["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
}

#[tokio::test]
async fn initialize_handshake() {
    let (status, res) = post(
        app(),
        rpc(
            1,
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": { "name": "test", "version": "0" }
            }),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["jsonrpc"], "2.0");
    assert_eq!(res["id"], 1);
    assert_eq!(res["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(res["result"]["serverInfo"]["name"], "weft");
    assert!(res["result"]["capabilities"]["tools"].is_object());
}

#[tokio::test]
async fn version_negotiation() {
    // A version we know is echoed back verbatim.
    let (_, res) = post(
        app(),
        rpc(1, "initialize", json!({ "protocolVersion": "2024-11-05" })),
    )
    .await;
    assert_eq!(res["result"]["protocolVersion"], "2024-11-05");

    // A version we have never heard of gets our latest.
    let (_, res) = post(
        app(),
        rpc(2, "initialize", json!({ "protocolVersion": "1999-01-01" })),
    )
    .await;
    assert_eq!(res["result"]["protocolVersion"], mcp::LATEST_VERSION);
}

#[tokio::test]
async fn tools_list_exposes_registry_and_queue() {
    let (_, res) = post(app(), rpc(3, "tools/list", json!({}))).await;
    let tools = res["result"]["tools"].as_array().unwrap();
    let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    for expected in [
        "echo",
        "blocked",
        "enqueue_task",
        "get_task",
        "list_tasks",
        "get_task_events",
    ] {
        assert!(names.contains(&expected), "missing tool {expected}");
    }
    assert!(
        tools.iter().all(|t| t["inputSchema"].is_object()),
        "every tool must carry an inputSchema"
    );
}

#[tokio::test]
async fn tool_call_echo() {
    let (_, res) = post(
        app(),
        rpc(
            4,
            "tools/call",
            json!({ "name": "echo", "arguments": { "message": "hi" } }),
        ),
    )
    .await;
    assert_eq!(res["result"]["isError"], false);
    assert_eq!(payload(&res), json!({ "message": "hi" }));
}

#[tokio::test]
async fn tool_call_failures_are_tool_errors_not_protocol_errors() {
    let app = app();
    // Unknown tool.
    let (_, res) = post(
        app.clone(),
        rpc(5, "tools/call", json!({ "name": "nope", "arguments": {} })),
    )
    .await;
    assert_eq!(res["result"]["isError"], true);
    assert!(res.get("error").is_none());

    // Schema violation (missing required field).
    let (_, res) = post(
        app.clone(),
        rpc(6, "tools/call", json!({ "name": "echo", "arguments": {} })),
    )
    .await;
    assert_eq!(res["result"]["isError"], true);

    // Permission denial never reaches the handler.
    let (_, res) = post(
        app,
        rpc(7, "tools/call", json!({ "name": "blocked", "arguments": {} })),
    )
    .await;
    assert_eq!(res["result"]["isError"], true);
    let text = res["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("permission denied"));
}

#[tokio::test]
async fn queue_roundtrip_through_mcp() {
    let app = app();
    let (_, res) = post(
        app.clone(),
        rpc(
            8,
            "tools/call",
            json!({ "name": "enqueue_task", "arguments": { "prompt": "hello" } }),
        ),
    )
    .await;
    assert_eq!(res["result"]["isError"], false);
    let task_id = payload(&res)["task_id"].as_str().unwrap().to_string();

    let (_, res) = post(
        app.clone(),
        rpc(
            9,
            "tools/call",
            json!({ "name": "get_task", "arguments": { "task_id": task_id } }),
        ),
    )
    .await;
    assert_eq!(res["result"]["isError"], false);
    let task = payload(&res);
    assert_eq!(task["status"], "pending");
    assert_eq!(task["attempts"], 0);

    // Empty prompt is rejected by the queue tool itself.
    let (_, res) = post(
        app,
        rpc(
            10,
            "tools/call",
            json!({ "name": "enqueue_task", "arguments": { "prompt": "   " } }),
        ),
    )
    .await;
    assert_eq!(res["result"]["isError"], true);
}

#[tokio::test]
async fn unknown_method_is_method_not_found() {
    let (_, res) = post(app(), rpc(11, "resources/list", json!({}))).await;
    assert_eq!(res["error"]["code"], -32601);
    assert_eq!(res["id"], 11);
}

#[tokio::test]
async fn malformed_json_is_parse_error() {
    let (status, res) = post_raw(app(), "this is not json").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(res["error"]["code"], -32700);
    assert!(res["id"].is_null());
}

#[tokio::test]
async fn batch_requests_are_rejected() {
    let (_, res) = post(
        app(),
        json!([rpc(1, "ping", json!({})), rpc(2, "ping", json!({}))]),
    )
    .await;
    assert_eq!(res["error"]["code"], -32600);
}

#[tokio::test]
async fn notification_gets_202_and_no_body() {
    let res = app()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::ACCEPTED);
    let bytes = BodyExt::collect(res.into_body()).await.unwrap().to_bytes();
    assert!(bytes.is_empty());
}

#[tokio::test]
async fn ping_and_get_are_shape_checks() {
    let (_, res) = post(app(), rpc(12, "ping", json!({}))).await;
    assert_eq!(res["result"], json!({}));

    // GET is explicitly refused: this server has no SSE stream.
    let res = app()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/mcp")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);
}
