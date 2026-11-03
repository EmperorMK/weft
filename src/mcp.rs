//! MCP (Model Context Protocol) server over Streamable HTTP.
//!
//! Exposes weft's tool registry to any MCP-speaking client (a harness, an
//! IDE, a CLI) at `POST /mcp`. Stateless: no session tracking, notifications
//! answered with 202 Accepted. The protocol version is negotiated in the
//! initialize handshake.

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{json, Value};

use crate::tools::{Route, Router as ToolRouter, ToolCallRequest};

const PARSE_ERROR: i64 = -32700;
const INVALID_REQUEST: i64 = -32600;
const METHOD_NOT_FOUND: i64 = -32601;

/// Protocol versions we speak, oldest first; the last entry is what we
/// answer with when a client asks for something we do not know.
pub const SUPPORTED_VERSIONS: [&str; 3] = ["2024-11-05", "2025-03-26", "2025-06-18"];
pub const LATEST_VERSION: &str = "2025-06-18";

#[derive(Clone)]
pub struct McpState {
    pub tool_router: Arc<ToolRouter>,
    pub server_name: String,
    pub server_version: String,
}

pub fn router(state: McpState) -> Router {
    Router::new()
        .route(
            "/mcp",
            post(handle_post).get(handle_get).delete(handle_delete),
        )
        .with_state(state)
}

/// No server-initiated SSE stream: this is a request/response server.
async fn handle_get() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        "SSE stream not supported; use POST /mcp",
    )
        .into_response()
}

async fn handle_delete() -> Response {
    (
        StatusCode::METHOD_NOT_ALLOWED,
        "stateless server: no session to close",
    )
        .into_response()
}

async fn handle_post(State(state): State<McpState>, body: String) -> Response {
    let req: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(_) => {
            return ok_json(error_response(Value::Null, PARSE_ERROR, "parse error".into()))
        }
    };

    if req.is_array() {
        return ok_json(error_response(
            Value::Null,
            INVALID_REQUEST,
            "batch requests are not supported".into(),
        ));
    }
    if !req.is_object() {
        return ok_json(error_response(
            Value::Null,
            INVALID_REQUEST,
            "request must be a JSON object".into(),
        ));
    }

    match dispatch(&state, &req).await {
        Dispatch::None => StatusCode::ACCEPTED.into_response(),
        Dispatch::Reply(v) => ok_json(v),
        Dispatch::Error(id, code, msg) => ok_json(error_response(id, code, msg)),
    }
}

enum Dispatch {
    /// Notification: acknowledge without a JSON-RPC response.
    None,
    Reply(Value),
    Error(Value, i64, String),
}

async fn dispatch(state: &McpState, req: &Value) -> Dispatch {
    let id = req.get("id").cloned().unwrap_or(Value::Null);
    let method = match req.get("method").and_then(Value::as_str) {
        Some(m) => m.to_string(),
        None => return Dispatch::Error(id, INVALID_REQUEST, "missing method".into()),
    };

    // Notifications carry no id and expect no response, whatever they claim
    // to be; requests whose method lives in the notifications namespace are
    // treated as notifications too.
    if req.get("id").is_none() || method.starts_with("notifications/") {
        return Dispatch::None;
    }

    match method.as_str() {
        "initialize" => Dispatch::Reply(initialize(state, &id, req)),
        "ping" => Dispatch::Reply(reply(id, json!({}))),
        "tools/list" => Dispatch::Reply(reply(id, json!({ "tools": tool_list(state) }))),
        "tools/call" => {
            tool_call(state, &id, req.get("params").unwrap_or(&Value::Null)).await
        }
        _ => Dispatch::Error(
            id,
            METHOD_NOT_FOUND,
            format!("method not found: {method}"),
        ),
    }
}

fn initialize(state: &McpState, id: &Value, req: &Value) -> Value {
    let requested = req.pointer("/params/protocolVersion").and_then(Value::as_str);
    let version = match requested {
        Some(v) if SUPPORTED_VERSIONS.contains(&v) => v.to_string(),
        _ => LATEST_VERSION.to_string(),
    };
    reply(
        id.clone(),
        json!({
            "protocolVersion": version,
            "capabilities": { "tools": { "listChanged": false } },
            "serverInfo": {
                "name": state.server_name,
                "version": state.server_version,
            },
            "instructions": "weft: a durable task queue and strict tool router for AI agents. Tools include queue operations (enqueue_task, get_task, list_tasks, get_task_events) plus every tool registered in the weft registry.",
        }),
    )
}

fn tool_list(state: &McpState) -> Vec<Value> {
    state
        .tool_router
        .tools()
        .iter()
        .map(|t| {
            json!({
                "name": t.name,
                "description": t.description,
                "inputSchema": t.schema,
            })
        })
        .collect()
}

/// Tool execution errors surface as `isError: true` inside a normal result,
/// never as a protocol error: a bad call is a tool problem, not a transport
/// one.
async fn tool_call(state: &McpState, id: &Value, params: &Value) -> Dispatch {
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return Dispatch::Error(
            id.clone(),
            INVALID_REQUEST,
            "tools/call requires a tool name".into(),
        );
    };
    let args = params.get("arguments").cloned().unwrap_or(json!({}));
    if !args.is_object() {
        return Dispatch::Error(
            id.clone(),
            INVALID_REQUEST,
            "arguments must be a JSON object".into(),
        );
    }

    let req = ToolCallRequest {
        id: uuid::Uuid::new_v4().to_string(),
        name: name.to_string(),
        arguments: args.to_string(),
    };
    let (text, is_error) = match state.tool_router.route(req).await {
        Route::Executed(outcome) => (outcome.value.to_string(), !outcome.ok),
        Route::Rejected { reason, .. } => (reason, true),
    };
    Dispatch::Reply(reply(
        id.clone(),
        json!({
            "content": [{ "type": "text", "text": text }],
            "isError": is_error,
        }),
    ))
}

fn reply(id: Value, result: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "result": result })
}

fn error_response(id: Value, code: i64, message: String) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
}

fn ok_json(v: Value) -> Response {
    (StatusCode::OK, Json(v)).into_response()
}
