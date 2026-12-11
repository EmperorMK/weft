# Weft

<p align="center">
  <img src="weft-logo.svg" alt="Weft" width="180">
</p>

<p align="center">
  The threads a weaver runs across the warp under tension are the weft.<br>
  In Weft, every agent task is a thread; Weft is the loom that holds them under load and weaves them into one fabric.
</p>

<p align="center">
  An async AI agent execution engine in Rust (Tokio + Axum + SQLite) with lease-based crash recovery, strict schema-checked tool routing, live SSE event streams, and a stateless MCP HTTP server.
</p>

---

## Contents

- [Architecture](#architecture)
- [Running & Configuration](#running--configuration)
- [HTTP API](#http-api)
- [Agent Loop & LLM Providers](#agent-loop--llm-providers)
- [Strict Tool Router & Schema Validator](#strict-tool-router--schema-validator)
- [MCP Server (Streamable HTTP)](#mcp-server-streamable-http)
- [Queue, Leases & Events](#queue-leases--events)
- [Rust Library Usage](#rust-library-usage)
- [Testing & Benchmarks](#testing--benchmarks)

---

## Architecture

```mermaid
flowchart TD
    A[Client / Harness] --> B[Axum HTTP API & /mcp]
    B --> C[(SQLite Task Queue - WAL)]
    B --> H[Strict Tool Router]
    C --> E[Tokio Worker Pool]
    E --> F[Agent Execution Loop]
    F --> G[LlmProvider]
    F --> H
    F --> I[(SQLite Event Store)]
    I --> J[SSE Event Stream]
    J --> A
```

<br>

- **Persistent Queue** (`src/queue.rs`)
  - SQLite in `WAL` mode (`synchronous = NORMAL`) with `BEGIN IMMEDIATE` atomic lease claiming so two workers never take the same task.
  - Crashed workers leave leases expired; `recover_stale()` returns expired `running` tasks to `pending` at startup and every 30 seconds.

- **Worker Pool & Agent Loop** (`src/worker.rs`, `src/agent.rs`, `src/llm.rs`)
  - `N` Tokio workers poll the queue, run `AgentLoop` against an `LlmProvider` (`OpenAiProvider` or `MockProvider`), and mark tasks `done`, `pending` (retry), or `dead`.

- **Strict Tool Router** (`src/tools/mod.rs`, `src/tools/schema.rs`)
  - Parses raw JSON arguments, validates against a strict JSON Schema subset (`additionalProperties` defaults to `false`), checks permissions, and runs handlers under `tokio::time::timeout`.
  - No handler ever receives unparsed or unvalidated arguments.

- **Event Store & SSE** (`src/events.rs`, `src/api.rs`)
  - Persists every lifecycle step in `<WEFT_DB>.events` and pushes live events to a `tokio::sync::broadcast` channel (capacity `1024`) backing SSE.

- **Stateless MCP Server** (`src/mcp.rs`)
  - Exposes the unified tool registry (built-in tools plus queue tools) over `POST /mcp` using JSON-RPC 2.0.

---

## Running & Configuration

Requires Rust (`edition = "2021"`).

```bash
cargo run --release
```

### Environment Variables

| Variable | Default | Description |
|---|---|---|
| `WEFT_DB` | `weft.db` | SQLite queue path (event store opens at `<WEFT_DB>.events`) |
| `WEFT_ADDR` | `0.0.0.0:8080` | TCP bind address for HTTP API and `/mcp` |
| `WEFT_WORKERS` | `4` | Number of concurrent Tokio worker tasks |
| `WEFT_LEASE_SECS` | `300` | Task claim lease duration in seconds |
| `WEFT_MAX_ATTEMPTS` | `3` | Maximum attempts before a failing task becomes `dead` |
| `WEFT_LLM_ENDPOINT` | `https://api.openai.com/v1` | OpenAI-compatible base URL (`/chat/completions`) |
| `WEFT_LLM_MODEL` | `gpt-4o-mini` | Model identifier sent to the provider |
| `WEFT_LLM_API_KEY` | `""` | Bearer token for the LLM provider |
| `RUST_LOG` | `info,weft=debug` | `tracing_subscriber` filter directive |

---

## HTTP API

| Method | Path | Request / Behavior | Response |
|---|---|---|---|
| `GET` | `/healthz` | Liveness check | `200 OK` (`ok`) |
| `POST` | `/v1/tasks` | Enqueue `{ "prompt": "..." }` and record `task_enqueued` | `202 Accepted` (`{ "task_id": "..." }`) |
| `GET` | `/v1/tasks` | List up to 100 newest tasks | `200 OK` (`{ "tasks": [...] }`) |
| `GET` | `/v1/tasks/:id` | Fetch single task status, attempts, and `result` | `200 OK` or `404` (`{ "error": "task not found" }`) |
| `GET` | `/v1/tasks/:id/events` | Stream live events for `:id` as Server-Sent Events | `text/event-stream` with keep-alive |

---

## Agent Loop & LLM Providers

`AgentLoop` (`src/agent.rs`) drives the conversation turn loop:

```text
system + user prompt -> LlmProvider::turn()
  -> no tool_calls: complete run with final message
  -> tool_calls: dispatch each through Router
       -> Route::Executed: feed result (ok or error) back as tool message
       -> Route::Rejected: increment invalid count, feed repair hint back
```

<br>

### `AgentConfig` Defaults

| Field | Default | Meaning |
|---|---|---|
| `max_iterations` | `24` | Max model turns before returning `RunStatus::MaxIterations` |
| `max_invalid` | `3` | Consecutive/total invalid tool-call rejections before `WeftError::InvalidLimitExceeded` |

<br>

### Providers (`src/llm.rs`)

- **`OpenAiProvider`**: Posts `{ model, messages, tools }` with Bearer auth to `<endpoint>/chat/completions`.
- **`MockProvider`**: Replays scripted `LlmTurn` responses in order and repeats the final turn once exhausted, for deterministic testing.

---

## Strict Tool Router & Schema Validator

Every tool call arrives with `arguments` as a raw `String` and passes through:

```text
registry lookup -> Permission::Allow check -> JSON parse -> JSON object check -> schema::validate -> timeout(tool.timeout)
```

<br>

### Outcomes

- **`Route::Rejected`**: Unknown tool, `Permission::Deny`, malformed JSON, non-object JSON, or schema violation. Increments the agent's invalid-response counter and triggers a repair hint.
- **`Route::Executed(ToolOutcome)`**: Validated calls executed under `tokio::time::timeout`. Handler errors and timeouts normalize to `ok: false` so a failing tool does not terminate the run.

<br>

### Supported Schema Subset (`src/tools/schema.rs`)

| Keyword | Behavior |
|---|---|
| `type` | `object`, `array`, `string`, `number`, `integer` (rejects floats), `boolean`, `null` |
| `properties` / `required` | Validates declared fields and enforces missing required properties |
| `additionalProperties` | **Defaults to `false`**; undeclared keys are rejected unless explicitly set `true` |
| `enum` | Rejects values not present in the allowed JSON array |
| `minLength` / `maxLength` | Checked against Unicode scalar count (`chars().count()`) |
| `minimum` / `maximum` | Numeric lower and upper bounds |
| `items` / `minItems` | Recursively validates array elements and minimum item count |

<br>

### Built-in Registered Tools

| Tool | Parameters | Description |
|---|---|---|
| `echo` | `message` (`string`, minLength `1`, required) | Echoes arguments back (smoke tests / benchmarks) |
| `enqueue_task` | `prompt` (`string`, required) | Enqueues a prompt and returns `{ task_id, prompt_len }` |
| `get_task` | `task_id` (`string`, required) | Fetches task status, attempts, timestamps, and `result` |
| `list_tasks` | `limit` (`integer`, `1..=500`, default `50`) | Lists recent tasks, newest first |
| `get_task_events` | `task_id` (`string`, required) | Returns all persisted events for `task_id` in sequence order |

---

## MCP Server (Streamable HTTP)

Point any MCP-compatible HTTP client (Goose, OpenCode, Codex, Claude Code, IDEs) at `/mcp`:

```json
{
  "mcpServers": {
    "weft": { "url": "http://localhost:8080/mcp" }
  }
}
```

### Transport & Protocol Behavior (`src/mcp.rs`)

| Aspect | Behavior |
|---|---|
| **Endpoint** | `POST /mcp` (stateless JSON-RPC 2.0); `GET /mcp` and `DELETE /mcp` return `405 Method Not Allowed` |
| **Protocol Versions** | Negotiates `2024-11-05`, `2025-03-26`, `2025-06-18`; unknown versions fall back to `2025-06-18` |
| **Methods** | `initialize`, `ping`, `tools/list`, `tools/call`, and `notifications/*` (`202 Accepted` with empty body) |
| **Tool Execution** | `tools/call` routes through the same `Router`; rejections and handler failures return `isError: true` in the tool result |
| **JSON-RPC Errors** | Parse error (`-32700`), non-object or batch array (`-32600`), unknown method (`-32601`) |

---

## Queue, Leases & Events

### Task Lifecycle (`src/queue.rs`)

- **`pending`**: Waiting to be claimed by a worker.
- **`running`**: Claimed inside a `BEGIN IMMEDIATE` transaction with `lease_expires_at = now + lease_secs * 1000`.
- **`done`**: Completed by `AgentLoop`; stores summary JSON in `result`.
- **`dead`**: Parked after `attempts >= max_attempts` on failure.

<br>

### Recorded Event Kinds (`src/events.rs`)

`task_enqueued`, `task_claimed`, `run_started`, `iteration_started`, `tool_dispatched`, `tool_completed`, `tool_failed`, `tool_rejected`, `run_completed`, `run_failed`.

---

## Rust Library Usage

Weft exports its building blocks from `src/lib.rs` (`agent`, `api`, `error`, `events`, `llm`, `mcp`, `queue`, `tools`, `worker`) so you can register custom typed tools with `schemars` or swap `LlmProvider`:

```rust
use std::sync::Arc;
use std::time::Duration;
use schemars::JsonSchema;
use serde::Deserialize;
use weft::tools::{Permission, Registry, Router, Tool, ToolHandler};

#[derive(JsonSchema, Deserialize)]
struct AddArgs {
    a: i64,
    b: i64,
}

struct Add;

#[async_trait::async_trait]
impl ToolHandler for Add {
    async fn call(&self, args: serde_json::Value) -> weft::error::Result<serde_json::Value> {
        let parsed: AddArgs = serde_json::from_value(args).unwrap();
        Ok(serde_json::json!({ "sum": parsed.a + parsed.b }))
    }
}

fn build_router() -> Router {
    let mut reg = Registry::new();
    reg.register(Tool {
        name: "add".into(),
        description: "Add two integers.".into(),
        schema: serde_json::to_value(schemars::schema_for!(AddArgs)).unwrap(),
        handler: Arc::new(Add),
        permission: Permission::Allow,
        timeout: Duration::from_secs(5),
    });
    Router::new(Arc::new(reg))
}
```

### Error Types (`src/error.rs`)

`WeftError`: `MalformedJson`, `Validation`, `UnknownTool`, `PermissionDenied`, `Timeout { tool, timeout_secs }`, `InvalidLimitExceeded { max }`, `Llm`, `Queue`, `Io`.

---

## Testing & Benchmarks

```bash
cargo test
cargo bench
```

| Suite | Coverage |
|---|---|
| `tests/tool_router.rs` | Malformed JSON, missing/extra properties, invalid types, unknown tools, permission denial, timeouts, string bounds |
| `tests/agent_loop.rs` | Multi-turn completion, repair after invalid tool call, termination at `max_invalid`, unknown tool counting, resilient handler errors |
| `tests/queue_recovery.rs` | Enqueue/claim roundtrip, concurrent no-double-claim, retry-to-`dead`, stale-lease recovery, healthy lease preservation |
| `tests/mcp_server.rs` | `initialize` version negotiation, `tools/list`, `tools/call` validation/permissions, queue roundtrip via MCP, protocol error codes, `202` notifications, `405` on `GET` |
| `tests/property_schema.rs` | `proptest` fuzzing of arbitrary JSON against `schemars`-generated `PairArgs` schema |
| `benches/dispatch.rs` | Criterion latency benchmarks for `dispatch_valid_call` and `dispatch_rejected_malformed` |
