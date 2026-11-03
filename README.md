# Weft

The threads a weaver runs across the warp under tension are the weft. In Weft, every agent task is a thread; Weft is the loom that holds them under load and weaves them into one fabric.

Weft is a production-oriented asynchronous execution engine for AI agents, written in Rust on Tokio + Axum.

## Architecture

```mermaid
flowchart TD
    A[Client] --> B[Axum HTTP API]
    B --> C[Task Manager]
    C --> D[(SQLite Persistent Queue)]
    D --> E[Worker Pool - Tokio]
    E --> F[Agent Execution Loop]
    F --> G[LLM Provider]
    F --> H[Strict Tool Router]
    F --> I[Event Store]
    I --> J[SSE Event Stream]
    J --> A
```

- **MCP server (Axum)**: `POST /mcp` speaks the Model Context Protocol over Streamable HTTP, stateless. Any MCP-speaking harness or client sees weft's queue and registry as native tools.
- **HTTP API (Axum)**: `POST /v1/tasks` to enqueue, `GET /v1/tasks` / `GET /v1/tasks/:id` to inspect, `GET /v1/tasks/:id/events` for a live SSE stream, `GET /healthz`.
- **Persistent queue (SQLite, WAL)**: atomic lease-based claims (`BEGIN IMMEDIATE`, so two workers never take one task), bounded retries, and a `dead` state for tasks that exhaust theirs.
- **Recovery semantics**: a claimed task holds a lease with an expiry. A process that dies mid-tool-call leaves the task `running` past its lease; `recover_stale()` returns it to `pending` at startup and on a 30-second sweep, so work is retried, not lost.
- **Worker pool**: N Tokio workers claim, execute, and report.
- **Agent execution loop**: model turn -> tool calls -> strict router -> normalized results -> repeat until a no-tool final answer, bounded by max iterations.
- **Strict tool router**: lookup -> permission check -> JSON parse -> schema validation -> timeout-bounded execution. Handlers never see unvalidated arguments.
- **Event store**: append-only per-task event log (SQLite) plus a live broadcast channel feeding SSE.
- **LLM provider**: a trait with a deterministic `MockProvider` for tests and a minimal OpenAI-compatible client.

## The strict tool router (project 2, as a module of project 1)

```
LLM tool call -> JSON parse -> registry lookup -> schema validation
    -> invalid: structured rejection -> LLM repair round
    -> valid: permission check -> timeout-bounded handler -> normalized result
```

- `arguments` stays a raw string until the router parses it: malformed JSON is caught here, never by the handler.
- Object schemas default `additionalProperties: false`: extra arguments are rejected, not passed through.
- Rejections produce a structured reason with a repair hint fed back to the model; **repeated invalid responses terminate the run** (`max_invalid`, default 3).
- Handler failures and timeouts are normalized to `ok: false` results, so one failing tool does not kill the run while one lying model does.
- Schemas are generated from typed Rust structs with `schemars` (`#[derive(JsonSchema, Deserialize)]`).

## MCP server (run level 3: plug and play)

The path from glue work to plug and play. Weft speaks MCP so harnesses do not
need a bespoke adapter each: any MCP-capable client (Goose, OpenCode, Codex,
Claude Code, IDEs, CLIs) points at weft and gets the whole surface.

```sh
# in any harness config that takes MCP servers over HTTP:
{ "mcpServers": { "weft": { "url": "http://localhost:8080/mcp" } } }
```

- **Endpoint**: `POST /mcp`, JSON-RPC 2.0 over Streamable HTTP, stateless (no
  session id required; notifications answer 202 with no body). `GET /mcp`
  answers 405: no server-initiated SSE stream.
- **Version negotiation**: speaks `2024-11-05`, `2025-03-26`, `2025-06-18`;
  an unknown requested version is answered with the latest.
- **What it exposes**: `tools/list` renders every registered tool (queue
  operations plus registry tools) with its input schema; `tools/call` routes
  through the strict tool router, so schema validation, permission checks and
  timeouts apply to MCP calls exactly as they do to agent runs.
- **Error shape**: tool failures come back as `isError: true` inside a normal
  result; protocol problems (unknown method -32601, malformed JSON -32700,
  batches -32600) are JSON-RPC errors. Batching is rejected: the 2025-06-18
  spec removed it.
- **Queue tools**: `enqueue_task`, `get_task`, `list_tasks`, `get_task_events`
  turn weft into a durable backend any harness can drive: enqueue, poll,
  read the event log.

## Testing (phase 6)

- **Router adversarial suite** (`tests/tool_router.rs`): malformed JSON, missing arguments, extra arguments, invalid types (string-for-int, float-for-int, array, null), unknown tools, permission violations, timeout handling, string constraints.
- **Agent loop** (`tests/agent_loop.rs`): happy path, repair-after-one-invalid, termination after the invalid limit, unknown tool counting as invalid, handler failure not killing the run.
- **Queue and recovery** (`tests/queue_recovery.rs`): roundtrip, no double-claim under concurrency, retry-until-dead, stale-lease recovery, healthy leases untouched.
- **MCP server** (`tests/mcp_server.rs`): initialize handshake and version negotiation, tools/list shape, tools/call through the router (success, unknown tool, schema violation, permission denial as `isError`), queue roundtrip via MCP, unknown method, parse error, batch rejection, notification 202, GET refusal.
- **Property tests** (`tests/property_schema.rs`): `proptest` partitions arbitrary JSON against a schema generated from `PairArgs` -- valid pairs accepted, malformed objects and non-objects always rejected.
- **Benchmarks** (`benches/dispatch.rs`): Criterion dispatch latency for valid calls and rejected malformed input.

```sh
cargo test
cargo bench
```

## Running

```sh
cargo run --release
# env: WEFT_DB (default weft.db), WEFT_ADDR (default 0.0.0.0:8080),
#      WEFT_WORKERS (4), WEFT_LEASE_SECS (300), WEFT_MAX_ATTEMPTS (3),
#      WEFT_LLM_ENDPOINT, WEFT_LLM_MODEL, WEFT_LLM_API_KEY
```

## Definition of done

- A tool handler never receives unvalidated arguments: every execution passes through schema validation and authorization.
- Tasks survive process death: leases expire, recovery returns them to the queue.
- Every run is observable: a durable, replayable event stream per task.

## Portfolio evidence

- Validation coverage: the adversarial matrix above, plus property-based schema partitioning.
- Dispatch latency: `cargo bench` reports valid-call and rejection paths.
- Recovery: queue tests demonstrate lease expiry -> reclaim with attempt accounting.

## Status

Phases 1 (engine), 2 (tool router) and the MCP server (run level 3) are implemented and tested. The plan source
jumped from project 2 to phase 6, so phases 3-5 were never specified; recovery
semantics (the core of "production-oriented") were folded into the queue design
here. Open extension points: multi-tenant auth on the API, a distributed queue
backend behind `Queue`, and richer permission policies (scopes per tool).
