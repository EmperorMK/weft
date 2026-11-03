//! Queue-backed tools: weft's durable task queue exposed as ordinary tools
//! through the same strict router as everything else.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::error::{Result, WeftError};
use crate::events::EventStore;
use crate::queue::Queue;
use crate::tools::{Permission, Registry, Tool, ToolHandler};

fn arg_str(args: &Value, key: &str) -> Result<String> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| WeftError::Queue(format!("`{key}` must be a string")))
}

async fn blocking<T, F>(f: F) -> Result<T>
where
    F: FnOnce() -> Result<T> + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| WeftError::Queue(e.to_string()))?
}

struct EnqueueTask {
    queue: Arc<Queue>,
}

#[async_trait]
impl ToolHandler for EnqueueTask {
    async fn call(&self, args: Value) -> Result<Value> {
        let prompt = arg_str(&args, "prompt")?;
        if prompt.trim().is_empty() {
            return Err(WeftError::Queue("`prompt` must not be empty".into()));
        }
        let prompt_len = prompt.len();
        let queue = Arc::clone(&self.queue);
        let id = blocking(move || queue.enqueue(&prompt)).await?;
        Ok(json!({ "task_id": id, "prompt_len": prompt_len }))
    }
}

struct GetTask {
    queue: Arc<Queue>,
}

#[async_trait]
impl ToolHandler for GetTask {
    async fn call(&self, args: Value) -> Result<Value> {
        let id = arg_str(&args, "task_id")?;
        let queue = Arc::clone(&self.queue);
        match blocking(move || queue.get(&id)).await? {
            Some(t) => Ok(json!({
                "id": t.id,
                "status": t.status.as_str(),
                "attempts": t.attempts,
                "result": t.result,
                "created_at": t.created_at,
                "updated_at": t.updated_at,
            })),
            None => Err(WeftError::Queue("task not found".into())),
        }
    }
}

struct ListTasks {
    queue: Arc<Queue>,
}

#[async_trait]
impl ToolHandler for ListTasks {
    async fn call(&self, args: Value) -> Result<Value> {
        let limit = args
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(50)
            .clamp(1, 500) as u32;
        let queue = Arc::clone(&self.queue);
        let tasks = blocking(move || queue.list(limit)).await?;
        let items: Vec<Value> = tasks
            .iter()
            .map(|t| {
                json!({
                    "id": t.id,
                    "status": t.status.as_str(),
                    "attempts": t.attempts,
                    "created_at": t.created_at,
                    "updated_at": t.updated_at,
                })
            })
            .collect();
        Ok(json!({ "tasks": items }))
    }
}

struct GetTaskEvents {
    events: Arc<EventStore>,
}

#[async_trait]
impl ToolHandler for GetTaskEvents {
    async fn call(&self, args: Value) -> Result<Value> {
        let id = arg_str(&args, "task_id")?;
        let events = Arc::clone(&self.events);
        let records = blocking(move || events.for_task(&id)).await?;
        let items: Vec<Value> = records
            .iter()
            .map(|e| json!({ "seq": e.seq, "kind": e.kind, "data": e.data, "at": e.at }))
            .collect();
        Ok(json!({ "events": items }))
    }
}

/// Registers the queue surface as tools. These go through the same router as
/// every other tool, so schema validation, permissions and timeouts apply.
pub fn register(queue: Arc<Queue>, events: Arc<EventStore>, registry: &mut Registry) {
    registry.register(Tool {
        name: "enqueue_task".into(),
        description: "Enqueue a prompt for a weft agent worker to run. Returns the new task id."
            .into(),
        schema: json!({
            "type": "object",
            "properties": { "prompt": { "type": "string" } },
            "required": ["prompt"]
        }),
        handler: Arc::new(EnqueueTask { queue: Arc::clone(&queue) }),
        permission: Permission::Allow,
        timeout: Duration::from_secs(10),
    });

    registry.register(Tool {
        name: "get_task".into(),
        description: "Fetch one weft task by id: status, attempts and result if done.".into(),
        schema: json!({
            "type": "object",
            "properties": { "task_id": { "type": "string" } },
            "required": ["task_id"]
        }),
        handler: Arc::new(GetTask { queue: Arc::clone(&queue) }),
        permission: Permission::Allow,
        timeout: Duration::from_secs(10),
    });

    registry.register(Tool {
        name: "list_tasks".into(),
        description: "List recent weft tasks, newest first. Optional `limit`, default 50.".into(),
        schema: json!({
            "type": "object",
            "properties": { "limit": { "type": "integer", "minimum": 1, "maximum": 500 } }
        }),
        handler: Arc::new(ListTasks { queue: Arc::clone(&queue) }),
        permission: Permission::Allow,
        timeout: Duration::from_secs(10),
    });

    registry.register(Tool {
        name: "get_task_events".into(),
        description: "Read a weft task's event history: every recorded step in order.".into(),
        schema: json!({
            "type": "object",
            "properties": { "task_id": { "type": "string" } },
            "required": ["task_id"]
        }),
        handler: Arc::new(GetTaskEvents { events: Arc::clone(&events) }),
        permission: Permission::Allow,
        timeout: Duration::from_secs(10),
    });
}
