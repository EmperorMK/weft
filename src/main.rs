use std::sync::Arc;
use std::time::Duration;

use tracing::info;

use weft::agent::{AgentConfig, AgentLoop};
use weft::api::{router, AppState};
use weft::events::EventStore;
use weft::mcp;
use weft::queue::Queue;
use weft::tools::{queue_tools, Permission, Registry, Router, Tool, ToolHandler};
use weft::worker::WorkerPool;
use weft::{agent, api, error, events, llm, queue, tools, worker};

/// Built-in demo tool: harmless, useful for smoke tests and benchmarks.
#[derive(Default)]
struct Echo;

#[async_trait::async_trait]
impl ToolHandler for Echo {
    async fn call(&self, args: serde_json::Value) -> error::Result<serde_json::Value> {
        Ok(args)
    }
}

fn default_registry() -> Registry {
    let mut reg = Registry::new();
    reg.register(Tool {
        name: "echo".into(),
        description: "Echoes its arguments back.".into(),
        schema: serde_json::json!({
            "type": "object",
            "properties": {
                "message": { "type": "string", "minLength": 1 }
            },
            "required": ["message"]
        }),
        handler: Arc::new(Echo),
        permission: Permission::Allow,
        timeout: Duration::from_secs(10),
    });
    reg
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,weft=debug".into()),
        )
        .init();

    let db_path = std::env::var("WEFT_DB").unwrap_or_else(|_| "weft.db".into());
    let addr = std::env::var("WEFT_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let workers: usize = std::env::var("WEFT_WORKERS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    let lease_secs: i64 = std::env::var("WEFT_LEASE_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let max_attempts: u32 = std::env::var("WEFT_MAX_ATTEMPTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3);
    let api_key = std::env::var("WEFT_LLM_API_KEY").unwrap_or_default();
    let model = std::env::var("WEFT_LLM_MODEL").unwrap_or_else(|_| "gpt-4o-mini".into());
    let endpoint =
        std::env::var("WEFT_LLM_ENDPOINT").unwrap_or_else(|_| "https://api.openai.com/v1".into());

    let queue = Arc::new(Queue::open(&db_path, lease_secs, max_attempts)?);
    let events = Arc::new(EventStore::open(&format!("{db_path}.events"))?);

    let recovered = {
        let q = Arc::clone(&queue);
        tokio::task::spawn_blocking(move || q.recover_stale()).await??
    };
    if recovered > 0 {
        info!("recovered {recovered} stale task(s) whose lease expired; back to pending");
    }

    // The registry is one surface for everything MCP clients and agent runs
    // can touch: demo tools, queue operations, anything registered here.
    let mut registry = default_registry();
    queue_tools::register(Arc::clone(&queue), Arc::clone(&events), &mut registry);
    let registry = Arc::new(registry);

    let tool_router = Arc::new(Router::new(Arc::clone(&registry)));
    let provider: Arc<dyn llm::LlmProvider> = Arc::new(llm::OpenAiProvider::new(
        endpoint,
        model,
        api_key,
        registry.definitions(),
    ));
    let agent = Arc::new(AgentLoop::new(
        provider,
        Arc::clone(&tool_router),
        AgentConfig::default(),
        Arc::clone(&events),
    ));

    let pool = WorkerPool::new(Arc::clone(&queue), agent, Arc::clone(&events), workers);
    for handle in pool.spawn() {
        tokio::spawn(async move {
            let _ = handle.await;
        });
    }
    // Periodic stale-lease sweep while running.
    {
        let q = Arc::clone(&queue);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                match tokio::task::spawn_blocking({
                    let q = Arc::clone(&q);
                    move || q.recover_stale()
                })
                .await
                {
                    Ok(Ok(n)) if n > 0 => info!("recovered {n} stale task(s) mid-flight"),
                    Ok(Err(e)) => tracing::warn!("recovery sweep failed: {e}"),
                    _ => {}
                }
            }
        });
    }

    let state = AppState { queue, events };
    let mcp_state = mcp::McpState {
        tool_router: Arc::clone(&tool_router),
        server_name: "weft".into(),
        server_version: env!("CARGO_PKG_VERSION").into(),
    };
    let app = router(state).merge(mcp::router(mcp_state));
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    info!("weft listening on {addr} (HTTP API + MCP at /mcp)");
    axum::serve(listener, app).await?;
    Ok(())
}
