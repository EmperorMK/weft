use std::sync::Arc;
use std::time::Duration;

use criterion::{criterion_group, criterion_main, Criterion};
use serde_json::json;
use weft::tools::{Permission, Registry, Router, Tool, ToolCallRequest, ToolHandler};

struct Echo;

#[async_trait::async_trait]
impl ToolHandler for Echo {
    async fn call(&self, args: serde_json::Value) -> weft::error::Result<serde_json::Value> {
        Ok(args)
    }
}

fn bench_router() -> Router {
    let mut reg = Registry::new();
    reg.register(Tool {
        name: "echo".into(),
        description: "echo".into(),
        schema: json!({
            "type": "object",
            "properties": { "message": { "type": "string" } },
            "required": ["message"]
        }),
        handler: Arc::new(Echo),
        permission: Permission::Allow,
        timeout: Duration::from_secs(5),
    });
    Router::new(Arc::new(reg))
}

fn bench(c: &mut Criterion) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let router = Arc::new(bench_router());
    c.bench_function("dispatch_valid_call", |b| {
        b.to_async(&rt).iter(|| {
            let router = Arc::clone(&router);
            async move {
                router
                    .route(ToolCallRequest {
                        id: "b1".into(),
                        name: "echo".into(),
                        arguments: r#"{"message": "hello"}"#.into(),
                    })
                    .await
            }
        })
    });
    c.bench_function("dispatch_rejected_malformed", |b| {
        b.to_async(&rt).iter(|| {
            let router = Arc::clone(&router);
            async move {
                router
                    .route(ToolCallRequest {
                        id: "b2".into(),
                        name: "echo".into(),
                        arguments: "{not json".into(),
                    })
                    .await
            }
        })
    });
}

criterion_group!(benches, bench);
criterion_main!(benches);
