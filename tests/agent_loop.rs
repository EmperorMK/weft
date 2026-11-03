use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use weft::agent::{AgentConfig, AgentLoop, RunStatus};
use weft::error::Result;
use weft::events::EventStore;
use weft::llm::{LlmTurn, MockProvider, RawToolCall};
use weft::tools::{Permission, Registry, Router, Tool, ToolHandler};

struct Oracle;

#[async_trait::async_trait]
impl ToolHandler for Oracle {
    async fn call(&self, _args: serde_json::Value) -> Result<serde_json::Value> {
        Ok(json!({ "answer": 42 }))
    }
}

struct Broken;

#[async_trait::async_trait]
impl ToolHandler for Broken {
    async fn call(&self, _args: serde_json::Value) -> Result<serde_json::Value> {
        Err(weft::error::WeftError::Llm("broken".into()))
    }
}

fn base_registry() -> Arc<Registry> {
    let mut reg = Registry::new();
    reg.register(Tool {
        name: "oracle".into(),
        description: "knows the answer".into(),
        schema: serde_json::json!({ "type": "object" }),
        handler: Arc::new(Oracle),
        permission: Permission::Allow,
        timeout: Duration::from_secs(5),
    });
    Arc::new(reg)
}

fn events() -> Arc<EventStore> {
    Arc::new(EventStore::open(&format!("/tmp/weft-test-events-{}.db", uuid::Uuid::new_v4())).unwrap())
}

fn turn(content: Option<&str>, calls: Vec<RawToolCall>) -> LlmTurn {
    LlmTurn { content: content.map(|s| s.to_string()), tool_calls: calls }
}

fn call(id: &str, name: &str, args: &str) -> RawToolCall {
    RawToolCall { id: id.into(), name: name.into(), arguments: args.into() }
}

#[tokio::test]
async fn happy_path_runs_to_a_final_answer() {
    let script = vec![
        turn(None, vec![call("c1", "oracle", "{}")]),
        turn(Some("the answer is 42"), vec![]),
    ];
    let agent = AgentLoop::new(
        Arc::new(MockProvider::new(script)),
        Arc::new(Router::new(base_registry())),
        AgentConfig::default(),
        events(),
    );
    let summary = agent.run("t1", "what is the answer").await.unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.final_message.as_deref(), Some("the answer is 42"));
    assert_eq!(summary.iterations, 2);
}

#[tokio::test]
async fn invalid_responses_terminate_after_limit() {
    let script = vec![turn(None, vec![call("c1", "oracle", "{not json")])];
    let agent = AgentLoop::new(
        Arc::new(MockProvider::new(script)),
        Arc::new(Router::new(base_registry())),
        AgentConfig { max_iterations: 10, max_invalid: 3 },
        events(),
    );
    let err = agent.run("t2", "go").await.unwrap_err();
    assert!(err.to_string().contains("invalid tool responses"), "got: {err}");
}

#[tokio::test]
async fn one_invalid_response_repairs_and_continues() {
    let script = vec![
        turn(None, vec![call("c1", "oracle", "{oops")]),
        turn(None, vec![call("c2", "oracle", "{}")]),
        turn(Some("done"), vec![]),
    ];
    let agent = AgentLoop::new(
        Arc::new(MockProvider::new(script)),
        Arc::new(Router::new(base_registry())),
        AgentConfig { max_iterations: 10, max_invalid: 3 },
        events(),
    );
    let summary = agent.run("t3", "go").await.unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.invalid_responses, 1);
}

#[tokio::test]
async fn unknown_tool_counts_as_invalid() {
    let script = vec![turn(None, vec![call("c1", "made_up", "{}")])];
    let agent = AgentLoop::new(
        Arc::new(MockProvider::new(script)),
        Arc::new(Router::new(base_registry())),
        AgentConfig { max_iterations: 10, max_invalid: 0 },
        events(),
    );
    assert!(agent.run("t4", "go").await.is_err());
}

#[tokio::test]
async fn handler_failure_does_not_kill_the_run() {
    let mut reg = Registry::new();
    reg.register(Tool {
        name: "broken".into(),
        description: "always fails".into(),
        schema: serde_json::json!({ "type": "object" }),
        handler: Arc::new(Broken),
        permission: Permission::Allow,
        timeout: Duration::from_secs(5),
    });
    let script = vec![
        turn(None, vec![call("c1", "broken", "{}")]),
        turn(Some("gave up gracefully"), vec![]),
    ];
    let agent = AgentLoop::new(
        Arc::new(MockProvider::new(script)),
        Arc::new(Router::new(Arc::new(reg))),
        AgentConfig::default(),
        events(),
    );
    let summary = agent.run("t5", "go").await.unwrap();
    assert_eq!(summary.status, RunStatus::Completed);
    assert_eq!(summary.invalid_responses, 0, "handler failure is not an invalid response");
}
