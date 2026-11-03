use std::sync::Arc;

use serde_json::json;

use crate::error::{Result, WeftError};
use crate::events::EventStore;
use crate::llm::{LlmProvider, Message};
use crate::tools::{Router, Route, ToolCallRequest};

#[derive(Debug, Clone, Copy)]
pub struct AgentConfig {
    pub max_iterations: usize,
    pub max_invalid: u32,
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self { max_iterations: 24, max_invalid: 3 }
    }
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub enum RunStatus {
    Completed,
    InvalidLimitExceeded,
    MaxIterations,
}

#[derive(Debug, Clone)]
pub struct RunSummary {
    pub task_id: String,
    pub status: RunStatus,
    pub iterations: usize,
    pub invalid_responses: u32,
    pub final_message: Option<String>,
}

pub struct AgentLoop {
    provider: Arc<dyn LlmProvider>,
    router: Arc<Router>,
    config: AgentConfig,
    events: Arc<EventStore>,
}

impl AgentLoop {
    pub fn new(provider: Arc<dyn LlmProvider>, router: Arc<Router>, config: AgentConfig, events: Arc<EventStore>) -> Self {
        Self { provider, router, config, events }
    }

    /// The execution loop: ask the model, route its tool calls through the
    /// strict router, feed normalized results back, repeat until it answers
    /// without tools. Invalid responses get a repair round; too many in a
    /// row terminates the run.
    pub async fn run(&self, task_id: &str, prompt: &str) -> Result<RunSummary> {
        let mut messages = vec![
            Message::system(
                "You are a careful agent. Use the provided tools to complete the task. \
                 When the task is done, answer without calling any tool.",
            ),
            Message::user(prompt),
        ];

        let mut invalid = 0u32;
        let mut iterations = 0usize;

        self.events.record(task_id, "run_started", json!({ "prompt": prompt }))?;

        loop {
            if iterations >= self.config.max_iterations {
                self.events.record(task_id, "run_failed", json!({ "reason": "max_iterations" }))?;
                return Ok(RunSummary {
                    task_id: task_id.to_string(),
                    status: RunStatus::MaxIterations,
                    iterations,
                    invalid_responses: invalid,
                    final_message: None,
                });
            }
            iterations += 1;

            self.events.record(task_id, "iteration_started", json!({ "n": iterations }))?;
            let turn = self.provider.turn(&messages).await?;

            if turn.tool_calls.is_empty() {
                let final_message = turn.content.unwrap_or_default();
                self.events
                    .record(task_id, "run_completed", json!({ "final": final_message }))?;
                return Ok(RunSummary {
                    task_id: task_id.to_string(),
                    status: RunStatus::Completed,
                    iterations,
                    invalid_responses: invalid,
                    final_message: Some(final_message),
                });
            }

            let mut any_rejected = false;
            for tc in turn.tool_calls {
                let req = ToolCallRequest {
                    id: tc.id.clone(),
                    name: tc.name.clone(),
                    arguments: tc.arguments.clone(),
                };
                self.events.record(
                    task_id,
                    "tool_dispatched",
                    json!({ "call_id": tc.id, "tool": tc.name, "arguments": tc.arguments }),
                )?;

                match self.router.route(req).await {
                    Route::Executed(out) => {
                        self.events.record(
                            task_id,
                            if out.ok { "tool_completed" } else { "tool_failed" },
                            json!({
                                "call_id": out.tool_call_id,
                                "tool": out.name,
                                "latency_ms": out.latency.as_millis() as u64,
                                "result": out.value,
                            }),
                        )?;
                        messages.push(Message::tool(out.tool_call_id, out.value.to_string()));
                    }
                    Route::Rejected { tool_call_id, name, reason } => {
                        any_rejected = true;
                        invalid += 1;
                        self.events.record(
                            task_id,
                            "tool_rejected",
                            json!({ "call_id": tool_call_id, "tool": name, "reason": reason }),
                        )?;
                        messages.push(Message::tool(
                            tool_call_id,
                            json!({
                                "error": reason,
                                "repair": "Re-issue the tool call with valid arguments.",
                            })
                            .to_string(),
                        ));
                    }
                }
            }

            if any_rejected && invalid > self.config.max_invalid {
                self.events.record(
                    task_id,
                    "run_failed",
                    json!({ "reason": "invalid_limit", "invalid": invalid }),
                )?;
                return Err(WeftError::InvalidLimitExceeded { max: self.config.max_invalid });
            }
        }
    }
}
