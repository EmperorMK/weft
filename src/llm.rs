use std::sync::Mutex;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::VecDeque;

use crate::error::{Result, WeftError};

#[derive(Debug, Clone, Serialize)]
pub struct Message {
    pub role: String,
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
}

impl Message {
    pub fn system(content: impl Into<String>) -> Self {
        Self { role: "system".into(), content: content.into(), tool_call_id: None }
    }
    pub fn user(content: impl Into<String>) -> Self {
        Self { role: "user".into(), content: content.into(), tool_call_id: None }
    }
    pub fn tool(tool_call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self { role: "tool".into(), content: content.into(), tool_call_id: Some(tool_call_id.into()) }
    }
}

/// A tool call exactly as the provider produced it. `arguments` stays a raw
/// string: the router is what decides whether it parses and validates.
#[derive(Debug, Clone)]
pub struct RawToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Debug, Clone, Default)]
pub struct LlmTurn {
    pub content: Option<String>,
    pub tool_calls: Vec<RawToolCall>,
}

#[async_trait]
pub trait LlmProvider: Send + Sync {
    async fn turn(&self, messages: &[Message]) -> Result<LlmTurn>;
}

/// Deterministic scripted provider for tests: plays its turns in order and
/// repeats the last one once the script is exhausted.
pub struct MockProvider {
    script: Mutex<VecDeque<LlmTurn>>,
}

impl MockProvider {
    pub fn new(script: Vec<LlmTurn>) -> Self {
        Self { script: Mutex::new(VecDeque::from(script)) }
    }
}

#[async_trait]
impl LlmProvider for MockProvider {
    async fn turn(&self, _messages: &[Message]) -> Result<LlmTurn> {
        let mut q = self.script.lock().unwrap();
        // Play the script in order; the last turn repeats forever so a run
        // that keeps going still gets a deterministic reply.
        if q.len() > 1 {
            Ok(q.pop_front().expect("len checked"))
        } else {
            q.back().cloned().ok_or_else(|| WeftError::Llm("empty script".into()))
        }
    }
}

/// Minimal OpenAI-compatible chat-completions client.
pub struct OpenAiProvider {
    client: reqwest::Client,
    endpoint: String,
    model: String,
    api_key: String,
    tool_defs: Vec<Value>,
}

impl OpenAiProvider {
    pub fn new(endpoint: impl Into<String>, model: impl Into<String>, api_key: impl Into<String>, tool_defs: Vec<Value>) -> Self {
        Self {
            client: reqwest::Client::new(),
            endpoint: endpoint.into(),
            model: model.into(),
            api_key: api_key.into(),
            tool_defs,
        }
    }
}

#[derive(Deserialize)]
struct ChoiceMessage {
    content: Option<String>,
    #[serde(default)]
    tool_calls: Vec<ChoiceToolCall>,
}

#[derive(Deserialize)]
struct ChoiceToolCall {
    id: String,
    function: ChoiceFunction,
}

#[derive(Deserialize)]
struct ChoiceFunction {
    name: String,
    arguments: String,
}

#[derive(Deserialize)]
struct Choice {
    message: ChoiceMessage,
}

#[derive(Deserialize)]
struct ChatResponse {
    choices: Vec<Choice>,
}

#[async_trait]
impl LlmProvider for OpenAiProvider {
    async fn turn(&self, messages: &[Message]) -> Result<LlmTurn> {
        let body = json!({
            "model": self.model,
            "messages": messages,
            "tools": self.tool_defs,
        });
        let url = format!("{}/chat/completions", self.endpoint.trim_end_matches('/'));
        let resp = self
            .client
            .post(&url)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .map_err(|e| WeftError::Llm(e.to_string()))?;
        if !resp.status().is_success() {
            return Err(WeftError::Llm(format!("provider returned status {}", resp.status())));
        }
        let parsed: ChatResponse = resp.json().await.map_err(|e| WeftError::Llm(e.to_string()))?;
        let msg = parsed
            .choices
            .into_iter()
            .next()
            .ok_or_else(|| WeftError::Llm("empty choices".into()))?
            .message;
        Ok(LlmTurn {
            content: msg.content,
            tool_calls: msg
                .tool_calls
                .into_iter()
                .map(|tc| RawToolCall { id: tc.id, name: tc.function.name, arguments: tc.function.arguments })
                .collect(),
        })
    }
}
