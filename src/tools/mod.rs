pub mod queue_tools;
pub mod schema;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{json, Value};

use crate::error::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Permission {
    Allow,
    Deny,
}

#[async_trait]
pub trait ToolHandler: Send + Sync {
    async fn call(&self, args: Value) -> Result<Value>;
}

pub struct Tool {
    pub name: String,
    pub description: String,
    pub schema: Value,
    pub handler: Arc<dyn ToolHandler>,
    pub permission: Permission,
    pub timeout: Duration,
}

impl Tool {
    pub fn definition(&self) -> Value {
        json!({
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.schema,
            }
        })
    }
}

/// A tool call exactly as the LLM produced it: arguments stay a raw string so
/// malformed JSON is caught by the router, never by the handler.
#[derive(Debug, Clone)]
pub struct ToolCallRequest {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

#[derive(Debug, Clone)]
pub struct ToolOutcome {
    pub tool_call_id: String,
    pub name: String,
    pub ok: bool,
    pub latency: Duration,
    pub value: Value,
}

/// The result of routing one tool call. `Rejected` is strictly for the
/// invalid-response path (unknown tool, permission, malformed JSON, schema
/// violations) and feeds an LLM repair round. Handler failures and timeouts
/// are *executed* outcomes with `ok: false`: one bad tool call must not kill
/// the run, but one lying LLM should.
#[derive(Debug, Clone)]
pub enum Route {
    Executed(ToolOutcome),
    Rejected {
        tool_call_id: String,
        name: String,
        reason: String,
    },
}

impl Route {
    pub fn tool_call_id(&self) -> &str {
        match self {
            Route::Executed(o) => &o.tool_call_id,
            Route::Rejected { tool_call_id, .. } => tool_call_id,
        }
    }
}

#[derive(Default)]
pub struct Registry {
    tools: HashMap<String, Arc<Tool>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, tool: Tool) {
        self.tools.insert(tool.name.clone(), Arc::new(tool));
    }

    pub fn get(&self, name: &str) -> Option<Arc<Tool>> {
        self.tools.get(name).cloned()
    }

    pub fn definitions(&self) -> Vec<Value> {
        self.tools.values().map(|t| t.definition()).collect()
    }

    /// Every registered tool, for surfaces that render tools their own way
    /// (the MCP server, for one) instead of reusing the OpenAI shape.
    pub fn all(&self) -> Vec<Arc<Tool>> {
        self.tools.values().cloned().collect()
    }
}

/// The strict tool router: lookup -> permission -> JSON parse -> schema
/// validation -> authorization gate -> timeout-bounded execution.
/// No handler ever sees unvalidated arguments.
pub struct Router {
    registry: Arc<Registry>,
}

impl Router {
    pub fn new(registry: Arc<Registry>) -> Self {
        Self { registry }
    }

    /// Every registered tool, in registry order.
    pub fn tools(&self) -> Vec<Arc<Tool>> {
        self.registry.all()
    }

    pub async fn route(&self, req: ToolCallRequest) -> Route {
        let started = Instant::now();
        let name = req.name.clone();
        let call_id = req.id.clone();

        let tool = match self.registry.get(&req.name) {
            Some(t) => t,
            None => {
                return Route::Rejected {
                    tool_call_id: call_id,
                    name,
                    reason: format!("unknown tool `{}`", req.name),
                }
            }
        };

        if tool.permission == Permission::Deny {
            return Route::Rejected {
                tool_call_id: call_id,
                name,
                reason: format!("permission denied for tool `{}`", req.name),
            };
        }

        let parsed: Value = match serde_json::from_str(req.arguments.trim()) {
            Ok(v) => v,
            Err(e) => {
                return Route::Rejected {
                    tool_call_id: call_id,
                    name,
                    reason: format!("malformed JSON arguments: {e}"),
                }
            }
        };

        if !parsed.is_object() {
            return Route::Rejected {
                tool_call_id: call_id,
                name,
                reason: "arguments must be a JSON object".to_string(),
            };
        }

        let violations = schema::validate(&parsed, &tool.schema);
        if !violations.is_empty() {
            return Route::Rejected {
                tool_call_id: call_id,
                name,
                reason: format!(
                    "arguments failed schema validation: {}",
                    schema::render(&violations)
                ),
            };
        }

        let fut = tool.handler.call(parsed);
        match tokio::time::timeout(tool.timeout, fut).await {
            Ok(Ok(value)) => Route::Executed(ToolOutcome {
                tool_call_id: call_id.clone(),
                name: name.clone(),
                ok: true,
                latency: started.elapsed(),
                value,
            }),
            Ok(Err(e)) => Route::Executed(ToolOutcome {
                tool_call_id: call_id.clone(),
                name: name.clone(),
                ok: false,
                latency: started.elapsed(),
                value: json!({ "error": e.to_string() }),
            }),
            Err(_) => Route::Executed(ToolOutcome {
                tool_call_id: call_id,
                name,
                ok: false,
                latency: started.elapsed(),
                value: json!({
                    "error": format!(
                        "tool `{}` timed out after {:?}",
                        req.name, tool.timeout
                    )
                }),
            }),
        }
    }
}
