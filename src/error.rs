use thiserror::Error;

#[derive(Debug, Error)]
pub enum WeftError {
    #[error("malformed JSON arguments: {0}")]
    MalformedJson(String),
    #[error("arguments failed schema validation: {0}")]
    Validation(String),
    #[error("unknown tool: {0}")]
    UnknownTool(String),
    #[error("permission denied for tool: {0}")]
    PermissionDenied(String),
    #[error("tool `{tool}` timed out after {timeout_secs}s")]
    Timeout { tool: String, timeout_secs: u64 },
    #[error("agent terminated after {max} consecutive invalid tool responses")]
    InvalidLimitExceeded { max: u32 },
    #[error("llm error: {0}")]
    Llm(String),
    #[error("queue error: {0}")]
    Queue(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, WeftError>;
