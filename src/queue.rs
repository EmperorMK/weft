//! SQLite-backed persistent task queue with lease-based claims.
//!
//! Recovery semantics: a claimed task holds a lease with an expiry. Tasks
//! stuck in `running` past their lease (process died mid-tool-call) are
//! returned to `pending` by [`Queue::recover_stale`] at startup and on a
//! timer, so work is retried rather than lost.

use std::sync::Mutex;

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::Value;

use crate::error::{Result, WeftError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskStatus {
    Pending,
    Running,
    Done,
    Dead,
}

impl TaskStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Pending => "pending",
            TaskStatus::Running => "running",
            TaskStatus::Done => "done",
            TaskStatus::Dead => "dead",
        }
    }
    fn from_str(s: &str) -> Self {
        match s {
            "running" => TaskStatus::Running,
            "done" => TaskStatus::Done,
            "dead" => TaskStatus::Dead,
            _ => TaskStatus::Pending,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TaskRecord {
    pub id: String,
    pub prompt: String,
    pub status: TaskStatus,
    pub attempts: u32,
    pub result: Option<Value>,
    pub created_at: i64,
    pub updated_at: i64,
    pub lease_expires_at: Option<i64>,
}

const CREATE_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    prompt TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    result TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    lease_expires_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_tasks_status_created ON tasks (status, created_at);
"#;

pub struct Queue {
    conn: Mutex<Connection>,
    lease_secs: i64,
    max_attempts: u32,
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

impl Queue {
    pub fn open(path: &str, lease_secs: i64, max_attempts: u32) -> Result<Self> {
        let conn = Connection::open(path).map_err(|e| WeftError::Queue(e.to_string()))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        conn.execute_batch(CREATE_SQL)
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        Ok(Self { conn: Mutex::new(conn), lease_secs, max_attempts })
    }

    pub fn enqueue(&self, prompt: &str) -> Result<String> {
        let id = uuid::Uuid::new_v4().to_string();
        let t = now();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO tasks (id, prompt, status, attempts, created_at, updated_at) VALUES (?1, ?2, 'pending', 0, ?3, ?3)",
            params![id, prompt, t],
        )
        .map_err(|e| WeftError::Queue(e.to_string()))?;
        Ok(id)
    }

    /// Claims the oldest pending task atomically: flips it to `running` and
    /// stamps a lease inside one immediate transaction, so two workers can
    /// never take the same task.
    pub fn claim_next(&self) -> Result<Option<TaskRecord>> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        let id: Option<String> = tx
            .query_row(
                "SELECT id FROM tasks WHERE status = 'pending' ORDER BY created_at LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        let Some(id) = id else {
            return Ok(None); // tx drops and rolls back; nothing was claimed
        };
        let t = now();
        tx.execute(
            "UPDATE tasks SET status = 'running', attempts = attempts + 1, lease_expires_at = ?2, updated_at = ?2 WHERE id = ?1",
            params![id, t + self.lease_secs * 1000],
        )
        .map_err(|e| WeftError::Queue(e.to_string()))?;
        // Read the record inside this same transaction. Calling self.get here
        // would re-lock the connection mutex we already hold and deadlock.
        let record: Option<TaskRecord> = tx
            .query_row(
                "SELECT id, prompt, status, attempts, result, created_at, updated_at, lease_expires_at FROM tasks WHERE id = ?1",
                params![id],
                |r| {
                    let status: String = r.get(2)?;
                    let result: Option<String> = r.get(4)?;
                    Ok(TaskRecord {
                        id: r.get(0)?,
                        prompt: r.get(1)?,
                        status: TaskStatus::from_str(&status),
                        attempts: r.get(3)?,
                        result: result.and_then(|s| serde_json::from_str(&s).ok()),
                        created_at: r.get(5)?,
                        updated_at: r.get(6)?,
                        lease_expires_at: r.get(7)?,
                    })
                },
            )
            .optional()
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        tx.commit().map_err(|e| WeftError::Queue(e.to_string()))?;
        Ok(record.filter(|r| r.status == TaskStatus::Running))
    }

    pub fn complete(&self, id: &str, result: Value) -> Result<()> {
        let t = now();
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE tasks SET status = 'done', result = ?2, lease_expires_at = NULL, updated_at = ?3 WHERE id = ?1",
            params![id, result.to_string(), t],
        )
        .map_err(|e| WeftError::Queue(e.to_string()))?;
        Ok(())
    }

    /// Records a failure. Retries until `max_attempts`, then parks the task
    /// as `dead` so it can be inspected instead of spun forever.
    pub fn fail(&self, id: &str) -> Result<TaskStatus> {
        let t = now();
        let conn = self.conn.lock().unwrap();
        let attempts: u32 = conn
            .query_row("SELECT attempts FROM tasks WHERE id = ?1", params![id], |r| r.get(0))
            .optional()
            .map_err(|e| WeftError::Queue(e.to_string()))?
            .ok_or_else(|| WeftError::Queue(format!("task {id} not found")))?;
        let status = if attempts >= self.max_attempts { TaskStatus::Dead } else { TaskStatus::Pending };
        conn.execute(
            "UPDATE tasks SET status = ?2, lease_expires_at = NULL, updated_at = ?3 WHERE id = ?1",
            params![id, status.as_str(), t],
        )
        .map_err(|e| WeftError::Queue(e.to_string()))?;
        Ok(status)
    }

    /// Returns tasks whose lease expired while `running` back to `pending`.
    /// Called at startup and periodically: this is what survives a process
    /// dying mid-tool-call.
    pub fn recover_stale(&self) -> Result<u64> {
        let t = now();
        let conn = self.conn.lock().unwrap();
        let n = conn
            .execute(
                "UPDATE tasks SET status = 'pending', lease_expires_at = NULL, updated_at = ?1 WHERE status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?1",
                params![t],
            )
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        Ok(n as u64)
    }

    pub fn get(&self, id: &str) -> Result<Option<TaskRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT id, prompt, status, attempts, result, created_at, updated_at, lease_expires_at FROM tasks WHERE id = ?1",
            params![id],
            |r| {
                let status: String = r.get(2)?;
                let result: Option<String> = r.get(4)?;
                Ok(TaskRecord {
                    id: r.get(0)?,
                    prompt: r.get(1)?,
                    status: TaskStatus::from_str(&status),
                    attempts: r.get(3)?,
                    result: result.and_then(|s| serde_json::from_str(&s).ok()),
                    created_at: r.get(5)?,
                    updated_at: r.get(6)?,
                    lease_expires_at: r.get(7)?,
                })
            },
        )
        .optional()
        .map_err(|e| WeftError::Queue(e.to_string()))
    }

    pub fn list(&self, limit: u32) -> Result<Vec<TaskRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT id, prompt, status, attempts, result, created_at, updated_at, lease_expires_at FROM tasks ORDER BY created_at DESC LIMIT ?1")
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        let rows = stmt
            .query_map(params![limit], |r| {
                let status: String = r.get(2)?;
                let result: Option<String> = r.get(4)?;
                Ok(TaskRecord {
                    id: r.get(0)?,
                    prompt: r.get(1)?,
                    status: TaskStatus::from_str(&status),
                    attempts: r.get(3)?,
                    result: result.and_then(|s| serde_json::from_str(&s).ok()),
                    created_at: r.get(5)?,
                    updated_at: r.get(6)?,
                    lease_expires_at: r.get(7)?,
                })
            })
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| WeftError::Queue(e.to_string()))?);
        }
        Ok(out)
    }
}
