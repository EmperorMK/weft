//! Append-only event store plus a live broadcast for SSE consumers.

use std::sync::{Arc, Mutex};

use rusqlite::{params, Connection};
use serde_json::Value;
use tokio::sync::broadcast;

use crate::error::{Result, WeftError};

#[derive(Debug, Clone)]
pub struct EventRecord {
    pub task_id: String,
    pub seq: u64,
    pub kind: String,
    pub data: Value,
    pub at: i64,
}

const CREATE_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS events (
    task_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    kind TEXT NOT NULL,
    data TEXT NOT NULL,
    at INTEGER NOT NULL,
    PRIMARY KEY (task_id, seq)
);
"#;

pub struct EventStore {
    conn: Mutex<Connection>,
    tx: broadcast::Sender<Arc<EventRecord>>,
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

impl EventStore {
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path).map_err(|e| WeftError::Queue(e.to_string()))?;
        conn.execute_batch(CREATE_SQL)
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        let (tx, _) = broadcast::channel(1024);
        Ok(Self { conn: Mutex::new(conn), tx })
    }

    pub fn record(&self, task_id: &str, kind: &str, data: Value) -> Result<EventRecord> {
        let at = now();
        let seq = {
            let conn = self.conn.lock().unwrap();
            let seq: u64 = conn
                .query_row(
                    "SELECT COALESCE(MAX(seq), 0) + 1 FROM events WHERE task_id = ?1",
                    params![task_id],
                    |r| r.get(0),
                )
                .map_err(|e| WeftError::Queue(e.to_string()))?;
            conn.execute(
                "INSERT INTO events (task_id, seq, kind, data, at) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![task_id, seq, kind, data.to_string(), at],
            )
            .map_err(|e| WeftError::Queue(e.to_string()))?;
            seq
        };
        let rec = Arc::new(EventRecord {
            task_id: task_id.to_string(),
            seq,
            kind: kind.to_string(),
            data,
            at,
        });
        // Subscribers that have fallen behind are dropped; the store keeps
        // the durable copy.
        let _ = self.tx.send(rec.clone());
        Ok((*rec).clone())
    }

    pub fn for_task(&self, task_id: &str) -> Result<Vec<EventRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT seq, kind, data, at FROM events WHERE task_id = ?1 ORDER BY seq")
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        let rows = stmt
            .query_map(params![task_id], |r| {
                let data: String = r.get(2)?;
                Ok(EventRecord {
                    task_id: task_id.to_string(),
                    seq: r.get(0)?,
                    kind: r.get(1)?,
                    data: serde_json::from_str(&data).unwrap_or(Value::Null),
                    at: r.get(3)?,
                })
            })
            .map_err(|e| WeftError::Queue(e.to_string()))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| WeftError::Queue(e.to_string()))?);
        }
        Ok(out)
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<EventRecord>> {
        self.tx.subscribe()
    }
}
