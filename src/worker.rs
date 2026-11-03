use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::task::JoinHandle;
use tracing::{error, info, warn};

use crate::agent::AgentLoop;
use crate::events::EventStore;
use crate::queue::Queue;

pub struct WorkerPool {
    queue: Arc<Queue>,
    agent: Arc<AgentLoop>,
    events: Arc<EventStore>,
    size: usize,
}

impl WorkerPool {
    pub fn new(queue: Arc<Queue>, agent: Arc<AgentLoop>, events: Arc<EventStore>, size: usize) -> Arc<Self> {
        Arc::new(Self { queue, agent, events, size })
    }

    pub fn spawn(self: &Arc<Self>) -> Vec<JoinHandle<()>> {
        (0..self.size)
            .map(|i| {
                let pool = Arc::clone(self);
                tokio::spawn(async move { pool.run_worker(i).await })
            })
            .collect()
    }

    async fn run_worker(&self, id: usize) {
        info!(worker = id, "worker started");
        loop {
            let queue = Arc::clone(&self.queue);
            let claimed = tokio::task::spawn_blocking(move || queue.claim_next()).await;
            match claimed {
                Ok(Ok(Some(task))) => {
                    info!(worker = id, task = %task.id, "claimed task");
                    self.events
                        .record(&task.id, "task_claimed", json!({ "worker": id }))
                        .ok();
                    match self.agent.run(&task.id, &task.prompt).await {
                        Ok(summary) => {
                            self.queue.complete(&task.id, json!({
                                "status": summary.status,
                                "iterations": summary.iterations,
                                "invalid_responses": summary.invalid_responses,
                                "final": summary.final_message,
                            })).ok();
                            info!(worker = id, task = %task.id, status = ?summary.status, "task finished");
                        }
                        Err(e) => {
                            warn!(worker = id, task = %task.id, error = %e, "task failed");
                            self.events
                                .record(&task.id, "run_failed", json!({ "error": e.to_string() }))
                                .ok();
                            let queue = Arc::clone(&self.queue);
                            let task_id = task.id.clone();
                            let status = tokio::task::spawn_blocking(move || queue.fail(&task_id))
                                .await
                                .ok()
                                .and_then(|r| r.ok());
                            if status == Some(crate::queue::TaskStatus::Dead) {
                                error!(worker = id, task = %task.id, "task parked as dead");
                            }
                        }
                    }
                }
                Ok(Ok(None)) => tokio::time::sleep(Duration::from_millis(500)).await,
                Ok(Err(e)) => {
                    warn!(worker = id, error = %e, "queue error");
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                }
                Err(e) => {
                    error!(worker = id, error = %e, "claim panicked");
                    tokio::time::sleep(Duration::from_millis(1000)).await;
                }
            }
        }
    }
}
