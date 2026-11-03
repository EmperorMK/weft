use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::json;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::wrappers::BroadcastStream;

use crate::events::EventStore;
use crate::queue::Queue;

#[derive(Clone)]
pub struct AppState {
    pub queue: Arc<Queue>,
    pub events: Arc<EventStore>,
}

#[derive(Deserialize)]
pub struct CreateTask {
    pub prompt: String,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(health))
        .route("/v1/tasks", post(create_task).get(list_tasks))
        .route("/v1/tasks/:id", get(get_task))
        .route("/v1/tasks/:id/events", get(task_events))
        .with_state(state)
}

async fn health() -> &'static str {
    "ok"
}

async fn create_task(
    State(state): State<AppState>,
    Json(body): Json<CreateTask>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let queue = Arc::clone(&state.queue);
    let prompt = body.prompt;
    let prompt_len = prompt.len();
    let id = tokio::task::spawn_blocking(move || queue.enqueue(&prompt))
        .await
        .map_err(internal)?
        .map_err(internal)?;
    state
        .events
        .record(&id, "task_enqueued", json!({ "prompt_len": prompt_len }))
        .ok();
    Ok((StatusCode::ACCEPTED, Json(json!({ "task_id": id }))))
}

async fn list_tasks(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let queue = Arc::clone(&state.queue);
    let tasks = tokio::task::spawn_blocking(move || queue.list(100))
        .await
        .map_err(internal)?
        .map_err(internal)?;
    let items: Vec<serde_json::Value> = tasks
        .iter()
        .map(|t| {
            json!({
                "id": t.id,
                "status": t.status.as_str(),
                "attempts": t.attempts,
                "created_at": t.created_at,
                "updated_at": t.updated_at,
            })
        })
        .collect();
    Ok(Json(json!({ "tasks": items })))
}

async fn get_task(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let queue = Arc::clone(&state.queue);
    let task = tokio::task::spawn_blocking(move || queue.get(&id))
        .await
        .map_err(internal)?
        .map_err(internal)?;
    match task {
        Some(t) => Ok(Json(json!({
            "id": t.id,
            "status": t.status.as_str(),
            "attempts": t.attempts,
            "result": t.result,
            "created_at": t.created_at,
            "updated_at": t.updated_at,
        }))),
        None => Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "task not found" })),
        )),
    }
}

async fn task_events(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Sse<impl futures_util::Stream<Item = Result<Event, BroadcastStreamRecvError>>> {
    let rx = state.events.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(move |item| {
        futures_util::future::ready(match item {
            Ok(ev) if ev.task_id == id => {
                Some(Ok(Event::default().event(ev.kind.clone()).data(ev.data.to_string())))
            }
            Ok(_) => None,
            Err(e) => Some(Err(e)),
        })
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}

fn internal<E: std::fmt::Display>(e: E) -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": e.to_string() })),
    )
}
