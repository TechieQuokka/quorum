//! Inbound HTTP: client KV API + Raft RPC endpoints (one axum server per node).
//! Handlers stay thin: translate each request into an `Event`, await the
//! event loop's `oneshot` reply, map it to an HTTP response.

use std::collections::HashMap;
use std::sync::Arc;

use axum::{
    extract::{OriginalUri, Path, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use tokio::sync::{mpsc, oneshot};

use crate::raft::{ClientError, Event, NodeId, RequestVoteArgs, AppendEntriesArgs};

/// Shared state handed to every axum handler.
#[derive(Clone)]
pub struct AppState {
    /// Inbox of the local Raft event loop.
    pub inbox: mpsc::Sender<Event>,
    /// Address book for leader redirects (id -> "host:port").
    pub addrs: Arc<HashMap<NodeId, String>>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/raft/request_vote", post(request_vote))
        .route("/raft/append_entries", post(append_entries))
        .route("/kv/:key", get(get_kv).put(put_kv).delete(delete_kv))
        .with_state(state)
}

// --- Raft RPC endpoints ----------------------------------------------------

async fn request_vote(
    State(state): State<AppState>,
    Json(args): Json<RequestVoteArgs>,
) -> Response {
    let (reply, rx) = oneshot::channel();
    if state.inbox.send(Event::RequestVote { args, reply }).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    match rx.await {
        Ok(result) => Json(result).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn append_entries(
    State(state): State<AppState>,
    Json(args): Json<AppendEntriesArgs>,
) -> Response {
    let (reply, rx) = oneshot::channel();
    if state.inbox.send(Event::AppendEntries { args, reply }).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    match rx.await {
        Ok(result) => Json(result).into_response(),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

// --- Client KV endpoints ---------------------------------------------------

async fn get_kv(
    State(state): State<AppState>,
    Path(key): Path<String>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let (reply, rx) = oneshot::channel();
    if state.inbox.send(Event::ClientGet { key, reply }).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    match rx.await {
        Ok(Ok(Some(value))) => value.into_response(),
        Ok(Ok(None)) => StatusCode::NOT_FOUND.into_response(),
        Ok(Err(err)) => client_error_response(err, &state.addrs, &uri.to_string()),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

async fn put_kv(
    State(state): State<AppState>,
    Path(key): Path<String>,
    OriginalUri(uri): OriginalUri,
    body: String,
) -> Response {
    let (reply, rx) = oneshot::channel();
    let event = Event::ClientPut { key, value: body, reply };
    if state.inbox.send(event).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    write_response(rx.await, &state.addrs, &uri.to_string())
}

async fn delete_kv(
    State(state): State<AppState>,
    Path(key): Path<String>,
    OriginalUri(uri): OriginalUri,
) -> Response {
    let (reply, rx) = oneshot::channel();
    if state.inbox.send(Event::ClientDelete { key, reply }).await.is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    write_response(rx.await, &state.addrs, &uri.to_string())
}

// --- Response mapping ------------------------------------------------------

fn write_response(
    result: Result<Result<(), ClientError>, oneshot::error::RecvError>,
    addrs: &HashMap<NodeId, String>,
    uri: &str,
) -> Response {
    match result {
        Ok(Ok(())) => StatusCode::OK.into_response(),
        Ok(Err(err)) => client_error_response(err, addrs, uri),
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

/// Map a non-leader / lost-leadership error to a redirect or 503.
fn client_error_response(
    err: ClientError,
    addrs: &HashMap<NodeId, String>,
    uri: &str,
) -> Response {
    match err {
        ClientError::NotLeader { leader_id: Some(id) } => match addrs.get(&id) {
            Some(addr) => {
                let location = format!("http://{addr}{uri}");
                (StatusCode::TEMPORARY_REDIRECT, [(header::LOCATION, location)]).into_response()
            }
            None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
        ClientError::NotLeader { leader_id: None } => {
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        ClientError::LostLeadership => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}
