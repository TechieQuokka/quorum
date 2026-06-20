//! HTTP transport: inbound server (axum) and outbound peer client (reqwest).

pub mod client;
pub mod server;

pub use server::{router, AppState};
