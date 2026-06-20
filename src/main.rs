//! quorum: a toy distributed key-value store implementing Raft.
//! Learning exercise, local-only. Not for production use.

mod config;
mod kv;
mod raft;
mod rpc;

use std::sync::Arc;

use clap::Parser;
use tokio::sync::mpsc;
use tracing::info;
use tracing_subscriber::EnvFilter;

use config::{Cli, Config};
use raft::{Node, RaftState};
use rpc::{router, AppState};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("quorum=info")),
        )
        .init();

    let config = Config::from_cli(Cli::parse());
    let addrs = Arc::new(config.addrs.clone());

    // Channel from HTTP handlers / RPC tasks into the single Raft event loop.
    let (tx, rx) = mpsc::channel(1024);

    // Raft event loop owns all state.
    let raft = RaftState::new(config.id, config.peers.clone());
    let node = Node::new(raft, addrs.clone(), tx.clone(), rx);

    // One axum server per node: client KV API + Raft RPC.
    let app = router(AppState {
        inbox: tx,
        addrs: addrs.clone(),
    });
    let listen = format!("127.0.0.1:{}", config.port);
    let listener = tokio::net::TcpListener::bind(&listen)
        .await
        .expect("failed to bind HTTP port");
    info!(id = config.id, %listen, "quorum node listening");

    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("http server failed");
    });

    node.run().await;
}
