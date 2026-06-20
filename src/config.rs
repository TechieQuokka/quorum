//! CLI configuration and cluster membership.
//!
//! Example:
//! ```text
//! cargo run -- --id 1 --port 7001 --peers 2=localhost:7002,3=localhost:7003
//! ```

use std::collections::HashMap;

use clap::Parser;

use crate::raft::NodeId;

/// Command-line arguments for a single node.
#[derive(Parser, Debug)]
#[command(about = "quorum: a toy Raft key-value store (learning only)")]
pub struct Cli {
    /// This node's identity.
    #[arg(long)]
    pub id: NodeId,

    /// HTTP port this node listens on (client API + Raft RPC).
    #[arg(long)]
    pub port: u16,

    /// Peer list as `id=host:port` pairs, comma-separated.
    /// Example: `2=localhost:7002,3=localhost:7003`
    #[arg(long, default_value = "")]
    pub peers: String,
}

/// Resolved configuration used to boot the node.
#[derive(Debug, Clone)]
pub struct Config {
    pub id: NodeId,
    pub port: u16,
    /// Peer node ids (everyone except self).
    pub peers: Vec<NodeId>,
    /// Address book for every node in the cluster, including self.
    /// Used to call peers and to build leader-redirect URLs.
    pub addrs: HashMap<NodeId, String>,
}

impl Config {
    pub fn from_cli(cli: Cli) -> Self {
        let mut addrs = HashMap::new();
        addrs.insert(cli.id, format!("127.0.0.1:{}", cli.port));

        let mut peers = Vec::new();
        for (id, addr) in parse_peers(&cli.peers).expect("invalid --peers") {
            peers.push(id);
            addrs.insert(id, addr);
        }

        Config {
            id: cli.id,
            port: cli.port,
            peers,
            addrs,
        }
    }
}

/// Parse a single `--peers` value of the form `2=localhost:7002,3=localhost:7003`.
fn parse_peers(s: &str) -> Result<Vec<(NodeId, String)>, String> {
    let mut out = Vec::new();
    for pair in s.split(',').filter(|p| !p.is_empty()) {
        let (id, addr) = pair
            .split_once('=')
            .ok_or_else(|| format!("invalid peer `{pair}`, expected `id=host:port`"))?;
        let id: NodeId = id
            .parse()
            .map_err(|_| format!("invalid peer id `{id}`"))?;
        out.push((id, addr.to_string()));
    }
    Ok(out)
}
