//! Outbound Raft RPC client: posts JSON to a peer's `/raft/*` endpoints.
//! Any transport error returns `None`; the caller simply retries later.

use std::time::Duration;

use crate::raft::{AppendEntriesArgs, AppendEntriesResult, RequestVoteArgs, RequestVoteResult};

/// Per-call timeout so a hung peer cannot leak a task forever.
const RPC_TIMEOUT: Duration = Duration::from_millis(200);

pub async fn send_request_vote(
    client: &reqwest::Client,
    addr: &str,
    args: RequestVoteArgs,
) -> Option<RequestVoteResult> {
    post(client, addr, "request_vote", &args).await
}

pub async fn send_append_entries(
    client: &reqwest::Client,
    addr: &str,
    args: AppendEntriesArgs,
) -> Option<AppendEntriesResult> {
    post(client, addr, "append_entries", &args).await
}

async fn post<Req, Resp>(
    client: &reqwest::Client,
    addr: &str,
    path: &str,
    body: &Req,
) -> Option<Resp>
where
    Req: serde::Serialize,
    Resp: serde::de::DeserializeOwned,
{
    let url = format!("http://{addr}/raft/{path}");
    let resp = client
        .post(&url)
        .timeout(RPC_TIMEOUT)
        .json(body)
        .send()
        .await
        .ok()?;
    resp.json::<Resp>().await.ok()
}
