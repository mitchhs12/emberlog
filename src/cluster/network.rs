//! Private loopback RPCs. Pin the entire ordered membership and target node
//! on each call so mismatched cluster configurations cannot form a quorum.

use std::{io, sync::Arc};

use axum::{
    Json,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use openraft::{
    BasicNode, RaftNetwork, RaftNetworkFactory,
    error::{InstallSnapshotError, RPCError, RaftError, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    },
};
use serde::{Serialize, de::DeserializeOwned};

use super::{Node, TypeConfig};

const IDENTITY: &str = "x-emberlog-peer";
type RpcError = RPCError<u64, BasicNode, RaftError<u64>>;

pub(super) struct Network {
    pub client: reqwest::Client,
    pub identity: String,
}

pub(super) struct Peer {
    client: reqwest::Client,
    address: String,
    identity: String,
}

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Peer;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        Peer {
            client: self.client.clone(),
            address: node.addr.clone(),
            identity: format!("{}:{target}", self.identity),
        }
    }
}

impl Peer {
    async fn send<T: DeserializeOwned>(
        &self,
        path: &str,
        rpc: &impl Serialize,
        options: &RPCOption,
    ) -> Result<T, RpcError> {
        let result: Result<_, reqwest::Error> = async {
            self.client
                .post(format!("http://{}/raft/{path}", self.address))
                .header(IDENTITY, &self.identity)
                .timeout(options.hard_ttl())
                .json(rpc)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await
        }
        .await;
        result.map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))
    }
}

impl RaftNetwork<TypeConfig> for Peer {
    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RpcError> {
        self.send("append", &request, &option).await
    }

    async fn vote(
        &mut self,
        request: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RpcError> {
        self.send("vote", &request, &option).await
    }

    async fn install_snapshot(
        &mut self,
        _: InstallSnapshotRequest<TypeConfig>,
        _: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        Err(RPCError::Unreachable(Unreachable::new(&io::Error::other(
            "snapshot transfer disabled",
        ))))
    }
}

fn check(node: &Node, headers: &HeaderMap) -> Result<(), StatusCode> {
    if headers
        .get(IDENTITY)
        .is_some_and(|v| v.as_bytes() == node.identity.as_bytes())
    {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}

pub(super) async fn append(
    State(node): State<Arc<Node>>,
    headers: HeaderMap,
    Json(rpc): Json<AppendEntriesRequest<TypeConfig>>,
) -> Result<Json<AppendEntriesResponse<u64>>, StatusCode> {
    check(&node, &headers)?;
    node.raft
        .append_entries(rpc)
        .await
        .map(Json)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

pub(super) async fn vote(
    State(node): State<Arc<Node>>,
    headers: HeaderMap,
    Json(rpc): Json<VoteRequest<u64>>,
) -> Result<Json<VoteResponse<u64>>, StatusCode> {
    check(&node, &headers)?;
    node.raft
        .vote(rpc)
        .await
        .map(Json)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}
