//! Only dial a node at its configured address. An RPC must name the correct
//! recipient and, over TLS, its sender must match the authenticated certificate.

use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex},
    time::Instant,
};

use axum::{
    Extension, Json,
    extract::State,
    http::{HeaderMap, StatusCode},
};
use openraft::{
    BasicNode, RaftNetwork, RaftNetworkFactory,
    error::{InstallSnapshotError, RPCError, RaftError, RemoteError, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    },
};
use serde::{Serialize, de::DeserializeOwned};

use super::{
    Node, TypeConfig,
    transport::{Clients, PeerId},
};

const IDENTITY: &str = "x-emberlog-peer";
type RpcError = RPCError<u64, BasicNode, RaftError<u64>>;
type InstallResult = Result<InstallSnapshotResponse<u64>, RaftError<u64, InstallSnapshotError>>;

// A matched log index can look current on an idle, disconnected peer.
// Track responses independently, using only the local monotonic clock.
#[derive(Clone, Default)]
pub(super) struct Contacts(Arc<Mutex<BTreeMap<u64, Instant>>>);

impl Contacts {
    pub fn age_ms(&self, id: u64) -> Option<u64> {
        let times = self.0.lock().ok()?;
        u64::try_from(times.get(&id)?.elapsed().as_millis()).ok()
    }

    pub fn replied_since(&self, id: u64, start: Instant) -> bool {
        self.0
            .lock()
            .is_ok_and(|times| times.get(&id).is_some_and(|t| *t >= start))
    }

    fn observe(&self, id: u64) {
        if let Ok(mut times) = self.0.lock() {
            times.insert(id, Instant::now());
        }
    }
}

pub(super) struct Network {
    pub contacts: Contacts,
    clients: Clients,
    members: BTreeMap<u64, BasicNode>,
    group: String,
    local: u64,
    tls: bool,
}

impl Network {
    pub fn new(
        clients: Clients,
        group: String,
        members: &BTreeMap<u64, BasicNode>,
        local: u64,
        tls: bool,
    ) -> Self {
        Self {
            contacts: Contacts::default(),
            clients,
            members: members.clone(),
            group,
            local,
            tls,
        }
    }
}

pub(super) struct Peer {
    contacts: Contacts,
    target: u64,
    client: Option<reqwest::Client>,
    base: String,
    identity: String,
}

impl RaftNetworkFactory<TypeConfig> for Network {
    type Network = Peer;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        // RaftNetworkFactory is infallible. Refuse to dial mismatched
        // membership entries, including on replay of a stale journal.
        let client = self
            .clients
            .get(&target)
            .filter(|_| target != self.local && self.members.get(&target) == Some(node))
            .cloned();
        let scheme = if self.tls { "https" } else { "http" };
        Peer {
            contacts: self.contacts.clone(),
            target,
            client,
            base: format!("{scheme}://{}/raft", node.addr),
            identity: format!("{}:{target}", self.group),
        }
    }
}

impl Peer {
    async fn send<T: DeserializeOwned>(
        &self,
        path: &str,
        rpc: &impl Serialize,
        options: &RPCOption,
    ) -> Result<T, Unreachable> {
        let client = self.client.as_ref().ok_or_else(|| {
            Unreachable::new(&io::Error::other("peer outside configured catalog"))
        })?;
        let result: Result<_, reqwest::Error> = async {
            client
                .post(format!("{}/{path}", self.base))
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
        let reply = result.map_err(|e| Unreachable::new(&e))?;
        self.contacts.observe(self.target);
        Ok(reply)
    }
}

impl RaftNetwork<TypeConfig> for Peer {
    async fn append_entries(
        &mut self,
        request: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RpcError> {
        Ok(self.send("append", &request, &option).await?)
    }

    async fn vote(
        &mut self,
        request: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RpcError> {
        Ok(self.send("vote", &request, &option).await?)
    }

    async fn install_snapshot(
        &mut self,
        request: InstallSnapshotRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        // Preserve SnapshotMismatch so a sender can restart at offset zero
        // when a receiver restarts in the middle of a transfer.
        let reply: InstallResult = self.send("snapshot", &request, &option).await?;
        reply.map_err(|error| RemoteError::new(self.target, error).into())
    }
}

fn check(
    node: &Node,
    headers: &HeaderMap,
    peer: Option<Extension<PeerId>>,
    source: u64,
) -> Result<(), StatusCode> {
    let recipient_ok = headers
        .get(IDENTITY)
        .is_some_and(|v| v.as_bytes() == node.identity.as_bytes());
    let authenticated = peer.map(|Extension(PeerId(id))| id);
    if recipient_ok
        && node.catalog.contains_key(&source)
        && sender_matches(node.id, source, node.peer_tls, authenticated)
    {
        Ok(())
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}

fn sender_matches(local: u64, source: u64, tls: bool, authenticated: Option<u64>) -> bool {
    source != local && source != 0 && authenticated == tls.then_some(source)
}

pub(super) async fn append(
    State(node): State<Arc<Node>>,
    headers: HeaderMap,
    peer: Option<Extension<PeerId>>,
    Json(rpc): Json<AppendEntriesRequest<TypeConfig>>,
) -> Result<Json<AppendEntriesResponse<u64>>, StatusCode> {
    check(&node, &headers, peer, rpc.vote.leader_id.node_id)?;
    node.raft
        .append_entries(rpc)
        .await
        .map(Json)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

pub(super) async fn vote(
    State(node): State<Arc<Node>>,
    headers: HeaderMap,
    peer: Option<Extension<PeerId>>,
    Json(rpc): Json<VoteRequest<u64>>,
) -> Result<Json<VoteResponse<u64>>, StatusCode> {
    check(&node, &headers, peer, rpc.vote.leader_id.node_id)?;
    node.raft
        .vote(rpc)
        .await
        .map(Json)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
}

pub(super) async fn install_snapshot(
    State(node): State<Arc<Node>>,
    headers: HeaderMap,
    peer: Option<Extension<PeerId>>,
    Json(rpc): Json<InstallSnapshotRequest<TypeConfig>>,
) -> Result<Json<InstallResult>, StatusCode> {
    check(&node, &headers, peer, rpc.vote.leader_id.node_id)?;
    Ok(Json(node.raft.install_snapshot(rpc).await))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tls_sender_must_match_candidate_or_leader() {
        assert!(sender_matches(1, 2, true, Some(2)));
        assert!(!sender_matches(1, 2, true, Some(3)));
        assert!(!sender_matches(1, 2, true, None));
        assert!(!sender_matches(1, 1, true, Some(1)));
        assert!(!sender_matches(1, 0, true, Some(0)));
        assert!(sender_matches(1, 2, false, None));
    }

    #[tokio::test]
    async fn addresses_from_raft_must_match_the_catalog() {
        let members = BTreeMap::from([(2, BasicNode::new("127.0.0.1:4202"))]);
        let clients = BTreeMap::from([(2, reqwest::Client::new())]);
        let mut network = Network::new(clients, "group".into(), &members, 1, false);
        assert!(network.new_client(2, &members[&2]).await.client.is_some());
        let wrong = BasicNode::new("127.0.0.1:4102");
        assert!(network.new_client(2, &wrong).await.client.is_none());
        assert!(network.new_client(4, &wrong).await.client.is_none());
    }
}
