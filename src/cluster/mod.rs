//! Raft replication with an immutable address catalog and changeable voter set.
//! This command has a separate journal and never imports a single-node WAL.

mod admin;
mod machine;
mod network;
#[cfg(test)]
mod partition_test;
mod store;
mod transport;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    fs,
    future::Future,
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use clap::Args;
use openraft::{BasicNode, Config, Raft, SnapshotPolicy};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::{sync::Semaphore, time::timeout};

use crate::{
    api::{ApiError, NativeQueryParams, ReplayParams, validate_native_records},
    broker::BrokerError,
    config::DEFAULT_MAX_BODY_BYTES,
    model::{AppendRequest, AppendResponse, PendingRecord, RecordPosition, now_ns},
};

const PARTITIONS: usize = 4;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Batch {
    ingested_at_ns: i64,
    records: Vec<PendingRecord>,
}

openraft::declare_raft_types!(TypeConfig:
    D = Batch,
    R = Vec<RecordPosition>,
    SnapshotData = tokio::fs::File,
);

type Entry = openraft::Entry<TypeConfig>;
type LogId = openraft::LogId<u64>;

#[derive(Debug, Args)]
pub struct ClusterArgs {
    /// Create a new voter in an empty directory. Omit on every restart.
    #[arg(long)]
    init: bool,
    /// One-based position of this voter in the ordered member list.
    #[arg(long)]
    node_id: u64,
    /// Ordered peer addresses, including all future learners. Use the same list on every node.
    #[arg(long, value_delimiter = ',')]
    members: Vec<SocketAddr>,
    /// Unique identifier shared by this group, pinned in each journal.
    #[arg(long)]
    cluster_id: String,
    /// Bootstrap with the first 3 or 5 addresses. Later changes use Raft membership.
    #[arg(long)]
    initial_voters: Option<usize>,
    /// Local API and dashboard listener, required separately when using mutual TLS.
    #[arg(long)]
    client_bind: Option<SocketAddr>,
    /// File with a random bearer token for local administration (disabled if absent).
    #[arg(long)]
    admin_token_file: Option<PathBuf>,
    /// Create a snapshot after this many new Raft log entries.
    #[arg(long, default_value_t = 4096)]
    snapshot_logs: u64,
    /// Log entries to keep behind the snapshot for incremental catch-up.
    #[arg(long, default_value_t = 128)]
    retain_logs: u64,
    #[command(flatten)]
    transport: transport::TransportArgs,
    /// Dedicated directory for this voter. Never share it with serve or another voter.
    #[arg(long)]
    data_dir: PathBuf,
}

impl ClusterArgs {
    fn initial(&self) -> usize {
        self.initial_voters.unwrap_or(self.members.len())
    }

    fn catalog(&self) -> Result<BTreeMap<u64, BasicNode>> {
        ensure!(
            matches!(self.initial(), 3 | 5) && (self.initial()..=9).contains(&self.members.len()),
            "expected three or five initial voters in a catalog of up to nine peers"
        );
        ensure!(
            self.members.iter().collect::<BTreeSet<_>>().len() == self.members.len(),
            "each voter needs a unique address"
        );
        ensure!(
            (16..=64).contains(&self.cluster_id.len())
                && self
                    .cluster_id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "use a unique 16-64 character alphanumeric cluster id"
        );
        ensure!(
            self.snapshot_logs > 0 && self.retain_logs < self.snapshot_logs,
            "retain-logs must be below a positive snapshot-logs"
        );
        ensure!(
            self.transport.enabled() == self.client_bind.is_some(),
            "mutual TLS and a separate --client-bind must be configured together"
        );
        ensure!(
            self.client_bind.is_none_or(|addr| addr.ip().is_loopback()),
            "client-bind must be a loopback address"
        );
        let mut voters = BTreeMap::new();
        for (id, address) in (1_u64..).zip(&self.members) {
            ensure!(
                (self.transport.enabled() || address.ip().is_loopback())
                    && !address.ip().is_unspecified()
                    && !address.ip().is_multicast()
                    && address.port() != 0,
                "use a fixed peer address and configure mutual TLS for non-loopback peers"
            );
            voters.insert(id, BasicNode::new(address.to_string()));
        }
        ensure!(
            voters.contains_key(&self.node_id),
            "node id outside membership"
        );
        Ok(voters)
    }
}

struct Node {
    id: u64,
    raft: Raft<TypeConfig>,
    view: machine::SharedView,
    identity: String,
    readers: Arc<Semaphore>,
    proposals: Semaphore,
    peer_tls: bool,
    contacts: network::Contacts,
    catalog: BTreeMap<u64, BasicNode>,
    admin: Option<admin::Admin>,
    monitor: crate::dashboard::Monitor,
    stopping: tokio::sync::watch::Sender<bool>,
}

impl Node {
    fn unavailable(&self) -> Response {
        let leader = self.raft.metrics().borrow().current_leader;
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": "leader or quorum unavailable", "leader": leader
            })),
        )
            .into_response()
    }
}

fn cluster_status(node: &Node) -> serde_json::Value {
    let metrics = node.raft.metrics().borrow().clone();
    let membership = metrics.membership_config.membership();
    let voters = membership.voter_ids().collect::<Vec<_>>();
    let learners = membership.learner_ids().collect::<Vec<_>>();
    let peers = membership.nodes().map(|(id, peer)| {
        let matched = if *id == node.id {
            metrics.last_log_index
        } else {
            metrics.replication.as_ref().and_then(|progress| progress.get(id))
                .and_then(|log| log.as_ref()).map(|log| log.index)
        };
        json!({"id":id,"address":peer.addr,"matched":matched,
               "contact_ms":node.contacts.age_ms(*id),
               "lag":metrics.last_log_index.zip(matched).map(|(last, index)|last.saturating_sub(index))})
    }).collect::<Vec<_>>();
    json!({
        "id": node.id, "term": metrics.current_term, "role": format!("{:?}", metrics.state),
        "leader": metrics.current_leader, "voters":voters, "learners":learners,
        "joint":membership.get_joint_config().len() > 1, "configurations":membership.get_joint_config(),
        "last_log":metrics.last_log_index, "snapshot":metrics.snapshot.map(|id| id.index),
        "purged":metrics.purged.map(|id|id.index), "quorum_age_ms":metrics.millis_since_quorum_ack,
        "peers":peers, "tls":node.peer_tls, "healthy":metrics.running_state.is_ok()
    })
}

async fn status(State(node): State<Arc<Node>>) -> Response {
    let mut status = cluster_status(&node);
    if status["healthy"] != true {
        return node.unavailable();
    }
    let Ok(view) = node.view.read() else {
        return node.unavailable();
    };
    status["last_applied"] = json!(view.applied.map_or(0, |id| id.index));
    status["partitions"] = json!(
        view.partitions
            .iter()
            .map(|p| p.next_offset)
            .collect::<Vec<_>>()
    );
    Json(status).into_response()
}

async fn dashboard_data(State(node): State<Arc<Node>>) -> Response {
    let mut status = cluster_status(&node);
    let Ok(view) = node.view.read().map(|v| v.clone()) else {
        return node.unavailable();
    };
    status["last_applied"] = json!(view.applied.map_or(0, |id| id.index));
    let partitions: Vec<_> = view
        .partitions
        .iter()
        .map(|p| crate::dashboard::partition(p, None, status["healthy"] == true))
        .collect();
    node.monitor.response(&partitions, Some(&status))
}

async fn append(State(node): State<Arc<Node>>, Json(request): Json<AppendRequest>) -> Response {
    let records = match validate_native_records(request.records) {
        Ok(rows) => rows,
        Err(error) => return error.into_response(),
    };
    let Ok(_permit) = node.proposals.try_acquire() else {
        node.monitor.failed();
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    let batch = Batch {
        ingested_at_ns: now_ns(),
        records,
    };
    let started = std::time::Instant::now();
    let write = async {
        // Avoid accumulating proposals on an isolated former leader.
        node.raft.ensure_linearizable().await.ok()?;
        node.raft.client_write(batch).await.ok()
    };
    let Ok(Some(reply)) = timeout(REQUEST_TIMEOUT, write).await else {
        node.monitor.failed();
        return node.unavailable();
    };
    node.monitor.ack(reply.data.len(), started.elapsed());
    (
        StatusCode::CREATED,
        Json(AppendResponse {
            accepted: reply.data.len(),
            durability: "quorum",
            positions: reply.data,
        }),
    )
        .into_response()
}

async fn tail(
    State(node): State<Arc<Node>>,
    Query(params): Query<crate::api::TailParams>,
) -> Response {
    if !matches!(
        timeout(REQUEST_TIMEOUT, node.raft.ensure_linearizable()).await,
        Ok(Ok(_))
    ) {
        return node.unavailable();
    }
    let id = node.id;
    let metrics = node.raft.metrics();
    let term = metrics.borrow().current_term;
    let Ok(receiver) = node.view.read().map(|view| view.tail.subscribe()) else {
        return node.unavailable();
    };
    crate::api::tail_response(
        params,
        receiver,
        None,
        node.stopping.subscribe(),
        move || {
            let current = metrics.borrow();
            current.running_state.is_ok()
                && current.current_term == term
                && current.current_leader == Some(id)
                && current
                    .millis_since_quorum_ack
                    .is_some_and(|age| age < 1200)
        },
    )
    .into_response()
}

async fn query(State(node): State<Arc<Node>>, Query(params): Query<NativeQueryParams>) -> Response {
    read(node, params.into_read()).await
}

async fn replay(State(node): State<Arc<Node>>, Query(params): Query<ReplayParams>) -> Response {
    read(node, params.into_read()).await
}

async fn read(node: Arc<Node>, request: Result<crate::read::Read, ApiError>) -> Response {
    let request = match request {
        Ok(spec) => spec,
        Err(error) => return error.into_response(),
    };
    let Ok(permit) = node.readers.clone().try_acquire_owned() else {
        return StatusCode::TOO_MANY_REQUESTS.into_response();
    };
    if !matches!(
        timeout(REQUEST_TIMEOUT, node.raft.ensure_linearizable()).await,
        Ok(Ok(_))
    ) {
        return node.unavailable();
    }
    let Ok(view) = node.view.read().map(|v| v.clone()) else {
        return node.unavailable();
    };
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        // Keep the entire generation pinned through the last file read.
        let page = request.execute(&view.partitions);
        drop(view);
        page
    })
    .await;
    match result {
        Ok(Ok((page, _))) => Json(page).into_response(),
        Ok(Err(error @ BrokerError::InvalidRead(_))) => {
            ApiError::from_broker(error).into_response()
        }
        _ => node.unavailable(),
    }
}

fn routers(node: &Arc<Node>) -> (Router, Router) {
    let mut public = Router::new()
        .route("/v1/records", post(append).get(query))
        .route("/v1/replay", get(replay))
        .route("/v1/tail", get(tail))
        .route("/cluster/status", get(status))
        .route("/dashboard/data", get(dashboard_data))
        .merge(crate::dashboard::routes())
        .layer(DefaultBodyLimit::max(DEFAULT_MAX_BODY_BYTES));
    if node.admin.is_some() {
        public = public.merge(admin::routes());
    }
    let peers = Router::new()
        .route("/raft/append", post(network::append))
        .route("/raft/vote", post(network::vote))
        .route("/raft/snapshot", post(network::install_snapshot))
        .layer(DefaultBodyLimit::max(8 * DEFAULT_MAX_BODY_BYTES));
    (
        public.with_state(node.clone()),
        peers.with_state(node.clone()),
    )
}

#[cfg(test)]
fn raft_config() -> Result<Arc<Config>> {
    configured_raft(4096, 128)
}

fn configured_raft(snapshot_logs: u64, retain_logs: u64) -> Result<Arc<Config>> {
    Ok(Arc::new(
        Config {
            cluster_name: "emberlog".to_owned(),
            heartbeat_interval: 150,
            election_timeout_min: 600,
            election_timeout_max: 1200,
            max_payload_entries: 4,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(snapshot_logs),
            snapshot_max_chunk_size: 128 * 1024,
            install_snapshot_timeout: 120_000,
            replication_lag_threshold: snapshot_logs.saturating_add(retain_logs.max(1)),
            max_in_snapshot_log_to_keep: retain_logs,
            purge_batch_size: 1,
            ..Config::default()
        }
        .validate()?,
    ))
}

// Creation is an explicit operation. A missing journal must never silently
// erase an existing voter's term and voting history.
fn open_journal(args: &ClusterArgs, identity: &str) -> Result<store::Store> {
    if args.init {
        fs::create_dir_all(&args.data_dir)?;
        ensure!(
            fs::read_dir(&args.data_dir)?.next().is_none(),
            "--init requires a new empty directory"
        );
    }
    let path = args.data_dir.join("raft.redb");
    if !args.init {
        ensure!(
            path.symlink_metadata()?.is_file(),
            "expected an existing voter journal"
        );
        for item in fs::read_dir(&args.data_dir)? {
            let item = item?;
            ensure!(
                item.file_name() == "raft.redb"
                    || (item.file_type()?.is_dir()
                        && (item.file_name() == store::SNAPSHOT_DIR
                            || item
                                .file_name()
                                .to_string_lossy()
                                .starts_with(machine::VIEW_PREFIX))),
                "unexpected file in voter directory"
            );
        }
    }
    store::Store::open(&path, identity.as_bytes())
}

/// Run a Raft node with a loopback client API and optional mutual TLS for peers.
///
/// # Errors
/// Returns an error on invalid configuration, journal failures or listener shutdown errors.
pub async fn serve(
    args: ClusterArgs,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    let catalog = args.catalog()?;
    let advertised = args.members[usize::try_from(args.node_id - 1)?];
    let address = args.client_bind.unwrap_or(advertised);
    let listener = tokio::net::TcpListener::bind(address).await?;
    let admin = args
        .admin_token_file
        .as_deref()
        .map(admin::Admin::load)
        .transpose()?;
    let peer_tls = args.transport.enabled();
    let transport = args
        .transport
        .prepare(advertised, args.node_id, &catalog)
        .await?;
    let mut group = format!(
        "v1:{}:{}",
        args.cluster_id,
        args.members
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",")
    );
    // Preserve the original journal identity for unchanged loopback groups.
    if peer_tls || args.initial() != catalog.len() {
        write!(group, ":bootstrap-{}:tls-{peer_tls}", args.initial())?;
    }
    let identity = format!("{group}:{}", args.node_id);
    let storage = open_journal(&args, &identity)?;
    let (machine, view) =
        machine::Machine::in_voter_dir(&args.data_dir, &identity, storage.clone())?;
    let config = configured_raft(args.snapshot_logs, args.retain_logs)?;
    let network = network::Network::new(transport.client, group, &catalog, args.node_id, peer_tls);
    let contacts = network.contacts.clone();
    let raft = Raft::new(args.node_id, config, network, storage, machine).await?;
    if args.node_id == 1 && !raft.is_initialized().await? {
        let members: BTreeMap<_, _> = catalog
            .iter()
            .take(args.initial())
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        raft.initialize(members).await?;
    }
    let node = Arc::new(Node {
        id: args.node_id,
        raft: raft.clone(),
        view,
        identity,
        contacts,
        catalog,
        admin,
        peer_tls,
        readers: Arc::new(Semaphore::new(4)),
        proposals: Semaphore::new(32),
        monitor: crate::dashboard::Monitor::new(),
        stopping: tokio::sync::watch::channel(false).0,
    });
    let (public, peers) = routers(&node);
    let shutdown = async move {
        shutdown.await;
        node.stopping.send_replace(true);
    };
    tracing::info!(address=%listener.local_addr()?, %advertised, id=args.node_id, peer_tls, "EmberLog cluster node listening");
    let result: Result<()> = if let Some(server) = transport.server {
        tokio::select! {
            res = axum::serve(listener, public).with_graceful_shutdown(shutdown) => res.map_err(Into::into),
            res = server.serve(peers) => res,
        }
    } else {
        axum::serve(listener, public.merge(peers))
            .with_graceful_shutdown(shutdown)
            .await
            .map_err(Into::into)
    };
    raft.shutdown().await?;
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(path: PathBuf) -> ClusterArgs {
        ClusterArgs {
            node_id: 1,
            transport: transport::TransportArgs::default(),
            initial_voters: None,
            client_bind: None,
            admin_token_file: None,
            snapshot_logs: 4096,
            retain_logs: 128,
            init: true,
            members: (1..=3)
                .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
                .collect(),
            cluster_id: "0123456789abcdef".to_owned(),
            data_dir: path,
        }
    }

    #[test]
    fn plaintext_catalog_requires_distinct_loopback_addresses() {
        let mut cfg = args(PathBuf::new());
        assert_eq!(cfg.catalog().unwrap().len(), 3);
        cfg.node_id = 0;
        assert!(cfg.catalog().is_err());
        cfg.node_id = 1;
        cfg.members[2] = cfg.members[1];
        assert!(cfg.catalog().is_err());
        cfg.members[2] = "0.0.0.0:8080".parse().unwrap();
        assert!(cfg.catalog().is_err());
        cfg.members.pop();
        assert!(cfg.catalog().is_err());
    }

    #[test]
    fn restart_requires_the_original_journal_and_init_refuses_existing_data() {
        let root = tempfile::tempdir().unwrap();
        let mut cfg = args(root.path().to_owned());
        cfg.init = false;
        assert!(open_journal(&cfg, "one").is_err());
        assert!(!cfg.data_dir.join("raft.redb").exists());
        cfg.init = true;
        drop(open_journal(&cfg, "one").unwrap());
        assert!(open_journal(&cfg, "one").is_err());
        cfg.init = false;
        assert!(open_journal(&cfg, "other").is_err());
        drop(open_journal(&cfg, "one").unwrap());

        let other = tempfile::tempdir().unwrap();
        cfg.data_dir = other.path().to_owned();
        cfg.init = true;
        fs::write(cfg.data_dir.join("manifest.json"), b"preserve").unwrap();
        assert!(open_journal(&cfg, "one").is_err());
        assert!(!cfg.data_dir.join("raft.redb").exists());
    }
}
