//! Drop RPCs in both directions while all three real Raft cores keep running.

use std::sync::{
    OnceLock, Weak,
    atomic::{AtomicU64, Ordering},
};

use openraft::{
    RaftNetwork, RaftNetworkFactory,
    error::{InstallSnapshotError, RPCError, RaftError, RemoteError, Unreachable},
    network::RPCOption,
    raft::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    },
};

use super::*;
use crate::query::{Direction, QuerySpec};

type Replica = Raft<TypeConfig>;
type RpcError = RPCError<u64, BasicNode, RaftError<u64>>;

#[derive(Default)]
struct Links {
    // Weak references avoid a cycle through each core's network factory.
    peers: OnceLock<BTreeMap<u64, Weak<Replica>>>,
    isolated: AtomicU64,
}

struct Factory(u64, Arc<Links>);
struct Link {
    source: u64,
    target: u64,
    links: Arc<Links>,
}

impl RaftNetworkFactory<TypeConfig> for Factory {
    type Network = Link;

    async fn new_client(&mut self, target: u64, _: &BasicNode) -> Link {
        Link {
            source: self.0,
            target,
            links: self.1.clone(),
        }
    }
}

impl Link {
    fn peer(&self) -> Result<Arc<Replica>, Unreachable> {
        let isolated = self.links.isolated.load(Ordering::SeqCst);
        self.links
            .peers
            .get()
            .filter(|_| isolated != self.source && isolated != self.target)
            .and_then(|peers| peers.get(&self.target))
            .and_then(Weak::upgrade)
            .ok_or_else(|| Unreachable::new(&std::io::Error::other("partitioned")))
    }
}

impl RaftNetwork<TypeConfig> for Link {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RpcError> {
        self.peer()?
            .append_entries(rpc)
            .await
            .map_err(|e| RPCError::RemoteError(RemoteError::new(self.target, e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        _: RPCOption,
    ) -> Result<VoteResponse<u64>, RpcError> {
        self.peer()?
            .vote(rpc)
            .await
            .map_err(|e| RPCError::RemoteError(RemoteError::new(self.target, e)))
    }

    async fn install_snapshot(
        &mut self,
        _: InstallSnapshotRequest<TypeConfig>,
        _: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        unreachable!("test stays below automatic snapshot threshold")
    }
}

fn batch(sequence: i64) -> Batch {
    Batch {
        ingested_at_ns: sequence + 100,
        records: vec![PendingRecord {
            timestamp_ns: sequence,
            labels: BTreeMap::from([("service".into(), "partition-test".into())]),
            line: format!("record {sequence}"),
        }],
    }
}

async fn leader(observer: &Replica, exclude: u64) -> Result<u64> {
    let metrics = observer
        .wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| m.current_leader.is_some_and(|id| id != exclude),
            "leader elected",
        )
        .await?;
    Ok(metrics.current_leader.unwrap())
}

#[tokio::test]
async fn isolated_leader_loses_its_uncommitted_suffix_after_healing() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let links = Arc::new(Links::default());
    let mut replicas = BTreeMap::new();
    let mut views = BTreeMap::new();
    let mut voters = BTreeMap::new();
    for id in 1_u64..=3 {
        let store = store::Store::open(&dir.path().join(format!("{id}.redb")), &id.to_le_bytes())?;
        let (machine, view) = machine::Machine::create(store.clone())?;
        let raft = Raft::new(
            id,
            raft_config()?,
            Factory(id, links.clone()),
            store,
            machine,
        )
        .await?;
        replicas.insert(id, Arc::new(raft));
        views.insert(id, view);
        voters.insert(id, BasicNode::new(id.to_string()));
    }
    links
        .peers
        .set(
            replicas
                .iter()
                .map(|(&id, r)| (id, Arc::downgrade(r)))
                .collect(),
        )
        .unwrap();

    let result = timeout(Duration::from_secs(30), async {
        replicas[&1].initialize(voters).await?;
        let old = leader(&replicas[&1], 0).await?;
        let first = replicas[&old].client_write(batch(1)).await?;
        for raft in replicas.values() {
            raft.wait(None)
                .applied_index_at_least(Some(first.log_id.index), "first commit")
                .await?;
        }

        links.isolated.store(old, Ordering::SeqCst);
        // Bypass the HTTP quorum preflight to force a real conflicting suffix.
        let pending = replicas[&old].client_write_ff(batch(2)).await?;
        replicas[&old]
            .wait(None)
            .log_index(Some(first.log_id.index + 1), "minority append")
            .await?;
        assert!(replicas[&old].ensure_linearizable().await.is_err());
        let observer = old % 3 + 1;
        let new = leader(&replicas[&observer], old).await?;
        let second = replicas[&new].client_write(batch(3)).await?;
        assert_eq!(views[&old].read().unwrap().applied, Some(first.log_id));
        assert_eq!(first.data[0].partition, second.data[0].partition);
        assert_eq!((first.data[0].offset, second.data[0].offset), (0, 1));

        links.isolated.store(0, Ordering::SeqCst);
        let spec = QuerySpec::new(BTreeMap::new(), None, Direction::Forward, 10);
        for (id, raft) in &replicas {
            raft.wait(None)
                .applied_index_at_least(Some(second.log_id.index), "heal")
                .await?;
            let view = views[id].read().unwrap().clone();
            assert_eq!(view.applied, Some(second.log_id));
            let (rows, _) = view.query(&spec)?;
            assert_eq!(rows.len(), 2);
            for (row, sequence, ack) in [
                (&rows[0], 1, &first.data[0]),
                (&rows[1], 3, &second.data[0]),
            ] {
                assert_eq!((row.partition, row.offset), (ack.partition, ack.offset));
                assert_eq!(row.timestamp_ns, sequence);
                assert_eq!(row.ingested_at_ns, sequence + 100);
                assert_eq!(row.line, format!("record {sequence}"));
            }
        }
        assert!(!matches!(pending.await, Ok(Ok(_))));
        Ok::<_, anyhow::Error>(())
    })
    .await;
    for raft in replicas.values() {
        raft.shutdown().await?;
    }
    result?
}
