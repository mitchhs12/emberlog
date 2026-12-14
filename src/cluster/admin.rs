//! Local-only administration, separate from peer credentials and data routes.

use std::{collections::BTreeSet, fs, path::Path, sync::Arc, time::Duration};

use anyhow::ensure;
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::time::timeout;

use super::Node;

pub(super) struct Admin {
    digest: [u8; 32],
    operation: tokio::sync::Mutex<()>,
}

impl Admin {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let token = fs::read_to_string(path)?;
        let token = token.trim();
        ensure!(
            (32..=256).contains(&token.len()) && token.bytes().all(|b| b.is_ascii_graphic()),
            "admin token must be 32 to 256 printable non-space ASCII characters"
        );
        Ok(Self {
            digest: Sha256::digest(token.as_bytes()).into(),
            operation: tokio::sync::Mutex::new(()),
        })
    }

    fn accepts(&self, headers: &HeaderMap) -> bool {
        let Some(token) = headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
        else {
            return false;
        };
        // Compare fixed-size digests, never expose the credential in status or tracing.
        let actual: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        self.digest == actual
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Learner {
    id: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Membership {
    voters: Vec<u64>,
}

enum Change {
    Join(u64),
    Retire(u64),
    Voters(Vec<u64>),
    Snapshot,
}

pub(super) fn routes() -> Router<Arc<Node>> {
    Router::new()
        .route(
            "/cluster/learners",
            post(|State(node), headers, Json(request): Json<Learner>| {
                execute(node, headers, Change::Join(request.id))
            }),
        )
        .route(
            "/cluster/retire",
            post(|State(node), headers, Json(request): Json<Learner>| {
                execute(node, headers, Change::Retire(request.id))
            }),
        )
        .route(
            "/cluster/membership",
            post(|State(node), headers, Json(request): Json<Membership>| {
                execute(node, headers, Change::Voters(request.voters))
            }),
        )
        .route(
            "/cluster/snapshot",
            post(|State(node), headers| execute(node, headers, Change::Snapshot)),
        )
        .layer(DefaultBodyLimit::max(4096))
}

fn refuse(code: StatusCode, reason: &str) -> Response {
    (code, Json(json!({"error":reason}))).into_response()
}

async fn execute(node: Arc<Node>, headers: HeaderMap, change: Change) -> Response {
    let Some(admin) = &node.admin else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !admin.accepts(&headers) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let Ok(_guard) = admin.operation.try_lock() else {
        return refuse(
            StatusCode::CONFLICT,
            "another membership or snapshot operation is running",
        );
    };
    timeout(Duration::from_secs(120), apply(&node, change))
        .await
        .unwrap_or_else(|_| node.unavailable())
}

async fn apply(node: &Node, change: Change) -> Response {
    if node.raft.ensure_linearizable().await.is_err() {
        return node.unavailable();
    }
    let metrics = node.raft.metrics().borrow().clone();
    let membership = metrics.membership_config.membership();
    let applied = metrics.last_applied.map(|id| id.index);
    let configs = membership.get_joint_config();
    if metrics
        .membership_config
        .log_id()
        .as_ref()
        .map(|id| id.index)
        > applied
    {
        return refuse(
            StatusCode::CONFLICT,
            "wait for the pending membership to commit",
        );
    }
    match change {
        Change::Join(id) => {
            let Some(member) = node.catalog.get(&id) else {
                return refuse(StatusCode::BAD_REQUEST, "unknown member ID");
            };
            if configs.len() != 1 || membership.voter_ids().any(|v| v == id) {
                return refuse(
                    StatusCode::CONFLICT,
                    "expected a non-voter and a stable configuration",
                );
            }
            if node
                .raft
                .add_learner(id, member.clone(), true)
                .await
                .is_err()
            {
                return node.unavailable();
            }
        }
        Change::Retire(id) => {
            if !node.catalog.contains_key(&id) {
                return refuse(StatusCode::BAD_REQUEST, "unknown member ID");
            }
            if configs.len() != 1 || membership.voter_ids().any(|v| v == id) {
                return refuse(StatusCode::CONFLICT, "demote the voter before removing it");
            }
            let remove = openraft::ChangeMembers::RemoveNodes(BTreeSet::from([id]));
            if membership.learner_ids().any(|v| v == id)
                && node.raft.change_membership(remove, false).await.is_err()
            {
                return node.unavailable();
            }
        }
        Change::Voters(ids) => return replace_voters(node, &metrics, &ids).await,
        Change::Snapshot => {
            if applied.is_none() || applied <= metrics.snapshot.map(|id| id.index) {
                return Json(json!({"status":"current","index":applied})).into_response();
            }
            if node.raft.trigger().snapshot().await.is_err() {
                return node.unavailable();
            }
            return (
                StatusCode::ACCEPTED,
                Json(json!({"status":"requested","index":applied})),
            )
                .into_response();
        }
    }
    Json(json!({"status":"committed"})).into_response()
}

async fn replace_voters(
    node: &Node,
    metrics: &openraft::RaftMetrics<u64, openraft::BasicNode>,
    ids: &[u64],
) -> Response {
    let membership = metrics.membership_config.membership();
    let configs = membership.get_joint_config();
    let applied = metrics.last_applied.map(|id| id.index);
    let voters = ids.iter().copied().collect::<BTreeSet<_>>();
    if !matches!(voters.len(), 3 | 5)
        || ids.len() != voters.len()
        || !voters.iter().all(|id| node.catalog.contains_key(id))
    {
        return refuse(
            StatusCode::BAD_REQUEST,
            "expected three or five distinct catalog IDs",
        );
    }
    // Retrying the intended final configuration completes interrupted joint consensus.
    if configs.len() > 1 && configs.last() != Some(&voters) {
        return refuse(
            StatusCode::CONFLICT,
            "finish the pending joint configuration first",
        );
    }
    for id in &voters {
        if membership.voter_ids().any(|v| v == *id) {
            continue;
        }
        let matched = metrics
            .replication
            .as_ref()
            .and_then(|progress| progress.get(id))
            .and_then(|log| log.as_ref())
            .map(|log| log.index);
        if !membership.learner_ids().any(|v| v == *id) || matched.is_none() || matched < applied {
            return refuse(
                StatusCode::CONFLICT,
                "add and synchronize learners before promotion",
            );
        }
    }
    // An idle member can have a matching index long after it has disconnected.
    // Probe only before entering joint consensus, never when finishing it.
    if configs.len() == 1
        && configs[0] != voters
        && !new_majority_responding(node, &configs[0], &voters).await
    {
        return refuse(
            StatusCode::CONFLICT,
            "new voters or the proposed majority did not respond",
        );
    }
    if !(configs.len() == 1 && configs[0] == voters)
        && node.raft.change_membership(voters, true).await.is_err()
    {
        return node.unavailable();
    }
    Json(json!({"status":"committed"})).into_response()
}

async fn new_majority_responding(node: &Node, old: &BTreeSet<u64>, next: &BTreeSet<u64>) -> bool {
    let since = std::time::Instant::now();
    if node.raft.trigger().heartbeat().await.is_err() {
        return false;
    }
    let live = |id: &u64| *id == node.id || node.contacts.replied_since(*id, since);
    timeout(Duration::from_secs(2), async {
        loop {
            if next.difference(old).all(live)
                && next.iter().filter(|id| live(id)).count() > next.len() / 2
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_weak_or_incorrect_credentials() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("token");
        fs::write(&file, "short").unwrap();
        assert!(Admin::load(&file).is_err());
        let token = "a".repeat(64);
        fs::write(&file, &token).unwrap();
        let admin = Admin::load(&file).unwrap();
        let mut headers = HeaderMap::new();
        assert!(!admin.accepts(&headers));
        headers.insert("authorization", "Bearer invalid".parse().unwrap());
        assert!(!admin.accepts(&headers));
        headers.insert("authorization", format!("Bearer {token}").parse().unwrap());
        assert!(admin.accepts(&headers));
    }
}
