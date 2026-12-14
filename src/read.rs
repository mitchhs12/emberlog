//! Stateless native reads over one set of published WAL views.

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    broker::{BrokerError, scan_views},
    model::{QueryResponse, StoredRecord},
    query::QuerySpec,
    wal::{OrderKey, PublishedWal, ScanStats},
};

pub(crate) enum Paging {
    Once,
    First,
    After(String),
}

pub(crate) enum Read {
    Search(QuerySpec, Paging),
    Replay {
        partition: u16,
        offset: u64,
        until: Option<u64>,
        limit: usize,
    },
}

#[derive(Serialize)]
pub(crate) struct Page {
    #[serde(flatten)]
    pub data: QueryResponse,
    #[serde(flatten)]
    position: Option<Position>,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Position {
    Search {
        high_watermarks: Vec<u64>,
        next_cursor: Option<String>,
    },
    Replay {
        partition: u16,
        next_offset: u64,
        until: u64,
    },
}

impl Page {
    fn new(records: Vec<StoredRecord>, position: Option<Position>) -> Self {
        Self {
            data: QueryResponse {
                count: records.len(),
                records,
            },
            position,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    version: u8,
    after: OrderKey,
    until: Vec<u64>,
    checksum: [u8; 32],
}

const INVALID: BrokerError =
    BrokerError::InvalidRead("invalid cursor, changed query or unavailable history");

impl Cursor {
    // Detect mistakes and accidental cross-log use. This is an unkeyed
    // checksum, never an authorization mechanism. Page size may change.
    fn checksum(&self, spec: &QuerySpec, views: &[PublishedWal]) -> [u8; 32] {
        let origins: Vec<_> = views
            .iter()
            .zip(&self.until)
            .map(|(view, &end)| if end == 0 { None } else { view.origin() })
            .collect();
        let binding = (
            self.version,
            self.after,
            &self.until,
            origins,
            &spec.selector,
            &spec.contains,
            spec.start_ns,
            spec.end_ns,
            spec.direction,
        );
        Sha256::digest(serde_json::to_vec(&binding).expect("serializable query")).into()
    }

    fn encode(after: OrderKey, until: &[u64], spec: &QuerySpec, views: &[PublishedWal]) -> String {
        let mut cursor = Self {
            version: 1,
            after,
            until: until.to_vec(),
            checksum: [0; 32],
        };
        cursor.checksum = cursor.checksum(spec, views);
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&cursor).expect("serializable cursor"))
    }

    fn decode(token: &str, spec: &QuerySpec, views: &[PublishedWal]) -> Result<Self, BrokerError> {
        if token.len() > 8192 {
            return Err(INVALID);
        }
        let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| INVALID)?;
        let cursor: Self = serde_json::from_slice(&bytes).map_err(|_| INVALID)?;
        let (time, partition, offset) = cursor.after;
        if cursor.version != 1
            || cursor.until.len() != views.len()
            || !(spec.start_ns..=spec.end_ns).contains(&time)
            || cursor
                .until
                .get(usize::from(partition))
                .is_none_or(|&end| offset >= end)
            || views
                .iter()
                .zip(&cursor.until)
                .any(|(view, &end)| end > view.next_offset)
            || cursor.checksum != cursor.checksum(spec, views)
        {
            return Err(INVALID);
        }
        Ok(cursor)
    }
}

impl Read {
    pub fn execute(self, views: &[PublishedWal]) -> Result<(Page, ScanStats), BrokerError> {
        match self {
            Self::Replay {
                partition,
                offset,
                until,
                limit,
            } => {
                let view = views
                    .get(usize::from(partition))
                    .ok_or(BrokerError::InvalidRead("unknown partition"))?;
                let until = until.unwrap_or(view.next_offset);
                if offset > until || until > view.next_offset {
                    return Err(BrokerError::InvalidRead(
                        "expected offset <= until <= committed end",
                    ));
                }
                let next_offset = until.min(offset.saturating_add(limit as u64));
                let mut stats = ScanStats::default();
                let rows = view.replay(offset, next_offset, &mut stats)?;
                let position = Position::Replay {
                    partition,
                    next_offset,
                    until,
                };
                Ok((Page::new(rows, Some(position)), stats))
            }
            Self::Search(spec, Paging::Once) => {
                let (rows, stats) = scan_views(views, &spec, None, None)?;
                Ok((Page::new(rows, None), stats))
            }
            Self::Search(mut spec, paging) => {
                let (after, high_watermarks) = if let Paging::After(token) = paging {
                    let cursor = Cursor::decode(&token, &spec, views)?;
                    (Some(cursor.after), cursor.until)
                } else {
                    (None, views.iter().map(|v| v.next_offset).collect())
                };
                // One extra match distinguishes a full last page from a continuation.
                let limit = spec.limit;
                spec.limit += 1;
                let (mut rows, stats) = scan_views(views, &spec, after, Some(&high_watermarks))?;
                let next_cursor = (rows.len() > limit).then(|| {
                    rows.truncate(limit);
                    let row = rows.last().expect("positive limit");
                    Cursor::encode(
                        (row.timestamp_ns, row.partition, row.offset),
                        &high_watermarks,
                        &spec,
                        views,
                    )
                });
                let position = Position::Search {
                    high_watermarks,
                    next_cursor,
                };
                Ok((Page::new(rows, Some(position)), stats))
            }
        }
    }
}
