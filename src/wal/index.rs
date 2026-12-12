//! Derived from validated WAL frames. A posting is a candidate, never a match.

use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::Arc,
};

use crate::{model::StoredRecord, query::LabelSelector};

const FRAMES_PER_BLOCK: usize = 128;
const BLOCKS_PER_PAGE: usize = u64::BITS as usize;
const MAX_TERMS: usize = 128;

#[derive(Debug, Clone)]
pub(super) struct Block {
    pub start: u64,
    pub end: u64,
    pub min: i64,
    pub max: i64,
}

#[derive(Debug, Clone)]
struct Page {
    blocks: Vec<Block>,
    // Each bit represents one block. None means this page exceeded its term
    // budget and all blocks must be checked for every selector.
    postings: Option<HashMap<u64, u64>>,
    frames: usize,
}

fn term(key: &str, value: &str) -> u64 {
    // Collisions union candidate blocks. QuerySpec::matches checks actual strings.
    let mut hasher = DefaultHasher::new();
    (key, value).hash(&mut hasher);
    hasher.finish()
}

pub(super) fn terms(selector: &LabelSelector) -> Vec<u64> {
    selector.iter().map(|(k, v)| term(k, v)).collect()
}

impl Page {
    fn new() -> Self {
        Self {
            blocks: Vec::new(),
            postings: Some(HashMap::new()),
            frames: 0,
        }
    }

    fn observe(&mut self, record: &StoredRecord, start: u64, end: u64) {
        let time = record.timestamp_ns;
        let index = self.frames / FRAMES_PER_BLOCK;
        if self.blocks.len() == index {
            self.blocks.push(Block {
                start,
                end,
                min: time,
                max: time,
            });
        } else {
            let block = &mut self.blocks[index];
            block.end = end;
            block.min = block.min.min(time);
            block.max = block.max.max(time);
        }
        self.frames += 1;
        if let Some(postings) = &mut self.postings {
            for (key, value) in &record.labels {
                *postings.entry(term(key, value)).or_default() |= 1 << index;
                if postings.len() > MAX_TERMS {
                    self.postings = None;
                    break;
                }
            }
        }
    }

    fn mask(&self, selector: &[u64]) -> u64 {
        let Some(postings) = &self.postings else {
            return u64::MAX;
        };
        let mut mask = u64::MAX;
        for term in selector {
            let Some(bits) = postings.get(term) else {
                return 0;
            };
            mask &= bits;
        }
        mask
    }
}

/// Copy-on-write shares completed pages with queries holding older snapshots.
#[derive(Clone, Debug, Default)]
pub(super) struct Index {
    pages: Arc<Vec<Arc<Page>>>,
}

impl Index {
    pub fn observe(&mut self, record: &StoredRecord, start: u64, end: u64) {
        let pages = Arc::make_mut(&mut self.pages);
        if pages
            .last()
            .is_none_or(|p| p.frames == FRAMES_PER_BLOCK * BLOCKS_PER_PAGE)
        {
            pages.push(Arc::new(Page::new()));
        }
        Arc::make_mut(pages.last_mut().expect("page was just initialized"))
            .observe(record, start, end);
    }

    pub fn candidates<'a>(
        &'a self,
        selector: &'a [u64],
    ) -> impl DoubleEndedIterator<Item = &'a Block> {
        self.pages.iter().flat_map(move |page| {
            let mask = page.mask(selector);
            let blocks = if mask == 0 { &[][..] } else { &page.blocks[..] };
            blocks
                .iter()
                .enumerate()
                .filter_map(move |(i, block)| (mask & (1 << i) != 0).then_some(block))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::RECORD_VERSION;

    fn sample() -> StoredRecord {
        StoredRecord {
            version: RECORD_VERSION,
            timestamp_ns: 7,
            ingested_at_ns: 0,
            partition: 0,
            offset: 0,
            line: String::new(),
            labels: LabelSelector::new(),
        }
    }

    #[test]
    fn postings_intersect_across_the_last_bit_and_next_page() {
        let mut index = Index::default();
        let mut row = sample();
        let page_len = FRAMES_PER_BLOCK * BLOCKS_PER_PAGE;
        for i in 0..=page_len {
            if i == 0 || i == page_len - FRAMES_PER_BLOCK {
                row.labels.insert("region".into(), "west".into());
            } else {
                row.labels.clear();
            }
            row.labels.insert("service".into(), "api".into());
            index.observe(&row, i as u64, i as u64 + 1);
        }
        let keys = [term("region", "west"), term("service", "api")];
        let positions: Vec<_> = index.candidates(&keys).rev().map(|b| b.start).collect();
        assert_eq!(positions, [(page_len - FRAMES_PER_BLOCK) as u64, 0]);
        assert_eq!(index.candidates(&keys[1..]).count(), BLOCKS_PER_PAGE + 1);
        assert_eq!(index.candidates(&[term("service", "worker")]).count(), 0);
        let pinned = index.clone();
        let end = page_len as u64 + 1;
        row.labels.insert("region".into(), "west".into());
        index.observe(&row, end, end + 1);
        assert_eq!(index.candidates(&keys).count(), 3);
        assert_eq!(pinned.candidates(&keys).count(), 2);
        assert!(Arc::ptr_eq(&index.pages[0], &pinned.pages[0]));
    }

    #[test]
    fn term_overflow_disables_negative_lookups_for_the_entire_page() {
        let mut index = Index::default();
        let mut row = sample();
        for i in 0..=MAX_TERMS {
            row.labels.insert("request".into(), i.to_string());
            index.observe(&row, i as u64, i as u64 + 1);
        }
        assert!(index.pages[0].postings.is_none());
        for key in ["0", "128", "absent"] {
            assert_eq!(index.candidates(&[term("request", key)]).count(), 2);
        }
    }
}
