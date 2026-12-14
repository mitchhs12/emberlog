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
const MAX_FIELDS: usize = 32;
const FILTER_WORDS: usize = 1024;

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
    labels: Postings,
    frames: usize,
}

#[derive(Clone, Copy)]
pub(super) struct Term {
    field: u64,
    pair: u64,
}

fn digest(value: impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

fn term(key: &str, value: &str) -> Term {
    Term {
        field: digest(key),
        pair: digest((key, value)),
    }
}

pub(super) fn terms(selector: &LabelSelector) -> Vec<Term> {
    selector.iter().map(|(k, v)| term(k, v)).collect()
}

// Each word holds the same Bloom bit across 64 blocks. Three probes yield
// candidates for the entire page. A saturated filter can only add work.
#[derive(Clone, Debug, Default)]
struct Spill(Option<Box<[u64; FILTER_WORDS]>>);

impl Spill {
    fn probes(pair: u64) -> [usize; 3] {
        [0, 10, 20].map(|shift| ((pair >> shift) & 1023_u64) as usize)
    }

    fn insert(&mut self, pair: u64, blocks: u64) {
        let words = self.0.get_or_insert_with(|| Box::new([0; FILTER_WORDS]));
        for bit in Self::probes(pair) {
            words[bit] |= blocks;
        }
    }

    fn mask(&self, pair: u64) -> u64 {
        self.0.as_ref().map_or(0, |words| {
            let [x, y, z] = Self::probes(pair);
            words[x] & words[y] & words[z]
        })
    }
}

#[derive(Clone, Debug, Default)]
struct Postings {
    // A None entry stays in the table. A spilled field must never acquire
    // a partial exact map, even after other fields have also spilled.
    fields: HashMap<u64, Option<HashMap<u64, u64>>>,
    exact_count: usize,
    spill: Spill,
}

impl Postings {
    fn insert(&mut self, term: Term, bit: u64) {
        let field = if self.fields.len() < MAX_FIELDS {
            self.fields
                .entry(term.field)
                .or_insert_with(|| Some(HashMap::new()))
                .as_mut()
        } else {
            self.fields.get_mut(&term.field).and_then(Option::as_mut)
        };
        let Some(values) = field else {
            self.spill.insert(term.pair, bit);
            return;
        };
        let blocks = values.entry(term.pair).or_default();
        if *blocks == 0 {
            self.exact_count += 1;
        }
        *blocks |= bit;
        if self.exact_count > MAX_TERMS {
            let largest = self
                .fields
                .iter_mut()
                .filter(|(_, v)| v.is_some())
                .max_by_key(|(k, v)| (v.as_ref().map_or(0, HashMap::len), **k))
                .expect("nonempty exact index")
                .1;
            let evicted = largest.take().expect("exact field");
            self.exact_count -= evicted.len();
            for (pair, mask) in evicted {
                self.spill.insert(pair, mask);
            }
        }
    }

    fn mask(&self, selector: &[Term]) -> u64 {
        let mut mask = u64::MAX;
        for term in selector {
            mask &= match self.fields.get(&term.field) {
                Some(Some(values)) => values.get(&term.pair).copied().unwrap_or(0),
                None if self.fields.len() < MAX_FIELDS => 0,
                _ => self.spill.mask(term.pair),
            };
            if mask == 0 {
                break;
            }
        }
        mask
    }
}

impl Page {
    fn new() -> Self {
        Self {
            blocks: Vec::new(),
            labels: Postings::default(),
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
        for (key, value) in &record.labels {
            self.labels.insert(term(key, value), 1 << index);
        }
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

    pub fn seek(&self, relative_offset: u64) -> Option<(u64, u64)> {
        let frames = FRAMES_PER_BLOCK as u64;
        let ordinal = usize::try_from(relative_offset / frames).ok()?;
        let page = self.pages.get(ordinal / BLOCKS_PER_PAGE)?;
        let block = page.blocks.get(ordinal % BLOCKS_PER_PAGE)?;
        Some((relative_offset - relative_offset % frames, block.start))
    }

    pub fn candidates<'a>(
        &'a self,
        selector: &'a [Term],
    ) -> impl DoubleEndedIterator<Item = &'a Block> {
        self.pages.iter().flat_map(move |page| {
            let mask = page.labels.mask(selector);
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
    fn overflow_preserves_other_fields_and_every_existing_block() {
        let mut index = Index::default();
        let mut row = sample();
        let len = FRAMES_PER_BLOCK * BLOCKS_PER_PAGE;
        for i in 0..len {
            row.labels.insert("request".into(), i.to_string());
            row.labels.insert("service".into(), (i % 64).to_string());
            index.observe(&row, i as u64, i as u64 + 1);
        }
        let labels = &index.pages[0].labels;
        assert_eq!(labels.exact_count, 64);
        assert_eq!(labels.mask(&[term("service", "missing")]), 0);
        for i in 0..len {
            let mask = labels.mask(&[
                term("request", &i.to_string()),
                term("service", &(i % 64).to_string()),
            ]);
            assert_ne!(mask & (1 << (i / FRAMES_PER_BLOCK)), 0);
        }
        assert!(labels.mask(&[term("request", "42")]).count_ones() < 16);
    }

    #[test]
    fn excess_names_and_collisions_only_add_candidates() {
        let mut labels = Postings::default();
        for i in 0..1000_u64 {
            labels.insert(
                Term {
                    field: i,
                    pair: i % 17,
                },
                1 << (i % 64),
            );
        }
        assert_eq!(labels.fields.len(), MAX_FIELDS);
        for i in 0..1000_u64 {
            let mask = labels.mask(&[Term {
                field: i,
                pair: i % 17,
            }]);
            assert_ne!(mask & (1 << (i % 64)), 0);
        }
    }
}
