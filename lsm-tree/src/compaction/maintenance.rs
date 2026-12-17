// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! One-shot, ephemeral idle compaction selection.

use super::{Choice, CompactionStrategy, Input, Leveled};
use crate::{
    compaction::state::CompactionState, config::Config, table::Table, version::Version, HashSet,
};
use std::sync::Mutex;

/// Resume point for a sweep over disjoint levels. The key is deliberately
/// omitted from `Debug`, since it may contain application data.
#[derive(Clone, Default, Eq, PartialEq)]
pub struct Cursor {
    level: u8,
    after_key: Option<Vec<u8>>,
}

impl std::fmt::Debug for Cursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cursor")
            .field("level", &self.level)
            .field("has_key", &self.after_key.is_some())
            .finish()
    }
}

/// Physical action selected by the native compaction strategy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
    /// Rewrites table data through the native merge stream.
    Merge,
    /// Changes only table placement in the manifest.
    Move,
    /// Removes tables from the manifest.
    Drop,
}

/// Selection made while the native manifest and compaction state were locked.
#[derive(Clone, Debug)]
pub struct Selection {
    /// Cursor planned by the strategy for a committed choice.
    pub next: Option<Cursor>,
    /// Whether the manifest sweep exhausted its candidates.
    pub done: bool,
    /// Selected input SST bytes.
    pub input_bytes: u64,
    /// Selected physical operation, if any.
    pub kind: Option<Kind>,
}

impl Selection {
    fn idle(cursor: Option<Cursor>, done: bool) -> Self {
        Self {
            next: cursor,
            done,
            input_bytes: 0,
            kind: None,
        }
    }
}

/// Ephemeral strategy; it is never written to keyspace options or manifests.
pub struct Strategy {
    cursor: Option<Cursor>,
    selection: Mutex<Option<Selection>>,
}

impl Strategy {
    /// Builds a one-shot selector from a prior sweep cursor.
    pub fn new(cursor: Option<Cursor>) -> Self {
        Self {
            cursor,
            selection: Mutex::new(None),
        }
    }

    /// Returns the choice made under native manifest and compaction locks.
    pub fn selection(&self) -> Selection {
        self.selection
            .lock()
            .expect("lock is poisoned")
            .clone()
            .unwrap_or_else(|| Selection::idle(self.cursor.clone(), false))
    }

    fn record(&self, version: &Version, choice: &Choice, next: Option<Cursor>, done: bool) {
        let (ids, kind) = match choice {
            Choice::Merge(input) => (Some(&input.table_ids), Some(Kind::Merge)),
            Choice::Move(input) => (Some(&input.table_ids), Some(Kind::Move)),
            Choice::Drop(ids) => (Some(ids), Some(Kind::Drop)),
            Choice::DoNothing => (None, None),
        };
        let input_bytes = ids.map_or(0, |ids| {
            ids.iter()
                .filter_map(|id| version.get_table(*id))
                .map(Table::physical_file_size)
                .sum()
        });
        *self.selection.lock().expect("lock is poisoned") = Some(Selection {
            next,
            done,
            input_bytes,
            kind,
        });
    }

    fn choose_fallback(
        &self,
        version: &Version,
        config: &Config,
        state: &CompactionState,
    ) -> (Choice, Option<Cursor>, bool) {
        let last = usize::from(config.level_count - 1);
        let start = self
            .cursor
            .as_ref()
            .map_or(1, |cursor| usize::from(cursor.level).max(1));
        for level_index in start..=last {
            let Some(level) = version.level(level_index) else {
                break;
            };
            if level.is_empty() {
                continue;
            }
            // Leveled runs above L0 must be disjoint. A layout we cannot prove
            // disjoint is retried by native Leveled, never rewritten ad hoc.
            if !level.is_disjoint() {
                return (Choice::DoNothing, self.cursor.clone(), false);
            }
            let Some(run) = level.first_run() else {
                continue;
            };
            for source in run.iter() {
                if self.cursor.as_ref().is_some_and(|cursor| {
                    usize::from(cursor.level) == level_index
                        && cursor.after_key.as_ref().is_some_and(|key| {
                            source.metadata.key_range.max().as_ref() <= key.as_slice()
                        })
                }) {
                    continue;
                }
                let mut ids: HashSet<_> = [source.id()].into_iter().collect();
                let mut has_overlap = false;
                if level_index < last {
                    let Some(next_level) = version.level(level_index + 1) else {
                        break;
                    };
                    if !next_level.is_empty() {
                        if !next_level.is_disjoint() {
                            return (Choice::DoNothing, self.cursor.clone(), false);
                        }
                        if let Some(next_run) = next_level.first_run() {
                            let overlaps = next_run.get_overlapping(&source.metadata.key_range);
                            has_overlap = !overlaps.is_empty();
                            ids.extend(overlaps.iter().map(Table::id));
                        }
                    }
                }
                if state.hidden_set().is_blocked(ids.iter().copied()) {
                    return (Choice::DoNothing, self.cursor.clone(), false);
                }
                let next = Some(Cursor {
                    level: level_index as u8,
                    after_key: Some(source.metadata.key_range.max().as_ref().to_vec()),
                });
                let dest = if level_index < last {
                    level_index + 1
                } else {
                    last
                };
                let input = Input {
                    table_ids: ids,
                    dest_level: dest as u8,
                    canonical_level: dest as u8,
                    target_size: config.table_target_size,
                };
                let choice = if level_index < last && !has_overlap {
                    Choice::Move(input)
                } else {
                    Choice::Merge(input)
                };
                return (choice, next, false);
            }
        }
        (Choice::DoNothing, None, true)
    }
}

impl CompactionStrategy for Strategy {
    fn get_name(&self) -> &'static str {
        "EphemeralIdleMaintenance"
    }

    fn choose(&self, version: &Version, config: &Config, state: &CompactionState) -> Choice {
        let (choice, next, done) = if version.iter_tables().next().is_none() {
            (Choice::DoNothing, None, true)
        } else {
            let native = Leveled::default()
                .with_table_target_size(config.table_target_size)
                .with_l0_threshold(1)
                .choose(version, config, state);
            if native != Choice::DoNothing {
                (native, self.cursor.clone(), false)
            } else if !version.l0().is_empty() {
                (Choice::DoNothing, self.cursor.clone(), false)
            } else {
                self.choose_fallback(version, config, state)
            }
        };
        self.record(version, &choice, next, done);
        choice
    }
}
