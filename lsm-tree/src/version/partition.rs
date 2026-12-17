// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{Level, Run, Version, VersionInner};
use crate::{Error, Table, TableId};
use std::sync::Arc;

impl Version {
    /// Replaces one SST at its current run position. Newer L0 runs remain
    /// ahead of it, including runs installed while the source was scanned.
    #[expect(clippy::indexing_slicing, reason = "positions came from this manifest")]
    pub(crate) fn with_partitioned_table(
        &self,
        source_id: TableId,
        fragments: &[Table],
    ) -> crate::Result<Option<Self>> {
        let Some((level_index, run_index, table_index, source)) = self
            .levels
            .iter()
            .enumerate()
            .find_map(|(level_index, level)| {
                level.iter().enumerate().find_map(|(run_index, run)| {
                    run.iter()
                        .enumerate()
                        .find(|(_, table)| table.id() == source_id)
                        .map(|(table_index, table)| (level_index, run_index, table_index, table))
                })
            })
        else {
            return Ok(None);
        };

        let Some(first) = fragments.first() else {
            return Err(Error::InvalidPartition);
        };
        let Some(last) = fragments.last() else {
            return Err(Error::InvalidPartition);
        };
        let valid_ends = first.metadata.key_range.min() == source.metadata.key_range.min()
            && last.metadata.key_range.max() == source.metadata.key_range.max();
        let valid_order = fragments
            .windows(2)
            .all(|pair| pair[0].metadata.key_range.max() < pair[1].metadata.key_range.min());
        let item_count = fragments.iter().try_fold(0_u64, |sum, table| {
            sum.checked_add(table.metadata.item_count)
        });
        if !valid_ends || !valid_order || item_count != Some(source.metadata.item_count) {
            return Err(Error::InvalidPartition);
        }

        let mut levels = self.levels.clone();
        let mut runs = levels[level_index]
            .iter()
            .map(|run| run.as_ref().clone())
            .collect::<Vec<_>>();
        let mut tables = runs[run_index].iter().cloned().collect::<Vec<_>>();
        tables.splice(table_index..=table_index, fragments.iter().cloned());
        let Some(run) = Run::new(tables) else {
            return Err(Error::InvalidPartition);
        };
        runs[run_index] = run;
        levels[level_index] = Level::from_runs(runs.into_iter().map(Arc::new).collect());

        Ok(Some(Self {
            inner: Arc::new(VersionInner {
                id: self.id + 1,
                tree_type: self.tree_type,
                levels,
                blob_files: self.blob_files.clone(),
                gc_stats: self.gc_stats.clone(),
            }),
        }))
    }
}

impl Version {
    /// Returns the current position of a complete contiguous L0 run interval.
    /// Recompute it at commit: flushes may have installed newer runs meanwhile.
    pub(crate) fn l0_merge_position(&self, source_ids: &[TableId]) -> Option<usize> {
        let mut first = None;
        let mut ended = false;
        let mut found = 0;
        for (position, run) in self.l0().iter().enumerate() {
            let selected = run
                .iter()
                .filter(|table| source_ids.contains(&table.id()))
                .count();
            if selected == 0 {
                ended |= first.is_some();
            } else {
                if ended || selected != run.len() {
                    return None;
                }
                first.get_or_insert(position);
                found += selected;
            }
        }
        if found == source_ids.len() {
            first
        } else {
            None
        }
    }
}
