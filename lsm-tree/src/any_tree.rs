// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{compaction::CompactionStrategy, SeqNo};
use crate::{BlobTree, PartitionOutcome, TableId, Tree, UserKey};
use enum_dispatch::enum_dispatch;
use std::sync::Arc;

/// May be a standard [`Tree`] or a [`BlobTree`]
#[derive(Clone)]
#[enum_dispatch(AbstractTree)]
pub enum AnyTree {
    /// Standard LSM-tree, see [`Tree`]
    Standard(Tree),

    /// Key-value separated LSM-tree, see [`BlobTree`]
    Blob(BlobTree),
}

impl AnyTree {
    /// Counter-only readback without extending this tree's lifetime.
    #[doc(hidden)]
    #[must_use]
    pub fn native_sst_io_reader(&self) -> crate::SstIoReader {
        match self {
            Self::Standard(tree) => tree.native_sst_io_reader(),
            Self::Blob(tree) => tree.index.native_sst_io_reader(),
        }
    }

    /// Completed physical SST output since this tree was opened.
    #[doc(hidden)]
    #[must_use]
    pub fn native_sst_io(&self) -> crate::SstIoSnapshot {
        match self {
            Self::Standard(tree) => tree.native_sst_io(),
            Self::Blob(tree) => tree.index.native_sst_io(),
        }
    }

    /// Rewrites one physical SST at raw user-key partition boundaries.
    pub fn partition_table(
        &self,
        source_id: TableId,
        split_after_keys: Vec<UserKey>,
        target_size: u64,
    ) -> crate::Result<PartitionOutcome> {
        match self {
            Self::Standard(tree) => tree.partition_table(source_id, split_after_keys, target_size),
            Self::Blob(tree) => {
                tree.index
                    .partition_table(source_id, split_after_keys, target_size)
            }
        }
    }

    /// Retires only obsolete manifest predecessors, including for blob indexes.
    pub fn collect_obsolete_versions(
        &self,
        oldest_snapshot_instant: SeqNo,
        limit: usize,
    ) -> crate::Result<(usize, usize, bool)> {
        match self {
            Self::Standard(tree) => tree.collect_obsolete_versions(oldest_snapshot_instant, limit),
            Self::Blob(tree) => tree
                .index
                .collect_obsolete_versions(oldest_snapshot_instant, limit),
        }
    }

    /// Runs one ephemeral compaction using the native tree's commit report.
    pub fn compact_with_report(
        &self,
        strategy: Arc<dyn CompactionStrategy>,
        mvcc_gc_watermark: SeqNo,
    ) -> crate::Result<(bool, u64)> {
        match self {
            Self::Standard(tree) => tree.compact_with_report(strategy, mvcc_gc_watermark),
            Self::Blob(tree) => tree.index.compact_with_report(strategy, mvcc_gc_watermark),
        }
    }
}
