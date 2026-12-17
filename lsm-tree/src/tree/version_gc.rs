// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{AnyTree, SeqNo, Tree};

/// A finite set of predecessor manifests belonging to one live tree.
/// The captured current manifest itself is not a predecessor obligation.
#[derive(Clone, Debug)]
pub struct VersionGcHorizon {
    tree_id: super::inner::TreeId,
    before_version: u64,
}

/// Progress against the captured predecessors, excluding later manifests.
#[derive(Clone, Copy, Debug)]
pub struct VersionGcProgress {
    /// Predecessor manifests retired by this call.
    pub retired_versions: usize,
    /// A predecessor of the captured manifest still remains.
    pub remaining: bool,
    /// The oldest snapshot still needs a remaining predecessor.
    pub protected_by_snapshot: bool,
}

impl Tree {
    /// Captures the predecessors of the current installed manifest.
    pub fn capture_version_gc_horizon(&self) -> VersionGcHorizon {
        let history = self.version_history.read().expect("lock is poisoned");
        VersionGcHorizon {
            tree_id: self.id,
            before_version: history.latest_version().version.id(),
        }
    }

    /// Uses native strict-before-snapshot retirement through a finite horizon.
    /// This reports manifest retirement, not completion of filesystem unlink.
    pub fn collect_obsolete_versions_before(
        &self,
        horizon: &VersionGcHorizon,
        oldest_snapshot_instant: SeqNo,
        limit: usize,
    ) -> crate::Result<VersionGcProgress> {
        if horizon.tree_id != self.id {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "version GC horizon belongs to another tree",
            )
            .into());
        }
        let mut history = self.version_history.write().expect("lock is poisoned");
        let (retired_versions, remaining, protected_by_snapshot) = history.maintenance_before(
            &self.config.path,
            oldest_snapshot_instant,
            limit,
            horizon.before_version,
        )?;
        Ok(VersionGcProgress {
            retired_versions,
            remaining,
            protected_by_snapshot,
        })
    }
}

impl AnyTree {
    /// Captures a finite predecessor obligation, including for blob indexes.
    pub fn capture_version_gc_horizon(&self) -> VersionGcHorizon {
        match self {
            Self::Standard(tree) => tree.capture_version_gc_horizon(),
            Self::Blob(tree) => tree.index.capture_version_gc_horizon(),
        }
    }

    /// Retires captured predecessors without waiting for future versions.
    pub fn collect_obsolete_versions_before(
        &self,
        horizon: &VersionGcHorizon,
        oldest_snapshot_instant: SeqNo,
        limit: usize,
    ) -> crate::Result<VersionGcProgress> {
        match self {
            Self::Standard(tree) => {
                tree.collect_obsolete_versions_before(horizon, oldest_snapshot_instant, limit)
            }
            Self::Blob(tree) => {
                tree.index
                    .collect_obsolete_versions_before(horizon, oldest_snapshot_instant, limit)
            }
        }
    }
}
