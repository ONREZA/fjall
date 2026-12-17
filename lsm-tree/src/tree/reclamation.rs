// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::{VersionGcHorizon, VersionGcProgress};
use crate::{AnyTree, SeqNo, Tree};

/// Captured predecessor manifests and the files already retired through them.
/// Neither later manifests nor later retired files extend this obligation.
pub struct ReclamationHorizon {
    versions: VersionGcHorizon,
    files: crate::reclaim::DeletionHorizon,
}

/// Progress towards physically releasing a captured set of retired files.
#[derive(Clone, Copy, Debug)]
pub struct ReclamationProgress {
    /// Captured predecessor manifests removed by this call.
    pub retired_versions: usize,
    /// Retired file tickets completed by this call.
    pub retired_files: usize,
    /// At least one captured predecessor or retired file still remains.
    pub remaining: bool,
    /// A registered snapshot still protects a captured predecessor manifest.
    pub protected_by_snapshot: bool,
    /// A file handle is still protected by a live reader or native operation.
    pub protected_by_readers: bool,
}

impl Tree {
    /// Fences prior compaction commits before capturing both cleanup cutoffs.
    /// A commit cannot fall between the file cutoff and an older manifest
    /// cutoff, which could otherwise leave its files waiting indefinitely.
    pub fn capture_reclamation_horizon(&self) -> ReclamationHorizon {
        let _compaction = self
            .major_compaction_lock
            .write()
            .expect("lock is poisoned");
        ReclamationHorizon {
            versions: self.capture_version_gc_horizon(),
            files: self.reclaimer.capture(),
        }
    }

    /// Retires captured manifests, then retries physical unlink after the last
    /// reader releases each retired file. I/O errors leave cleanup outstanding.
    pub fn collect_reclamation_before(
        &self,
        horizon: &ReclamationHorizon,
        oldest_snapshot_instant: SeqNo,
        limit: usize,
    ) -> crate::Result<ReclamationProgress> {
        let VersionGcProgress {
            retired_versions,
            remaining,
            protected_by_snapshot,
        } = self.collect_obsolete_versions_before(
            &horizon.versions,
            oldest_snapshot_instant,
            limit,
        )?;
        let files = horizon.files.collect(limit)?;
        Ok(ReclamationProgress {
            retired_versions,
            retired_files: files.retired_files,
            remaining: remaining || files.remaining,
            protected_by_snapshot,
            protected_by_readers: files.protected_by_readers,
        })
    }
}

impl AnyTree {
    /// Captures finite manifest and physical file cleanup, including blob files.
    pub fn capture_reclamation_horizon(&self) -> ReclamationHorizon {
        match self {
            Self::Standard(tree) => tree.capture_reclamation_horizon(),
            Self::Blob(tree) => tree.index.capture_reclamation_horizon(),
        }
    }

    /// Advances cleanup without waiting for future manifests or retired files.
    pub fn collect_reclamation_before(
        &self,
        horizon: &ReclamationHorizon,
        oldest_snapshot_instant: SeqNo,
        limit: usize,
    ) -> crate::Result<ReclamationProgress> {
        match self {
            Self::Standard(tree) => {
                tree.collect_reclamation_before(horizon, oldest_snapshot_instant, limit)
            }
            Self::Blob(tree) => {
                tree.index
                    .collect_reclamation_before(horizon, oldest_snapshot_instant, limit)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AbstractTree, Config, Guard, SequenceNumberCounter};

    // Retiring manifests alone is insufficient: an iterator can retain their
    // physical files after the version history releases its references.
    #[test]
    fn physical_cleanup_waits_for_retired_version_reader() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let seqno = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let tree = Config::new(&dir, seqno.clone(), visible.clone()).open()?;
        tree.insert("dead", "old", seqno.next());
        tree.insert("live", "value", seqno.next());
        tree.flush_active_memtable(0)?;
        tree.remove("dead", seqno.next());
        tree.flush_active_memtable(0)?;
        let paths = tree
            .current_version()
            .iter_tables()
            .map(|table| table.path.as_ref().clone())
            .collect::<Vec<_>>();
        let mut reader = tree.iter(visible.get(), None);

        tree.major_compact(64 << 20, visible.get())?;
        let horizon = tree.capture_reclamation_horizon();
        let first = tree.collect_reclamation_before(&horizon, SeqNo::MAX, 32)?;
        assert!(first.remaining && first.protected_by_readers);
        assert!(!first.protected_by_snapshot);
        assert!(paths.iter().all(|path| path.exists()));
        let (key, value) = reader
            .next()
            .expect("live row remains readable")
            .into_inner()?;
        assert_eq!(key.as_ref(), b"live");
        assert_eq!(value.as_ref(), b"value");
        assert!(reader.next().is_none());
        drop(reader);

        let completed = tree.collect_reclamation_before(&horizon, SeqNo::MAX, 32)?;
        assert!(!completed.remaining);
        assert!(paths.iter().all(|path| !path.exists()));
        assert!(tree.get("dead", visible.get())?.is_none());
        assert_eq!(
            tree.get("live", visible.get())?.as_deref(),
            Some(b"value".as_slice())
        );
        Ok(())
    }
}
