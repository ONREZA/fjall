// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    memtable::Memtable,
    tree::{inner::MemtableId, sealed::SealedMemtables},
    version::{persist_version, Version},
    SeqNo, SequenceNumberCounter,
};
use std::{collections::VecDeque, path::Path, sync::Arc};

/// A super version is a point-in-time snapshot of memtables and a [`Version`] (list of disk files)
#[derive(Clone)]
pub struct SuperVersion {
    /// Active memtable that is being written to
    #[doc(hidden)]
    pub active_memtable: Arc<Memtable>,

    /// Frozen memtables that are being flushed
    pub(crate) sealed_memtables: Arc<SealedMemtables>,

    /// Current tree version
    pub(crate) version: Version,

    pub(crate) seqno: SeqNo,
}

pub struct SuperVersions(VecDeque<SuperVersion>);

impl SuperVersions {
    pub fn new(version: Version) -> Self {
        Self(
            vec![SuperVersion {
                active_memtable: Arc::new(Memtable::new(0)),
                sealed_memtables: Arc::default(),
                version,
                seqno: 0,
            }]
            .into(),
        )
    }

    pub fn memtable_size_sum(&self) -> u64 {
        let mut set = crate::HashMap::default();

        for super_version in &self.0 {
            set.entry(super_version.active_memtable.id)
                .and_modify(|bytes| *bytes += super_version.active_memtable.size())
                .or_insert_with(|| super_version.active_memtable.size());

            for sealed in super_version.sealed_memtables.iter() {
                set.entry(sealed.id)
                    .and_modify(|bytes| *bytes += sealed.size())
                    .or_insert_with(|| sealed.size());
            }
        }

        set.into_values().sum()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn free_list_len(&self) -> usize {
        self.len().saturating_sub(1)
    }

    /// Captures the finite set of sealed memtables in the latest version.
    /// A successful flush removes these IDs in the same manifest update that
    /// installs their SSTs.
    pub fn sealed_memtable_ids(&self) -> Vec<MemtableId> {
        self.latest_version()
            .sealed_memtables
            .iter()
            .map(|memtable| memtable.id())
            .collect()
    }

    /// Whether any memtable from a previously captured flush horizon remains.
    pub fn contains_sealed_memtable_ids(&self, ids: &[MemtableId]) -> bool {
        self.latest_version()
            .sealed_memtables
            .iter()
            .any(|memtable| ids.contains(&memtable.id()))
    }

    pub fn maintenance(&mut self, folder: &Path, gc_watermark: SeqNo) -> crate::Result<()> {
        self.maintenance_bounded(folder, gc_watermark, usize::MAX)?;
        Ok(())
    }

    /// Retires at most `limit` predecessor versions. The next version must be
    /// older than the oldest open snapshot instant, because snapshot lookup
    /// selects the newest version strictly before that instant.
    pub fn maintenance_bounded(
        &mut self,
        folder: &Path,
        oldest_snapshot_instant: SeqNo,
        limit: usize,
    ) -> crate::Result<(usize, bool)> {
        self.maintenance_inner(folder, oldest_snapshot_instant, limit, None)
    }

    /// Retires only predecessors of the captured replacement manifest.
    /// Later manifest installations do not extend this finite obligation.
    pub(crate) fn maintenance_before(
        &mut self,
        folder: &Path,
        oldest_snapshot_instant: SeqNo,
        limit: usize,
        before_version: u64,
    ) -> crate::Result<(usize, bool, bool)> {
        let (retired, _) =
            self.maintenance_inner(folder, oldest_snapshot_instant, limit, Some(before_version))?;
        let remaining = self.has_predecessor_before(Some(before_version));
        Ok((
            retired,
            remaining,
            remaining && !self.has_obsolete_predecessor(oldest_snapshot_instant),
        ))
    }

    fn has_predecessor_before(&self, before_version: Option<u64>) -> bool {
        self.free_list_len() > 0
            && self
                .0
                .front()
                .is_some_and(|head| before_version.is_none_or(|before| head.version.id() < before))
    }

    fn maintenance_inner(
        &mut self,
        folder: &Path,
        oldest_snapshot_instant: SeqNo,
        limit: usize,
        before_version: Option<u64>,
    ) -> crate::Result<(usize, bool)> {
        if oldest_snapshot_instant == 0 || self.free_list_len() == 0 {
            return Ok((0, false));
        }

        log::trace!("Running manifest GC with instant={oldest_snapshot_instant}");
        let mut retired = 0;
        while retired < limit
            && self.has_obsolete_predecessor(oldest_snapshot_instant)
            && self.has_predecessor_before(before_version)
        {
            #[expect(clippy::expect_used, reason = "the next version was checked above")]
            let head = self.0.front().expect("version history is nonempty");
            log::trace!(
                "Removing version #{} (seqno={})",
                head.version.id(),
                head.seqno,
            );
            let path = folder.join(format!("v{}", head.version.id()));
            if path.try_exists()? {
                crate::file::retry_transient_io(|| std::fs::remove_file(&path))?;
            }
            self.0.pop_front();
            retired += 1;
        }
        log::trace!("Manifest GC done, version length now {}", self.0.len());
        Ok((
            retired,
            self.has_obsolete_predecessor(oldest_snapshot_instant)
                && self.has_predecessor_before(before_version),
        ))
    }

    fn has_obsolete_predecessor(&self, oldest_snapshot_instant: SeqNo) -> bool {
        self.0
            .get(1)
            .is_some_and(|next| next.seqno < oldest_snapshot_instant)
    }

    /// Modifies the level manifest atomically.
    ///
    /// The function accepts a transition function that receives the current version
    /// and returns a new version.
    ///
    /// The function takes care of persisting the version changes on disk.
    pub(crate) fn upgrade_version<F: FnOnce(&SuperVersion) -> crate::Result<SuperVersion>>(
        &mut self,
        tree_path: &Path,
        f: F,
        seqno: &SequenceNumberCounter,
        visible_seqno: &SequenceNumberCounter,
    ) -> crate::Result<()> {
        self.upgrade_version_with_seqno(tree_path, f, seqno.next(), visible_seqno)
    }

    /// Like `upgrade_version`, but takes an already-allocated sequence number.
    ///
    /// This is useful when the seqno must be coordinated with other operations
    /// (e.g., bulk ingestion where tables are recovered with the same seqno).
    pub(crate) fn upgrade_version_with_seqno<
        F: FnOnce(&SuperVersion) -> crate::Result<SuperVersion>,
    >(
        &mut self,
        tree_path: &Path,
        f: F,
        seqno: SeqNo,
        visible_seqno: &SequenceNumberCounter,
    ) -> crate::Result<()> {
        let mut next_version = f(&self.latest_version())?;
        next_version.seqno = seqno;
        log::trace!("Next version seqno={}", next_version.seqno);

        persist_version(tree_path, &next_version.version)?;
        self.append_version(next_version);

        visible_seqno.fetch_max(seqno + 1);

        Ok(())
    }

    pub fn append_version(&mut self, version: SuperVersion) {
        self.0.push_back(version);
    }

    pub fn replace_latest_version(&mut self, version: SuperVersion) {
        if self.0.pop_back().is_some() {
            self.0.push_back(version);
        }
    }

    pub fn latest_version(&self) -> SuperVersion {
        #[expect(clippy::expect_used, reason = "SuperVersion is expected to exist")]
        self.0
            .iter()
            .last()
            .cloned()
            .expect("should always have a SuperVersion")
    }

    pub fn get_version_for_snapshot(&self, seqno: SeqNo) -> SuperVersion {
        if seqno == 0 {
            #[expect(clippy::expect_used, reason = "SuperVersion is expected to exist")]
            return self
                .0
                .front()
                .cloned()
                .expect("should always find a SuperVersion");
        }

        let version = self
            .0
            .iter()
            .rev()
            .find(|version| version.seqno < seqno)
            .cloned();

        if version.is_none() {
            log::error!("Failed to find a SuperVersion for snapshot with seqno={seqno}");
            log::error!("SuperVersions:");

            for version in self.0.iter().rev() {
                log::error!("-> {}, seqno={}", version.version.id(), version.seqno);
            }
        }

        #[expect(clippy::expect_used, reason = "SuperVersion is expected to exist")]
        version.expect("should always find a SuperVersion")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use test_log::test;

    #[test]
    fn finite_gc_keeps_snapshot_predecessor_and_excludes_future_versions() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut history = SuperVersions::new(Version::new(0, crate::TreeType::Standard));
        persist_version(dir.path(), &history.latest_version().version)?;
        let append = |history: &mut SuperVersions, id: u64| -> crate::Result<()> {
            let mut next = history.latest_version();
            next.version = Version::new(id, crate::TreeType::Standard);
            next.seqno = id * 10;
            persist_version(dir.path(), &next.version)?;
            history.append_version(next);
            Ok(())
        };
        append(&mut history, 1)?;
        append(&mut history, 2)?;
        let captured = history.latest_version().version.id();
        append(&mut history, 3)?;

        assert_eq!(
            history.maintenance_before(dir.path(), 20, 32, captured)?,
            (1, true, true)
        );
        assert_eq!(history.get_version_for_snapshot(20).version.id(), 1);
        assert!(!dir.path().join("v0").try_exists()?);
        assert!(dir.path().join("v1").try_exists()?);

        append(&mut history, 4)?;
        assert_eq!(
            history.maintenance_before(dir.path(), 21, 32, captured)?,
            (1, false, false)
        );
        assert!(
            history.free_list_len() > 0,
            "later versions must still remain"
        );
        assert!(!dir.path().join("v1").try_exists()?);
        for id in 2..=4 {
            assert!(dir.path().join(format!("v{id}")).try_exists()?);
        }
        assert_eq!(history.get_version_for_snapshot(21).version.id(), 2);
        Ok(())
    }

    #[test]
    fn super_version_gc_above_watermark() -> crate::Result<()> {
        let mut history = SuperVersions(
            vec![
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 0,
                },
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 1,
                },
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 2,
                },
            ]
            .into(),
        );

        history.maintenance(Path::new("."), 0)?;

        assert_eq!(history.free_list_len(), 2);

        Ok(())
    }

    #[test]
    fn super_version_gc_below_watermark_simple() -> crate::Result<()> {
        let mut history = SuperVersions(
            vec![
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 0,
                },
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 1,
                },
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 2,
                },
            ]
            .into(),
        );

        history.maintenance(Path::new("."), 3)?;

        assert_eq!(history.len(), 1);

        Ok(())
    }

    #[test]
    fn super_version_gc_below_watermark_simple_2() -> crate::Result<()> {
        let mut history = SuperVersions(
            vec![
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 0,
                },
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 1,
                },
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 2,
                },
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 8,
                },
            ]
            .into(),
        );

        history.maintenance(Path::new("."), 3)?;

        assert_eq!(history.len(), 2);

        Ok(())
    }

    #[test]
    fn super_version_gc_below_watermark_keep() -> crate::Result<()> {
        let mut history = SuperVersions(
            vec![
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 0,
                },
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 8,
                },
            ]
            .into(),
        );

        history.maintenance(Path::new("."), 3)?;

        assert_eq!(history.len(), 2);

        Ok(())
    }

    #[test]
    fn super_version_gc_below_watermark_shadowed() -> crate::Result<()> {
        let mut history = SuperVersions(
            vec![
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 0,
                },
                SuperVersion {
                    active_memtable: Arc::new(Memtable::new(0)),
                    sealed_memtables: Arc::default(),
                    version: Version::new(0, crate::TreeType::Standard),
                    seqno: 2,
                },
            ]
            .into(),
        );

        history.maintenance(Path::new("."), 3)?;

        assert_eq!(history.len(), 1);

        Ok(())
    }
}
