// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Explicit, ephemeral maintenance primitives. They use Fjall's journal
//! rotation, snapshot tracker and LSM compactor without persisting a strategy.

mod epoch;
pub use epoch::{EpochStep, MaintenanceEpoch, ReclamationHorizon};

use crate::{Database, Keyspace};
use lsm_tree::{compaction::maintenance::Strategy, AbstractTree, SeqNo};
use std::sync::{atomic::Ordering, Arc};

pub use lsm_tree::compaction::maintenance::{Cursor as MaintenanceCursor, Kind as MaintenanceKind};

/// Current native journal and snapshot state.
#[derive(Clone, Copy, Debug)]
pub struct MaintenanceStatus {
    /// Most recent visible sequence number.
    pub visible_seqno: SeqNo,
    /// Watermark refreshed under Fjall's snapshot tracker lock.
    pub safe_seqno: SeqNo,
    /// Logical bytes written to the active journal, excluding preallocation.
    pub active_journal_bytes: u64,
    /// Number of journals waiting for their keyspace flush watermarks.
    pub sealed_journals: usize,
}

/// A journal durably sealed by one explicit rotation.
#[derive(Clone, Copy, Debug)]
pub struct SealedJournal {
    /// Logical bytes written before rotation.
    pub logical_bytes: u64,
    /// Number of sealed journals still awaiting eviction after maintenance.
    pub sealed_journals: usize,
}

/// Outcome of exactly one native SST compaction choice.
#[derive(Clone, Debug)]
pub struct MaintenanceStep {
    /// Resume point; only advances after this call's own manifest commit.
    pub next: Option<MaintenanceCursor>,
    /// The sweep had no more candidates, or completed a whole-keyspace rewrite.
    pub done: bool,
    /// A native choice was made, including one later declined by the compactor.
    pub selected: bool,
    /// This call installed its own native manifest change.
    pub committed: bool,
    /// Physical action selected by the native strategy.
    pub kind: Option<MaintenanceKind>,
    /// SST input bytes selected from the locked native manifest.
    pub input_bytes: u64,
    /// Full physical bytes installed by this call; zero for a trivial move.
    pub output_bytes: u64,
    /// Whether selected input exceeds the caller's preferred target.
    pub oversize: bool,
    /// Actual snapshot-safe GC watermark used by the native compactor.
    pub safe_seqno: SeqNo,
}

/// Progress of bounded native manifest retirement for one keyspace.
#[derive(Clone, Copy, Debug)]
pub struct VersionGcReport {
    /// Number of obsolete versions retired in this call.
    pub retired_versions: usize,
    /// Versions preceding the current version, whether eligible or protected.
    pub remaining_versions: usize,
    /// At least one remaining version is needed by an open snapshot.
    pub protected_by_snapshot: bool,
    /// Oldest live snapshot instant, or the current instant when none are live.
    pub oldest_snapshot_instant: SeqNo,
}

/// A finite predecessor obligation tied to one live keyspace.
pub struct VersionGcHorizon {
    owner: Keyspace,
    native: lsm_tree::VersionGcHorizon,
}

impl VersionGcHorizon {
    /// Retires up to 32 captured predecessors using the current snapshot fence.
    /// Later manifests do not extend this obligation. Table unlink may lag it.
    pub fn collect(&self) -> crate::Result<lsm_tree::VersionGcProgress> {
        if self.owner.is_deleted.load(Ordering::Acquire) {
            return Err(crate::Error::KeyspaceDeleted);
        }
        if self.owner.is_poisoned.is_poisoned() {
            return Err(crate::Error::Poisoned);
        }
        let instant = self
            .owner
            .supervisor
            .snapshot_tracker
            .gc_and_version_instant();
        Ok(self
            .owner
            .tree
            .collect_obsolete_versions_before(&self.native, instant, 32)?)
    }
}

/// A finite set of sealed memtables owned by one keyspace. Its Debug output
/// contains no keyspace name, keys, or values.
pub struct FlushHorizon {
    owner: Keyspace,
    clear_generation: u64,
    sealed_ids: Vec<u64>,
}

impl std::fmt::Debug for FlushHorizon {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlushHorizon")
            .field("sealed_count", &self.sealed_ids.len())
            .finish()
    }
}

impl FlushHorizon {
    fn check_owner(&self) -> crate::Result<()> {
        if self.owner.is_deleted.load(Ordering::Acquire) {
            return Err(crate::Error::KeyspaceDeleted);
        }
        if self.owner.is_poisoned.is_poisoned() {
            return Err(crate::Error::Poisoned);
        }
        if self.owner.clear_generation.load(Ordering::Acquire) != self.clear_generation {
            return Err(crate::Error::FlushHorizonInvalidated);
        }
        Ok(())
    }

    fn has_pending_ids(&self) -> bool {
        self.owner
            .tree
            .get_version_history_lock()
            .contains_sealed_memtable_ids(&self.sealed_ids)
    }

    /// Installs the captured memtables through the normal native flush path.
    /// Later rotations are not part of this horizon and cannot prolong it.
    pub fn wait(&self) -> crate::Result<()> {
        self.check_owner()?;
        if self.has_pending_ids() {
            crate::flush::worker::run(
                &crate::flush::Task {
                    keyspace: self.owner.clone(),
                },
                &self.owner.supervisor.write_buffer_size,
                &self.owner.supervisor.snapshot_tracker,
                &self.owner.stats,
            )?;
        }

        // Clear uses the journal mutex too. Observe its generation and the
        // persisted sealed-to-SST transition without a clear between them.
        let _writer = self.owner.supervisor.journal.get_writer()?;
        self.check_owner()?;
        if self.has_pending_ids() {
            return Err(crate::Error::FlushHorizonInvalidated);
        }
        Ok(())
    }
}

impl Keyspace {
    /// Captures predecessors of the current manifest without retaining it.
    pub fn capture_version_gc_horizon(&self) -> VersionGcHorizon {
        VersionGcHorizon {
            owner: self.clone(),
            native: self.tree.capture_version_gc_horizon(),
        }
    }

    /// Rotates current writes and captures only the sealed IDs present now.
    /// A prior rotation is captured even when the active memtable is empty.
    /// The journal lock in `rotate_memtable` fences writes before this call;
    /// later writes can join the flush but cannot extend this horizon.
    pub fn capture_flush_horizon(&self) -> crate::Result<FlushHorizon> {
        if self.is_deleted.load(Ordering::Acquire) {
            return Err(crate::Error::KeyspaceDeleted);
        }
        if self.is_poisoned.is_poisoned() {
            return Err(crate::Error::Poisoned);
        }
        let clear_generation = self.clear_generation.load(Ordering::Acquire);
        self.rotate_memtable()?;
        let sealed_ids = self.tree.get_version_history_lock().sealed_memtable_ids();
        let horizon = FlushHorizon {
            owner: self.clone(),
            clear_generation,
            sealed_ids,
        };
        horizon.check_owner()?;
        Ok(horizon)
    }
}

impl Database {
    /// Refreshes the native snapshot watermark and returns journal occupancy.
    pub fn maintenance_status(&self) -> crate::Result<MaintenanceStatus> {
        self.supervisor.snapshot_tracker.gc();
        let safe_seqno = self.supervisor.snapshot_tracker.get_seqno_safe_to_gc();
        let visible_seqno = self.supervisor.snapshot_tracker.get();
        let active_journal_bytes = self.supervisor.journal.get_writer()?.pos()?;
        let manager = self
            .supervisor
            .journal_manager
            .read()
            .map_err(|_| crate::Error::Poisoned)?;
        Ok(MaintenanceStatus {
            visible_seqno,
            safe_seqno,
            active_journal_bytes,
            sealed_journals: manager.sealed_journal_count(),
        })
    }

    /// Seals an idle journal above a logical-byte threshold without writing keys.
    pub fn seal_active_journal_if(
        &self,
        min_written_bytes: u64,
    ) -> crate::Result<Option<SealedJournal>> {
        let mut writer = self.supervisor.journal.get_writer()?;
        if self.is_poisoned.is_poisoned() {
            return Err(crate::Error::Poisoned);
        }
        let logical_bytes = writer.pos()?;
        if logical_bytes == 0 || logical_bytes < min_written_bytes {
            return Ok(None);
        }
        let mut manager = self
            .supervisor
            .journal_manager
            .write()
            .map_err(|_| crate::Error::Poisoned)?;
        let keyspaces = self
            .supervisor
            .keyspaces
            .read()
            .map_err(|_| crate::Error::Poisoned)?;
        let watermarks = self.supervisor.build_seqno_map(&keyspaces);
        drop(keyspaces);
        // Rotation can fail after installing the next file but before its
        // directory entry is durable. Stop writes before releasing the lock.
        manager
            .rotate_journal(&mut writer, watermarks)
            .inspect_err(|_| self.is_poisoned.poison())?;
        manager.maintenance()?;
        Ok(Some(SealedJournal {
            logical_bytes,
            sealed_journals: manager.sealed_journal_count(),
        }))
    }
}

impl Keyspace {
    /// Retires at most 32 obsolete native manifests without rewriting SSTs.
    pub fn collect_obsolete_versions(&self) -> crate::Result<VersionGcReport> {
        if self.is_deleted.load(std::sync::atomic::Ordering::Acquire) {
            return Err(crate::Error::KeyspaceDeleted);
        }
        let instant = self.supervisor.snapshot_tracker.gc_and_version_instant();
        let (retired_versions, remaining_versions, protected_by_snapshot) =
            self.tree.collect_obsolete_versions(instant, 32)?;
        Ok(VersionGcReport {
            retired_versions,
            remaining_versions,
            protected_by_snapshot,
            oldest_snapshot_instant: instant,
        })
    }

    /// Runs one ephemeral native compaction with a snapshot-safe watermark.
    /// The preferred input size is a target, never a hard progress limit.
    pub fn maintenance_step(
        &self,
        cursor: Option<MaintenanceCursor>,
        preferred_input_bytes: u64,
    ) -> crate::Result<MaintenanceStep> {
        if self.is_deleted.load(std::sync::atomic::Ordering::Acquire) {
            return Err(crate::Error::KeyspaceDeleted);
        }
        self.supervisor.snapshot_tracker.gc();
        let safe_seqno = self.supervisor.snapshot_tracker.get_seqno_safe_to_gc();
        let strategy = Arc::new(Strategy::new(cursor.clone()));
        let (committed, output_bytes) = self
            .tree
            .compact_with_report(strategy.clone(), safe_seqno)?;
        let selection = strategy.selection();
        let selected = selection.kind.is_some();
        Ok(MaintenanceStep {
            next: if committed || !selected {
                selection.next
            } else {
                cursor
            },
            done: selection.done && (committed || !selected),
            selected,
            committed,
            kind: selection.kind,
            input_bytes: selection.input_bytes,
            output_bytes,
            oversize: selection.input_bytes > preferred_input_bytes,
            safe_seqno,
        })
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::{KeyspaceCreateOptions, PersistMode, Readable};
    #[cfg(unix)]
    use std::{fs, os::unix::fs::MetadataExt, path::Path};

    #[cfg(unix)]
    fn allocated_bytes(path: &Path) -> std::io::Result<u64> {
        let mut bytes = 0;
        for entry in fs::read_dir(path)? {
            let entry = entry?;
            let metadata = entry.metadata()?;
            if metadata.is_dir() {
                bytes += allocated_bytes(&entry.path())?;
            } else if metadata.is_file() {
                bytes += metadata.blocks() * 512;
            }
        }
        Ok(bytes)
    }

    fn sweep(keyspace: &Keyspace, preferred: u64) -> crate::Result<(bool, bool, SeqNo)> {
        let mut cursor = None;
        let mut committed = false;
        let mut oversized = false;
        for _ in 0..32 {
            let step = keyspace.maintenance_step(cursor, preferred)?;
            committed |= step.committed;
            oversized |= step.oversize;
            if step.done {
                return Ok((committed, oversized, step.safe_seqno));
            }
            cursor = step.next;
        }
        panic!("native maintenance did not finish one fixture sweep");
    }

    #[test]
    fn flush_horizon_includes_preexisting_sealed_memtable_with_empty_active() -> crate::Result<()> {
        use lsm_tree::AbstractTree;

        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        keyspace.insert("old", "value")?;
        assert!(keyspace.rotate_memtable()?);
        assert_eq!(keyspace.tree.sealed_memtable_count(), 1);
        assert!(keyspace.tree.active_memtable().is_empty());

        keyspace.rotate_memtable_and_wait()?;
        assert_eq!(keyspace.tree.sealed_memtable_count(), 0);
        assert_eq!(keyspace.get("old")?.as_deref(), Some(b"value".as_slice()));
        Ok(())
    }

    #[test]
    fn flush_horizon_does_not_chase_later_rotations() -> crate::Result<()> {
        use lsm_tree::AbstractTree;
        use std::{sync::mpsc, time::Duration};

        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        keyspace.insert("old", "old-value")?;
        let horizon = keyspace.capture_flush_horizon()?;

        let flush_lock = keyspace.tree.get_flush_lock();
        let (started_tx, started_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();
        std::thread::scope(|scope| -> crate::Result<()> {
            scope.spawn(|| {
                started_tx.send(()).expect("receiver is alive");
                result_tx.send(horizon.wait()).expect("receiver is alive");
            });
            started_rx.recv().expect("wait thread started");
            let finished_while_locked = result_rx.recv_timeout(Duration::from_millis(50)).ok();

            let rotation = (|| -> crate::Result<bool> {
                keyspace.insert("between", "between-value")?;
                keyspace.rotate_memtable()
            })();
            drop(flush_lock);

            assert!(rotation?);
            assert!(finished_while_locked.is_none());
            result_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("captured flush finishes after lock release")?;
            Ok(())
        })?;
        assert_eq!(keyspace.tree.sealed_memtable_count(), 0);

        keyspace.insert("new", "new-value")?;
        assert!(keyspace.rotate_memtable()?);
        assert_eq!(keyspace.tree.sealed_memtable_count(), 1);
        horizon.wait()?;
        assert_eq!(keyspace.tree.sealed_memtable_count(), 1);
        assert_eq!(
            keyspace.get("old")?.as_deref(),
            Some(b"old-value".as_slice())
        );
        assert_eq!(
            keyspace.get("between")?.as_deref(),
            Some(b"between-value".as_slice())
        );
        assert_eq!(
            keyspace.get("new")?.as_deref(),
            Some(b"new-value".as_slice())
        );
        Ok(())
    }

    #[test]
    fn empty_native_flush_still_installs_horizon() -> crate::Result<()> {
        use lsm_tree::AbstractTree;

        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        keyspace.insert("once", "value")?;
        let mut delete = db.batch();
        delete.remove_weak(&keyspace, "once");
        delete.commit()?;
        let clock = db.keyspace("clock", KeyspaceCreateOptions::default)?;
        clock.insert("tick", "later")?;

        let horizon = keyspace.capture_flush_horizon()?;
        horizon.wait()?;
        assert_eq!(keyspace.tree.sealed_memtable_count(), 0);
        assert!(keyspace.get("once")?.is_none());
        assert_eq!(keyspace.table_count(), 0);
        Ok(())
    }

    #[test]
    fn flush_horizon_rejects_clear_and_delete() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let cleared = db.keyspace("cleared", KeyspaceCreateOptions::default)?;
        cleared.insert("old", "value")?;
        let clear_horizon = cleared.capture_flush_horizon()?;
        cleared.clear()?;
        assert!(matches!(
            clear_horizon.wait(),
            Err(crate::Error::FlushHorizonInvalidated)
        ));

        let deleted = db.keyspace("deleted", KeyspaceCreateOptions::default)?;
        deleted.insert("old", "value")?;
        let delete_horizon = deleted.capture_flush_horizon()?;
        db.delete_keyspace(deleted)?;
        assert!(matches!(
            delete_horizon.wait(),
            Err(crate::Error::KeyspaceDeleted)
        ));
        Ok(())
    }

    #[test]
    fn sub_threshold_journal_seal_preserves_values_after_reopen() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        let value = vec![0x5a; 64 * 1024];
        keyspace.insert("key", value.clone())?;
        db.persist(PersistMode::SyncAll)?;
        let status = db.maintenance_status()?;
        assert!(status.active_journal_bytes > 0);
        assert!(status.active_journal_bytes < 64_000_000);
        assert!(db
            .seal_active_journal_if(status.active_journal_bytes + 1)?
            .is_none());
        let sealed = db.seal_active_journal_if(1)?.unwrap();
        assert_eq!(sealed.logical_bytes, status.active_journal_bytes);
        keyspace.rotate_memtable_and_wait()?;
        assert_eq!(keyspace.get("key")?.as_deref(), Some(value.as_slice()));
        drop(keyspace);
        drop(db);

        let db = Database::builder(&dir).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        assert_eq!(keyspace.get("key")?.as_deref(), Some(value.as_slice()));
        Ok(())
    }

    #[test]
    fn held_snapshot_then_idle_rewrite_reclaims_without_new_writes() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        let value = vec![0x7b; 256 * 1024];
        keyspace.insert("key", value.clone())?;
        let held = db.snapshot();
        keyspace.remove("key")?;
        keyspace.rotate_memtable_and_wait()?;
        let (first_committed, _, first_safe) = sweep(&keyspace, 128 * 1024 * 1024)?;
        assert!(first_committed);
        assert!(held.get(&keyspace, "key")?.as_deref() == Some(value.as_slice()));
        assert!(keyspace.get("key")?.is_none());
        let before = keyspace.disk_space();
        drop(held);
        let (second_committed, _, second_safe) = sweep(&keyspace, 128 * 1024 * 1024)?;
        assert!(second_committed);
        assert!(second_safe > first_safe);
        assert!(keyspace.get("key")?.is_none());
        assert!(keyspace.disk_space() < before);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn terminal_version_gc_reclaims_physical_tail_without_reopen() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        let mut state = 0x7b2f_91ca_d84e_56a3_u64;
        let value = (0..256 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 24) as u8
            })
            .collect::<Vec<_>>();
        keyspace.insert("key", value.clone())?;
        let held = db.snapshot();
        keyspace.remove("key")?;
        keyspace.rotate_memtable_and_wait()?;
        assert!(sweep(&keyspace, 1024)?.0);

        let protected = keyspace.collect_obsolete_versions()?;
        assert!(protected.remaining_versions > 0);
        assert!(protected.protected_by_snapshot);
        assert_eq!(
            held.get(&keyspace, "key")?.as_deref(),
            Some(value.as_slice())
        );
        assert!(keyspace.get("key")?.is_none());

        drop(held);
        assert!(sweep(&keyspace, 1024)?.0);
        let before = allocated_bytes(dir.path())?;
        let mut retired = 0;
        for _ in 0..32 {
            let report = keyspace.collect_obsolete_versions()?;
            retired += report.retired_versions;
            if report.remaining_versions == 0 {
                break;
            }
            assert!(!report.protected_by_snapshot);
        }
        let after = allocated_bytes(dir.path())?;
        assert!(retired > 0);
        assert!(
            after < before,
            "native version GC must release obsolete SST files"
        );
        assert_eq!(keyspace.collect_obsolete_versions()?.remaining_versions, 0);
        assert!(keyspace.get("key")?.is_none());
        Ok(())
    }

    #[test]
    fn captured_version_gc_finishes_while_later_snapshot_protects_new_versions() -> crate::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        keyspace.insert("old", "value")?;
        let held = db.snapshot();
        keyspace.remove("old")?;
        keyspace.capture_flush_horizon()?.wait()?;
        assert!(sweep(&keyspace, 128 << 20)?.0);
        let captured = keyspace.capture_version_gc_horizon();
        let blocked = captured.collect()?;
        assert!(blocked.remaining && blocked.protected_by_snapshot);
        assert_eq!(
            held.get(&keyspace, "old")?.as_deref(),
            Some(b"value".as_slice())
        );

        keyspace.insert("future", "first")?;
        keyspace.capture_flush_horizon()?.wait()?;
        let later = db.snapshot();
        keyspace.insert("future", "second")?;
        keyspace.capture_flush_horizon()?.wait()?;
        drop(held);

        let completed = captured.collect()?;
        assert!(!completed.remaining && !completed.protected_by_snapshot);
        let all_versions = keyspace.collect_obsolete_versions()?;
        assert!(all_versions.remaining_versions > 0 && all_versions.protected_by_snapshot);
        assert_eq!(
            later.get(&keyspace, "future")?.as_deref(),
            Some(b"first".as_slice())
        );
        assert_eq!(
            keyspace.get("future")?.as_deref(),
            Some(b"second".as_slice())
        );
        assert!(keyspace.get("old")?.is_none());
        Ok(())
    }

    #[test]
    fn oversized_single_table_progresses_and_upper_tombstone_does_not_resurrect(
    ) -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        let mut state = 0x91e1_0da5_c79e_7b1d_u64;
        let value = (0..256 * 1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state >> 24) as u8
            })
            .collect::<Vec<_>>();
        keyspace.insert("key", value)?;
        keyspace.rotate_memtable_and_wait()?;
        keyspace.major_compact()?;
        let before = keyspace.disk_space();
        keyspace.remove("key")?;
        keyspace.rotate_memtable_and_wait()?;
        let (committed, oversized, _) = sweep(&keyspace, 4096)?;
        assert!(keyspace.get("key")?.is_none());
        assert!(oversized);
        assert!(committed);
        assert!(keyspace.disk_space() < before);
        Ok(())
    }
}
