// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::Keyspace;
use std::sync::atomic::Ordering;

/// A finite native SST sweep owned by one live keyspace.
/// Dropping it releases its temporary writer partition policy.
pub struct MaintenanceEpoch {
    owner: Keyspace,
    clear_generation: u64,
    native: lsm_tree::MaintenanceEpoch,
}

/// A finite manifest and file cleanup obligation for one live keyspace.
pub struct ReclamationHorizon {
    owner: Keyspace,
    clear_generation: u64,
    native: lsm_tree::ReclamationHorizon,
}

impl ReclamationHorizon {
    /// Uses Fjall's snapshot fence and retries retired-file deletion only after
    /// native readers release their handles. Later retirements are excluded.
    pub fn collect(&self) -> crate::Result<lsm_tree::ReclamationProgress> {
        if self.owner.is_deleted.load(Ordering::Acquire) {
            return Err(crate::Error::KeyspaceDeleted);
        }
        if self.owner.is_poisoned.is_poisoned() {
            return Err(crate::Error::Poisoned);
        }
        if self.owner.clear_generation.load(Ordering::Acquire) != self.clear_generation {
            return Err(crate::Error::MaintenanceEpochInvalidated);
        }
        let instant = self
            .owner
            .supervisor
            .snapshot_tracker
            .gc_and_version_instant();
        Ok(self
            .owner
            .tree
            .collect_reclamation_before(&self.native, instant, 32)?)
    }
}

/// Outcome of one finite sweep action, with the actual native GC watermark.
#[derive(Clone, Copy, Debug)]
pub struct EpochStep {
    /// All captured intervals have been processed; version GC is separate.
    pub done: bool,
    /// This call installed its own manifest transition.
    pub committed: bool,
    /// Full physical SST bytes selected by this action.
    pub input_bytes: u64,
    /// Full physical SST bytes installed by this action.
    pub output_bytes: u64,
    /// Input exceeded the caller's preferred size, which is not a hard cap.
    pub oversize: bool,
    /// Snapshot-safe MVCC watermark sampled for this action.
    pub safe_seqno: lsm_tree::SeqNo,
}

impl MaintenanceEpoch {
    fn check_owner(&self) -> crate::Result<()> {
        if self.owner.is_deleted.load(Ordering::Acquire) {
            return Err(crate::Error::KeyspaceDeleted);
        }
        if self.owner.is_poisoned.is_poisoned() {
            return Err(crate::Error::Poisoned);
        }
        if self.owner.clear_generation.load(Ordering::Acquire) != self.clear_generation {
            return Err(crate::Error::MaintenanceEpochInvalidated);
        }
        Ok(())
    }

    /// Runs one native action using Fjall's current snapshot-safe watermark.
    /// The caller must first flush the writes its sweep is intended to cover.
    pub fn step(&mut self, preferred_input_bytes: u64) -> crate::Result<EpochStep> {
        self.check_owner()?;
        self.owner.supervisor.snapshot_tracker.gc();
        let safe_seqno = self
            .owner
            .supervisor
            .snapshot_tracker
            .get_seqno_safe_to_gc();
        let result = self.native.step(safe_seqno, preferred_input_bytes)?;
        self.check_owner()?;
        Ok(EpochStep {
            done: result.done,
            committed: result.committed,
            input_bytes: result.input_bytes,
            output_bytes: result.output_bytes,
            oversize: result.oversize,
            safe_seqno,
        })
    }
}

impl Keyspace {
    /// Captures matching finite manifest and physical cleanup cutoffs.
    pub fn capture_reclamation_horizon(&self) -> ReclamationHorizon {
        ReclamationHorizon {
            owner: self.clone(),
            clear_generation: self.clear_generation.load(Ordering::Acquire),
            native: self.tree.capture_reclamation_horizon(),
        }
    }

    /// Freezes the native sweep's finite intervals without holding the writer
    /// journal lock for SST I/O. Later writes cannot extend the interval list.
    pub fn begin_maintenance_epoch(&self) -> crate::Result<MaintenanceEpoch> {
        if self.is_deleted.load(Ordering::Acquire) {
            return Err(crate::Error::KeyspaceDeleted);
        }
        if self.is_poisoned.is_poisoned() {
            return Err(crate::Error::Poisoned);
        }
        let clear_generation = self.clear_generation.load(Ordering::Acquire);
        let epoch = MaintenanceEpoch {
            owner: self.clone(),
            clear_generation,
            native: self.tree.begin_maintenance_epoch()?,
        };
        epoch.check_owner()?;
        Ok(epoch)
    }
}

#[cfg(test)]
mod tests {
    use crate::{Database, KeyspaceCreateOptions, PersistMode};

    // The old live cursor selects each new L0 run forever. A fixed sweep must
    // finish while every action receives another flush, without losing any
    // of those later values or resurrecting the captured deletion.
    #[test]
    fn captured_epoch_finishes_with_a_new_flush_before_every_step() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        #[allow(deprecated)]
        let db = Database::builder(&dir)
            .worker_threads_unchecked(0)
            .max_write_buffer_size(Some(4 << 20))
            .open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        keyspace.insert("z/deleted", vec![0x5a; 256 * 1024])?;
        keyspace.insert("z/kept", "original")?;
        keyspace.capture_flush_horizon()?.wait()?;
        keyspace.major_compact()?;
        keyspace.remove("z/deleted")?;
        keyspace.capture_flush_horizon()?.wait()?;

        let mut epoch = keyspace.begin_maintenance_epoch()?;
        let mut complete = false;
        let mut writes = 0_u32;
        for index in 0..32_u32 {
            let value = index.to_be_bytes();
            keyspace.insert(format!("a/{index:04}"), value)?;
            keyspace.insert("z/kept", value)?;
            keyspace.capture_flush_horizon()?.wait()?;
            writes += 1;
            let step = epoch.step(128 << 20)?;
            assert!(keyspace.get("z/deleted")?.is_none());
            assert_eq!(keyspace.get("z/kept")?.as_deref(), Some(value.as_slice()));
            if step.done {
                complete = true;
                break;
            }
        }
        assert!(
            complete,
            "new flushes extended the captured sweep indefinitely"
        );
        drop(epoch);
        db.persist(PersistMode::SyncAll)?;
        drop(keyspace);
        drop(db);

        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        for index in 0..writes {
            assert_eq!(
                keyspace.get(format!("a/{index:04}"))?.as_deref(),
                Some(index.to_be_bytes().as_slice())
            );
        }
        assert!(keyspace.get("z/deleted")?.is_none());
        assert_eq!(
            keyspace.get("z/kept")?.as_deref(),
            Some((writes - 1).to_be_bytes().as_slice())
        );
        Ok(())
    }

    // A stale token must not certify cleanup for a cleared or deleted keyspace.
    #[test]
    fn captured_epoch_rejects_clear_and_delete() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let keyspace = db.keyspace("data", KeyspaceCreateOptions::default)?;
        keyspace.insert("old", "value")?;
        keyspace.capture_flush_horizon()?.wait()?;
        let mut epoch = keyspace.begin_maintenance_epoch()?;
        keyspace.clear()?;
        keyspace.insert("new", "value")?;
        assert!(matches!(
            epoch.step(128 << 20),
            Err(crate::Error::MaintenanceEpochInvalidated)
        ));
        assert!(keyspace.get("old")?.is_none());
        assert_eq!(keyspace.get("new")?.as_deref(), Some(b"value".as_slice()));
        drop(epoch);

        let mut epoch = keyspace.begin_maintenance_epoch()?;
        db.delete_keyspace(keyspace)?;
        assert!(matches!(
            epoch.step(128 << 20),
            Err(crate::Error::KeyspaceDeleted)
        ));
        Ok(())
    }
}
