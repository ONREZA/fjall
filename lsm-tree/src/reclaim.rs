// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

//! Finite, retryable cleanup of files removed from installed manifests.

use crate::file::fsync_directory;
use std::{
    collections::BTreeMap,
    io,
    ops::Bound::{Excluded, Included},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex,
    },
};

const READER_OWNED: u8 = 0;
const NEEDS_UNLINK: u8 = 1;
const NEEDS_DIRECTORY_SYNC: u8 = 2;
const COMPLETE: u8 = 3;

/// Native cleanup state for one tree. It never owns a table or blob-file Arc.
#[derive(Default)]
pub(crate) struct Reclaimer {
    registry: Mutex<Registry>,
    collect_lock: Mutex<()>,
    ready_cursor: Mutex<u64>,
}

#[derive(Default)]
struct Registry {
    next_id: u64,
    tickets: BTreeMap<u64, Arc<Ticket>>,
}

/// A file removed from a manifest, but possibly still owned by a reader.
/// The path is intentionally excluded from Debug output.
pub(crate) struct Ticket {
    path: PathBuf,
    state: AtomicU8,
}

impl std::fmt::Debug for Ticket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetiredFileTicket")
            .field("state", &self.state.load(Ordering::Acquire))
            .finish()
    }
}

impl Ticket {
    /// Called by the final file owner after its unlink attempt and cache eviction.
    pub(crate) fn record_drop_unlink(&self, result: &io::Result<()>) {
        let state = match result {
            Ok(()) => NEEDS_DIRECTORY_SYNC,
            Err(error) if error.kind() == io::ErrorKind::NotFound => NEEDS_DIRECTORY_SYNC,
            Err(_) => NEEDS_UNLINK,
        };
        self.state.store(state, Ordering::Release);
    }
}

/// A finite deletion obligation. Tickets added after capture cannot extend it.
pub(crate) struct DeletionHorizon {
    owner: Arc<Reclaimer>,
    cutoff: u64,
    scan_cursor: Mutex<u64>,
}

/// Progress toward durable absence of captured file paths.
pub(crate) struct DeletionProgress {
    pub(crate) retired_files: usize,
    pub(crate) remaining: bool,
    pub(crate) protected_by_readers: bool,
}

impl Reclaimer {
    /// Registers one file after its removal from the installed manifest.
    /// Exhausting the monotonic ticket space is fail-stop, never a silent loss.
    pub(crate) fn register(&self, path: &Path) -> Arc<Ticket> {
        let mut registry = self.registry.lock().expect("reclaimer lock is poisoned");
        let next_id = registry
            .next_id
            .checked_add(1)
            .expect("native deletion ticket counter exhausted");
        registry.next_id = next_id;
        let ticket = Arc::new(Ticket {
            path: path.to_path_buf(),
            state: AtomicU8::new(READER_OWNED),
        });
        registry.tickets.insert(next_id, ticket.clone());
        ticket
    }

    /// Captures exactly the tickets registered so far.
    pub(crate) fn capture(self: &Arc<Self>) -> DeletionHorizon {
        let cutoff = self
            .registry
            .lock()
            .expect("reclaimer lock is poisoned")
            .next_id;
        DeletionHorizon {
            owner: self.clone(),
            cutoff,
            scan_cursor: Mutex::new(0),
        }
    }

    /// Opportunistically drains current tickets without extending a captured horizon.
    pub(crate) fn collect_ready(&self, limit: usize) -> crate::Result<DeletionProgress> {
        let cutoff = self
            .registry
            .lock()
            .expect("reclaimer lock is poisoned")
            .next_id;
        self.collect_through(cutoff, &self.ready_cursor, limit)
    }

    fn select_batch(&self, cutoff: u64, after: u64, limit: usize) -> Vec<(u64, Arc<Ticket>)> {
        if limit == 0 {
            return Vec::new();
        }
        let registry = self.registry.lock().expect("reclaimer lock is poisoned");
        let mut selected = Vec::with_capacity(limit);
        if after < cutoff {
            selected.extend(
                registry
                    .tickets
                    .range((Excluded(after), Included(cutoff)))
                    .take(limit)
                    .map(|(&id, ticket)| (id, ticket.clone())),
            );
        }
        if selected.len() < limit {
            selected.extend(
                registry
                    .tickets
                    .range(..=after.min(cutoff))
                    .take(limit - selected.len())
                    .map(|(&id, ticket)| (id, ticket.clone())),
            );
        }
        selected
    }

    fn prune_completed(&self, ids: &[u64]) {
        let mut registry = self.registry.lock().expect("reclaimer lock is poisoned");
        for &id in ids {
            if registry
                .tickets
                .get(&id)
                .is_some_and(|ticket| ticket.state.load(Ordering::Acquire) == COMPLETE)
            {
                registry.tickets.remove(&id);
            }
        }
    }

    fn collect_through(
        &self,
        cutoff: u64,
        cursor: &Mutex<u64>,
        limit: usize,
    ) -> crate::Result<DeletionProgress> {
        let _collector = self
            .collect_lock
            .lock()
            .expect("reclaimer collection lock is poisoned");
        let mut cursor = cursor.lock().expect("reclaimer cursor lock is poisoned");
        let selected = self.select_batch(cutoff, *cursor, limit);
        let mut sync_by_folder: BTreeMap<PathBuf, Vec<(u64, Arc<Ticket>)>> = BTreeMap::new();
        let mut completed_ids = Vec::new();
        let mut protected_by_readers = false;

        for (id, ticket) in selected {
            *cursor = id;
            match ticket.state.load(Ordering::Acquire) {
                READER_OWNED => {
                    protected_by_readers = true;
                    continue;
                }
                COMPLETE => {
                    completed_ids.push(id);
                    continue;
                }
                NEEDS_UNLINK => {
                    match std::fs::remove_file(&ticket.path) {
                        Ok(()) => {}
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                        Err(error) => {
                            self.prune_completed(&completed_ids);
                            return Err(error.into());
                        }
                    }
                    ticket.state.store(NEEDS_DIRECTORY_SYNC, Ordering::Release);
                }
                NEEDS_DIRECTORY_SYNC => {}
                _ => unreachable!("invalid native deletion ticket state"),
            }
            let folder = ticket
                .path
                .parent()
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "retired file has no parent folder",
                    )
                })?
                .to_path_buf();
            sync_by_folder.entry(folder).or_default().push((id, ticket));
        }

        let mut retired_files = 0;
        for (folder, tickets) in sync_by_folder {
            if let Err(error) = fsync_directory(&folder) {
                self.prune_completed(&completed_ids);
                return Err(error.into());
            }
            for (id, ticket) in tickets {
                ticket.state.store(COMPLETE, Ordering::Release);
                completed_ids.push(id);
                retired_files += 1;
            }
        }
        self.prune_completed(&completed_ids);
        let remaining = self
            .registry
            .lock()
            .expect("reclaimer lock is poisoned")
            .tickets
            .range(..=cutoff)
            .next()
            .is_some();

        Ok(DeletionProgress {
            retired_files,
            remaining,
            protected_by_readers,
        })
    }
}

impl DeletionHorizon {
    /// Inspects at most `limit` tickets, wrapping past reader-owned files.
    /// `protected_by_readers` reports readers observed in this batch.
    pub(crate) fn collect(&self, limit: usize) -> crate::Result<DeletionProgress> {
        self.owner
            .collect_through(self.cutoff, &self.scan_cursor, limit)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::{cache::Cache, table::Writer, InternalValue, Table};

    fn make_table(path: &Path, id: u64) -> crate::Result<Table> {
        let mut writer = Writer::new(path.to_path_buf(), id, 0)?;
        writer.write(InternalValue::from_components(
            "key",
            "value",
            1,
            crate::ValueType::Value,
        ))?;
        let (_, checksum) = writer
            .finish()?
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "test table was empty"))?;
        Table::recover(
            path.to_path_buf(),
            checksum,
            0,
            0,
            Arc::new(Cache::with_capacity_bytes(1 << 20)),
            None,
            false,
            false,
            #[cfg(feature = "metrics")]
            Arc::new(crate::metrics::Metrics::default()),
        )
    }

    #[test]
    fn captured_cleanup_retries_unlink_after_final_reader_without_new_files() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let old_path = dir.path().join("1");
        let saved_path = dir.path().join("saved");
        let old = make_table(&old_path, 1)?;
        let reader = old.clone();
        let value = reader
            .scan()?
            .next()
            .transpose()?
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing test value"))?
            .value;
        assert_eq!(value.as_ref(), b"value");

        let reclaimer = Arc::new(Reclaimer::default());
        old.mark_as_deleted(&reclaimer);
        let horizon = reclaimer.capture();
        drop(old);
        let held = horizon.collect(8)?;
        assert!(held.remaining && held.protected_by_readers);
        assert!(old_path.is_file());

        // An actual directory at the path makes remove_file fail under root too.
        std::fs::rename(&old_path, &saved_path)?;
        std::fs::create_dir(&old_path)?;
        drop(reader);
        assert!(horizon.collect(8).is_err());
        assert!(old_path.is_dir());

        std::fs::remove_dir(&old_path)?;
        std::fs::rename(&saved_path, &old_path)?;
        let later_path = dir.path().join("2");
        let later = make_table(&later_path, 2)?;
        later.mark_as_deleted(&reclaimer);

        let finished = horizon.collect(8)?;
        assert_eq!(finished.retired_files, 1);
        assert!(!finished.remaining && !finished.protected_by_readers);
        assert!(!old_path.exists());
        assert!(
            later_path.exists(),
            "a later ticket must not extend the horizon"
        );

        drop(later);
        let later_horizon = reclaimer.capture();
        let later_finished = later_horizon.collect(8)?;
        assert_eq!(later_finished.retired_files, 1);
        assert!(!later_finished.remaining);
        assert!(!later_path.exists());
        Ok(())
    }

    #[test]
    fn small_batches_pass_held_reader_and_exclude_later_files() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let reclaimer = Arc::new(Reclaimer::default());
        let mut captured_paths = Vec::new();
        let mut held_reader = None;
        for id in 1..=8 {
            let path = dir.path().join(id.to_string());
            let table = make_table(&path, id)?;
            table.mark_as_deleted(&reclaimer);
            if id == 1 {
                held_reader = Some(table.clone());
            }
            drop(table);
            captured_paths.push(path);
        }
        let horizon = reclaimer.capture();

        let mut later_paths = Vec::new();
        let mut later_readers = Vec::new();
        for id in 9..=12 {
            let path = dir.path().join(id.to_string());
            let table = make_table(&path, id)?;
            table.mark_as_deleted(&reclaimer);
            later_paths.push(path);
            later_readers.push(table);
        }

        let mut retired = 0;
        for _ in 0..8 {
            retired += horizon.collect(2)?.retired_files;
            if retired == 7 {
                break;
            }
        }
        assert_eq!(retired, 7);
        assert!(captured_paths.first().is_some_and(|path| path.exists()));
        assert!(captured_paths.iter().skip(1).all(|path| !path.exists()));
        assert!(later_paths.iter().all(|path| path.exists()));

        drop(held_reader);
        let done = horizon.collect(2)?;
        assert_eq!(done.retired_files, 1);
        assert!(!done.remaining);
        assert!(captured_paths.iter().all(|path| !path.exists()));
        assert!(later_paths.iter().all(|path| path.exists()));

        drop(later_readers);
        let later_horizon = reclaimer.capture();
        for _ in 0..4 {
            if !later_horizon.collect(2)?.remaining {
                break;
            }
        }
        assert!(later_paths.iter().all(|path| !path.exists()));
        Ok(())
    }
}
