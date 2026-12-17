//! Reproduce queued flush interleavings against a stale GC watermark.
#![expect(clippy::unwrap_used, reason = "a failed rendezvous must fail the test")]
use crate::{Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable};
use lsm_tree::config::CompressionPolicy;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Condvar, Mutex, OnceLock},
    time::Duration,
};

#[derive(Default)]
struct Hook {
    sampled: Mutex<Option<u64>>,
    wake: Condvar,
    at_lock: Mutex<bool>,
    lock_wake: Condvar,
    second_sealed: Mutex<bool>,
    seal_wake: Condvar,
    rotations: std::sync::atomic::AtomicUsize,
    delay_second_refresh: bool,
}
static HOOKS: OnceLock<Mutex<HashMap<PathBuf, Arc<Hook>>>> = OnceLock::new();
fn hook(path: &Path) -> Option<Arc<Hook>> {
    HOOKS
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .get(path)
        .cloned()
}
pub(crate) fn after_enqueue(path: &Path) {
    let Some(hook) = hook(path) else {
        return;
    };
    if hook.delay_second_refresh {
        let lock = hook.at_lock.lock().unwrap();
        let (lock, timeout) = hook
            .lock_wake
            .wait_timeout_while(lock, Duration::from_secs(10), |value| !*value)
            .unwrap();
        assert!(
            !timeout.timed_out() && *lock,
            "worker did not reach flush lock boundary"
        );
        return;
    }
    let value = hook.sampled.lock().unwrap();
    let (value, timeout) = hook
        .wake
        .wait_timeout_while(value, Duration::from_secs(10), |value| value.is_none())
        .unwrap();
    assert!(
        !timeout.timed_out() && value.is_some(),
        "flush worker did not reach its sampling boundary"
    );
}
pub(crate) fn before_gc(path: &Path) {
    let Some(hook) = hook(path) else {
        return;
    };
    if hook.delay_second_refresh
        && hook
            .rotations
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            == 1
    {
        *hook.second_sealed.lock().unwrap() = true;
        hook.seal_wake.notify_all();
        let sampled = hook.sampled.lock().unwrap();
        let (sampled, timeout) = hook
            .wake
            .wait_timeout_while(sampled, Duration::from_secs(10), |value| value.is_none())
            .unwrap();
        assert!(
            !timeout.timed_out() && sampled.is_some(),
            "blocked worker did not sample after second seal"
        );
    }
}
pub(crate) fn before_lock(path: &Path) {
    if let Some(hook) = hook(path) {
        *hook.at_lock.lock().unwrap() = true;
        hook.lock_wake.notify_all();
    }
}
pub(crate) fn after_sample(path: &Path, watermark: u64) {
    if let Some(hook) = hook(path) {
        let mut value = hook.sampled.lock().unwrap();
        if value.is_none() {
            *value = Some(watermark);
            hook.wake.notify_all();
        }
    }
}
struct Installed(PathBuf);
impl Drop for Installed {
    fn drop(&mut self) {
        HOOKS.get().unwrap().lock().unwrap().remove(&self.0);
    }
}
fn value(index: u64) -> Vec<u8> {
    let mut state = 0xcafe_1234_5678_0001u64 ^ index;
    (0..1 << 20)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}
fn check_current(keys: &Keyspace) -> crate::Result<()> {
    for index in 0..4u64 {
        assert!(keys.get(index.to_be_bytes())?.is_none());
    }
    Ok(())
}
fn run_case(held: bool) -> crate::Result<u64> {
    let directory = tempfile::tempdir()?;
    let db = Database::builder(directory.path())
        .worker_threads(1)
        .max_journaling_size(1 << 30)
        .open()?;
    let keys = db.keyspace("ipc", || {
        KeyspaceCreateOptions::default()
            .data_block_compression_policy(CompressionPolicy::disabled())
    })?;
    let initial_safe = db.maintenance_status()?.safe_seqno;
    let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
    for index in 0..4u64 {
        batch.insert(&keys, index.to_be_bytes(), value(index));
    }
    batch.commit()?;
    let original = held.then(|| db.snapshot());
    let snapshot = original.clone();
    drop(original);
    let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
    for index in 0..4u64 {
        batch.remove(&keys, index.to_be_bytes());
    }
    batch.commit()?;
    let visible = db.visible_seqno();
    assert_eq!(
        db.supervisor.snapshot_tracker.open_snapshots(),
        usize::from(held)
    );
    let path = keys.path().to_owned();
    let hook = Arc::new(Hook::default());
    HOOKS
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .insert(path.clone(), hook.clone());
    let installed = Installed(path);
    keys.capture_flush_horizon()?.wait()?;
    let sampled = hook.sampled.lock().unwrap().unwrap();
    let output = keys.native_sst_io_reader().snapshot().flush;
    check_current(&keys)?;
    if let Some(snapshot) = &snapshot {
        for index in 0..4u64 {
            assert_eq!(
                snapshot.get(&keys, index.to_be_bytes())?.as_deref(),
                Some(value(index).as_slice())
            );
        }
    }
    eprintln!("GC_WITNESS {{\"held_snapshot\":{held},\"initial_safe\":{initial_safe},\"visible_after_deletes\":{visible},\"worker_sampled_safe\":{sampled},\"flush_created_bytes\":{},\"flush_created_files\":{},\"current_absent\":true,\"held_snapshot_exact\":true}}", output.created_bytes, output.created_files);
    drop(installed);
    drop(snapshot);
    db.maintenance_status()?;
    keys.major_compact()?;
    let mut epoch = keys.begin_maintenance_epoch()?;
    let mut complete = false;
    for _ in 0..128 {
        if epoch.step(128 << 20)?.done {
            complete = true;
            break;
        }
    }
    assert!(complete, "finite cleanup did not finish");
    check_current(&keys)?;
    drop(epoch);
    drop(keys);
    drop(db);
    let reopened = Database::builder(directory.path())
        .worker_threads(1)
        .open()?;
    let keys = reopened.keyspace("ipc", KeyspaceCreateOptions::default)?;
    check_current(&keys)?;
    Ok(output.created_bytes)
}

#[test]
fn queued_flush_refreshes_gc_without_losing_held_snapshot() -> crate::Result<()> {
    let held_bytes = run_case(true)?;
    assert!(
        held_bytes > 4 << 20,
        "live snapshot payload was not retained physically"
    );
    let unheld_bytes = run_case(false)?;
    assert!(
        unheld_bytes < 64 << 10,
        "unpinned deleted IPC payload was unnecessarily written: {unheld_bytes} bytes"
    );
    Ok(())
}

#[test]
fn queued_flush_does_not_keep_prelock_cached_watermark() -> crate::Result<()> {
    use lsm_tree::AbstractTree;
    let directory = tempfile::tempdir()?;
    let db = Database::builder(directory.path())
        .worker_threads(1)
        .max_journaling_size(1 << 30)
        .open()?;
    let keys = db.keyspace("ipc", || {
        KeyspaceCreateOptions::default()
            .data_block_compression_policy(CompressionPolicy::disabled())
    })?;
    db.maintenance_status()?;
    let flush_lock = keys.tree.get_flush_lock();
    let hook = Arc::new(Hook {
        delay_second_refresh: true,
        ..Hook::default()
    });
    HOOKS
        .get_or_init(Default::default)
        .lock()
        .unwrap()
        .insert(keys.path().to_owned(), hook.clone());
    let installed = Installed(keys.path().to_owned());
    for start in [0u64, 4] {
        let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
        for index in start..start + 4 {
            batch.insert(&keys, index.to_be_bytes(), value(index));
        }
        batch.commit()?;
        let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
        for index in start..start + 4 {
            batch.remove(&keys, index.to_be_bytes());
        }
        batch.commit()?;
        if start == 0 {
            keys.capture_flush_horizon()?;
        }
    }
    assert_eq!(db.supervisor.snapshot_tracker.open_snapshots(), 0);
    let keyspace = keys.clone();
    let second = std::thread::spawn(move || keyspace.capture_flush_horizon());
    let sealed = hook.second_sealed.lock().unwrap();
    let (sealed, timeout) = hook
        .seal_wake
        .wait_timeout_while(sealed, Duration::from_secs(10), |value| !*value)
        .unwrap();
    assert!(
        !timeout.timed_out() && *sealed,
        "second rotation did not seal before its GC refresh"
    );
    drop(sealed);
    drop(flush_lock);
    second.join().unwrap()?.wait()?;
    let output = keys.native_sst_io_reader().snapshot().flush;
    let sampled = hook.sampled.lock().unwrap().unwrap();
    for index in 0..8u64 {
        assert!(keys.get(index.to_be_bytes())?.is_none());
    }
    eprintln!("GC_LOCK_WITNESS {{\"visible_after_deletes\":{},\"worker_sampled_safe\":{sampled},\"flush_created_bytes\":{},\"flush_created_files\":{},\"current_absent\":true}}",db.visible_seqno(),output.created_bytes,output.created_files);
    drop(installed);
    db.maintenance_status()?;
    keys.major_compact()?;
    drop(keys);
    drop(db);
    let reopened = Database::builder(directory.path())
        .worker_threads(1)
        .open()?;
    let keys = reopened.keyspace("ipc", KeyspaceCreateOptions::default)?;
    for index in 0..8u64 {
        assert!(keys.get(index.to_be_bytes())?.is_none());
    }
    assert!(
        output.created_bytes < 64 << 10,
        "second sealed unpinned payload used a prelock cached watermark: {} bytes",
        output.created_bytes
    );
    Ok(())
}
