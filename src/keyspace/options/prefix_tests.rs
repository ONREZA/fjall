// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::CreateOptions;
use crate::{Database, KeyspaceCreateOptions, PersistMode};
use lsm_tree::AbstractTree;

// Recovery must restore the physical policy, while a later creation closure
// must never silently activate it for an existing keyspace.
#[test]
fn table_partition_prefix_persists_without_reconfiguring_existing_keyspaces() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    {
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let partitioned = db.keyspace("partitioned", || {
            KeyspaceCreateOptions::default().table_partition_prefix_len(3)
        })?;
        let legacy = db.keyspace("legacy", KeyspaceCreateOptions::default)?;
        let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(&partitioned, "cat/live", "published");
        batch.insert(&partitioned, "wal/pending", "accepted");
        batch.insert(&legacy, "old", "readable");
        batch.commit()?;
        partitioned.capture_flush_horizon()?.wait()?;
        assert_eq!(partitioned.tree.table_count(), 2);
    }
    let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
    let partitioned = db.keyspace("partitioned", KeyspaceCreateOptions::default)?;
    assert_eq!(partitioned.config.table_partition_prefix_len, 3);
    assert_eq!(partitioned.tree.tree_config().table_partition_prefix_len, 3);
    assert_eq!(
        partitioned.get("cat/live")?.as_deref(),
        Some(b"published".as_slice())
    );
    assert_eq!(
        partitioned.get("wal/pending")?.as_deref(),
        Some(b"accepted".as_slice())
    );
    let legacy = db.keyspace("legacy", || {
        KeyspaceCreateOptions::default().table_partition_prefix_len(3)
    })?;
    assert_eq!(legacy.config.table_partition_prefix_len, 0);
    assert_eq!(legacy.get("old")?.as_deref(), Some(b"readable".as_slice()));
    Ok(())
}

// Existing persisted configurations have no prefix property. Decode the real
// native metadata entries without it, rather than assuming a new default applies.
#[test]
fn table_partition_prefix_missing_persisted_option_remains_disabled() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let seqno = lsm_tree::SequenceNumberCounter::default();
    let visible = lsm_tree::SequenceNumberCounter::default();
    let tree = lsm_tree::Config::new(&dir, seqno.clone(), visible.clone()).open()?;
    let key = crate::meta_keyspace::encode_config_key(1, "table_partition_prefix_len");
    let mut kvs = CreateOptions::default().encode_kvs(1);
    kvs.retain(|(candidate, _)| *candidate != key);
    kvs.sort_by(|left, right| left.0.cmp(&right.0));
    let mut ingestion = tree.ingestion()?;
    for (key, value) in kvs {
        ingestion.write(key, value)?;
    }
    ingestion.finish()?;
    let metadata =
        crate::meta_keyspace::MetaKeyspace::new(tree, Default::default(), seqno, visible);
    assert_eq!(
        CreateOptions::from_kvs(1, &metadata)?.table_partition_prefix_len,
        0
    );
    Ok(())
}

// An existing store needs an explicit startup activation before journal replay.
// Mixed legacy SSTs and unflushed SyncAll entries must both survive activation,
// snapshot-protected repacking, and a later open without the override.
#[test]
fn table_partition_prefix_startup_override_recovers_populated_legacy_store() -> crate::Result<()> {
    use crate::Readable;
    let dir = tempfile::tempdir()?;
    {
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let data = db.keyspace("data", KeyspaceCreateOptions::default)?;
        let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
        batch.insert(&data, "a/one", "old-a");
        batch.insert(&data, "b/two", "old-b");
        batch.commit()?;
        data.capture_flush_horizon()?.wait()?;
        assert_eq!(
            data.tree.table_count(),
            1,
            "legacy fixture must contain a mixed SST"
        );
        let mut pending = db.batch().durability(Some(PersistMode::SyncAll));
        pending.insert(&data, "a/one", "replayed-a");
        pending.insert(&data, "c/pending", "replayed-c");
        pending.commit()?;
        assert_eq!(
            data.tree.table_count(),
            1,
            "pending fixture unexpectedly flushed"
        );
    }
    {
        let db = Database::builder(&dir)
            .worker_threads_unchecked(0)
            .table_partition_prefix("data", 1)
            .table_partition_prefix("fresh", 2)
            .open()?;
        let data = db.keyspace("data", KeyspaceCreateOptions::default)?;
        assert_eq!(data.config.table_partition_prefix_len, 1);
        assert_eq!(data.tree.tree_config().table_partition_prefix_len, 1);
        assert_eq!(
            CreateOptions::from_kvs(data.id, &db.meta_keyspace)?.table_partition_prefix_len,
            0
        );
        assert_eq!(
            data.get("a/one")?.as_deref(),
            Some(b"replayed-a".as_slice())
        );
        assert_eq!(
            data.get("c/pending")?.as_deref(),
            Some(b"replayed-c".as_slice())
        );
        let held = db.snapshot();
        data.insert("b/two", "new-b")?;
        db.persist(PersistMode::SyncAll)?;
        data.capture_flush_horizon()?.wait()?;
        let mut epoch = data.begin_maintenance_epoch()?;
        let mut complete = false;
        for _ in 0..32 {
            if epoch.step(128 << 20)?.done {
                complete = true;
                break;
            }
        }
        assert!(complete, "startup policy repacking did not finish");
        assert_eq!(
            held.get(&data, "b/two")?.as_deref(),
            Some(b"old-b".as_slice())
        );
        assert_eq!(data.get("b/two")?.as_deref(), Some(b"new-b".as_slice()));
        for table in data.tree.current_version().iter_tables() {
            assert_eq!(
                table
                    .metadata
                    .key_range
                    .min()
                    .first()
                    .expect("nonempty key"),
                table
                    .metadata
                    .key_range
                    .max()
                    .first()
                    .expect("nonempty key")
            );
        }
        let fresh = db.keyspace("fresh", KeyspaceCreateOptions::default)?;
        assert_eq!(fresh.config.table_partition_prefix_len, 2);
        assert_eq!(fresh.tree.tree_config().table_partition_prefix_len, 2);
    }
    let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
    let data = db.keyspace("data", KeyspaceCreateOptions::default)?;
    assert_eq!(data.config.table_partition_prefix_len, 0);
    assert_eq!(data.tree.tree_config().table_partition_prefix_len, 0);
    for (key, value) in [
        ("a/one", "replayed-a"),
        ("b/two", "new-b"),
        ("c/pending", "replayed-c"),
    ] {
        assert_eq!(data.get(key)?.as_deref(), Some(value.as_bytes()));
    }
    let fresh = db.keyspace("fresh", KeyspaceCreateOptions::default)?;
    assert_eq!(fresh.config.table_partition_prefix_len, 2);
    Ok(())
}
