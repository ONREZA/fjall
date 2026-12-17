// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::CreateOptions;
use crate::{Database, Keyspace, KeyspaceCreateOptions, PersistMode, Readable};
use lsm_tree::{compaction::Leveled, config::CompressionPolicy, AbstractTree, CompressionType};
use std::sync::Arc;

fn options() -> CreateOptions {
    CreateOptions::default()
        .data_block_compression_policy(CompressionPolicy::all(CompressionType::None))
}

fn value(key: u32, generation: u8) -> Vec<u8> {
    let mut bytes = vec![0; 1_024];
    let mut state = u64::from(key) + 1;
    for byte in &mut bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *byte = state.to_le_bytes()[0];
    }
    *bytes.first_mut().expect("nonempty fixture") = generation;
    bytes
}

fn check(data: &Keyspace, first: u32, end: u32, generation: u8) -> crate::Result<()> {
    for key in first..end {
        assert_eq!(
            data.get(key.to_be_bytes())?.as_deref(),
            Some(value(key, generation).as_slice())
        );
    }
    assert_eq!(data.iter().count(), (end - first) as usize);
    Ok(())
}

fn epoch(data: &Keyspace) -> crate::Result<u64> {
    let mut max_input = 0;
    let mut epoch = data.begin_maintenance_epoch()?;
    for _ in 0..128 {
        let step = epoch.step(128 << 20)?;
        max_input = max_input.max(step.input_bytes);
        if step.done {
            return Ok(max_input);
        }
    }
    panic!("finite target-policy epoch did not complete");
}

// A small target must reach real flush, ingest and ordinary-compaction outputs,
// without changing the strategy's independently configured L0 threshold/fanout.
#[test]
fn table_target_policy_controls_native_writers_and_persists_new_strategy() -> crate::Result<()> {
    const TARGET: u64 = 128 << 10;
    let dir = tempfile::tempdir()?;
    {
        let db = Database::builder(&dir)
            .worker_threads_unchecked(0)
            .table_target_size("data", TARGET)
            .open()?;
        let original = Arc::new(
            Leveled::default()
                .with_l0_threshold(2)
                .with_level_ratio_policy(vec![6.0, 8.0]),
        );
        let mut opts = options();
        opts.compaction_strategy = original.clone();
        let data = db.keyspace("data", || opts)?;
        let preserved = |strategy: &dyn lsm_tree::compaction::CompactionStrategy| {
            strategy
                .get_config()
                .into_iter()
                .filter(|(key, _)| key.as_ref() != b"leveled_target_size")
                .collect::<Vec<_>>()
        };
        assert_eq!(
            preserved(&*original),
            preserved(&*data.config.compaction_strategy)
        );
        for generation in 0..4 {
            for key in 0..512u32 {
                data.insert(key.to_be_bytes(), value(key, generation))?;
            }
            data.capture_flush_horizon()?.wait()?;
            assert!(
                data.tree.table_count() >= 4,
                "flush ignored the effective target"
            );
        }
        let before = data.tree.native_sst_io();
        for _ in 0..32 {
            data.tree
                .compact(data.config.compaction_strategy.clone(), 0)?;
        }
        let after = data.tree.native_sst_io();
        assert!(after.ordinary_merge.created_files > before.ordinary_merge.created_files);
        assert!(data
            .tree
            .current_version()
            .iter_tables()
            .all(|table| table.metadata.file_size < 2 * TARGET));
        check(&data, 0, 512, 3)?;
        let ingested = db.keyspace("ingested", || {
            let mut opts = options();
            opts.compaction_strategy = Arc::new(Leveled::default().with_table_target_size(TARGET));
            opts
        })?;
        let mut ingestion = ingested.tree.ingestion()?;
        for key in 0..512u32 {
            ingestion.write(key.to_be_bytes(), value(key, 7))?;
        }
        ingestion.finish()?;
        assert!(
            ingested.tree.table_count() >= 4,
            "ingest ignored the effective target"
        );
        check(&ingested, 0, 512, 7)?;
        db.persist(PersistMode::SyncAll)?;
    }
    let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
    let data = db.keyspace("data", KeyspaceCreateOptions::default)?;
    assert_eq!(data.config.compaction_strategy.table_target_size(), TARGET);
    assert_eq!(data.tree.tree_config().table_target_size, TARGET);
    check(&data, 0, 512, 3)?;
    check(
        &db.keyspace("ingested", KeyspaceCreateOptions::default)?,
        0,
        512,
        7,
    )?;
    Ok(())
}

// Existing 64MiB geometry is activated before replay. A clean oversized SST may
// remain until actual expiry dirties it; that first rewrite must split at 8MiB.
#[test]
fn table_target_policy_reopens_legacy_store_and_adapts_dirty_epoch() -> crate::Result<()> {
    const TARGET: u64 = 8 << 20;
    const END: u32 = 20_000;
    let dir = tempfile::tempdir()?;
    {
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let data = db.keyspace("data", options)?;
        for key in 0..END {
            data.insert(key.to_be_bytes(), value(key, 0))?;
        }
        data.capture_flush_horizon()?.wait()?;
        data.major_compact()?;
        assert_eq!(data.tree.table_count(), 1);
        assert!(
            data.tree
                .current_version()
                .iter_tables()
                .next()
                .expect("one table")
                .metadata
                .file_size
                > 2 * TARGET
        );
        let mut pending = db.batch().durability(Some(PersistMode::SyncAll));
        pending.insert(&data, 42u32.to_be_bytes(), value(42, 1));
        pending.commit()?;
        assert_eq!(data.tree.table_count(), 1);
    }
    {
        let db = Database::builder(&dir)
            .worker_threads_unchecked(0)
            .table_target_size("data", TARGET)
            .open()?;
        let data = db.keyspace("data", KeyspaceCreateOptions::default)?;
        assert_eq!(data.tree.tree_config().table_target_size, TARGET);
        assert_eq!(
            CreateOptions::from_kvs(data.id, &db.meta_keyspace)?
                .compaction_strategy
                .table_target_size(),
            64 << 20
        );
        assert_eq!(
            data.get(42u32.to_be_bytes())?.as_deref(),
            Some(value(42, 1).as_slice())
        );
        let held = db.snapshot();
        let mut pending = db.batch().durability(Some(PersistMode::SyncAll));
        for key in 0..256u32 {
            pending.remove(&data, key.to_be_bytes());
        }
        for key in END..END + 256 {
            pending.insert(&data, key.to_be_bytes(), value(key, 0));
        }
        pending.commit()?;
        data.capture_flush_horizon()?.wait()?;
        assert!(
            epoch(&data)? > 2 * TARGET,
            "fixture did not exercise an oversized legacy interval"
        );
        assert!(
            data.tree.table_count() >= 3,
            "dirty legacy SST was not split at the effective target"
        );
        assert!(data
            .tree
            .current_version()
            .iter_tables()
            .all(|table| table.metadata.file_size < 2 * TARGET));
        assert_eq!(
            held.get(&data, 42u32.to_be_bytes())?.as_deref(),
            Some(value(42, 1).as_slice())
        );
        assert_eq!(
            held.get(&data, 0u32.to_be_bytes())?.as_deref(),
            Some(value(0, 0).as_slice())
        );
        check(&data, 256, END + 256, 0)?;
        drop(held);
        let mut next = db.batch().durability(Some(PersistMode::SyncAll));
        for key in 256..512u32 {
            next.remove(&data, key.to_be_bytes());
        }
        for key in END + 256..END + 512 {
            next.insert(&data, key.to_be_bytes(), value(key, 0));
        }
        next.commit()?;
        data.capture_flush_horizon()?.wait()?;
        assert!(
            epoch(&data)? < 2 * TARGET,
            "later expiry still selected the whole legacy interval"
        );
        check(&data, 512, END + 512, 0)?;
    }
    let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
    let data = db.keyspace("data", KeyspaceCreateOptions::default)?;
    assert_eq!(
        data.config.compaction_strategy.table_target_size(),
        64 << 20
    );
    assert_eq!(data.tree.tree_config().table_target_size, 64 << 20);
    check(&data, 512, END + 512, 0)?;
    Ok(())
}

// A startup override must not silently replace a non-Leveled retention strategy.
#[test]
fn table_target_policy_rejects_unsupported_strategy_without_rewriting_options() -> crate::Result<()>
{
    let dir = tempfile::tempdir()?;
    {
        let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
        let data = db.keyspace("data", || {
            let mut options = options();
            options.compaction_strategy = Arc::new(lsm_tree::compaction::Fifo::new(u64::MAX, None));
            options
        })?;
        data.insert("accepted", "readable")?;
        db.persist(PersistMode::SyncAll)?;
    }
    assert!(Database::builder(&dir)
        .worker_threads_unchecked(0)
        .table_target_size("data", 8 << 20)
        .open()
        .is_err());
    let db = Database::builder(&dir).worker_threads_unchecked(0).open()?;
    let data = db.keyspace("data", KeyspaceCreateOptions::default)?;
    assert_eq!(
        data.config.compaction_strategy.get_name(),
        lsm_tree::compaction::FIFO_COMPACTION_NAME
    );
    assert_eq!(
        data.get("accepted")?.as_deref(),
        Some(b"readable".as_slice())
    );
    Ok(())
}

// Blob payload sizing is independent: the same policy must split its index SSTs.
#[test]
fn table_target_policy_controls_blob_index_writers() -> crate::Result<()> {
    const TARGET: u64 = 8 << 10;
    let dir = tempfile::tempdir()?;
    let db = Database::builder(&dir)
        .worker_threads_unchecked(0)
        .table_target_size("blob", TARGET)
        .open()?;
    let data = db.keyspace("blob", || {
        options().with_kv_separation(Some(
            lsm_tree::KvSeparationOptions::default().separation_threshold(1),
        ))
    })?;
    for key in 0..2_048u32 {
        data.insert(key.to_be_bytes(), value(key, 0))?;
    }
    data.capture_flush_horizon()?.wait()?;
    assert!(
        data.tree.table_count() > 1,
        "blob index flush ignored target"
    );
    assert!(data
        .tree
        .current_version()
        .iter_tables()
        .all(|table| table.metadata.file_size < 2 * TARGET));
    check(&data, 0, 2_048, 0)?;
    Ok(())
}
