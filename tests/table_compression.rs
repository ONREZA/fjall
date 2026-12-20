// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![cfg(feature = "lz4")]

use fjall::{
    config::CompressionPolicy, CompressionType, Database, KeyspaceCreateOptions, PersistMode,
    Readable,
};

// Detect an override applied only to new trees, leaked into another keyspace,
// or persisted over the original configuration. Read both generations of SSTs.
#[test]
fn compression_policy_is_per_keyspace_and_applied_on_reopen() -> fjall::Result<()> {
    let dir = tempfile::tempdir()?;
    let plain = || {
        KeyspaceCreateOptions::default()
            .data_block_compression_policy(CompressionPolicy::disabled())
    };
    let compressed = CompressionPolicy::all(CompressionType::Lz4);
    let value = vec![42; 32 << 10];
    {
        let db = Database::builder(&dir).open()?;
        let data = db.keyspace("data", plain)?;
        data.insert(b"legacy", b"before")?;
        data.capture_flush_horizon()?.wait()?;
        let control = db.keyspace("data-extra", plain)?;
        let mut batch = db.batch().durability(Some(PersistMode::SyncAll));
        for key in 0..32_u8 {
            batch.insert(&data, [key], value.as_slice());
            batch.insert(&control, [key], value.as_slice());
        }
        batch.commit()?;
    }
    {
        let db = Database::builder(&dir)
            .table_data_compression("data", compressed.clone())
            .table_data_compression("new", compressed.clone())
            .open()?;
        let data = db.keyspace("data", plain)?;
        let control = db.keyspace("data-extra", plain)?;
        db.keyspace("new", plain)?;
        data.capture_flush_horizon()?.wait()?;
        control.capture_flush_horizon()?.wait()?;
        let small = data.native_sst_io().flush.installed_bytes;
        let large = control.native_sst_io().flush.installed_bytes;
        assert!(small > 0 && small * 4 < large);
        let held = db.snapshot();
        data.remove([0])?;
        data.capture_flush_horizon()?.wait()?;
        assert_eq!(held.get(&data, [0])?.as_deref(), Some(value.as_slice()));
    }
    let db = Database::builder(&dir).open()?;
    let data = db.keyspace("data", plain)?;
    assert_eq!(
        data.config.data_block_compression_policy,
        CompressionPolicy::disabled()
    );
    assert_eq!(
        db.keyspace("new", plain)?
            .config
            .data_block_compression_policy,
        compressed
    );
    assert_eq!(data.get(b"legacy")?.as_deref(), Some(&b"before"[..]));
    assert!(data.get([0])?.is_none());
    for key in 1..32_u8 {
        assert_eq!(data.get([key])?.as_deref(), Some(value.as_slice()));
    }
    Ok(())
}
