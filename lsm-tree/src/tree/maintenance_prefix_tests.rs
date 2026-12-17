// Copyright (c) 2026-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

#![expect(
    clippy::indexing_slicing,
    reason = "fixed-width fixture keys and expected row counts"
)]

use crate::{
    table::multi_writer::partition_prefix, AbstractTree, AnyTree, Config, KvSeparationOptions,
    SeqNo, SequenceNumberCounter,
};

fn open(dir: &std::path::Path, prefix_len: u8, blobs: bool) -> crate::Result<AnyTree> {
    Config::new(dir, Default::default(), Default::default())
        .table_partition_prefix_len(prefix_len)
        .with_kv_separation(blobs.then(|| KvSeparationOptions::default().separation_threshold(1)))
        .open()
}

fn put(tree: &AnyTree, key: &str, value: &str, seqno: &SequenceNumberCounter) {
    let sequence = seqno.next();
    tree.insert(key, value, sequence);
    tree.tree_config().visible_seqno.fetch_max(sequence + 1);
}

fn pure_prefixes(tree: &AnyTree, prefix_len: u8) {
    for table in tree.current_version().iter_tables() {
        assert_eq!(
            partition_prefix(table.metadata.key_range.min(), prefix_len),
            partition_prefix(table.metadata.key_range.max(), prefix_len),
            "physical SST crosses a configured prefix"
        );
    }
}

fn drain(tree: &AnyTree) -> crate::Result<u64> {
    let mut epoch = tree.begin_maintenance_epoch()?;
    let mut output = 0;
    for _ in 0..32 {
        let step = epoch.step(SeqNo::MAX - 1, 128 << 20)?;
        output += step.output_bytes;
        if step.done {
            return Ok(output);
        }
    }
    panic!("prefix-partitioned maintenance did not finish");
}

// A byte-sized epoch group previously rejoined small SSTs from different
// prefixes; every expiry then copied the retained prefix again.
#[test]
fn partition_prefix_is_preserved_by_flush_merge_ingest_and_raw_partition() -> crate::Result<()> {
    for blobs in [false, true] {
        let dir = tempfile::tempdir()?;
        let tree = open(dir.path(), 1, blobs)?;
        let seqno = tree.tree_config().seqno.clone();
        put(&tree, "a/one", "old", &seqno);
        put(&tree, "a/one", "new", &seqno);
        put(&tree, "b", "boundary", &seqno);
        put(&tree, "b/two", "retained", &seqno);
        tree.flush_active_memtable(0)?;
        assert_eq!(tree.table_count(), 2);
        pure_prefixes(&tree, 1);
        tree.major_compact(u64::MAX, 0)?;
        pure_prefixes(&tree, 1);
        assert_eq!(tree.table_count(), 2);
        let table = tree
            .current_version()
            .iter_tables()
            .next()
            .cloned()
            .expect("SST");
        tree.partition_table(table.id(), Vec::new(), 1)?;
        pure_prefixes(&tree, 1);
        let mut ingestion = tree.ingestion()?;
        ingestion.write("c/three", "ingested-c")?;
        ingestion.write("d/four", "ingested-d")?;
        ingestion.finish()?;
        pure_prefixes(&tree, 1);
        drain(&tree)?;
        pure_prefixes(&tree, 1);
        for (key, value) in [
            ("a/one", "new"),
            ("b", "boundary"),
            ("b/two", "retained"),
            ("c/three", "ingested-c"),
            ("d/four", "ingested-d"),
        ] {
            assert_eq!(
                tree.get(key, SeqNo::MAX)?.as_deref(),
                Some(value.as_bytes())
            );
        }
        drop(tree);
        let reopened = open(dir.path(), 1, blobs)?;
        pure_prefixes(&reopened, 1);
        assert_eq!(
            reopened.get("a/one", SeqNo::MAX)?.as_deref(),
            Some(b"new".as_slice())
        );
        assert_eq!(
            reopened.get("d/four", SeqNo::MAX)?.as_deref(),
            Some(b"ingested-d".as_slice())
        );
    }
    Ok(())
}

// Current-key maxima are insufficient fences: a later suffix in prefix a
// would enter prefix b's occupied interval and be rewritten with its expiry.
#[test]
fn partition_prefix_start_fences_later_suffixes_without_extending_epoch() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = open(dir.path(), 1, false)?;
    let seqno = tree.tree_config().seqno.clone();
    put(&tree, "a/0", "cold-a", &seqno);
    put(&tree, "b/dead", "expired-b", &seqno);
    put(&tree, "b/live", "retained-b", &seqno);
    tree.flush_active_memtable(0)?;
    tree.major_compact(u64::MAX, 0)?;
    let original_a = tree
        .current_version()
        .iter_tables()
        .find(|table| table.metadata.key_range.min().as_ref() == b"a/0")
        .cloned()
        .expect("prefix a SST");
    tree.remove("b/dead", seqno.next());
    tree.flush_active_memtable(0)?;
    let mut epoch = tree.begin_maintenance_epoch()?;
    put(&tree, "a/9", "later-a", &seqno);
    tree.flush_active_memtable(0)?;
    let later_a = tree
        .current_version()
        .iter_tables()
        .find(|table| table.metadata.key_range.min().as_ref() == b"a/9")
        .cloned()
        .expect("later prefix a SST");
    let mut done = false;
    for index in 0..16 {
        put(&tree, &format!("a/9{index:02}"), "ongoing-a", &seqno);
        tree.flush_active_memtable(0)?;
        let step = epoch.step(SeqNo::MAX - 1, 1)?;
        if step.done {
            done = true;
            break;
        }
    }
    assert!(done, "later prefix suffixes extended the epoch");
    let current = tree.current_version();
    assert!(
        current.get_table(original_a.id()).is_some(),
        "cold prefix was rewritten"
    );
    assert!(
        current.get_table(later_a.id()).is_some(),
        "later suffix entered another prefix"
    );
    assert!(tree.get("b/dead", SeqNo::MAX)?.is_none());
    assert_eq!(
        tree.get("a/9", SeqNo::MAX)?.as_deref(),
        Some(b"later-a".as_slice())
    );
    pure_prefixes(&tree, 1);
    Ok(())
}

// Explicit native activation can encounter old mixed-prefix SSTs. Raw
// partitioning must keep their internal versions before ordinary MVCC GC.
#[test]
fn partition_prefix_repacks_legacy_mixed_sst_and_keeps_snapshot_values() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = open(dir.path(), 0, false)?;
    let seqno = tree.tree_config().seqno.clone();
    put(&tree, "a/one", "old-a", &seqno);
    put(&tree, "b/two", "old-b", &seqno);
    tree.flush_active_memtable(0)?;
    assert_eq!(tree.table_count(), 1);
    drop(tree);
    let tree = open(dir.path(), 1, false)?;
    let seqno = tree.tree_config().seqno.clone();
    seqno.fetch_max(100);
    let held = 100;
    put(&tree, "a/one", "new-a", &seqno);
    tree.flush_active_memtable(0)?;
    let mut epoch = tree.begin_maintenance_epoch()?;
    let first = epoch.step(held, 1)?;
    assert!(first.committed && first.partitioned_tables == 1);
    pure_prefixes(&tree, 1);
    assert_eq!(
        tree.get("a/one", held)?.as_deref(),
        Some(b"old-a".as_slice())
    );
    assert_eq!(
        tree.get("a/one", SeqNo::MAX)?.as_deref(),
        Some(b"new-a".as_slice())
    );
    let mut done = first.done;
    for _ in 0..32 {
        if done {
            break;
        }
        done = epoch.step(held, 1)?.done;
    }
    assert!(done);
    assert_eq!(
        tree.get("a/one", held)?.as_deref(),
        Some(b"old-a".as_slice())
    );
    drop(epoch);
    drop(tree);
    let reopened = open(dir.path(), 1, false)?;
    pure_prefixes(&reopened, 1);
    assert_eq!(
        reopened.get("a/one", SeqNo::MAX)?.as_deref(),
        Some(b"new-a".as_slice())
    );
    assert_eq!(
        reopened.get("b/two", SeqNo::MAX)?.as_deref(),
        Some(b"old-b".as_slice())
    );
    Ok(())
}

// Prefix fences must not freeze all original tiny SST boundaries: fragments
// within the same prefix still coalesce, and clean upper singletons only move.
#[test]
fn partition_prefix_coalesces_same_prefix_and_moves_clean_new_prefix() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = Config::new(&dir, Default::default(), Default::default())
        .table_partition_prefix_len(1)
        .data_block_compression_policy(crate::config::CompressionPolicy::disabled())
        .open()?;
    let seqno = tree.tree_config().seqno.clone();
    put(&tree, "a/one", "one", &seqno);
    tree.flush_active_memtable(0)?;
    put(&tree, "a/two", "two", &seqno);
    tree.flush_active_memtable(0)?;
    assert!(drain(&tree)? > 0);
    assert_eq!(tree.table_count(), 1);
    put(&tree, "b/new", "new-hour", &seqno);
    tree.flush_active_memtable(0)?;
    let before = tree.native_sst_io();
    assert_eq!(drain(&tree)?, 0);
    assert_eq!(before, tree.native_sst_io());
    assert_eq!(tree.level_table_count(6), Some(2));
    assert_eq!(
        tree.get("b/new", SeqNo::MAX)?.as_deref(),
        Some(b"new-hour".as_slice())
    );
    Ok(())
}

// Matched native A/B reproduces the retained-prefix copy with policy disabled;
// prefix isolation must remove that copy, not merely rename its I/O counters.
#[test]
fn partition_prefix_avoids_retained_family_copy_on_expiry() -> crate::Result<()> {
    let mut outputs = Vec::new();
    for prefix_len in [0, 1] {
        let dir = tempfile::tempdir()?;
        let tree = open(dir.path(), prefix_len, false)?;
        let seqno = tree.tree_config().seqno.clone();
        let retained = "retained-value".repeat(1024);
        put(&tree, "a/live", &retained, &seqno);
        put(&tree, "b/expired", "expired", &seqno);
        tree.flush_active_memtable(0)?;
        tree.major_compact(u64::MAX, 0)?;
        let original_a = tree
            .current_version()
            .iter_tables()
            .find(|table| table.metadata.key_range.min().as_ref() == b"a/live")
            .map(crate::Table::id)
            .expect("retained SST");
        tree.remove("b/expired", seqno.next());
        tree.flush_active_memtable(0)?;
        let old_tables = tree
            .current_version()
            .iter_tables()
            .map(crate::Table::id)
            .collect::<std::collections::BTreeSet<_>>();
        let before = tree.native_sst_io().maintenance;
        let output = drain(&tree)?;
        let after = tree.native_sst_io().maintenance;
        let created = after.created_bytes - before.created_bytes;
        let installed = after.installed_bytes - before.installed_bytes;
        let current = tree.current_version();
        let installed_outputs = current
            .iter_tables()
            .filter(|table| !old_tables.contains(&table.id()))
            .collect::<Vec<_>>();
        assert_eq!(
            output,
            installed_outputs
                .iter()
                .map(|table| table.physical_file_size())
                .sum::<u64>()
        );
        let physical = installed_outputs.iter().try_fold(0, |sum, table| {
            Ok::<_, std::io::Error>(sum + std::fs::metadata(&*table.path)?.len())
        })?;
        assert_eq!(installed, physical);
        assert_eq!(created, installed);
        if prefix_len > 0 {
            assert_eq!(created, 0, "isolated expiry created retained-family output");
        }
        if prefix_len > 0 {
            assert!(tree.current_version().get_table(original_a).is_some());
        }
        assert!(tree.get("b/expired", SeqNo::MAX)?.is_none());
        assert_eq!(
            tree.get("a/live", SeqNo::MAX)?.as_deref(),
            Some(retained.as_bytes())
        );
        drop(tree);
        let reopened = open(dir.path(), prefix_len, false)?;
        assert!(reopened.get("b/expired", SeqNo::MAX)?.is_none());
        assert_eq!(
            reopened.get("a/live", SeqNo::MAX)?.as_deref(),
            Some(retained.as_bytes())
        );
        outputs.push((output, created));
    }
    assert!(
        outputs[0].0 > 0 && outputs[0].1 > 0,
        "disabled-policy control failed to reproduce retained copying"
    );
    assert_eq!(
        outputs[1],
        (0, 0),
        "isolated expiry copied a retained prefix"
    );
    Ok(())
}

// A clean L0 singleton is not physically canonical when its configured bottom
// codec differs. Moving it used to leave the retained index uncompressed.
#[cfg(feature = "lz4")]
#[test]
fn partition_prefix_clean_singleton_applies_bottom_compression_before_certifying(
) -> crate::Result<()> {
    #![expect(
        clippy::indexing_slicing,
        reason = "fixed-width fixture keys and expected row counts"
    )]

    use crate::{config::CompressionPolicy, CompressionType};
    for (data_codec, index_codec) in [
        (CompressionType::Lz4, CompressionType::None),
        (CompressionType::None, CompressionType::Lz4),
    ] {
        let dir = tempfile::tempdir()?;
        let seqno = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let tree = Config::new(&dir, seqno.clone(), visible)
            .table_partition_prefix_len(1)
            .data_block_compression_policy(CompressionPolicy::new([
                CompressionType::None,
                data_codec,
            ]))
            .index_block_compression_policy(CompressionPolicy::new([
                CompressionType::None,
                index_codec,
            ]))
            .open()?;
        let value = "compressible-value".repeat(16);
        for index in 0..2048 {
            put(&tree, &format!("a/{index:04}"), &value, &seqno);
        }
        tree.flush_active_memtable(0)?;
        let held = seqno.get();
        let total_bytes = || {
            tree.current_version()
                .iter_tables()
                .try_fold(0, |sum, table| {
                    Ok::<_, std::io::Error>(sum + std::fs::metadata(&*table.path)?.len())
                })
        };
        let uncompressed = total_bytes()?;
        let mut epoch = tree.begin_maintenance_epoch()?;
        let mut output = 0;
        let mut done = false;
        for _ in 0..32 {
            let step = epoch.step(held, 128 << 20)?;
            output += step.output_bytes;
            if step.done {
                done = true;
                break;
            }
        }
        assert!(done);
        drop(epoch);
        let maintained = total_bytes()?;
        tree.major_compact(64 << 20, held)?;
        let reference = total_bytes()?;
        assert_eq!(
            maintained, reference,
            "maintenance skipped the configured bottom codec"
        );
        assert!(
            maintained < uncompressed,
            "fixture did not distinguish codec policies"
        );
        assert!(
            output > 0,
            "codec conversion must have its own physical output receipt"
        );
        for index in 0..2048 {
            let key = format!("a/{index:04}");
            assert_eq!(tree.get(&key, held)?.as_deref(), Some(value.as_bytes()));
            assert_eq!(
                tree.get(&key, SeqNo::MAX)?.as_deref(),
                Some(value.as_bytes())
            );
        }
        put(&tree, "a/0000", "new", &seqno);
        tree.flush_active_memtable(0)?;
        tree.major_compact(64 << 20, held)?;
        assert_eq!(tree.get("a/0000", held)?.as_deref(), Some(value.as_bytes()));
        assert_eq!(
            tree.get("a/0000", SeqNo::MAX)?.as_deref(),
            Some(b"new".as_slice())
        );
        drop(tree);
        let reopened = Config::new(&dir, seqno.clone(), Default::default())
            .table_partition_prefix_len(1)
            .data_block_compression_policy(CompressionPolicy::new([
                CompressionType::None,
                data_codec,
            ]))
            .index_block_compression_policy(CompressionPolicy::new([
                CompressionType::None,
                index_codec,
            ]))
            .open()?;
        assert_eq!(
            reopened.get("a/0000", SeqNo::MAX)?.as_deref(),
            Some(b"new".as_slice())
        );
        assert_eq!(
            reopened.get("a/0001", SeqNo::MAX)?.as_deref(),
            Some(value.as_bytes())
        );
    }
    Ok(())
}

// Actual WAL key families mix immutable publication manifests with scalar
// watermarks and scope churn. Prefix3 must isolate published SSTs in that shape.
#[test]
fn partition_prefix_wal_watermarks_do_not_rewrite_retained_catalog() -> crate::Result<()> {
    use crate::Guard;
    use rand::{rngs::StdRng, RngCore, SeedableRng};
    use std::collections::BTreeMap;
    type Model = BTreeMap<Vec<u8>, Vec<u8>>;
    fn write(
        tree: &AnyTree,
        seqno: &SequenceNumberCounter,
        model: &mut Model,
        key: Vec<u8>,
        value: Vec<u8>,
    ) {
        let sequence = seqno.next();
        tree.insert(&key, &value, sequence);
        tree.tree_config().visible_seqno.fetch_max(sequence + 1);
        model.insert(key, value);
    }
    fn verify(tree: &AnyTree, model: &Model) -> crate::Result<()> {
        let actual = tree
            .iter(SeqNo::MAX, None)
            .map(|row| {
                row.into_inner()
                    .map(|(key, value)| (key.to_vec(), value.to_vec()))
            })
            .collect::<crate::Result<Model>>()?;
        assert_eq!(&actual, model);
        Ok(())
    }
    let mut measurements = Vec::new();
    for prefix_len in [0, 3] {
        let dir = tempfile::tempdir()?;
        let tree = open(dir.path(), prefix_len, false)?;
        let seqno = tree.tree_config().seqno.clone();
        let mut model = Model::new();
        let mut random = StdRng::seed_from_u64(0x57a1_c01d);
        for sequence in 0..2048_u64 {
            let mut key = vec![b'p'];
            key.extend(sequence.to_be_bytes());
            let mut manifest = vec![0; 1024];
            random.fill_bytes(&mut manifest);
            write(&tree, &seqno, &mut model, key, manifest);
        }
        for prefix in [b"C/F/".as_slice(), b"C/R/".as_slice()] {
            for sequence in 0..64_u64 {
                let mut key = prefix.to_vec();
                key.push(1);
                key.extend(sequence.to_be_bytes());
                write(&tree, &seqno, &mut model, key, vec![0x42; 64]);
            }
        }
        for key in [
            b"published".as_slice(),
            b"clock",
            b"floor",
            b"maintenance/0",
        ] {
            write(
                &tree,
                &seqno,
                &mut model,
                key.to_vec(),
                0_u64.to_be_bytes().to_vec(),
            );
        }
        tree.flush_active_memtable(0)?;
        tree.major_compact(64 << 20, 0)?;
        let cold_ids = tree
            .current_version()
            .iter_tables()
            .filter(|table| {
                table.metadata.key_range.min().starts_with(&[b'p', 0, 0])
                    && table.metadata.key_range.min().len() == 9
            })
            .map(crate::Table::id)
            .collect::<Vec<_>>();
        let before = tree.native_sst_io().maintenance;
        for wave in 1..=4_u64 {
            for key in [
                b"published".as_slice(),
                b"clock",
                b"floor",
                b"maintenance/0",
            ] {
                write(
                    &tree,
                    &seqno,
                    &mut model,
                    key.to_vec(),
                    wave.to_be_bytes().to_vec(),
                );
            }
            for prefix in [b"C/F/".as_slice(), b"C/R/".as_slice()] {
                let mut old_key = prefix.to_vec();
                old_key.push(1);
                old_key.extend((wave - 1).to_be_bytes());
                tree.remove(&old_key, seqno.next());
                model.remove(&old_key);
                let mut new_key = prefix.to_vec();
                new_key.push(1);
                new_key.extend((64 + wave).to_be_bytes());
                write(&tree, &seqno, &mut model, new_key, vec![0x42; 64]);
            }
            tree.flush_active_memtable(0)?;
            drain(&tree)?;
            verify(&tree, &model)?;
            if prefix_len > 0 {
                assert!(
                    !cold_ids.is_empty(),
                    "partitioned fixture lacks cold catalog SST"
                );
                for id in &cold_ids {
                    assert!(
                        tree.current_version().get_table(*id).is_some(),
                        "watermark or scope churn rewrote an immutable publication SST"
                    );
                }
            }
        }
        let after = tree.native_sst_io().maintenance;
        let created = after.created_bytes - before.created_bytes;
        let installed = after.installed_bytes - before.installed_bytes;
        assert_eq!(created, installed);
        drop(tree);
        let reopened = open(dir.path(), prefix_len, false)?;
        verify(&reopened, &model)?;
        measurements.push(created);
    }
    assert!(
        measurements[0] > 4 << 20,
        "unpartitioned control did not reproduce retained WAL copying"
    );
    assert!(
        measurements[1] * 8 < measurements[0],
        "WAL families did not isolate retained catalog write cost"
    );
    eprintln!("WAL_PREFIX_WITNESS baseline_created_bytes={} partitioned_created_bytes={} exact_reopen=true", measurements[0], measurements[1]);
    Ok(())
}
