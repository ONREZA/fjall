// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::Tree;
use crate::{
    blob_tree::handle::BlobIndirection,
    coding::Decode,
    config::FilterPolicyEntry,
    file::TABLES_FOLDER,
    table::{filter::BloomConstructionPolicy, multi_writer::MultiWriter, partition::PartitionCut},
    SeqNo, Table, TableId, UserKey,
};

/// Outcome of a single physical SST partition.
#[derive(Debug)]
pub enum PartitionOutcome {
    /// The source SST was not present in the current manifest.
    Declined,
    /// The replacement manifest version was installed.
    Committed(PartitionReceipt),
}

/// A payload-free receipt for a committed physical SST partition.
#[derive(Debug)]
pub struct PartitionReceipt {
    /// Full physical size of the source SST.
    pub input_bytes: u64,
    /// Sum of full physical replacement SST sizes.
    pub output_bytes: u64,
    /// Number of replacement SSTs.
    pub output_tables: usize,
    /// Sequence number assigned to the installed manifest version.
    pub installed_seqno: SeqNo,
    /// ID of the installed manifest version.
    pub installed_version: u64,
}

impl Tree {
    /// Rewrites one current SST into disjoint SSTs at inclusive user-key cuts.
    /// Every internal entry is copied as-is; this operation performs no MVCC
    /// collection or compaction filtering. Other compactions wait while this
    /// source SST is read, while memtable flushes may continue.
    pub fn partition_table(
        &self,
        source_id: TableId,
        split_after_keys: Vec<UserKey>,
        target_size: u64,
    ) -> crate::Result<PartitionOutcome> {
        self.partition_table_with_cuts(
            source_id,
            split_after_keys
                .into_iter()
                .map(PartitionCut::after)
                .collect(),
            target_size,
        )
    }

    pub(crate) fn partition_table_with_cuts(
        &self,
        source_id: TableId,
        mut cuts: Vec<PartitionCut>,
        target_size: u64,
    ) -> crate::Result<PartitionOutcome> {
        #[expect(clippy::expect_used, reason = "native compaction lock is not poisoned")]
        let _compaction_admission = self
            .major_compaction_lock
            .write()
            .expect("lock is poisoned");

        #[expect(clippy::expect_used, reason = "native version lock is not poisoned")]
        let version = self
            .version_history
            .read()
            .expect("lock is poisoned")
            .latest_version()
            .version;
        let source_and_level = version
            .iter_levels()
            .enumerate()
            .find_map(|(level, tables)| {
                tables
                    .iter()
                    .flat_map(|run| run.iter())
                    .find(|table| table.id() == source_id)
                    .cloned()
                    .map(|source| (source, level))
            });
        let Some((source, level)) = source_and_level else {
            return Ok(PartitionOutcome::Declined);
        };

        let input_bytes = source.physical_file_size();
        let folder = self.config.path.join(TABLES_FOLDER);
        cuts.extend(self.active_maintenance_cuts());
        let mut writer = self
            .partition_writer(folder.clone(), level, target_size)?
            .split_at_cuts(cuts);

        for item in source.scan()? {
            let item = item?;
            let blob = if item.key.value_type.is_indirection() {
                let mut bytes = &item.value[..];
                Some(BlobIndirection::decode_from(&mut bytes)?)
            } else {
                None
            };
            writer.write(item)?;
            if let Some(blob) = blob {
                writer.register_blob(blob);
            }
        }

        let results = writer.finish_with_sizes()?;
        let pin_filter = self.config.filter_block_pinning_policy.get(level);
        let pin_index = self.config.index_block_pinning_policy.get(level);
        let tables = results
            .into_iter()
            .map(|(table_id, checksum, completed_bytes)| {
                Table::recover(
                    folder.join(table_id.to_string()),
                    checksum,
                    0,
                    self.id,
                    self.config.cache.clone(),
                    self.config.descriptor_table.clone(),
                    pin_filter,
                    pin_index,
                    #[cfg(feature = "metrics")]
                    self.metrics.clone(),
                )
                .map(|table| table.with_completed_file_bytes(completed_bytes))
            })
            .collect::<crate::Result<Vec<_>>>()?;
        let output_bytes = tables.iter().map(Table::physical_file_size).sum();

        // Flush may have installed newer L0 runs. Clear may have removed the
        // source; in that case no replacement is published.
        #[expect(
            clippy::expect_used,
            reason = "native compaction state is not poisoned"
        )]
        let _compaction_state = self.compaction_state.lock().expect("lock is poisoned");
        #[expect(clippy::expect_used, reason = "native version lock is not poisoned")]
        let mut versions = self.version_history.write().expect("lock is poisoned");
        let partitioned = versions
            .latest_version()
            .version
            .with_partitioned_table(source_id, &tables);
        let partitioned = match partitioned {
            Ok(Some(version)) => version,
            Ok(None) => {
                for table in &tables {
                    table.mark_as_deleted(&self.reclaimer);
                }
                return Ok(PartitionOutcome::Declined);
            }
            Err(error) => {
                for table in &tables {
                    table.mark_as_deleted(&self.reclaimer);
                }
                return Err(error);
            }
        };
        versions.upgrade_version(
            &self.config.path,
            |current| {
                let mut copy = current.clone();
                copy.version = partitioned;
                Ok(copy)
            },
            &self.config.seqno,
            &self.config.visible_seqno,
        )?;

        self.sst_io
            .installed(super::io_stats::SstIoKind::Maintenance, &tables);
        source.mark_as_deleted(&self.reclaimer);
        let installed = versions.latest_version();
        Ok(PartitionOutcome::Committed(PartitionReceipt {
            input_bytes,
            output_bytes,
            output_tables: tables.len(),
            installed_seqno: installed.seqno,
            installed_version: installed.version.id(),
        }))
    }

    fn partition_writer(
        &self,
        folder: std::path::PathBuf,
        level: usize,
        target_size: u64,
    ) -> crate::Result<MultiWriter> {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "native level count is bounded"
        )]
        let mut writer = MultiWriter::new(
            folder,
            self.table_id_counter.clone(),
            target_size,
            level as u8,
        )?
        .table_partition_prefix_len(self.config.table_partition_prefix_len)
        .use_sst_io(self.sst_io.clone(), super::io_stats::SstIoKind::Maintenance)
        .use_data_block_restart_interval(self.config.data_block_restart_interval_policy.get(level))
        .use_index_block_restart_interval(
            self.config.index_block_restart_interval_policy.get(level),
        )
        .use_data_block_compression(self.config.data_block_compression_policy.get(level))
        .use_index_block_compression(self.config.index_block_compression_policy.get(level))
        .use_data_block_size(self.config.data_block_size_policy.get(level))
        .use_data_block_hash_ratio(self.config.data_block_hash_ratio_policy.get(level))
        .use_bloom_policy(match self.config.filter_policy.get(level) {
            FilterPolicyEntry::Bloom(policy) => policy,
            FilterPolicyEntry::None => BloomConstructionPolicy::BitsPerKey(0.0),
        });

        if self.config.index_block_partitioning_policy.get(level) {
            writer = writer.use_partitioned_index();
        }
        if self.config.filter_block_partitioning_policy.get(level) {
            writer = writer.use_partitioned_filter();
        }
        Ok(writer)
    }
}

#[cfg(test)]
#[expect(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "invalid fixture rows must fail the test"
)]
mod tests {
    use super::*;
    use crate::{
        AbstractTree, Config, Error, KvSeparationOptions, SequenceNumberCounter, ValueType,
    };

    type Entry = (Vec<u8>, SeqNo, ValueType, Vec<u8>);

    fn entries(table: &Table) -> crate::Result<Vec<Entry>> {
        table
            .scan()?
            .map(|item| {
                let item = item?;
                Ok((
                    item.key.user_key.to_vec(),
                    item.key.seqno,
                    item.key.value_type,
                    item.value.to_vec(),
                ))
            })
            .collect()
    }

    #[test]
    fn partition_preserves_newer_l0_tombstone_and_held_snapshot() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let seqno = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let tree = Config::new(&dir, seqno.clone(), visible.clone()).open()?;

        for (key, value) in [("b", "old"), ("z", "tail")] {
            let seq = seqno.next();
            tree.insert(key, value, seq);
            visible.fetch_max(seq + 1);
        }
        tree.flush_active_memtable(0)?;
        let held_snapshot = visible.get();
        let old_id = tree
            .current_version()
            .l0()
            .first_run()
            .and_then(|run| run.first())
            .map(Table::id)
            .ok_or(Error::Unrecoverable)?;

        let delete_seq = seqno.next();
        tree.remove("b", delete_seq);
        visible.fetch_max(delete_seq + 1);
        let update_seq = seqno.next();
        tree.insert("z", "new", update_seq);
        visible.fetch_max(update_seq + 1);
        tree.flush_active_memtable(0)?;

        let outcome = tree.partition_table(old_id, vec![UserKey::from("b")], u64::MAX)?;
        let PartitionOutcome::Committed(receipt) = outcome else {
            return Err(Error::Unrecoverable);
        };
        assert_eq!(receipt.output_tables, 2);
        assert!(receipt.installed_seqno >= visible.get().saturating_sub(1));
        assert!(tree.get("b", visible.get())?.is_none());
        assert_eq!(tree.get("b", held_snapshot)?.as_deref(), Some(&b"old"[..]));
        assert_eq!(tree.get("z", visible.get())?.as_deref(), Some(&b"new"[..]));
        assert_eq!(tree.get("z", held_snapshot)?.as_deref(), Some(&b"tail"[..]));

        drop(tree);
        let reopened = Config::new(
            &dir,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .open()?;
        assert!(reopened.get("b", SeqNo::MAX)?.is_none());
        assert_eq!(reopened.get("z", SeqNo::MAX)?.as_deref(), Some(&b"new"[..]));
        Ok(())
    }

    #[test]
    fn sparse_cuts_preserve_every_internal_value_and_key_group() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let seqno = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let tree = Config::new(&dir, seqno.clone(), visible.clone()).open()?;

        let first = seqno.next();
        tree.insert("a", "value", first);
        visible.fetch_max(first + 1);
        let delete = seqno.next();
        tree.remove_weak("a", delete);
        visible.fetch_max(delete + 1);
        for (key, value) in [("m", "middle"), ("z", "last")] {
            let seq = seqno.next();
            tree.insert(key, value, seq);
            visible.fetch_max(seq + 1);
        }
        tree.flush_active_memtable(0)?;
        let source = tree
            .current_version()
            .iter_tables()
            .next()
            .cloned()
            .ok_or(Error::Unrecoverable)?;
        let expected = entries(&source)?;

        let outcome = tree.partition_table(
            source.id(),
            vec![UserKey::from("m"), UserKey::from("a")],
            u64::MAX,
        )?;
        let PartitionOutcome::Committed(receipt) = outcome else {
            return Err(Error::Unrecoverable);
        };
        assert_eq!(receipt.output_tables, 3);
        let version = tree.current_version();
        let actual = version
            .iter_tables()
            .map(entries)
            .collect::<crate::Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let ranges = version
            .iter_tables()
            .map(|table| {
                (
                    table.metadata.key_range.min().to_vec(),
                    table.metadata.key_range.max().to_vec(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            ranges,
            vec![
                (b"a".to_vec(), b"a".to_vec()),
                (b"m".to_vec(), b"m".to_vec()),
                (b"z".to_vec(), b"z".to_vec()),
            ]
        );
        Ok(())
    }

    #[test]
    fn partition_preserves_blob_links_and_values_after_reopen() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = || {
            Config::new(
                &dir,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(1)))
        };
        let tree = config().open()?;
        let values = [("a", "first blob value"), ("z", "second blob value")];
        for (key, value) in values {
            tree.insert(key, value, 0);
        }
        tree.flush_active_memtable(1)?;
        let source = tree
            .current_version()
            .iter_tables()
            .next()
            .cloned()
            .ok_or(Error::Unrecoverable)?;
        let old_links = source
            .list_blob_file_references()?
            .ok_or(Error::Unrecoverable)?;
        assert_eq!(old_links.len(), 1);
        assert_eq!(old_links[0].len, 2);

        let outcome = tree.partition_table(source.id(), vec![UserKey::from("a")], u64::MAX)?;
        let PartitionOutcome::Committed(receipt) = outcome else {
            return Err(Error::Unrecoverable);
        };
        assert_eq!(receipt.output_tables, 2);
        assert_eq!(tree.blob_file_count(), 1);
        let links = tree
            .current_version()
            .iter_tables()
            .map(|table| {
                table
                    .list_blob_file_references()?
                    .ok_or(Error::Unrecoverable)
            })
            .collect::<crate::Result<Vec<_>>>()?;
        assert_eq!(links.len(), 2);
        assert!(links
            .iter()
            .all(|group| group.len() == 1 && group[0].len == 1));
        assert_eq!(links[0][0].blob_file_id, old_links[0].blob_file_id);
        assert_eq!(links[1][0].blob_file_id, old_links[0].blob_file_id);
        assert_eq!(
            links.iter().map(|group| group[0].bytes).sum::<u64>(),
            old_links[0].bytes
        );
        assert_eq!(
            links
                .iter()
                .map(|group| group[0].on_disk_bytes)
                .sum::<u64>(),
            old_links[0].on_disk_bytes
        );
        for (key, value) in values {
            assert_eq!(tree.get(key, 1)?.as_deref(), Some(value.as_bytes()));
        }

        drop(tree);
        let reopened = config().open()?;
        assert_eq!(reopened.blob_file_count(), 1);
        for (key, value) in values {
            assert_eq!(
                reopened.get(key, SeqNo::MAX)?.as_deref(),
                Some(value.as_bytes())
            );
        }
        Ok(())
    }
}
