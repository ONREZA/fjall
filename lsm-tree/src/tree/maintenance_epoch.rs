// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use super::Tree;
use crate::{
    compaction::{state::CompactionState, worker, Choice, CompactionStrategy, Input},
    config::Config,
    table::{multi_writer::partition_prefix, partition::PartitionCut},
    version::Version,
    AbstractTree, AnyTree, Error, HashSet, SeqNo, Table, TableId, UserKey,
};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub(crate) struct ActiveCutPolicy {
    generation: u64,
    cuts: Arc<Vec<PartitionCut>>,
}

#[derive(Default)]
pub(crate) struct CutPolicyState {
    next_generation: u64,
    active: Option<ActiveCutPolicy>,
}

impl CutPolicyState {
    fn begin(&mut self, cuts: Arc<Vec<PartitionCut>>) -> crate::Result<u64> {
        if self.active.is_some() {
            return Err(Error::MaintenanceEpochActive);
        }
        let generation = self
            .next_generation
            .checked_add(1)
            .ok_or(Error::MaintenanceEpochInvalidated)?;
        self.next_generation = generation;
        self.active = Some(ActiveCutPolicy { generation, cuts });
        Ok(generation)
    }

    fn matches(&self, generation: u64) -> bool {
        self.active
            .as_ref()
            .is_some_and(|policy| policy.generation == generation)
    }

    pub(crate) fn invalidate(&mut self) {
        self.active = None;
    }
}

/// Progress of one bounded physical operation in a captured maintenance epoch.
#[derive(Clone, Copy, Debug)]
pub struct MaintenanceStep {
    /// Every interval occupied at capture has been discharged.
    pub done: bool,
    /// This operation installed a replacement manifest.
    pub committed: bool,
    /// Bytes in selected physical input SSTs.
    pub input_bytes: u64,
    /// Full bytes in installed SSTs, including index/filter/meta/trailer overhead.
    /// Zero is valid for a committed GC or manifest-only move.
    pub output_bytes: u64,
    /// Input exceeded the preferred size; the preference never caps work.
    pub oversize: bool,
    /// Captured intervals not yet discharged.
    pub remaining_intervals: usize,
    /// Original crossing SSTs explicitly partitioned by this epoch.
    pub partitioned_tables: usize,
}

/// One tree's finite, ephemeral physical maintenance obligation.
pub struct MaintenanceEpoch {
    tree: AnyTree,
    generation: u64,
    cuts: Arc<Vec<PartitionCut>>,
    original_crossings: HashSet<TableId>,
    table_target_bytes: u64,
    occupied_intervals: Vec<usize>,
    next_interval: usize,
    partitioned_tables: usize,
}

impl std::fmt::Debug for MaintenanceEpoch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MaintenanceEpoch")
            .field("cut_count", &self.cuts.len())
            .field("remaining_intervals", &self.remaining_intervals())
            .field("partitioned_tables", &self.partitioned_tables)
            .finish()
    }
}

fn interval_for(cuts: &[PartitionCut], key: &UserKey) -> usize {
    cuts.partition_point(|cut| cut.crossed_by(key))
}

pub(crate) fn table_crosses_cuts(cuts: &[PartitionCut], table: &Table) -> bool {
    let range = &table.metadata.key_range;
    interval_for(cuts, range.min()) != interval_for(cuts, range.max())
}

fn table_crosses_prefix(prefix_len: u8, table: &Table) -> bool {
    partition_prefix(table.metadata.key_range.min(), prefix_len)
        != partition_prefix(table.metadata.key_range.max(), prefix_len)
}

pub(crate) fn validate_table_cuts(cuts: &[PartitionCut], tables: &[Table]) -> crate::Result<()> {
    if tables.iter().any(|table| table_crosses_cuts(cuts, table)) {
        return Err(Error::MaintenanceCutConflict);
    }
    Ok(())
}

impl Tree {
    pub(crate) fn active_maintenance_cuts(&self) -> Vec<PartitionCut> {
        self.maintenance_cuts
            .lock()
            .expect("lock is poisoned")
            .active
            .as_ref()
            .map_or_else(Vec::new, |policy| policy.cuts.as_ref().clone())
    }

    fn check_maintenance_generation(&self, generation: u64) -> crate::Result<()> {
        if self
            .maintenance_cuts
            .lock()
            .expect("lock is poisoned")
            .matches(generation)
        {
            Ok(())
        } else {
            Err(Error::MaintenanceEpochInvalidated)
        }
    }
}

impl AnyTree {
    /// Fences native flush/compaction and freezes cuts for new SST writers.
    /// The caller must first install its finite pre-target flush horizon;
    /// native begin must not bypass the owner's journal/write-buffer accounting.
    pub fn begin_maintenance_epoch(&self) -> crate::Result<MaintenanceEpoch> {
        self.begin_maintenance_epoch_with_table_target(self.tree_config().table_target_size)
    }

    fn begin_maintenance_epoch_with_table_target(
        &self,
        table_target_bytes: u64,
    ) -> crate::Result<MaintenanceEpoch> {
        let index = match self {
            Self::Standard(tree) => tree,
            Self::Blob(tree) => &tree.index,
        };
        if index
            .maintenance_cuts
            .lock()
            .expect("lock is poisoned")
            .active
            .is_some()
        {
            return Err(Error::MaintenanceEpochActive);
        }

        // The flush lock stops in-flight flush and bulk installation. It stays
        // held while we wait for prior native compactions and install cuts.
        let _flush_lock = self.get_flush_lock();
        let _major = index
            .major_compaction_lock
            .write()
            .expect("lock is poisoned");
        let versions = index.version_history.read().expect("lock is poisoned");
        let version = versions.latest_version().version;
        let last_level = usize::from(index.config.level_count - 1);
        let mut anchors = version
            .level(last_level)
            .into_iter()
            .flat_map(|level| level.iter())
            .flat_map(|run| run.iter())
            .map(|table| (table.metadata.key_range.max().clone(), table.file_size()))
            .collect::<Vec<_>>();
        if anchors.is_empty() {
            anchors.extend(
                version
                    .iter_tables()
                    .map(|table| (table.metadata.key_range.max().clone(), table.file_size())),
            );
        }
        anchors.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        // Capture finite byte-sized groups rather than inheriting every small
        // SST boundary. Ordinary writers keep these coarser cuts while the
        // epoch is active, and a group merge can remove the old fragmentation.
        // An oversized source remains one group; input charge is not a hard cap.
        let mut cuts = Vec::new();
        let mut group_bytes = 0u64;
        let mut previous_key: Option<UserKey> = None;
        for (key, bytes) in anchors {
            let changes_prefix = previous_key.as_ref().is_some_and(|previous| {
                partition_prefix(previous, index.config.table_partition_prefix_len)
                    != partition_prefix(&key, index.config.table_partition_prefix_len)
            });
            if group_bytes > 0
                && (changes_prefix || group_bytes.saturating_add(bytes) > table_target_bytes)
            {
                if let Some(previous) = previous_key.take() {
                    cuts.push(PartitionCut::after(previous));
                }
                group_bytes = 0;
            }
            group_bytes = group_bytes.saturating_add(bytes);
            previous_key = Some(key);
        }
        if let Some(previous) = previous_key {
            cuts.push(PartitionCut::after(previous));
        }
        let prefix_len = index.config.table_partition_prefix_len;
        if prefix_len > 0 {
            for table in version.iter_tables() {
                for key in [
                    table.metadata.key_range.min(),
                    table.metadata.key_range.max(),
                ] {
                    cuts.push(PartitionCut::before(
                        partition_prefix(key, prefix_len).into(),
                    ));
                }
            }
        }
        cuts.sort_unstable();
        cuts.dedup();
        let cuts = Arc::new(cuts);

        let mut occupied = std::collections::BTreeSet::new();
        let mut original_crossings = HashSet::default();
        for table in version.iter_tables() {
            let lo = interval_for(&cuts, table.metadata.key_range.min());
            let hi = interval_for(&cuts, table.metadata.key_range.max());
            for interval in lo..=hi {
                occupied.insert(interval);
            }
            if lo != hi || table_crosses_prefix(index.config.table_partition_prefix_len, table) {
                original_crossings.insert(table.id());
            }
        }
        let generation = index
            .maintenance_cuts
            .lock()
            .expect("lock is poisoned")
            .begin(cuts.clone())?;
        Ok(MaintenanceEpoch {
            tree: self.clone(),
            generation,
            cuts,
            original_crossings,
            table_target_bytes,
            occupied_intervals: occupied.into_iter().collect(),
            next_interval: 0,
            partitioned_tables: 0,
        })
    }
}

#[derive(Default, Clone, Copy)]
struct IntervalSelection {
    input_bytes: u64,
    table_count: usize,
    crossing: bool,
    blocked: bool,
    certified_clean: bool,
}

struct IntervalStrategy {
    cuts: Arc<Vec<PartitionCut>>,
    interval: usize,
    target_size: u64,
    selection: Mutex<Option<IntervalSelection>>,
}

impl CompactionStrategy for IntervalStrategy {
    fn get_name(&self) -> &'static str {
        "FiniteMaintenanceInterval"
    }

    fn choose(&self, version: &Version, config: &Config, state: &CompactionState) -> Choice {
        let mut selection = IntervalSelection::default();
        let mut ids = HashSet::default();
        let bottom = config.level_count - 1;
        let mut singleton_clean = false;
        let mut singleton_bottom = false;
        for (level_index, level) in version.iter_levels().enumerate() {
            for table in level.iter().flat_map(|run| run.iter()) {
                let lo = interval_for(&self.cuts, table.metadata.key_range.min());
                let hi = interval_for(&self.cuts, table.metadata.key_range.max());
                if lo != hi || table_crosses_prefix(config.table_partition_prefix_len, table) {
                    selection.crossing = true;
                    continue;
                }
                if lo == self.interval {
                    ids.insert(table.id());
                    selection.input_bytes += table.physical_file_size();
                    selection.table_count += 1;
                    singleton_bottom = level_index == usize::from(bottom);
                    singleton_clean = table.metadata.key_count == table.metadata.item_count
                        && table.metadata.tombstone_count == 0
                        && table.metadata.weak_tombstone_count == 0
                        && table.metadata.data_block_compression
                            == config
                                .data_block_compression_policy
                                .get(usize::from(bottom))
                        && table.metadata.index_block_compression
                            == config
                                .index_block_compression_policy
                                .get(usize::from(bottom));
                }
            }
        }
        selection.blocked = state.hidden_set().is_blocked(ids.iter().copied());
        // choose runs under the current version and compaction-state locks.
        // One SST with one value per key and the bottom codecs has no MVCC or
        // conversion work. An upper singleton can then move without SST I/O.
        let clean_singleton = !selection.crossing
            && !selection.blocked
            && selection.table_count == 1
            && singleton_clean
            && version.tree_type() == crate::TreeType::Standard
            && config.kv_separation_opts.is_none()
            && config.compaction_filter_factory.is_none();
        selection.certified_clean = clean_singleton && singleton_bottom;
        if selection.certified_clean {
            selection.input_bytes = 0;
        }
        *self.selection.lock().expect("lock is poisoned") = Some(selection);
        if selection.crossing || selection.blocked || ids.is_empty() || selection.certified_clean {
            return Choice::DoNothing;
        }
        let input = Input {
            table_ids: ids,
            dest_level: bottom,
            canonical_level: bottom,
            target_size: self.target_size,
        };
        if clean_singleton {
            Choice::Move(input)
        } else {
            Choice::Merge(input)
        }
    }
}

impl MaintenanceEpoch {
    fn index(&self) -> &Tree {
        match &self.tree {
            AnyTree::Standard(tree) => tree,
            AnyTree::Blob(tree) => &tree.index,
        }
    }

    fn remaining_intervals(&self) -> usize {
        self.occupied_intervals.len() - self.next_interval
    }

    fn progress(
        &self,
        committed: bool,
        input_bytes: u64,
        output_bytes: u64,
        preferred_bytes: u64,
    ) -> MaintenanceStep {
        MaintenanceStep {
            done: self.next_interval == self.occupied_intervals.len(),
            committed,
            input_bytes,
            output_bytes,
            oversize: input_bytes > preferred_bytes,
            remaining_intervals: self.remaining_intervals(),
            partitioned_tables: self.partitioned_tables,
        }
    }

    /// Discharges one current crossing SST or one fixed occupied interval.
    pub fn step(
        &mut self,
        safe_seqno: SeqNo,
        preferred_bytes: u64,
    ) -> crate::Result<MaintenanceStep> {
        self.index().check_maintenance_generation(self.generation)?;
        let version = self.index().current_version();
        let crossing = version
            .iter_tables()
            .find(|table| {
                table_crosses_cuts(&self.cuts, table)
                    || table_crosses_prefix(self.index().config.table_partition_prefix_len, table)
            })
            .cloned();
        if let Some(table) = crossing {
            if !self.original_crossings.contains(&table.id()) {
                return Err(Error::MaintenanceCutConflict);
            }
            let outcome = self.index().partition_table_with_cuts(
                table.id(),
                self.cuts.as_ref().clone(),
                self.table_target_bytes,
            )?;
            self.index().check_maintenance_generation(self.generation)?;
            return match outcome {
                super::PartitionOutcome::Declined => {
                    Ok(self.progress(false, 0, 0, preferred_bytes))
                }
                super::PartitionOutcome::Committed(receipt) => {
                    self.partitioned_tables += 1;
                    Ok(self.progress(
                        true,
                        receipt.input_bytes,
                        receipt.output_bytes,
                        preferred_bytes,
                    ))
                }
            };
        }
        let Some(&interval) = self.occupied_intervals.get(self.next_interval) else {
            return Ok(self.progress(false, 0, 0, preferred_bytes));
        };

        let index = self.index().clone();
        let _major = index
            .major_compaction_lock
            .write()
            .expect("lock is poisoned");
        index.check_maintenance_generation(self.generation)?;
        let strategy = Arc::new(IntervalStrategy {
            cuts: self.cuts.clone(),
            interval,
            target_size: self.table_target_bytes,
            selection: Mutex::new(None),
        });
        let report = Arc::new(worker::CommitReport::default());
        let mut opts = worker::Options::from_tree(&index, strategy.clone());
        opts.mvcc_gc_watermark = safe_seqno;
        opts.commit_report = Some(report.clone());
        opts.sst_io_kind = super::io_stats::SstIoKind::Maintenance;
        let result = worker::do_compaction(&opts);
        let selected = strategy
            .selection
            .lock()
            .expect("lock is poisoned")
            .unwrap_or_default();
        let (committed, output_bytes) = report.result();
        index.check_maintenance_generation(self.generation)?;
        if selected.crossing {
            return Err(Error::MaintenanceCutConflict);
        }
        if let Err(error) = result {
            if !committed {
                return Err(error);
            }
            log::warn!("Postcommit maintenance deferred after an installed interval merge");
        }
        if committed || selected.certified_clean || (selected.table_count == 0 && !selected.blocked)
        {
            self.next_interval += 1;
        }
        Ok(self.progress(
            committed,
            selected.input_bytes,
            output_bytes,
            preferred_bytes,
        ))
    }
}

impl Drop for MaintenanceEpoch {
    fn drop(&mut self) {
        let mut state = self
            .index()
            .maintenance_cuts
            .lock()
            .expect("lock is poisoned");
        if state.matches(self.generation) {
            state.invalidate();
        }
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::{
        compaction::{CompactionFilter, Factory, ItemAccessor, MoveDown, Verdict},
        config::BlockSizePolicy,
        tree::ingest::Ingestion,
        Config, KvSeparationOptions, SequenceNumberCounter, UserValue,
    };

    fn new_tree(dir: &tempfile::TempDir) -> crate::Result<AnyTree> {
        Config::new(
            dir,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .data_block_size_policy(BlockSizePolicy::all(1))
        .open()
    }

    fn put(tree: &AnyTree, key: &str, value: &str, seqno: &SequenceNumberCounter) {
        let seq = seqno.next();
        tree.insert(key, value, seq);
    }

    fn stored_values(tree: &AnyTree) -> crate::Result<Vec<(UserKey, UserValue)>> {
        let mut values = Vec::new();
        for table in tree.current_version().iter_tables() {
            for item in table.scan()? {
                let item = item?;
                values.push((item.key.user_key, item.value));
            }
        }
        values.sort_unstable();
        Ok(values)
    }

    // Capturing every tiny flush boundary used to permanently freeze that
    // geometry at the bottom level, even across otherwise clean epochs.
    #[test]
    fn tiny_disjoint_tables_coalesce_and_do_not_refragment() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = new_tree(&dir)?;
        let seqno = tree.tree_config().seqno.clone();
        for keys in [["a", "b"], ["c", "d"]] {
            for key in keys {
                put(&tree, key, "value", &seqno);
            }
            tree.flush_active_memtable(0)?;
        }
        assert_eq!(tree.table_count(), 2);
        let expected = stored_values(&tree)?;

        for pass in 0..2 {
            let before = tree.native_sst_io();
            let mut epoch = tree.begin_maintenance_epoch()?;
            let mut done = false;
            let mut io_bytes = 0;
            for _ in 0..8 {
                let step = epoch.step(0, if pass == 0 { 128 << 20 } else { 1 })?;
                io_bytes += step.input_bytes + step.output_bytes;
                if step.done {
                    done = true;
                    break;
                }
            }
            assert!(done, "captured maintenance did not finish");
            assert_eq!(tree.table_count(), 1, "tiny SST boundaries persisted");
            assert_eq!(stored_values(&tree)?, expected);
            let after = tree.native_sst_io();
            assert_eq!(before.flush, after.flush);
            assert_eq!(before.ordinary_merge, after.ordinary_merge);
            if pass == 0 {
                let physical_bytes =
                    tree.current_version()
                        .iter_tables()
                        .try_fold(0, |sum, table| {
                            Ok::<_, crate::Error>(sum + std::fs::metadata(&*table.path)?.len())
                        })?;
                assert_eq!(
                    1,
                    after.maintenance.created_files - before.maintenance.created_files
                );
                assert_eq!(
                    1,
                    after.maintenance.installed_files - before.maintenance.installed_files
                );
                assert_eq!(
                    physical_bytes,
                    after.maintenance.created_bytes - before.maintenance.created_bytes
                );
                assert_eq!(
                    after.maintenance.created_bytes,
                    after.maintenance.installed_bytes
                );
            } else {
                assert_eq!(io_bytes, 0, "clean coalesced SST was rewritten");
                assert_eq!(before, after);
            }
        }
        drop(tree);

        let reopened = new_tree(&dir)?;
        assert_eq!(reopened.native_sst_io(), crate::SstIoSnapshot::default());
        assert_eq!(reopened.table_count(), 1);
        assert_eq!(stored_values(&reopened)?, expected);
        for key in ["a", "b", "c", "d"] {
            assert_eq!(
                reopened.get(key, SeqNo::MAX)?.as_deref(),
                Some(&b"value"[..])
            );
        }
        let mut epoch = reopened.begin_maintenance_epoch()?;
        let step = epoch.step(0, 1)?;
        assert!(step.done && !step.committed);
        assert_eq!((step.input_bytes, step.output_bytes), (0, 0));
        Ok(())
    }

    // A content-identical bottom rewrite must perform no SST I/O, including
    // after reopening existing SST metadata. Predecessor snapshots still read
    // the old value while current and reopened reads retain the new one.
    #[test]
    fn clean_bottom_interval_is_certified_without_rewriting_and_survives_reopen(
    ) -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = new_tree(&dir)?;
        let seqno = tree.tree_config().seqno.clone();
        put(&tree, "a", "old-a", &seqno);
        put(&tree, "z", "old-z", &seqno);
        tree.flush_active_memtable(0)?;
        tree.major_compact(u64::MAX, 0)?;
        let held = tree.tree_config().visible_seqno.get();
        put(&tree, "a", "new-a", &seqno);
        tree.flush_active_memtable(0)?;
        tree.major_compact(u64::MAX, held)?;
        assert_eq!(tree.table_count(), 1);
        assert_eq!(
            stored_values(&tree)?,
            vec![("a".into(), "new-a".into()), ("z".into(), "old-z".into())]
        );

        let mut epoch = tree.begin_maintenance_epoch()?;
        let step = epoch.step(held, 1)?;
        assert!(step.done);
        assert!(!step.committed && !step.oversize);
        assert_eq!((step.input_bytes, step.output_bytes), (0, 0));
        assert_eq!(tree.get("a", held)?.as_deref(), Some(&b"old-a"[..]));
        assert_eq!(tree.get("a", SeqNo::MAX)?.as_deref(), Some(&b"new-a"[..]));
        assert_eq!(tree.get("z", SeqNo::MAX)?.as_deref(), Some(&b"old-z"[..]));
        drop(epoch);
        drop(tree);

        let reopened = new_tree(&dir)?;
        assert_eq!(
            reopened.get("a", SeqNo::MAX)?.as_deref(),
            Some(&b"new-a"[..])
        );
        assert_eq!(
            reopened.get("z", SeqNo::MAX)?.as_deref(),
            Some(&b"old-z"[..])
        );
        let mut epoch = reopened.begin_maintenance_epoch()?;
        let step = epoch.step(0, 1)?;
        assert!(step.done && !step.committed);
        assert_eq!((step.input_bytes, step.output_bytes), (0, 0));
        Ok(())
    }

    // One physical SST can still contain obsolete versions. It must be read
    // and rewritten rather than certified solely from its table count.
    #[test]
    fn singleton_bottom_with_duplicate_versions_is_rewritten() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = new_tree(&dir)?;
        let seqno = tree.tree_config().seqno.clone();
        put(&tree, "a", "old", &seqno);
        put(&tree, "a", "new", &seqno);
        tree.flush_active_memtable(0)?;
        tree.compact(Arc::new(MoveDown(0, tree.tree_config().level_count - 1)), 0)?;
        assert_eq!(tree.table_count(), 1);
        assert_eq!(stored_values(&tree)?.len(), 2);

        let mut epoch = tree.begin_maintenance_epoch()?;
        let step = epoch.step(SeqNo::MAX - 1, u64::MAX)?;
        assert!(step.done && step.committed);
        assert!(step.input_bytes > 0 && step.output_bytes > 0);
        assert_eq!(stored_values(&tree)?, vec![("a".into(), "new".into())]);
        assert_eq!(tree.get("a", SeqNo::MAX)?.as_deref(), Some(&b"new"[..]));
        drop(epoch);
        drop(tree);
        let reopened = new_tree(&dir)?;
        assert_eq!(reopened.get("a", SeqNo::MAX)?.as_deref(), Some(&b"new"[..]));
        Ok(())
    }

    // Two SSTs that are individually unique can shadow one another. The
    // interval must merge them and preserve the unrelated old live value.
    #[test]
    fn overlapping_unique_tables_are_merged_and_survive_reopen() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = new_tree(&dir)?;
        let seqno = tree.tree_config().seqno.clone();
        put(&tree, "a", "old-a", &seqno);
        put(&tree, "z", "old-z", &seqno);
        tree.flush_active_memtable(0)?;
        tree.major_compact(u64::MAX, 0)?;
        put(&tree, "a", "new-a", &seqno);
        tree.flush_active_memtable(0)?;
        assert_eq!(tree.table_count(), 2);

        let mut epoch = tree.begin_maintenance_epoch()?;
        let step = epoch.step(SeqNo::MAX - 1, u64::MAX)?;
        assert!(step.done && step.committed);
        assert!(step.input_bytes > 0 && step.output_bytes > 0);
        assert_eq!(
            stored_values(&tree)?,
            vec![("a".into(), "new-a".into()), ("z".into(), "old-z".into())]
        );
        drop(epoch);
        drop(tree);
        let reopened = new_tree(&dir)?;
        assert_eq!(
            reopened.get("a", SeqNo::MAX)?.as_deref(),
            Some(&b"new-a"[..])
        );
        assert_eq!(
            reopened.get("z", SeqNo::MAX)?.as_deref(),
            Some(&b"old-z"[..])
        );
        Ok(())
    }

    // A marker-only bottom SST has one item per key but still needs GC.
    // Moving it preserves that state without the setup itself evicting it.
    #[test]
    fn singleton_normal_and_weak_tombstones_commit_empty_output() -> crate::Result<()> {
        for (weak, prior_value) in [(false, false), (false, true), (true, false), (true, true)] {
            let dir = tempfile::tempdir()?;
            let tree = new_tree(&dir)?;
            let seqno = tree.tree_config().seqno.clone();
            if prior_value {
                put(&tree, "deleted", "old", &seqno);
            }
            if weak {
                tree.remove_weak("deleted", seqno.next());
            } else {
                tree.remove("deleted", seqno.next());
            }
            tree.flush_active_memtable(0)?;
            tree.compact(Arc::new(MoveDown(0, tree.tree_config().level_count - 1)), 0)?;
            assert_eq!(tree.table_count(), 1);
            assert_eq!(stored_values(&tree)?.len(), if prior_value { 2 } else { 1 });

            let mut epoch = tree.begin_maintenance_epoch()?;
            let step = epoch.step(SeqNo::MAX - 1, u64::MAX)?;
            assert!(step.done && step.committed);
            assert!(step.input_bytes > 0);
            assert_eq!(step.output_bytes, 0);
            assert_eq!(tree.table_count(), 0);
            assert!(tree.get("deleted", SeqNo::MAX)?.is_none());
            drop(epoch);
            drop(tree);
            let reopened = new_tree(&dir)?;
            assert!(reopened.get("deleted", SeqNo::MAX)?.is_none());
        }
        Ok(())
    }

    // Upper-level unique values reach the canonical bottom layout without SST I/O.
    #[test]
    fn clean_upper_interval_moves_before_it_can_be_certified() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = Config::new(&dir, Default::default(), Default::default())
            .data_block_compression_policy(crate::config::CompressionPolicy::disabled())
            .open()?;
        let seqno = tree.tree_config().seqno.clone();
        put(&tree, "a", "value", &seqno);
        tree.flush_active_memtable(0)?;
        let mut epoch = tree.begin_maintenance_epoch()?;
        let step = epoch.step(0, u64::MAX)?;
        assert!(step.done && step.committed);
        assert!(step.input_bytes > 0);
        assert_eq!(step.output_bytes, 0);
        assert_eq!(tree.native_sst_io().maintenance.created_bytes, 0);
        assert_eq!(tree.get("a", SeqNo::MAX)?.as_deref(), Some(&b"value"[..]));
        drop(epoch);
        let mut epoch = tree.begin_maintenance_epoch()?;
        let step = epoch.step(0, u64::MAX)?;
        assert!(step.done && !step.committed);
        assert_eq!((step.input_bytes, step.output_bytes), (0, 0));
        Ok(())
    }

    // Unique values can require filter processing independently of MVCC debt.
    #[test]
    fn clean_bottom_interval_still_runs_custom_compaction_filter() -> crate::Result<()> {
        struct DestroyValues;
        impl Factory for DestroyValues {
            fn name(&self) -> &str {
                "DestroyValues"
            }

            fn make_filter(
                &self,
                _: &crate::compaction::filter::Context,
            ) -> Box<dyn CompactionFilter> {
                Box::new(Self)
            }
        }

        impl CompactionFilter for DestroyValues {
            fn filter_item(
                &mut self,
                _: ItemAccessor<'_>,
                _: &crate::compaction::filter::Context,
            ) -> crate::Result<Verdict> {
                Ok(Verdict::Destroy)
            }
        }

        let dir = tempfile::tempdir()?;
        let tree = Config::new(
            &dir,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_compaction_filter_factory(Some(Arc::new(DestroyValues)))
        .open()?;
        let seqno = tree.tree_config().seqno.clone();
        put(&tree, "a", "value", &seqno);
        tree.flush_active_memtable(0)?;
        tree.compact(Arc::new(MoveDown(0, tree.tree_config().level_count - 1)), 0)?;
        assert_eq!(tree.get("a", SeqNo::MAX)?.as_deref(), Some(&b"value"[..]));
        let mut epoch = tree.begin_maintenance_epoch()?;
        let step = epoch.step(0, u64::MAX)?;
        assert!(step.done && step.committed);
        assert!(step.input_bytes > 0);
        assert_eq!(step.output_bytes, 0);
        assert!(tree.get("a", SeqNo::MAX)?.is_none());
        Ok(())
    }

    // Clean blob indexes cannot certify the independent relocation obligation.
    #[test]
    fn clean_bottom_blob_interval_is_not_certified() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = Config::new(
            &dir,
            SequenceNumberCounter::default(),
            SequenceNumberCounter::default(),
        )
        .with_kv_separation(Some(KvSeparationOptions::default().separation_threshold(1)))
        .open()?;
        let seqno = tree.tree_config().seqno.clone();
        put(&tree, "a", "blob-value", &seqno);
        tree.flush_active_memtable(0)?;
        tree.compact(Arc::new(MoveDown(0, tree.tree_config().level_count - 1)), 0)?;
        let mut epoch = tree.begin_maintenance_epoch()?;
        let step = epoch.step(0, u64::MAX)?;
        assert!(step.done && step.committed);
        assert!(step.input_bytes > 0 && step.output_bytes > 0);
        assert_eq!(
            tree.get("a", SeqNo::MAX)?.as_deref(),
            Some(&b"blob-value"[..])
        );
        Ok(())
    }

    #[test]
    fn wide_sparse_sst_is_partitioned_before_narrow_bottom_merges() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = new_tree(&dir)?;
        let seqno = tree.tree_config().seqno.clone();
        for key in ["a", "m", "z"] {
            put(&tree, key, "old", &seqno);
        }
        tree.flush_active_memtable(0)?;
        tree.major_compact(1, 0)?;
        let bottom = tree.current_version();
        let bottom_bytes = bottom
            .iter_tables()
            .map(Table::physical_file_size)
            .sum::<u64>();
        assert!(bottom
            .level(6)
            .is_some_and(|level| level.table_count() >= 3));

        put(&tree, "a", "new-a", &seqno);
        put(&tree, "z", "new-z", &seqno);
        tree.flush_active_memtable(0)?;
        let mut epoch = tree.begin_maintenance_epoch_with_table_target(1)?;
        let partition = epoch.step(0, 128)?;
        assert!(partition.committed);
        assert_eq!(partition.partitioned_tables, 1);
        assert!(partition.oversize);
        assert!(tree
            .current_version()
            .iter_tables()
            .all(|table| !table_crosses_cuts(&epoch.cuts, table)));

        let mut merges = 0;
        let mut skipped = 0;
        let mut complete = false;
        for _ in 0..3 {
            let step = epoch.step(0, 128)?;
            merges += usize::from(step.committed);
            if step.committed {
                assert!(step.input_bytes < bottom_bytes + partition.input_bytes);
            } else {
                skipped += 1;
                assert_eq!((step.input_bytes, step.output_bytes), (0, 0));
            }
            if step.done {
                complete = true;
                break;
            }
        }
        assert!(
            complete,
            "partitioned intervals did not finish in one action each"
        );
        // Only the updated outer intervals need merges; the middle SST is clean.
        assert_eq!(merges, 2);
        assert_eq!(skipped, 1);
        assert_eq!(tree.get("a", SeqNo::MAX)?.as_deref(), Some(&b"new-a"[..]));
        assert_eq!(tree.get("m", SeqNo::MAX)?.as_deref(), Some(&b"old"[..]));
        assert_eq!(tree.get("z", SeqNo::MAX)?.as_deref(), Some(&b"new-z"[..]));
        Ok(())
    }

    #[test]
    fn later_low_and_overlapping_flushes_do_not_extend_captured_intervals() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = new_tree(&dir)?;
        let seqno = tree.tree_config().seqno.clone();
        for key in ["a", "m", "z"] {
            put(&tree, key, "old", &seqno);
        }
        tree.flush_active_memtable(0)?;
        tree.major_compact(1, 0)?;
        let mut epoch = tree.begin_maintenance_epoch_with_table_target(1)?;
        assert_eq!(epoch.remaining_intervals(), 3);

        for ordinal in 0..3 {
            put(&tree, "a", "fresh-a", &seqno);
            put(&tree, "m", "fresh-m", &seqno);
            tree.flush_active_memtable(0)?;
            let step = epoch.step(0, 128)?;
            assert_eq!(step.committed, ordinal < 2);
            if ordinal == 2 {
                // New writes touch a/m, so the captured z interval stays clean.
                assert_eq!((step.input_bytes, step.output_bytes), (0, 0));
            }
            assert_eq!(step.remaining_intervals, 2 - ordinal);
            assert_eq!(step.done, ordinal == 2);
        }
        assert_eq!(tree.get("z", SeqNo::MAX)?.as_deref(), Some(&b"old"[..]));
        assert_eq!(tree.get("a", SeqNo::MAX)?.as_deref(), Some(&b"fresh-a"[..]));
        assert_eq!(tree.get("m", SeqNo::MAX)?.as_deref(), Some(&b"fresh-m"[..]));
        Ok(())
    }

    #[test]
    fn precreated_ingestion_cannot_publish_across_new_cuts_and_clear_invalidates(
    ) -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = new_tree(&dir)?;
        let seqno = tree.tree_config().seqno.clone();
        put(&tree, "a", "old-a", &seqno);
        put(&tree, "z", "old-z", &seqno);
        tree.flush_active_memtable(0)?;
        tree.major_compact(1, 0)?;
        let AnyTree::Standard(index) = &tree else {
            return Err(Error::Unrecoverable);
        };
        let mut old_writer = Ingestion::new(index)?;
        old_writer.write(UserKey::from("a"), "stale-a".into())?;
        old_writer.write(UserKey::from("z"), "stale-z".into())?;
        let mut epoch = tree.begin_maintenance_epoch_with_table_target(1)?;
        assert!(matches!(
            old_writer.finish(),
            Err(Error::MaintenanceCutConflict)
        ));
        assert_eq!(tree.get("a", SeqNo::MAX)?.as_deref(), Some(&b"old-a"[..]));
        assert_eq!(tree.get("z", SeqNo::MAX)?.as_deref(), Some(&b"old-z"[..]));

        let mut new_writer = Ingestion::new(index)?;
        new_writer.write(UserKey::from("a"), "fresh-a".into())?;
        new_writer.write(UserKey::from("z"), "fresh-z".into())?;
        new_writer.finish()?;
        assert!(tree
            .current_version()
            .iter_tables()
            .all(|table| !table_crosses_cuts(&epoch.cuts, table)));
        tree.clear()?;
        assert!(matches!(
            epoch.step(0, 128),
            Err(Error::MaintenanceEpochInvalidated)
        ));
        drop(epoch);
        let mut after_clear = tree.begin_maintenance_epoch()?;
        assert!(after_clear.step(0, 128)?.done);
        drop(after_clear);
        let mut after_drop = tree.begin_maintenance_epoch()?;
        assert!(after_drop.step(0, 128)?.done);
        Ok(())
    }

    // Compare the same retained stream: hashed series prefixes scatter each
    // expiry wave, while an acceptance cohort prefix keeps its rewrites local.
    #[test]
    #[ignore = "bounded physical layout experiment; run with --nocapture"]
    fn retained_metric_cohorts_localize_expiry_rewrites() -> crate::Result<()> {
        fn key(cohort: bool, series_first: bool, metric: u64, series: u64, tick: u64) -> Vec<u8> {
            let mut bytes = Vec::with_capacity(100);
            bytes.extend_from_slice(&1u64.to_be_bytes());
            if cohort {
                bytes.extend_from_slice(&(tick / 8).to_be_bytes());
            }
            let mut name = [0; 32];
            name[..8].copy_from_slice(&metric.wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes());
            bytes.extend_from_slice(&name);
            let mut identity = [0; 32];
            identity[..8].copy_from_slice(&series.wrapping_mul(0x9e3779b97f4a7c15).to_be_bytes());
            if series_first {
                bytes.extend_from_slice(&identity);
                bytes.extend_from_slice(&tick.to_be_bytes());
            } else {
                bytes.extend_from_slice(&tick.to_be_bytes());
                bytes.extend_from_slice(&identity);
            }
            bytes.extend_from_slice(&(tick * 32 + metric * 8 + series).to_be_bytes());
            bytes.extend_from_slice(&0u32.to_be_bytes());
            bytes
        }
        fn run(cohort: bool, series_first: bool, value: &[u8]) -> crate::Result<(u64, u64)> {
            let dir = tempfile::tempdir()?;
            let tree = Config::new(
                &dir,
                SequenceNumberCounter::default(),
                SequenceNumberCounter::default(),
            )
            .data_block_size_policy(BlockSizePolicy::all(4096))
            .open()?;
            let seqno = tree.tree_config().seqno.clone();
            for tick in 0..64 {
                for metric in 0..4 {
                    for series in 0..8 {
                        tree.insert(
                            key(cohort, series_first, metric, series, tick),
                            value,
                            seqno.next(),
                        );
                    }
                }
            }
            tree.flush_active_memtable(0)?;
            tree.major_compact(32 << 10, SeqNo::MAX - 1)?;
            let mut input_bytes = 0;
            let mut output_bytes = 0;
            for wave in 0..4 {
                let cutoff = (wave + 1) * 8;
                for tick in wave * 8..cutoff {
                    for metric in 0..4 {
                        for series in 0..8 {
                            tree.remove(
                                key(cohort, series_first, metric, series, tick),
                                seqno.next(),
                            );
                            tree.insert(
                                key(cohort, series_first, metric, series, tick + 64),
                                value,
                                seqno.next(),
                            );
                        }
                    }
                }
                tree.flush_active_memtable(0)?;
                let mut epoch = tree.begin_maintenance_epoch_with_table_target(32 << 10)?;
                let mut finished = false;
                for _ in 0..128 {
                    let step = epoch.step(SeqNo::MAX - 1, 128 << 10)?;
                    input_bytes += step.input_bytes;
                    output_bytes += step.output_bytes;
                    if step.done {
                        finished = true;
                        break;
                    }
                }
                assert!(finished, "retained maintenance epoch did not finish");
                drop(epoch);
                assert_eq!(tree.len(SeqNo::MAX, None)?, 64 * 32);
                for tick in 0..cutoff + 64 {
                    for metric in 0..4 {
                        for series in 0..8 {
                            assert_eq!(
                                tree.get(
                                    key(cohort, series_first, metric, series, tick),
                                    SeqNo::MAX
                                )?
                                .as_deref(),
                                (tick >= cutoff).then_some(value),
                            );
                        }
                    }
                }
            }
            Ok((input_bytes, output_bytes))
        }
        let value = [42; 64];
        let time = run(false, false, &value)?;
        let series = run(false, true, &[])?;
        let hashed = (time.0 + series.0, time.1 + series.1);
        let cohort = run(true, true, &value)?;
        eprintln!(
            "retained metric maintenance bytes: time={time:?}, series={series:?}, hashed_total={hashed:?}, cohort={cohort:?}"
        );
        assert!(cohort.0 * 2 < hashed.0, "cohorts did not reduce input work");
        assert!(
            cohort.1 * 2 < hashed.1,
            "cohorts did not reduce rewrite work"
        );
        Ok(())
    }

    #[test]
    fn held_snapshot_survives_then_bottom_gc_commits_empty_output() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let tree = new_tree(&dir)?;
        let seqno = tree.tree_config().seqno.clone();
        put(&tree, "a", "old", &seqno);
        tree.flush_active_memtable(0)?;
        let held = tree.tree_config().visible_seqno.get();
        tree.remove("a", seqno.next());
        tree.flush_active_memtable(0)?;
        let mut protected = tree.begin_maintenance_epoch()?;
        let first = protected.step(held, 128)?;
        assert!(first.committed && first.done);
        assert_eq!(tree.get("a", held)?.as_deref(), Some(&b"old"[..]));
        assert!(tree.get("a", SeqNo::MAX)?.is_none());
        drop(protected);

        assert_eq!(first.output_bytes, 0);
        let mut reclaimable = tree.begin_maintenance_epoch()?;
        let second = reclaimable.step(SeqNo::MAX - 1, 128)?;
        assert!(!second.committed && second.done);
        drop(reclaimable);
        drop(tree);
        let reopened = new_tree(&dir)?;
        assert!(reopened.get("a", SeqNo::MAX)?.is_none());
        Ok(())
    }
}
