#![expect(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "Fixture locks, fixed-size verified rows and missing values are assertion failures"
)]
use crate::{
    compaction::{
        filter::{CompactionFilter, Context, Factory, ItemAccessor, Verdict},
        state::CompactionState,
        Choice, CompactionStrategy, Input,
    },
    config::Config,
    iter_guard::IterGuard,
    version::Version,
    AbstractTree, AnyTree, HashSet, SequenceNumberCounter, TableId,
};
use std::sync::{Arc, Mutex};

struct SelectedRuns(HashSet<TableId>);
impl CompactionStrategy for SelectedRuns {
    fn get_name(&self) -> &'static str {
        "SelectedRuns"
    }
    fn choose(&self, _: &Version, _: &Config, _: &CompactionState) -> Choice {
        Choice::Merge(Input {
            table_ids: self.0.clone(),
            dest_level: 0,
            canonical_level: 0,
            target_size: 64 << 20,
        })
    }
}

// The filter pauses the merge at the same lock-free point used by production
// writers. It publishes a newer overlapping run before the old merge commits.
struct PublishNewer(
    Arc<Mutex<Option<AnyTree>>>,
    SequenceNumberCounter,
    SequenceNumberCounter,
);
impl Factory for PublishNewer {
    fn name(&self) -> &'static str {
        "PublishNewer"
    }
    fn make_filter(&self, _: &Context) -> Box<dyn CompactionFilter> {
        Box::new(PublishNewerFilter(
            self.0.clone(),
            self.1.clone(),
            self.2.clone(),
        ))
    }
}
struct PublishNewerFilter(
    Arc<Mutex<Option<AnyTree>>>,
    SequenceNumberCounter,
    SequenceNumberCounter,
);
impl CompactionFilter for PublishNewerFilter {
    fn filter_item(&mut self, _: ItemAccessor<'_>, _: &Context) -> crate::Result<Verdict> {
        let tree = self.0.lock().unwrap().take();
        if let Some(tree) = tree {
            let sequence = self.1.next();
            tree.insert("key", "newest", sequence);
            self.2.fetch_max(sequence + 1);
            tree.flush_active_memtable(0)?;
        }
        Ok(Verdict::Keep)
    }
}

fn check(tree: &AnyTree, instant: u64, value: &[u8]) -> crate::Result<()> {
    assert_eq!(
        Some(value),
        tree.get("key", instant)?.as_deref(),
        "point precedence at snapshot {instant}"
    );
    let rows = tree
        .iter(instant, None)
        .map(IterGuard::into_inner)
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(1, rows.len());
    assert_eq!(b"key", rows[0].0.as_ref());
    assert_eq!(
        value,
        rows[0].1.as_ref(),
        "range precedence at snapshot {instant}"
    );
    Ok(())
}

fn placement_case(concurrent: bool) -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let seq = SequenceNumberCounter::new(10);
    let visible = SequenceNumberCounter::new(10);
    let handle = Arc::new(Mutex::new(None));
    let config =
        Config::new(dir.path(), seq.clone(), visible.clone()).with_compaction_filter_factory(Some(
            Arc::new(PublishNewer(handle.clone(), seq.clone(), visible.clone())),
        ));
    let tree = config.open()?;
    let sequence = seq.next();
    tree.insert("key", "oldest", sequence);
    visible.fetch_max(sequence + 1);
    tree.flush_active_memtable(0)?;
    let oldest_snapshot = visible.get();
    let held = tree.iter(oldest_snapshot, None);
    let sequence = seq.next();
    tree.insert("key", "middle", sequence);
    visible.fetch_max(sequence + 1);
    tree.flush_active_memtable(0)?;
    let middle_snapshot = visible.get();
    let selected = tree
        .current_version()
        .l0()
        .iter()
        .flat_map(|run| run.iter().map(|table| table.id()))
        .collect();
    if concurrent {
        *handle.lock().unwrap() = Some(tree.clone());
    } else {
        let sequence = seq.next();
        tree.insert("key", "newest", sequence);
        visible.fetch_max(sequence + 1);
        tree.flush_active_memtable(0)?;
    }
    let (committed, _) = tree.compact_with_report(Arc::new(SelectedRuns(selected)), 0)?;
    assert!(committed);
    eprintln!(
        "runtime concurrent={concurrent} runs={:?}",
        tree.current_version()
            .l0()
            .iter()
            .map(|r| r
                .iter()
                .map(|t| (t.id(), t.get_highest_seqno(), t.global_seqno()))
                .collect::<Vec<_>>())
            .collect::<Vec<_>>()
    );
    check(&tree, u64::MAX, b"newest")?;
    check(&tree, middle_snapshot, b"middle")?;
    check(&tree, oldest_snapshot, b"oldest")?;
    let held_rows = held
        .map(IterGuard::into_inner)
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(b"oldest", held_rows[0].1.as_ref());
    drop(tree);
    let reopened = Config::new(dir.path(), seq, visible).open()?;
    eprintln!(
        "reopen concurrent={concurrent} runs={:?}",
        reopened
            .current_version()
            .l0()
            .iter()
            .map(|r| r
                .iter()
                .map(|t| (t.id(), t.get_highest_seqno(), t.global_seqno()))
                .collect::<Vec<_>>())
            .collect::<Vec<_>>()
    );
    check(&reopened, u64::MAX, b"newest")?;
    check(&reopened, middle_snapshot, b"middle")?;
    check(&reopened, oldest_snapshot, b"oldest")?;
    eprintln!("L0 relative placement PASS concurrent={concurrent}");
    Ok(())
}

#[test]
fn l0_merge_preserves_newer_unselected_run() -> crate::Result<()> {
    placement_case(false)
}
#[test]
fn l0_merge_preserves_concurrent_newer_flush() -> crate::Result<()> {
    placement_case(true)
}

struct PublishDisjoint(
    Arc<Mutex<Option<AnyTree>>>,
    SequenceNumberCounter,
    SequenceNumberCounter,
);
impl Factory for PublishDisjoint {
    fn name(&self) -> &'static str {
        "PublishDisjoint"
    }
    fn make_filter(&self, _: &Context) -> Box<dyn CompactionFilter> {
        Box::new(PublishDisjointFilter(
            self.0.clone(),
            self.1.clone(),
            self.2.clone(),
        ))
    }
}
struct PublishDisjointFilter(
    Arc<Mutex<Option<AnyTree>>>,
    SequenceNumberCounter,
    SequenceNumberCounter,
);
impl CompactionFilter for PublishDisjointFilter {
    fn filter_item(&mut self, _: ItemAccessor<'_>, _: &Context) -> crate::Result<Verdict> {
        let tree = self.0.lock().unwrap().take();
        if let Some(tree) = tree {
            let seqno = self.1.next();
            tree.insert("zz_disjoint", "fresh", seqno);
            self.2.fetch_max(seqno + 1);
            tree.flush_active_memtable(0)?;
        }
        Ok(Verdict::Keep)
    }
}

#[test]
fn l0_merge_disjoint_flush_declines_changed_membership_then_progresses() -> crate::Result<()> {
    struct SmallOutput(HashSet<TableId>);
    impl CompactionStrategy for SmallOutput {
        fn get_name(&self) -> &'static str {
            "SmallOutput"
        }
        fn choose(&self, _: &Version, _: &Config, _: &CompactionState) -> Choice {
            Choice::Merge(Input {
                table_ids: self.0.clone(),
                dest_level: 0,
                canonical_level: 0,
                target_size: 1,
            })
        }
    }
    let dir = tempfile::tempdir()?;
    let seq = SequenceNumberCounter::default();
    let visible = SequenceNumberCounter::default();
    let handle = Arc::new(Mutex::new(None));
    let config = Config::new(dir.path(), seq.clone(), visible.clone())
        .with_compaction_filter_factory(Some(Arc::new(PublishDisjoint(
            handle.clone(),
            seq.clone(),
            visible.clone(),
        ))));
    let tree = config.open()?;
    let mut keys = Vec::new();
    for key in 0..256 {
        let key = format!("key{key:04}");
        let sequence = seq.next();
        tree.insert(&key, [0; 512], sequence);
        visible.fetch_max(sequence + 1);
        keys.push(key);
    }
    tree.flush_active_memtable(0)?;
    let snapshot = visible.get();
    let held = tree.iter(snapshot, None);
    for key in &keys {
        let sequence = seq.next();
        tree.insert(key, [1; 512], sequence);
        visible.fetch_max(sequence + 1);
    }
    tree.flush_active_memtable(0)?;
    let ids = tree.current_version().l0().list_ids();
    assert_eq!(2, ids.len());
    *handle.lock().unwrap() = Some(tree.clone());
    let before = tree.native_sst_io();
    let (committed, _) = tree.compact_with_report(Arc::new(SmallOutput(ids.clone())), 0)?;
    assert!(
        !committed,
        "disjoint flush repacked an input run; decline instead of moving its retained table"
    );
    let after = tree.native_sst_io();
    assert!(
        after.ordinary_merge.created_bytes > before.ordinary_merge.created_bytes,
        "small output target forces completed intermediate files before decline"
    );
    assert_eq!(
        before.ordinary_merge.installed_bytes,
        after.ordinary_merge.installed_bytes
    );
    assert!(tree
        .current_version()
        .l0_merge_position(&ids.iter().copied().collect::<Vec<_>>())
        .is_none());
    for key in &keys {
        assert_eq!(Some(&[1; 512][..]), tree.get(key, u64::MAX)?.as_deref());
        assert_eq!(Some(&[0; 512][..]), tree.get(key, snapshot)?.as_deref());
    }
    assert_eq!(
        Some(&b"fresh"[..]),
        tree.get("zz_disjoint", u64::MAX)?.as_deref()
    );
    assert!(tree.get("zz_disjoint", snapshot)?.is_none());
    let held_rows = held
        .map(IterGuard::into_inner)
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(keys.len(), held_rows.len());
    assert!(held_rows.iter().all(|row| row.1.as_ref() == [0; 512]));
    let current_ids = tree.current_version().l0().list_ids();
    let (progress, _) = tree.compact_with_report(Arc::new(SelectedRuns(current_ids)), 0)?;
    assert!(
        progress,
        "reselect the current complete interval and make progress"
    );
    assert_eq!(1, tree.current_version().l0().run_count());
    let rows = tree
        .iter(u64::MAX, None)
        .map(IterGuard::into_inner)
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(keys.len() + 1, rows.len());
    for (row, key) in rows.iter().zip(keys.iter()) {
        assert_eq!(key.as_bytes(), row.0.as_ref());
        assert_eq!(&[1; 512], row.1.as_ref());
    }
    drop(tree);
    let reopened = Config::new(dir.path(), seq, visible).open()?;
    for key in &keys {
        assert_eq!(Some(&[1; 512][..]), reopened.get(key, u64::MAX)?.as_deref());
        assert_eq!(Some(&[0; 512][..]), reopened.get(key, snapshot)?.as_deref());
    }
    assert_eq!(
        Some(&b"fresh"[..]),
        reopened.get("zz_disjoint", u64::MAX)?.as_deref()
    );
    let rows = reopened
        .iter(u64::MAX, None)
        .map(IterGuard::into_inner)
        .collect::<crate::Result<Vec<_>>>()?;
    assert_eq!(keys.len() + 1, rows.len());
    eprintln!(
        "disjoint decline completed_uninstalled_bytes={} retry_progress=true",
        after.ordinary_merge.created_bytes - before.ordinary_merge.created_bytes
    );
    Ok(())
}
