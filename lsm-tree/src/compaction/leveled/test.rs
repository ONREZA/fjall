use super::*;
use crate::{AbstractTree, Config, SequenceNumberCounter};
use std::sync::Arc;
use test_log::test;

#[test]
fn disjoint_l0_fragments_do_not_rewrite_intervening_bottom() -> crate::Result<()> {
    use crate::compaction::{Choice, CompactionStrategy};
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Measured {
        strategy: Strategy,
        input_bytes: AtomicU64,
    }
    impl CompactionStrategy for Measured {
        fn get_name(&self) -> &'static str {
            "MeasuredLeveled"
        }
        fn choose(&self, version: &Version, cfg: &Config, state: &CompactionState) -> Choice {
            let choice = self.strategy.choose(version, cfg, state);
            if let Choice::Move(input) | Choice::Merge(input) = &choice {
                self.input_bytes.store(
                    input
                        .table_ids
                        .iter()
                        .filter_map(|id| version.get_table(*id))
                        .map(Table::file_size)
                        .sum(),
                    Ordering::Relaxed,
                );
            }
            choice
        }
    }

    let dir = tempfile::tempdir()?;
    let seqno = SequenceNumberCounter::default();
    let visible = SequenceNumberCounter::default();
    let tree = Config::new(dir.path(), seqno.clone(), visible.clone())
        .bounded_l0(true)
        .open()?;
    let value = vec![7; 64 << 10];
    for key in b'a'..=b'z' {
        let seq = seqno.next();
        tree.insert([key], &value, seq);
        visible.fetch_max(seq + 1);
    }
    tree.flush_active_memtable(0)?;
    tree.major_compact(1, 0)?;
    let snapshot = visible.get();
    let seq = seqno.next();
    tree.insert(*b"z", "new", seq);
    visible.fetch_max(seq + 1);
    tree.flush_active_memtable(0)?;
    let older_fragment = tree.current_version().l0().list_ids();
    let seq = seqno.next();
    tree.remove(*b"a", seq);
    visible.fetch_max(seq + 1);
    tree.flush_active_memtable(0)?;

    let strategy = Arc::new(Measured {
        strategy: Strategy {
            l0_threshold: 1,
            ..Default::default()
        },
        input_bytes: AtomicU64::default(),
    });
    assert!(tree.compact_with_report(strategy.clone(), 0)?.0);
    assert!(older_fragment
        .iter()
        .all(|id| !tree.current_version().l0().list_ids().contains(id)));
    assert!(tree.get(*b"a", u64::MAX)?.is_none());
    assert_eq!(
        tree.get(*b"z", u64::MAX)?.as_deref(),
        Some(b"new".as_slice())
    );
    for key in b'b'..b'z' {
        assert_eq!(
            tree.get([key], u64::MAX)?.as_deref(),
            Some(value.as_slice())
        );
    }
    assert_eq!(
        tree.get(*b"a", snapshot)?.as_deref(),
        Some(value.as_slice())
    );
    assert_eq!(
        tree.get(*b"z", snapshot)?.as_deref(),
        Some(value.as_slice())
    );
    assert!(
        strategy.input_bytes.load(Ordering::Relaxed) < 4 * (64 << 10),
        "one edge fragment must not select the intervening bottom SSTs"
    );
    Ok(())
}

#[test]
fn oldest_l0_merge_preserves_newer_values_deletes_and_snapshots() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let seqno = SequenceNumberCounter::default();
    let visible = SequenceNumberCounter::default();
    let tree = Config::new(dir.path(), seqno.clone(), visible.clone())
        .bounded_l0(true)
        .open()?;
    let seq = seqno.next();
    tree.insert("key", "old", seq);
    visible.fetch_max(seq + 1);
    tree.flush_active_memtable(0)?;
    let old_snapshot = visible.get();
    let seq = seqno.next();
    tree.remove("key", seq);
    visible.fetch_max(seq + 1);
    tree.flush_active_memtable(0)?;
    let deleted_snapshot = visible.get();
    let strategy = Arc::new(Strategy {
        l0_threshold: 1,
        ..Default::default()
    });
    assert!(tree.compact_with_report(strategy.clone(), 0)?.0);
    assert!(tree.get("key", u64::MAX)?.is_none());
    assert_eq!(
        tree.get("key", old_snapshot)?.as_deref(),
        Some(b"old".as_slice())
    );

    let seq = seqno.next();
    tree.insert("key", "new", seq);
    visible.fetch_max(seq + 1);
    tree.flush_active_memtable(0)?;
    for _ in 0..3 {
        tree.compact(strategy.clone(), 0)?;
        assert_eq!(
            tree.get("key", u64::MAX)?.as_deref(),
            Some(b"new".as_slice())
        );
        assert_eq!(
            tree.get("key", old_snapshot)?.as_deref(),
            Some(b"old".as_slice())
        );
        assert!(tree.get("key", deleted_snapshot)?.is_none());
    }
    drop(tree);
    let reopened = Config::new(dir.path(), seqno, visible)
        .bounded_l0(true)
        .open()?;
    assert_eq!(
        reopened.get("key", u64::MAX)?.as_deref(),
        Some(b"new".as_slice())
    );
    Ok(())
}

#[test]
fn leveled_empty_levels() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;

    let strategy = Arc::new(Strategy::default());
    tree.compact(strategy, 0)?;

    assert_eq!(0, tree.table_count());
    Ok(())
}

#[test]
fn leveled_l0_below_limit() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;

    for i in 0..3u8 {
        tree.insert([b'k', i].as_slice(), "v", 0);
        tree.flush_active_memtable(0)?;
    }

    let before = tree.table_count();
    assert_eq!(3, before);

    let strategy = Arc::new(Strategy::default());
    tree.compact(strategy, 0)?;

    assert_eq!(before, tree.table_count());

    Ok(())
}

#[test]
fn leveled_l0_reached_limit() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;

    for i in 0..4u8 {
        // NOTE: Tables need to overlap
        tree.insert("a", "v", 0);
        tree.insert([b'k', i].as_slice(), "v", 0);
        tree.insert("z", "v", 0);
        tree.flush_active_memtable(0)?;
    }

    assert_eq!(4, tree.table_count());

    let strategy = Arc::new(Strategy::default());
    tree.compact(strategy, 0)?;

    assert_eq!(1, tree.table_count());

    Ok(())
}

#[test]
fn leveled_l0_reached_limit_disjoint() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;

    for i in 0..4u8 {
        tree.insert([b'k', i].as_slice(), "v", 0);
        tree.flush_active_memtable(0)?;
    }

    assert_eq!(4, tree.table_count());

    let strategy = Arc::new(Strategy::default());
    tree.compact(strategy, 0)?;

    assert_eq!(4, tree.table_count());

    Ok(())
}

#[test]
fn leveled_l0_reached_limit_disjoint_l1() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;

    for i in 0..4 {
        // NOTE: Tables need to overlap
        tree.insert("a", "v", i);
        tree.insert("b", "v", i);
        tree.flush_active_memtable(0)?;
    }

    let fifo = Arc::new(Strategy::default());
    tree.compact(fifo, 0)?;

    assert_eq!(1, tree.table_count());

    for i in 0..4u8 {
        tree.insert([b'k', i].as_slice(), "v", 0);
        tree.flush_active_memtable(0)?;
    }

    assert_eq!(5, tree.table_count());

    let strategy = Arc::new(Strategy::default());
    tree.compact(strategy, 0)?;

    assert_eq!(5, tree.table_count());

    Ok(())
}

#[test]
#[expect(clippy::unwrap_used)]
fn leveled_sequential_inserts() -> crate::Result<()> {
    let dir = tempfile::tempdir()?;
    let tree = Config::new(
        dir.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .open()?;

    let strategy = Arc::new(Strategy {
        target_size: 1,
        ..Default::default()
    });

    let mut table_count = 0;

    for k in 0u64..100 {
        table_count += 1;

        tree.insert(k.to_be_bytes(), "", 0);
        tree.flush_active_memtable(0)?;

        assert_eq!(table_count, tree.table_count());
        tree.compact(strategy.clone(), 0)?;
        assert_eq!(table_count, tree.table_count());

        for idx in 1..=5 {
            assert_eq!(
                0,
                tree.current_version().level(idx).unwrap().len(),
                "no tables should be in intermediary level (L{idx})",
            );
        }
    }

    Ok(())
}
