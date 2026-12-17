use super::*;

/// Merge comparable complete adjacent runs before a costly promotion. The
/// largest selected input is at most twice the other inputs together, avoiding
/// repeated large-input rewrites for tiny appends. Compression and tombstone
/// reclamation can shrink output: this is an input-cost bound, not output growth.
/// The input byte budget includes SST footers; a single run is never rewritten.
pub(super) fn pick_l0_coalesce(
    version: &Version,
    hidden: &HiddenSet,
    target_size: u64,
    avoided_destination_bytes: u64,
) -> Option<CompactionInput> {
    let runs = version.l0().iter().collect::<Vec<_>>();
    let mut best: Option<(u64, HashSet<TableId>)> = None;
    for start in 0..runs.len() {
        let mut bytes = 0u64;
        let mut largest = 0u64;
        let mut ids = HashSet::default();
        for (offset, run) in runs.iter().skip(start).enumerate() {
            if hidden.is_blocked(run.iter().map(Table::id)) {
                break;
            }
            let run_bytes = run.iter().map(Table::physical_file_size).sum::<u64>();
            bytes = bytes.saturating_add(run_bytes);
            largest = largest.max(run_bytes);
            ids.extend(run.iter().map(Table::id));
            if bytes > target_size || ids.len() > 32 {
                break;
            }
            if offset == 0 || largest > bytes.saturating_sub(largest).saturating_mul(2) {
                continue;
            }
            if bytes < avoided_destination_bytes
                && best.as_ref().is_none_or(|(cost, _)| bytes < *cost)
            {
                best = Some((bytes, ids.clone()));
            }
        }
    }
    best.map(|(_, table_ids)| CompactionInput {
        table_ids,
        dest_level: 0,
        canonical_level: 0,
        target_size,
    })
}

#[cfg(test)]
#[expect(
    clippy::unwrap_used,
    clippy::indexing_slicing,
    reason = "Fixture files, selected groups and verified two-run indexing are assertion failures"
)]
mod tests {
    use super::*;
    use crate::{AbstractTree, AnyTree, SequenceNumberCounter};
    use std::sync::Arc;

    fn two_runs(a: usize, b: usize) -> crate::Result<(tempfile::TempDir, AnyTree)> {
        let directory = tempfile::tempdir()?;
        let sequence = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let tree = Config::new(directory.path(), sequence.clone(), visible.clone()).open()?;
        for bytes in [a, b] {
            let seqno = sequence.next();
            tree.insert("key", vec![0x55; bytes], seqno);
            visible.fetch_max(seqno + 1);
            tree.flush_active_memtable(0)?;
        }
        Ok((directory, tree))
    }

    #[test]
    fn coalescing_observes_full_physical_budget_and_comparable_runs() -> crate::Result<()> {
        let (_directory, tree) = two_runs(8192, 8193)?;
        let version = tree.current_version();
        let bytes = version
            .l0()
            .iter()
            .map(|run| {
                run.iter()
                    .map(|table| table.path.metadata().unwrap().len())
                    .sum::<u64>()
            })
            .collect::<Vec<_>>();
        assert_eq!(2, bytes.len());
        assert_eq!(
            1,
            bytes[0].abs_diff(bytes[1]),
            "near-equal physical runs differ by one byte"
        );
        let physical = bytes.iter().sum::<u64>();
        let hidden = HiddenSet::default();
        assert!(pick_l0_coalesce(&version, &hidden, physical - 1, u64::MAX).is_none());
        assert!(
            pick_l0_coalesce(&version, &hidden, physical, physical).is_none(),
            "do not coalesce when its input cost equals avoided destination"
        );
        let input = pick_l0_coalesce(&version, &hidden, physical, physical + 1).unwrap();
        assert_eq!(0, input.dest_level);
        assert_eq!(2, input.table_ids.len());
        let mut blocked = HiddenSet::default();
        blocked.hide(input.table_ids.iter().copied().take(1));
        assert!(pick_l0_coalesce(&version, &blocked, physical, u64::MAX).is_none());

        let (_directory, giant_tiny) = two_runs(96 << 10, 1024)?;
        let version = giant_tiny.current_version();
        assert!(
            pick_l0_coalesce(&version, &hidden, 128 << 10, u64::MAX).is_none(),
            "avoid rewriting a growing large run for one tiny append"
        );
        Ok(())
    }

    #[test]
    fn coalescing_never_selects_partial_runs_to_evade_fanin() -> crate::Result<()> {
        let directory = tempfile::tempdir()?;
        let seq = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let tree = Config::new(directory.path(), seq.clone(), visible.clone()).open()?;
        for key in 0u32..33 {
            let next = seq.next();
            tree.insert(key.to_be_bytes(), vec![0x55; 65536], next);
            visible.fetch_max(next + 1);
        }
        tree.flush_active_memtable(0)?;
        tree.major_compact(1, 0)?;
        tree.compact_with_report(Arc::new(crate::compaction::movedown::Strategy(6, 0)), 0)?;
        assert_eq!(33, tree.current_version().l0().table_count());
        let next = seq.next();
        tree.insert(0u32.to_be_bytes(), [0x77; 32], next);
        visible.fetch_max(next + 1);
        tree.flush_active_memtable(0)?;
        assert_eq!(2, tree.current_version().l0().run_count());
        let full_input = tree
            .current_version()
            .l0()
            .iter()
            .flat_map(|run| run.iter())
            .map(|table| table.path.metadata().unwrap().len())
            .sum::<u64>();
        assert!(
            full_input < 8 << 20,
            "fanin refusal is independent of the byte cap"
        );
        assert!(
            pick_l0_coalesce(
                &tree.current_version(),
                &HiddenSet::default(),
                8 << 20,
                u64::MAX
            )
            .is_none(),
            "full run interval exceeds 32 SST input cap"
        );
        Ok(())
    }
}
