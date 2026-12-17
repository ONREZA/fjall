//! Ephemeral attribution of completed SST files, independent of manifest accounting.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Clone, Copy)]
pub enum SstIoKind {
    Flush,
    OrdinaryMerge,
    Maintenance,
}

/// Completed physical SST files created and installed by one native operation kind.
/// Includes index, filter, metadata and trailer bytes; excludes partial failed
/// files, direct ingestion, blob files, journals, manifests and filesystem allocation overhead.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SstOutputSnapshot {
    /// Number of fully completed SST files.
    pub created_files: u64,
    /// Full byte lengths of completed SST files.
    pub created_bytes: u64,
    /// Completed SST files included by a successful manifest commit.
    pub installed_files: u64,
    /// Full byte lengths of those installed SST files.
    pub installed_bytes: u64,
}

/// Non-atomic counters since this tree was opened. They are never persisted.
/// Flushes requested by maintenance remain flushes; maintenance counts only
/// its interval merges and physical partitions. These values overlap existing
/// maintenance receipts and must not be added to those receipts.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SstIoSnapshot {
    /// Memtable flush output, including flushes requested by maintenance.
    pub flush: SstOutputSnapshot,
    /// Ordinary native merges; manifest-only moves and drops produce no SSTs.
    pub ordinary_merge: SstOutputSnapshot,
    /// Finite maintenance interval merges and physical partitions.
    pub maintenance: SstOutputSnapshot,
}

/// Counter-only read handle. Retaining it does not retain trees, files, workers
/// or database locks. Its final values survive closing the originating tree;
/// another open creates an independent set of counters.
#[doc(hidden)]
#[derive(Clone)]
pub struct SstIoReader(std::sync::Arc<SstIoCounters>);

impl SstIoReader {
    pub(crate) fn new(counters: std::sync::Arc<SstIoCounters>) -> Self {
        Self(counters)
    }

    /// Non-atomic counters from the originating tree incarnation.
    #[must_use]
    pub fn snapshot(&self) -> SstIoSnapshot {
        self.0.snapshot()
    }
}

#[derive(Default)]
struct OutputCounters {
    created_files: AtomicU64,
    created_bytes: AtomicU64,
    installed_files: AtomicU64,
    installed_bytes: AtomicU64,
}

impl OutputCounters {
    fn snapshot(&self) -> SstOutputSnapshot {
        SstOutputSnapshot {
            created_files: self.created_files.load(Relaxed),
            created_bytes: self.created_bytes.load(Relaxed),
            installed_files: self.installed_files.load(Relaxed),
            installed_bytes: self.installed_bytes.load(Relaxed),
        }
    }
}

#[derive(Default)]
pub struct SstIoCounters {
    flush: OutputCounters,
    ordinary_merge: OutputCounters,
    maintenance: OutputCounters,
}

impl SstIoCounters {
    fn output(&self, kind: SstIoKind) -> &OutputCounters {
        match kind {
            SstIoKind::Flush => &self.flush,
            SstIoKind::OrdinaryMerge => &self.ordinary_merge,
            SstIoKind::Maintenance => &self.maintenance,
        }
    }

    pub(crate) fn created(&self, kind: SstIoKind, bytes: u64) {
        let output = self.output(kind);
        output.created_files.fetch_add(1, Relaxed);
        output.created_bytes.fetch_add(bytes, Relaxed);
    }

    pub(crate) fn installed(&self, kind: SstIoKind, tables: &[crate::Table]) {
        // Only fresh writer receipts participate. Recovered or moved SSTs do
        // not represent output created by this tree incarnation.
        let (files, bytes) = tables
            .iter()
            .filter_map(crate::Table::completed_file_bytes)
            .fold((0, 0), |(files, bytes), size| (files + 1, bytes + size));
        let output = self.output(kind);
        output.installed_files.fetch_add(files, Relaxed);
        output.installed_bytes.fetch_add(bytes, Relaxed);
    }

    pub(crate) fn snapshot(&self) -> SstIoSnapshot {
        SstIoSnapshot {
            flush: self.flush.snapshot(),
            ordinary_merge: self.ordinary_merge.snapshot(),
            maintenance: self.maintenance.snapshot(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        table::multi_writer::MultiWriter, AbstractTree, Config, InternalValue,
        SequenceNumberCounter,
    };

    #[test]
    fn completed_rotated_output_is_visible_without_manifest_installation() -> crate::Result<()> {
        let folder = crate::get_tmp_folder();
        let crate::AnyTree::Standard(tree) =
            Config::new(&folder, Default::default(), Default::default()).open()?
        else {
            unreachable!("default tree is standard")
        };
        let mut writer = MultiWriter::new(
            folder.path().join("tables"),
            SequenceNumberCounter::new(100),
            1,
            0,
        )?
        .use_sst_io(tree.sst_io.clone(), SstIoKind::OrdinaryMerge)
        .split_after_keys(vec!["a".into()]);
        writer.write(InternalValue::from_components(
            "a",
            "one",
            0,
            crate::ValueType::Value,
        ))?;
        writer.write(InternalValue::from_components(
            "b",
            "two",
            1,
            crate::ValueType::Value,
        ))?;
        let snapshot = tree.native_sst_io();
        assert_eq!(1, snapshot.ordinary_merge.created_files);
        assert_eq!(
            std::fs::metadata(folder.path().join("tables/100"))?.len(),
            snapshot.ordinary_merge.created_bytes
        );
        assert_eq!(0, snapshot.ordinary_merge.installed_files);
        assert_eq!(0, snapshot.ordinary_merge.installed_bytes);
        assert_eq!(0, tree.table_count());
        // Simulate the rest of an operation being abandoned. The unfinished SST
        // is excluded, but the previously completed rotated SST remains counted.
        drop(writer);
        assert_eq!(snapshot, tree.native_sst_io());
        drop(tree);
        let reopened = Config::new(&folder, Default::default(), Default::default()).open()?;
        assert_eq!(crate::SstIoSnapshot::default(), reopened.native_sst_io());
        Ok(())
    }
}
