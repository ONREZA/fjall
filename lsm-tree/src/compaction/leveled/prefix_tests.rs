#![expect(
    clippy::indexing_slicing,
    clippy::expect_used,
    reason = "Missing rows and poisoned fixture locks are test assertion failures"
)]

use super::*;
use crate::{iter_guard::IterGuard, AbstractTree, AnyTree, SequenceNumberCounter, Tree};
use rand::{rngs::StdRng, RngCore, SeedableRng};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn disk_bytes(table: &Table) -> u64 {
    table.path.metadata().expect("fixture SST exists").len()
}

fn installed_physical_output(before: &Version, after: &Version, installed: u64) {
    let on_disk = after
        .iter_tables()
        .filter(|table| before.get_table(table.id()).is_none())
        .map(disk_bytes)
        .sum::<u64>();
    assert_eq!(
        installed, on_disk,
        "installed counters match full SST lengths"
    );
}

fn verify(tree: &Tree, instant: u64, model: &Model) -> crate::Result<()> {
    let mut scan = tree.iter(instant, None);
    for (key, value) in model {
        assert_eq!(
            tree.get(key.as_slice(), instant)?.as_deref(),
            Some(value.as_slice())
        );
        let row = scan.next().expect("missing range row").into_inner()?;
        assert_eq!(row.0.as_ref(), key.as_slice());
        assert_eq!(row.1.as_ref(), value.as_slice());
    }
    assert!(scan.next().is_none(), "extra range row");
    Ok(())
}

fn verify_latest(tree: &Tree, model: &Model, original: &Model) -> crate::Result<()> {
    verify(tree, u64::MAX, model)?;
    for key in original.keys().filter(|key| !model.contains_key(*key)) {
        assert!(
            tree.get(key.as_slice(), u64::MAX)?.is_none(),
            "deleted point lookup"
        );
    }
    Ok(())
}

struct Fixture {
    directory: tempfile::TempDir,
    tree: Tree,
    seqno: SequenceNumberCounter,
    visible: SequenceNumberCounter,
    model: Model,
    original: Model,
    snapshot: u64,
}

impl Fixture {
    fn new(rows: u32, value_bytes: usize, table_target: u64) -> crate::Result<Self> {
        let directory = tempfile::tempdir()?;
        let seqno = SequenceNumberCounter::default();
        let visible = SequenceNumberCounter::default();
        let AnyTree::Standard(tree) = Config::new(directory.path(), seqno.clone(), visible.clone())
            .bounded_l0(true)
            .open()?
        else {
            unreachable!()
        };
        let mut value = vec![0u8; value_bytes];
        StdRng::seed_from_u64(0x51b7_1a0b).fill_bytes(&mut value);
        let mut model = Model::new();
        for key in 0..rows {
            let seq = seqno.next();
            tree.insert(key.to_be_bytes(), &value, seq);
            visible.fetch_max(seq + 1);
            model.insert(key.to_be_bytes().to_vec(), value.clone());
        }
        tree.flush_active_memtable(0)?;
        tree.major_compact(table_target, 0)?;
        let snapshot = visible.get();
        let original = model.clone();
        Ok(Self {
            directory,
            tree,
            seqno,
            visible,
            model,
            original,
            snapshot,
        })
    }

    fn insert(&mut self, key: u32, value: &[u8]) {
        let seq = self.seqno.next();
        self.tree.insert(key.to_be_bytes(), value, seq);
        self.visible.fetch_max(seq + 1);
        self.model
            .insert(key.to_be_bytes().to_vec(), value.to_vec());
    }

    fn remove(&mut self, key: u32, weak: bool) {
        let seq = self.seqno.next();
        if weak {
            self.tree.remove_weak(key.to_be_bytes(), seq);
        } else {
            self.tree.remove(key.to_be_bytes(), seq);
        }
        self.visible.fetch_max(seq + 1);
        self.model.remove(key.to_be_bytes().as_slice());
    }

    fn verify_snapshots(&self) -> crate::Result<()> {
        verify_latest(&self.tree, &self.model, &self.original)?;
        verify(&self.tree, self.snapshot, &self.original)
    }

    fn reopen(self) -> crate::Result<Self> {
        let Self {
            directory,
            tree,
            seqno,
            visible,
            model,
            original,
            snapshot,
        } = self;
        drop(tree);
        let AnyTree::Standard(reopened) =
            Config::new(directory.path(), seqno.clone(), visible.clone())
                .bounded_l0(true)
                .open()?
        else {
            unreachable!()
        };
        Ok(Self {
            directory,
            tree: reopened,
            seqno,
            visible,
            model,
            original,
            snapshot,
        })
    }

    fn verify_reopen(self) -> crate::Result<()> {
        let reopened = self.reopen()?;
        verify_latest(&reopened.tree, &reopened.model, &reopened.original)
    }
}

#[test]
fn overlapping_l0_prefix_bounds_installed_output() -> crate::Result<()> {
    for active_epoch in [false, true] {
        // Sparse edge updates keep nearly all of the 64MiB destination live.
        // Merging each small flush separately rewrites it 13 times at threshold4.
        let mut fixture = Fixture::new(1024, 64 << 10, 64 << 20)?;
        let base_bytes: u64 = fixture
            .tree
            .current_version()
            .iter_tables()
            .map(disk_bytes)
            .sum();
        let strategy = Arc::new(Strategy::default());
        let mut epoch = if active_epoch {
            Some(AnyTree::Standard(fixture.tree.clone()).begin_maintenance_epoch()?)
        } else {
            None
        };
        let mut output_bytes = 0;
        for batch in 0..16 {
            let value = format!("batch={batch}");
            fixture.insert(0, value.as_bytes());
            fixture.insert(1023, value.as_bytes());
            match batch % 4 {
                0 | 2 => fixture.insert(511, value.as_bytes()),
                _ => fixture.remove(511, false),
            }
            // Weak delete only the separately reserved, once-written base key.
            // Repeatedly overwritten keys require normal tombstones instead.
            if batch == 3 {
                fixture.remove(510, true);
            }
            fixture.tree.flush_active_memtable(0)?;
            let before = fixture.tree.current_version();
            let installed_before = fixture.tree.native_sst_io().ordinary_merge.installed_bytes;
            fixture.tree.compact_with_report(strategy.clone(), 0)?;
            let installed =
                fixture.tree.native_sst_io().ordinary_merge.installed_bytes - installed_before;
            installed_physical_output(&before, &fixture.tree.current_version(), installed);
            output_bytes += installed;
            fixture.verify_snapshots()?;
        }
        let ordinary_output_bytes = output_bytes;
        // Both cases discharge every captured interval, releasing the old
        // snapshot watermark only after all point/range snapshot checks.
        if epoch.is_none() {
            epoch = Some(AnyTree::Standard(fixture.tree.clone()).begin_maintenance_epoch()?);
        }
        let mut done = false;
        for _ in 0..128 {
            let before = fixture.tree.current_version();
            let installed_before = fixture.tree.native_sst_io().maintenance.installed_bytes;
            let step = epoch
                .as_mut()
                .expect("captured epoch")
                .step(fixture.visible.get(), 128 << 20)?;
            let installed =
                fixture.tree.native_sst_io().maintenance.installed_bytes - installed_before;
            installed_physical_output(&before, &fixture.tree.current_version(), installed);
            output_bytes += installed;
            if step.done {
                done = true;
                break;
            }
        }
        assert!(done, "captured epoch did not finish");
        drop(epoch);
        assert_eq!(fixture.tree.current_version().l0().table_count(), 0);
        verify_latest(&fixture.tree, &fixture.model, &fixture.original)?;
        fixture.verify_reopen()?;
        eprintln!(
            "l0 prefix: active_epoch={active_epoch} base_bytes={base_bytes} ordinary_output_bytes={ordinary_output_bytes} maintenance_output_bytes={} total_output_bytes={output_bytes}",
            output_bytes - ordinary_output_bytes
        );
        let limit = base_bytes * if active_epoch { 7 } else { 6 };
        assert!(
            output_bytes <= limit,
            "repeated destination rewrite: installed {output_bytes} bytes exceeds {limit} for {base_bytes}-byte base; active_epoch={active_epoch}"
        );
    }
    Ok(())
}

#[derive(Default, Clone, Copy)]
struct Selection {
    input_bytes: u64,
    input_tables: usize,
    source_tables: usize,
    destination_level: u8,
    whole_contiguous_l0: bool,
}

struct Measured {
    target_size: u64,
    selected: Mutex<Selection>,
}

impl CompactionStrategy for Measured {
    fn get_name(&self) -> &'static str {
        "MeasuredBoundedPrefix"
    }

    fn choose(&self, version: &Version, config: &Config, state: &CompactionState) -> Choice {
        let choice = Strategy::default()
            .with_table_target_size(self.target_size)
            .choose(version, config, state);
        let mut selected = Selection::default();
        if let Choice::Merge(input) | Choice::Move(input) = &choice {
            selected.destination_level = input.dest_level;
            selected.whole_contiguous_l0 = version
                .l0_merge_position(&input.table_ids.iter().copied().collect::<Vec<_>>())
                .is_some();
            let l0 = version.l0().list_ids();
            selected.input_tables = input.table_ids.len();
            selected.source_tables = input.table_ids.iter().filter(|id| l0.contains(id)).count();
            selected.input_bytes = input
                .table_ids
                .iter()
                .filter_map(|id| version.get_table(*id))
                .map(disk_bytes)
                .sum();
        }
        *self.selected.lock().expect("selection lock") = selected;
        choice
    }
}

#[test]
fn prefix_crossing_and_input_limits_preserve_reads() -> crate::Result<()> {
    for case in [
        "crossing",
        "crossing-promotion",
        "bytes",
        "tables",
        "oversize",
        "oversize-promotion",
    ] {
        let rows = match case {
            "bytes" => 48,
            "oversize" | "oversize-promotion" => 96,
            _ => 16,
        };
        let mut fixture = Fixture::new(rows, 4096, u64::MAX)?;
        let flushes = match case {
            "bytes" => 16,
            "tables" => 40,
            _ => 4,
        };
        for batch in 0..flushes {
            // The second crossing run is older than the later contained ones.
            // Skipping it instead of stopping makes point reads return stale
            // values while range scans still see the newer selected values.
            let edges = if case.starts_with("crossing") && batch != 1 {
                [4, 11]
            } else {
                [0, rows - 1]
            };
            let value = if case == "bytes" {
                vec![u8::try_from(batch).expect("small fixture batch"); 7000]
            } else if case.ends_with("-promotion") {
                vec![u8::try_from(batch).expect("small fixture batch"); 70 << 10]
            } else {
                format!("batch={batch}").into_bytes()
            };
            for (index, key) in edges.into_iter().enumerate() {
                // One large value per run makes pairs exceed the same-level
                // budget while one additional contained run still fits the
                // promotion budget: the crossing fence must do real work.
                let value = if case.ends_with("-promotion") && index == 1 {
                    &value[..1]
                } else {
                    value.as_slice()
                };
                fixture.insert(key, value);
            }
            fixture.tree.flush_active_memtable(0)?;
        }
        let measured = Arc::new(Measured {
            target_size: 128 << 10,
            selected: Mutex::default(),
        });
        let (committed, output) = fixture.tree.compact_with_report(measured.clone(), 0)?;
        assert!(committed && output > 0);
        let selected = *measured.selected.lock().expect("selection lock");
        if case.ends_with("-promotion") {
            assert_ne!(
                0, selected.destination_level,
                "exercise the promotion crossing fence"
            );
        }
        if case == "crossing-promotion" {
            let version = fixture.tree.current_version();
            // The unselected contained run is still live. Its addition would
            // fit the promotion cap, so source_count=1 is evidence of the
            // crossing fence rather than the byte guard.
            let smallest_remaining = version
                .l0()
                .iter()
                .flat_map(|run| run.iter())
                .map(disk_bytes)
                .min()
                .expect("remaining L0 runs");
            assert!(
                selected.input_bytes + smallest_remaining <= 256 << 10,
                "an additional run fits the physical promotion budget"
            );
        }
        if selected.destination_level == 0 {
            assert!(
                selected.whole_contiguous_l0,
                "same-level selection is a whole contiguous run interval"
            );
            assert_eq!(
                selected.input_tables, selected.source_tables,
                "same-level inputs contain no destination SSTs"
            );
            assert!(selected.source_tables >= 2, "never self-merge one run");
            assert!(
                selected.input_bytes <= 128 << 10,
                "same-level full physical budget"
            );
            assert!(selected.input_tables <= 32, "same-level SST fanin");
        } else {
            match case {
                "crossing" | "crossing-promotion" => assert_eq!(selected.source_tables, 1),
                "oversize" | "oversize-promotion" => {
                    assert!(selected.input_bytes > 256 << 10);
                    assert_eq!(
                        selected.source_tables, 1,
                        "oversized baseline input must not grow"
                    );
                }
                _ => {
                    assert!(
                        selected.input_bytes <= 256 << 10,
                        "physical source+destination limit"
                    );
                    assert!(selected.input_tables <= 32, "source+destination SST limit");
                    assert!(
                        selected.source_tables < flushes,
                        "some newer inputs must remain above"
                    );
                }
            }
        }
        fixture.verify_snapshots()?;
        drop(measured);
        fixture.verify_reopen()?;
    }
    Ok(())
}

#[test]
fn prefix_physical_input_limit_survives_reopen() -> crate::Result<()> {
    let mut outcomes = Vec::new();
    for reopen in [false, true] {
        let mut fixture = Fixture::new(16, 128, u64::MAX)?;
        for batch in 0..4 {
            let value = vec![u8::try_from(batch).expect("small fixture batch"); 128];
            for key in [0, 15] {
                fixture.insert(key, &value);
            }
            fixture.tree.flush_active_memtable(0)?;
        }
        if reopen {
            fixture = fixture.reopen()?;
        }
        let version = fixture.tree.current_version();
        let data_bytes = version.iter_tables().map(Table::file_size).sum::<u64>();
        let physical_bytes = version.iter_tables().map(disk_bytes).sum::<u64>();
        for table in version.iter_tables() {
            let full_size = disk_bytes(table);
            assert_eq!(
                table.physical_file_size(),
                full_size,
                "cached full SST size"
            );
            assert!(full_size > table.file_size(), "non-data SST overhead");
            if reopen {
                assert_eq!(
                    table.completed_file_bytes(),
                    None,
                    "recovery is not a writer receipt"
                );
            } else {
                assert_eq!(table.completed_file_bytes(), Some(full_size));
            }
        }
        // Data-only accounting admits all inputs, but their full file lengths
        // exceed this budget. The original seed plus destination still fit.
        let target_size = (data_bytes + physical_bytes) / 4;
        let limit = target_size * 2;
        let oldest = version.l0().iter().next_back().expect("oldest L0 run");
        let seed_bytes = oldest.iter().map(disk_bytes).sum::<u64>()
            + version
                .iter_tables()
                .filter(|table| !version.l0().list_ids().contains(&table.id()))
                .map(disk_bytes)
                .sum::<u64>();
        assert!(data_bytes <= limit && seed_bytes <= limit && physical_bytes > limit);
        let measured = Arc::new(Measured {
            target_size,
            selected: Mutex::default(),
        });
        let before_installed = fixture.tree.native_sst_io().ordinary_merge.installed_bytes;
        let (committed, _) = fixture.tree.compact_with_report(measured.clone(), 0)?;
        assert!(committed);
        let installed =
            fixture.tree.native_sst_io().ordinary_merge.installed_bytes - before_installed;
        installed_physical_output(&version, &fixture.tree.current_version(), installed);
        fixture.verify_snapshots()?;
        let selected = *measured.selected.lock().expect("selection lock");
        assert_ne!(
            0, selected.destination_level,
            "fresh/reopened physical cap guard exercises promotion"
        );
        drop(measured);
        fixture.verify_reopen()?;
        eprintln!(
            "physical cap: reopen={reopen} data_bytes={data_bytes} physical_bytes={physical_bytes} seed_bytes={seed_bytes} limit={limit} selected_bytes={} source_tables={}",
            selected.input_bytes, selected.source_tables
        );
        outcomes.push((reopen, selected.input_bytes, limit));
    }
    for (reopen, input, limit) in outcomes {
        assert!(
            input <= limit,
            "full physical SST input {input} exceeds {limit}; reopen={reopen}"
        );
    }
    Ok(())
}

// Sparse append-only 92-byte metric prefixes escape the oldest fixed L0 range.
const METRIC_NAMES: [[u8; 32]; 8] = [
    [
        68, 44, 212, 231, 251, 80, 87, 251, 42, 164, 217, 71, 243, 215, 238, 169, 149, 79, 22, 43,
        111, 243, 251, 107, 193, 162, 219, 52, 179, 50, 221, 108,
    ],
    [
        39, 171, 197, 209, 212, 153, 68, 234, 150, 132, 106, 27, 106, 148, 46, 160, 95, 252, 252,
        64, 163, 23, 251, 246, 230, 116, 0, 127, 240, 231, 161, 215,
    ],
    [
        42, 226, 198, 151, 76, 102, 175, 154, 75, 87, 164, 42, 177, 44, 19, 110, 46, 42, 135, 170,
        202, 128, 76, 80, 129, 8, 29, 46, 49, 186, 12, 213,
    ],
    [
        87, 155, 110, 58, 40, 196, 106, 202, 62, 179, 193, 167, 246, 228, 32, 158, 45, 34, 167, 1,
        200, 170, 158, 189, 28, 211, 201, 91, 84, 55, 51, 156,
    ],
    [
        65, 26, 172, 141, 195, 87, 97, 176, 67, 86, 97, 120, 103, 7, 103, 7, 216, 51, 109, 226,
        124, 106, 49, 217, 56, 169, 166, 188, 184, 18, 67, 191,
    ],
    [
        33, 74, 196, 244, 161, 192, 180, 14, 166, 224, 221, 8, 51, 121, 59, 144, 191, 242, 122,
        173, 95, 220, 226, 18, 172, 220, 189, 143, 86, 201, 154, 66,
    ],
    [
        248, 82, 152, 71, 26, 222, 148, 185, 113, 7, 69, 80, 163, 184, 225, 216, 250, 185, 18, 159,
        179, 0, 24, 169, 30, 7, 59, 49, 254, 36, 18, 115,
    ],
    [
        111, 75, 55, 218, 133, 182, 178, 55, 107, 98, 207, 186, 206, 88, 94, 110, 91, 82, 212, 109,
        91, 159, 48, 209, 178, 188, 153, 50, 197, 248, 20, 213,
    ],
];
const METRIC_SERIES: [[u8; 32]; 32] = [
    [
        135, 134, 236, 105, 237, 100, 173, 238, 155, 123, 38, 145, 228, 150, 188, 73, 139, 30, 181,
        184, 95, 142, 189, 77, 189, 7, 8, 16, 207, 50, 89, 3,
    ],
    [
        103, 164, 54, 29, 197, 249, 73, 202, 146, 98, 49, 220, 89, 236, 79, 168, 205, 22, 210, 168,
        225, 128, 130, 66, 10, 131, 69, 69, 214, 89, 62, 203,
    ],
    [
        148, 129, 157, 215, 89, 2, 22, 105, 154, 10, 59, 167, 180, 149, 225, 44, 231, 89, 209, 143,
        231, 234, 255, 224, 207, 151, 15, 248, 239, 193, 70, 209,
    ],
    [
        171, 203, 56, 217, 129, 62, 0, 60, 85, 164, 107, 237, 19, 100, 52, 223, 185, 236, 160, 251,
        142, 118, 22, 169, 170, 100, 156, 106, 107, 176, 0, 157,
    ],
    [
        90, 70, 246, 130, 88, 33, 126, 152, 236, 106, 218, 51, 180, 16, 233, 12, 152, 195, 202,
        232, 100, 70, 121, 123, 158, 164, 243, 26, 237, 163, 176, 5,
    ],
    [
        170, 38, 32, 91, 54, 245, 242, 58, 223, 73, 235, 4, 144, 117, 3, 92, 229, 99, 53, 38, 54,
        13, 203, 168, 42, 70, 248, 67, 197, 91, 125, 26,
    ],
    [
        182, 12, 194, 251, 197, 6, 96, 84, 50, 139, 87, 118, 83, 6, 232, 205, 127, 88, 77, 207,
        214, 16, 66, 62, 83, 220, 181, 127, 224, 118, 135, 161,
    ],
    [
        207, 243, 107, 15, 253, 187, 147, 87, 212, 154, 80, 202, 95, 113, 222, 15, 33, 231, 217,
        254, 1, 189, 238, 209, 48, 4, 159, 204, 48, 125, 19, 166,
    ],
    [
        138, 40, 237, 187, 237, 53, 106, 218, 234, 197, 98, 168, 41, 46, 246, 27, 157, 223, 99, 71,
        204, 112, 210, 55, 190, 153, 172, 39, 235, 232, 254, 50,
    ],
    [
        177, 93, 77, 252, 67, 14, 8, 28, 59, 75, 185, 29, 125, 134, 168, 230, 15, 248, 210, 175,
        77, 5, 62, 255, 155, 153, 116, 7, 205, 161, 86, 92,
    ],
    [
        211, 59, 19, 138, 25, 158, 202, 22, 212, 72, 3, 242, 49, 129, 171, 142, 40, 73, 24, 178,
        218, 66, 7, 217, 23, 93, 151, 51, 254, 240, 166, 150,
    ],
    [
        220, 98, 189, 241, 89, 224, 30, 113, 17, 85, 176, 70, 215, 214, 22, 150, 188, 185, 145,
        210, 160, 252, 252, 20, 225, 83, 238, 59, 19, 198, 170, 60,
    ],
    [
        78, 246, 34, 11, 233, 79, 253, 153, 9, 139, 79, 3, 166, 116, 53, 87, 158, 133, 162, 125,
        157, 197, 243, 252, 161, 121, 50, 174, 195, 49, 63, 142,
    ],
    [
        16, 115, 5, 7, 253, 76, 255, 63, 1, 157, 8, 126, 220, 250, 126, 151, 137, 226, 120, 20,
        181, 181, 84, 182, 58, 178, 81, 255, 214, 220, 122, 67,
    ],
    [
        232, 56, 128, 78, 236, 83, 248, 121, 37, 14, 130, 186, 115, 195, 116, 179, 99, 72, 237,
        137, 188, 19, 8, 160, 164, 130, 221, 111, 35, 169, 242, 202,
    ],
    [
        223, 49, 25, 219, 208, 0, 96, 17, 215, 62, 252, 160, 157, 82, 155, 225, 125, 47, 50, 72,
        144, 225, 214, 156, 182, 224, 252, 81, 241, 61, 184, 250,
    ],
    [
        99, 201, 201, 85, 38, 159, 104, 160, 61, 111, 199, 198, 201, 91, 188, 160, 51, 198, 80, 35,
        123, 246, 189, 104, 64, 143, 255, 126, 185, 172, 2, 250,
    ],
    [
        90, 12, 20, 229, 249, 25, 244, 109, 247, 33, 144, 171, 107, 235, 210, 97, 151, 241, 86, 83,
        246, 213, 227, 241, 105, 21, 46, 122, 53, 58, 181, 82,
    ],
    [
        191, 42, 61, 90, 58, 111, 39, 86, 72, 143, 239, 125, 240, 244, 9, 237, 214, 26, 146, 212,
        65, 110, 128, 123, 104, 127, 184, 222, 23, 188, 184, 93,
    ],
    [
        173, 93, 243, 3, 109, 35, 179, 92, 121, 59, 188, 142, 186, 45, 242, 132, 54, 119, 104, 90,
        253, 132, 232, 108, 234, 255, 153, 194, 251, 75, 139, 229,
    ],
    [
        200, 183, 62, 39, 99, 25, 0, 84, 107, 230, 15, 105, 34, 88, 65, 195, 139, 55, 119, 239,
        105, 254, 234, 141, 211, 145, 33, 151, 11, 110, 30, 219,
    ],
    [
        72, 207, 123, 225, 251, 201, 44, 18, 51, 59, 109, 73, 142, 197, 249, 201, 128, 118, 203,
        210, 226, 202, 116, 166, 230, 217, 33, 90, 8, 20, 65, 224,
    ],
    [
        129, 179, 121, 161, 108, 100, 21, 5, 195, 64, 75, 46, 62, 152, 114, 16, 169, 155, 31, 10,
        86, 54, 29, 50, 94, 233, 112, 72, 221, 142, 145, 241,
    ],
    [
        26, 75, 110, 120, 139, 203, 57, 150, 68, 159, 220, 68, 65, 89, 132, 141, 133, 5, 111, 15,
        220, 137, 227, 199, 209, 176, 93, 15, 54, 25, 195, 213,
    ],
    [
        158, 169, 19, 175, 88, 28, 112, 38, 216, 119, 109, 250, 177, 135, 166, 63, 194, 99, 177,
        51, 93, 17, 105, 80, 68, 89, 122, 68, 219, 133, 9, 109,
    ],
    [
        135, 181, 247, 157, 211, 42, 242, 196, 86, 48, 73, 208, 230, 132, 8, 167, 97, 65, 124, 202,
        87, 176, 45, 202, 235, 72, 46, 123, 69, 210, 125, 208,
    ],
    [
        209, 207, 35, 200, 7, 33, 151, 85, 111, 123, 8, 83, 18, 88, 71, 147, 190, 124, 44, 201, 48,
        183, 79, 24, 84, 16, 181, 165, 214, 68, 70, 146,
    ],
    [
        103, 55, 105, 147, 174, 199, 21, 216, 210, 215, 29, 71, 188, 9, 39, 43, 19, 103, 70, 169,
        36, 35, 66, 109, 38, 151, 116, 24, 55, 144, 61, 236,
    ],
    [
        73, 9, 189, 225, 90, 49, 189, 58, 55, 207, 185, 16, 228, 105, 69, 176, 45, 4, 32, 104, 96,
        71, 184, 17, 201, 67, 47, 213, 104, 189, 58, 182,
    ],
    [
        95, 44, 250, 198, 159, 205, 230, 50, 178, 154, 180, 168, 123, 113, 169, 134, 96, 114, 118,
        206, 253, 70, 158, 71, 45, 163, 47, 167, 208, 30, 146, 125,
    ],
    [
        67, 103, 74, 151, 14, 108, 197, 214, 246, 69, 92, 206, 66, 253, 210, 224, 200, 179, 129,
        62, 164, 164, 184, 11, 63, 8, 39, 255, 97, 137, 187, 36,
    ],
    [
        91, 159, 61, 29, 215, 87, 228, 149, 92, 236, 87, 172, 62, 33, 150, 50, 70, 211, 34, 93,
        246, 38, 234, 117, 18, 88, 28, 11, 148, 72, 154, 202,
    ],
];

fn metric_witness_key(
    series_order: bool,
    name: usize,
    series: usize,
    tick: u64,
    sequence: u64,
) -> Vec<u8> {
    let mut key = vec![0u8; 92];
    key[..8].copy_from_slice(&7u64.to_be_bytes());
    key[8..40].copy_from_slice(&METRIC_NAMES[name]);
    if series_order {
        key[40..72].copy_from_slice(&METRIC_SERIES[series]);
        key[72..80].copy_from_slice(&tick.to_be_bytes());
    } else {
        key[40..48].copy_from_slice(&tick.to_be_bytes());
        key[48..80].copy_from_slice(&METRIC_SERIES[series]);
    }
    key[80..88].copy_from_slice(&sequence.to_be_bytes());
    key[88..92].copy_from_slice(&((name * 32 + series) as u32).to_be_bytes());
    key
}

fn metric_witness_value(series_order: bool, tick: u64) -> Vec<u8> {
    if series_order {
        return Vec::new();
    }
    // IndexedPoint: fixed64(time_ns=5), fixed64(start_ns=1), double(value=9).
    let mut value = vec![41];
    value.extend_from_slice(&tick.to_le_bytes());
    value.push(9);
    value.extend_from_slice(&0u64.to_le_bytes());
    value.push(73);
    value.extend_from_slice(&(tick as f64).to_le_bytes());
    value
}

#[derive(Default, Clone, Copy)]
struct MetricWitnessChoice {
    kind: u8,
    l0_tables: usize,
    input_bytes: u64,
    destination_bytes: u64,
    destination_level: u8,
}
#[derive(Default)]
struct MetricWitnessStrategy(Mutex<MetricWitnessChoice>);
impl CompactionStrategy for MetricWitnessStrategy {
    fn get_name(&self) -> &'static str {
        "MeasuredActualMetricKeyBaseline"
    }
    fn choose(&self, version: &Version, config: &Config, state: &CompactionState) -> Choice {
        let choice = Strategy::default().choose(version, config, state);
        let mut observed = MetricWitnessChoice::default();
        if let Choice::Merge(input) | Choice::Move(input) = &choice {
            observed.kind = if matches!(&choice, Choice::Merge(_)) {
                1
            } else {
                2
            };
            observed.destination_level = input.dest_level;
            let l0 = version.l0().list_ids();
            for id in &input.table_ids {
                let bytes = disk_bytes(version.get_table(*id).expect("selected SST"));
                observed.input_bytes += bytes;
                if l0.contains(id) {
                    observed.l0_tables += 1;
                } else {
                    observed.destination_bytes += bytes;
                }
            }
        }
        *self.0.lock().expect("observation lock") = observed;
        choice
    }
}

#[test]
fn metric_key_sparse_prefix_rewrite_witness() -> crate::Result<()> {
    for series_order in [false, true] {
        for active_epoch in [false, true] {
            let directory = tempfile::tempdir()?;
            let seqno = SequenceNumberCounter::default();
            let visible = SequenceNumberCounter::default();
            let AnyTree::Standard(tree) =
                Config::new(directory.path(), seqno.clone(), visible.clone())
                    .bounded_l0(true)
                    .open()?
            else {
                unreachable!()
            };
            let mut model = Model::new();
            let mut input_bytes = 0u64;
            for tick in 0..512u64 {
                for name in 0..8 {
                    for series in 0..32 {
                        let seq = seqno.next();
                        let key = metric_witness_key(series_order, name, series, tick, seq);
                        let value = metric_witness_value(series_order, tick);
                        input_bytes += (key.len() + value.len()) as u64;
                        tree.insert(key.as_slice(), value.as_slice(), seq);
                        visible.fetch_max(seq + 1);
                        model.insert(key, value);
                    }
                }
            }
            tree.flush_active_memtable(0)?;
            tree.major_compact(64 << 20, 0)?;
            let base_bytes = tree
                .current_version()
                .iter_tables()
                .map(disk_bytes)
                .sum::<u64>();
            let base_io = tree.native_sst_io();
            let original = model.clone();
            let held_instant = visible.get();
            let strong = metric_witness_key(series_order, 3, 7, 100, 100 * 256 + 3 * 32 + 7);
            let weak = metric_witness_key(series_order, 4, 9, 100, 100 * 256 + 4 * 32 + 9);
            assert!(
                original.contains_key(&strong) && original.contains_key(&weak),
                "delete fixture must name existing once-written keys"
            );
            let mut epoch = if active_epoch {
                Some(AnyTree::Standard(tree.clone()).begin_maintenance_epoch()?)
            } else {
                None
            };
            let strategy = Arc::new(MetricWitnessStrategy::default());
            let mut new_input_bytes = 0u64;
            let mut l0_merge_choices = 0u64;
            let mut higher_merge_choices = 0u64;
            let mut move_choices = 0u64;
            let mut escape_single_source_choices = 0u64;
            for batch in 0..32u64 {
                let tick = 512 + batch;
                for name in 0..8 {
                    for series in 0..32 {
                        let seq = seqno.next();
                        let key = metric_witness_key(series_order, name, series, tick, seq);
                        let value = metric_witness_value(series_order, tick);
                        new_input_bytes += (key.len() + value.len()) as u64;
                        tree.insert(key.as_slice(), value.as_slice(), seq);
                        visible.fetch_max(seq + 1);
                        model.insert(key, value);
                    }
                }
                if batch == 3 || batch == 4 {
                    let key = if batch == 3 { &strong } else { &weak };
                    let seq = seqno.next();
                    if batch == 3 {
                        tree.remove(key.as_slice(), seq);
                    } else {
                        tree.remove_weak(key.as_slice(), seq);
                    }
                    visible.fetch_max(seq + 1);
                    new_input_bytes += key.len() as u64;
                    model.remove(key);
                }
                let before_flush = tree.current_version();
                let flush_before = tree.native_sst_io().flush;
                tree.flush_active_memtable(0)?;
                let flush_after = tree.native_sst_io().flush;
                let flushed = flush_after.installed_bytes - flush_before.installed_bytes;
                installed_physical_output(&before_flush, &tree.current_version(), flushed);
                assert_eq!(
                    flush_after.created_bytes - flush_before.created_bytes,
                    flushed
                );
                let before = tree.current_version();
                let ordinary_before = tree.native_sst_io().ordinary_merge;
                tree.compact_with_report(strategy.clone(), 0)?;
                let ordinary_after = tree.native_sst_io().ordinary_merge;
                let installed = ordinary_after.installed_bytes - ordinary_before.installed_bytes;
                installed_physical_output(&before, &tree.current_version(), installed);
                assert_eq!(
                    ordinary_after.created_bytes - ordinary_before.created_bytes,
                    installed
                );
                let choice = *strategy.0.lock().expect("observation lock");
                if choice.kind == 1 {
                    if choice.l0_tables > 0 {
                        l0_merge_choices += 1;
                    } else {
                        higher_merge_choices += 1;
                    }
                    if choice.l0_tables == 1
                        && choice.destination_bytes > 0
                        && before.l0().run_count() > 1
                    {
                        escape_single_source_choices += 1;
                    }
                } else if choice.kind == 2 {
                    move_choices += 1;
                }
                eprintln!("\nMETRIC_EVENT {{\"series_order\":{series_order},\"active_epoch\":{active_epoch},\"batch\":{batch},\"kind\":{},\"source_l0_tables\":{},\"input_sst_bytes\":{},\"destination_sst_bytes\":{},\"destination_level\":{},\"flush_bytes\":{flushed},\"ordinary_output_bytes\":{installed}}}",choice.kind,choice.l0_tables,choice.input_bytes,choice.destination_bytes,choice.destination_level);
                verify_latest(&tree, &model, &original)?;
                verify(&tree, held_instant, &original)?;
            }
            let loaded_io = tree.native_sst_io();
            // A pre-load epoch excludes later outside-cut intervals. Discharge
            // that obligation, then capture the same post-load final drain in
            // every arm instead of pretending the earlier epoch covers new keys.
            if let Some(initial) = epoch.as_mut() {
                let mut initial_done = false;
                for _ in 0..128 {
                    let before = tree.current_version();
                    let before_io = tree.native_sst_io().maintenance;
                    let step = initial.step(visible.get(), 128 << 20)?;
                    let after_io = tree.native_sst_io().maintenance;
                    let installed = after_io.installed_bytes - before_io.installed_bytes;
                    installed_physical_output(&before, &tree.current_version(), installed);
                    assert_eq!(after_io.created_bytes - before_io.created_bytes, installed);
                    if step.done {
                        initial_done = true;
                        break;
                    }
                }
                assert!(initial_done, "initial captured obligation did not finish");
            }
            drop(epoch);
            let before_final_drain = tree.native_sst_io();
            let initial_epoch_output = before_final_drain.maintenance.installed_bytes
                - loaded_io.maintenance.installed_bytes;
            let mut epoch = Some(AnyTree::Standard(tree.clone()).begin_maintenance_epoch()?);
            let mut done = false;
            let mut drain_steps = 0;
            for _ in 0..128 {
                let before = tree.current_version();
                let maintenance_before = tree.native_sst_io().maintenance;
                let step = epoch
                    .as_mut()
                    .expect("captured final drain")
                    .step(visible.get(), 128 << 20)?;
                let maintenance_after = tree.native_sst_io().maintenance;
                let installed =
                    maintenance_after.installed_bytes - maintenance_before.installed_bytes;
                installed_physical_output(&before, &tree.current_version(), installed);
                assert_eq!(
                    maintenance_after.created_bytes - maintenance_before.created_bytes,
                    installed
                );
                drain_steps += 1;
                if step.done {
                    done = true;
                    break;
                }
            }
            assert!(done, "identical finite final drain did not finish");
            drop(epoch);
            assert_eq!(tree.current_version().l0().table_count(), 0);
            verify_latest(&tree, &model, &original)?;
            let final_io = tree.native_sst_io();
            let final_bytes = tree
                .current_version()
                .iter_tables()
                .map(disk_bytes)
                .sum::<u64>();
            let ordinary_output =
                loaded_io.ordinary_merge.installed_bytes - base_io.ordinary_merge.installed_bytes;
            let flush_output = loaded_io.flush.installed_bytes - base_io.flush.installed_bytes;
            let drain_output = final_io.maintenance.installed_bytes
                - before_final_drain.maintenance.installed_bytes;
            let flush_files = loaded_io.flush.installed_files - base_io.flush.installed_files;
            let ordinary_files =
                loaded_io.ordinary_merge.installed_files - base_io.ordinary_merge.installed_files;
            drop(strategy);
            drop(tree);
            let AnyTree::Standard(reopened) =
                Config::new(directory.path(), seqno.clone(), visible.clone())
                    .bounded_l0(true)
                    .open()?
            else {
                unreachable!()
            };
            verify_latest(&reopened, &model, &original)?;
            eprintln!("METRIC_WITNESS {{\"series_order\":{series_order},\"active_epoch\":{active_epoch},\"history_rows\":{},\"history_input_bytes\":{input_bytes},\"base_physical_bytes\":{base_bytes},\"new_input_bytes\":{new_input_bytes},\"flush_physical_bytes\":{flush_output},\"flush_files\":{flush_files},\"ordinary_output_bytes\":{ordinary_output},\"ordinary_files\":{ordinary_files},\"initial_epoch_output_bytes\":{initial_epoch_output},\"drain_output_bytes\":{drain_output},\"drain_steps\":{drain_steps},\"final_physical_bytes\":{final_bytes},\"l0_merge_choices\":{l0_merge_choices},\"higher_merge_choices\":{higher_merge_choices},\"move_choices\":{move_choices},\"single_source_old_overlap_choices\":{escape_single_source_choices},\"point_range_snapshot_delete_reopen\":true}}", original.len());
        }
    }
    Ok(())
}
