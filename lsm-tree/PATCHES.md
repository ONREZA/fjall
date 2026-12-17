# LSM tree extensions

This directory tracks [lsm-tree upstream](https://github.com/fjall-rs/lsm-tree)
under its MIT or Apache-2.0 licenses. See the [fork workflow](../PATCHES.md)
for subtree updates and separate test commands.

`compaction::maintenance` is an ephemeral one-choice strategy for Fjall idle
reclamation. It first takes a native Leveled choice at L0 or at an
overfull level. Otherwise it selects one source SST in a disjoint upper run
and all overlapping tables in the next run, or one last-level SST for an
in-place rewrite. Empty-overlap moves reuse native manifest movement. Input
bytes are a preferred target, not a hard cap: one safe closure may exceed it.
No persistent compaction configuration, on-disk format, native MVCC filter,
or compaction stream semantics change.

`Tree::compact_with_report` and `AnyTree::compact_with_report` expose a commit
report for one native call. The report is set only after this call installs its
own manifest update. `DoNothing`, hidden-table conflicts, and stale input
declines remain uncommitted even if another worker changes the version.
Existing `compact()->Result<()>` behavior is unchanged. The report counts new
SST bytes from the compactor's own created-table handles after its manifest
commit; a trivial move writes zero bytes. It does not scan the entire table
manifest to attribute output.

The native `SuperVersions::maintenance_bounded` and tree wrapper retire a
bounded number of obsolete predecessor manifests without a compaction. The
caller supplies Fjall's oldest live snapshot instant, sampled under its own
lock, while compaction still receives Fjall's safe MVCC watermark. Version
lookup keeps its strict-before-instant rule, and no table or manifest format
changes. The bridge scans at most the next predecessor per retirement step;
it does not scan retained SSTs for accounting.

`in_place_bottom_merge_respects_mvcc_and_reclaims_without_writes` proves that
one bottom-level rewrite preserves a held snapshot, then removes retired data
after the GC watermark advances without another write. The existing stale
move and stale merge tests now assert the commit report stays false when the
native worker declines. `compaction_report_excludes_concurrent_flush_output`
forces another SST flush while a merge is running and checks that output bytes
name only the selected merge's result. Fjall's maintenance tests cover the
public bridge.
On upstream upgrade, compare these exact contracts before removing the patch.

`SuperVersions` exposes sealed memtable ID capture and membership checks for
Fjall's finite flush barrier. Both observe the latest native version;
`register_tables` already installs output SSTs and removes flushed IDs in one
manifest transition, including empty output. No disk format changes are needed.

With `Config::bounded_l0(true)`, the Leveled L0 merge picker consumes one SST from the oldest overlapping run
and its destination overlaps. It chooses the lowest allocated table ID within
that run because disjoint newly flushed tables may share it; fresh lower keys
must not take priority forever. Newer overlapping L0 runs remain above the
destination, preserving value/tombstone precedence. Trivial moves of disjoint
tables retain their existing fast paths. This prevents two distant fragments
from selecting the intervening bottom tables merely because they share L0;
it does not bound a single wide SST's overlap. The fragment regression measures
selected bytes and verifies values and old snapshots; the ordering regression
also checks a newer deletion, overwrite, and reopen.

`partition_table` copies every internal entry from one SST into fragments at
inclusive user-key cuts, preserving same-key version groups and blob links.
It replaces the source in the same run position, so rewriting an older L0
table cannot move it ahead of a newer value or deletion. The receipt is issued
only after its own manifest installation; a source removed concurrently is
declined. This operation does not perform MVCC collection.

`VersionGcHorizon` captures predecessor manifest IDs without retaining their
table handles. Collection keeps native strict-before-snapshot semantics and
does not wait for manifests installed after capture. The native regression
holds a predecessor with a snapshot, releases it, and completes the captured
obligation while a later snapshot still protects newer manifests.

`MaintenanceEpoch` freezes originally occupied key intervals and temporary SST
cut keys under native flush/compaction barriers. Its caller installs the finite
flush horizon first. Built-in flush, compaction, ingest and partition writers
honor the cuts; precreated bulk writers validate their finished SSTs before
publication. A raw partition step handles original crossing tables. Each fixed
interval conservatively merges its current tables at all levels into the bottom
level unless a sufficient clean certificate is established under the current
version and compaction-state locks: there are no crossing or hidden inputs,
exactly one physical SST occupies the interval, that SST is already at the bottom,
and its exact `key_count` equals `item_count` with no normal or weak tombstones.
Its actual data/index codecs must also match the configured bottom policies.
This exception applies only to a Standard tree without KV separation or a custom
compaction filter. Multiple tables, old versions, deletion markers, blob work and
filter work retain the conservative path. The reader loads the existing on-disk
`key_count` property; no format or state-owner change is introduced.

A certified `DoNothing` advances the finite interval cursor with zero selected
input and installed output bytes. Its receipt remains uncommitted because it
installs no manifest update. Generation validation, the pre-target flush barrier,
native MVCC watermark, snapshot/version/file cleanup horizons and Fjall's final
`SyncAll` debt discharge remain required.

Fresh writes do not extend the interval list, and a committed empty result is
valid progress. Drop releases the policy, while clear invalidates it under the
version lock. Existing merge and partition membership rechecks prevent stale
inputs from being installed after clear. An unknown crossing SST is an error.

Removed tables and blobs register cleanup tickets at their committed removal,
before final reader release. Their final Drop records unlink success/failure;
the finite reclaimer retries failed unlink and batches directory fsync. Its
cursor inspects bounded ticket batches and excludes future tickets. Ordinary
compaction also drains ready tickets without extending captured cutoffs.
`ReclamationHorizon` captures matching manifest and file cutoffs after fencing
prior compactions. Completion certifies pathname removal; filesystem blocks
are a separate measurement. Clear invalidates an active epoch and does not
participate in this file-removal certificate. Postcommit manifest GC failure
keeps the installed compaction receipt and cannot skip removed-file marking.

Behavioral checks cover ongoing flushes during a finite pass, cross-cut bulk
ingest rejection, current/snapshot/reopen readback, a reader retaining files
after manifest retirement, real unlink failure/retry, and future-ticket
exclusion. The clean-interval regression observes zero I/O and exact old/new
values after reopen; it fails with the original unconditional rewrite. Further
checks require conservative work for dirty versions, overlapping tables and
normal/weak deletions, execute custom filters, preserve blob behavior and require
a non-bottom table to reach the bottom before certification. These local checks do not establish
network-volume throughput or an upper bound on one interval's I/O. On upstream
upgrade, recheck exact user-key/item counts and marker semantics, lock coverage,
native receipt attribution and the finite cleanup/debt guarantees before
removing or adapting this certificate.

`Config::table_partition_prefix_len` is a physical SST writer policy; zero is
unchanged behavior, and a shorter key uses its whole key as its prefix. Flush,
merge, raw partition and standard/blob bulk ingestion split at prefix changes
without separating same-key versions. The existing byte target still applies
inside each prefix. This changes neither SST/manifest encoding nor MVCC or
compaction-filter/blob collection semantics. Blob payload files keep their
native layout; the prefix fence applies to their index SSTs.

Finite epochs coalesce byte anchors only within one prefix and capture compact
exclusive prefix-start fences together with inclusive byte-group endpoints.
The typed boundaries prevent a later suffix beyond the captured maximum from
entering the next prefix's occupied interval. All native writers observe both
boundary kinds while an epoch is active. Existing mixed-prefix SSTs are captured
as original crossings and raw-partitioned before the normal interval merge;
that partition copies every version without GC. Later writes cannot extend the
captured interval list. Public raw partition keys retain inclusive semantics.

A clean upper singleton now uses the existing native manifest move to the bottom
instead of an identical SST rewrite. It has the same Standard/no-filter/no-KV
separation, one-version/no-marker/no-overlap/no-hidden-input guards as the clean
bottom certificate. Both shortcuts also require the SST's actual data and index
codecs to match the configured bottom codecs; otherwise the native merge applies
the required conversion before certification. This avoids retaining an
uncompressed L0 file indefinitely through a manifest-only move. A move has its own committed receipt, zero output bytes and
unchanged SST counters; selected input bytes still report its SST scheduling
charge. Manifest/version/file cleanup and durable owner debt discharge remain
separate obligations. Tiny disjoint SSTs within one prefix still coalesce.

Behavioral regressions cover standard/blob flush, merge, ingest and raw
partition, exact keys at exclusive prefix boundaries, same-key versions,
snapshot/current/reopen readback, legacy mixed-SST repacking, ongoing suffix
flushes during a finite epoch, same-prefix coalescing and zero-I/O movement of a
new prefix. They do not qualify the production disk/time/fragmentation tradeoff
of a chosen prefix length. The native Config is supplied at open, as are other
physical writer policies; Fjall persists and restores the creation option.

Maintenance input/output receipts now use the already-cached full immutable SST
length (`physical_file_size`), including index/filter/metadata/trailer bytes.
Previously these APIs promised physical byte attribution but returned only
persisted compressed data-block `file_size`, undercounting SST overhead. This
covers finite/ephemeral selection, raw partition receipts and standard/blob
compaction output reports; ordinary strategy sizing and byte-group geometry
still use their original data-block charge. No SST encoding or counter changes.
The matched expiry regression checks receipts and created/installed counters
against filesystem lengths, preserves the cold SST identity, and requires zero
created SST bytes for isolated expiry. The concurrent-flush report regression
still excludes another operation's output using exact physical parity.

The codec regression reproduces the previous clean-singleton move retaining a
623,976-byte uncompressed SST instead of the 39,206-byte canonical bottom result
on its bounded synthetic fixture. It checks actual filesystem bytes against a
normal bottom rewrite, tests data and index compression separately, and verifies
snapshot/current/reopen values. These numbers describe this fixture only.

A bounded matched WAL-family witness uses immutable binary `p` + big-endian
sequence keys, `published`/`clock`/`floor` watermarks and `C/F/`/`C/R/` scope
churn. Four identical update waves created 8,703,265 maintenance SST bytes without
partitioning and 72,376 with prefix3 on its 2 MiB synthetic catalog. Every
retained publication SST kept its identity in the partitioned arm, and exact
full scans matched the model after every wave and reopen. This isolates the
WAL-family rewrite mechanism; it does not qualify production throughput or the
small-SST overhead at high endpoint/prefix cardinality.

`Config::table_target_size` supplies a nominal SST output target to standard and
blob-index flushes, bulk ingestion and finite maintenance; its default remains
64 MiB. Ordinary compaction still uses the selected strategy's target. The
strategy trait exposes that target and supports an optional clone with a new
target; Leveled preserves all other settings in its clone. Fjall binds these
policies to the same effective value before native open. Explicit native major
compaction and test-only epoch geometry arguments retain their own targets.
There is no SST/manifest format change or memtable sizing change. Block buffering
and same-key version groups may exceed the nominal target. Clean oversized
legacy singletons retain their zero-I/O certificate/move; an actual dirty merge
adopts the new geometry, after which later epochs use those smaller anchors.
