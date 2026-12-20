# ONREZA Fjall

`main` tracks [Fjall upstream](https://github.com/fjall-rs/fjall) by fast-forward.
`onreza` carries the shared changes. Merge upstream into this branch without
rewriting published commits. Consumers pin a reviewed full commit ID from
`onreza` in Cargo.toml and commit Cargo.lock.

The [LSM tree](lsm-tree/PATCHES.md) is a squashed subtree. Its path dependency
keeps both libraries on the same Git revision. For direct use, prefer Fjall
re-exports or pin the same repository and commit to avoid distinct Rust types.
Update the two upstream sources independently and resolve conflicts on a
working branch based on `onreza`.

```sh
git fetch https://github.com/fjall-rs/fjall.git main
git merge FETCH_HEAD
git subtree pull --prefix=lsm-tree https://github.com/fjall-rs/lsm-tree.git main --squash
cargo test --lib --tests --features lz4,bytes_1,metrics
cargo test --doc
cargo test --no-default-features --lib
cargo test --manifest-path lsm-tree/Cargo.toml --lib --tests --features lz4,bytes_1,metrics
```

## Visibility and durability

The fork retains metadata version reclamation for [#334](https://github.com/fjall-rs/fjall/issues/334).
The snapshot tracker caps visibility and GC at the in-flight journal sequence.
Compaction publishing a higher version cannot expose a partial batch. Point
reads pin a committed view per call. Use a single database snapshot across
calls that must observe the same view.

Before sealing a memtable, flush and ingestion synchronize the journal under
the writer lock. A later rotation cannot expose buffered cross-keyspace writes
to a concurrent flusher. Rotation failure stops writes while the journal lock
is still held. Process exit tests discard buffered bytes without running
destructors. They do not simulate device or power failure.

## Scheduling and maintenance

The default Leveled strategy retains upstream whole-L0 selection.
`Database::builder(path).bounded_l0(true)` enables incremental L0 selection
for this open, including recovered keyspaces. It must be set on each open.

Fjall stops a writer at 30 L0 runs. A queued compaction may work on another
level and leave L0 at 30; once that was the last queued task, the writer waits
forever and cannot create another flush to request compaction.

`Keyspace::check_write_halt` requests a compaction while halted if the queue is
empty and no compaction is active. The retry is bounded to one attempt per
250 ms. It changes scheduling only; Fjall's on-disk format and compaction
strategy stay unchanged.

`write_halt_requests_compaction_until_l0_recovers` builds 30 overlapping L0
runs, proves the blocked writer requests real compaction, and checks that the
write completes without losing values. Remove this patch when an upstream
release provides and passes an equivalent guarantee.

The recovered active journal now reports its true logical position even after
recovery truncates the file through another handle. A newly preallocated
journal still starts at position zero. The two `position_tests` reproduce the
previous stale-position error and idle rotation failure before the patch.

`maintenance.rs` adds a one-shot native bridge. Explicit journal sealing uses
the same writer lock, keyspace watermarks, fsync rotation, and journal manager
as Fjall's worker. The SST step refreshes `SnapshotTracker`'s safe GC watermark
under its native lock and calls the patched `lsm-tree` ephemeral selector. A
caller never supplies a GC seqno or persists a custom strategy name. The step
reports selection and its own manifest commit separately, including physical
SST input/output bytes. It does not impose a hard limit on one overlap closure.

`Keyspace::collect_obsolete_versions` retires up to 32 old native manifests
without another SST rewrite. `SnapshotTracker` samples the oldest open
snapshot instant under its registration lock; the tree retains the predecessor
that snapshot lookup needs. The report distinguishes remaining versions from
those protected by a snapshot, so a caller can retry after release before
closing durable reclamation debt. The tracker also treats instant zero as a
real minimum instead of an uninitialized sentinel. The zero-instant test
reproduces the earlier unsafe watermark, and the physical-tail test checks
allocated bytes fall without new writes or reopen while held lookup stays
exact.

Focused tests cover a sub-64-MB seal with reopen, byte-exact held snapshot
through compaction and later idle reclamation, and oversized progress with an
upper tombstone that must not resurrect an older value.

`Keyspace::capture_flush_horizon` captures a finite set of sealed memtable IDs
after native rotation, including an earlier rotation when the active memtable
is empty. Its owner-bound token runs the normal flush path and verifies the
atomic sealed-to-SST installation without waiting for later rotations. Clear
and delete invalidate the token. `rotate_memtable_and_wait` uses this barrier
instead of skipping its wait on an empty active memtable or waiting for every
future flush. Regressions cover that skipped wait, later rotations, empty SST
output, and clear/delete invalidation. This barrier does not make the existing
maintenance sweep finite or certify physical SST reclamation.

The flush worker acquires the native flush lock before sampling its GC watermark.
If the cached fence is behind the current published sequence, it refreshes the
existing snapshot tracker first. A queued task can otherwise run before its
rotation refreshes the tracker, or wait for the lock while another rotation
seals obsolete values. The refresh retains the tracker's snapshot registration
lock and monotonic fence; held snapshots still protect their exact values.
Rotation refreshes, durability, flush accounting and version cleanup remain
unchanged. Two real worker regressions force those interleavings and inspect
physical SST bytes, held values, finite maintenance and reopen. Rotations after
the sampled publication horizon can still cause conservative output; this is
not a guarantee that every obsolete value is removed by its first flush.

`capture_version_gc_horizon` binds the native finite predecessor cutoff to a
live keyspace. Collection samples the registered snapshot instant, so later
manifests cannot prolong an earlier cleanup obligation. Its regression checks
exact old/current values while independent old and new snapshots protect
different parts of version history. This API alone reports manifest retirement;
physical file cleanup is a separate obligation.

`begin_maintenance_epoch` binds the native finite sweep to its keyspace and
clear generation. Every action receives the native snapshot tracker's safe GC
watermark. `capture_reclamation_horizon` combines finite manifest retirement
with reader-safe physical file cleanup; it rejects clear/delete invalidation.
The continuous-flush regression fails with the former live cursor and completes
with the finite epoch, preserving all newly written values after reopen.

`KeyspaceCreateOptions::table_partition_prefix_len(u8)` persists the native
physical SST prefix policy and restores it through the normal keyspace recovery
configuration. An absent option in an older metadata keyspace decodes to zero;
a malformed present value is rejected. Zero disables partitioning. The option
is creation-only: passing it to `Database::keyspace` for an existing keyspace
does not activate it or rewrite existing data. Applications must read back the
persisted configuration and define an explicit activation boundary; this patch
provides no online migration or implicit upgrade. Explicit startup activation is
available through `Database::builder(...).table_partition_prefix(name, bytes)`:
its immutable name-to-prefix mapping overrides effective options before opening
each selected recovered tree and replaying journals, and before creating new
keyspaces. Existing persisted creation options remain unchanged; without the
mapping a later open restores their policy. New keyspaces persist their effective
creation policy. The keyspace handle reflects the effective policy, including
zero overrides. SST format and replay semantics do not depend on this layout
policy, so already-partitioned files remain readable when partitioning is later
disabled. There is no live setter or background configuration mutation.

All keyspaces still participate in the same native journal and atomic SyncAll
write batches. Prefix partitioning does not change ACK, snapshot tracking,
flush accounting or captured generation debt. Regressions recover a partitioned
keyspace and a cross-keyspace durable batch, verify that an existing disabled
keyspace ignores a new creation option, and decode native persisted metadata
that lacks the new property. The lsm-tree patch owns writer/epoch boundary and
clean-singleton move behavior.

The startup-activation regression starts with a populated disabled keyspace and
one mixed-prefix SST plus an unflushed SyncAll journal batch. It verifies exact
replay under the override, snapshot/current values during finite raw repacking,
unchanged persisted options for the existing keyspace, effective policy for a
new keyspace, and exact reopen without an override.

`Builder::table_data_compression(name, policy)` selects data block compression
for future SST writes in the named keyspace, including flushes after journal
replay. Existing keyspaces retain their stored creation policy on subsequent
opens without the override. New keyspaces persist the effective policy.
Mixed SSTs remain readable with all previously used codecs enabled. Index,
blob and journal compression are configured separately.

`Builder::table_target_size(name, bytes)` applies a startup-only nominal SST
geometry before opening the selected recovered tree and replaying its journal.
It clones the Leveled strategy, preserving its L0 threshold and level ratios,
and supplies the same target to native flush, ingestion, major compaction and
finite maintenance. Other keyspaces retain their strategy defaults. Unsupported
strategies reject an override instead of silently changing retention behavior;
zero is rejected by the builder. Existing durable creation options stay intact;
a new keyspace persists its effective target through the existing Leveled target
property. Reopening without an override restores the durable strategy. This
adds no on-disk property, SST encoding, journal format or live configuration
setter, and does not change memtable limits or atomic SyncAll batches.

Focused regressions inspect actual flush/ingest/ordinary output geometry and
preserved strategy settings, recover unflushed SyncAll data in an existing
64 MiB store under an 8 MiB override, and verify expiry/append maintenance,
held snapshots and exact reopen without the override. A clean legacy SST can
remain unchanged; its first dirty rewrite adopts the smaller target, so that
first transition can still select the whole old SST. The target is output
geometry, not a hard physical input, memory or file-size bound.

`WriteBatch::into_items` consumes a staged batch without committing it. Returned
items retain keyspace handles. Release them before reopening the database.
The regression checks no early commit, reopen and preservation of values,
strong tombstones and weak tombstones.
