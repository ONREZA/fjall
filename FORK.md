# ONREZA Fjall fork

Merge both upstream sources directly into the shared `onreza` branch.

| Source | Branch | Included commit |
| --- | --- | --- |
| [Fjall](https://github.com/fjall-rs/fjall) | `main` | `394db87fd991415d091340bfe2fd92e69cbda82b` |
| [LSM tree](https://github.com/fjall-rs/lsm-tree) | `main` | `fd142c543c3c1e4e46cea789bb5c4e2c2ca6f754` |

Follow [the merge, subtree and test procedure](PATCHES.md). Update both commit IDs here.
Keep the path dependency. Pin the reviewed fork commit and regenerate the consumer lockfile.

## Changes and removal criteria

- Fjall protects journal durability and snapshot visibility during flush and compaction.
  Keep metadata reclamation for #334 and bounded maintenance under write pressure.
- [LSM tree](lsm-tree/PATCHES.md) implements incremental compaction, maintenance epochs,
  reclamation and physical I/O reporting. Both libraries share table geometry and partition rules.
- Preserve per-open table compression and target sizes across recovery. Check old and mixed SSTs.

Remove a change when upstream provides the same guarantees and consumers pass the
corresponding regression tests. Before retiring this fork, check recovery after process exit,
held snapshots and physical retention on real consumer stores.

## Focused checks

```sh
cargo test --lib --test flush_horizon_durability --test table_compression --features lz4,bytes_1,metrics
cargo test --manifest-path lsm-tree/Cargo.toml --lib --features lz4,bytes_1,metrics
```
