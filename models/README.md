# Models: Core Storage (`mdb` and `lsm`)

Top-level Quint specifications for the core storage engines `morze-mdb`
([../docs/blocks/mdb.md](../docs/blocks/mdb.md)) and `morze-lsm`.

## Why Quint + Reachability + Counterexamples (and Not Only Unit/Chaos Tests)

- Torn roots, premature CoW page reclamation, WAL truncation ahead of a
  checkpoint, and compaction CAS conflicts only appear under exact crash or
  concurrency interleavings.
- Formalizing the durability ordering in Quint catches unsafe page reuse or
  GC ordering bugs cheaply across thousands of randomized traces before
  running heavier disk torture and chaos suites.

## Specs

| File | What it models | Invariants (`AllInvariants`) |
| --- | --- | --- |
| `models/mdb.qnt` | `morze-mdb` dual A/B manifest flips, CoW B+tree page allocation/reclamation, monotonic WAL tail advancement, in-flight CoW abort, crash mid-CoW, and clean recovery. | `inv_valid_manifest_exists`, `inv_no_reclaimed_while_referenced`, `inv_cow_pages_disjoint`, `inv_ckpt_le_wal`, `inv_no_lost_committed_seq` |
| `models/lsm.qnt` | `morze-lsm` `cnode` `LsmManifest` CAS commits, flush and compaction CAS conflicts, monotonic WAL tail trimming, crash recovery, and safe GC of obsolete SSTable chunks. | `LiveSstsExist`, `WalTrimSafe`, `CheckpointBoundedByWal`, `GcDisjointFromLive`, `CommittedLsnMonotonic` |

## Subdirectories

- [blocks/README.md](blocks/README.md) -- `log.qnt`, `ec_reencode.qnt`
- [cnode/README.md](cnode/README.md) -- `cluster_map.qnt`
- [lfs_multilane/README.md](lfs_multilane/README.md) -- `lfs_multilane.qnt`
- [lfsnode/README.md](lfsnode/README.md) -- `subtree_split_merge.qnt`, `reflink_pending_gc.qnt`
- [rdma_rendezvous/README.md](rdma_rendezvous/README.md) -- `rdma_rendezvous.qnt`
- [reactor/README.md](reactor/README.md) -- `wakeup_doorbell.qnt`
- [rnode/README.md](rnode/README.md) -- `repair_queue.qnt`
- [shinkansen/README.md](shinkansen/README.md) -- `smalls.qnt`, `smalls_shrunk.qnt`, `blk.qnt`, `peer.qnt`, `hello.qnt`, `lanering.qnt`
- [snode/README.md](snode/README.md) -- `extent_store.qnt`, `replicated_extent.qnt`

## Running

```bash
bash scripts/quint.sh --quick
# or full gate:
just quint
```
