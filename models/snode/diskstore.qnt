/// The on-disk segment store (diskio/src/store/): SB v5 split-metadata
/// MZCM v5 commit blocks, per-segment generation fencing, delete tombstones,
/// ping-pong manifest/index checkpoints, LOG_KIND_SEG_FREE recycling, and
/// crash-safe GC copy-forward with drain-before-free.
module diskstore {
  /// What this model proves about the SB v5 store:
  ///
  /// - No wrong data: the index only ever points at live (non-tombstone)
  ///   records that are on disk and not fenced out by segment_gen / SEG_FREE.
  /// - Flush durability: every non-superseded record covered by a completed
  ///   flush survives a crash (either still in `index` at `seq >= s`,
  ///   copied forward by GC, or deleted by a newer flushed tombstone).
  /// - Newest wins: once unflipped GC copies settle, the index holds, per
  ///   chunk id, the newest surviving fenced non-tombstone record -- before
  ///   and after crash recovery.
  /// - Delete tombstones: an `ENTRY_FLAG_TOMBSTONE` record removes the id
  ///   from the index and survives recovery (does not resurrect old data).
  /// - Segment generation fencing: every index entry carries the active
  ///   `seg_gen` for its segment; `LOG_KIND_SEG_FREE` prevents stale records
  ///   from an earlier incarnation from ever re-entering the index.
  /// - Crash-safe GC copy-forward: GC copies a live record from a sealed
  ///   victim segment V to destination D != V, waits for D to be flushed
  ///   (durability barrier) before flipping the index, and drains all
  ///   in-flight reads on V before recycling V with `LOG_KIND_SEG_FREE`.
  /// - Checkpoint monotonicity: `checkpoint_seq <= flushed_up_to`, and the
  ///   manifest checkpoint snapshot never exceeds `flushed_up_to`.
  /// - Live accounting: `live_total` always equals the index size.
  /// - Drain before free: no in-flight read ever observes a freed segment.
  ///
  /// Crash abstraction: a crash loses ALL unflushed records (worst case).
  /// Records are atomic in the model (present or absent); torn partial
  /// records are absent, matching CRC rejection in the scan.

  pure val SEG_CAP: int = 2         // records per segment (model scale)
  pure val SEGS: Set[int] = 0.to(2) // 3 segments: allows victim V, dest D != V, spare
  pure val IDS: Set[int] = 1.to(2)  // chunk ids (model scale)

  type Record = {
    seq: int,
    id: int,
    seg: int,
    seg_gen: int,
    tombstone: bool,
  }

  type SegGen = { seg: int, seg_gen: int }

  type GcMove = { old: Record, copied: Record }

  // ---- durable state (survives crash) ----

  /// Every record currently present on disk (committed or not).
  var disk: Set[Record]

  /// Durable `LOG_KIND_SEG_FREE` entries: `(seg, old_gen)` pairs that have
  /// been recycled and must be fenced out during recovery.
  var freed_log: Set[SegGen]

  /// Durable per-segment generation (updated when `LOG_KIND_SEG_FREE` syncs).
  var seg_gen: int -> int

  /// Durable checkpoint sequence watermark in the alternating manifest.
  var checkpoint_seq: int

  /// Last durable index snapshot persisted in the checkpoint slot.
  var checkpoint_index: Set[Record]

  // ---- volatile state ----

  /// Winning live (non-tombstone) record per chunk id (the in-RAM index).
  var index: Set[Record]

  /// Durability watermark: seqs <= flushed_up_to are durable.
  var flushed_up_to: int

  /// Ghost intent: every record covered by a completed flush (put or
  /// tombstone). Used to prove flushed data is never silently lost.
  var durable_records: Set[Record]

  /// Next record sequence to mint.
  var next_seq: int

  /// Currently open destination segment (always in SEGS).
  var open_seg: int

  /// Sealed segments eligible for GC / recycling.
  var sealed_segs: Set[int]

  /// Per-segment record tails (count of on-disk records in current gen).
  var used: int -> int

  /// Pending GC copy-forward moves written to D, awaiting flush + flip.
  var gc_pending: Set[GcMove]

  /// In-flight reads holding references to specific on-disk records.
  var inflight_reads: Set[Record]

  /// Live-record accounting counter (Rust: sum of per-segment live_count).
  var live_total: int

  pure def is_fenced(r: Record, log: Set[SegGen], gens: int -> int): bool =
    log.contains({ seg: r.seg, seg_gen: r.seg_gen }) or r.seg_gen < gens.get(r.seg)

  pure def unfenced(recs: Set[Record], log: Set[SegGen], gens: int -> int): Set[Record] =
    recs.filter(r => not(is_fenced(r, log, gens)))

  pure def newest_of(cands: Set[Record], id: int): Record =
    cands.fold({ seq: -1, id: id, seg: 0, seg_gen: 0, tombstone: true }, (acc, r) =>
      if (r.seq > acc.seq) { r } else { acc })

  /// Rebuild the live index from surviving unfenced records. If the newest
  /// surviving record for an id is a tombstone, that id is absent.
  pure def rebuild_index(surviving: Set[Record]): Set[Record] =
    IDS.fold(Set(), (acc, id) => {
      val best = newest_of(surviving.filter(r => r.id == id), id)
      if (best.seq >= 0 and not(best.tombstone)) { acc.union(Set(best)) } else { acc }
    })

  /// Count records belonging to `s` in `recs`.
  pure def seg_used_in(recs: Set[Record], s: int): int =
    recs.filter(r => r.seg == s).size()

  action init: bool = all {
    disk' = Set(),
    freed_log' = Set(),
    seg_gen' = SEGS.mapBy(_ => 0),
    checkpoint_seq' = -1,
    checkpoint_index' = Set(),
    index' = Set(),
    flushed_up_to' = -1,
    durable_records' = Set(),
    next_seq' = 0,
    open_seg' = 0,
    sealed_segs' = Set(),
    used' = SEGS.mapBy(_ => 0),
    gc_pending' = Set(),
    inflight_reads' = Set(),
    live_total' = 0,
  }

  /// Append one live record (`ENTRY_FLAG_PUT`) into the open segment
  /// (sealing and picking a free segment if full), updating RAM index.
  action do_put: bool = {
    nondet id = IDS.oneOf()
    val cur_full = used.get(open_seg) >= SEG_CAP
    val free_segs = SEGS.filter(s => s != open_seg and not(sealed_segs.contains(s)))
    val open_cands = if (cur_full) { free_segs } else { Set(open_seg) }
    nondet next_open = open_cands.oneOf()
    val target = next_open
    val new_sealed = if (cur_full) { sealed_segs.union(Set(open_seg)) } else { sealed_segs }
    val rec = {
      seq: next_seq,
      id: id,
      seg: target,
      seg_gen: seg_gen.get(target),
      tombstone: false,
    }
    val had = index.exists(r => r.id == id)
    all {
      (not(cur_full) or free_segs != Set()),
      used.get(target) < SEG_CAP,
      disk' = disk.union(Set(rec)),
      index' = index.filter(r => r.id != id).union(Set(rec)),
      freed_log' = freed_log,
      seg_gen' = seg_gen,
      checkpoint_seq' = checkpoint_seq,
      checkpoint_index' = checkpoint_index,
      flushed_up_to' = flushed_up_to,
      durable_records' = durable_records,
      next_seq' = next_seq + 1,
      open_seg' = target,
      sealed_segs' = new_sealed,
      used' = used.set(target, used.get(target) + 1),
      gc_pending' = gc_pending,
      inflight_reads' = inflight_reads,
      live_total' = if (had) { live_total } else { live_total + 1 },
    }
  }

  /// Delete an existing id by appending an `ENTRY_FLAG_TOMBSTONE` record
  /// into the open segment and removing the id from the RAM index.
  action do_delete: bool = {
    nondet old = index.oneOf()
    val cur_full = used.get(open_seg) >= SEG_CAP
    val free_segs = SEGS.filter(s => s != open_seg and not(sealed_segs.contains(s)))
    val open_cands = if (cur_full) { free_segs } else { Set(open_seg) }
    nondet next_open = open_cands.oneOf()
    val target = next_open
    val new_sealed = if (cur_full) { sealed_segs.union(Set(open_seg)) } else { sealed_segs }
    val rec = {
      seq: next_seq,
      id: old.id,
      seg: target,
      seg_gen: seg_gen.get(target),
      tombstone: true,
    }
    all {
      index != Set(),
      (not(cur_full) or free_segs != Set()),
      used.get(target) < SEG_CAP,
      disk' = disk.union(Set(rec)),
      index' = index.filter(r => r.id != old.id),
      freed_log' = freed_log,
      seg_gen' = seg_gen,
      checkpoint_seq' = checkpoint_seq,
      checkpoint_index' = checkpoint_index,
      flushed_up_to' = flushed_up_to,
      durable_records' = durable_records,
      next_seq' = next_seq + 1,
      open_seg' = target,
      sealed_segs' = new_sealed,
      used' = used.set(target, used.get(target) + 1),
      gc_pending' = gc_pending,
      inflight_reads' = inflight_reads,
      live_total' = live_total - 1,
    }
  }

  /// Group commit: advance `flushed_up_to` and add all currently on-disk
  /// records to `durable_records`.
  action do_flush: bool = all {
    flushed_up_to' = next_seq - 1,
    durable_records' = durable_records.union(disk),
    disk' = disk,
    freed_log' = freed_log,
    seg_gen' = seg_gen,
    checkpoint_seq' = checkpoint_seq,
    checkpoint_index' = checkpoint_index,
    index' = index,
    next_seq' = next_seq,
    open_seg' = open_seg,
    sealed_segs' = sealed_segs,
    used' = used,
    gc_pending' = gc_pending,
    inflight_reads' = inflight_reads,
    live_total' = live_total,
  }

  /// Persist a ping-pong index checkpoint at `flushed_up_to` (advancing
  /// `checkpoint_seq` monotonically).
  action do_checkpoint: bool = all {
    flushed_up_to >= checkpoint_seq,
    checkpoint_seq' = flushed_up_to,
    checkpoint_index' = index.filter(r => r.seq <= flushed_up_to),
    disk' = disk,
    freed_log' = freed_log,
    seg_gen' = seg_gen,
    index' = index,
    flushed_up_to' = flushed_up_to,
    durable_records' = durable_records,
    next_seq' = next_seq,
    open_seg' = open_seg,
    sealed_segs' = sealed_segs,
    used' = used,
    gc_pending' = gc_pending,
    inflight_reads' = inflight_reads,
    live_total' = live_total,
  }

  /// Issue an in-flight read against a live indexed record.
  action do_read_start: bool = {
    nondet r = index.oneOf()
    all {
      index != Set(),
      inflight_reads' = inflight_reads.union(Set(r)),
      disk' = disk,
      freed_log' = freed_log,
      seg_gen' = seg_gen,
      checkpoint_seq' = checkpoint_seq,
      checkpoint_index' = checkpoint_index,
      index' = index,
      flushed_up_to' = flushed_up_to,
      durable_records' = durable_records,
      next_seq' = next_seq,
      open_seg' = open_seg,
      sealed_segs' = sealed_segs,
      used' = used,
      gc_pending' = gc_pending,
      live_total' = live_total,
    }
  }

  /// Complete an in-flight read.
  action do_read_done: bool = {
    nondet r = inflight_reads.oneOf()
    all {
      inflight_reads != Set(),
      inflight_reads' = inflight_reads.exclude(Set(r)),
      disk' = disk,
      freed_log' = freed_log,
      seg_gen' = seg_gen,
      checkpoint_seq' = checkpoint_seq,
      checkpoint_index' = checkpoint_index,
      index' = index,
      flushed_up_to' = flushed_up_to,
      durable_records' = durable_records,
      next_seq' = next_seq,
      open_seg' = open_seg,
      sealed_segs' = sealed_segs,
      used' = used,
      gc_pending' = gc_pending,
      live_total' = live_total,
    }
  }

  /// GC phase 1 (copy-forward): copy a live record from a sealed victim V
  /// into open destination D != V without flipping `index` yet.
  action do_gc_copy: bool = {
    val candidates = index.filter(r =>
      sealed_segs.contains(r.seg) and
      r.seg != open_seg and
      not(gc_pending.exists(m => m.old == r)))
    nondet old = candidates.oneOf()
    val copied = {
      seq: next_seq,
      id: old.id,
      seg: open_seg,
      seg_gen: seg_gen.get(open_seg),
      tombstone: false,
    }
    all {
      candidates != Set(),
      used.get(open_seg) < SEG_CAP,
      disk' = disk.union(Set(copied)),
      gc_pending' = gc_pending.union(Set({ old: old, copied: copied })),
      freed_log' = freed_log,
      seg_gen' = seg_gen,
      checkpoint_seq' = checkpoint_seq,
      checkpoint_index' = checkpoint_index,
      index' = index,
      flushed_up_to' = flushed_up_to,
      durable_records' = durable_records,
      next_seq' = next_seq + 1,
      open_seg' = open_seg,
      sealed_segs' = sealed_segs,
      used' = used.set(open_seg, used.get(open_seg) + 1),
      inflight_reads' = inflight_reads,
      live_total' = live_total,
    }
  }

  /// GC phase 2 (durability barrier + flip): only AFTER the copied record
  /// in D is flushed (`copied.seq <= flushed_up_to`), flip `index` from
  /// `old` to `copied` (if `old` is still the active index entry).
  action do_gc_flip: bool = {
    val ready = gc_pending.filter(m => m.copied.seq <= flushed_up_to)
    nondet m = ready.oneOf()
    val still_live = index.contains(m.old)
    all {
      ready != Set(),
      index' = if (still_live) {
        index.exclude(Set(m.old)).union(Set(m.copied))
      } else {
        index
      },
      gc_pending' = gc_pending.exclude(Set(m)),
      disk' = disk,
      freed_log' = freed_log,
      seg_gen' = seg_gen,
      checkpoint_seq' = checkpoint_seq,
      checkpoint_index' = checkpoint_index,
      flushed_up_to' = flushed_up_to,
      durable_records' = durable_records,
      next_seq' = next_seq,
      open_seg' = open_seg,
      sealed_segs' = sealed_segs,
      used' = used,
      inflight_reads' = inflight_reads,
      live_total' = live_total,
    }
  }

  /// GC phase 3 (drain-before-free + recycle): recycle a sealed segment V
  /// after flushing pending writes (`sync_all`), with no live index entries,
  /// no in-flight reads, and no tombstone still shadowing an older PUT in
  /// another segment (prevents zombie resurrection on full-scan recovery).
  /// Writes `LOG_KIND_SEG_FREE(V, old_gen)` and bumps `seg_gen[V]`.
  action do_gc_free: bool = {
    val reclaimable = sealed_segs.filter(v =>
      v != open_seg and
      not(index.exists(r => r.seg == v)) and
      not(inflight_reads.exists(r => r.seg == v)) and
      not(gc_pending.exists(m => m.copied.seg == v)) and
      not(disk.exists(t =>
        t.seg == v and t.tombstone and
        disk.exists(p =>
          p.id == t.id and not(p.tombstone) and p.seq < t.seq and p.seg != v))))
    nondet v = reclaimable.oneOf()
    val old_gen = seg_gen.get(v)
    val remaining = disk.filter(r => not(r.seg == v and r.seg_gen == old_gen))
    all {
      flushed_up_to == next_seq - 1,
      reclaimable != Set(),
      disk' = remaining,
      freed_log' = freed_log.union(Set({ seg: v, seg_gen: old_gen })),
      seg_gen' = seg_gen.set(v, old_gen + 1),
      sealed_segs' = sealed_segs.exclude(Set(v)),
      used' = used.set(v, 0),
      // Drop any pending GC moves that referenced the recycled victim (its
      // live entries were already gone before free).
      gc_pending' = gc_pending.filter(m => not(m.old.seg == v and m.old.seg_gen == old_gen)),
      checkpoint_seq' = checkpoint_seq,
      checkpoint_index' = checkpoint_index,
      index' = index,
      flushed_up_to' = flushed_up_to,
      durable_records' = durable_records,
      next_seq' = next_seq,
      open_seg' = open_seg,
      inflight_reads' = inflight_reads,
      live_total' = live_total,
    }
  }

  /// Crash + recovery: unflushed records are lost (worst case); any record
  /// fenced by `freed_log` or an older `seg_gen` is ignored; the index is
  /// rebuilt as the newest surviving unfenced record per id (tombstones
  /// remove the id). Volatile GC moves and in-flight reads vanish.
  action do_crash_recover: bool = {
    val surviving = unfenced(disk.filter(r => r.seq <= flushed_up_to), freed_log, seg_gen)
    val new_index = rebuild_index(surviving)
    all {
      disk' = surviving,
      index' = new_index,
      freed_log' = freed_log,
      seg_gen' = seg_gen,
      checkpoint_seq' = checkpoint_seq,
      checkpoint_index' = checkpoint_index,
      flushed_up_to' = flushed_up_to,
      durable_records' = durable_records,
      next_seq' = next_seq,
      open_seg' = open_seg,
      sealed_segs' = sealed_segs,
      used' = SEGS.mapBy(s => seg_used_in(surviving, s)),
      gc_pending' = Set(),
      inflight_reads' = Set(),
      live_total' = new_index.size(),
    }
  }

  action step: bool = any {
    do_put,
    do_delete,
    do_flush,
    do_checkpoint,
    do_read_start,
    do_read_done,
    do_gc_copy,
    do_gc_flip,
    do_gc_free,
    do_crash_recover,
  }

  // ---- invariants ----

  /// D1 (no wrong data): every index entry is a live (non-tombstone)
  /// record present on disk and not fenced out.
  invariant no_wrong_data =
    index.subseteq(disk) and
    index.forall(r => not(r.tombstone) and not(is_fenced(r, freed_log, seg_gen)))

  /// D2 (newest wins): each index entry is the newest unfenced on-disk
  /// record for its id, excluding unflipped GC copy-forward records.
  invariant newest_wins =
    index.forall(r =>
      unfenced(disk, freed_log, seg_gen)
        .filter(x => x.id == r.id and not(gc_pending.exists(m => m.copied == x)))
        .forall(x => x.seq <= r.seq))

  /// D3 (one winner per id).
  invariant one_winner =
    index.forall(r1 => index.forall(r2 =>
      (r1.id == r2.id) implies (r1 == r2)))

  /// D4 (flush durability): for every flushed non-tombstone record `r`,
  /// either `index` holds a record for `r.id` with `seq >= r.seq`, OR `r` is
  /// an unflipped durable GC copy still on `disk` awaiting `do_gc_flip`, OR
  /// a newer tombstone for `r.id` exists (in `durable_records` or pending on
  /// `disk` awaiting flush), OR `r` is superseded by a newer flushed
  /// put/GC copy in `durable_records`.
  invariant flushed_present =
    durable_records.filter(r => not(r.tombstone)).forall(r =>
      index.exists(e => e.id == r.id and e.seq >= r.seq) or
      gc_pending.exists(m => m.copied == r and disk.contains(r)) or
      durable_records.exists(t => t.id == r.id and t.tombstone and t.seq > r.seq) or
      disk.exists(t => t.id == r.id and t.tombstone and t.seq > r.seq) or
      durable_records.exists(n => n.id == r.id and n.seq > r.seq))

  /// D5 (live accounting): the counter equals the index size.
  invariant live_accounting = live_total == index.size()

  /// D6 (tails honest): per-segment used counts equal the records on disk
  /// in that segment.
  invariant tails_honest =
    SEGS.forall(s => used.get(s) == seg_used_in(disk, s))

  /// D7 (watermark sanity).
  invariant watermark_sane =
    flushed_up_to < next_seq and flushed_up_to >= -1

  /// D8 (segment generation fencing): every index entry has the current
  /// generation of its segment.
  invariant seg_gen_fencing =
    index.forall(r => r.seg_gen == seg_gen.get(r.seg))

  /// D9 (checkpoint monotonicity): checkpoint_seq never passes flushed_up_to,
  /// and every checkpoint entry has seq <= checkpoint_seq.
  invariant checkpoint_within_flushed =
    checkpoint_seq <= flushed_up_to and
    checkpoint_seq >= -1 and
    checkpoint_index.forall(r => r.seq <= checkpoint_seq)

  /// D10 (drain before free): every in-flight read targets a record still
  /// present on disk and never fenced by `LOG_KIND_SEG_FREE`.
  invariant reads_on_valid_disk =
    inflight_reads.forall(r =>
      disk.contains(r) and not(is_fenced(r, freed_log, seg_gen)))

  /// D11 (GC copy-forward safety): every unflipped GC move copies from a
  /// sealed segment to a different segment with a strictly newer seq.
  invariant gc_copy_safe =
    gc_pending.forall(m =>
      m.old.seg != m.copied.seg and
      m.copied.seq > m.old.seq and
      not(m.copied.tombstone))
}
