// Formal model of lfsnode hardlinks, reflinks (shared chunks), atomic
// pending_gc staging, fail-closed snode GC on unreachable peers, and
// crash recovery (resume_pending_gc).
//
// Durability ordering modeled here:
//   - unlinkFile commits the decremented link/refcount and, when the
//     chunk's refcount hits 0, atomically inserts the chunk id into
//     durable pending_gc in the same metadata commit. Physical deletion
//     never happens inline during unlink.
//   - startGc / finishGc drain pending_gc asynchronously against snode.
//     When snode is unhealthy, finishGc fails closed: the chunk remains
//     in both pending_gc and stored_chunks so a later retry (or post-
//     crash resume) can delete it safely.
//   - crashAndResume drops volatile gc_inflight while preserving all
//     durable metadata and storage sets.
//
// Invariants (collected in AllInvariants):
//   - RefcountMatchesLiveInodes: chunk_refcount[c] equals the exact
//     count of live inodes (inode_links[i] > 0) referencing c.
//   - NoLiveChunkInPendingOrDeleted: no chunk with chunk_refcount > 0
//     appears in pending_gc or deleted_chunks, and every live chunk is
//     present in stored_chunks.
//   - PendingGcDisjointFromDeleted: pending_gc and deleted_chunks are
//     disjoint.
//   - NoOrphanUnreferencedChunk: every chunk in stored_chunks either
//     has chunk_refcount > 0 or is staged in pending_gc.
module reflink_pending_gc {
  pure val INODES: Set[int] = Set(1, 2, 3)
  pure val CHUNKS: Set[int] = Set(1, 2, 3, 4)

  // Durable metadata.
  var inode_links: int -> int        // 0 = free inode
  var inode_chunk: int -> int        // 0 = absent
  var chunk_refcount: int -> int     // live inode references to chunk
  var pending_gc: Set[int]           // chunks atomically staged for GC

  // Storage layer.
  var stored_chunks: Set[int]
  var deleted_chunks: Set[int]
  var snode_healthy: bool

  // Volatile state and observation counters.
  var gc_inflight: int               // 0 = none, else chunk id being deleted
  var crashes_survived: int
  var reflink_survived_unlink: int
  var fail_closed_gc_attempts: int

  action init: bool = all {
    inode_links' = INODES.mapBy(_ => 0),
    inode_chunk' = INODES.mapBy(_ => 0),
    chunk_refcount' = CHUNKS.mapBy(_ => 0),
    pending_gc' = Set(),
    stored_chunks' = Set(),
    deleted_chunks' = Set(),
    snode_healthy' = true,
    gc_inflight' = 0,
    crashes_survived' = 0,
    reflink_survived_unlink' = 0,
    fail_closed_gc_attempts' = 0,
  }

  // Create a new file on a free inode backed by a fresh chunk.
  action createFile(ino: int, cid: int): bool = all {
    ino.in(INODES),
    cid.in(CHUNKS),
    inode_links.get(ino) == 0,
    not(cid.in(stored_chunks)),
    not(cid.in(deleted_chunks)),
    not(cid.in(pending_gc)),
    chunk_refcount.get(cid) == 0,
    stored_chunks' = stored_chunks.union(Set(cid)),
    inode_links' = inode_links.put(ino, 1),
    inode_chunk' = inode_chunk.put(ino, cid),
    chunk_refcount' = chunk_refcount.put(cid, 1),
    pending_gc' = pending_gc,
    deleted_chunks' = deleted_chunks,
    snode_healthy' = snode_healthy,
    gc_inflight' = gc_inflight,
    crashes_survived' = crashes_survived,
    reflink_survived_unlink' = reflink_survived_unlink,
    fail_closed_gc_attempts' = fail_closed_gc_attempts,
  }

  // Reflink an existing live inode onto a free destination inode,
  // sharing the underlying chunk and incrementing its refcount.
  action reflinkFile(src: int, dst: int): bool = {
    val cid = inode_chunk.get(src)
    all {
      src.in(INODES),
      dst.in(INODES),
      src != dst,
      inode_links.get(src) > 0,
      inode_links.get(dst) == 0,
      inode_links' = inode_links.put(dst, 1),
      inode_chunk' = inode_chunk.put(dst, cid),
      chunk_refcount' = chunk_refcount.put(cid, chunk_refcount.get(cid) + 1),
      pending_gc' = pending_gc,
      stored_chunks' = stored_chunks,
      deleted_chunks' = deleted_chunks,
      snode_healthy' = snode_healthy,
      gc_inflight' = gc_inflight,
      crashes_survived' = crashes_survived,
      reflink_survived_unlink' = reflink_survived_unlink,
      fail_closed_gc_attempts' = fail_closed_gc_attempts,
    }
  }

  // Add a hardlink to an existing live inode (bounded at 3 links).
  action hardlinkFile(ino: int): bool = all {
    ino.in(INODES),
    inode_links.get(ino) > 0,
    inode_links.get(ino) < 3,
    inode_links' = inode_links.put(ino, inode_links.get(ino) + 1),
    inode_chunk' = inode_chunk,
    chunk_refcount' = chunk_refcount,
    pending_gc' = pending_gc,
    stored_chunks' = stored_chunks,
    deleted_chunks' = deleted_chunks,
    snode_healthy' = snode_healthy,
    gc_inflight' = gc_inflight,
    crashes_survived' = crashes_survived,
    reflink_survived_unlink' = reflink_survived_unlink,
    fail_closed_gc_attempts' = fail_closed_gc_attempts,
  }

  // Unlink a live inode. When its final hardlink drops, decrement the
  // backing chunk refcount; if refcount hits 0, atomically stage the
  // chunk into durable pending_gc without issuing physical delete.
  action unlinkFile(ino: int): bool = {
    val new_links = inode_links.get(ino) - 1
    val cid = inode_chunk.get(ino)
    val new_refcount = chunk_refcount.get(cid) - 1
    all {
      ino.in(INODES),
      inode_links.get(ino) > 0,
      inode_links' = inode_links.put(ino, new_links),
      if (new_links == 0) {
        all {
          inode_chunk' = inode_chunk.put(ino, 0),
          chunk_refcount' = chunk_refcount.put(cid, new_refcount),
          if (new_refcount > 0) {
            all {
              reflink_survived_unlink' = reflink_survived_unlink + 1,
              pending_gc' = pending_gc,
            }
          } else {
            all {
              reflink_survived_unlink' = reflink_survived_unlink,
              pending_gc' = pending_gc.union(Set(cid)),
            }
          },
        }
      } else {
        all {
          inode_chunk' = inode_chunk,
          chunk_refcount' = chunk_refcount,
          reflink_survived_unlink' = reflink_survived_unlink,
          pending_gc' = pending_gc,
        }
      },
      stored_chunks' = stored_chunks,
      deleted_chunks' = deleted_chunks,
      snode_healthy' = snode_healthy,
      gc_inflight' = gc_inflight,
      crashes_survived' = crashes_survived,
      fail_closed_gc_attempts' = fail_closed_gc_attempts,
    }
  }

  // Flip snode reachability/health to model transient failures and recovery.
  action toggleSnodeHealth: bool = all {
    snode_healthy' = not(snode_healthy),
    inode_links' = inode_links,
    inode_chunk' = inode_chunk,
    chunk_refcount' = chunk_refcount,
    pending_gc' = pending_gc,
    stored_chunks' = stored_chunks,
    deleted_chunks' = deleted_chunks,
    gc_inflight' = gc_inflight,
    crashes_survived' = crashes_survived,
    reflink_survived_unlink' = reflink_survived_unlink,
    fail_closed_gc_attempts' = fail_closed_gc_attempts,
  }

  // Begin an asynchronous GC delete for a chunk staged in pending_gc.
  action startGc(cid: int): bool = all {
    gc_inflight == 0,
    cid.in(pending_gc),
    gc_inflight' = cid,
    inode_links' = inode_links,
    inode_chunk' = inode_chunk,
    chunk_refcount' = chunk_refcount,
    pending_gc' = pending_gc,
    stored_chunks' = stored_chunks,
    deleted_chunks' = deleted_chunks,
    snode_healthy' = snode_healthy,
    crashes_survived' = crashes_survived,
    reflink_survived_unlink' = reflink_survived_unlink,
    fail_closed_gc_attempts' = fail_closed_gc_attempts,
  }

  // Complete the in-flight GC delete. If snode is unhealthy, fail closed:
  // keep the chunk in both pending_gc and stored_chunks for later retry.
  action finishGc: bool = {
    val cid = gc_inflight
    all {
      gc_inflight != 0,
      gc_inflight' = 0,
      if (snode_healthy) {
        all {
          stored_chunks' = stored_chunks.exclude(Set(cid)),
          deleted_chunks' = deleted_chunks.union(Set(cid)),
          pending_gc' = pending_gc.exclude(Set(cid)),
          fail_closed_gc_attempts' = fail_closed_gc_attempts,
        }
      } else {
        all {
          stored_chunks' = stored_chunks,
          deleted_chunks' = deleted_chunks,
          pending_gc' = pending_gc,
          fail_closed_gc_attempts' = fail_closed_gc_attempts + 1,
        }
      },
      inode_links' = inode_links,
      inode_chunk' = inode_chunk,
      chunk_refcount' = chunk_refcount,
      snode_healthy' = snode_healthy,
      crashes_survived' = crashes_survived,
      reflink_survived_unlink' = reflink_survived_unlink,
    }
  }

  // Crash and resume (resume_pending_gc): volatile gc_inflight is lost
  // while durable metadata and storage state survive intact.
  action crashAndResume: bool = all {
    gc_inflight' = 0,
    crashes_survived' = crashes_survived + 1,
    inode_links' = inode_links,
    inode_chunk' = inode_chunk,
    chunk_refcount' = chunk_refcount,
    pending_gc' = pending_gc,
    stored_chunks' = stored_chunks,
    deleted_chunks' = deleted_chunks,
    snode_healthy' = snode_healthy,
    reflink_survived_unlink' = reflink_survived_unlink,
    fail_closed_gc_attempts' = fail_closed_gc_attempts,
  }

  action step: bool = any {
    {
      nondet ino = INODES.oneOf()
      nondet cid = CHUNKS.oneOf()
      createFile(ino, cid)
    },
    {
      nondet src = INODES.oneOf()
      nondet dst = INODES.oneOf()
      reflinkFile(src, dst)
    },
    {
      nondet ino = INODES.oneOf()
      hardlinkFile(ino)
    },
    {
      nondet ino = INODES.oneOf()
      unlinkFile(ino)
    },
    toggleSnodeHealth,
    {
      nondet cid = pending_gc.oneOf()
      startGc(cid)
    },
    finishGc,
    crashAndResume,
  }

  // ---- invariants ----

  val RefcountMatchesLiveInodes: bool =
    CHUNKS.forall(c =>
      chunk_refcount.get(c) ==
        INODES.filter(i => inode_links.get(i) > 0 and inode_chunk.get(i) == c).size())

  val NoLiveChunkInPendingOrDeleted: bool =
    CHUNKS.forall(c =>
      not(chunk_refcount.get(c) > 0) or (
        not(c.in(pending_gc)) and
        not(c.in(deleted_chunks)) and
        c.in(stored_chunks)
      ))

  val PendingGcDisjointFromDeleted: bool =
    pending_gc.intersect(deleted_chunks) == Set()

  val NoOrphanUnreferencedChunk: bool =
    stored_chunks.forall(c =>
      chunk_refcount.get(c) > 0 or c.in(pending_gc))

  val AllInvariants: bool = all {
    RefcountMatchesLiveInodes,
    NoLiveChunkInPendingOrDeleted,
    PendingGcDisjointFromDeleted,
    NoOrphanUnreferencedChunk,
  }

  // ---- observations ----

  val ObsReflinkSharedSurvivedUnlink: bool = reflink_survived_unlink > 0
  val ObsFailClosedGcRetry: bool = fail_closed_gc_attempts > 0
  val ObsCrashDrainedPendingGc: bool = crashes_survived > 0 and deleted_chunks.size() > 0
}
