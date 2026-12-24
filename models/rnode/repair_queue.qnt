// Formal model of the rnode repair queue, lease epochs, zombie fencing,
// and dynamic priority escalation on additional drive failures.
module repair_queue {
  pure val JOBS = Set(1, 2)
  pure val WORKERS = Set(1, 2, 3)
  pure val NO_WORKER = 0
  pure val MIN_RECOVERABLE = 2
  pure val INITIAL_SURVIVING = 3

  // Job states: "Pending", "InProgress", "Completed", "Unrecoverable"
  type Job = {
    id: int,
    state: str,
    owner: int,
    leaseEpoch: int,
    surviving: int,
    slack: int,
    priority: str
  }

  // Track a zombie attempt that was fenced out via LeaseEpochEq.
  type ZombieRecord = {
    jobId: int,
    worker: int,
    staleEpoch: int,
    active: bool
  }

  var jobs: int -> Job
  var completedJobs: Set[int]
  var zombieAttemptedWrite: bool
  var zombieAccepted: bool
  var staleHandle: ZombieRecord

  pure def computePriority(slack: int): str =
    if (slack < 0) "QUARANTINE"
    else if (slack == 0) "CRITICAL"
    else if (slack == 1) "HIGH"
    else "NORMAL"

  pure def mkJob(id: int, surviving: int): Job = {
    val s = surviving - MIN_RECOVERABLE
    {
      id: id,
      state: if (s < 0) "Unrecoverable" else "Pending",
      owner: NO_WORKER,
      leaseEpoch: 0,
      surviving: surviving,
      slack: s,
      priority: computePriority(s)
    }
  }

  action init = all {
    jobs' = Map(
      1 -> mkJob(1, INITIAL_SURVIVING),
      2 -> mkJob(2, INITIAL_SURVIVING + 1)
    ),
    completedJobs' = Set(),
    zombieAttemptedWrite' = false,
    zombieAccepted' = false,
    staleHandle' = { jobId: 0, worker: NO_WORKER, staleEpoch: 0, active: false }
  }

  // A worker claims a Pending job or steals an InProgress job whose lease expired.
  action claimJob(jId: int, w: int): bool = all {
    jId.in(JOBS),
    w.in(WORKERS),
    val j = jobs.get(jId)
    all {
      j.state == "Pending",
      val nextEpoch = j.leaseEpoch + 1
      jobs' = jobs.put(jId, { ...j, state: "InProgress", owner: w, leaseEpoch: nextEpoch }),
      completedJobs' = completedJobs,
      zombieAttemptedWrite' = zombieAttemptedWrite,
      zombieAccepted' = zombieAccepted,
      staleHandle' = staleHandle
    }
  }

  // An InProgress job's lease expires; the previous owner becomes a potential zombie.
  action expireLease(jId: int): bool = all {
    jId.in(JOBS),
    val j = jobs.get(jId)
    all {
      j.state == "InProgress",
      staleHandle' = {
        jobId: jId,
        worker: j.owner,
        staleEpoch: j.leaseEpoch,
        active: true
      },
      jobs' = jobs.put(jId, { ...j, state: "Pending", owner: NO_WORKER }),
      completedJobs' = completedJobs,
      zombieAttemptedWrite' = zombieAttemptedWrite,
      zombieAccepted' = zombieAccepted
    }
  }

  // The current lease holder completes a job using CAS LeaseEpochEq.
  action completeJob(jId: int, w: int, epoch: int): bool = all {
    jId.in(JOBS),
    w.in(WORKERS),
    val j = jobs.get(jId)
    all {
      j.state == "InProgress",
      j.owner == w,
      j.leaseEpoch == epoch,
      jobs' = jobs.put(jId, { ...j, state: "Completed", owner: NO_WORKER }),
      completedJobs' = completedJobs.union(Set(jId)),
      zombieAttemptedWrite' = zombieAttemptedWrite,
      zombieAccepted' = zombieAccepted,
      staleHandle' = staleHandle
    }
  }

  // A zombie worker attempts to complete a job with its stale lease epoch.
  // Because of LeaseEpochEq fencing, the write is rejected whenever the
  // current leaseEpoch has moved on or ownership changed.
  action zombieCompleteAttempt = all {
    staleHandle.active,
    val j = jobs.get(staleHandle.jobId)
    val casOk = (j.state == "InProgress") and (j.owner == staleHandle.worker) and (j.leaseEpoch == staleHandle.staleEpoch)
    all {
      zombieAttemptedWrite' = true,
      zombieAccepted' = if (casOk) true else zombieAccepted,
      jobs' = jobs,
      completedJobs' = completedJobs,
      staleHandle' = { ...staleHandle, active: false }
    }
  }

  // Another drive fails for job jId, reducing surviving shards and dynamically
  // escalating priority (or quarantining the job as Unrecoverable).
  action driveFailure(jId: int): bool = all {
    jId.in(JOBS),
    val j = jobs.get(jId)
    all {
      j.state != "Completed",
      j.surviving > 0,
      val newSurviving = j.surviving - 1
      val newSlack = newSurviving - MIN_RECOVERABLE
      val newState = if (newSlack < 0) "Unrecoverable" else j.state
      val newOwner = if (newSlack < 0) NO_WORKER else j.owner
      jobs' = jobs.put(jId, {
        ...j,
        surviving: newSurviving,
        slack: newSlack,
        priority: computePriority(newSlack),
        state: newState,
        owner: newOwner
      }),
      completedJobs' = completedJobs,
      zombieAttemptedWrite' = zombieAttemptedWrite,
      zombieAccepted' = zombieAccepted,
      staleHandle' = staleHandle
    }
  }

  action step = any {
    nondet jId = oneOf(JOBS)
    nondet w = oneOf(WORKERS)
    any {
      claimJob(jId, w),
      expireLease(jId),
      completeJob(jId, w, jobs.get(jId).leaseEpoch),
      driveFailure(jId),
      zombieCompleteAttempt
    }
  }

  // Invariant 1: Every job has either NO_WORKER (not InProgress) or exactly one owner.
  val AtMostOneWorkerPerJob = JOBS.forall(jId =>
    val j = jobs.get(jId)
    if (j.state == "InProgress") j.owner.in(WORKERS) else j.owner == NO_WORKER
  )

  // Invariant 2: Once a job is completed, it never leaves Completed state.
  val CompletedJobNeverRegresses = completedJobs.forall(jId =>
    jobs.get(jId).state == "Completed"
  )

  // Invariant 3: A zombie worker with a stale lease epoch is never accepted.
  val ZombieWorkerFenced = not(zombieAccepted)

  // Invariant 4: An Unrecoverable job is never claimed by any worker.
  val UnrecoverableNeverClaimed = JOBS.forall(jId =>
    val j = jobs.get(jId)
    (j.state == "Unrecoverable") implies (j.owner == NO_WORKER)
  )

  // Invariant 5: Every recoverable (non-Unrecoverable) job has non-negative slack.
  val SlackNonNegativeForRecoverable = JOBS.forall(jId =>
    val j = jobs.get(jId)
    (j.state != "Unrecoverable") implies (j.slack >= 0)
  )

  val AllInvariants = all {
    AtMostOneWorkerPerJob,
    CompletedJobNeverRegresses,
    ZombieWorkerFenced,
    UnrecoverableNeverClaimed,
    SlackNonNegativeForRecoverable
  }
}
