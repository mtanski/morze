# Sequential request ids and the per-session dedup window

## Problem

Request ids were 128 random bits, minted per submit. Dedup keyed a
HashMap by (peer-hash, id), entries carried the client's request
deadline (10 s) plus a 60 s grace, and the entry cap was 256. Under
sustained load the table pinned at the cap within seconds, so:

- The exactly-once window collapses: at 10K inserts/s an entry is
  evicted in ~25 ms, while the client keeps retransmitting for 10 s.
  A retransmit landing after eviction re-runs the handler -- the
  guarantee silently degrades to "dedup for the last 25 ms".
- Every insert at cap triggers the oldest-entry eviction, and every
  poll round runs an expiry sweep. Both were measured as a growing
  share of lane stage time (the sustained-throughput decay).

The root mistake is the id format: random ids need a globally unique
space, so dedup needs a keyed table with capacity and expiry policy --
an unbounded-safety problem bolted onto every server.

## Design

### Ids become (session, seq), server-assigned session

The wire request id shrinks from 16 random bytes to 8 structured
bytes:

    session: u32   server-assigned at HELLO, echoed by the client
    seq:     u32   per-session counter, increments per request

Randomness is unnecessary because the server ASSIGNS the session: the
server hands out monotonically increasing session numbers on
HELLO/HELLO_ACK (the handshake already exists on the wire; the codec
carries session_id(8), which narrows to the low 32 bits used). The
server never issues the same number twice, so cross-client collisions
are impossible by construction -- the peer-hash discriminator and the
128-bit space existed only to paper over random ids.

seq is a plain counter starting at 0 per session.

### Wrap: u32 seq, re-HELLO

seq repeats after 4 billion requests in one session. A repeat is only
ambiguous inside the dedup window (32 entries), and a client cannot
push 4 billion requests through a 32-deep window in a retransmit
lifetime (the deadline is 10 s; that would be 400M ops/s from one
session). The wrap rule is therefore trivial: when seq reaches
u32::MAX, the client re-HELLOs and starts a fresh session at seq 0.
The old session's ring entries drain; the new session number means
the server's window for it starts clean. Cost: one round trip per 4
billion requests.

### The dedup window: ring of WINDOW slots, derived not configured

The flow-control LIMIT already bounds how many requests a client may
hold outstanding (advertised_smalls, currently 32). That bound is
exactly the dedup window: a duplicate can only arrive for a seq the
client is still permitted to hold, i.e. within the last WINDOW
requests of its session. Entries older than that CANNOT be
retransmitted -- the client no longer has them in flight.

The server keeps per session:

    highest: u32                       // highest seq accepted
    ring:   [Slot; WINDOW]             // WINDOW = advertised cap

    slot = { done: bool, reply: SmallReply | Tombstone }

Dedup on arrival is an integer compare + ring index:

    seq >  highest + 1        -> gap: the request PARKS in its ring
                                 slot (done = false). `highest`
                                 advances only over the CONTIGUOUS
                                 prefix of received-and-answered seqs
                                 (see below); the parked requests are
                                 processed the moment the gap fills.
                                 A gap means the leading requests'
                                 sends were dropped -- the client's
                                 PTO retransmit re-sends them.
    seq == highest + 1        -> new: mark done, then advance
                                 `highest` (and `base`) over the
                                 contiguous prefix that follows --
                                 any parked successors now process
                                 in order.
    base <= seq <= highest    -> already seen: done? replay reply
                                 (idempotent ops re-run instead).
    seq <  base (wrapped off) -> too old: explicit error reply
                                 ("id expired, re-submit"), never a
                                 silent re-run.

### The base advances over the contiguous prefix only

`highest` never jumps past an unreceived seq. The two counters are:

    base:      one past the last seq of the CONTIGUOUS received
               prefix (everything below base has been admitted:
               handler invoked, refused at admission, or answered)
    top:       the highest seq PARKED or done (arrived, but behind a
               gap)

On arrival of seq s:

    s == base                 -> process immediately; base advances
                                 while ring[base] is parked-done,
                                 releasing each parked request in
                                 order as it processes
    base < s <= base + WINDOW -> park in ring[s % WINDOW]
    s <= base - WINDOW        -> too old (the ring slot was reused)
    else                      -> out of order above the gap: park

The window invariant the Quint spec checks
(`received_within_window`): every received seq lies in
[base - 1, top] with base <= top + 1, and the ring never holds more
than WINDOW entries. The bug this rule prevents (found by the spec,
2026-12-08): accepting seq 4 while 2, 3 were still in flight pushed
`highest` to 4, moving the base past seq 1 -- which HAD been
received and answered -- making its dedup entry "too old" before
the client's retransmit clock had a chance to matter. The prefix
rule keeps the base strictly behind the contiguous received run.

No capacity policy, no grace constant, no expiry sweep: entries live
exactly as long as they can possibly be retransmitted, which the
flow-control contract enforces for us. Memory is WINDOW slots per
session (32 x ~100 B), forever -- the 700K-entry table and its
lifetime arithmetic cease to exist.

Two refinements the Quint model does not draw (it answers atomically
at the head):

- The base advances on ADMIT (handler invoked, whatever the outcome
  -- reply, refusal, deferred pending, live stream), not on answer.
  Handler starts stay in seq order, but one slow deferred head does
  not serialise every successor behind it. A deferred completion
  landing behind the prune line is still sent, just not stored.
- Admission refusals (window gates, per-peer caps, watermarks) are
  RECORDED like any other answer. The base must advance over a
  refused seq or every successor parks forever; a re-send of the
  refused id replays the refusal, and the caller retries under a
  fresh id. (Pre-window semantics -- "refusal not recorded, re-send
  served later" -- cannot survive a contiguous base.)

### Fragmented streamed requests (assembly below the gate)

A streamed request larger than one datagram is fragmented
client-side into 32 KiB bulk-class DATA datagrams (one unit:
FIRST on the first fragment, UNIT_END|LAST on the last, body
offsets; continuations carry the request id as an 8-byte prefix
because frame headers carry none) and reassembled server-side
BEFORE the window gate: the gate, dedup, parking and handler
dispatch all operate on the completed request exactly as a
one-datagram arrival, so the model above is unchanged (its
`arrive` is a completed request). Assembly is offset-ordered
(out-of-order fragments buffer by offset; a fragment arriving
before the first creates a headerless placeholder), capped at
unit bound + header slack (over-bound totals refused whole with
CODE_TOO_LARGE), and swept by request deadline. The client
retains no payload copy for fragmented submits (fragments encode
straight from the caller's slice); recovery is the caller's
deadline re-submit, safe for the idempotent ops blocks are used
with. One flow charge covers the whole message (released at
completion); later fragments are numbering-only.

Minting discipline (hard-won): a submit mints its id only AFTER
the flow charge succeeds. Minting before a NoCredit refusal
burns the sequence number, and the burned gap strands every
later seq behind the server window (measured: CODE_ID_AHEAD
storms from a client retrying at window-full).

### Sessions: creation, lifetime, eviction

- HELLO from a new source address/port: allocate the next session
  number, create the window, reply HELLO_ACK with it.
- No per-request timeout on sessions: a session's window holds at
  most WINDOW entries; a client that goes silent costs WINDOW slots
  of memory until its entries age out of the retransmit horizon. An
  idle-session sweep (once per second, bounded by tracked sessions)
  may free whole windows; it is an optimization, not a correctness
  need.
- A client behind a NAT that remaps mid-session becomes a NEW source
  -> new HELLO -> new session number. Its old window drains; the
  client's new seq starts at 0 against a clean window. Correct
  without any special handling.

### Payload size: ops declare idempotency, cache stores tombstones

The reply cache cannot hold a 1 MiB body, and does not need to.
Every op declares idempotent or not (a bit at op registration):

- idempotent (all reads; put-by-content-id): the slot stores a
  TOMBSTONE. Update (REVIEW.md R3, closed 2026-12-19): a duplicate
  no longer re-runs just because it is idempotent -- a held single
  reply replays for BOTH idempotency classes, the handler does not
  re-run; a streamed marker, which holds no payload, re-runs only
  for an idempotent op, and a non-idempotent one with nothing held
  is refused `CODE_REPAIR_UNAVAILABLE`, never run twice. An
  idempotent op with nothing held still re-runs (reads are cheap
  and identical) or resumes the in-progress stream from its
  retained frames. Cache cost per op: one bit, regardless of
  payload size.
- non-idempotent: the slot stores the full small reply; the contract
  (checked at op registration) is that such replies are small. A
  large non-idempotent reply is a design error to surface early, not
  to work around at runtime.

### Migration

- The 16-byte request id field in the request header becomes
  session(4) + seq(4) + reserved(8) -- the wire field stays 16 bytes
  wide this revision, so header offsets do not move; the semantic is
  what changes.
- HELLO_ACK's session_id(8) narrows to session(4) + epoch(4), or the
  low half is used and the upper half reserved; either fits without
  moving offsets.
- Client: mint_request_id (hash/salt loop) becomes seq += 1.
- The old DedupTable (HashMap, caps, grace, sweeps) is deleted; the
  peer-keyed pending map keeps its shape (it answers "which request
  is this reply for", not "have I seen this request").

## Testing

- Ring wrap: seq walks past WINDOW twice; the too-old error fires.
- Gap: seq jumps by 5; the gap requests are held for PTO.
- Idempotent tombstone: a duplicate read with its reply held
  replays it; with nothing held but its deadline alive, the
  handler re-runs once and returns identical bytes.
- Non-idempotent duplicate: replays the stored small reply, handler
  runs once (counter).
- Session wrap via re-HELLO: new session number, seq restarts, old
  window does not leak into the new one.
- Sustained run: dedup stage cost flat over 65K chunks (the decay
  metric that motivated this note).
