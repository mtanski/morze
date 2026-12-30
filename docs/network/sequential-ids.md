# Sequential Request IDs and the Per-Session Dedup Window

This document specifies the sequential per-session request identifier scheme
and the corresponding deduplication window used by `shinkansen`.

## Sequential Identifiers vs Random Identifiers

Random 128-bit request identifiers require a globally unique deduplication
space. Servers must maintain a keyed hash map with arbitrary capacity caps and
expiry sweeps. Under sustained load, the map fills and evicts entries that are
still inside the client's retransmit deadline, breaking exactly-once delivery
while eviction and sweeping consume lane CPU.

Sequential per-session identifiers remove the global capacity problem:

- The server assigns a unique session number during `HELLO`/`HELLO_ACK`.
- The client numbers its own requests monotonically (`0, 1, 2, ...`).
- Flow control already bounds how many requests can be in flight.
- That bound is the exact dedup window size. Entries older than the window
  cannot be retransmitted because the client no longer holds them.

## Design

### Wire format: `(session, seq)`

The 16-byte request id field carries an 8-byte structured id plus 8 reserved
zero bytes:

```
session:  u32   server-assigned in HELLO_ACK (low 32 bits of session_id)
seq:      u32   per-session monotonic counter starting at 0
reserved: [u8; 8]
```

Because the server never issues the same session id twice, cross-client
collisions cannot occur. No peer-hash discriminator is needed in the id
itself.

### Wrap rule

A `u32` sequence number wraps after 4 billion requests. A collision could
occur only if a client pushed 4 billion requests through a bounded window
inside one retransmit deadline. When `seq` reaches `u32::MAX`, the client
sends a fresh `HELLO` and starts a new session at `seq = 0`. The old session's
window drains to completion.

### The dedup window

Each session holds a ring of `WINDOW` slots, where `WINDOW` equals the
advertised in-flight cap:

```
base:  first seq NOT yet in the contiguous admitted prefix
top:   highest seq parked or done (arrived behind a gap)
ring:  [Slot; WINDOW]   // slot = { done: bool, reply: SmallReply | Tombstone }
```

Arrival decision for `seq = s`:

| Condition | Action |
| --- | --- |
| `s == base` | Process immediately. Advance `base` past every consecutive parked-and-done slot, releasing them in order. |
| `base < s <= base + WINDOW` | Out-of-order arrival. Park in `ring[s % WINDOW]` until the gap fills. |
| `s <= base - WINDOW` | Too old (slot reused). Return an explicit expired-id error; never silently re-run. |
| `base <= s < base` (already seen) | If done, replay the stored reply (idempotent ops with no held payload re-run once). |

### Contiguous-Prefix Advancement of `base`

Advancing `base` past an unreceived sequence number would prematurely age out
earlier requests that are still within the client's retransmit window. Keeping
`base` strictly behind the contiguous prefix guarantees that every received
sequence number stays in `[base - 1, top]` with at most `WINDOW` entries.

Two implementation details extend the basic ring model:

- **`base` advances on admit**, not on completion. Handler starts stay in
  sequence order, while a slow deferred request does not block later requests
  from starting. A deferred reply completing after the prune line is still
  sent, but not stored.
- **Admission refusals are recorded** like any other answer. Otherwise `base`
  would stall at a refused sequence number and park every successor. A re-send
  of a refused id replays the refusal; the caller retries with a fresh id.

### Fragmented streamed requests (assembly below the gate)

Requests larger than one datagram are split client-side into bulk-class `DATA`
fragments and reassembled server-side before the dedup gate. The gate, parking
logic, and handlers see only completed requests:

- Fragments carry `FIRST` on the first piece, `UNIT_END|LAST` on the last, and
  byte offsets. Continuations carry the 8-byte request id prefix.
- Out-of-order fragments buffer by offset. Total size is capped at the unit
  bound plus header slack; oversized requests return `CODE_TOO_LARGE`.
- Incomplete assemblies expire at the request deadline plus grace.
- One flow charge covers the whole message until completion; later fragments
  are numbering-only.

**Minting discipline:** a client must mint `seq` only *after* the flow charge
succeeds. Minting before a `NoCredit` refusal burns a sequence number and
stalls every subsequent request behind the gap.

### Sessions and NAT

- A `HELLO` from a new source address and port allocates a new session id and
  creates a fresh window.
- Sessions require no per-request timeout for correctness because each window
  is capped at `WINDOW` slots. An idle-session sweep reclaims stale windows as
  a memory optimization.
- If a NAT remaps a client mid-session, the client appears as a new source,
  sends `HELLO`, and starts at `seq = 0` with an empty window.

### Idempotency and large replies

The dedup cache does not pin 1 MiB reply bodies. Every operation declares an
idempotency bit at registration:

| Op class | Held single reply | No held payload (evicted or streamed) |
| --- | --- | --- |
| Idempotent (reads, content-addressed puts) | Replay stored reply | Re-run once (or resume live stream from retained frames) |
| Non-idempotent | Replay stored small reply | Refuse with `CODE_REPAIR_UNAVAILABLE`; never run twice |

Non-idempotent operations must have small replies; this contract is checked at
registration.

## Verification

- **Ring wrap:** advance `seq` past `WINDOW` twice and confirm the too-old
  error fires.
- **Gap parking:** jump `seq` ahead by 5 and confirm successors wait until PTO
  fills the gap.
- **Idempotent duplicate:** held reply replays; unheld reply inside deadline
  re-runs once.
- **Non-idempotent duplicate:** stored reply replays; handler executes once.
- **Session wrap:** re-`HELLO` allocates a new session with empty state at
  `seq = 0`.
- **Sustained load:** dedup stage cost stays flat over 65K chunks.

## See Also

- [protocol.md](protocol.md)
- [rpc-layer.md](rpc-layer.md)
- [config.md](config.md)
- [models.md](models.md)
