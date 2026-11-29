# Cerberus — Architecture Decisions

Append-only. Each entry records what was decided, what was rejected, and why.
Never rewrite history here — if a decision is reversed, add a new entry that
supersedes the old one and mark the old one.

Format: context → decision → alternatives rejected → consequences.

---

## ADR-001 — Implement Raft from the paper, not a library

**Status:** Accepted · 2026-08-06

**Context.** The project needs a consensus layer. `hashicorp/raft` and
`etcd/raft` are both mature and would work.

**Decision.** Implement Raft from the paper.

**Rejected.**
- *`hashicorp/raft`* — reduces the project to configuring a library. The
  understanding this project exists to produce would not happen.
- *Paxos / Viewstamped Replication* — worse specified, far worse documented, and
  the learning-per-hour is lower. Multi-Paxos in particular has no canonical
  description precise enough to implement against.
- *A homegrown protocol* — unverifiable, and nobody should trust it.

**Consequences.** Longest path to a working system, and the debugging is the bulk
of the schedule. Accepted deliberately: that debugging *is* the deliverable.

---

## ADR-002 — The Raft core is a pure, deterministic state machine

**Status:** Accepted · 2026-08-06

**Context.** The natural Go design is a goroutine per peer with timers and
channels. It is also the design under which a bug that appears once in 400 runs
can never be reproduced.

**Decision.** The core exposes `Tick`/`Step`/`Ready`/`Advance` and contains no
goroutines, no timers, and no I/O. It returns descriptions of work; an outer
driver loop performs the side effects. This follows `etcd/raft`.

**Rejected.**
- *Goroutine-per-peer with real timers* — simpler to write, impossible to debug.
  Failures are irreproducible, and "fixes" that merely narrow the race are
  indistinguishable from real ones.
- *Goroutines with a mockable clock interface* — better, but scheduling
  nondeterminism remains. Doesn't get to reproducibility.

**Consequences.**
- A whole cluster runs in one goroutine under a simulated clock; runs reproduce
  byte-for-byte from a seed. This is what makes `docs/TESTING.md` possible.
- The `Ready` contract structurally enforces persist-before-send (I5).
- Cost: the driver loop is fiddlier, and the discipline must hold everywhere. One
  `time.Now()` in the core silently destroys it.

---

## ADR-003 — Build the deterministic harness before the algorithm

**Status:** Accepted · 2026-08-06

**Context.** The instinct is to get a leader elected first and add tests after.

**Decision.** The simulated network, clock, and cluster harness are built on Day
2, against a stub node, before any Raft logic exists.

**Rejected.** *Harness after a working happy path* — this is the standard order
and it means doing the hardest debugging of the project without the tool that
makes it tractable. By the time it hurts enough to build the harness, there are
several interacting bugs.

**Consequences.** Two days before anything visibly "works." Every bug after that
is reproducible from a seed.

---

## ADR-004 — Single-server membership changes, not joint consensus

**Status:** Accepted · 2026-08-06

**Context.** The paper describes joint consensus (§6); Ongaro's thesis (§4.1)
describes the simpler single-server approach.

**Decision.** Single-server changes. One node added or removed at a time, so old
and new majorities always overlap.

**Rejected.** *Joint consensus* — handles simultaneous multi-node changes, needs a
two-phase `C_old,new` configuration, materially more complex, and this project has
no use case requiring it.

**Consequences.** Cannot swap multiple nodes atomically; changes are serialized.
Requires learner state so a new empty node doesn't stall elections while it
catches up.

---

## ADR-005 — ReadIndex for linearizable reads, not lease reads

**Status:** Accepted · 2026-08-06

**Context.** Serving reads from the leader's memory is not linearizable — a
partitioned ex-leader will serve stale data. Two standard fixes exist.

**Decision.** ReadIndex: confirm leadership via a heartbeat round to a majority,
wait for `lastApplied >= readIndex`, then read locally.

**Rejected.** *Lease reads* — faster (no heartbeat round) but correctness depends
on bounded clock drift between nodes. Trading a safety assumption for latency is
not a trade worth making before the safe version demonstrably works. Listed as a
stretch goal in `docs/ROADMAP.md`.

**Consequences.** One heartbeat round per read batch, amortizable across
concurrent reads. No log append, so still much cheaper than routing reads through
consensus.

---

## ADR-006 — Append-only log + in-memory map, no custom storage engine

**Status:** Accepted · 2026-08-06

**Context.** A real KV store needs a real storage engine — an LSM tree or B-tree
with its own compaction and cache management.

**Decision.** Append-only log with `[len][crc32][payload]` framing, in-memory map
for the state machine. Snapshots serialize the map.

**Rejected.**
- *Custom LSM tree* — a genuinely interesting project, and a separate one. Would
  consume the whole schedule and add nothing to the consensus work.
- *Embedding Pebble or BoltDB* — reasonable, but adds a large dependency and
  operational surface for no learning benefit at this scale.

**Consequences.** Dataset must fit in memory. Fine — `docs/PRD.md` explicitly
scopes this out, and every hour saved goes to correctness work.

---

## ADR-007 — Verification by deterministic fault injection + linearizability checking

**Status:** Accepted · 2026-08-06

**Context.** How do we know it's correct? Most portfolio Raft implementations
answer "the tests pass," where the tests exercise the happy path.

**Decision.** Three layers:
1. Invariant checkers for the five Raft safety properties, asserted after every
   step of every run.
2. Randomized fault injection — partitions, crashes, delays, drops, duplicates —
   all seeded.
3. Machine-checked linearizability (Porcupine) over the resulting client
   histories.

**Rejected.**
- *Happy-path integration tests only* — the common approach; catches almost none
  of the bugs that matter.
- *TLA+ specification* — genuinely rigorous, and verifies the *design* rather than
  the *implementation*. The Raft design is already verified in the paper; our bugs
  will be in the code.
- *Jepsen* — the right tool for a production system, heavyweight for this scale,
  and it can't reach the in-process determinism that makes bugs reproducible here.

**Consequences.** This is what makes the project uncommon. Layers 1 and 2 need the
harness from ADR-003. Expect the first randomized run to fail immediately — that's
it working.

---

## ADR-008 — gRPC with a hand-written codec, not generated protobuf

**Status:** Accepted · 2026-11-17

**Context.** `ARCHITECTURE.md` §7 calls for gRPC. The usual route is `.proto`
files plus `protoc` code generation, which adds a toolchain step and a pile of
generated code to a repository whose point is that every line can be read.

**Decision.** Use `google.golang.org/grpc` for transport, with its service
descriptors written by hand and a registered custom codec (`internal/wire`). Raft
messages and log entries use a hand-rolled big-endian binary layout; the small
client API (`internal/api`) uses JSON. Both ends select the codec through the
`cerberus` content-subtype.

**Rejected.**
- *Generated protobuf* — correct and standard, but the schema is a dozen fields
  and the generated code would be larger than everything it replaces.
- *`net/rpc` / raw TCP framing* — fewer dependencies, but loses HTTP/2
  multiplexing, flow control and reconnection that the transport relies on.
- *JSON for Raft traffic too* — entries are raw bytes; base64 inflation on the hot
  path is pure cost.

**Consequences.** The wire format is documented by one file (`wire.go`) and
fuzzed against truncation. It is not interoperable with other languages without a
reimplementation — irrelevant here. The log storage layer reuses the same entry
encoding, so there is exactly one definition of how an `Entry` becomes bytes.

---

## ADR-009 — A snapshot travels as one message; chunking belongs to the transport

**Status:** Accepted · 2026-11-17

**Context.** The paper's `InstallSnapshot` has `offset` and `done` fields so a
large snapshot can be sent in pieces.

**Decision.** `MsgSnap` carries the whole snapshot. The gRPC transport streams it
in HTTP/2 frames underneath, which is the same chunking one layer down. The core
has one fewer piece of per-follower state (a transfer cursor) and one fewer
failure mode (a half-received snapshot that must be discarded on leader change).

**Rejected.** *Chunked `InstallSnapshot` in the core* — faithful to the paper and
necessary if the transport had a message size cap; gRPC's cap is configurable and
set to 1 GiB (`transport.MaxMessage`).

**Consequences.** A snapshot must fit in memory on both ends, which `ADR-006`
already requires of the whole dataset. A leader sends at most one snapshot per
follower per election timeout (`snapshotInFlight`), so a slow follower does not
cause a retransmission storm.

---

## ADR-010 — `commitIndex` alone never forces a HardState write

**Status:** Accepted · 2026-11-17

**Context.** `HardState` carries `Term`, `Vote` and `Commit`, and was rewritten
whenever any of them changed. Writing it costs an atomic file replace: write
temp, fsync, rename, fsync the directory. `commitIndex` changes on almost every
batch. The first end-to-end benchmark measured 121 writes/s, almost all of it
fsync time.

**Decision.** Only a change in `Term` or `Vote` produces `Ready.HardState`.
`Commit` is written whenever one of those is, but never on its own.

**Rejected.** *Persisting `commitIndex` every time* — Figure 2 does not list it
as persistent state, and it is re-derivable: a restarted node relearns it from the
leader's next `AppendEntries`, and a lone leader recommits via its election
no-op. *Appending it to the log file* — cheaper than a file replace, but it would
still be an fsync per commit for information nobody needs after a crash.

**Consequences.** After a restart a node's state machine is rebuilt only as far as
the leader tells it, not as far as it last knew. Nothing acknowledged to a client
depends on it (acknowledgement follows commit, which required a majority of
durable *entries*). Throughput went from 121 to several thousand writes/s.

---

## ADR-011 — Configuration entries carry the whole configuration

**Status:** Accepted · 2026-11-17

**Context.** ADR-004 chose single-server changes. A conf-change entry can encode a
delta ("add node 4") or the full resulting configuration.

**Decision.** The entry's `Data` is the complete `ConfState` — voters and
learners — and the node's current configuration is simply the last conf entry in
its log (or the snapshot's, or the founding peers). It is adopted on *append*, and
recomputed from the log after any truncation or snapshot restore.

**Rejected.** *Deltas* — compact, but a joining node replaying the log from index
1 would never learn the founding members, and a truncated conf entry would have to
be "undone" by inverse operations, which is where configuration bugs live.

**Consequences.** A joiner needs no out-of-band bootstrap; truncation and restart
are the same scan; the cost is a few extra bytes per change. Node *addresses* are
not part of the configuration (the core knows IDs only); they are replicated as a
state-machine command (`KindSetAddr`) so snapshots carry them.

Alongside this: a leader refuses a configuration change until it has committed an
entry of its own term (the thesis §4.1 bug fix), and only one change may be
uncommitted at a time.

---

## ADR-012 — CheckQuorum and the "disruptive server" rule

**Status:** Accepted · 2026-11-17

**Context.** `RAFT_DESIGN.md` §8 requires servers to ignore `RequestVote` while
they have recently heard from a leader. A removed server that never learned of its
removal keeps timing out with an ever-higher term and would otherwise depose a
healthy leader repeatedly. A *leader* has no "heard from a leader", so the rule
needs an equivalent.

**Decision.** `Config.CheckQuorum` (on in `cerberusd`): a leader that has not heard
from a quorum within an election timeout steps down, and while it is leader it
ignores vote requests. Followers ignore vote requests within an election timeout of
the last `AppendEntries`. In both cases the request is dropped *before* the
higher-term rule runs, so it cannot move the term either.

**Rejected.** *PreVote* — the more complete fix (a candidate asks "would you vote
for me?" without bumping any term), but it is a protocol addition beyond the
paper's §6 and the thesis' recommendation here is the lease rule. Without PreVote,
a partitioned node that rejoins with a higher term can still cost one extra
election; correctness is unaffected.

**Consequences.** CheckQuorum is off in the simulator by default so tests can hold
a stranded leader in its stale belief long enough to examine it
(`TestStaleRead`); the chaos and linearizability suites randomise it.

---

## ADR-013 — Dependencies: gRPC and Porcupine

**Status:** Accepted · 2026-11-17

`google.golang.org/grpc` (and the `protobuf` module it requires) for transport,
per ADR-008. `github.com/anishathalye/porcupine` for linearizability checking,
imported only by `test/linz` and `test/integration` — nothing under `internal/`
or `cmd/` depends on it. `CLAUDE.md` already named both.

---

## ADR-014 — Batching, pipelining and fast backup

**Status:** Accepted · 2026-11-17

**Decision.** Three standard optimisations, added only after every correctness
step was green (`RAFT_DESIGN.md` §10 step 10):

1. **Batching.** `Propose` appends and marks the leader dirty; `Ready()` flushes
   one `AppendEntries` per follower. The server's driver loop handles every
   already-queued event before draining `Ready`, so one fsync and one round of
   messages serve every request that arrived during the previous fsync.
2. **Pipelining.** A follower that has acknowledged our log is in *replicating*
   state: the next message is aimed past the last one sent, without waiting for
   its acknowledgement. A rejection drops it back to *probing*.
3. **Fast backup.** A rejection carries `RejectIndex`/`RejectTerm`; the leader
   skips a whole conflicting term per round trip.

Messages are also capped (`MaxAppendBytes`) so a lagging follower is fed in pieces.

**Consequences.** The size cap made one rule load-bearing that had been
decorative: `commitIndex = min(leaderCommit, index of last new entry)`. Before the
cap, no reachable schedule made `leaderCommit` exceed the last entry in a message,
so replacing the bound with the log's last index passed every test (an equivalent
mutant). With capped messages the same mutation fails within a few dozen seeds.
See `DESIGN.md`.

---

## ADR-015 — The Raft core was written by the AI assistant, at the owner's explicit request

**Status:** Accepted · 2026-11-17

**Context.** `CLAUDE.md` §1 set this up as a learning project in which the owner
writes `internal/raft/**` and the assistant builds tooling and reviews. The owner
then asked for the project to be finished completely, without being kept in the
loop, explicitly overriding the review-only split.

**Decision.** Everything from `RAFT_DESIGN.md` §10 step 5 onward — including
snapshots, ReadIndex, membership changes, fast backup, pipelining and every change
to `internal/raft/**` — was implemented by the assistant. Steps 1–4 (log, skeleton,
election, replication and the Figure 8 commit rule) are the owner's.

**Consequences.** The project's *learning* goal (PRD §8) is not achieved by the
code existing. `docs/explainers/` and `docs/SELF_CHECK.md` were written to close
that gap, and the self-check questions are meant to be answered from memory,
unaided, before this project is described as understood. Treat the verification
results as evidence about the code, and the explainers as a reading list.

---
## Template

```markdown
## ADR-NNN — <short imperative title>

**Status:** Proposed | Accepted | Superseded by ADR-NNN · YYYY-MM-DD

**Context.** What forced a decision.

**Decision.** What was chosen.

**Rejected.** What else was considered, and the specific reason each lost.

**Consequences.** What this makes easy, what it makes hard, what it rules out.
```
