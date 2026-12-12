# Architecture — `radoxv/syncdata`

`radoxv/syncdata` is a Phase-07 V6 repository delivering explicit causality,
canonical Merkle snapshot comparison and incremental change logs, local-first
CRDT synchronization with conflict provenance, and Raft consensus replication
with deterministic cluster simulation.

## 1. Layered Acyclic DAG

```text
syncdata (root — Layer 1, V6 surface: syncdata, P2)
  │  CRDTs, ChangeSet, Conflict, LocalReplica, SharedReplica, Tombstone GC
  ├─────────────────────────┐
  ▼                         ▼
syncdata.clock         syncdata.merkle          syncdata.replica
(Layer 0 — P2)         (Layer 0 — P2)           (Layer 0 — P2, independent)
Lamport, VectorClock,  Canonical Crit-Bit       Raft, ReplicatedLog,
HybridClock, Dot, DVV  MerkleTree, Proofs,      Joint Membership, Snapshot,
                       Diff, ChangeJournal      RpcMessage wire codec, ClusterSim
  │                         │                         │
  └─────────────────────────┴─────────────────────────┘
                            ▼
Phase 01..07 allow-listed lower layers ONLY:
  base.{clock,context,errors}, memory, kernels.{bits,bytes,random}, codec,
  collections.tree, storage.{journal,pages}, state, inspect, security.primitives,
  simulation (+ V vlib sync/time)
```

- **Zero cycles, zero cross-coupling:** `syncdata.clock`, `syncdata.merkle`,
  and `syncdata.replica` are independent Layer-0 submodules with zero internal
  `syncdata` imports; root `syncdata` (Layer 1) imports `syncdata.clock` and
  `syncdata.merkle`. Neither `syncdata` nor `syncdata.replica` imports the
  other. `python3 tools/check_imports.py` enforces this exact DAG and rejects
  bare submodule imports (`clock`, `merkle`, `replica`) and all forbidden
  dev/downstream/peer dependencies.
- **Zero `vlib` shadowing:** submodule directories `clock/`, `merkle/`, and
  `replica/` never collide with V standard library top-level modules (verified
  by `build-submodule-vlib-conflict` in `vlint.toml`).
- **No hidden network or background threads:** `syncdata.replica` is a Sans-I/O
  protocol core (`RaftReplica`) producing explicit outbound `RpcMessage`s,
  paired with `ClusterSim` over `simulation.SimNet` + `simulation.VirtualClock`.

## 2. Progressive Dogfooding of Lower Layers

| Concern | Reused upstream primitive | Module(s) |
| --- | --- | --- |
| Structured semantic error codes | `base.errors` (`errors.new_literal`, `errors.destroy_error`) | all |
| Cooperative cancellation & deadlines | `base.context` (`bctx.Context`) | `syncdata.merkle`, `syncdata`, `syncdata.replica` |
| Checked integer arithmetic | `memory.checked_add_u64`, `memory.checked_mul_u64` | all |
| Canonical binary encoding & limits | `codec` (`Writer`, `Reader`, `Limits`, `ChecksumPolicy`) | all |
| Byte comparison & hardware CRC32C | `kernels.bytes.equal_bytes`, `kernels.bits.crc32c*` | all |
| Deterministic seeded PRNG | `kernels.random` (`Seed`, `Algorithm`, `Rng`) | `syncdata.replica` |
| Zero-alloc FIPS 180-4 SHA-256 digests | `security.primitives.sha256` -> `inspect.Digest` | `syncdata.merkle`, `syncdata`, `syncdata.replica` |
| Durable CRC32C append-only log & snapshots | `storage.journal.Journal`, `storage.pages.DurabilityMode` | `syncdata.merkle`, `syncdata.replica` |
| Monotonic local state revisions | `state.Revision` | `syncdata`, `syncdata.replica` |
| Deterministic virtual clock, partitions & faults | `simulation` (`VirtualClock`, `SimNet`, `FaultInjector`, `Trace`) | `syncdata.replica` (`ClusterSim`) |

## 3. Separation of Convergence vs Consensus

1. **Eventual convergence (`syncdata`):** offline-capable local-first CRDTs
   (`GCounter`, `PNCounter`, `LwwRegister`, `OrSet`, `MvRegister`, `Replica[T]`,
   `LocalReplica`, `SharedReplica`) guarantee associative, commutative,
   idempotent joins without coordination. They explicitly cannot enforce global
   invariants (`guarantees_global_invariants() == false`).
2. **Linearizable coordination (`syncdata.replica`):** standard Raft consensus
   with two-phase joint membership (`C_old -> C_old,new -> C_new`), current-term
   commitment rules, SHA-256 snapshots, and quorum-confirmed ReadIndex enforces
   total log ordering and linearizability when global invariants are required.

## 4. Explicit Non-Goals

- No invented consensus protocol and no unverified wall-clock leader leases.
- No bundled network transport, TLS stack, or peer authentication layer.
- No competing assurance gate outside DRIFT (`.drift/contracts/*.toml`).
