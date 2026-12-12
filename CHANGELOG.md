# Changelog

All notable changes to `radoxv/syncdata` are documented in this file.

## [Unreleased]

- No unreleased changes since `0.1.0`.

## 0.1.0

- Submodule `syncdata.clock` (`250000..250999`): opaque `ReplicaId`, `Dot`,
  bounded `LamportClock`, canonical sorted `VectorClock`, thread-safe
  heap-pinned Kulkarni `HybridClock` with overflow-free `SkewPolicy` and
  `physical_ns_from_unix`, and auto-compacting `DottedVersionVector` with
  canonical binary codecs.
- Submodule `syncdata.merkle` (`251000..251999`): canonical domain- and
  schema-separated crit-bit binary SHA-256 `MerkleTree` (`security.primitives.sha256`
  -> `inspect.Digest`) with $O(k \log N)$ subtree-pruning `diff()`, standalone
  verifiable `InclusionProof`, and thread-safe `storage.journal`-backed
  `ChangeJournal` with crash-recoverable compaction and explicit
  `err_cursor_expired`.
- Root module `syncdata` (`252000..252999`): ACI semilattice CRDTs (`GCounter`,
  `PNCounter`, total-order `LwwRegister`, add-wins `OrSet`, `MvRegister`),
  generic non-owning `Replica[T]`, `LocalReplica` and symmetric thread-safe
  `SharedReplica`, schema- and mode-bound delta `ChangeSet` preserving
  concurrent siblings and rejecting equivocating dots, freshness-checked
  `Conflict.resolve` retaining `ConflictProvenance`, causal-stability tombstone
  GC with `gc_horizon` delta resync guard, Merkle anti-entropy projection, and
  honest `guarantees_global_invariants() == false`.
- Submodule `syncdata.replica` (`253000..253999`): standard Raft consensus
  (§§5–8) with Raft §6 two-phase joint-consensus `Membership`, journal-backed
  `ReplicatedLog` (memory + `.fsync_data`/`.fsync_full` file-backed durability
  barrier, atomic `'SRCP'` snapshot checkpoint compaction, and term-checked
  suffix retention), SHA-256 `ReplicaSnapshot`, CRC32C-framed `RpcMessage` wire
  codec, explicit `pending_snapshot()` + `ack_applied()` host application
  boundary, per-round quorum-confirmed `.leader_linearizable_read_index` vs
  `.local_stale_read`, and deterministic `ClusterSim` built on `simulation`
  checking all 4 Raft safety invariants at every step.
- Verified locally with `make check`: `check-imports`, `check-docs`,
  `ext-probe` (GC + `-no-skip-unused` + `-gc none` ASan/LSan/UBSan), `fmt`,
  `vet`, 8 native unit/law suites + `examples/basic`, `lsan` (0 leaks), `tsan`
  (0 races), `vlint` schema v2 (72 rules, 0 diagnostics), `bridge-provenance`,
  `v -os windows -check`, `drift sweep` (0 issues), and 4 owner-approved
  DRIFT 0.3 contracts / 37 cases (`gate green`, 215 killed contract mutants).
