# Changelog

All notable changes to `radoxv/syncdata` are documented in this file.

## [Unreleased]

- Add a fail-closed Linux CI gate requiring 75% line coverage per executable library source file.
- **CI:** `make restart-check` verifies Raft log entries, votes, snapshot commit floors, and uncommitted suffix replacement across real process kills.


- **Tooling (`vlint.toml`):** enable `vlint 0.3.6` rules `mem-spawn-stack-addr-leak = "error"` (`vlang/v#35004`) and `mem-uninit-voidptr-hazard = "warn"` (76/76 rules).
- **CI (`v_deps`):** sync pinned dependency refs to v0.2.2 (storage), v0.4.2 (bench), v0.4.0 (inspect).
- Bump `tools/drift/cli-version` to `0.16.2` and enable `vlint 0.3.5` (74 rules: `build-prod-lto-perf`, `mem-unsafe-mut-alias-hazard`).

## 0.3.1
- Wire codecs (`changeset.v`, `crdt.v`, `snapshot.v`, `clock/clock.v`,
  `clock/dvv.v`, `merkle/journal.v`, `replica/membership.v`, `replica/log.v`,
  `replica/raft.v`): added pre-allocation remaining-byte bounds checks before
  allocating decoded slices in `decode_changeset`, `decode_orset`,
  `decode_mv_register`, and `decode_rpc_message`; enforced
  `origin.equal(dot.replica_id())` in `decode_changeset` and
  `decode_mv_register` and single-sibling-per-key `.lww_hybrid_clock`
  validation in `decode_changeset`; replaced $O(E^2)$ dot-equivocation scanning
  in `decode_changeset` with $O(E \log E)$ heapsort; enforced full
  `vv == dvv.base` bijection in `validate_snapshot_clock_invariants` (rejecting
  impossible `SSP1` page-0 clock pairs where `vv` disagrees with `dvv`'s
  contiguous base); enforced RPC kind/payload flag consistency in
  `decode_rpc_message`; derived `clock` codec element ceilings from frame length
  to avoid signed `int` overflow near `max_int`; and eliminated truncating
  `u32(int_limit)` comparisons and unchecked `int` length arithmetic across all
  decoders and log replay.
- CRDT & delta-interval hardening (`syncdata.v`, `delta_interval.v`): synced
  compacted third-party DVV contiguous counters into `VersionVector` during
  `merge_raw_state` via `lr_sync_vv_from_dvv`; switched
  `LocalReplica.build_merkle_tree` value-ceiling sizing to checked `u64`
  arithmetic (`err_overflow` on overflow); enforced monotonic causal frontier
  dominance on `ack_delta_peer_with_vv`, `register_delta_peer_with_vv`, and
  `reset_delta_peer_with_vv` (rejecting regressed or non-dominating `peer_vv`
  with `err_interval_expired` while keeping reordered older same-`seq` duplicate
  ACKs idempotent); and emitted all historically reduced sibling keys
  (`e.reduction_seq > 0`) during the `build_full_vv_peer_export` fallback scan.
- Raft hardening (`replica/raft.v`, `replica/log.v`, `replica/membership.v`):
  prevented concurrent `ReadIndex` starvation under dropped heartbeats by
  confirming all same-term pending reads with `read_id <= read_seq` within
  `[term_min_read_id, next_read_id)` (ignoring forged out-of-range `read_seq`
  and guarding `next_read_id == max_u64`) and propagating
  `latest_unconfirmed_read_id()` on pipelined `AppendEntries`; pre-validated
  inbound RPC structure, membership kind/phase correspondence, and outbound
  response capacity before term/role transitions and log/membership mutations;
  bounded `append_entries_resp` / `install_snapshot_resp` `match_index` against
  `last_index()` and guarded `max_u64` index/successor wraps in log entries,
  snapshots, and Raft proposals; and aligned `ReplicatedLog.install_snapshot`
  with per-list `max_nodes` membership bounds so Raft §6 voter swaps at capacity
  (`C_old ∪ C_new <= 2*max_nodes`) snapshot and recover cleanly.
- Added randomized untrusted wire property tests (`SCS1`, `SSP1`, `SVC1`,
  `SDV1`, `SMP1`, `SMS1`, `SRPC`) and defensive regression tests across
  `clock`, `merkle`, `syncdata`, and `replica`.

## 0.3.0

- Root module `syncdata` (`252024..252026`): added bounded per-peer
  delta-interval tracking and indexed `ChangeSet` export (`DeltaIntervalBuffer`,
  `DeltaIntervalConfig`, `DeltaOverflowPolicy`, `PeerDeltaWatermark`,
  `DeltaIntervalStats`, `DeltaKeyInterval`, `PeerDeltaExport`) using a
  coalescing recency slab and zero-tombstone backward-shift open-addressed hash
  index with inline `mut_seq` adaptive crossover (`16*d < N` indexed with
  `entry_hint` fast-hit vs sequential scan), full compaction RAM reclamation,
  per-peer monotonic `incarnation` fencing, causal acknowledgment frontiers
  covering local and relayed origins, sibling-reduction tracking, and separate
  GC-horizon vs unrepresented causal-removal (`removal_barrier_seq`) guards.
- Added opt-in per-peer tracking, indexed export, and receiver-side base
  frontier validation on `LocalReplica` and thread-safe `SharedReplica`
  (`enable_delta_intervals`, `has_delta_intervals`, `delta_interval_stats`,
  `register_delta_peer`, `register_delta_peer_with_vv`, `unregister_delta_peer`,
  `ack_delta_peer`, `ack_delta_peer_with_vv`, `reset_delta_peer`,
  `reset_delta_peer_with_vv`, `delta_peer_watermark`,
  `compact_delta_intervals`, `export_changeset_for_peer`,
  `export_changeset_for_peer_since`, `apply_peer_delta`) and
  `PinnedSnapshot.delta_seq()` for gap-free post-snapshot peer watermark
  recovery while strictly preserving `export_changeset_since` and
  `err_unsafe_gc_horizon` (`252011`).
- Hardened `.lww_hybrid_clock` `apply_changeset` with the same causal
  dot-survival filter as `merge`, added deterministic final `Dot` tie-breaking
  on identical LWW `(timestamp, tombstone, value)` tuples across write/merge/
  delta paths, and enforced `u32` wire-length representability in
  `ChangeSet.encoded_size` / `encode_into`.

## 0.2.0

- Root module `syncdata` (`252019..252023`): added monotonic mutation
  `generation()`, `membership_epoch()` / `advance_membership_epoch()`,
  `has_gc_horizon()` / `gc_horizon()` accessors, and epoch-checked
  `gc_tombstones_for_epoch()` on `LocalReplica` and `SharedReplica`.
- Added immutable source snapshot pinning (`PinnedSnapshot` with snapshot-wide
  SHA-256 commitment and `min_page_bytes()`), deterministic canonical paginated
  wire export (`PageLimits` bounding total wire frame bytes, `SnapshotPage`,
  `SnapshotPageView`, `decode_snapshot_page` with SHA-256 header+body integrity
  verification), and full-state receiver staging (`SnapshotStaging`) plus
  single atomic causal merge (`LocalReplica.merge_staged_snapshot` /
  `SharedReplica.merge_staged_snapshot`) verified against
  `expected_local_generation` so multi-page post-GC recovery never loses keys
  covered by the remote DVV (causal invariant C1) or mixes pages across source
  incarnations.
- Hardened `.lww_hybrid_clock` state merge to apply causal dot-removal filtering
  before LWW timestamp selection, preventing stale replays from resurrecting
  reclaimed values over newer concurrent dots.
- Submodule `syncdata.merkle`: added atomic incremental dirty-ancestor batch
  updates (`MerkleTree.apply_batch`, `MerkleTree.put_batch`, `MerkleBatchOp`,
  `BatchPutItem`, `BatchReport`) with full pre-validation/sequence simulation
  (including transitory `max_entries` overflow and borrowed-view snapshotting)
  and single-pass bottom-up rehashing of dirty internal ancestors only.
- Submodule `syncdata.merkle`: added wire-serializable bounded subtree export
  and remote comparison (`SubtreePrefix` + wire codec, `SubtreeLimits`,
  `SubtreeSnapshot`, `decode_subtree_snapshot`, `MerkleTree.export_subtree`,
  `MerkleTree.diff_subtree`, `MerkleTree.diff_subtree_checked`, `SubtreeDiff`)
  with structural `max_depth`, root-expansion, cross-round digest binding, and
  expanded internal node SHA-256 integrity checks.
- Tooling & CI: parameterized `Makefile` `ext-probe` against `$(VERSION)`,
  synced `.github/workflows/ci.yml` `v_deps`, and enabled
  `attach_drift_evidence: true` in `.github/workflows/release.yml`.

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
