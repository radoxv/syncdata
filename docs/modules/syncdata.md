# Module Specification: `syncdata` (Root)

- **Import:** `import syncdata`
- **V6 Surface:** `syncdata` (P2 Estendi)
- **DAG Layer:** Layer 1 (imports `syncdata.clock`, `syncdata.merkle`)
- **Error Code Range:** `252000..252999`

## Responsibility

Local-first state-based and delta-based CRDT synchronization, version vectors,
explicit schema-versioned delta `ChangeSet`s, conflict preservation and
provenance-retaining resolution, causal-stability tombstone garbage collection,
and Merkle anti-entropy projection:

- `version` (`pub const version = '0.3.0'`), `new_version_vector` helper over
  `syncdata.clock.VectorClock`.
- **Concrete Semilattice CRDTs** (associative, commutative, idempotent, all with
  canonical binary `encode_into` / `decode_*` and idempotent `destroy()`):
  - `GCounter` — grow-only distributed counter (`increment`, `value`, `merge`,
    `clone`, `encode_into`, `decode_gcounter`, `destroy`; `CounterConfig.validate`
    enforces `max_replicas * max_per_replica <= max_u64` so `value()` cannot overflow).
  - `PNCounter` — increment/decrement counter (`increment`, `decrement`,
    `value() !i64` exact difference before narrowing, `merge`, `clone`,
    `encode_into`, `decode_pncounter`, `destroy`).
  - `LwwRegister` — Last-Writer-Wins register ordered totally by
    `(clock.HybridTimestamp, tombstone > live, unsigned lexicographical bytes)`
    (`set() !bool`, `delete() !bool`, `value_view`, `is_tombstone`,
    `timestamp`, `merge`, `clone`, `encode_into`, `decode_lww_register`,
    `destroy`).
  - `OrSet` — Observed-Remove (Add-Wins) Set backed by
    `clock.DottedVersionVector` with separate `max_elements` and `max_tags`
    bounds (`add`, `remove`, `contains`, `len`, `element_at`, `merge`, `clone`,
    `encode_into`, `decode_orset`, `destroy`).
  - `MvRegister` — Multi-Value Register preserving concurrent sibling writes
    in canonical Dot order (`set`, `delete`, `has_conflict`, `sibling_count`,
    `sibling_at`, `merge`, `clone`, `encode_into`, `decode_mv_register`,
    `destroy`).
- **Generic Semilattice Container (`Replica[T]`):**
  - `new_replica[T](id, schema_version, initial, vv_cfg, join_fn, user_data)`
    for caller-supplied non-owning value CRDT types `T` without interface
    boxing; supports both `merge(&Replica[T])` and
    `merge_state(remote_state, &remote_vv)`.
- **Conflict Resolution with Provenance:**
  - `Conflict` & `ConflictBranchView` — immutable snapshot of competing
    concurrent sibling versions bound to `schema_version` and `domain_tag`
    (`origin`, `dot`, `hlc`, `value`, `is_tombstone`).
  - `Conflict.resolve(choice ResolutionChoice) !ResolvedConflict` — validates
    strategy (`.choose_branch`, `.custom_value`, `.keep_tombstone`), resolver
    identity, timestamp, and reason, returning a `ResolvedConflict` that
    preserves full `ConflictProvenance` (`schema_version`, `domain_tag`, key,
    `chosen_branch_index`, all superseded branches + decision).
- **Local-First Document Replica (`LocalReplica`) & Thread-Safe Wrapper
  (`SharedReplica`):**
  - Explicit `ConflictMode` (`.multi_value_explicit`, `.lww_hybrid_clock`),
    `TombstoneGcPolicy` (`.never_gc`, `.gc_after_causal_stability`),
    `ProvenanceOverflowPolicy` (`.reject_when_full`, `.evict_oldest`), and
    explicit `max_counter`.
  - `put`, `delete`, `get_value_copy_into`, `has_conflict`, `key_at`,
    `conflict`, `apply_resolution` (enforcing schema, domain, and exact
    sibling-dot freshness via `err_stale_conflict`), `merge`,
    `export_changeset_since`, `apply_changeset` (and `ChangeSet.apply_to`),
    `gc_tombstones(stable_horizon)`, `gc_tombstones_for_epoch(stable_horizon, expected_epoch)`,
    `has_gc_horizon`, `gc_horizon`, `generation`, `membership_epoch`,
    `advance_membership_epoch`, `pin_snapshot`, `snapshot_decode_limits`, `merge_staged_snapshot`,
    `enable_delta_intervals`, `has_delta_intervals`, `delta_interval_stats`,
    `register_delta_peer`, `register_delta_peer_with_vv`,
    `unregister_delta_peer`, `ack_delta_peer`, `ack_delta_peer_with_vv`,
    `reset_delta_peer`, `reset_delta_peer_with_vv`, `delta_peer_watermark`,
    `compact_delta_intervals`, `export_changeset_for_peer`,
    `export_changeset_for_peer_since`, `apply_peer_delta`,
    `build_merkle_tree`, `provenance_count`, `provenance_at`,
    `guarantees_global_invariants() bool` (always `false`).
  - **Per-Peer Delta-Interval Tracking & Indexed Export:**
    - `DeltaIntervalBuffer` (`new_delta_interval_buffer`, `record_key`,
      `record_gc_barrier`, `register_peer`, `unregister_peer`, `ack_peer`,
      `ack_peer_for_incarnation`, `reset_peer`, `peer_watermark`,
      `compact_acknowledged`, `export_peer_keys`, `removal_barrier_seq`,
      `stats`, `destroy`) — bounded coalescing recency slab + zero-tombstone
      backward-shift open-addressed hash index with explicit
      `DeltaIntervalConfig` (`max_peers`, `max_intervals`, `max_key_bytes`,
      `overflow_policy: DeltaOverflowPolicy` `.evict_oldest` /
      `.reject_when_full`, failing closed on `.unset`) and `DeltaKeyInterval`
      canonical key export. Under `.reject_when_full`, `compact_acknowledged()`
      requires at least one registered and acknowledged peer to reclaim slots.
    - `LocalReplica` / `SharedReplica` opt-in `enable_delta_intervals` tracks
      mutations atomically across `put`, `delete`, `apply_resolution`, `merge`,
      `apply_changeset`, `merge_staged_snapshot`, and `gc_tombstones` without
      changing `LocalReplicaConfig` or `export_changeset_since`.
    - `export_changeset_for_peer` and `export_changeset_for_peer_since` return
      an owned `PeerDeltaExport` (`from_seq`, `exported_seq`,
      `peer_incarnation`, `has_base_frontier`, `changeset`, `apply_to`, `len`,
      `destroy`) without advancing `ack_seq` until `ack_delta_peer` or
      incarnation-fenced `ack_delta_peer_with_vv` confirms durable delivery.
      Candidate discovery is $O(d)$ (with $O(1)$ `entry_hint` fast-hit and
      $O(\log N)$ fallback) when $16d < N$ and crosses over adaptively to an
      inline `mut_seq` sequential scan when $16d \ge N$ (or falls back to an
      $O(N)$ `peer_vv` scan when a historical plain ACK lacks an exact causal
      frontier; end-to-end export also clones `r.dvv` and any causal base
      frontier, sorts $d$ candidates in $O(d \log d)$, filters siblings, and
      copies payload bytes). Enforces `err_unsafe_gc_horizon` (`252011`),
      unrepresented causal-removal and direct-GC barriers
      (`removal_barrier_seq`), non-repeating peer `incarnation` fencing across
      reset and unregister/register cycles, `err_interval_expired` (`252024`),
      sibling-reduction emission, full causal frontier regression detection
      across local and relayed origins, and receiver-side `apply_peer_delta`
      base-frontier validation (`SCS1` raw `ChangeSet` transports across peer
      restarts must fence incarnations or apply via `apply_peer_delta`;
      restoring a peer from an earlier snapshot with an identical `VectorClock`
      that reverts prior sibling reductions must invoke `reset_delta_peer` or
      full snapshot resync). `PinnedSnapshot.delta_seq()` +
      `reset_delta_peer_with_vv` enable gap-free post-snapshot recovery.
  - **Immutable Snapshot Pin & Paginated Full-State Sync:**
    - `PinnedSnapshot` — immutable owned source snapshot pinning `entries`,
      `vv`, `dvv`, `gc_horizon`, `has_gc`, `conflict_mode`, `generation`,
      `membership_epoch`, and a snapshot-wide SHA-256 `snapshot_digest`
      (plus `min_page_bytes()`); concurrent mutations or tombstone GC on the
      source replica never affect a pinned snapshot.
    - `PageLimits{ max_records, max_bytes }`, `SnapshotPage`,
      `SnapshotPageView`, `decode_snapshot_page` — deterministic canonical
      paginated wire export (`SSP1`) where `max_bytes` bounds total encoded
      wire frame size (`>= 256` bytes) with SHA-256 integrity verification over
      header, `snapshot_digest`, domain, and body (integrity only, not peer
      authentication).
    - `SnapshotStaging` (`new_snapshot_staging`, `stage_page`) +
      `LocalReplica.merge_staged_snapshot(&staging, expected_local_generation)` —
      accumulates all pages of one pinned remote `snapshot_digest` (verifying
      total wire bounds, SHA-256 page and snapshot-wide commitments, VV/DVV/GC
      clock invariants, canonical LWW consistency, strict sequential cursors,
      canonical key ordering, and non-equivocating dots) before applying **one
      single atomic causal merge** verified against `expected_local_generation`
      and `membership_epoch` (existing `merge()` and `gc_tombstones()` remain
      epoch-unversioned for v0.1.0 compatibility).
  - `SharedReplica` mirrors the full `LocalReplica` read/write/conflict/merge/
    delta/GC/snapshot/Merkle surface under a heap-pinned `sync.Mutex`
    (`version_vector_clone`, `has_gc_horizon`, `gc_horizon_clone`,
    `generation`, `membership_epoch`, `advance_membership_epoch`,
    `gc_tombstones_for_epoch`, `snapshot_decode_limits`, `pin_snapshot`,
    `merge_staged_snapshot`, `enable_delta_intervals`, `has_delta_intervals`,
    `delta_interval_stats`, `register_delta_peer`,
    `register_delta_peer_with_vv`, `unregister_delta_peer`, `ack_delta_peer`,
    `ack_delta_peer_with_vv`, `reset_delta_peer`, `reset_delta_peer_with_vv`,
    `delta_peer_watermark`, `compact_delta_intervals`,
    `export_changeset_for_peer`, `export_changeset_for_peer_since`,
    `apply_peer_delta`, `provenance_clone_at`, etc.).
  - `ChangeSet` — canonical binary-serializable delta (`encode_into`,
    `decode_changeset` with explicit `ChangeSetLimits.max_counter` and
    `max_total_bytes`) strictly enforcing `schema_version`, `domain_tag`, and
    `conflict_mode` on apply.

## Error Codes (`252000..252999`)

| Constant | Code | Category | Meaning |
| --- | --- | --- | --- |
| `err_invalid_config` | `252001` | `.invalid_input` | Invalid bounds or `.unset` policy in `*Config` |
| `err_uninitialized` | `252002` | `.invalid_input` | Zero-value or destroyed CRDT/replica/changeset/conflict |
| `err_invalid_input` | `252003` | `.invalid_input` | Empty key, invalid timestamp/replica, or bad index |
| `err_schema_mismatch` | `252004` | `.conflict` | Schema version mismatch on `merge`, `apply_changeset`, or `apply_resolution` |
| `err_limit_exceeded` | `252005` | `.limit_exceeded` | Configured entry, replica, tag, sibling, per-replica counter, payload, or provenance cap reached |
| `err_overflow` | `252006` | `.invalid_input` | Counter arithmetic overflow or `PNCounter` i64 range overflow |
| `err_not_found` | `252007` | `.not_found` | Key or branch absent |
| `err_no_conflict` | `252008` | `.conflict` | `conflict()` called when fewer than 2 concurrent siblings exist |
| `err_invalid_resolution` | `252009` | `.invalid_input` | Invalid `ResolutionChoice` strategy, branch index, resolver, or reason |
| `err_gc_forbidden` | `252010` | `.conflict` | `gc_tombstones` invoked under `.never_gc` |
| `err_unsafe_gc_horizon` | `252011` | `.conflict` | `stable_horizon` is not dominated by local contiguous VV |
| `err_corrupt_encoding` | `252012` | `.corrupt` | Corrupt binary CRDT or `ChangeSet` encoding |
| `err_buffer_too_small` | `252013` | `.invalid_input` | Caller `dst` smaller than required byte count |
| `err_replica_mismatch` | `252014` | `.conflict` | Operation mismatched against target replica identity |
| `err_domain_mismatch` | `252015` | `.conflict` | Domain mismatch across replicas, changesets, or resolutions |
| `err_conflict_unresolved` | `252016` | `.conflict` | `get_value_copy_into` called on a key with >= 2 unresolved siblings |
| `err_conflict_mode_mismatch` | `252017` | `.conflict` | `ConflictMode` mismatch in `merge`, `apply_changeset`, or staged snapshot |
| `err_stale_conflict` | `252018` | `.conflict` | `apply_resolution` rejected because live sibling dot set changed |
| `err_generation_mismatch` | `252019` | `.conflict` | Source page generation mismatch or local generation drifted before `merge_staged_snapshot` |
| `err_membership_epoch_mismatch` | `252020` | `.conflict` | Membership epoch mismatch on `gc_tombstones_for_epoch`, `stage_page`, or `merge_staged_snapshot` |
| `err_page_order` | `252021` | `.conflict` | Out-of-order, duplicate, gap, or post-completion snapshot page cursor |
| `err_snapshot_incomplete` | `252022` | `.conflict` | `merge_staged_snapshot` called before all remote pages (`is_last`) were staged |
| `err_digest_mismatch` | `252023` | `.corrupt` | Snapshot page SHA-256 digest verification failed |
| `err_interval_expired` | `252024` | `.conflict` | Peer delta watermark predates `compacted_through_seq` or `peer_vv` regressed below acknowledged watermark |
| `err_peer_not_found` | `252025` | `.not_found` | Peer `ReplicaId` is not registered in the delta-interval tracker |
| `err_delta_tracking_disabled` | `252026` | `.conflict` | Delta-interval operation invoked before `enable_delta_intervals` |

## Boundaries & Guarantees

- **Strong Eventual Consistency only:** `LocalReplica.guarantees_global_invariants()`
  always returns `false`. Global uniqueness, non-negative account balances, or
  linearizable transitions require coordination via `syncdata.replica`.
- **Safe tombstone GC & stability attestation:** `stable_horizon` is a
  caller- or coordinator-attested lower-bound VectorClock across participating
  peers (local state alone cannot prove cluster-wide peer acknowledgment).
  Once reclaimed, causal removal dots remain permanently in `LocalReplica`'s
  `DottedVersionVector` so delayed stale merges or `ChangeSet`s never resurrect
  deleted keys while genuinely new concurrent dots survive. If a stale peer's
  `peer_vv` predates the replica's recorded GC horizon, `export_changeset_since`
  fails closed with `err_unsafe_gc_horizon`, directing callers to full `merge`
  or `MerkleTree` anti-entropy resync.
