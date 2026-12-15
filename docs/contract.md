# Behaviour Contracts — `radoxv/syncdata`

DRIFT schema `0.3` is the sole authoritative behaviour contract for
`radoxv/syncdata`. Contracts live under `.drift/contracts/` using the local
profile `.drift/profiles/syncdata-api@1.toml`. README and module docs explain
the API; they never override approved contracts.

## Contract Inventory (4 contracts / 41 cases)

| Contract | Scope surface | Bound code | Indirect dependencies | Cases |
| --- | --- | --- | --- | --- |
| `.drift/contracts/syncdata-clock.toml` | `syncdata.clock` | `clock/clock.v`, `clock/hlc.v`, `clock/dvv.v` | `"none"` | 9 |
| `.drift/contracts/syncdata-merkle.toml` | `syncdata.merkle` | `merkle/merkle.v`, `merkle/batch.v`, `merkle/subtree.v`, `merkle/journal.v` | `"none"` | 11 |
| `.drift/contracts/syncdata-crdt.toml` | `syncdata` | `syncdata.v`, `crdt.v`, `changeset.v`, `conflict.v`, `snapshot.v` | `clock/clock.v`, `clock/hlc.v`, `clock/dvv.v`, `merkle/merkle.v` | 11 |
| `.drift/contracts/syncdata-replica.toml` | `syncdata.replica` | `replica/membership.v`, `replica/log.v`, `replica/raft.v`, `replica/sim.v` | `"none"` | 10 |

## Per-Operation Slot Semantics (for Owner Review)

- **`syncdata-clock.toml` (`250000..250999`):**
  - `lamport_causal_and_overflow`: `int_output`=final counter after tick+receive, `bool_output`=causal implication $L(a) < L(b)$, `error_code`=`250006` (`limit_exceeded`) on max_counter overflow with state unchanged (`bool_secondary`=true).
  - `vc_partial_order_and_merge`: `category`=partial order relation (`concurrent` before merge), `category_secondary`=`happens_after` after merge, `bool_output`=ACI merge laws hold, `int_output`=merged entry count.
  - `vc_bounds_and_roundtrip`: `bool_output`=canonical binary encode/decode round-trip identical across insertion orders, `bool_secondary`=1-byte-short `encode_into` fails atomically (`250010`), `error_code`=`250006` (`limit_exceeded`) on `max_replicas` cap with clock unchanged (`bool_tertiary`=true).
  - `hlc_monotonic_and_receive`: `bool_output`=strict monotonicity across equal/backward physical readings and remote receive ($h' > h \land h' > r$), `int_output`=logical counter after same-physical receive, `int_secondary`=physical_ns preserved.
  - `hlc_skew_and_logical_overflow`: `error_code`=`250007` (`conflict`) on remote future skew exceeding `max_skew_ns`, `int_output`=`250006` on `max_logical` overflow, `bool_output`=state untouched after both rejections.
  - `hlc_timestamp_roundtrip_and_unix`: `bool_output`=20-byte canonical `HybridTimestamp` encode/decode round-trip exact, `bool_secondary`=`physical_ns_from_unix` exact, `error_code`=`250008` (`invalid_input`) on negative Unix seconds.
  - `dvv_out_of_order_compaction`: `int_output`=pending dot count while gap open (`2`), `int_secondary`=pending dot count after gap filled (`0`), `int_tertiary`=contiguous counter after compaction (`3`), `bool_output`=all dots contained before & after compaction.
  - `dvv_merge_and_compare`: `bool_output`=DVV join associative/commutative/idempotent and matches exact dot-set oracle, `category`=`concurrent` before merge, `category_secondary`=`equal` after symmetric merge.
  - `clock_zero_and_unset`: `int_output`=`250001` (unset config), `int_secondary`=`250003` (zero `ReplicaId`), `error_code`=`250002` (`invalid_input`) on zero-value clocks.
- **`syncdata-merkle.toml` (`251000..251999`):**
  - `merkle_order_independent_root`: `bool_output`=identical root digest across reversed/shuffled insertion permutations, `bool_secondary`=different root after modifying one value, `int_output`=live entry count.
  - `merkle_domain_schema_separation`: `bool_output`=different `schema_version` produces distinct root, `bool_secondary`=different `domain_tag` produces distinct root, `error_code`=`251005` (`conflict`) on cross-schema `diff`, `int_output`=`251006` on cross-domain `diff`.
  - `merkle_subtree_diff_pruning`: `int_output`=modified count (`1`), `int_secondary`=only_in_left (`1`), `int_tertiary`=only_in_right (`1`), `bool_output`=`subtrees_skipped > 0` proving subtree pruning on shared keys, `bool_secondary`=exact match against brute-force diff oracle.
  - `merkle_proof_verify_and_roundtrip`: `bool_output`=valid inclusion proof verifies against root/schema/domain, `bool_secondary`=binary encode/decode round-trip verifies identically, `error_code`=`251007` (`not_found`) on missing key.
  - `merkle_proof_tamper_rejected`: `error_code`=`251008` (`conflict`) on tampered value, `int_output`=`251008` on tampered sibling byte, `int_secondary`=`251006` on wrong `domain_tag`, `int_tertiary`=`251005` on wrong `schema_version`.
  - `journal_incremental_delta_sync`: `int_output`=total replayed records across paginated `since` calls (`4`), `int_secondary`=final `last_seq` (`4`), `bool_output`=`has_more` true on bounded first page and false on final page, `bool_secondary`=reconstructed KV matches oracle.
  - `journal_compaction_expired_cursor`: `error_code`=`251009` (`conflict`) when `cursor.seq < compacted_through_seq`, `int_output`=records returned for valid post-compaction cursor (`2`), `bool_output`=reopen from persisted journal bytes preserves `compacted_through_seq`.
  - `journal_cursor_validation_and_cancel`: `error_code`=`251014` (`canceled`) on canceled `bctx.Context`, `int_output`=`251010` on future `cursor.seq > last_seq`, `int_secondary`=`251005` on mismatched cursor `schema_version`.
  - `merkle_zero_and_unset`: `int_output`=`251001` (unset config), `error_code`=`251002` (`invalid_input`) on zero-value tree/journal/proof, `int_secondary`=`251004` on `max_entries` cap with tree unchanged (`bool_output`=true).
  - `merkle_batch_dirty_ancestors_and_atomicity`: `bool_output`=`put_batch` root and inclusion proofs bit-identical to sequential oracle, `bool_secondary`=single-pass dirty-ancestor rehash count exact (`2*N - 1`), `int_output`=`251003` on `.unset` batch op, `error_code`=`251004` (`limit_exceeded`) on transitory `max_entries` overflow leaving tree and root intact (`bool_tertiary`=true).
  - `merkle_subtree_wire_sync_and_tamper`: `int_output`=modified (`1`), `int_secondary`=only_in_local (`1`), `int_tertiary`=only_in_remote (`1`) from multi-round wire `export_subtree`/`decode_subtree_snapshot`/`diff_subtree` matching in-memory `diff` (`bool_output`=true) with `subtrees_skipped > 0` (`bool_secondary`=true), schema mismatch rejected (`251005`, `bool_tertiary`=true), and tampered subtree node digest rejected (`error_code`=`251011`, `corrupt`).
- **`syncdata-crdt.toml` (`252000..252999`):**
  - `counters_aci_and_bounds`: `int_output`=`GCounter` merged value (`12`), `int_secondary`=`PNCounter` merged value (`7`), `error_code`=`252005` (`limit_exceeded`) on `max_per_replica` breach, `int_tertiary`=`252006` (`err_overflow`) on `PNCounter` i64 boundary overflow, `bool_output`=ACI laws hold, `bool_secondary`=counter state unchanged on rejection.
  - `lww_register_total_order_and_tombstone`: `bool_output`=higher HLC wins deterministically (including tie-break by `ReplicaId`, tombstone > live, and payload bytes on identical full timestamps), `bool_secondary`=tombstone with newer HLC deletes value and converges across replicas, `bool_tertiary`=ACI laws hold in both operand orders.
  - `orset_add_wins_and_causal_remove`: `bool_output`=concurrent `add` beats `remove` (add-wins), `bool_secondary`=causal `remove` after observing dot removes element, `bool_tertiary`=re-merging stale state does not resurrect removed element.
  - `mv_conflict_resolve_provenance`: `int_output`=concurrent sibling count (`2`), `int_secondary`=superseded branches recorded in `ConflictProvenance` (`2`), `int_tertiary`=`252016` (`err_conflict_unresolved`) when reading conflicted key before resolution, `error_code`=`252018` (`conflict`, `err_stale_conflict`) when applying stale resolution after a third concurrent sibling arrives, `bool_output`=fresh resolution clears conflict and applies chosen value, `bool_secondary`=provenance resolver/domain/reason preserved.
  - `changeset_delta_sync_and_schema`: `int_output`=delta entries applied (`2`), `bool_output`=delta sync converges identically to full state `merge` (including binary round-trip), `error_code`=`252004` (`conflict`) on `schema_version` mismatch, `int_secondary`=`252017` (`err_conflict_mode_mismatch`) on cross-mode `ChangeSet` apply, leaving target replica untouched (`bool_secondary`=true).
  - `tombstone_gc_causal_stability`: `error_code`=`252011` (`conflict`) on unsafe premature horizon (tombstone retained), `int_output`=reclaimed tombstones under valid `stable_horizon` (`1`), `int_secondary`=`252010` under `.never_gc`, `bool_output`=replaying both a stale full merge and a stale encoded `ChangeSet` does not resurrect reclaimed key while a genuinely new concurrent dot survives.
  - `generic_replica_and_merkle_bridge`: `int_output`=merged `Replica[i64]` max-semilattice state (`42`), `bool_output`=`LocalReplica.build_merkle_tree()` roots equal after convergence, `bool_secondary`=`guarantees_global_invariants() == false`.
  - `invalid_resolution_and_no_conflict`: `error_code`=`252008` (`conflict`) on `conflict()` when single value, `int_output`=`252009` on out-of-range branch index or unset strategy, `bool_output`=replica state unchanged.
  - `crdt_zero_and_unset`: `int_output`=`252001` (unset config), `error_code`=`252002` (`invalid_input`) on zero-value CRDTs/`LocalReplica`/`ChangeSet`, `int_secondary`=`252005` on `max_keys` cap.
  - `paginated_snapshot_c1_and_gc`: `bool_output`=`has_gc_horizon()` and `gc_horizon()` populated post-GC, `int_secondary`=`252011` (`err_unsafe_gc_horizon`) on lagging delta export, `error_code`=`252022` (`conflict`, `err_snapshot_incomplete`) on partial-page merge attempt, `int_output`=pinned snapshot entry count (`10`), `bool_secondary`=multi-page wire staging + single atomic merge matches in-memory `merge` oracle Merkle root identically despite concurrent source mutation, `bool_tertiary`=page-2/3 keys preserved (invariant C1), GC'd key not resurrected, post-pin key absent, concurrent local key preserved.
  - `snapshot_guards_and_epoch`: `int_output`=`252021` (`err_page_order`) on out-of-order first page, `int_secondary`=`252023` (`err_digest_mismatch`) on tampered page body, `bool_secondary`=cross-generation page rejected (`252019`), `int_tertiary`=`252019` (`err_generation_mismatch`) on local generation drift with target untouched (`bool_output`=true), `error_code`=`252020` (`conflict`, `err_membership_epoch_mismatch`) after `advance_membership_epoch` leaving target intact (`bool_tertiary`=true).
- **`syncdata-replica.toml` (`253000..253999`):**
  - `log_term_index_and_truncation_guard`: `int_output`=last log index (`3`), `int_secondary`=`253006` (`err_log_gap`), `int_tertiary`=`253007` (`err_term_regression`), `error_code`=`253008` (`conflict`, `err_committed_truncation`), `bool_output`=reopen from `storage.journal` bytes recovers exact entries.
  - `membership_joint_quorum_overlap`: `int_output`=distinct union `voter_count()` in `.joint` (`{1,2,3} -> {2,3,4}` => `4`), `bool_output`=joint quorum requires majority in BOTH `C_old` and `C_new` (duplicates ignored), `bool_secondary`=every `C_old,new` quorum intersects `C_old` and `C_new`, `error_code`=`253009` (`conflict`) on overlapping joint change, `int_secondary`=`253010` on finalize when `.simple`.
  - `snapshot_compaction_and_digest_tamper`: `int_output`=snapshot `last_included_index` (`4`), `bool_output`=install advances follower and ignores stale snapshot monotonically, `bool_secondary`=binary round-trip verifies, `error_code`=`253012` (`corrupt`) on tampered snapshot byte.
  - `rpc_wire_roundtrip_and_tamper`: `int_output`=all `6` Raft `RpcKind`s round-trip across binary `encode_into` / `decode_rpc_message` (destroying sender message before receiver `step`), `bool_output`=all fields/entries/snapshot preserved, `bool_secondary`=one-byte-short `encode_into` leaves `dst` untouched (`253019`), `error_code`=`253018` (`corrupt`) on tampered RPC frame.
  - `raft_election_and_replication`: `int_output`=distinct leaders elected in active term (`1`), `int_secondary`=committed and applied command count across all 3 nodes (`3`), `bool_output`=all 3 nodes apply identical commands and pass all 4 safety invariants.
  - `raft_partition_heal_safety`: `bool_output`=minority-partitioned old leader cannot commit writes while majority elects new leader and commits, `bool_secondary`=after `heal_all()`, deposed leader steps down and converges with 0 safety violations, `int_output`=committed entries on majority (`2`).
  - `raft_figure8_current_term_commit`: `bool_output`=after leader witnesses a quorum of `AppendEntriesResp` ACKs covering an uncommitted prior-term entry (and zero current-term entries), `commit_index` does NOT advance (Raft §5.4.2), `bool_secondary`=once a current-term entry reaches quorum, both entries commit, `bool_tertiary`=restarted node from durable journal cannot double-vote in the same term.
  - `raft_joint_reconfiguration_live`: `bool_output`=3-node cluster safely reconfigures via `.config_joint` -> `.config_simple` (`C_new` never appended before joint commit) with all 4 safety invariants intact, `bool_secondary`=removed leader `1` steps down upon `C_new` commit, `int_output`=final voter count (`3`), `items`=`[2, 3, 4]`, `category`=`simple`.
  - `raft_read_index_vs_stale_and_cancel`: `error_code`=`253015` (`unavailable`) when partitioned deposed leader or lagging `applied_index` attempts `.leader_linearizable_read_index`, `bool_output`=active leader confirms ReadIndex after quorum heartbeat + `ack_applied` with `is_linearizable == true`, `bool_secondary`=`.local_stale_read` returns `is_linearizable == false`, `bool_tertiary`=step-down invalidates pending ReadIndex rounds before delayed ACKs arrive, `int_output`=`253020` on canceled context.
  - `replica_zero_and_unset`: `int_output`=`253001` (unset config), `error_code`=`253002` (`invalid_input`) on zero-value `RaftReplica`/`ReplicatedLog`/`Membership`/`ClusterSim`, `int_secondary`=`253004` (`err_not_leader`) on follower `propose`.

## Assurance Rules

- Every contract declares explicit `scope.indirect` (`"none"` or explicit file
  array, never `"unknown"`) and binds its complete owning production source
  files (verified by `drift sweep .drift/contracts --root . --json`).
- Error cases record `writes = []` and assert decimal error codes
  (`250000..254999`) plus canonical `base.errors.Code` category names.
- Agents NEVER run `drift approve` on the owner's behalf; only the repository
  owner seals `.drift/config.toml` and `.drift/contracts/syncdata-*.toml`.
- `verified` means every case expectation passed against fresh bridge
  observations; `killed` measures sensitivity to DRIFT contract mutants, not an
  implementation mutation score.
