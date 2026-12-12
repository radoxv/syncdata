# Module Specification: `syncdata.replica`

- **Import:** `import syncdata.replica`
- **V6 Surface:** `replica` (P2 Integra)
- **DAG Layer:** Layer 0 (zero internal `syncdata` imports; imports
  `simulation`, `storage.journal`, `security.primitives`, `base.*`, `codec`,
  `kernels.*`, `collections.*`, `state`, `inspect`)
- **Error Code Range:** `253000..253999`

## Responsibility

Standard **Raft** consensus (Ongaro & Ousterhout, 2014, §§5–8 — no invented
consensus protocol), durable memory- or file-backed `ReplicatedLog`, Raft §6
two-phase joint-consensus membership transitions, SHA-256 verified
log-compaction snapshots, canonical `RpcMessage` wire serialization, explicit
Raft §8 ReadIndex vs stale-read consistency policies, and the mandatory
deterministic cluster simulator (`ClusterSim` built on `radoxv/simulation`):

- `Membership` — Raft §6 configuration (`MembershipPhase`: `.unset`, `.simple`,
  `.joint`) enforcing sorted unique non-zero voter IDs, strict majority quorum
  in `.simple`, dual majority ($C_{\text{old}} \land C_{\text{new}}$) in
  `.joint`, distinct union `voter_count()` for status, one-change-at-a-time
  transitions (`begin_joint_change`, `finalize_joint_change`), and
  `verify_quorum_overlap`.
- `ReplicatedLog` — persistent Raft log backed by `storage.journal.Journal`
  (CRC32C framed; `open_replicated_log_memory`, `open_replicated_log_file`,
  `open_replicated_log_memory_from_bytes`, `sync()`) enforcing contiguous
  indices, non-decreasing terms, `matches(prev_index, prev_term)`, Raft
  `append`/`truncate_from` with committed-entry protection
  (`err_committed_truncation`), snapshot prefix compaction, and crash-recovery
  reopen.
- `ReplicaSnapshot` — SHA-256 verified (`security.primitives.sha256` ->
  `inspect.Digest`) checkpoint binding `(last_included_index,
  last_included_term, membership, state_bytes)` with `verify()`,
  `encode_into`, and `decode_replica_snapshot`.
- `RpcMessage` — owned Sans-I/O Raft wire message with canonical
  `encoded_size()`, `encode_into(mut dst)`, `decode_rpc_message(...)`,
  `entry_at(i)`, and `snapshot_clone()`, enabling real cross-process host
  transports.
- `RaftReplica` — Sans-I/O explicit-message Raft node (`new_raft_replica`,
  `open_raft_replica_file`, `restart_raft_replica_from_bytes`) with explicit
  deterministic election RNG (`election_seed`, `rng_algorithm`),
  `max_append_batch`, `max_pending_reads`, and persist-before-send discipline:
  - `status() ReplicaStatus`
  - `propose(cmd []u8) !u64` (leader-only; Raft §5.4.2 current-term commit rule)
  - `propose_membership_change(next_voters []u64) !u64` (two-phase joint
    consensus: `.config_joint` -> commit -> `.config_simple`; removed leader
    steps down on `C_new` commit)
  - `request_read_index(ctx &bctx.Context) !u64` &
    `complete_read(read_id, mode) !ReadResult` supporting
    `.leader_linearizable_read_index` (requires committed entry in
    `current_term`, fresh distinct-voter quorum heartbeat ack under active
    configuration, no intervening step-down, AND `applied_index >= read_index`)
    vs explicit `.local_stale_read` (`is_linearizable == false`)
  - `tick_election() !`, `tick_heartbeat() !`, `step(msg &RpcMessage) !`,
    `sync() !`, `outbound_count()`, `pop_outbound() !(RpcMessage, bool)`
  - `next_committed_entry() !(LogEntry, bool)`,
    `pending_snapshot() !(ReplicaSnapshot, bool)`, and `ack_applied(index u64) !`
    (explicitly separating log/snapshot persistence from host state-machine
    application and blocking linearizable reads and subsequent entry delivery
    until the host restores and acknowledges any installed snapshot)
  - `create_snapshot(state_bytes []u8) !ReplicaSnapshot` &
    `install_snapshot(snap &ReplicaSnapshot) !bool` (compacting the backing
    `storage.journal.Journal` via an atomic checkpoint)
  - `copy_journal_bytes_into(mut dst []u8) !int`
  - **File-backed durability barrier:** `open_replicated_log_file` and
    `open_raft_replica_file` require synchronous durability (`.fsync_data` or
    `.fsync_full`), rejecting `.buffered_write` fail-closed; under in-memory
    `.buffered_write`, `pop_outbound()` refuses to release RPCs until `sync()`
    flushes the backing journal.
- `ClusterSim` — mandatory deterministic multi-node Raft simulator (bounded by
  `pub const max_sim_nodes = 16`, zero hidden defaults) built on
  `simulation.VirtualClock`, `simulation.SimNet`, `simulation.FaultInjector`,
  and `kernels.random.Rng`:
  - Supports `inject_fault`, `snapshot_node`, `partition`, `heal_all`,
    `crash_node` (dropping volatile state back to the last durably synced
    journal image), `restart_node`, `propose_on_leader`,
    `propose_membership_change`, `request_read_index`, `complete_read`,
    `applied_command_count`, `step`, `run_until_leader`, and `run_scenario`.
  - Evaluates all 4 Raft safety invariants (**Election Safety**,
    **Log Matching**, **Leader Completeness**, **State Machine Safety**) after
    every step via `verify_safety_invariants() !`.

## Error Codes (`253000..253999`)

| Constant | Code | Category | Meaning |
| --- | --- | --- | --- |
| `err_invalid_config` | `253001` | `.invalid_input` | Invalid bounds, timeouts, or `.unset` policy |
| `err_uninitialized` | `253002` | `.invalid_input` | Zero-value or destroyed replica/log/membership/snapshot/sim |
| `err_invalid_input` | `253003` | `.invalid_input` | Zero node/index/term or invalid command/RPC input |
| `err_not_leader` | `253004` | `.conflict` | Write, membership change, or ReadIndex attempted on non-leader |
| `err_stale_term` | `253005` | `.conflict` | Stale term rejected |
| `err_log_gap` | `253006` | `.conflict` | Non-contiguous log index |
| `err_term_regression` | `253007` | `.conflict` | Decreasing log entry term or current term |
| `err_committed_truncation` | `253008` | `.conflict` | Attempted truncation at or below `commit_index` / `snapshot_index` |
| `err_membership_in_progress` | `253009` | `.conflict` | New membership change started while `.joint` transition active |
| `err_membership_not_joint` | `253010` | `.conflict` | `finalize_joint_change` called while already `.simple` |
| `err_invalid_membership` | `253011` | `.invalid_input` | Empty, duplicate, zero, or oversized voter list |
| `err_snapshot_corrupt` | `253012` | `.corrupt` | Snapshot SHA-256 digest mismatch or corrupt encoding |
| `err_snapshot_invalid` | `253013` | `.invalid_input` | Invalid snapshot index/term/membership metadata |
| `err_limit_exceeded` | `253014` | `.limit_exceeded` | `max_nodes`, `max_log_entries`, `max_entry_bytes`, `max_outbound`, or `max_snapshot_bytes` exceeded |
| `err_read_not_confirmed` | `253015` | `.unavailable` | ReadIndex not yet confirmed by a fresh quorum heartbeat round |
| `err_safety_violation` | `253016` | `.conflict` | One of the 4 Raft safety invariants violated in `ClusterSim` |
| `err_liveness_timeout` | `253017` | `.timeout` | Expected leader election or commit progress not met within bound |
| `err_corrupt_encoding` | `253018` | `.corrupt` | Corrupt binary RPC/log/journal frame |
| `err_buffer_too_small` | `253019` | `.invalid_input` | Caller `dst` smaller than required byte count |
| `err_canceled` | `253020` | `.canceled` | Context canceled |
| `err_deadline_exceeded` | `253021` | `.timeout` | Context deadline expired |
| `err_invalid_context` | `253022` | `.invalid_input` | Uninitialized `bctx.Context` |

## Boundaries & Guarantees

- **Sans-I/O protocol core:** `RaftReplica` performs no socket I/O and spawns
  no threads; transport framing, TLS authentication, and RPC delivery belong
  to the host runtime or `ClusterSim`.
- **No unverified clock leases:** linearizable reads require explicit Raft §8
  quorum heartbeat confirmation (`.leader_linearizable_read_index`); stale
  reads must be requested explicitly via `.local_stale_read`.
- **Simulation complements, never replaces, real deployment testing:**
  `ClusterSim` exhaustively exercises deterministic partitions, delays, drops,
  duplicates, and crash/restarts; production deployments still require real
  network/storage integration tests and authenticated peer transports.
