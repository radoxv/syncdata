# Mathematical Laws & Independent Oracles — `radoxv/syncdata`

This specification defines the mathematical laws and independent reference
oracles that every module's Phase-4 law/model test suite (`*_laws_test.v`,
pinned deterministic seeds, zero shared production oracle code) must prove.
*(Status: Phase-3 specification; executable law suites are authored and run in
Phase 4 after owner approval of the DRIFT contracts.)*

## 1. `syncdata.clock` Laws

| Law | Statement | Verified domain & limits |
| --- | --- | --- |
| Lamport causal implication | $e_1 \to e_2 \implies L(e_1) < L(e_2)$ across local ticks and message receives | Finite counter bounded by `max_counter`; overflow fails atomically. Converse does **not** hold (documented). |
| VectorClock partial order | Reflexive ($a = a$), antisymmetric ($a < b \implies b > a$), transitive ($a < b \land b < c \implies a < c$), concurrency symmetric ($a \parallel b \iff b \parallel a$) | Tested against independent map-based set-inclusion oracle over randomized multi-replica DAGs. |
| VectorClock semilattice | `merge` is associative, commutative, idempotent; $a \le \text{merge}(a, b)$ and $b \le \text{merge}(a, b)$ | Bounded by `max_replicas` and `max_counter`; failure leaves state unchanged. |
| HLC monotonicity & causal dominance | For every `tick(pt)`: $h' > h$ and $h'.l \ge pt$; for every `receive(r, pt)`: $h' > h$, $h' > r$, and $h'.l \ge pt$ | Strict total order on `(physical_ns, logical, replica_id)`. Skew exceeding `max_skew_ns` or logical overflow fails closed atomically. |
| DVV compaction & semilattice | `contains(d)` is invariant across arbitrary out-of-order `observe(d)` permutations; `merge` is associative, commutative, idempotent and matches exact dot-set union oracle | Bounded by `max_replicas` and `max_pending_dots`. |
| Canonical binary round-trip | `decode(encode(x)) == x` with identical byte representation regardless of insertion order | Verified for `VectorClock`, `HybridTimestamp`, and `DottedVersionVector`. |

## 2. `syncdata.merkle` Laws

| Law | Statement | Verified domain & limits |
| --- | --- | --- |
| Canonical order independence | Inserting the same set of `(key, value)` pairs in any permutation yields the exact same `MerkleDigest` root | Checked across randomized permutations and delete+reinsert sequences. |
| Domain & schema separation | Identical `(key, value)` sets under different `schema_version` or `domain_tag` produce distinct roots, and cross-schema/domain `diff` or `verify_proof` fails closed | Prevents second-preimage and cross-context replay. |
| Subtree diff refinement | `a.diff(&b)` returns the exact same `(only_in_left, only_in_right, modified)` key sets as an independent brute-force full-scan oracle, while skipping identical subtrees (`subtrees_skipped > 0` on large shared trees) | Verified on empty, disjoint, identical, single-key-edit, and random trees. |
| Inclusion proof soundness & completeness | For every live `(k, v)`: `verify(root, k, v, prove(k))` succeeds; mutating any byte of `k`, `v`, `root`, `schema_version`, `domain_tag`, `bit_pos`, or sibling digest fails closed | Includes canonical proof encode/decode round-trip and tamper rejection. |
| ChangeJournal monotonic & expired cursor | Applying `since(cursor)` deltas in batches reconstructs the exact KV state of an independent oracle; any cursor with `seq < compacted_through_seq` deterministically fails with `err_cursor_expired` | Verified across memory and persisted-bytes reopen + compaction. |

## 3. `syncdata` (Local-First CRDTs & Sync) Laws

| Law | Statement | Verified domain & limits |
| --- | --- | --- |
| Semilattice ACI (all CRDTs) | `merge(a, merge(b, c)) == merge(merge(a, b), c)` (associative), `merge(a, b) == merge(b, a)` (commutative), `merge(a, a) == a` (idempotent) | Proven across `GCounter`, `PNCounter`, `LwwRegister`, `OrSet`, `MvRegister`, `Replica[T]`, and `LocalReplica`. |
| OR-Set add-wins semantics | Concurrent `add(e)` on replica A and `remove(e)` on replica B converges to `contains(e) == true`; causal `remove(e)` after observing A's dot converges to `contains(e) == false` | Verified against an independent `(elem, dot)` set + causal-dot-set reference model. |
| Delta-state equivalence | Exporting a `ChangeSet` since peer's `VersionVector` and applying it converges identically to full state `merge` | Schema mismatch fails closed atomically without partial application. |
| Conflict provenance preservation | Concurrent writes to an `MvRegister` key create a `Conflict` listing every branch; `resolve(choice)` produces a `ResolvedConflict` whose `ConflictProvenance` retains all superseded origins/dots/timestamps and resolver metadata | Never silently discards competing causal history. |
| Safe tombstone GC non-resurrection | Tombstones are only reclaimed when `policy == .gc_after_causal_stability` and `stable_horizon` dominates the tombstone dot; premature GC fails closed (`err_unsafe_gc_horizon`) so delayed messages cannot resurrect deleted keys | Verified with delayed out-of-order merge replay. |
| Honest convergence boundary | `LocalReplica.guarantees_global_invariants() == false` | CRDT convergence never substitutes for linearizable coordination. |

## 4. `syncdata.replica` (Raft Consensus) Laws

Verified by both direct unit/property tests and the mandatory deterministic
`ClusterSim` (built on `simulation.VirtualClock`, `simulation.SimNet`, and
`simulation.FaultInjector`) with pinned seeds under partitions, drops,
duplicates, delays, and node crash/restarts:

| Law | Statement | Verified domain & limits |
| --- | --- | --- |
| Election Safety | At most one leader is ever elected in a given term across the entire simulation history | Checked after every `ClusterSim` step. |
| Log Matching | If two logs contain an entry with the same `(index, term)`, the entries are identical and all preceding retained entries are identical | Checked pairwise across all nodes every step. |
| Leader Completeness | Every committed entry at index $i$ is present in the log (or snapshot) of any leader elected in any higher term | Checked historically against all committed `(index, term, payload)` tuples. |
| State Machine Safety | No two nodes ever apply different commands at the same log index | Checked across all applied KV state machines every step. |
| Joint Consensus Quorum Overlap | Every quorum of $C_{\text{old,new}}$ intersects every quorum of $C_{\text{old}}$ AND every quorum of $C_{\text{new}}$; overlapping membership changes are rejected (`err_membership_in_progress`) | Exhaustively verified on small clusters (`n = 3..7`) and randomized reconfiguration sequences. |
| Raft §5.4.2 Current-Term Commit Rule | A leader never commits an entry from a prior term solely by counting replicas; commitment occurs only when an entry from `current_term` reaches quorum | Explicit negative test reproducing Raft Figure 8 scenario. |
| ReadIndex Linearizability | A deposed partitioned leader cannot complete `request_read_index` (no quorum heartbeat ack); only an active leader with fresh quorum confirmation serves `.leader_linearizable_read_index` reads | Explicitly distinct from `.local_stale_read` (`is_linearizable == false`). |
| Snapshot Compaction Monotonicity | `install_snapshot` verifies SHA-256 digest and ignores stale snapshots without regressing `commit_index` or `applied_index`; truncating committed entries fails closed (`err_committed_truncation`) | Verified across crash/restart reopen from `storage.journal.Journal`. |
