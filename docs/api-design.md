# API Design Guidelines — `radoxv/syncdata`

Design rules and review checklist for public APIs in `radoxv/syncdata`,
aligned with **V Design Standard 0.2**. Approved behavioural guarantees live in
`.drift/contracts/syncdata-*.toml`; this document governs naming, error
contracts, policies, ownership, and evolution.

## 1. Core Principles

1. **Native first & progressive dogfooding.** Reuse V's native `[]u8`, `string`,
   `?T`, `!T`, `IError` and published upstream primitives (`base.clock`,
   `base.context`, `base.errors`, `memory`, `kernels.bits`, `kernels.bytes`,
   `kernels.random`, `codec`, `collections.tree`, `storage.journal`,
   `storage.pages`, `state`, `inspect`, `security.primitives`, `simulation`)
   rather than duplicating parallel hashers, framing codecs, journals, or
   virtual network/clock harnesses.
2. **Concrete types before interfaces.** Prefer concrete types (`LamportClock`,
   `VectorClock`, `HybridClock`, `DottedVersionVector`, `MerkleTree`,
   `InclusionProof`, `DiffReport`, `ChangeJournal`, `GCounter`, `PNCounter`,
   `LwwRegister`, `OrSet`, `MvRegister`, `Conflict`, `ChangeSet`, `Replica[T]`,
   `LocalReplica`, `SharedReplica`, `Membership`, `ReplicatedLog`,
   `ReplicaSnapshot`, `RaftReplica`, `ClusterSim`) with explicit `JoinFn[T]`
   callbacks (`user_data voidptr` last). Never box owning structs into V
   interfaces under `-gc none`.
3. **Mechanism over policy.** Zero hidden defaults. Every `*Config` and
   `ResolutionChoice` exposes a public `.validate() !` method and every
   policy/mode/status enum places `.unset` at index 0 (fail-closed). Never
   expose `pub: valid bool` or `pub: initialized bool` fields on input structs.
4. **Canonical `_into` signatures.** Functions writing into caller-provided
   buffers place `(inputs..., mut dst, policy/limits...)` with canonical
   parameter name `dst` (e.g., `encode_into(mut dst []u8) !int`,
   `entries_copy_into(mut dst []VectorClockEntry) !int`,
   `get_copy_into(key []u8, mut dst []u8) !(int, bool)`,
   `copy_journal_bytes_into(mut dst []u8) !int`).
5. **One wrapper per signature.** Use `?T` only for pure local lookups
   (`MerkleTree.get_view`, `LwwRegister.value_view`). Use `!T` or `!(T, bool)`
   for fallible operations and cursors (`get_copy_into`, `pop_outbound`,
   `pop_committed`) and explicit enums (`CausalOrder`, `ConsistencyMode`,
   `Role`, `MembershipPhase`) for multi-outcome states.
6. **Honest guarantees.** Never confuse CRDT convergence with global invariants
   (`LocalReplica.guarantees_global_invariants() == false`), integrity digests
   with peer authentication, or stale local reads with linearizable reads.
7. **Strictly acyclic Phase-07 DAG.** Enforced by `python3 tools/check_imports.py`
   with qualified submodule imports (`import syncdata.clock`,
   `import syncdata.merkle`, `import syncdata.replica`,
   `import base.context as bctx`).

## 2. Public Naming Dictionary

| Verb / Name | Meaning in `radoxv/syncdata` | Avoid using for |
| --- | --- | --- |
| `new_*` | Construct an explicit local instance (`new_vector_clock`, `new_hybrid_clock`, `new_merkle_tree`, `new_local_replica`, `new_raft_replica`, `new_cluster_sim`) | Opening files or spawning hidden threads |
| `open_*` | Open journal-backed state (`open_change_journal_memory`, `open_change_journal_file`, `open_replicated_log_*`) | Pure in-memory value construction |
| `validate` | Public `.validate() !` on every `*Config` / `ResolutionChoice` | Silently clamping invalid inputs |
| `tick` / `receive` / `observe` / `increment` | Advance logical or hybrid clocks deterministically | Hidden wall-clock reads |
| `compare` / `dominates` | Partial-order (`CausalOrder`) or total tie-break comparison | Mutating either operand |
| `merge` | Associative, commutative, idempotent CRDT or clock semilattice join | Lossy non-commutative overwrite |
| `put` / `remove` / `delete` | Update key-value / CRDT / Merkle state (explicit tombstones where applicable) | Bypassing causal context |
| `prove` / `verify_proof` / `verify_inclusion_proof` / `diff` | Generate/verify Merkle inclusion proofs and $O(k \log N)$ subtree diffs | Skipping schema/domain checks |
| `since` / `compact_through` | Incremental delta retrieval and journal compaction (`err_cursor_expired` on stale cursor) | Silent truncation or fallback |
| `export_changeset_since` / `export_changeset_for_peer` / `export_changeset_for_peer_since` / `apply_changeset` / `apply_to` | Schema-versioned delta sync (full scan or indexed per-peer interval) | Unversioned raw state overwrite or silent interval truncation |
| `conflict` / `resolve` / `apply_resolution` | Extract concurrent siblings, resolve with `ResolutionChoice`, retain `ConflictProvenance` | Silently dropping provenance |
| `gc_tombstones` | Reclaim tombstones only when `stable_horizon` proves causal stability | Wall-clock TTL deletion |
| `status` / `propose` / `step` / `request_read_index` / `install_snapshot` | Standard Raft node inspection, proposal, RPC step, ReadIndex, and snapshot install | Inventing non-Raft shortcuts |
| `begin_joint_change` / `finalize_joint_change` | Two-phase Raft §6 joint-consensus membership transition | Single-step quorum-breaking changes |
| `destroy` / `close` | Idempotent teardown under `-gc none` | Releasing borrowed `*View` slices |

## 3. Disjoint Error Code Ranges (`250000..254999`)

- `syncdata.clock`: `250000..250999` (`250001..250011`)
- `syncdata.merkle`: `251000..251999` (`251001..251017`)
- `syncdata` (root): `252000..252999` (`252001..252026`)
- `syncdata.replica`: `253000..253999` (`253001..253022`)
- Reserved headroom: `254000..254999`

All errors are constructed via `base.errors.new_literal(code, category, msg)`
so callers and DRIFT contracts discriminate strictly on `errors.code_of(err)`
and `errors.category_of(err)`.

## 4. API Review Checklist

- [ ] Every `pub struct`, `pub enum`, and `pub fn` is documented; every `*Config` has `.validate() !`.
- [ ] All policy/mode/status enums have `.unset` first and fail closed; no `pub: valid`/`pub: initialized` input fields.
- [ ] All `*_into` functions use `(inputs..., mut dst, ...)` with canonical `dst`.
- [ ] User callbacks (`JoinFn[T]`) put `user_data voidptr` last.
- [ ] Only allow-listed Phase-07 dependencies are imported (`make check-imports`).
- [ ] Idempotent `destroy()`, error atomicity, `make lsan` (0 leaks), `make tsan` (0 races), `make lint` (0 diagnostics), and DRIFT contracts agree.
