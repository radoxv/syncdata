# Ownership, Lifetime (`-gc none`), Concurrency, and Error Atomicity — `radoxv/syncdata`

`radoxv/syncdata` supports both V's default GC and manual memory management
(`-gc none`), verified with **0 leaks** under Linux GCC ASan/LSan/UBSan
(`make lsan`) and **0 data races** under ThreadSanitizer (`make tsan`).

## 1. Single Ownership & Idempotent `destroy()`

Every heap-owning type in `syncdata` follows strict single ownership (never
copy a live owning handle!) and exposes an idempotent `mut destroy()` method
(and `mut close() !` where backed by a `storage.journal.Journal` file
descriptor):

- **`syncdata.clock`:** `VectorClock`, `HybridClock`, `DottedVersionVector`.
  Value types (`ReplicaId`, `Dot`, `LamportTimestamp`, `HybridTimestamp`,
  `LamportClock`) hold zero heap allocations and need no teardown (though
  `LamportClock.destroy()` is provided for symmetry).
- **`syncdata.merkle`:** `MerkleTree`, `SnapshotDigest`, `InclusionProof`,
  `DiffReport`, `SubtreeSnapshot`, `SubtreeDiff`, `ChangeRecord`, `ChangeDelta`,
  `ChangeJournal`. Pure value types (`MerkleDigest`, `ProofStep`, `SubtreePrefix`,
  `BatchReport`, `ChangeCursor`) hold zero heap pointers; `ChangeRecordView`,
  `SubtreeNodeView`, `MerkleBatchOp`, and `BatchPutItem` hold borrowed slices.
- **`syncdata`:** `GCounter`, `PNCounter`, `LwwRegister`, `OrSet`,
  `MvRegister`, `Conflict`, `ResolvedConflict`, `ConflictProvenance`,
  `ChangeSet`, `DeltaIntervalBuffer`, `DeltaKeyInterval`, `PeerDeltaExport`,
  `PinnedSnapshot`, `SnapshotPage`, `SnapshotStaging`, `Replica[T]` (for
  non-owning value types `T` only), `LocalReplica`, `SharedReplica`.
  `SnapshotPageView` holds a borrowed slice valid while its owning
  `SnapshotPage` is alive; `PeerDeltaExport.changeset()` returns a borrowed
  reference valid while its owning `PeerDeltaExport` is alive. Pure value types
  (`PeerDeltaWatermark`, `DeltaIntervalStats`) hold zero heap pointers.
- **`syncdata.replica`:** `Membership`, `LogEntry`, `ReplicatedLog`,
  `ReplicaSnapshot`, `RpcMessage`, `RaftReplica`, `ClusterSim`. Pure value
  types (`ReplicaStatus`, `ReadResult`, `ClusterRunReport`) hold zero heap
  pointers.

Calling `destroy()` on a zero-value struct or calling `destroy()` multiple
times is always a safe no-op: pointers are freed once, capacities/lengths are
zeroed, and `initialized` is cleared. Constructors deep-copy every caller
slice/string (never storing borrowed caller `voters []u64` or `domain_tag`
inside long-lived owning structs).

## 2. Borrowed Views & Lifetime Rules

- Methods ending in `_view` or `_at` returning slices/views (e.g.
  `MerkleTree.get_view`, `MerkleTree.key_at`, `DiffReport.*_at`,
  `LwwRegister.value_view`, `OrSet.element_at`, `ChangeDelta.at`,
  `LocalReplica.key_at`, `LocalReplica.version_vector`) return zero-allocation
  borrowed views into the owning container.
- A borrowed view is invalidated by any mutating call (`put`, `remove`,
  `merge`, `apply_changeset`, `compact_through`, `install_snapshot`) or
  `destroy()` on its owner. Callers needing an independent copy must use
  `clone()` or `*_into(mut dst)` before mutating or destroying the owner.
- Callers must never call `.free()` on a borrowed view slice or string.

## 3. Concurrency Model & Heap-Pinned Mutexes (`TSan`)

- **Explicitly thread-safe types** allocate their mutable state inside a
  private `@[heap]` struct holding `mtx &sync.Mutex` initialized via
  `sync.new_mutex()`. Moving the outer handle by value before concurrent use
  never relocates the underlying OS mutex, and `destroy()` tears it down in
  order (`st.mtx.destroy()`, `free(st.mtx)`, `free(st)`):
  - `clock.HybridClock` — concurrent `tick`, `receive`, and `last` across
    threads are serialized under its internal mutex.
  - `merkle.ChangeJournal` — concurrent `append_put`, `append_delete`,
    `since`, `compact_through`, and `sync` are serialized under its internal
    mutex.
  - `syncdata.SharedReplica` — wraps `LocalReplica` under an internal mutex
    with full read/write/conflict/merge/delta/GC/snapshot/Merkle symmetry
    (`put`, `delete`, `get_value_copy_into`, `has_conflict`, `conflict`,
    `apply_resolution`, `merge`, `apply_changeset`, `export_changeset_since`,
    `gc_tombstones`, `gc_tombstones_for_epoch`, `has_gc_horizon`,
    `gc_horizon_clone`, `generation`, `membership_epoch`,
    `advance_membership_epoch`, `pin_snapshot`, `merge_staged_snapshot`,
    `enable_delta_intervals`, `has_delta_intervals`, `delta_interval_stats`,
    `register_delta_peer`, `register_delta_peer_with_vv`,
    `unregister_delta_peer`, `ack_delta_peer`, `ack_delta_peer_with_vv`,
    `reset_delta_peer`, `reset_delta_peer_with_vv`, `delta_peer_watermark`,
    `compact_delta_intervals`, `export_changeset_for_peer`,
    `export_changeset_for_peer_since`, `apply_peer_delta`,
    `version_vector_clone`, `provenance_count`, `provenance_clone_at`,
    `build_merkle_tree`, `key_count`).
- **Single-owner / externally synchronized types:** all other types
  (`VectorClock`, `DottedVersionVector`, `MerkleTree`, concrete CRDTs,
  `LocalReplica`, `ReplicatedLog`, `RaftReplica`, `ClusterSim`) carry zero
  hidden locking overhead and require external synchronization if shared
  across threads.
- **Teardown & aliasing rule:** never copy a live owning handle (e.g. do not
  pass `HybridClock` or `SharedReplica` by value to two destructors); pass
  `&T` / `mut &T` to worker threads, join all worker threads first, then call
  `destroy()` once.

## 4. Error Atomicity & Rollback

- Every fallible constructor and mutating method validates all preconditions,
  policies (`.unset`), capacity bounds, schema/domain/mode tags, and checked
  integer arithmetic (`memory.checked_add_u64` / `memory.checked_mul_u64`)
  **before** committing live state mutations.
- Multi-step constructors guard intermediate heap buffers with
  `mut ok := false; defer { if !ok { ... } }` so error returns leak zero bytes.
- All `*_into(..., mut dst, ...)` encoders validate `dst.len` up front and
  leave `dst` completely untouched on `err_buffer_too_small` or any validation
  error.
- Under `-gc none`, callers that catch an `IError` without propagating it must
  release it via `base.errors.destroy_error(err)`.

## 5. V 0.5.3 `-gc none` Implementation Invariants

- Pre-size backing arrays and grow explicitly with manual copy + `free()`
  (never uncapped `<<` growth past `cap` on plain slices).
- Store SHA-256 digests as `inspect.Digest` (4 `u64` words, zero fixed-size
  arrays) to prevent V 0.5.3 escape-analysis heap promotion of containing
  structs.
- Avoid V `map[string]T` in core data structures (use canonically sorted dense
  arrays for deterministic encoding, $O(N)$ joins, and zero `map` teardown
  leaks).
- Isolate narrow-scalar Result unwraps (`read_u8()!`, `read_u16_le()!`,
  `read_u32_le()!`) in dedicated helper functions without stack-owned structs
  (`vlang/v#33658` / `mem-narrow-result-leak`). Phase-4 LSan suites verify
  every pointer/slice-returning fallible accessor (`provenance_at`, `get_view`,
  `at`, `entry_view`, `build_merkle_tree`) on both success and error paths.
- Never box owning structs into V interfaces (`vlang/v#33855` /
  `mem-interface-box-leak`).
- Never use `vlib/log`, `os.stat`, `os.mmap_open`, or duplicate Win32 `fn C.*`
  prototypes (`vlang/v#33522`, `#33659`, `#33871`, `#33872`).
