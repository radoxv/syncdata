// Module syncdata provides local-first CRDTs, version-vector delta ChangeSets,
// provenance-preserving explicit Conflict resolution, causal-stability tombstone GC,
// generic value-semilattice Replica[T], LocalReplica, thread-safe SharedReplica,
// and Merkle anti-entropy projection.
// Layer 1: imports syncdata.clock and syncdata.merkle (strictly acyclic).
module syncdata

import base.errors
import sync
import syncdata.clock
import syncdata.merkle

// version matches v.mod.
pub const version = '0.1.0'

// Local stable error codes for root module syncdata (252000..252999).
pub const err_invalid_config = 252001
pub const err_uninitialized = 252002
pub const err_invalid_input = 252003
pub const err_schema_mismatch = 252004
pub const err_limit_exceeded = 252005
pub const err_overflow = 252006
pub const err_not_found = 252007
pub const err_no_conflict = 252008
pub const err_invalid_resolution = 252009
pub const err_gc_forbidden = 252010
pub const err_unsafe_gc_horizon = 252011
pub const err_corrupt_encoding = 252012
pub const err_buffer_too_small = 252013
pub const err_replica_mismatch = 252014
pub const err_domain_mismatch = 252015
pub const err_conflict_unresolved = 252016
pub const err_conflict_mode_mismatch = 252017
pub const err_stale_conflict = 252018

// ConflictMode selects how LocalReplica handles concurrent writes to the same key.
// Zero value .unset fails closed with err_invalid_config.
pub enum ConflictMode {
	unset
	multi_value_explicit
	lww_hybrid_clock
}

// TombstoneGcPolicy governs tombstone reclamation in LocalReplica.
// Zero value .unset fails closed with err_invalid_config.
pub enum TombstoneGcPolicy {
	unset
	never_gc
	gc_after_causal_stability
}

// ProvenanceOverflowPolicy governs LocalReplica's bounded conflict-provenance log when full.
// Zero value .unset fails closed with err_invalid_config.
pub enum ProvenanceOverflowPolicy {
	unset
	reject_when_full
	evict_oldest
}

// new_version_vector constructs a bounded causal VersionVector (backed by syncdata.clock.VectorClock).
pub fn new_version_vector(cfg clock.VectorClockConfig) !clock.VectorClock {
	return clock.new_vector_clock(cfg)
}

// JoinFn[T] defines a semilattice join callback for generic value Replica[T].
// user_data is always the final parameter.
pub type JoinFn[T] = fn (T, T, voidptr) !T

// Replica[T] is a generic state-based semilattice container for pure, non-owning value
// CRDTs T (T must not hold heap-owned pointers requiring destruction under -gc none),
// pairing typed state with a schema_version and causal VectorClock.
// Single owner; call destroy() idempotently under -gc none.
pub struct Replica[T] {
	id_val      clock.ReplicaId
	schema_val  u32
	join_fn     JoinFn[T] = unsafe { nil }
	user_data   voidptr   = unsafe { nil }
	initialized bool
mut:
	state_val T
	vv        clock.VectorClock
}

// new_replica constructs a generic Replica[T] with explicit schema_version, VectorClockConfig, and JoinFn[T].
pub fn new_replica[T](id clock.ReplicaId, schema_version u32, initial T, vv_cfg clock.VectorClockConfig, join_fn JoinFn[T], user_data voidptr) !Replica[T] {
	if !id.is_valid() || schema_version == 0 || join_fn == unsafe { nil } {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid generic replica config')
	}
	vv_cfg.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid replica version vector config')
	}
	_ = initial
	_ = user_data
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether r was constructed validly and not destroyed.
pub fn (r &Replica[T]) is_initialized() bool {
	return r.initialized
}

// replica_id returns the ReplicaId owning r.
pub fn (r &Replica[T]) replica_id() clock.ReplicaId {
	return r.id_val
}

// schema_version returns the schema version configured on r.
pub fn (r &Replica[T]) schema_version() u32 {
	return r.schema_val
}

// state returns the current value state of r.
pub fn (r &Replica[T]) state() T {
	return r.state_val
}

// version_vector returns a borrowed view of r's causal VectorClock.
pub fn (r &Replica[T]) version_vector() &clock.VectorClock {
	return &r.vv
}

// update replaces local state via join_fn(current, next) and increments r's local VersionVector component.
pub fn (mut r Replica[T]) update(next T) !clock.Dot {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized generic replica')
	}
	_ = next
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// merge joins remote into r atomically after verifying matching schema_version.
pub fn (mut r Replica[T]) merge(remote &Replica[T]) ! {
	if !r.initialized || !remote.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized generic replica')
	}
	if r.schema_val != remote.schema_val {
		return errors.new_literal(err_schema_mismatch, .conflict, 'generic replica schema mismatch')
	}
	return r.merge_state(remote.state_val, &remote.vv)
}

// merge_state joins an external remote (value, VectorClock) pair into r atomically,
// allowing wire-transported states without requiring a live remote Replica[T] instance.
pub fn (mut r Replica[T]) merge_state(remote_state T, remote_vv &clock.VectorClock) ! {
	if !r.initialized || !remote_vv.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized generic replica or version vector')
	}
	_ = remote_state
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy releases r's causal VectorClock idempotently under -gc none.
pub fn (mut r Replica[T]) destroy() {
	if !r.initialized {
		return
	}
	r.vv.destroy()
	r = Replica[T]{}
}

// LocalReplicaConfig configures schema, domain separation, conflict/GC/provenance policies,
// and explicit ceilings for LocalReplica (zero hidden defaults).
pub struct LocalReplicaConfig {
pub:
	schema_version      u32
	domain_tag          string
	conflict_mode       ConflictMode
	tombstone_gc        TombstoneGcPolicy
	provenance_overflow ProvenanceOverflowPolicy
	max_keys            int
	max_replicas        int
	max_counter         u64
	max_pending_dots    int
	max_siblings        int
	max_key_bytes       int
	max_value_bytes     int
	max_provenance      int
}

// validate verifies non-zero schema_version, bounded domain_tag, non-unset policies, and positive limits.
pub fn (c LocalReplicaConfig) validate() ! {
	if c.schema_version == 0 || c.domain_tag == '' || c.domain_tag.len > merkle.max_domain_tag_bytes
		|| c.conflict_mode == .unset || c.tombstone_gc == .unset
		|| c.provenance_overflow == .unset || c.max_keys <= 0 || c.max_replicas <= 0
		|| c.max_counter == 0 || c.max_pending_dots <= 0 || c.max_siblings <= 0
		|| c.max_key_bytes <= 0 || c.max_value_bytes <= 0 || c.max_provenance <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid local replica config')
	}
}

// MergeReport summarizes the outcome of a LocalReplica state merge.
pub struct MergeReport {
pub:
	keys_merged      int
	conflicts_active int
}

// ApplyReport summarizes the outcome of applying a delta ChangeSet to a LocalReplica.
pub struct ApplyReport {
pub:
	entries_applied  int
	entries_ignored  int
	conflicts_active int
}

// GcReport summarizes tombstones reclaimed during LocalReplica.gc_tombstones.
pub struct GcReport {
pub:
	tombstones_reclaimed int
	tombstones_retained  int
}

struct ReplicaEntry {
mut:
	key []u8
	mv  MvRegister
	lww LwwRegister
}

// LocalReplica is a bounded local-first KV document replica supporting state-based CRDT
// merges, schema- and mode-checked delta ChangeSets, explicit provenance-preserving Conflict
// resolution with freshness validation, causal-stability tombstone GC, and Merkle anti-entropy.
// Stores only scalar limits plus owned domain_owned (never retains borrowed caller config strings).
// Single owner; call destroy() idempotently under -gc none.
pub struct LocalReplica {
	id_val              clock.ReplicaId
	schema_val          u32
	conflict_mode_val   ConflictMode
	tombstone_gc_val    TombstoneGcPolicy
	prov_overflow_val   ProvenanceOverflowPolicy
	max_keys_val        int
	max_replicas_val    int
	max_counter_val     u64
	max_pending_val     int
	max_siblings_val    int
	max_key_bytes_val   int
	max_value_bytes_val int
	max_prov_val        int
	initialized         bool
mut:
	domain_owned string
	vv           clock.VectorClock
	dvv          clock.DottedVersionVector
	entries      []ReplicaEntry
	provenance   []ConflictProvenance
}

// new_local_replica constructs an empty validated LocalReplica owned by id.
pub fn new_local_replica(id clock.ReplicaId, cfg LocalReplicaConfig) !LocalReplica {
	if !id.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid replica id')
	}
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether r was constructed validly and not destroyed.
pub fn (r &LocalReplica) is_initialized() bool {
	return r.initialized
}

// replica_id returns the ReplicaId owning r.
pub fn (r &LocalReplica) replica_id() clock.ReplicaId {
	return r.id_val
}

// schema_version returns the schema version configured on r.
pub fn (r &LocalReplica) schema_version() u32 {
	return r.schema_val
}

// conflict_mode returns the ConflictMode configured on r.
pub fn (r &LocalReplica) conflict_mode() ConflictMode {
	return r.conflict_mode_val
}

// domain_tag returns a borrowed view of r's domain separation tag.
pub fn (r &LocalReplica) domain_tag() string {
	return r.domain_owned
}

// guarantees_global_invariants always returns false: CRDT convergence provides Strong
// Eventual Consistency only; global invariants require coordination (syncdata.replica).
pub fn (r &LocalReplica) guarantees_global_invariants() bool {
	return false
}

// key_count returns the number of tracked keys (live + tombstoned) in r.
pub fn (r &LocalReplica) key_count() int {
	return r.entries.len
}

// key_at returns a borrowed view of the i-th tracked key in canonical sorted order.
pub fn (r &LocalReplica) key_at(i int) ![]u8 {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if i < 0 || i >= r.entries.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'replica key index out of bounds')
	}
	return r.entries[i].key
}

// version_vector returns a borrowed view of r's contiguous causal VectorClock.
pub fn (r &LocalReplica) version_vector() &clock.VectorClock {
	return &r.vv
}

// provenance_count returns the number of conflict-resolution provenance records retained in r.
pub fn (r &LocalReplica) provenance_count() int {
	return r.provenance.len
}

// provenance_at returns a borrowed view of the i-th ConflictProvenance recorded in r.
pub fn (r &LocalReplica) provenance_at(i int) !&ConflictProvenance {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if i < 0 || i >= r.provenance.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'provenance index out of bounds')
	}
	return &r.provenance[i]
}

// put writes (key, value) at timestamp ts, advancing r's causal context.
pub fn (mut r LocalReplica) put(key []u8, value []u8, ts clock.HybridTimestamp) !clock.Dot {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if key.len == 0 || !ts.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid key or hybrid timestamp')
	}
	if key.len > r.max_key_bytes_val || value.len > r.max_value_bytes_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'key or value exceeds configured limit')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// delete records an explicit causal tombstone for key at timestamp ts.
pub fn (mut r LocalReplica) delete(key []u8, ts clock.HybridTimestamp) !clock.Dot {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if key.len == 0 || !ts.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid key or hybrid timestamp')
	}
	if key.len > r.max_key_bytes_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'key exceeds configured limit')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// has_conflict reports whether key currently holds more than one concurrent sibling version.
pub fn (r &LocalReplica) has_conflict(key []u8) bool {
	if !r.initialized || key.len == 0 {
		return false
	}
	return false
}

// get_value_copy_into copies the single live value for key into dst, returning (len, true)
// when present and non-tombstone, or (0, false) when absent/tombstoned.
// Fails with err_conflict_unresolved if key has an unresolved multi-value conflict.
pub fn (r &LocalReplica) get_value_copy_into(key []u8, mut dst []u8) !(int, bool) {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'key must be non-empty')
	}
	_ = dst
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// conflict extracts an owned Conflict snapshot for key when >= 2 concurrent siblings exist.
// Fails with err_not_found if key is absent or err_no_conflict if fewer than 2 siblings exist.
pub fn (r &LocalReplica) conflict(key []u8) !Conflict {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'key must be non-empty')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// apply_resolution validates schema_version, domain_tag, key existence, and exact
// sibling-dot freshness (rejecting stale resolutions with err_stale_conflict if new
// concurrent siblings arrived after conflict() was captured), then supersedes the
// siblings and records ConflictProvenance atomically.
pub fn (mut r LocalReplica) apply_resolution(resolved &ResolvedConflict) ! {
	if !r.initialized || !resolved.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica or resolved conflict')
	}
	prov := resolved.provenance()
	if prov.schema_version() != r.schema_val {
		return errors.new_literal(err_schema_mismatch, .conflict, 'resolved conflict schema mismatch')
	}
	if prov.domain_tag() != r.domain_owned {
		return errors.new_literal(err_domain_mismatch, .conflict, 'resolved conflict domain mismatch')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// merge performs an associative, commutative, idempotent state-based CRDT join of remote into r.
// Fails atomically on schema_version, domain_tag, conflict_mode mismatch, or capacity overflow.
pub fn (mut r LocalReplica) merge(remote &LocalReplica) !MergeReport {
	if !r.initialized || !remote.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if r.schema_val != remote.schema_val {
		return errors.new_literal(err_schema_mismatch, .conflict, 'local replica schema version mismatch')
	}
	if r.domain_owned != remote.domain_owned {
		return errors.new_literal(err_domain_mismatch, .conflict, 'local replica domain tag mismatch')
	}
	if r.conflict_mode_val != remote.conflict_mode_val {
		return errors.new_literal(err_conflict_mode_mismatch, .conflict, 'local replica conflict mode mismatch')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// export_changeset_since builds a schema- and mode-bound delta ChangeSet containing entries
// whose causal dots are not yet dominated by peer_vv.
pub fn (r &LocalReplica) export_changeset_since(peer_vv &clock.VectorClock) !ChangeSet {
	if !r.initialized || !peer_vv.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica or peer version vector')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// apply_changeset applies a schema- and mode-bound delta ChangeSet to r atomically.
pub fn (mut r LocalReplica) apply_changeset(cs &ChangeSet) !ApplyReport {
	if !r.initialized || !cs.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica or changeset')
	}
	if r.schema_val != cs.schema_version() {
		return errors.new_literal(err_schema_mismatch, .conflict, 'changeset schema version mismatch')
	}
	if r.domain_owned != cs.domain_tag() {
		return errors.new_literal(err_domain_mismatch, .conflict, 'changeset domain tag mismatch')
	}
	if r.conflict_mode_val != cs.conflict_mode() {
		return errors.new_literal(err_conflict_mode_mismatch, .conflict, 'changeset conflict mode mismatch')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// gc_tombstones reclaims tombstones causally dominated by the caller-attested cluster
// stable_horizon while permanently retaining causal removal dots in r.dvv so delayed
// stale merges and deltas cannot resurrect reclaimed keys.
// Fails with err_gc_forbidden under .never_gc, or err_unsafe_gc_horizon if stable_horizon
// is not dominated by r's contiguous VersionVector.
pub fn (mut r LocalReplica) gc_tombstones(stable_horizon &clock.VectorClock) !GcReport {
	if !r.initialized || !stable_horizon.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica or horizon')
	}
	if r.tombstone_gc_val == .never_gc {
		return errors.new_literal(err_gc_forbidden, .conflict, 'tombstone gc forbidden by policy')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// build_merkle_tree projects r's canonical key-value state into a syncdata.merkle.MerkleTree
// under r's schema_version and domain_tag for O(k log N) anti-entropy snapshot diffing.
pub fn (r &LocalReplica) build_merkle_tree() !merkle.MerkleTree {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy frees every owned entry, clock, provenance record, and domain string idempotently.
pub fn (mut r LocalReplica) destroy() {
	if !r.initialized {
		return
	}
	for i in 0 .. r.entries.len {
		if r.entries[i].key.cap > 0 {
			unsafe { r.entries[i].key.free() }
		}
		r.entries[i].mv.destroy()
		r.entries[i].lww.destroy()
	}
	if r.entries.cap > 0 {
		unsafe { r.entries.free() }
	}
	for i in 0 .. r.provenance.len {
		r.provenance[i].destroy()
	}
	if r.provenance.cap > 0 {
		unsafe { r.provenance.free() }
	}
	r.vv.destroy()
	r.dvv.destroy()
	unsafe { r.domain_owned.free() }
	r = LocalReplica{}
}

@[heap]
struct SharedReplicaState {
mut:
	mtx   &sync.Mutex = unsafe { nil }
	inner LocalReplica
}

// SharedReplica is a thread-safe wrapper around LocalReplica using a heap-pinned sync.Mutex.
// Single lifecycle owner (never copy a live handle); join all concurrent callers before
// calling destroy() idempotently under -gc none.
pub struct SharedReplica {
	initialized bool
mut:
	st &SharedReplicaState = unsafe { nil }
}

// new_shared_replica constructs a thread-safe SharedReplica owned by id.
pub fn new_shared_replica(id clock.ReplicaId, cfg LocalReplicaConfig) !SharedReplica {
	if !id.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid replica id')
	}
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether sr is valid and not destroyed.
pub fn (sr &SharedReplica) is_initialized() bool {
	return sr.initialized && sr.st != unsafe { nil } && sr.st.mtx != unsafe { nil }
}

// put performs a thread-safe LocalReplica.put.
pub fn (mut sr SharedReplica) put(key []u8, value []u8, ts clock.HybridTimestamp) !clock.Dot {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.put(key, value, ts)
}

// delete performs a thread-safe LocalReplica.delete.
pub fn (mut sr SharedReplica) delete(key []u8, ts clock.HybridTimestamp) !clock.Dot {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.delete(key, ts)
}

// get_value_copy_into performs a thread-safe value read copied into dst.
pub fn (sr &SharedReplica) get_value_copy_into(key []u8, mut dst []u8) !(int, bool) {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.get_value_copy_into(key, mut dst)
}

// has_conflict reports under lock whether key currently has >= 2 concurrent siblings.
pub fn (sr &SharedReplica) has_conflict(key []u8) bool {
	if !sr.is_initialized() {
		return false
	}
	sr.st.mtx.lock()
	res := sr.st.inner.has_conflict(key)
	sr.st.mtx.unlock()
	return res
}

// conflict extracts an owned Conflict snapshot for key under lock.
pub fn (sr &SharedReplica) conflict(key []u8) !Conflict {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.conflict(key)
}

// apply_resolution applies a ResolvedConflict atomically under lock.
pub fn (mut sr SharedReplica) apply_resolution(resolved &ResolvedConflict) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.apply_resolution(resolved)
}

// merge performs a thread-safe state-based CRDT join from remote LocalReplica into sr.
pub fn (mut sr SharedReplica) merge(remote &LocalReplica) !MergeReport {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.merge(remote)
}

// apply_changeset performs a thread-safe delta ChangeSet apply.
pub fn (mut sr SharedReplica) apply_changeset(cs &ChangeSet) !ApplyReport {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.apply_changeset(cs)
}

// export_changeset_since builds a thread-safe delta ChangeSet relative to peer_vv.
pub fn (sr &SharedReplica) export_changeset_since(peer_vv &clock.VectorClock) !ChangeSet {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.export_changeset_since(peer_vv)
}

// gc_tombstones performs thread-safe causal-stability tombstone GC under lock.
pub fn (mut sr SharedReplica) gc_tombstones(stable_horizon &clock.VectorClock) !GcReport {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.gc_tombstones(stable_horizon)
}

// version_vector_clone returns an owned clone of sr's contiguous causal VectorClock.
pub fn (sr &SharedReplica) version_vector_clone() !clock.VectorClock {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.version_vector().clone()
}

// provenance_count returns the count of conflict-provenance records under lock.
pub fn (sr &SharedReplica) provenance_count() int {
	if !sr.is_initialized() {
		return 0
	}
	sr.st.mtx.lock()
	n := sr.st.inner.provenance_count()
	sr.st.mtx.unlock()
	return n
}

// provenance_clone_at returns an owned clone of the i-th ConflictProvenance under lock.
pub fn (sr &SharedReplica) provenance_clone_at(i int) !ConflictProvenance {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	p := sr.st.inner.provenance_at(i)!
	return p.clone()
}

// build_merkle_tree builds a thread-safe canonical MerkleTree snapshot of sr.
pub fn (sr &SharedReplica) build_merkle_tree() !merkle.MerkleTree {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.build_merkle_tree()
}

// key_count returns the current tracked key count under lock.
pub fn (sr &SharedReplica) key_count() int {
	if !sr.is_initialized() {
		return 0
	}
	sr.st.mtx.lock()
	n := sr.st.inner.key_count()
	sr.st.mtx.unlock()
	return n
}

// destroy releases sr's underlying LocalReplica, mutex, and heap-pinned state idempotently.
pub fn (mut sr SharedReplica) destroy() {
	if !sr.initialized || sr.st == unsafe { nil } {
		sr = SharedReplica{}
		return
	}
	sr.st.inner.destroy()
	if sr.st.mtx != unsafe { nil } {
		sr.st.mtx.destroy()
		unsafe { free(sr.st.mtx) }
		sr.st.mtx = unsafe { nil }
	}
	unsafe {
		free(sr.st)
	}
	sr = SharedReplica{}
}
