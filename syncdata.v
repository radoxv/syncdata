// Module syncdata provides local-first CRDTs, version-vector delta ChangeSets,
// provenance-preserving explicit Conflict resolution, causal-stability tombstone GC,
// generic value-semilattice Replica[T], LocalReplica, thread-safe SharedReplica,
// and Merkle anti-entropy projection.
// Layer 1: imports syncdata.clock and syncdata.merkle (strictly acyclic).
module syncdata

import base.errors
import memory
import sync
import syncdata.clock
import syncdata.merkle

// version matches v.mod.
pub const version = '0.3.0'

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
pub const err_generation_mismatch = 252019
pub const err_membership_epoch_mismatch = 252020
pub const err_page_order = 252021
pub const err_snapshot_incomplete = 252022
pub const err_digest_mismatch = 252023
pub const err_interval_expired = 252024
pub const err_peer_not_found = 252025
pub const err_delta_tracking_disabled = 252026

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
	vv := new_version_vector(vv_cfg) or { return map_clock_err(err) }
	return Replica[T]{
		id_val:      id
		schema_val:  schema_version
		join_fn:     join_fn
		user_data:   user_data
		initialized: true
		state_val:   initial
		vv:          vv
	}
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
	joined := r.join_fn(r.state_val, next, r.user_data)!
	dot := r.vv.increment(r.id_val) or { return map_clock_err(err) }
	r.state_val = joined
	return dot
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
	joined := r.join_fn(r.state_val, remote_state, r.user_data)!
	r.vv.merge(remote_vv) or { return map_clock_err(err) }
	r.state_val = joined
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
	key           []u8
	mv            MvRegister
	lww           LwwRegister
	mut_seq       u64
	reduction_seq u64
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
	domain_owned         string
	generation_val       u64
	membership_epoch_val u64
	vv                   clock.VectorClock
	dvv                  clock.DottedVersionVector
	gc_horizon_val       clock.VectorClock
	has_gc               bool
	entries              []ReplicaEntry
	provenance           []ConflictProvenance
	has_delta_buf        bool
	delta_buf            DeltaIntervalBuffer
}

fn lr_find_entry(entries []ReplicaEntry, key []u8) (int, bool) {
	mut lo := 0
	mut hi := entries.len
	for lo < hi {
		mid := lo + (hi - lo) / 2
		c := cmp_bytes(entries[mid].key, key)
		if c == 0 {
			return mid, true
		}
		if c < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, false
}

fn lr_mv_cfg(r &LocalReplica) MvRegisterConfig {
	return MvRegisterConfig{
		max_siblings:     r.max_siblings_val
		max_value_bytes:  r.max_value_bytes_val
		max_replicas:     r.max_replicas_val
		max_pending_dots: r.max_pending_val
		max_counter:      r.max_counter_val
	}
}

fn lr_lww_cfg(r &LocalReplica) LwwRegisterConfig {
	return LwwRegisterConfig{
		max_value_bytes: r.max_value_bytes_val
	}
}

fn lr_sync_vv_replica(mut vv clock.VectorClock, dvv &clock.DottedVersionVector, rep clock.ReplicaId) ! {
	if !rep.is_valid() {
		return
	}
	c := dvv.contiguous_counter(rep)
	if c > vv.get(rep) {
		dot := clock.new_dot(rep, c) or { return map_clock_err(err) }
		vv.observe(dot) or { return map_clock_err(err) }
	}
}

fn lr_sync_vv_from_dvv(mut vv clock.VectorClock, dvv &clock.DottedVersionVector) ! {
	sz := dvv.encoded_size()
	if sz < 16 {
		return
	}
	mut buf := []u8{len: sz, cap: sz}
	defer {
		if buf.cap > 0 {
			unsafe { buf.free() }
		}
	}
	_ = dvv.encode_into(mut buf) or { return map_clock_err(err) }
	base_len := int(read_u32_le(buf, 4))
	for i in 0 .. base_len {
		off := 16 + i * 16
		if off + 16 > sz {
			break
		}
		rep_u64 := read_u64_le(buf, off)
		cnt := read_u64_le(buf, off + 8)
		if rep_u64 == 0 || cnt == 0 {
			continue
		}
		rep := clock.new_replica_id(rep_u64) or { return map_clock_err(err) }
		if cnt > vv.get(rep) {
			dot := clock.new_dot(rep, cnt) or { return map_clock_err(err) }
			vv.observe(dot) or { return map_clock_err(err) }
		}
	}
}

fn lr_sync_vv_entries(mut vv clock.VectorClock, dvv &clock.DottedVersionVector, entries []ReplicaEntry) ! {
	for i in 0 .. entries.len {
		mv := &entries[i].mv
		for s in mv.siblings {
			lr_sync_vv_replica(mut vv, dvv, s.dot.replica_id())!
			lr_sync_vv_replica(mut vv, dvv, s.origin)!
		}
	}
}

fn lr_free_entries(mut entries []ReplicaEntry) {
	for i in 0 .. entries.len {
		if entries[i].key.cap > 0 {
			unsafe { entries[i].key.free() }
		}
		entries[i].mv.destroy()
		entries[i].lww.destroy()
	}
	if entries.cap > 0 {
		unsafe { entries.free() }
	}
}

fn lr_clone_one_entry(e &ReplicaEntry) !ReplicaEntry {
	mut mv_c := e.mv.clone()!
	lww_c := e.lww.clone() or {
		mv_c.destroy()
		return err
	}
	return ReplicaEntry{
		key:           clone_bytes(e.key)
		mv:            mv_c
		lww:           lww_c
		mut_seq:       e.mut_seq
		reduction_seq: e.reduction_seq
	}
}

fn lr_clone_entries(entries []ReplicaEntry) ![]ReplicaEntry {
	if entries.len == 0 {
		return []ReplicaEntry{}
	}
	mut out := []ReplicaEntry{len: entries.len, cap: entries.len}
	mut built := 0
	mut ok := false
	defer {
		if !ok {
			for i in 0 .. built {
				if out[i].key.cap > 0 {
					unsafe { out[i].key.free() }
				}
				out[i].mv.destroy()
				out[i].lww.destroy()
			}
			if out.cap > 0 {
				unsafe { out.free() }
			}
		}
	}
	for i in 0 .. entries.len {
		out[i] = lr_clone_one_entry(&entries[i])!
		built++
	}
	ok = true
	return out
}

fn lr_insert_entry(mut entries []ReplicaEntry, idx int, entry ReplicaEntry) {
	mut next := []ReplicaEntry{len: entries.len + 1, cap: entries.len + 1}
	for i in 0 .. idx {
		next[i] = entries[i]
	}
	next[idx] = entry
	for i in idx .. entries.len {
		next[i + 1] = entries[i]
	}
	if entries.cap > 0 {
		unsafe { entries.free() }
	}
	unsafe {
		entries = next
	}
}

fn lr_remove_entry(mut entries []ReplicaEntry, idx int) {
	if entries[idx].key.cap > 0 {
		unsafe { entries[idx].key.free() }
	}
	entries[idx].mv.destroy()
	entries[idx].lww.destroy()
	if entries.len == 1 {
		unsafe { entries.free() }
		entries = []ReplicaEntry{}
		return
	}
	mut next := []ReplicaEntry{len: entries.len - 1, cap: entries.len - 1}
	for i in 0 .. idx {
		next[i] = entries[i]
	}
	for i in idx + 1 .. entries.len {
		next[i - 1] = entries[i]
	}
	if entries.cap > 0 {
		unsafe { entries.free() }
	}
	unsafe {
		entries = next
	}
}

// new_local_replica constructs an empty validated LocalReplica owned by id.
pub fn new_local_replica(id clock.ReplicaId, cfg LocalReplicaConfig) !LocalReplica {
	if !id.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid replica id')
	}
	cfg.validate()!
	mut vv := clock.new_vector_clock(clock.VectorClockConfig{
		max_replicas: cfg.max_replicas
		max_counter:  cfg.max_counter
	}) or { return map_clock_err(err) }
	mut dvv := clock.new_dotted_version_vector(clock.DotContextConfig{
		max_replicas:     cfg.max_replicas
		max_pending_dots: cfg.max_pending_dots
		max_counter:      cfg.max_counter
	}) or {
		vv.destroy()
		return map_clock_err(err)
	}
	gc_horizon := clock.new_vector_clock(clock.VectorClockConfig{
		max_replicas: cfg.max_replicas
		max_counter:  cfg.max_counter
	}) or {
		vv.destroy()
		dvv.destroy()
		return map_clock_err(err)
	}
	domain_owned := clone_string(cfg.domain_tag)
	return LocalReplica{
		id_val:               id
		schema_val:           cfg.schema_version
		conflict_mode_val:    cfg.conflict_mode
		tombstone_gc_val:     cfg.tombstone_gc
		prov_overflow_val:    cfg.provenance_overflow
		max_keys_val:         cfg.max_keys
		max_replicas_val:     cfg.max_replicas
		max_counter_val:      cfg.max_counter
		max_pending_val:      cfg.max_pending_dots
		max_siblings_val:     cfg.max_siblings
		max_key_bytes_val:    cfg.max_key_bytes
		max_value_bytes_val:  cfg.max_value_bytes
		max_prov_val:         cfg.max_provenance
		initialized:          true
		domain_owned:         domain_owned
		generation_val:       1
		membership_epoch_val: 1
		vv:                   vv
		dvv:                  dvv
		gc_horizon_val:       gc_horizon
		has_gc:               false
		entries:              []ReplicaEntry{}
		provenance:           []ConflictProvenance{}
		has_delta_buf:        false
		delta_buf:            DeltaIntervalBuffer{}
	}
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

// generation returns r's monotonic mutation generation counter (0 if uninitialized).
pub fn (r &LocalReplica) generation() u64 {
	if !r.initialized {
		return 0
	}
	return r.generation_val
}

// membership_epoch returns r's current membership epoch (0 if uninitialized).
pub fn (r &LocalReplica) membership_epoch() u64 {
	if !r.initialized {
		return 0
	}
	return r.membership_epoch_val
}

// advance_membership_epoch advances r's membership epoch strictly monotonically,
// incrementing r's mutation generation and invalidating stale epochs for
// epoch-checked gc_tombstones_for_epoch and merge_staged_snapshot calls.
pub fn (mut r LocalReplica) advance_membership_epoch(epoch u64) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if epoch <= r.membership_epoch_val {
		return errors.new_literal(err_invalid_input, .invalid_input, 'membership epoch must strictly increase')
	}
	if r.generation_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'replica generation counter exhausted')
	}
	r.membership_epoch_val = epoch
	r.generation_val++
}

// has_gc_horizon reports whether r has recorded a tombstone GC stability horizon.
pub fn (r &LocalReplica) has_gc_horizon() bool {
	return r.initialized && r.has_gc
}

// gc_horizon returns a borrowed view of r's recorded tombstone GC horizon VectorClock
// (empty when has_gc_horizon() is false).
pub fn (r &LocalReplica) gc_horizon() &clock.VectorClock {
	return &r.gc_horizon_val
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

fn lr_lww_force_replace(mut lww LwwRegister, is_tomb bool, ts clock.HybridTimestamp, val []u8) {
	if lww.val.cap > 0 {
		unsafe { lww.val.free() }
	}
	lww.has_entry = true
	lww.tombstone = is_tomb
	lww.ts = ts
	lww.val = if is_tomb { []u8{} } else { clone_bytes(val) }
}

fn lr_lww_beats_with_dot(cand_tomb bool, cand_ts clock.HybridTimestamp, cand_val []u8, cand_has_dot bool, cand_dot clock.Dot, cur_has bool, cur_tomb bool, cur_ts clock.HybridTimestamp, cur_val []u8, cur_has_dot bool, cur_dot clock.Dot) !int {
	if !cur_has {
		return 1
	}
	cmp := cand_ts.compare(cur_ts) or { return map_clock_err(err) }
	if cmp > 0 {
		return 1
	}
	if cmp < 0 {
		return 0
	}
	if cand_tomb != cur_tomb {
		return if cand_tomb { 1 } else { 0 }
	}
	bcmp := cmp_bytes(cand_val, cur_val)
	if bcmp > 0 {
		return 1
	}
	if bcmp < 0 {
		return 0
	}
	if cand_has_dot && cur_has_dot && cand_dot.compare(cur_dot) > 0 {
		return 1
	}
	return 0
}

fn lr_local_next_dot_beats(id clock.ReplicaId, cur_has_dot bool, cur_dot clock.Dot) bool {
	if !cur_has_dot {
		return true
	}
	return id.value() >= cur_dot.replica_id().value()
}

fn (mut r LocalReplica) write_entry(key []u8, value []u8, ts clock.HybridTimestamp, is_tomb bool) !clock.Dot {
	if r.generation_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'replica generation counter exhausted')
	}
	idx, found := lr_find_entry(r.entries, key)
	if !found && r.entries.len >= r.max_keys_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'local replica max_keys reached')
	}
	if r.vv.get(r.id_val) == 0 && r.vv.len() >= r.vv.max_replicas() {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'local replica version vector max_replicas reached')
	}
	mut lww_will_win := !found || r.conflict_mode_val == .multi_value_explicit
	if found && r.conflict_mode_val == .lww_hybrid_clock {
		cur_e := &r.entries[idx]
		cur_has_dot := cur_e.mv.siblings.len > 0
		cur_dot := if cur_has_dot { cur_e.mv.siblings[0].dot } else { clock.Dot{} }
		base_wins := lww_entry_wins(is_tomb, ts, value, cur_e.lww.has_entry, cur_e.lww.tombstone,
			cur_e.lww.ts, cur_e.lww.val)!
		if base_wins {
			lww_will_win = true
		} else if cur_e.lww.has_entry && cur_e.lww.tombstone == is_tomb && cur_e.lww.ts.equal(ts)
			&& bytes_equal(cur_e.lww.val, value) && lr_local_next_dot_beats(r.id_val, cur_has_dot, cur_dot) {
			lww_will_win = true
		}
	}
	will_record_delta := r.has_delta_buf && lww_will_win
	if will_record_delta {
		r.delta_buf.can_accept_single_key(key)!
	}
	dot := r.dvv.next_dot(r.id_val) or { return map_clock_err(err) }
	lr_sync_vv_replica(mut r.vv, &r.dvv, r.id_val)!
	if found {
		if r.conflict_mode_val == .multi_value_explicit {
			r.entries[idx].mv.replace_with_single(r.id_val, dot, ts, is_tomb, value)
		} else if lww_will_win {
			lr_lww_force_replace(mut r.entries[idx].lww, is_tomb, ts, value)
			r.entries[idx].mv.replace_with_single(r.id_val, dot, ts, is_tomb, value)
		}
		r.generation_val++
		if will_record_delta {
			vv_snap := r.vv.clone() or { return map_clock_err(err) }
			r.entries[idx].mut_seq = r.delta_buf.commit_single_key(key, i32(idx), true,
				vv_snap)
		}
		return dot
	}
	mut sibs := []MvSibling{len: 1, cap: 1}
	sibs[0] = MvSibling{
		origin:       r.id_val
		dot:          dot
		hlc:          ts
		is_tombstone: is_tomb
		value:        if is_tomb { []u8{} } else { clone_bytes(value) }
	}
	mv_ctx := clock.new_dotted_version_vector(clock.DotContextConfig{
		max_replicas:     r.max_replicas_val
		max_pending_dots: r.max_pending_val
		max_counter:      r.max_counter_val
	}) or {
		if sibs[0].value.cap > 0 {
			unsafe { sibs[0].value.free() }
		}
		unsafe { sibs.free() }
		return map_clock_err(err)
	}
	mv := MvRegister{
		cfg:         lr_mv_cfg(r)
		initialized: true
		ctx:         mv_ctx
		siblings:    sibs
	}
	lww := LwwRegister{
		cfg:         lr_lww_cfg(r)
		initialized: true
		has_entry:   r.conflict_mode_val == .lww_hybrid_clock
		tombstone:   r.conflict_mode_val == .lww_hybrid_clock && is_tomb
		ts:          if r.conflict_mode_val == .lww_hybrid_clock {
			ts
		} else {
			clock.HybridTimestamp{}
		}
		val:         if r.conflict_mode_val == .lww_hybrid_clock && !is_tomb {
			clone_bytes(value)
		} else {
			[]u8{}
		}
	}
	lr_insert_entry(mut r.entries, idx, ReplicaEntry{
		key:           clone_bytes(key)
		mv:            mv
		lww:           lww
		mut_seq:       0
		reduction_seq: 0
	})
	r.generation_val++
	if will_record_delta {
		vv_snap := r.vv.clone() or { return map_clock_err(err) }
		r.entries[idx].mut_seq = r.delta_buf.commit_single_key(key, i32(idx), true, vv_snap)
	}
	return dot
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
	return r.write_entry(key, value, ts, false)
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
	return r.write_entry(key, []u8{}, ts, true)
}

// has_conflict reports whether key currently holds more than one concurrent sibling version.
pub fn (r &LocalReplica) has_conflict(key []u8) bool {
	if !r.initialized || key.len == 0 || r.conflict_mode_val != .multi_value_explicit {
		return false
	}
	idx, found := lr_find_entry(r.entries, key)
	return found && r.entries[idx].mv.has_conflict()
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
	idx, found := lr_find_entry(r.entries, key)
	if !found {
		return 0, false
	}
	if r.conflict_mode_val == .lww_hybrid_clock {
		v := r.entries[idx].lww.value_view() or { return 0, false }
		if dst.len < v.len {
			return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for value')
		}
		for i in 0 .. v.len {
			dst[i] = v[i]
		}
		return v.len, true
	}
	mv := &r.entries[idx].mv
	if mv.siblings.len == 0 {
		return 0, false
	}
	if mv.siblings.len > 1 {
		return errors.new_literal(err_conflict_unresolved, .conflict, 'key has unresolved multi-value conflict')
	}
	s := &mv.siblings[0]
	if s.is_tombstone {
		return 0, false
	}
	if dst.len < s.value.len {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for value')
	}
	for i in 0 .. s.value.len {
		dst[i] = s.value[i]
	}
	return s.value.len, true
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
	idx, found := lr_find_entry(r.entries, key)
	if !found {
		return errors.new_literal(err_not_found, .not_found, 'key not found for conflict')
	}
	if r.conflict_mode_val != .multi_value_explicit || !r.entries[idx].mv.has_conflict() {
		return errors.new_literal(err_no_conflict, .conflict, 'key has no multi-value conflict')
	}
	mv := &r.entries[idx].mv
	mut branches := []ConflictBranch{len: mv.siblings.len, cap: mv.siblings.len}
	for i in 0 .. mv.siblings.len {
		s := &mv.siblings[i]
		branches[i] = ConflictBranch{
			origin:       s.origin
			dot:          s.dot
			hlc:          s.hlc
			is_tombstone: s.is_tombstone
			value:        if s.is_tombstone { []u8{} } else { clone_bytes(s.value) }
		}
	}
	return Conflict{
		schema_val:  r.schema_val
		initialized: true
		domain:      clone_string(r.domain_owned)
		key_buf:     clone_bytes(key)
		branches:    branches
	}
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
	idx, found := lr_find_entry(r.entries, prov.key_view())
	if !found {
		return errors.new_literal(err_not_found, .not_found, 'resolved conflict key not found')
	}
	if r.conflict_mode_val != .multi_value_explicit {
		return errors.new_literal(err_no_conflict, .conflict, 'apply_resolution requires multi_value_explicit mode')
	}
	mv := &r.entries[idx].mv
	if mv.siblings.len != prov.superseded.len {
		return errors.new_literal(err_stale_conflict, .conflict, 'conflict sibling count changed since capture')
	}
	for i in 0 .. mv.siblings.len {
		if !mv.siblings[i].dot.equal(prov.superseded[i].dot) {
			return errors.new_literal(err_stale_conflict, .conflict, 'conflict sibling dot set changed since capture')
		}
	}
	if !resolved.is_tombstone() && resolved.value_view().len > r.max_value_bytes_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'resolved value exceeds max_value_bytes')
	}
	if r.provenance.len >= r.max_prov_val && r.prov_overflow_val == .reject_when_full {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'provenance log is full')
	}
	if r.generation_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'replica generation counter exhausted')
	}
	if r.vv.get(r.id_val) == 0 && r.vv.len() >= r.vv.max_replicas() {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'local replica version vector max_replicas reached')
	}
	if r.has_delta_buf {
		r.delta_buf.can_accept_single_key(prov.key_view())!
	}
	mut prov_copy := prov.clone()!
	dot := r.dvv.next_dot(r.id_val) or {
		prov_copy.destroy()
		return map_clock_err(err)
	}
	lr_sync_vv_replica(mut r.vv, &r.dvv, r.id_val) or {
		prov_copy.destroy()
		return err
	}
	r.entries[idx].mv.replace_with_single(r.id_val, dot, prov.resolved_at(), resolved.is_tombstone(),
		resolved.value_view())
	if r.provenance.len >= r.max_prov_val {
		r.provenance[0].destroy()
		for i in 1 .. r.provenance.len {
			r.provenance[i - 1] = r.provenance[i]
		}
		r.provenance[r.provenance.len - 1] = prov_copy
	} else {
		mut next_prov := []ConflictProvenance{len: r.provenance.len + 1, cap: r.provenance.len + 1}
		for i in 0 .. r.provenance.len {
			next_prov[i] = r.provenance[i]
		}
		next_prov[r.provenance.len] = prov_copy
		if r.provenance.cap > 0 {
			unsafe { r.provenance.free() }
		}
		r.provenance = next_prov
	}
	r.generation_val++
	if r.has_delta_buf {
		vv_snap := r.vv.clone() or { return map_clock_err(err) }
		r.entries[idx].mut_seq = r.delta_buf.commit_single_key(prov.key_view(), i32(idx),
			true, vv_snap)
	}
}

fn lr_merge_mv_siblings(a []MvSibling, a_dvv &clock.DottedVersionVector, b []MvSibling, b_dvv &clock.DottedVersionVector, max_siblings int, max_val_bytes int) ![]MvSibling {
	mut i := 0
	mut j := 0
	mut kept_cnt := 0
	for i < a.len || j < b.len {
		mut picked := MvSibling{}
		if i < a.len && j < b.len {
			c := a[i].dot.compare(b[j].dot)
			if c == 0 {
				picked = a[i]
				i++
				j++
			} else if c < 0 {
				s := a[i]
				i++
				if b_dvv.contains(s.dot) {
					continue
				}
				picked = s
			} else {
				s := b[j]
				j++
				if a_dvv.contains(s.dot) {
					continue
				}
				picked = s
			}
		} else if i < a.len {
			s := a[i]
			i++
			if b_dvv.contains(s.dot) {
				continue
			}
			picked = s
		} else {
			s := b[j]
			j++
			if a_dvv.contains(s.dot) {
				continue
			}
			picked = s
		}
		if !picked.is_tombstone && picked.value.len > max_val_bytes {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged sibling value exceeds max_value_bytes')
		}
		kept_cnt++
	}
	if kept_cnt > max_siblings {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged siblings exceed max_siblings')
	}
	if kept_cnt == 0 {
		return []MvSibling{}
	}
	mut out := []MvSibling{len: kept_cnt, cap: kept_cnt}
	i = 0
	j = 0
	mut k := 0
	for i < a.len || j < b.len {
		mut picked := MvSibling{}
		if i < a.len && j < b.len {
			c := a[i].dot.compare(b[j].dot)
			if c == 0 {
				picked = a[i]
				i++
				j++
			} else if c < 0 {
				s := a[i]
				i++
				if b_dvv.contains(s.dot) {
					continue
				}
				picked = s
			} else {
				s := b[j]
				j++
				if a_dvv.contains(s.dot) {
					continue
				}
				picked = s
			}
		} else if i < a.len {
			s := a[i]
			i++
			if b_dvv.contains(s.dot) {
				continue
			}
			picked = s
		} else {
			s := b[j]
			j++
			if a_dvv.contains(s.dot) {
				continue
			}
			picked = s
		}
		out[k] = MvSibling{
			origin:       picked.origin
			dot:          picked.dot
			hlc:          picked.hlc
			is_tombstone: picked.is_tombstone
			value:        if picked.is_tombstone { []u8{} } else { clone_bytes(picked.value) }
		}
		k++
	}
	return out
}

fn lr_count_conflicts(entries []ReplicaEntry, mode ConflictMode) int {
	if mode != .multi_value_explicit {
		return 0
	}
	mut c := 0
	for i in 0 .. entries.len {
		if entries[i].mv.has_conflict() {
			c++
		}
	}
	return c
}

fn lr_siblings_equal(a []MvSibling, b []MvSibling) bool {
	if a.len != b.len {
		return false
	}
	for i in 0 .. a.len {
		if !a[i].dot.equal(b[i].dot) || a[i].is_tombstone != b[i].is_tombstone
			|| !a[i].origin.equal(b[i].origin) || !a[i].hlc.equal(b[i].hlc)
			|| !bytes_equal(a[i].value, b[i].value) {
			return false
		}
	}
	return true
}

fn lr_siblings_dropped(old_sibs []MvSibling, new_sibs []MvSibling) bool {
	for os in old_sibs {
		mut kept_dot := false
		for ns in new_sibs {
			if os.dot.equal(ns.dot) {
				kept_dot = true
				break
			}
		}
		if !kept_dot {
			return true
		}
	}
	return false
}

fn lr_lww_fields_equal(a_has bool, a_tomb bool, a_ts clock.HybridTimestamp, a_val []u8, b_has bool, b_tomb bool, b_ts clock.HybridTimestamp, b_val []u8) bool {
	if a_has != b_has {
		return false
	}
	if !a_has {
		return true
	}
	return a_tomb == b_tomb && a_ts.equal(b_ts) && bytes_equal(a_val, b_val)
}

fn lr_gc_horizon_advanced(has_gc bool, cur &clock.VectorClock, next_has_gc bool, next &clock.VectorClock) !int {
	if !has_gc && next_has_gc {
		return 1
	}
	if has_gc && next_has_gc {
		old_dom := cur.dominates(next) or { return map_clock_err(err) }
		if !old_dom {
			return 1
		}
	}
	return 0
}

@[heap]
struct MergeScratch {
mut:
	tmp_dvv        clock.DottedVersionVector
	tmp_vv         clock.VectorClock
	tmp_gc_horizon clock.VectorClock
	tmp_has_gc     bool
	buf            []ReplicaEntry
	out_len        int
	changed_refs   []DeltaKeyRef
	changed_len    int
	removed_refs   []DeltaKeyRef
	removed_len    int
	ok             bool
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
	return r.merge_raw_state(remote.id_val, remote.entries, &remote.dvv, &remote.vv, remote.has_gc,
		&remote.gc_horizon_val)
}

fn (mut r LocalReplica) merge_raw_state(remote_id clock.ReplicaId, remote_entries []ReplicaEntry, remote_dvv &clock.DottedVersionVector, remote_vv &clock.VectorClock, remote_has_gc bool, remote_gc_horizon &clock.VectorClock) !MergeReport {
	if r.generation_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'replica generation counter exhausted')
	}
	mut ms := &MergeScratch{
		tmp_dvv: r.dvv.clone() or { return map_clock_err(err) }
	}
	defer {
		if !ms.ok {
			ms.tmp_dvv.destroy()
			ms.tmp_vv.destroy()
			ms.tmp_gc_horizon.destroy()
			for idx in 0 .. ms.out_len {
				if ms.buf[idx].key.cap > 0 {
					unsafe { ms.buf[idx].key.free() }
				}
				ms.buf[idx].mv.destroy()
				ms.buf[idx].lww.destroy()
			}
			if ms.buf.cap > 0 {
				unsafe { ms.buf.free() }
			}
		}
		if ms.changed_refs.cap > 0 {
			unsafe { ms.changed_refs.free() }
		}
		if ms.removed_refs.cap > 0 {
			unsafe { ms.removed_refs.free() }
		}
		unsafe { free(ms) }
	}
	ms.tmp_dvv.merge(remote_dvv) or { return map_clock_err(err) }
	ms.tmp_vv = r.vv.clone() or { return map_clock_err(err) }
	ms.tmp_vv.merge(remote_vv) or { return map_clock_err(err) }
	lr_sync_vv_from_dvv(mut ms.tmp_vv, &ms.tmp_dvv)!
	ms.tmp_gc_horizon = r.gc_horizon_val.clone() or { return map_clock_err(err) }
	ms.tmp_has_gc = r.has_gc
	if remote_has_gc {
		ms.tmp_gc_horizon.merge(remote_gc_horizon) or { return map_clock_err(err) }
		ms.tmp_has_gc = true
	}
	lr_sync_vv_replica(mut ms.tmp_vv, &ms.tmp_dvv, r.id_val)!
	lr_sync_vv_replica(mut ms.tmp_vv, &ms.tmp_dvv, remote_id)!
	lr_sync_vv_entries(mut ms.tmp_vv, &ms.tmp_dvv, r.entries)!
	lr_sync_vv_entries(mut ms.tmp_vv, &ms.tmp_dvv, remote_entries)!

	max_cand := r.entries.len + remote_entries.len
	ms.buf = if max_cand > 0 {
		[]ReplicaEntry{len: max_cand, cap: max_cand}
	} else {
		[]ReplicaEntry{}
	}
	mut next_delta_seq := u64(0)
	if r.has_delta_buf {
		if r.delta_buf.head_seq_val == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'delta interval sequence counter exhausted')
		}
		next_delta_seq = r.delta_buf.head_seq_val + 1
		if max_cand > 0 {
			ms.changed_refs = []DeltaKeyRef{len: max_cand, cap: max_cand}
		}
		if r.entries.len > 0 {
			ms.removed_refs = []DeltaKeyRef{len: r.entries.len, cap: r.entries.len}
		}
	}

	mut i := 0
	mut j := 0
	for i < r.entries.len || j < remote_entries.len {
		mut cmp := 0
		if i < r.entries.len && j < remote_entries.len {
			cmp = cmp_bytes(r.entries[i].key, remote_entries[j].key)
		} else if i < r.entries.len {
			cmp = -1
		} else {
			cmp = 1
		}
		if cmp < 0 {
			a := &r.entries[i]
			i++
			kept := lr_merge_mv_siblings(a.mv.siblings, &r.dvv, []MvSibling{}, remote_dvv,
				r.max_siblings_val, r.max_value_bytes_val)!
			if kept.len == 0 {
				if r.has_delta_buf {
					ms.removed_refs[ms.removed_len] = DeltaKeyRef{
						key: a.key
					}
					ms.removed_len++
				}
				continue
			}
			if a.key.len > r.max_key_bytes_val {
				for idx in 0 .. kept.len {
					if kept[idx].value.cap > 0 {
						unsafe { kept[idx].value.free() }
					}
				}
				unsafe { kept.free() }
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'key exceeds max_key_bytes')
			}
			mut entry_seq := a.mut_seq
			mut entry_red := a.reduction_seq
			if r.has_delta_buf && !lr_siblings_equal(a.mv.siblings, kept) {
				dropped := lr_siblings_dropped(a.mv.siblings, kept)
				ms.changed_refs[ms.changed_len] = DeltaKeyRef{
					key:        a.key
					is_reduced: dropped
				}
				ms.changed_len++
				entry_seq = next_delta_seq
				if dropped {
					entry_red = next_delta_seq
				}
			}
			mut mv := new_mv_register(lr_mv_cfg(r)) or {
				for idx in 0 .. kept.len {
					if kept[idx].value.cap > 0 {
						unsafe { kept[idx].value.free() }
					}
				}
				unsafe { kept.free() }
				return err
			}
			mv.siblings = kept
			lww := a.lww.clone() or {
				mv.destroy()
				return err
			}
			ms.buf[ms.out_len] = ReplicaEntry{
				key:           clone_bytes(a.key)
				mv:            mv
				lww:           lww
				mut_seq:       entry_seq
				reduction_seq: entry_red
			}
			ms.out_len++
		} else if cmp > 0 {
			b := &remote_entries[j]
			j++
			kept := lr_merge_mv_siblings([]MvSibling{}, &r.dvv, b.mv.siblings, remote_dvv,
				r.max_siblings_val, r.max_value_bytes_val)!
			if kept.len == 0 {
				continue
			}
			if b.key.len > r.max_key_bytes_val {
				for idx in 0 .. kept.len {
					if kept[idx].value.cap > 0 {
						unsafe { kept[idx].value.free() }
					}
				}
				unsafe { kept.free() }
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'remote key exceeds max_key_bytes')
			}
			mut mv := new_mv_register(lr_mv_cfg(r)) or {
				for idx in 0 .. kept.len {
					if kept[idx].value.cap > 0 {
						unsafe { kept[idx].value.free() }
					}
				}
				unsafe { kept.free() }
				return err
			}
			mv.siblings = kept
			mut lww := new_lww_register(lr_lww_cfg(r)) or {
				mv.destroy()
				return err
			}
			if r.conflict_mode_val == .lww_hybrid_clock {
				lww.merge(&b.lww) or {
					mv.destroy()
					lww.destroy()
					return err
				}
			}
			ms.buf[ms.out_len] = ReplicaEntry{
				key:     clone_bytes(b.key)
				mv:      mv
				lww:     lww
				mut_seq: next_delta_seq
			}
			ms.out_len++
			if r.has_delta_buf {
				ms.changed_refs[ms.changed_len] = DeltaKeyRef{
					key: b.key
				}
				ms.changed_len++
			}
		} else {
			a := &r.entries[i]
			b := &remote_entries[j]
			i++
			j++
			if r.conflict_mode_val == .lww_hybrid_clock {
				// Filter causally superseded/GC'd dots before applying LWW timestamp order
				// so a stale snapshot cannot resurrect a reclaimed value over a newer concurrent dot.
				a_has_dot := a.mv.siblings.len > 0
				b_has_dot := b.mv.siblings.len > 0
				same_dot := a_has_dot && b_has_dot
					&& a.mv.siblings[0].dot.equal(b.mv.siblings[0].dot)
				a_alive := !a_has_dot || same_dot || !remote_dvv.contains(a.mv.siblings[0].dot)
				b_alive := !b_has_dot || same_dot || !r.dvv.contains(b.mv.siblings[0].dot)
				if !a_alive && !b_alive {
					if r.has_delta_buf {
						ms.removed_refs[ms.removed_len] = DeltaKeyRef{
							key: a.key
						}
						ms.removed_len++
					}
					continue
				}
				if a_alive && !b_alive {
					ms.buf[ms.out_len] = lr_clone_one_entry(a)!
					ms.out_len++
					continue
				}
				if !a_alive && b_alive {
					if b.key.len > r.max_key_bytes_val {
						return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'remote key exceeds max_key_bytes')
					}
					mut lww := new_lww_register(lr_lww_cfg(r))!
					lww.merge(&b.lww) or {
						lww.destroy()
						return err
					}
					mut mv := new_mv_register(lr_mv_cfg(r)) or {
						lww.destroy()
						return err
					}
					if b.mv.siblings.len > 0 {
						sb := &b.mv.siblings[0]
						if !sb.is_tombstone && sb.value.len > r.max_value_bytes_val {
							lww.destroy()
							mv.destroy()
							return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged sibling value exceeds max_value_bytes')
						}
						mv.replace_with_single(sb.origin, sb.dot, sb.hlc, sb.is_tombstone,
							sb.value)
					}
					ms.buf[ms.out_len] = ReplicaEntry{
						key:     clone_bytes(a.key)
						mv:      mv
						lww:     lww
						mut_seq: next_delta_seq
					}
					ms.out_len++
					if r.has_delta_buf {
						ms.changed_refs[ms.changed_len] = DeltaKeyRef{
							key: a.key
						}
						ms.changed_len++
					}
					continue
				}
				a_dot := if a_has_dot { a.mv.siblings[0].dot } else { clock.Dot{} }
				b_dot := if b_has_dot { b.mv.siblings[0].dot } else { clock.Dot{} }
				b_wins_i := lr_lww_beats_with_dot(b.lww.tombstone, b.lww.ts, b.lww.val,
					b_has_dot, b_dot, a.lww.has_entry, a.lww.tombstone, a.lww.ts, a.lww.val,
					a_has_dot, a_dot)!
				b_wins := b_wins_i != 0
				mut lww := if b_wins { b.lww.clone()! } else { a.lww.clone()! }
				if b_wins && !lww.tombstone && lww.val.len > r.max_value_bytes_val {
					lww.destroy()
					return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged sibling value exceeds max_value_bytes')
				}
				mut mv := new_mv_register(lr_mv_cfg(r)) or {
					lww.destroy()
					return err
				}
				src_mv := if b_wins && b.mv.siblings.len > 0 { &b.mv } else { &a.mv }
				if src_mv.siblings.len > 0 {
					s := &src_mv.siblings[0]
					mv.replace_with_single(s.origin, s.dot, s.hlc, s.is_tombstone, s.value)
				}
				mut entry_seq := a.mut_seq
				if r.has_delta_buf && (!lr_lww_fields_equal(a.lww.has_entry, a.lww.tombstone,
					a.lww.ts, a.lww.val, lww.has_entry, lww.tombstone, lww.ts, lww.val)
					|| !lr_siblings_equal(a.mv.siblings, mv.siblings)) {
					ms.changed_refs[ms.changed_len] = DeltaKeyRef{
						key: a.key
					}
					ms.changed_len++
					entry_seq = next_delta_seq
				}
				ms.buf[ms.out_len] = ReplicaEntry{
					key:           clone_bytes(a.key)
					mv:            mv
					lww:           lww
					mut_seq:       entry_seq
					reduction_seq: a.reduction_seq
				}
				ms.out_len++
			} else {
				kept := lr_merge_mv_siblings(a.mv.siblings, &r.dvv, b.mv.siblings, remote_dvv,
					r.max_siblings_val, r.max_value_bytes_val)!
				if kept.len == 0 {
					if r.has_delta_buf {
						ms.removed_refs[ms.removed_len] = DeltaKeyRef{
							key: a.key
						}
						ms.removed_len++
					}
					continue
				}
				mut entry_seq := a.mut_seq
				mut entry_red := a.reduction_seq
				if r.has_delta_buf && !lr_siblings_equal(a.mv.siblings, kept) {
					dropped := lr_siblings_dropped(a.mv.siblings, kept)
					ms.changed_refs[ms.changed_len] = DeltaKeyRef{
						key:        a.key
						is_reduced: dropped
					}
					ms.changed_len++
					entry_seq = next_delta_seq
					if dropped {
						entry_red = next_delta_seq
					}
				}
				mut mv := new_mv_register(lr_mv_cfg(r)) or {
					for idx in 0 .. kept.len {
						if kept[idx].value.cap > 0 {
							unsafe { kept[idx].value.free() }
						}
					}
					unsafe { kept.free() }
					return err
				}
				mv.siblings = kept
				lww := a.lww.clone() or {
					mv.destroy()
					return err
				}
				ms.buf[ms.out_len] = ReplicaEntry{
					key:           clone_bytes(a.key)
					mv:            mv
					lww:           lww
					mut_seq:       entry_seq
					reduction_seq: entry_red
				}
				ms.out_len++
			}
		}
	}
	if ms.out_len > r.max_keys_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged local replica exceeds max_keys')
	}
	mut gc_advanced := false
	mut head_vv_snap := clock.VectorClock{}
	mut has_head_vv_snap := false
	if r.has_delta_buf {
		gc_adv_i := lr_gc_horizon_advanced(r.has_gc, &r.gc_horizon_val, ms.tmp_has_gc,
			&ms.tmp_gc_horizon)!
		gc_advanced = gc_adv_i != 0
		r.delta_buf.can_accept_batch(ms.changed_refs, ms.changed_len, ms.removed_refs,
			ms.removed_len)!
		if ms.changed_len > 0 || gc_advanced || ms.removed_len > 0 {
			head_vv_snap = ms.tmp_vv.clone() or { return map_clock_err(err) }
			has_head_vv_snap = true
		}
	}

	mut final_entries := if ms.out_len > 0 {
		[]ReplicaEntry{len: ms.out_len, cap: ms.out_len}
	} else {
		[]ReplicaEntry{}
	}
	for idx in 0 .. ms.out_len {
		final_entries[idx] = ms.buf[idx]
	}
	if ms.buf.cap > 0 {
		unsafe { ms.buf.free() }
	}
	if r.has_delta_buf {
		r.delta_buf.commit_batch(ms.changed_refs, ms.changed_len, ms.removed_refs, ms.removed_len,
			gc_advanced, ms.removed_len > 0, has_head_vv_snap, head_vv_snap)
	}
	lr_free_entries(mut r.entries)
	r.entries = final_entries
	r.dvv.destroy()
	r.dvv = ms.tmp_dvv
	r.vv.destroy()
	r.vv = ms.tmp_vv
	r.gc_horizon_val.destroy()
	r.gc_horizon_val = ms.tmp_gc_horizon
	r.has_gc = ms.tmp_has_gc
	r.generation_val++
	ms.ok = true
	return MergeReport{
		keys_merged:      r.entries.len
		conflicts_active: lr_count_conflicts(r.entries, r.conflict_mode_val)
	}
}

// export_changeset_since builds a schema- and mode-bound delta ChangeSet containing all
// siblings of any key with at least one causal dot not yet dominated by peer_vv.
// Fails closed with err_unsafe_gc_horizon if r has reclaimed tombstones and peer_vv
// does not dominate r's GC horizon.
pub fn (r &LocalReplica) export_changeset_since(peer_vv &clock.VectorClock) !ChangeSet {
	if !r.initialized || !peer_vv.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica or peer version vector')
	}
	if r.has_gc {
		dom := peer_vv.dominates(&r.gc_horizon_val) or { return map_clock_err(err) }
		if !dom {
			return errors.new_literal(err_unsafe_gc_horizon, .conflict, 'peer predates local tombstone gc; full merge or merkle resync required')
		}
	}
	mut ctx := r.dvv.clone() or { return map_clock_err(err) }
	mut ok := false
	defer {
		if !ok {
			ctx.destroy()
		}
	}
	mut count := 0
	for i in 0 .. r.entries.len {
		mv := &r.entries[i].mv
		mut key_has_delta := false
		for s in mv.siblings {
			if s.dot.counter() > peer_vv.get(s.dot.replica_id()) {
				key_has_delta = true
				break
			}
		}
		if key_has_delta {
			count += mv.siblings.len
		}
	}
	mut entries := if count > 0 {
		[]DeltaEntry{len: count, cap: count}
	} else {
		[]DeltaEntry{}
	}
	mut k := 0
	for i in 0 .. r.entries.len {
		e_key := r.entries[i].key
		mv := &r.entries[i].mv
		mut key_has_delta := false
		for s in mv.siblings {
			if s.dot.counter() > peer_vv.get(s.dot.replica_id()) {
				key_has_delta = true
				break
			}
		}
		if key_has_delta {
			for s in mv.siblings {
				entries[k] = DeltaEntry{
					key:          clone_bytes(e_key)
					origin:       s.origin
					dot:          s.dot
					hlc:          s.hlc
					is_tombstone: s.is_tombstone
					value:        if s.is_tombstone { []u8{} } else { clone_bytes(s.value) }
				}
				k++
			}
		}
	}
	ok = true
	return ChangeSet{
		origin_val:        r.id_val
		schema_val:        r.schema_val
		conflict_mode_val: r.conflict_mode_val
		initialized:       true
		domain:            clone_string(r.domain_owned)
		context:           ctx
		entries:           entries
	}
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
	if r.generation_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'replica generation counter exhausted')
	}
	for e in cs.entries {
		if e.key.len == 0 || !e.origin.is_valid() || !e.dot.is_valid() || !e.hlc.is_valid() {
			return errors.new_literal(err_invalid_input, .invalid_input, 'invalid delta entry in changeset')
		}
		if e.key.len > r.max_key_bytes_val || (!e.is_tombstone && e.value.len > r.max_value_bytes_val) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'changeset entry exceeds key or value limit')
		}
	}

	mut ms := &MergeScratch{
		tmp_dvv: r.dvv.clone() or { return map_clock_err(err) }
	}
	defer {
		if !ms.ok {
			ms.tmp_dvv.destroy()
			ms.tmp_vv.destroy()
			lr_free_entries(mut ms.buf)
		}
		if ms.changed_refs.cap > 0 {
			unsafe { ms.changed_refs.free() }
		}
		if ms.removed_refs.cap > 0 {
			unsafe { ms.removed_refs.free() }
		}
		unsafe { free(ms) }
	}
	ms.tmp_dvv.merge(&cs.context) or { return map_clock_err(err) }

	ms.tmp_vv = r.vv.clone() or { return map_clock_err(err) }
	lr_sync_vv_from_dvv(mut ms.tmp_vv, &ms.tmp_dvv)!
	lr_sync_vv_replica(mut ms.tmp_vv, &ms.tmp_dvv, r.id_val)!
	lr_sync_vv_replica(mut ms.tmp_vv, &ms.tmp_dvv, cs.origin_val)!
	for e in cs.entries {
		lr_sync_vv_replica(mut ms.tmp_vv, &ms.tmp_dvv, e.dot.replica_id())!
		lr_sync_vv_replica(mut ms.tmp_vv, &ms.tmp_dvv, e.origin)!
	}

	ms.buf = lr_clone_entries(r.entries)!
	mut next_delta_seq := u64(0)
	if r.has_delta_buf {
		if r.delta_buf.head_seq_val == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'delta interval sequence counter exhausted')
		}
		next_delta_seq = r.delta_buf.head_seq_val + 1
		if cs.entries.len > 0 {
			ms.changed_refs = []DeltaKeyRef{len: cs.entries.len, cap: cs.entries.len}
			ms.removed_refs = []DeltaKeyRef{len: cs.entries.len, cap: cs.entries.len}
		}
	}

	mut applied := 0
	mut ignored := 0
	mut pos := 0
	for pos < cs.entries.len {
		group_key := cs.entries[pos].key
		mut end := pos + 1
		for end < cs.entries.len && bytes_equal(cs.entries[end].key, group_key) {
			end++
		}
		mut group_new := 0
		for g in pos .. end {
			if r.dvv.contains(cs.entries[g].dot) {
				ignored++
			} else {
				applied++
				group_new++
			}
		}
		idx, found := lr_find_entry(ms.buf, group_key)
		if r.conflict_mode_val == .lww_hybrid_clock {
			if !found {
				if group_new > 0 {
					if ms.buf.len >= r.max_keys_val {
						return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'changeset apply exceeds max_keys')
					}
					mut first_idx := -1
					for g in pos .. end {
						if !r.dvv.contains(cs.entries[g].dot) {
							first_idx = g
							break
						}
					}
					fe := &cs.entries[first_idx]
					mut sibs := []MvSibling{len: 1, cap: 1}
					sibs[0] = MvSibling{
						origin:       fe.origin
						dot:          fe.dot
						hlc:          fe.hlc
						is_tombstone: fe.is_tombstone
						value:        if fe.is_tombstone { []u8{} } else { clone_bytes(fe.value) }
					}
					mut sibs_owned := true
					defer {
						if sibs_owned {
							if sibs[0].value.cap > 0 {
								unsafe { sibs[0].value.free() }
							}
							if sibs.cap > 0 {
								unsafe { sibs.free() }
							}
						}
					}
					mv_ctx := clock.new_dotted_version_vector(clock.DotContextConfig{
						max_replicas:     r.max_replicas_val
						max_pending_dots: r.max_pending_val
						max_counter:      r.max_counter_val
					}) or { return map_clock_err(err) }
					lr_insert_entry(mut ms.buf, idx, ReplicaEntry{
						key: clone_bytes(group_key)
						mv:  MvRegister{
							cfg:         lr_mv_cfg(r)
							initialized: true
							ctx:         mv_ctx
							siblings:    sibs
						}
						lww: LwwRegister{
							cfg:         lr_lww_cfg(r)
							initialized: true
							has_entry:   true
							tombstone:   fe.is_tombstone
							ts:          fe.hlc
							val:         if !fe.is_tombstone {
								clone_bytes(fe.value)
							} else {
								[]u8{}
							}
						}
					})
					sibs_owned = false
					for g in first_idx + 1 .. end {
						e := &cs.entries[g]
						if r.dvv.contains(e.dot) {
							continue
						}
						cur_has_d := ms.buf[idx].mv.siblings.len > 0
						cur_d := if cur_has_d {
							ms.buf[idx].mv.siblings[0].dot
						} else {
							clock.Dot{}
						}
						won_i := lr_lww_beats_with_dot(e.is_tombstone, e.hlc, e.value,
							true, e.dot, ms.buf[idx].lww.has_entry, ms.buf[idx].lww.tombstone,
							ms.buf[idx].lww.ts, ms.buf[idx].lww.val, cur_has_d, cur_d)!
						if won_i != 0 {
							lr_lww_force_replace(mut ms.buf[idx].lww, e.is_tombstone, e.hlc,
								e.value)
							ms.buf[idx].mv.replace_with_single(e.origin, e.dot, e.hlc,
								e.is_tombstone, e.value)
						}
					}
					if r.has_delta_buf {
						ms.buf[idx].mut_seq = next_delta_seq
						ms.changed_refs[ms.changed_len] = DeltaKeyRef{
							key: group_key
						}
						ms.changed_len++
					}
				}
			} else {
				// Apply the same causal dot-survival filter as merge_raw_state before LWW ordering
				// so a GC'd or superseded local tombstone never suppresses a live concurrent dot.
				a_has_dot := ms.buf[idx].mv.siblings.len > 0
				a_dot := if a_has_dot { ms.buf[idx].mv.siblings[0].dot } else { clock.Dot{} }
				mut a_in_remote := false
				for g in pos .. end {
					if a_has_dot && cs.entries[g].dot.equal(a_dot) {
						a_in_remote = true
						break
					}
				}
				a_alive := !a_has_dot || a_in_remote || !cs.context.contains(a_dot)
				mut best_idx := -1
				for g in pos .. end {
					e := &cs.entries[g]
					e_alive := !r.dvv.contains(e.dot) || (a_has_dot && e.dot.equal(a_dot))
					if !e_alive {
						continue
					}
					if best_idx < 0 {
						best_idx = g
					} else {
						be := &cs.entries[best_idx]
						wins_i := lr_lww_beats_with_dot(e.is_tombstone, e.hlc, e.value,
							true, e.dot, true, be.is_tombstone, be.hlc, be.value, true,
							be.dot)!
						if wins_i != 0 {
							best_idx = g
						}
					}
				}
				if !a_alive && best_idx < 0 {
					if r.has_delta_buf {
						ms.removed_refs[ms.removed_len] = DeltaKeyRef{
							key: group_key
						}
						ms.removed_len++
					}
					lr_remove_entry(mut ms.buf, idx)
				} else if !a_alive && best_idx >= 0 {
					be := &cs.entries[best_idx]
					lr_lww_force_replace(mut ms.buf[idx].lww, be.is_tombstone, be.hlc,
						be.value)
					ms.buf[idx].mv.replace_with_single(be.origin, be.dot, be.hlc, be.is_tombstone,
						be.value)
					if r.has_delta_buf {
						ms.buf[idx].mut_seq = next_delta_seq
						ms.changed_refs[ms.changed_len] = DeltaKeyRef{
							key: group_key
						}
						ms.changed_len++
					}
				} else if a_alive && best_idx >= 0 {
					be := &cs.entries[best_idx]
					if !a_has_dot || !be.dot.equal(a_dot) {
						wins_i := lr_lww_beats_with_dot(be.is_tombstone, be.hlc, be.value,
							true, be.dot, ms.buf[idx].lww.has_entry, ms.buf[idx].lww.tombstone,
							ms.buf[idx].lww.ts, ms.buf[idx].lww.val, a_has_dot, a_dot)!
						if wins_i != 0 {
							lr_lww_force_replace(mut ms.buf[idx].lww, be.is_tombstone,
								be.hlc, be.value)
							ms.buf[idx].mv.replace_with_single(be.origin, be.dot, be.hlc,
								be.is_tombstone, be.value)
							if r.has_delta_buf {
								ms.buf[idx].mut_seq = next_delta_seq
								ms.changed_refs[ms.changed_len] = DeltaKeyRef{
									key: group_key
								}
								ms.changed_len++
							}
						}
					}
				}
			}
		} else {
			group_len := end - pos
			mut key_sibs := []MvSibling{len: group_len, cap: group_len}
			for g in 0 .. group_len {
				e := &cs.entries[pos + g]
				key_sibs[g] = MvSibling{
					origin:       e.origin
					dot:          e.dot
					hlc:          e.hlc
					is_tombstone: e.is_tombstone
					value:        if e.is_tombstone { []u8{} } else { clone_bytes(e.value) }
				}
			}
			local_sibs := if found { ms.buf[idx].mv.siblings } else { []MvSibling{} }
			kept := lr_merge_mv_siblings(local_sibs, &r.dvv, key_sibs, &cs.context,
				r.max_siblings_val, r.max_value_bytes_val) or {
				for s_idx in 0 .. key_sibs.len {
					if key_sibs[s_idx].value.cap > 0 {
						unsafe { key_sibs[s_idx].value.free() }
					}
				}
				unsafe { key_sibs.free() }
				return err
			}
			for s_idx in 0 .. key_sibs.len {
				if key_sibs[s_idx].value.cap > 0 {
					unsafe { key_sibs[s_idx].value.free() }
				}
			}
			unsafe { key_sibs.free() }
			if !found {
				if kept.len > 0 {
					if ms.buf.len >= r.max_keys_val {
						for s_idx in 0 .. kept.len {
							if kept[s_idx].value.cap > 0 {
								unsafe { kept[s_idx].value.free() }
							}
						}
						unsafe { kept.free() }
						return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'changeset apply exceeds max_keys')
					}
					mv_ctx := clock.new_dotted_version_vector(clock.DotContextConfig{
						max_replicas:     r.max_replicas_val
						max_pending_dots: r.max_pending_val
						max_counter:      r.max_counter_val
					}) or {
						for s_idx in 0 .. kept.len {
							if kept[s_idx].value.cap > 0 {
								unsafe { kept[s_idx].value.free() }
							}
						}
						unsafe { kept.free() }
						return map_clock_err(err)
					}
					lr_insert_entry(mut ms.buf, idx, ReplicaEntry{
						key: clone_bytes(group_key)
						mv:  MvRegister{
							cfg:         lr_mv_cfg(r)
							initialized: true
							ctx:         mv_ctx
							siblings:    kept
						}
						lww: LwwRegister{
							cfg:         lr_lww_cfg(r)
							initialized: true
							has_entry:   false
							tombstone:   false
							ts:          clock.HybridTimestamp{}
							val:         []u8{}
						}
					})
					if r.has_delta_buf {
						ms.buf[idx].mut_seq = next_delta_seq
						ms.changed_refs[ms.changed_len] = DeltaKeyRef{
							key: group_key
						}
						ms.changed_len++
					}
				}
			} else {
				if kept.len == 0 {
					if r.has_delta_buf {
						ms.removed_refs[ms.removed_len] = DeltaKeyRef{
							key: group_key
						}
						ms.removed_len++
					}
					lr_remove_entry(mut ms.buf, idx)
				} else {
					if r.has_delta_buf && !lr_siblings_equal(ms.buf[idx].mv.siblings, kept) {
						dropped := lr_siblings_dropped(ms.buf[idx].mv.siblings, kept)
						ms.buf[idx].mut_seq = next_delta_seq
						if dropped {
							ms.buf[idx].reduction_seq = next_delta_seq
						}
						ms.changed_refs[ms.changed_len] = DeltaKeyRef{
							key:        group_key
							is_reduced: dropped
						}
						ms.changed_len++
					}
					for s_idx in 0 .. ms.buf[idx].mv.siblings.len {
						if ms.buf[idx].mv.siblings[s_idx].value.cap > 0 {
							unsafe { ms.buf[idx].mv.siblings[s_idx].value.free() }
						}
					}
					if ms.buf[idx].mv.siblings.cap > 0 {
						unsafe { ms.buf[idx].mv.siblings.free() }
					}
					ms.buf[idx].mv.siblings = kept
				}
			}
		}
		pos = end
	}

	lr_sync_vv_entries(mut ms.tmp_vv, &ms.tmp_dvv, ms.buf)!
	if r.has_delta_buf {
		r.delta_buf.can_accept_batch(ms.changed_refs, ms.changed_len, ms.removed_refs,
			ms.removed_len)!
		mut vv_snap := clock.VectorClock{}
		mut has_snap := false
		if ms.changed_len > 0 || ms.removed_len > 0 {
			vv_snap = ms.tmp_vv.clone() or { return map_clock_err(err) }
			has_snap = true
		}
		r.delta_buf.commit_batch(ms.changed_refs, ms.changed_len, ms.removed_refs, ms.removed_len,
			false, ms.removed_len > 0, has_snap, vv_snap)
	}
	lr_free_entries(mut r.entries)
	r.entries = ms.buf
	r.dvv.destroy()
	r.dvv = ms.tmp_dvv
	r.vv.destroy()
	r.vv = ms.tmp_vv
	r.generation_val++
	ms.ok = true
	return ApplyReport{
		entries_applied:  applied
		entries_ignored:  ignored
		conflicts_active: lr_count_conflicts(r.entries, r.conflict_mode_val)
	}
}

// gc_tombstones_for_epoch validates expected_epoch against r's current membership_epoch
// (invalidating stale stability horizons after membership changes with
// err_membership_epoch_mismatch) before running gc_tombstones.
pub fn (mut r LocalReplica) gc_tombstones_for_epoch(stable_horizon &clock.VectorClock, expected_epoch u64) !GcReport {
	if !r.initialized || !stable_horizon.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica or horizon')
	}
	if expected_epoch == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'expected membership epoch must be non-zero')
	}
	if expected_epoch != r.membership_epoch_val {
		return errors.new_literal(err_membership_epoch_mismatch, .conflict, 'tombstone gc horizon invalidated by membership epoch change')
	}
	return r.gc_tombstones(stable_horizon)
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
	dom := r.vv.dominates(stable_horizon) or { return map_clock_err(err) }
	if !dom || stable_horizon.len() < r.vv.len() {
		return errors.new_literal(err_unsafe_gc_horizon, .conflict, 'unsafe tombstone gc horizon')
	}

	mut reclaimed := 0
	mut retained := 0
	mut keep_mask := if r.entries.len > 0 {
		[]bool{len: r.entries.len, cap: r.entries.len, init: true}
	} else {
		[]bool{}
	}
	defer {
		if keep_mask.cap > 0 {
			unsafe { keep_mask.free() }
		}
	}
	for i in 0 .. r.entries.len {
		mv := &r.entries[i].mv
		if mv.siblings.len == 1 && mv.siblings[0].is_tombstone {
			d := mv.siblings[0].dot
			rep := d.replica_id()
			if d.counter() <= stable_horizon.get(rep) && d.counter() <= r.dvv.contiguous_counter(rep) {
				keep_mask[i] = false
				reclaimed++
			} else {
				retained++
			}
		}
	}
	if reclaimed > 0 {
		if r.generation_val == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'replica generation counter exhausted')
		}
		if r.has_delta_buf && r.delta_buf.head_seq_val == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'delta interval sequence counter exhausted')
		}
		r.gc_horizon_val.merge(stable_horizon) or { return map_clock_err(err) }
		r.has_gc = true
		rem := r.entries.len - reclaimed
		mut next := if rem > 0 {
			[]ReplicaEntry{len: rem, cap: rem}
		} else {
			[]ReplicaEntry{}
		}
		mut k := 0
		for i in 0 .. r.entries.len {
			if keep_mask[i] {
				next[k] = r.entries[i]
				k++
			} else {
				if r.has_delta_buf {
					r.delta_buf.remove_key_if_present(r.entries[i].key)
				}
				if r.entries[i].key.cap > 0 {
					unsafe { r.entries[i].key.free() }
				}
				r.entries[i].mv.destroy()
				r.entries[i].lww.destroy()
			}
		}
		if r.entries.cap > 0 {
			unsafe { r.entries.free() }
		}
		r.entries = next
		r.generation_val++
		if r.has_delta_buf {
			vv_snap := r.vv.clone() or { return map_clock_err(err) }
			r.delta_buf.head_seq_val++
			r.delta_buf.replace_head_vv(vv_snap)
			r.delta_buf.gc_barrier_val = r.delta_buf.head_seq_val
			r.delta_buf.removal_barrier_val = r.delta_buf.head_seq_val
		}
	}
	return GcReport{
		tombstones_reclaimed: reclaimed
		tombstones_retained:  retained
	}
}

fn encode_conflict_siblings_for_merkle(siblings []MvSibling) []u8 {
	mut total := 4
	for s in siblings {
		total += 49 + s.value.len
	}
	mut buf := []u8{len: total, cap: total}
	write_u32_le(mut buf, 0, u32(siblings.len))
	mut pos := 4
	for s in siblings {
		write_u64_le(mut buf, pos, s.origin.value())
		write_u64_le(mut buf, pos + 8, s.dot.replica_id().value())
		write_u64_le(mut buf, pos + 16, s.dot.counter())
		mut hlc_slice := unsafe { buf[pos + 24..pos + 44] }
		if _ := s.hlc.encode_into(mut hlc_slice) {
		} else {
			errors.destroy_error(err)
		}
		buf[pos + 44] = if s.is_tombstone { u8(1) } else { u8(0) }
		write_u32_le(mut buf, pos + 45, u32(s.value.len))
		for i in 0 .. s.value.len {
			buf[pos + 49 + i] = s.value[i]
		}
		pos += 49 + s.value.len
	}
	return buf
}

// build_merkle_tree projects r's canonical key-value state into a syncdata.merkle.MerkleTree
// under r's schema_version and domain_tag for O(k log N) anti-entropy snapshot diffing.
pub fn (r &LocalReplica) build_merkle_tree() !merkle.MerkleTree {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	sib_u64 := u64(r.max_siblings_val)
	val_prod := memory.checked_mul_u64(u64(r.max_value_bytes_val), sib_u64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'merkle max_value_bytes calculation overflow')
	}
	hdr_prod := memory.checked_mul_u64(u64(64), sib_u64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'merkle max_value_bytes calculation overflow')
	}
	sum1 := memory.checked_add_u64(val_prod, hdr_prod) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'merkle max_value_bytes calculation overflow')
	}
	total_val_b := memory.checked_add_u64(sum1, u64(16)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'merkle max_value_bytes calculation overflow')
	}
	if total_val_b > u64(max_i32) {
		return errors.new_literal(err_overflow, .invalid_input, 'merkle max_value_bytes exceeds i32')
	}
	max_val_b := int(total_val_b)
	mut tree := merkle.new_merkle_tree(merkle.MerkleTreeConfig{
		schema_version:  r.schema_val
		domain_tag:      r.domain_owned
		max_entries:     r.max_keys_val
		max_key_bytes:   r.max_key_bytes_val
		max_value_bytes: max_val_b
	})!
	mut ok := false
	defer {
		if !ok {
			tree.destroy()
		}
	}
	for i in 0 .. r.entries.len {
		e := &r.entries[i]
		if r.conflict_mode_val == .lww_hybrid_clock {
			if v := e.lww.value_view() {
				tree.put(e.key, v)!
			}
		} else {
			if e.mv.siblings.len == 1 {
				if !e.mv.siblings[0].is_tombstone {
					tree.put(e.key, e.mv.siblings[0].value)!
				}
			} else if e.mv.siblings.len > 1 {
				enc := encode_conflict_siblings_for_merkle(e.mv.siblings)
				tree.put(e.key, enc) or {
					unsafe { enc.free() }
					return err
				}
				unsafe { enc.free() }
			}
		}
	}
	ok = true
	return tree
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
	r.gc_horizon_val.destroy()
	if r.has_delta_buf {
		r.delta_buf.destroy()
	}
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
	inner := new_local_replica(id, cfg)!
	mut mtx := sync.new_mutex()
	st := &SharedReplicaState{
		mtx:   mtx
		inner: inner
	}
	return SharedReplica{
		initialized: true
		st:          st
	}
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

// generation returns sr's current monotonic mutation generation under lock.
pub fn (sr &SharedReplica) generation() u64 {
	if !sr.is_initialized() {
		return 0
	}
	sr.st.mtx.lock()
	g := sr.st.inner.generation()
	sr.st.mtx.unlock()
	return g
}

// membership_epoch returns sr's current membership epoch under lock.
pub fn (sr &SharedReplica) membership_epoch() u64 {
	if !sr.is_initialized() {
		return 0
	}
	sr.st.mtx.lock()
	ep := sr.st.inner.membership_epoch()
	sr.st.mtx.unlock()
	return ep
}

// advance_membership_epoch advances sr's membership epoch atomically under lock.
pub fn (mut sr SharedReplica) advance_membership_epoch(epoch u64) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.advance_membership_epoch(epoch)
}

// has_gc_horizon reports under lock whether sr has recorded a GC stability horizon.
pub fn (sr &SharedReplica) has_gc_horizon() bool {
	if !sr.is_initialized() {
		return false
	}
	sr.st.mtx.lock()
	res := sr.st.inner.has_gc_horizon()
	sr.st.mtx.unlock()
	return res
}

// gc_horizon_clone returns an owned clone of sr's recorded tombstone GC horizon under lock.
pub fn (sr &SharedReplica) gc_horizon_clone() !clock.VectorClock {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.gc_horizon().clone()
}

// gc_tombstones_for_epoch runs epoch-checked tombstone GC atomically under lock.
pub fn (mut sr SharedReplica) gc_tombstones_for_epoch(stable_horizon &clock.VectorClock, expected_epoch u64) !GcReport {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.gc_tombstones_for_epoch(stable_horizon, expected_epoch)
}

// snapshot_decode_limits returns SnapshotDecodeLimits matching sr's configured ceilings under lock.
pub fn (sr &SharedReplica) snapshot_decode_limits(max_page_bytes int) !SnapshotDecodeLimits {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.snapshot_decode_limits(max_page_bytes)
}

// pin_snapshot captures an immutable owned PinnedSnapshot under lock so subsequent
// paginated export proceeds without holding sr's mutex.
pub fn (sr &SharedReplica) pin_snapshot() !PinnedSnapshot {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.pin_snapshot()
}

// merge_staged_snapshot commits a complete staged remote snapshot atomically under lock
// after verifying expected_local_generation.
pub fn (mut sr SharedReplica) merge_staged_snapshot(staging &SnapshotStaging, expected_local_generation u64) !MergeReport {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.merge_staged_snapshot(staging, expected_local_generation)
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
