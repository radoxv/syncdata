// Module clock provides pure logical and hybrid causal clocks for explicit
// partial ordering, concurrency detection, and bounded dotted version vectors.
// Layer 0: zero internal syncdata imports and zero hidden OS wall-clock reads.
module clock

import base.errors
import memory

// Local stable error codes for module syncdata.clock (250000..250999).
pub const err_invalid_config = 250001
pub const err_uninitialized = 250002
pub const err_invalid_replica_id = 250003
pub const err_invalid_dot = 250004
pub const err_overflow = 250005
pub const err_limit_exceeded = 250006
pub const err_clock_skew_exceeded = 250007
pub const err_invalid_timestamp = 250008
pub const err_corrupt_encoding = 250009
pub const err_buffer_too_small = 250010
pub const err_replica_mismatch = 250011

// CausalOrder classifies the partial-order relation between two causal clocks.
// Zero value .unset fails closed.
pub enum CausalOrder {
	unset
	equal
	happens_before
	happens_after
	concurrent
}

// ReplicaId is a stable, opaque, non-zero u64 replica identifier.
// Zero value ReplicaId{} fails closed (is_valid() == false).
pub struct ReplicaId {
	val u64
}

// new_replica_id constructs a validated ReplicaId, rejecting id == 0.
pub fn new_replica_id(id u64) !ReplicaId {
	if id == 0 {
		return errors.new_literal(err_invalid_replica_id, .invalid_input, 'replica id must be non-zero')
	}
	return ReplicaId{
		val: id
	}
}

// value returns the numeric replica identifier (0 when uninitialized).
pub fn (r ReplicaId) value() u64 {
	return r.val
}

// is_valid reports whether r holds a non-zero replica identifier.
pub fn (r ReplicaId) is_valid() bool {
	return r.val != 0
}

// equal reports whether r and other represent the same valid ReplicaId.
pub fn (r ReplicaId) equal(other ReplicaId) bool {
	return r.val != 0 && r.val == other.val
}

// compare orders two ReplicaIds numerically (-1, 0, 1).
pub fn (r ReplicaId) compare(other ReplicaId) int {
	if r.val < other.val {
		return -1
	}
	if r.val > other.val {
		return 1
	}
	return 0
}

// Dot uniquely identifies a single causal event as (replica_id, counter) with counter > 0.
// Zero value Dot{} fails closed (is_valid() == false).
pub struct Dot {
	replica u64
	cnt     u64
}

// new_dot constructs a validated Dot, rejecting invalid replica or counter == 0.
pub fn new_dot(replica ReplicaId, counter u64) !Dot {
	if !replica.is_valid() || counter == 0 {
		return errors.new_literal(err_invalid_dot, .invalid_input, 'invalid dot replica or zero counter')
	}
	return Dot{
		replica: replica.val
		cnt:     counter
	}
}

// replica_id returns the originating ReplicaId of d.
pub fn (d Dot) replica_id() ReplicaId {
	return ReplicaId{
		val: d.replica
	}
}

// counter returns the 1-based monotonic counter of d.
pub fn (d Dot) counter() u64 {
	return d.cnt
}

// is_valid reports whether d has a valid replica and non-zero counter.
pub fn (d Dot) is_valid() bool {
	return d.replica != 0 && d.cnt != 0
}

// equal reports exact equality of two valid Dots.
pub fn (d Dot) equal(other Dot) bool {
	return d.is_valid() && other.is_valid() && d.replica == other.replica && d.cnt == other.cnt
}

// compare canonically orders two Dots by (replica_id, counter).
pub fn (d Dot) compare(other Dot) int {
	if d.replica < other.replica {
		return -1
	}
	if d.replica > other.replica {
		return 1
	}
	if d.cnt < other.cnt {
		return -1
	}
	if d.cnt > other.cnt {
		return 1
	}
	return 0
}

// LamportTimestamp pairs a Lamport logical counter with the originating ReplicaId
// for deterministic total tie-breaking. Zero value fails closed.
pub struct LamportTimestamp {
	cnt     u64
	replica u64
}

// new_lamport_timestamp constructs a validated LamportTimestamp (counter > 0, valid replica).
pub fn new_lamport_timestamp(counter u64, replica ReplicaId) !LamportTimestamp {
	if counter == 0 || !replica.is_valid() {
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'invalid lamport timestamp')
	}
	return LamportTimestamp{
		cnt:     counter
		replica: replica.val
	}
}

// counter returns the logical Lamport counter value.
pub fn (t LamportTimestamp) counter() u64 {
	return t.cnt
}

// replica_id returns the originating ReplicaId.
pub fn (t LamportTimestamp) replica_id() ReplicaId {
	return ReplicaId{
		val: t.replica
	}
}

// is_valid reports whether t holds a valid Lamport timestamp.
pub fn (t LamportTimestamp) is_valid() bool {
	return t.cnt != 0 && t.replica != 0
}

// compare_total totally orders two valid LamportTimestamps by (counter, replica_id).
// Note: total tie-break order does not imply causality for concurrent events.
pub fn (t LamportTimestamp) compare_total(other LamportTimestamp) !int {
	if !t.is_valid() || !other.is_valid() {
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'uninitialized lamport timestamp')
	}
	if t.cnt < other.cnt {
		return -1
	}
	if t.cnt > other.cnt {
		return 1
	}
	if t.replica < other.replica {
		return -1
	}
	if t.replica > other.replica {
		return 1
	}
	return 0
}

// LamportClockConfig configures replica identity and counter ceiling for LamportClock.
pub struct LamportClockConfig {
pub:
	replica_id  ReplicaId
	max_counter u64
}

// validate verifies non-zero replica_id and positive max_counter.
pub fn (c LamportClockConfig) validate() ! {
	if !c.replica_id.is_valid() {
		return errors.new_literal(err_invalid_replica_id, .invalid_input, 'invalid replica id in lamport clock config')
	}
	if c.max_counter == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'lamport max_counter must be positive')
	}
}

// LamportClock is a bounded monotonic Lamport logical clock enforcing causal implication
// (a -> b => L(a) < L(b)). Single owner; value type with idempotent destroy().
pub struct LamportClock {
	cfg         LamportClockConfig
	initialized bool
mut:
	cnt u64
}

// new_lamport_clock constructs a validated LamportClock starting at counter 0.
pub fn new_lamport_clock(cfg LamportClockConfig) !LamportClock {
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether c was constructed by new_lamport_clock and not destroyed.
pub fn (c &LamportClock) is_initialized() bool {
	return c.initialized
}

// replica_id returns the configured ReplicaId of c.
pub fn (c &LamportClock) replica_id() ReplicaId {
	return c.cfg.replica_id
}

// value returns the current Lamport counter value (0 if uninitialized or untouched).
pub fn (c &LamportClock) value() u64 {
	return c.cnt
}

// tick advances c by 1 and returns the new LamportTimestamp.
// Fails atomically with err_limit_exceeded or err_overflow without mutating c.
pub fn (mut c LamportClock) tick() !LamportTimestamp {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lamport clock')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// receive merges remote into c as max(local, remote.counter) + 1 and returns the new timestamp.
// Fails atomically on invalid remote, limit exceeded, or overflow without mutating c.
pub fn (mut c LamportClock) receive(remote LamportTimestamp) !LamportTimestamp {
	if !c.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lamport clock')
	}
	if !remote.is_valid() {
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'invalid remote lamport timestamp')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy resets c idempotently.
pub fn (mut c LamportClock) destroy() {
	c = LamportClock{}
}

// VectorClockEntry represents a single (replica_id, counter) entry in a VectorClock.
pub struct VectorClockEntry {
pub:
	replica_id ReplicaId
	counter    u64
}

// VectorClockConfig configures replica and counter ceilings for VectorClock.
pub struct VectorClockConfig {
pub:
	max_replicas int
	max_counter  u64
}

// validate verifies strictly positive max_replicas and max_counter.
pub fn (c VectorClockConfig) validate() ! {
	if c.max_replicas <= 0 || c.max_counter == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid vector clock config')
	}
}

// VectorClock tracks per-replica monotonic counters in canonical sorted order for
// exact causal partial-order comparison and semilattice merge.
// Single owner; call destroy() idempotently under -gc none.
pub struct VectorClock {
	cfg         VectorClockConfig
	initialized bool
mut:
	entries []VectorClockEntry
}

// new_vector_clock constructs an empty bounded VectorClock.
pub fn new_vector_clock(cfg VectorClockConfig) !VectorClock {
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether vc was constructed validly and not destroyed.
pub fn (vc &VectorClock) is_initialized() bool {
	return vc.initialized
}

// len returns the number of replicas with non-zero counters in vc.
pub fn (vc &VectorClock) len() int {
	return vc.entries.len
}

// max_replicas returns the configured replica capacity of vc.
pub fn (vc &VectorClock) max_replicas() int {
	return vc.cfg.max_replicas
}

// get returns the counter recorded for replica (0 if absent or uninitialized).
pub fn (vc &VectorClock) get(replica ReplicaId) u64 {
	if !vc.initialized || !replica.is_valid() {
		return 0
	}
	for e in vc.entries {
		if e.replica_id.val == replica.val {
			return e.counter
		}
	}
	return 0
}

// increment increments replica's counter by 1 and returns the resulting Dot.
// Fails atomically on invalid replica, max_replicas cap, max_counter cap, or overflow.
pub fn (mut vc VectorClock) increment(replica ReplicaId) !Dot {
	if !vc.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized vector clock')
	}
	if !replica.is_valid() {
		return errors.new_literal(err_invalid_replica_id, .invalid_input, 'invalid replica id')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// observe advances vc[dot.replica] to max(vc[dot.replica], dot.counter).
// Fails atomically on invalid dot, max_replicas cap, or counter > max_counter.
pub fn (mut vc VectorClock) observe(dot Dot) ! {
	if !vc.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized vector clock')
	}
	if !dot.is_valid() {
		return errors.new_literal(err_invalid_dot, .invalid_input, 'invalid dot')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// merge computes the pointwise maximum of vc and other in place (associative,
// commutative, idempotent). Validates merged replica count and counter bounds
// before mutating vc.
pub fn (mut vc VectorClock) merge(other &VectorClock) ! {
	if !vc.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized vector clock')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// compare returns the exact CausalOrder partial relation between vc and other.
pub fn (vc &VectorClock) compare(other &VectorClock) !CausalOrder {
	if !vc.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized vector clock')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// dominates reports whether vc >= other pointwise (.equal or .happens_after).
pub fn (vc &VectorClock) dominates(other &VectorClock) !bool {
	ord := vc.compare(other)!
	return ord == .equal || ord == .happens_after
}

// clone returns an independent owned copy of vc.
pub fn (vc &VectorClock) clone() !VectorClock {
	if !vc.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized vector clock')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// entries_copy_into copies vc's sorted entries into dst and returns the count written.
// Fails atomically with err_buffer_too_small if dst.len < vc.len().
pub fn (vc &VectorClock) entries_copy_into(mut dst []VectorClockEntry) !int {
	if !vc.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized vector clock')
	}
	if dst.len < vc.entries.len {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for vector clock entries')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// encoded_size returns the exact canonical binary size of vc in bytes (0 if uninitialized).
pub fn (vc &VectorClock) encoded_size() int {
	if !vc.initialized {
		return 0
	}
	bytes := memory.checked_mul_u64(u64(vc.entries.len), 16) or {
		errors.destroy_error(err)
		return 0
	}
	total := memory.checked_add_u64(12, bytes) or {
		errors.destroy_error(err)
		return 0
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes vc into dst in canonical sorted little-endian binary format.
// Leaves dst untouched on error.
pub fn (vc &VectorClock) encode_into(mut dst []u8) !int {
	if !vc.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized vector clock')
	}
	if dst.len < vc.encoded_size() {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for vector clock')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_vector_clock decodes and validates a canonical binary VectorClock under cfg.
pub fn decode_vector_clock(raw []u8, cfg VectorClockConfig) !VectorClock {
	cfg.validate()!
	if raw.len < 12 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated vector clock encoding')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy releases vc's backing array idempotently under -gc none.
pub fn (mut vc VectorClock) destroy() {
	if !vc.initialized {
		return
	}
	if vc.entries.cap > 0 {
		unsafe { vc.entries.free() }
	}
	vc = VectorClock{}
}
