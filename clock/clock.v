// Module clock provides pure logical and hybrid causal clocks for explicit
// partial ordering, concurrency detection, and bounded dotted version vectors.
// Layer 0: zero internal syncdata imports and zero hidden OS wall-clock reads.
module clock

import base.errors
import codec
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
	return LamportClock{
		cfg:         cfg
		initialized: true
		cnt:         0
	}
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
	if c.cnt >= c.cfg.max_counter {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'lamport clock max_counter reached')
	}
	if c.cnt == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'lamport clock counter overflow')
	}
	c.cnt += 1
	return LamportTimestamp{
		cnt:     c.cnt
		replica: c.cfg.replica_id.val
	}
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
	m := if c.cnt > remote.cnt { c.cnt } else { remote.cnt }
	if m >= c.cfg.max_counter {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'lamport clock max_counter reached')
	}
	if m == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'lamport clock counter overflow')
	}
	c.cnt = m + 1
	return LamportTimestamp{
		cnt:     c.cnt
		replica: c.cfg.replica_id.val
	}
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

fn clock_codec_limits(max_bytes u64, max_elems int) codec.Limits {
	return codec.Limits{
		max_frame_bytes:   if max_bytes > 0 { max_bytes } else { 1 }
		max_nesting_depth: 1
		max_elements:      if max_elems > 0 { max_elems } else { 1 }
		max_string_bytes:  1
	}
}

fn read_u8_corrupt(mut r codec.Reader) !u8 {
	return r.read_u8() or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'unexpected EOF reading byte')
	}
}

fn read_u32_le_corrupt(mut r codec.Reader) !u32 {
	return r.read_u32_le() or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'unexpected EOF reading u32')
	}
}

fn read_u64_le_corrupt(mut r codec.Reader) !u64 {
	return r.read_u64_le() or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'unexpected EOF reading u64')
	}
}

fn vc_find_idx(entries []VectorClockEntry, replica_val u64) (int, bool) {
	mut lo := 0
	mut hi := entries.len
	for lo < hi {
		mid := lo + (hi - lo) / 2
		v := entries[mid].replica_id.val
		if v == replica_val {
			return mid, true
		}
		if v < replica_val {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, false
}

// new_vector_clock constructs an empty bounded VectorClock.
pub fn new_vector_clock(cfg VectorClockConfig) !VectorClock {
	cfg.validate()!
	return VectorClock{
		cfg:         cfg
		initialized: true
		entries:     []VectorClockEntry{}
	}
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
	idx, found := vc_find_idx(vc.entries, replica.val)
	if found {
		return vc.entries[idx].counter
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
	idx, found := vc_find_idx(vc.entries, replica.val)
	if found {
		cur := vc.entries[idx].counter
		if cur >= vc.cfg.max_counter {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'vector clock max_counter reached')
		}
		if cur == max_u64 {
			return errors.new_literal(err_overflow, .invalid_input, 'vector clock counter overflow')
		}
		next_cnt := cur + 1
		vc.entries[idx] = VectorClockEntry{
			replica_id: replica
			counter:    next_cnt
		}
		return Dot{
			replica: replica.val
			cnt:     next_cnt
		}
	}
	if vc.entries.len >= vc.cfg.max_replicas {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'vector clock max_replicas reached')
	}
	mut next := []VectorClockEntry{len: vc.entries.len + 1}
	for i in 0 .. idx {
		next[i] = vc.entries[i]
	}
	next[idx] = VectorClockEntry{
		replica_id: replica
		counter:    1
	}
	for i in idx .. vc.entries.len {
		next[i + 1] = vc.entries[i]
	}
	if vc.entries.cap > 0 {
		unsafe { vc.entries.free() }
	}
	vc.entries = next
	return Dot{
		replica: replica.val
		cnt:     1
	}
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
	if dot.cnt > vc.cfg.max_counter {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dot counter exceeds max_counter')
	}
	idx, found := vc_find_idx(vc.entries, dot.replica)
	if found {
		if dot.cnt > vc.entries[idx].counter {
			vc.entries[idx] = VectorClockEntry{
				replica_id: ReplicaId{
					val: dot.replica
				}
				counter:    dot.cnt
			}
		}
		return
	}
	if vc.entries.len >= vc.cfg.max_replicas {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'vector clock max_replicas reached')
	}
	mut next := []VectorClockEntry{len: vc.entries.len + 1}
	for i in 0 .. idx {
		next[i] = vc.entries[i]
	}
	next[idx] = VectorClockEntry{
		replica_id: ReplicaId{
			val: dot.replica
		}
		counter:    dot.cnt
	}
	for i in idx .. vc.entries.len {
		next[i + 1] = vc.entries[i]
	}
	if vc.entries.cap > 0 {
		unsafe { vc.entries.free() }
	}
	vc.entries = next
}

// merge computes the pointwise maximum of vc and other in place (associative,
// commutative, idempotent). Validates merged replica count and counter bounds
// before mutating vc.
pub fn (mut vc VectorClock) merge(other &VectorClock) ! {
	if !vc.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized vector clock')
	}
	mut i := 0
	mut j := 0
	mut total := 0
	for i < vc.entries.len && j < other.entries.len {
		a := vc.entries[i]
		b := other.entries[j]
		if a.replica_id.val < b.replica_id.val {
			if a.counter > vc.cfg.max_counter {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged counter exceeds max_counter')
			}
			i++
		} else if b.replica_id.val < a.replica_id.val {
			if b.counter > vc.cfg.max_counter {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged counter exceeds max_counter')
			}
			j++
		} else {
			m := if a.counter > b.counter { a.counter } else { b.counter }
			if m > vc.cfg.max_counter {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged counter exceeds max_counter')
			}
			i++
			j++
		}
		total++
	}
	for i < vc.entries.len {
		if vc.entries[i].counter > vc.cfg.max_counter {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged counter exceeds max_counter')
		}
		i++
		total++
	}
	for j < other.entries.len {
		if other.entries[j].counter > vc.cfg.max_counter {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged counter exceeds max_counter')
		}
		j++
		total++
	}
	if total > vc.cfg.max_replicas {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged vector clock exceeds max_replicas')
	}
	if total == 0 {
		return
	}
	mut merged := []VectorClockEntry{len: total}
	i = 0
	j = 0
	mut k := 0
	for i < vc.entries.len && j < other.entries.len {
		a := vc.entries[i]
		b := other.entries[j]
		if a.replica_id.val < b.replica_id.val {
			merged[k] = a
			i++
		} else if b.replica_id.val < a.replica_id.val {
			merged[k] = b
			j++
		} else {
			merged[k] = VectorClockEntry{
				replica_id: a.replica_id
				counter:    if a.counter > b.counter { a.counter } else { b.counter }
			}
			i++
			j++
		}
		k++
	}
	for i < vc.entries.len {
		merged[k] = vc.entries[i]
		i++
		k++
	}
	for j < other.entries.len {
		merged[k] = other.entries[j]
		j++
		k++
	}
	if vc.entries.cap > 0 {
		unsafe { vc.entries.free() }
	}
	vc.entries = merged
}

// compare returns the exact CausalOrder partial relation between vc and other.
pub fn (vc &VectorClock) compare(other &VectorClock) !CausalOrder {
	if !vc.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized vector clock')
	}
	mut lt := false
	mut gt := false
	mut i := 0
	mut j := 0
	for i < vc.entries.len && j < other.entries.len {
		a := vc.entries[i]
		b := other.entries[j]
		if a.replica_id.val < b.replica_id.val {
			gt = true
			i++
		} else if b.replica_id.val < a.replica_id.val {
			lt = true
			j++
		} else {
			if a.counter < b.counter {
				lt = true
			} else if a.counter > b.counter {
				gt = true
			}
			i++
			j++
		}
		if lt && gt {
			return .concurrent
		}
	}
	if i < vc.entries.len {
		gt = true
	}
	if j < other.entries.len {
		lt = true
	}
	if lt && gt {
		return .concurrent
	}
	if lt {
		return .happens_before
	}
	if gt {
		return .happens_after
	}
	return .equal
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
	if vc.entries.len == 0 {
		return VectorClock{
			cfg:         vc.cfg
			initialized: true
			entries:     []VectorClockEntry{}
		}
	}
	mut cloned := []VectorClockEntry{len: vc.entries.len}
	for i in 0 .. vc.entries.len {
		cloned[i] = vc.entries[i]
	}
	return VectorClock{
		cfg:         vc.cfg
		initialized: true
		entries:     cloned
	}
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
	for i in 0 .. vc.entries.len {
		dst[i] = vc.entries[i]
	}
	return vc.entries.len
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
	sz := vc.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for vector clock')
	}
	mut w := codec.new_writer_into(mut dst, .little, clock_codec_limits(u64(sz), vc.entries.len + 4))!
	w.write_u8(u8(`S`))!
	w.write_u8(u8(`V`))!
	w.write_u8(u8(`C`))!
	w.write_u8(u8(`1`))!
	w.write_u32_le(u32(vc.entries.len))!
	w.write_u32_le(0)!
	for e in vc.entries {
		w.write_u64_le(e.replica_id.val)!
		w.write_u64_le(e.counter)!
	}
	return w.written_len()
}

// decode_vector_clock decodes and validates a canonical binary VectorClock under cfg.
pub fn decode_vector_clock(raw []u8, cfg VectorClockConfig) !VectorClock {
	cfg.validate()!
	if raw.len < 12 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated vector clock encoding')
	}
	mut r := codec.new_reader(raw, .little, clock_codec_limits(u64(raw.len), raw.len / 16 + 4)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid vector clock encoding')
	}
	m0 := read_u8_corrupt(mut r)!
	m1 := read_u8_corrupt(mut r)!
	m2 := read_u8_corrupt(mut r)!
	m3 := read_u8_corrupt(mut r)!
	if m0 != u8(`S`) || m1 != u8(`V`) || m2 != u8(`C`) || m3 != u8(`1`) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid vector clock magic')
	}
	count := read_u32_le_corrupt(mut r)!
	flags := read_u32_le_corrupt(mut r)!
	if flags != 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-zero vector clock flags')
	}
	if u64(count) > u64(cfg.max_replicas) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded vector clock exceeds max_replicas')
	}
	entry_bytes := memory.checked_mul_u64(u64(count), 16) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'vector clock size overflow')
	}
	expected_bytes := memory.checked_add_u64(12, entry_bytes) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'vector clock size overflow')
	}
	if u64(raw.len) != expected_bytes {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'vector clock byte length mismatch')
	}
	if count == 0 {
		return VectorClock{
			cfg:         cfg
			initialized: true
			entries:     []VectorClockEntry{}
		}
	}
	mut entries := []VectorClockEntry{len: int(count)}
	mut ok := false
	defer {
		if !ok && entries.cap > 0 {
			unsafe { entries.free() }
		}
	}
	mut prev_rep := u64(0)
	for i in 0 .. int(count) {
		rep_id := read_u64_le_corrupt(mut r)!
		cnt := read_u64_le_corrupt(mut r)!
		if rep_id == 0 || cnt == 0 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'zero replica or counter in vector clock')
		}
		if i > 0 && rep_id <= prev_rep {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-canonical replica order in vector clock')
		}
		if cnt > cfg.max_counter {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded counter exceeds max_counter')
		}
		prev_rep = rep_id
		entries[i] = VectorClockEntry{
			replica_id: ReplicaId{
				val: rep_id
			}
			counter:    cnt
		}
	}
	ok = true
	return VectorClock{
		cfg:         cfg
		initialized: true
		entries:     entries
	}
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
