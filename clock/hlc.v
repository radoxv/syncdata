// Thread-safe Kulkarni Hybrid Logical Clock (HLC) with explicit physical_ns inputs,
// SkewPolicy bounds, logical overflow protection, and canonical 20-byte encoding.
module clock

import base.errors
import codec
import memory
import sync

// hybrid_timestamp_bytes is the exact canonical binary length of HybridTimestamp.
pub const hybrid_timestamp_bytes = 20

// SkewPolicy governs how HybridClock enforces max_skew_ns against physical_ns inputs
// using overflow-free ordered subtraction (never computing physical_ns + max_skew_ns):
// - strict_reject: rejects remote future skew (remote.phys > local_phys && remote.phys - local_phys > max_skew_ns)
//   AND local clock drift (l_next > local_phys && l_next - local_phys > max_skew_ns).
// - reject_remote_only: rejects remote future skew > max_skew_ns, while tolerating local
//   wall-clock backward jumps by holding l_next until physical time catches up (bounded by max_logical).
// Zero value .unset fails closed with err_invalid_config.
pub enum SkewPolicy {
	unset
	strict_reject
	reject_remote_only
}

// HybridTimestamp is a value-type HLC reading ordered totally by
// (physical_ns, logical, replica_id). Zero value fails closed.
pub struct HybridTimestamp {
	phys_ns     u64
	log_c       u32
	replica     u64
	initialized bool
}

// new_hybrid_timestamp constructs a validated HybridTimestamp for replica.
pub fn new_hybrid_timestamp(physical_ns u64, logical u32, replica ReplicaId) !HybridTimestamp {
	if !replica.is_valid() {
		return errors.new_literal(err_invalid_replica_id, .invalid_input, 'invalid replica id in hybrid timestamp')
	}
	return HybridTimestamp{
		phys_ns:     physical_ns
		log_c:       logical
		replica:     replica.val
		initialized: true
	}
}

// physical_ns returns the HLC physical component in nanoseconds.
pub fn (t HybridTimestamp) physical_ns() u64 {
	return t.phys_ns
}

// logical returns the HLC logical counter component.
pub fn (t HybridTimestamp) logical() u32 {
	return t.log_c
}

// replica_id returns the originating ReplicaId used for deterministic tie-breaking.
pub fn (t HybridTimestamp) replica_id() ReplicaId {
	return ReplicaId{
		val: t.replica
	}
}

// is_valid reports whether t holds an initialized HybridTimestamp.
pub fn (t HybridTimestamp) is_valid() bool {
	return t.initialized && t.replica != 0
}

// equal reports exact equality of two valid HybridTimestamps.
pub fn (t HybridTimestamp) equal(other HybridTimestamp) bool {
	return t.is_valid() && other.is_valid() && t.phys_ns == other.phys_ns && t.log_c == other.log_c
		&& t.replica == other.replica
}

// compare totally orders two valid HybridTimestamps by (physical_ns, logical, replica_id).
pub fn (t HybridTimestamp) compare(other HybridTimestamp) !int {
	if !t.is_valid() || !other.is_valid() {
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'uninitialized hybrid timestamp')
	}
	if t.phys_ns < other.phys_ns {
		return -1
	}
	if t.phys_ns > other.phys_ns {
		return 1
	}
	if t.log_c < other.log_c {
		return -1
	}
	if t.log_c > other.log_c {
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

// encode_into serializes t into dst as 20 canonical little-endian bytes.
// Leaves dst untouched on error.
pub fn (t HybridTimestamp) encode_into(mut dst []u8) !int {
	if !t.is_valid() {
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'uninitialized hybrid timestamp')
	}
	if dst.len < hybrid_timestamp_bytes {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for hybrid timestamp')
	}
	mut w := codec.new_writer_into(mut dst, .little, clock_codec_limits(hybrid_timestamp_bytes, 4))!
	w.write_u64_le(t.phys_ns)!
	w.write_u32_le(t.log_c)!
	w.write_u64_le(t.replica)!
	return w.written_len()
}

// decode_hybrid_timestamp validates and decodes a canonical 20-byte HybridTimestamp.
pub fn decode_hybrid_timestamp(raw []u8) !HybridTimestamp {
	if raw.len != hybrid_timestamp_bytes {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid hybrid timestamp byte length')
	}
	mut r := codec.new_reader(raw, .little, clock_codec_limits(hybrid_timestamp_bytes, 4)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid hybrid timestamp encoding')
	}
	phys_ns := read_u64_le_corrupt(mut r)!
	log_c := read_u32_le_corrupt(mut r)!
	replica := read_u64_le_corrupt(mut r)!
	if replica == 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'zero replica id in hybrid timestamp')
	}
	return HybridTimestamp{
		phys_ns:     phys_ns
		log_c:       log_c
		replica:     replica
		initialized: true
	}
}

// physical_ns_from_unix converts a non-negative Unix (unix_sec, nsec) pair into
// nanoseconds with checked overflow arithmetic. Rejects negative unix_sec or nsec outside 0..999_999_999.
pub fn physical_ns_from_unix(unix_sec i64, nsec int) !u64 {
	if unix_sec < 0 || nsec < 0 || nsec > 999_999_999 {
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'invalid unix timestamp components')
	}
	sec_ns := memory.checked_mul_u64(u64(unix_sec), 1_000_000_000) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'unix seconds overflow u64 nanoseconds')
	}
	total := memory.checked_add_u64(sec_ns, u64(nsec)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_overflow, .invalid_input, 'unix timestamp overflow u64 nanoseconds')
	}
	return total
}

// HybridClockConfig configures replica identity, skew ceiling, logical ceiling, and SkewPolicy.
pub struct HybridClockConfig {
pub:
	replica_id  ReplicaId
	max_skew_ns u64
	max_logical u32
	skew_policy SkewPolicy
}

// validate verifies valid replica_id, positive max_skew_ns and max_logical, and non-unset skew_policy.
pub fn (c HybridClockConfig) validate() ! {
	if !c.replica_id.is_valid() {
		return errors.new_literal(err_invalid_replica_id, .invalid_input, 'invalid replica id in hybrid clock config')
	}
	if c.max_skew_ns == 0 || c.max_logical == 0 || c.skew_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid hybrid clock config')
	}
}

@[heap]
struct HybridClockState {
mut:
	mtx   &sync.Mutex = unsafe { nil }
	cfg   HybridClockConfig
	l_ns  u64
	log_c u32
}

// HybridClock is a thread-safe Kulkarni Hybrid Logical Clock storing its mutex and
// state in a heap-pinned record. Single lifecycle owner (never copy a live handle);
// join concurrent callers before calling destroy() idempotently under -gc none.
pub struct HybridClock {
	initialized bool
mut:
	st &HybridClockState = unsafe { nil }
}

// new_hybrid_clock constructs a validated HybridClock initialized at initial_physical_ns.
pub fn new_hybrid_clock(cfg HybridClockConfig, initial_physical_ns u64) !HybridClock {
	cfg.validate()!
	mtx := sync.new_mutex()
	st := &HybridClockState{
		mtx:   mtx
		cfg:   cfg
		l_ns:  initial_physical_ns
		log_c: 0
	}
	return HybridClock{
		initialized: true
		st:          st
	}
}

// is_initialized reports whether c was constructed validly and not destroyed.
pub fn (c &HybridClock) is_initialized() bool {
	return c.initialized && c.st != unsafe { nil } && c.st.mtx != unsafe { nil }
}

// replica_id returns the configured ReplicaId of c.
pub fn (c &HybridClock) replica_id() ReplicaId {
	if !c.is_initialized() {
		return ReplicaId{}
	}
	return c.st.cfg.replica_id
}

// last returns the most recent HybridTimestamp produced by c (zero/invalid if uninitialized).
pub fn (c &HybridClock) last() HybridTimestamp {
	if !c.is_initialized() {
		return HybridTimestamp{}
	}
	c.st.mtx.lock()
	out := HybridTimestamp{
		phys_ns:     c.st.l_ns
		log_c:       c.st.log_c
		replica:     c.st.cfg.replica_id.val
		initialized: true
	}
	c.st.mtx.unlock()
	return out
}

// tick produces a strictly greater local HybridTimestamp given current physical_ns.
// Thread-safe and error-atomic on skew or logical overflow (checked before increment).
pub fn (mut c HybridClock) tick(physical_ns u64) !HybridTimestamp {
	if !c.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized hybrid clock')
	}
	c.st.mtx.lock()
	defer {
		c.st.mtx.unlock()
	}
	l_prev := c.st.l_ns
	log_prev := c.st.log_c
	mut l_next := l_prev
	mut log_next := u32(0)
	if physical_ns > l_prev {
		l_next = physical_ns
		log_next = 0
	} else {
		if c.st.cfg.skew_policy == .strict_reject {
			if l_prev > physical_ns && l_prev - physical_ns > c.st.cfg.max_skew_ns {
				return errors.new_literal(err_clock_skew_exceeded, .conflict, 'local physical clock drifted behind HLC beyond max_skew_ns')
			}
		}
		if log_prev >= c.st.cfg.max_logical {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'HLC logical counter reached max_logical')
		}
		l_next = l_prev
		log_next = log_prev + 1
	}
	c.st.l_ns = l_next
	c.st.log_c = log_next
	return HybridTimestamp{
		phys_ns:     l_next
		log_c:       log_next
		replica:     c.st.cfg.replica_id.val
		initialized: true
	}
}

// receive merges remote into c given current physical_ns, producing a timestamp strictly
// greater than both previous local state and remote.
// Rejects remote future skew > max_skew_ns with err_clock_skew_exceeded and logical
// overflow with err_limit_exceeded without mutating c.
pub fn (mut c HybridClock) receive(remote HybridTimestamp, physical_ns u64) !HybridTimestamp {
	if !c.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized hybrid clock')
	}
	if !remote.is_valid() {
		return errors.new_literal(err_invalid_timestamp, .invalid_input, 'invalid remote hybrid timestamp')
	}
	c.st.mtx.lock()
	defer {
		c.st.mtx.unlock()
	}
	if remote.phys_ns > physical_ns && remote.phys_ns - physical_ns > c.st.cfg.max_skew_ns {
		return errors.new_literal(err_clock_skew_exceeded, .conflict, 'remote HLC physical time exceeds max_skew_ns')
	}
	l_prev := c.st.l_ns
	log_prev := c.st.log_c
	mut l_next := l_prev
	if remote.phys_ns > l_next {
		l_next = remote.phys_ns
	}
	if physical_ns > l_next {
		l_next = physical_ns
	}
	if c.st.cfg.skew_policy == .strict_reject {
		if l_next > physical_ns && l_next - physical_ns > c.st.cfg.max_skew_ns {
			return errors.new_literal(err_clock_skew_exceeded, .conflict, 'HLC physical time exceeds max_skew_ns')
		}
	}
	mut log_next := u32(0)
	if l_next == l_prev && l_next == remote.phys_ns {
		max_l := if log_prev > remote.log_c { log_prev } else { remote.log_c }
		if max_l >= c.st.cfg.max_logical {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'HLC logical counter reached max_logical')
		}
		log_next = max_l + 1
	} else if l_next == l_prev {
		if log_prev >= c.st.cfg.max_logical {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'HLC logical counter reached max_logical')
		}
		log_next = log_prev + 1
	} else if l_next == remote.phys_ns {
		if remote.log_c >= c.st.cfg.max_logical {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'HLC logical counter reached max_logical')
		}
		log_next = remote.log_c + 1
	} else {
		log_next = 0
	}
	c.st.l_ns = l_next
	c.st.log_c = log_next
	return HybridTimestamp{
		phys_ns:     l_next
		log_c:       log_next
		replica:     c.st.cfg.replica_id.val
		initialized: true
	}
}

// destroy releases c's mutex and heap-pinned state idempotently under -gc none.
pub fn (mut c HybridClock) destroy() {
	if !c.initialized || c.st == unsafe { nil } {
		c = HybridClock{}
		return
	}
	if c.st.mtx != unsafe { nil } {
		c.st.mtx.destroy()
		unsafe { free(c.st.mtx) }
		c.st.mtx = unsafe { nil }
	}
	unsafe {
		free(c.st)
	}
	c = HybridClock{}
}
