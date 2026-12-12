// Concrete bounded state-based CRDTs with proven associative, commutative,
// idempotent (ACI) semilattice joins: GCounter, PNCounter, LwwRegister, OrSet,
// and conflict-preserving MvRegister.
module syncdata

import base.errors
import memory
import syncdata.clock

// CounterConfig configures replica count and per-replica ceilings for GCounter and PNCounter.
// Enforces max_replicas * max_per_replica <= max_u64 so GCounter.value() cannot overflow.
pub struct CounterConfig {
pub:
	max_replicas    int
	max_per_replica u64
}

// validate verifies strictly positive max_replicas, max_per_replica, and overflow-free product.
pub fn (c CounterConfig) validate() ! {
	if c.max_replicas <= 0 || c.max_per_replica == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid counter config')
	}
	_ = memory.checked_mul_u64(u64(c.max_replicas), c.max_per_replica) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'counter max_replicas * max_per_replica overflows u64')
	}
}

struct CounterSlot {
	replica_id clock.ReplicaId
	count      u64
}

// GCounter is a bounded grow-only state-based CRDT counter.
// Single owner; call destroy() idempotently under -gc none.
pub struct GCounter {
	local_id    clock.ReplicaId
	cfg         CounterConfig
	initialized bool
mut:
	slots []CounterSlot
}

// new_gcounter constructs a validated GCounter owned by local_id.
pub fn new_gcounter(local_id clock.ReplicaId, cfg CounterConfig) !GCounter {
	if !local_id.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid replica id')
	}
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether g was constructed validly and not destroyed.
pub fn (g &GCounter) is_initialized() bool {
	return g.initialized
}

// replica_id returns the local ReplicaId owning g.
pub fn (g &GCounter) replica_id() clock.ReplicaId {
	return g.local_id
}

// increment adds delta to the local replica's slot, failing atomically on overflow or limit.
pub fn (mut g GCounter) increment(delta u64) ! {
	if !g.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized gcounter')
	}
	if delta == 0 {
		return
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// value returns the sum across all replica slots (0 if uninitialized).
pub fn (g &GCounter) value() u64 {
	if !g.initialized {
		return 0
	}
	mut sum := u64(0)
	for s in g.slots {
		sum += s.count
	}
	return sum
}

// merge computes the pointwise max join of g and other atomically (ACI semilattice).
pub fn (mut g GCounter) merge(other &GCounter) ! {
	if !g.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized gcounter')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// clone returns an independent owned copy of g.
pub fn (g &GCounter) clone() !GCounter {
	if !g.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized gcounter')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// encoded_size returns the canonical binary byte length of g (0 if uninitialized).
pub fn (g &GCounter) encoded_size() int {
	if !g.initialized {
		return 0
	}
	return 20 + g.slots.len * 16
}

// encode_into serializes g into dst without mutating dst on error.
pub fn (g &GCounter) encode_into(mut dst []u8) !int {
	if !g.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized gcounter')
	}
	if dst.len < g.encoded_size() {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for gcounter')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_gcounter decodes and validates a canonical binary GCounter.
pub fn decode_gcounter(raw []u8, cfg CounterConfig) !GCounter {
	cfg.validate()!
	if raw.len < 20 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated gcounter encoding')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy releases g's backing slice idempotently under -gc none.
pub fn (mut g GCounter) destroy() {
	if !g.initialized {
		return
	}
	if g.slots.cap > 0 {
		unsafe { g.slots.free() }
	}
	g = GCounter{}
}

// PNCounter is a bounded increment/decrement CRDT counter backed by positive and negative GCounters.
// Single owner; call destroy() idempotently under -gc none.
pub struct PNCounter {
	initialized bool
mut:
	pos GCounter
	neg GCounter
}

// new_pncounter constructs a validated PNCounter owned by local_id.
pub fn new_pncounter(local_id clock.ReplicaId, cfg CounterConfig) !PNCounter {
	if !local_id.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid replica id')
	}
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether p was constructed validly and not destroyed.
pub fn (p &PNCounter) is_initialized() bool {
	return p.initialized
}

// increment adds delta to p's positive counter atomically.
pub fn (mut p PNCounter) increment(delta u64) ! {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pncounter')
	}
	return p.pos.increment(delta)
}

// decrement adds delta to p's negative counter atomically.
pub fn (mut p PNCounter) decrement(delta u64) ! {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pncounter')
	}
	return p.neg.increment(delta)
}

// value returns pos - neg as checked i64, failing with err_overflow if outside i64 range.
pub fn (p &PNCounter) value() !i64 {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pncounter')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// merge joins both positive and negative components atomically (ACI semilattice).
pub fn (mut p PNCounter) merge(other &PNCounter) ! {
	if !p.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pncounter')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// clone returns an independent owned copy of p.
pub fn (p &PNCounter) clone() !PNCounter {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pncounter')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// encoded_size returns the canonical binary byte length of p (0 if uninitialized).
pub fn (p &PNCounter) encoded_size() int {
	if !p.initialized {
		return 0
	}
	pos_sz := p.pos.encoded_size()
	neg_sz := p.neg.encoded_size()
	if pos_sz <= 0 || neg_sz <= 0 {
		return 0
	}
	total := memory.checked_add_u64(12, u64(pos_sz) + u64(neg_sz)) or {
		errors.destroy_error(err)
		return 0
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes p into dst in canonical binary format without mutating dst on error.
pub fn (p &PNCounter) encode_into(mut dst []u8) !int {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pncounter')
	}
	sz := p.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for pncounter')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_pncounter validates and decodes a canonical binary PNCounter under cfg.
pub fn decode_pncounter(raw []u8, cfg CounterConfig) !PNCounter {
	cfg.validate()!
	if raw.len < 52 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated pncounter encoding')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy releases both internal GCounters idempotently under -gc none.
pub fn (mut p PNCounter) destroy() {
	if !p.initialized {
		return
	}
	p.pos.destroy()
	p.neg.destroy()
	p = PNCounter{}
}

// LwwRegisterConfig configures payload ceiling for LwwRegister.
pub struct LwwRegisterConfig {
pub:
	max_value_bytes int
}

// validate verifies strictly positive max_value_bytes.
pub fn (c LwwRegisterConfig) validate() ! {
	if c.max_value_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'lww max_value_bytes must be positive')
	}
}

// LwwRegister is a Last-Writer-Wins CRDT register ordered totally by
// (HybridTimestamp, tombstone > live, unsigned lexicographical payload bytes)
// so set, delete, and merge form a strict ACI semilattice even on identical timestamps.
// Single owner; call destroy() idempotently under -gc none.
pub struct LwwRegister {
	cfg         LwwRegisterConfig
	initialized bool
mut:
	has_entry bool
	tombstone bool
	ts        clock.HybridTimestamp
	val       []u8
}

// new_lww_register constructs an empty bounded LwwRegister.
pub fn new_lww_register(cfg LwwRegisterConfig) !LwwRegister {
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether r was constructed validly and not destroyed.
pub fn (r &LwwRegister) is_initialized() bool {
	return r.initialized
}

// is_tombstone reports whether r's winning state is an explicit deletion tombstone.
pub fn (r &LwwRegister) is_tombstone() bool {
	return r.initialized && r.has_entry && r.tombstone
}

// timestamp returns the winning HybridTimestamp (zero/invalid when empty or uninitialized).
pub fn (r &LwwRegister) timestamp() clock.HybridTimestamp {
	return r.ts
}

// value_view returns a borrowed read-only view of the live value, or none when empty or tombstoned.
pub fn (r &LwwRegister) value_view() ?[]u8 {
	if !r.initialized || !r.has_entry || r.tombstone {
		return none
	}
	return r.val
}

// set applies (value, ts) if it wins the total LWW order, returning true if applied or false if dominated.
pub fn (mut r LwwRegister) set(value []u8, ts clock.HybridTimestamp) !bool {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lww register')
	}
	if !ts.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid hybrid timestamp')
	}
	if value.len > r.cfg.max_value_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'lww value exceeds max_value_bytes')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// delete records an explicit tombstone at ts if it wins the total LWW order, returning true if applied.
pub fn (mut r LwwRegister) delete(ts clock.HybridTimestamp) !bool {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lww register')
	}
	if !ts.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid hybrid timestamp')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// merge keeps the higher entry under the total order (timestamp, tombstone > live, payload bytes).
pub fn (mut r LwwRegister) merge(other &LwwRegister) ! {
	if !r.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lww register')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// clone returns an independent owned copy of r.
pub fn (r &LwwRegister) clone() !LwwRegister {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lww register')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// encoded_size returns the canonical binary byte length of r (0 if uninitialized).
pub fn (r &LwwRegister) encoded_size() int {
	if !r.initialized {
		return 0
	}
	if !r.has_entry {
		return 8
	}
	return 32 + r.val.len
}

// encode_into serializes r into dst in canonical binary format without mutating dst on error.
pub fn (r &LwwRegister) encode_into(mut dst []u8) !int {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lww register')
	}
	if dst.len < r.encoded_size() {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for lww register')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_lww_register validates and decodes a canonical binary LwwRegister under cfg.
pub fn decode_lww_register(raw []u8, cfg LwwRegisterConfig) !LwwRegister {
	cfg.validate()!
	if raw.len < 8 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated lww register encoding')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy frees r's owned value slice idempotently under -gc none.
pub fn (mut r LwwRegister) destroy() {
	if !r.initialized {
		return
	}
	if r.val.cap > 0 {
		unsafe { r.val.free() }
	}
	r = LwwRegister{}
}

// OrSetConfig configures distinct-element, concurrent-tag, replica, and byte ceilings for OrSet.
pub struct OrSetConfig {
pub:
	max_elements      int
	max_tags          int
	max_element_bytes int
	max_replicas      int
	max_pending_dots  int
	max_counter       u64
}

// validate verifies all OrSetConfig ceilings are strictly positive and max_tags >= max_elements.
pub fn (c OrSetConfig) validate() ! {
	if c.max_elements <= 0 || c.max_tags < c.max_elements || c.max_element_bytes <= 0
		|| c.max_replicas <= 0 || c.max_pending_dots <= 0 || c.max_counter == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid orset config')
	}
}

struct OrSetTag {
mut:
	elem []u8
	dot  clock.Dot
}

// OrSet is an Observed-Remove (Add-Wins) CRDT set backed by a compact DottedVersionVector.
// Single owner; call destroy() idempotently under -gc none.
pub struct OrSet {
	local_id    clock.ReplicaId
	cfg         OrSetConfig
	initialized bool
mut:
	ctx  clock.DottedVersionVector
	tags []OrSetTag
}

// new_orset constructs an empty bounded OrSet owned by local_id.
pub fn new_orset(local_id clock.ReplicaId, cfg OrSetConfig) !OrSet {
	if !local_id.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid replica id')
	}
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether s was constructed validly and not destroyed.
pub fn (s &OrSet) is_initialized() bool {
	return s.initialized
}

// add inserts elem tagged with a fresh local Dot (concurrent add wins over remove).
pub fn (mut s OrSet) add(elem []u8) !clock.Dot {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	if elem.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'orset element must be non-empty')
	}
	if elem.len > s.cfg.max_element_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'orset element exceeds max_element_bytes')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// remove removes all currently observed dots for elem, returning true if elem was present.
pub fn (mut s OrSet) remove(elem []u8) !bool {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	if elem.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'orset element must be non-empty')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// contains reports whether elem has at least one live dot in s.
pub fn (s &OrSet) contains(elem []u8) bool {
	if !s.initialized || elem.len == 0 {
		return false
	}
	return false
}

// len returns the count of distinct live elements in s.
pub fn (s &OrSet) len() int {
	if !s.initialized {
		return 0
	}
	return 0
}

// element_at returns a borrowed view of the i-th distinct live element in canonical byte order.
pub fn (s &OrSet) element_at(i int) ![]u8 {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	if i < 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'orset element index out of bounds')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// merge computes the exact causal add-wins join of s and other (ACI semilattice).
pub fn (mut s OrSet) merge(other &OrSet) ! {
	if !s.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// clone returns an independent owned copy of s.
pub fn (s &OrSet) clone() !OrSet {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// encoded_size returns the canonical binary byte length of s (0 if uninitialized).
pub fn (s &OrSet) encoded_size() int {
	if !s.initialized {
		return 0
	}
	mut total := u64(24) + u64(s.ctx.encoded_size())
	for t in s.tags {
		total = memory.checked_add_u64(total, u64(20) + u64(t.elem.len)) or {
			errors.destroy_error(err)
			return 0
		}
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes s into dst in canonical binary format without mutating dst on error.
pub fn (s &OrSet) encode_into(mut dst []u8) !int {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	sz := s.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for orset')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_orset validates and decodes a canonical binary OrSet under cfg.
pub fn decode_orset(raw []u8, cfg OrSetConfig) !OrSet {
	cfg.validate()!
	if raw.len < 24 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated orset encoding')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy frees s's causal context and owned tag buffers idempotently under -gc none.
pub fn (mut s OrSet) destroy() {
	if !s.initialized {
		return
	}
	for i in 0 .. s.tags.len {
		if s.tags[i].elem.cap > 0 {
			unsafe { s.tags[i].elem.free() }
		}
	}
	if s.tags.cap > 0 {
		unsafe { s.tags.free() }
	}
	s.ctx.destroy()
	s = OrSet{}
}

// MvRegisterConfig configures sibling, value-byte, and causal-context ceilings for MvRegister.
pub struct MvRegisterConfig {
pub:
	max_siblings     int
	max_value_bytes  int
	max_replicas     int
	max_pending_dots int
	max_counter      u64
}

// validate verifies all MvRegisterConfig limits are strictly positive.
pub fn (c MvRegisterConfig) validate() ! {
	if c.max_siblings <= 0 || c.max_value_bytes <= 0 || c.max_replicas <= 0
		|| c.max_pending_dots <= 0 || c.max_counter == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid mvregister config')
	}
}

// SiblingView is a zero-allocation borrowed view of one concurrent version in MvRegister.
pub struct SiblingView {
pub:
	origin       clock.ReplicaId
	dot          clock.Dot
	hlc          clock.HybridTimestamp
	is_tombstone bool
	value        []u8
}

struct MvSibling {
mut:
	origin       clock.ReplicaId
	dot          clock.Dot
	hlc          clock.HybridTimestamp
	is_tombstone bool
	value        []u8
}

// MvRegister is a Multi-Value CRDT register preserving all causally concurrent sibling
// versions in canonical Dot order so applications can resolve conflicts explicitly.
// Single owner; call destroy() idempotently under -gc none.
pub struct MvRegister {
	cfg         MvRegisterConfig
	initialized bool
mut:
	ctx      clock.DottedVersionVector
	siblings []MvSibling
}

// new_mv_register constructs an empty bounded MvRegister.
pub fn new_mv_register(cfg MvRegisterConfig) !MvRegister {
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether m was constructed validly and not destroyed.
pub fn (m &MvRegister) is_initialized() bool {
	return m.initialized
}

// sibling_count returns the number of concurrent sibling versions currently held in m.
pub fn (m &MvRegister) sibling_count() int {
	return m.siblings.len
}

// has_conflict reports whether m currently contains 2 or more concurrent sibling versions.
pub fn (m &MvRegister) has_conflict() bool {
	return m.initialized && m.siblings.len > 1
}

// sibling_at returns a borrowed SiblingView for the i-th canonically ordered sibling.
pub fn (m &MvRegister) sibling_at(i int) !SiblingView {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mvregister')
	}
	if i < 0 || i >= m.siblings.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'sibling index out of bounds')
	}
	s := &m.siblings[i]
	return SiblingView{
		origin:       s.origin
		dot:          s.dot
		hlc:          s.hlc
		is_tombstone: s.is_tombstone
		value:        s.value
	}
}

// set writes (value, ts) on behalf of origin, superseding all currently observed siblings.
pub fn (mut m MvRegister) set(origin clock.ReplicaId, value []u8, ts clock.HybridTimestamp) !clock.Dot {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mvregister')
	}
	if !origin.is_valid() || !ts.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid origin or timestamp')
	}
	if value.len > m.cfg.max_value_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'mvregister value exceeds max_value_bytes')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// delete writes an explicit tombstone at ts on behalf of origin, superseding observed siblings.
pub fn (mut m MvRegister) delete(origin clock.ReplicaId, ts clock.HybridTimestamp) !clock.Dot {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mvregister')
	}
	if !origin.is_valid() || !ts.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid origin or timestamp')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// merge computes the exact causal sibling join of m and other (ACI semilattice).
pub fn (mut m MvRegister) merge(other &MvRegister) ! {
	if !m.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mvregister')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// clone returns an independent owned copy of m.
pub fn (m &MvRegister) clone() !MvRegister {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mvregister')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// encoded_size returns the canonical binary byte length of m (0 if uninitialized).
pub fn (m &MvRegister) encoded_size() int {
	if !m.initialized {
		return 0
	}
	mut total := u64(16) + u64(m.ctx.encoded_size())
	for s in m.siblings {
		total = memory.checked_add_u64(total, u64(49) + u64(s.value.len)) or {
			errors.destroy_error(err)
			return 0
		}
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes m into dst in canonical binary format without mutating dst on error.
pub fn (m &MvRegister) encode_into(mut dst []u8) !int {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mvregister')
	}
	sz := m.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for mvregister')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_mv_register validates and decodes a canonical binary MvRegister under cfg.
pub fn decode_mv_register(raw []u8, cfg MvRegisterConfig) !MvRegister {
	cfg.validate()!
	if raw.len < 16 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated mvregister encoding')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy frees m's causal context and sibling value buffers idempotently under -gc none.
pub fn (mut m MvRegister) destroy() {
	if !m.initialized {
		return
	}
	for i in 0 .. m.siblings.len {
		if m.siblings[i].value.cap > 0 {
			unsafe { m.siblings[i].value.free() }
		}
	}
	if m.siblings.cap > 0 {
		unsafe { m.siblings.free() }
	}
	m.ctx.destroy()
	m = MvRegister{}
}
