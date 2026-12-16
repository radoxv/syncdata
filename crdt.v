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

fn clone_bytes(src []u8) []u8 {
	if src.len == 0 {
		return []u8{}
	}
	mut out := []u8{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		out[i] = src[i]
	}
	return out
}

fn clone_string(s string) string {
	if s == '' {
		return ''
	}
	mut buf := []u8{len: s.len, cap: s.len}
	for i in 0 .. s.len {
		buf[i] = s[i]
	}
	res := buf.bytestr()
	unsafe { buf.free() }
	return res
}

fn bytes_equal(a []u8, b []u8) bool {
	if a.len != b.len {
		return false
	}
	for i in 0 .. a.len {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

fn cmp_bytes(a []u8, b []u8) int {
	n := if a.len < b.len { a.len } else { b.len }
	for i in 0 .. n {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	if a.len < b.len {
		return -1
	}
	if a.len > b.len {
		return 1
	}
	return 0
}

fn write_u32_le(mut dst []u8, off int, v u32) {
	dst[off] = u8(v & u32(0xff))
	dst[off + 1] = u8((v >> 8) & u32(0xff))
	dst[off + 2] = u8((v >> 16) & u32(0xff))
	dst[off + 3] = u8((v >> 24) & u32(0xff))
}

fn write_u64_le(mut dst []u8, off int, v u64) {
	for i in 0 .. 8 {
		dst[off + i] = u8((v >> u64(i * 8)) & u64(0xff))
	}
}

fn read_u32_le(src []u8, off int) u32 {
	return u32(src[off]) | (u32(src[off + 1]) << 8) | (u32(src[off + 2]) << 16) | (u32(src[off + 3]) << 24)
}

fn read_u64_le(src []u8, off int) u64 {
	mut v := u64(0)
	for i in 0 .. 8 {
		v |= u64(src[off + i]) << u64(i * 8)
	}
	return v
}

fn map_clock_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	return match code {
		clock.err_invalid_config {
			errors.new_literal(err_invalid_config, .invalid_input, 'invalid clock config')
		}
		clock.err_uninitialized {
			errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized clock')
		}
		clock.err_overflow {
			errors.new_literal(err_overflow, .invalid_input, 'clock counter overflow')
		}
		clock.err_limit_exceeded {
			errors.new_literal(err_limit_exceeded, .limit_exceeded, 'clock limit exceeded')
		}
		clock.err_corrupt_encoding {
			errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt clock encoding')
		}
		clock.err_buffer_too_small {
			errors.new_literal(err_buffer_too_small, .invalid_input, 'clock buffer too small')
		}
		else {
			errors.new_literal(err_invalid_input, .invalid_input, 'invalid clock input')
		}
	}
}

fn gc_find_slot(slots []CounterSlot, replica_val u64) (int, bool) {
	mut lo := 0
	mut hi := slots.len
	for lo < hi {
		mid := lo + (hi - lo) / 2
		v := slots[mid].replica_id.value()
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
	return GCounter{
		local_id:    local_id
		cfg:         cfg
		initialized: true
		slots:       []CounterSlot{}
	}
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
	idx, found := gc_find_slot(g.slots, g.local_id.value())
	if found {
		cur := g.slots[idx].count
		next_val := memory.checked_add_u64(cur, delta) or {
			errors.destroy_error(err)
			return errors.new_literal(err_overflow, .invalid_input, 'gcounter increment overflows u64')
		}
		if next_val > g.cfg.max_per_replica {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gcounter max_per_replica exceeded')
		}
		g.slots[idx] = CounterSlot{
			replica_id: g.local_id
			count:      next_val
		}
		return
	}
	if delta > g.cfg.max_per_replica {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gcounter max_per_replica exceeded')
	}
	if g.slots.len >= g.cfg.max_replicas {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gcounter max_replicas exceeded')
	}
	mut next := []CounterSlot{len: g.slots.len + 1, cap: g.slots.len + 1}
	for i in 0 .. idx {
		next[i] = g.slots[i]
	}
	next[idx] = CounterSlot{
		replica_id: g.local_id
		count:      delta
	}
	for i in idx .. g.slots.len {
		next[i + 1] = g.slots[i]
	}
	if g.slots.cap > 0 {
		unsafe { g.slots.free() }
	}
	g.slots = next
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
	mut i := 0
	mut j := 0
	mut total := 0
	for i < g.slots.len && j < other.slots.len {
		a := g.slots[i]
		b := other.slots[j]
		if a.replica_id.value() < b.replica_id.value() {
			if a.count > g.cfg.max_per_replica {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gcounter max_per_replica exceeded')
			}
			i++
		} else if b.replica_id.value() < a.replica_id.value() {
			if b.count > g.cfg.max_per_replica {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gcounter max_per_replica exceeded')
			}
			j++
		} else {
			m := if a.count > b.count { a.count } else { b.count }
			if m > g.cfg.max_per_replica {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gcounter max_per_replica exceeded')
			}
			i++
			j++
		}
		total++
	}
	for i < g.slots.len {
		if g.slots[i].count > g.cfg.max_per_replica {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gcounter max_per_replica exceeded')
		}
		i++
		total++
	}
	for j < other.slots.len {
		if other.slots[j].count > g.cfg.max_per_replica {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gcounter max_per_replica exceeded')
		}
		j++
		total++
	}
	if total > g.cfg.max_replicas {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'gcounter max_replicas exceeded')
	}
	if total == 0 {
		return
	}
	mut merged := []CounterSlot{len: total, cap: total}
	i = 0
	j = 0
	mut k := 0
	for i < g.slots.len && j < other.slots.len {
		a := g.slots[i]
		b := other.slots[j]
		if a.replica_id.value() < b.replica_id.value() {
			merged[k] = a
			i++
		} else if b.replica_id.value() < a.replica_id.value() {
			merged[k] = b
			j++
		} else {
			merged[k] = CounterSlot{
				replica_id: a.replica_id
				count:      if a.count > b.count { a.count } else { b.count }
			}
			i++
			j++
		}
		k++
	}
	for i < g.slots.len {
		merged[k] = g.slots[i]
		i++
		k++
	}
	for j < other.slots.len {
		merged[k] = other.slots[j]
		j++
		k++
	}
	if g.slots.cap > 0 {
		unsafe { g.slots.free() }
	}
	g.slots = merged
}

// clone returns an independent owned copy of g.
pub fn (g &GCounter) clone() !GCounter {
	if !g.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized gcounter')
	}
	mut cloned := if g.slots.len > 0 {
		[]CounterSlot{len: g.slots.len, cap: g.slots.len}
	} else {
		[]CounterSlot{}
	}
	for i in 0 .. g.slots.len {
		cloned[i] = g.slots[i]
	}
	return GCounter{
		local_id:    g.local_id
		cfg:         g.cfg
		initialized: true
		slots:       cloned
	}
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
	sz := g.encoded_size()
	if dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for gcounter')
	}
	dst[0] = u8(`S`)
	dst[1] = u8(`G`)
	dst[2] = u8(`C`)
	dst[3] = u8(`1`)
	write_u64_le(mut dst, 4, g.local_id.value())
	write_u32_le(mut dst, 12, u32(g.slots.len))
	write_u32_le(mut dst, 16, 0)
	mut pos := 20
	for s in g.slots {
		write_u64_le(mut dst, pos, s.replica_id.value())
		write_u64_le(mut dst, pos + 8, s.count)
		pos += 16
	}
	return sz
}

// decode_gcounter decodes and validates a canonical binary GCounter.
pub fn decode_gcounter(raw []u8, cfg CounterConfig) !GCounter {
	cfg.validate()!
	if raw.len < 20 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated gcounter encoding')
	}
	if raw[0] != u8(`S`) || raw[1] != u8(`G`) || raw[2] != u8(`C`) || raw[3] != u8(`1`) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid gcounter magic')
	}
	local_u64 := read_u64_le(raw, 4)
	local_id := clock.new_replica_id(local_u64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid replica id in gcounter')
	}
	cnt := read_u32_le(raw, 12)
	reserved := read_u32_le(raw, 16)
	if reserved != 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-zero reserved field in gcounter')
	}
	expected_len := u64(20) + u64(cnt) * u64(16)
	if expected_len != u64(raw.len) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'gcounter length mismatch')
	}
	if int(cnt) > cfg.max_replicas {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded gcounter exceeds max_replicas')
	}
	mut slots := if cnt > 0 { []CounterSlot{len: int(cnt), cap: int(cnt)} } else { []CounterSlot{} }
	mut ok := false
	defer {
		if !ok && slots.cap > 0 {
			unsafe { slots.free() }
		}
	}
	mut prev_rep := u64(0)
	mut pos := 20
	for i in 0 .. int(cnt) {
		rep_u64 := read_u64_le(raw, pos)
		val := read_u64_le(raw, pos + 8)
		pos += 16
		rep := clock.new_replica_id(rep_u64) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid slot replica id in gcounter')
		}
		if rep_u64 <= prev_rep {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'unsorted or duplicate replica slot in gcounter')
		}
		if val > cfg.max_per_replica {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded gcounter slot exceeds max_per_replica')
		}
		prev_rep = rep_u64
		slots[i] = CounterSlot{
			replica_id: rep
			count:      val
		}
	}
	ok = true
	return GCounter{
		local_id:    local_id
		cfg:         cfg
		initialized: true
		slots:       slots
	}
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
	mut pos := new_gcounter(local_id, cfg)!
	mut ok := false
	defer {
		if !ok {
			pos.destroy()
		}
	}
	neg := new_gcounter(local_id, cfg)!
	ok = true
	return PNCounter{
		initialized: true
		pos:         pos
		neg:         neg
	}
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
	pv := p.pos.value()
	nv := p.neg.value()
	if pv >= nv {
		diff := pv - nv
		if diff > u64(max_i64) {
			return errors.new_literal(err_overflow, .invalid_input, 'pncounter value overflows i64')
		}
		return i64(diff)
	}
	diff := nv - pv
	if diff == u64(max_i64) + 1 {
		return min_i64
	}
	if diff > u64(max_i64) {
		return errors.new_literal(err_overflow, .invalid_input, 'pncounter value underflows i64')
	}
	return -i64(diff)
}

// merge joins both positive and negative components atomically (ACI semilattice).
pub fn (mut p PNCounter) merge(other &PNCounter) ! {
	if !p.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pncounter')
	}
	mut tmp_pos := p.pos.clone()!
	mut ok := false
	defer {
		if !ok {
			tmp_pos.destroy()
		}
	}
	tmp_pos.merge(&other.pos)!
	p.neg.merge(&other.neg)!
	p.pos.destroy()
	p.pos = tmp_pos
	ok = true
}

// clone returns an independent owned copy of p.
pub fn (p &PNCounter) clone() !PNCounter {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pncounter')
	}
	mut pos_c := p.pos.clone()!
	mut ok := false
	defer {
		if !ok {
			pos_c.destroy()
		}
	}
	neg_c := p.neg.clone()!
	ok = true
	return PNCounter{
		initialized: true
		pos:         pos_c
		neg:         neg_c
	}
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
	pos_sz := p.pos.encoded_size()
	neg_sz := p.neg.encoded_size()
	dst[0] = u8(`S`)
	dst[1] = u8(`P`)
	dst[2] = u8(`N`)
	dst[3] = u8(`1`)
	write_u32_le(mut dst, 4, u32(pos_sz))
	write_u32_le(mut dst, 8, u32(neg_sz))
	mut pos_slice := unsafe { dst[12..12 + pos_sz] }
	_ = p.pos.encode_into(mut pos_slice)!
	mut neg_slice := unsafe { dst[12 + pos_sz..12 + pos_sz + neg_sz] }
	_ = p.neg.encode_into(mut neg_slice)!
	return sz
}

// decode_pncounter validates and decodes a canonical binary PNCounter under cfg.
pub fn decode_pncounter(raw []u8, cfg CounterConfig) !PNCounter {
	cfg.validate()!
	if raw.len < 52 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated pncounter encoding')
	}
	if raw[0] != u8(`S`) || raw[1] != u8(`P`) || raw[2] != u8(`N`) || raw[3] != u8(`1`) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid pncounter magic')
	}
	pos_sz := read_u32_le(raw, 4)
	neg_sz := read_u32_le(raw, 8)
	if pos_sz < 20 || neg_sz < 20 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid pncounter component size')
	}
	total := u64(12) + u64(pos_sz) + u64(neg_sz)
	if total != u64(raw.len) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'pncounter length mismatch')
	}
	mut pos := decode_gcounter(raw[12..12 + int(pos_sz)], cfg)!
	mut ok := false
	defer {
		if !ok {
			pos.destroy()
		}
	}
	mut neg := decode_gcounter(raw[12 + int(pos_sz)..], cfg)!
	if !pos.local_id.equal(neg.local_id) {
		neg.destroy()
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'mismatched local_id in pncounter')
	}
	ok = true
	return PNCounter{
		initialized: true
		pos:         pos
		neg:         neg
	}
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

fn lww_entry_wins(cand_tomb bool, cand_ts clock.HybridTimestamp, cand_val []u8, cur_has bool, cur_tomb bool, cur_ts clock.HybridTimestamp, cur_val []u8) !bool {
	if !cur_has {
		return true
	}
	cmp := cand_ts.compare(cur_ts) or { return map_clock_err(err) }
	if cmp > 0 {
		return true
	}
	if cmp < 0 {
		return false
	}
	if cand_tomb != cur_tomb {
		return cand_tomb
	}
	if cand_tomb {
		return false
	}
	return cmp_bytes(cand_val, cur_val) > 0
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
	return LwwRegister{
		cfg:         cfg
		initialized: true
		has_entry:   false
		tombstone:   false
		val:         []u8{}
	}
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
	if !lww_entry_wins(false, ts, value, r.has_entry, r.tombstone, r.ts, r.val)! {
		return false
	}
	cloned := clone_bytes(value)
	if r.val.cap > 0 {
		unsafe { r.val.free() }
	}
	r.has_entry = true
	r.tombstone = false
	r.ts = ts
	r.val = cloned
	return true
}

// delete records an explicit tombstone at ts if it wins the total LWW order, returning true if applied.
pub fn (mut r LwwRegister) delete(ts clock.HybridTimestamp) !bool {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lww register')
	}
	if !ts.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid hybrid timestamp')
	}
	if !lww_entry_wins(true, ts, []u8{}, r.has_entry, r.tombstone, r.ts, r.val)! {
		return false
	}
	if r.val.cap > 0 {
		unsafe { r.val.free() }
	}
	r.has_entry = true
	r.tombstone = true
	r.ts = ts
	r.val = []u8{}
	return true
}

// merge keeps the higher entry under the total order (timestamp, tombstone > live, payload bytes).
pub fn (mut r LwwRegister) merge(other &LwwRegister) ! {
	if !r.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lww register')
	}
	if !other.has_entry {
		return
	}
	if !other.tombstone && other.val.len > r.cfg.max_value_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'remote lww value exceeds max_value_bytes')
	}
	if !lww_entry_wins(other.tombstone, other.ts, other.val, r.has_entry, r.tombstone, r.ts, r.val)! {
		return
	}
	cloned := if other.tombstone { []u8{} } else { clone_bytes(other.val) }
	if r.val.cap > 0 {
		unsafe { r.val.free() }
	}
	r.has_entry = true
	r.tombstone = other.tombstone
	r.ts = other.ts
	r.val = cloned
}

// clone returns an independent owned copy of r.
pub fn (r &LwwRegister) clone() !LwwRegister {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized lww register')
	}
	cloned_val := if r.has_entry && !r.tombstone { clone_bytes(r.val) } else { []u8{} }
	return LwwRegister{
		cfg:         r.cfg
		initialized: true
		has_entry:   r.has_entry
		tombstone:   r.tombstone
		ts:          r.ts
		val:         cloned_val
	}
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
	sz := r.encoded_size()
	if dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for lww register')
	}
	dst[0] = u8(`S`)
	dst[1] = u8(`L`)
	dst[2] = u8(`W`)
	dst[3] = u8(`1`)
	dst[5] = 0
	dst[6] = 0
	dst[7] = 0
	if !r.has_entry {
		dst[4] = 0
		return 8
	}
	dst[4] = if r.tombstone { u8(2) } else { u8(1) }
	mut ts_slice := unsafe { dst[8..28] }
	_ = r.ts.encode_into(mut ts_slice) or { return map_clock_err(err) }
	write_u32_le(mut dst, 28, u32(r.val.len))
	for i in 0 .. r.val.len {
		dst[32 + i] = r.val[i]
	}
	return sz
}

// decode_lww_register validates and decodes a canonical binary LwwRegister under cfg.
pub fn decode_lww_register(raw []u8, cfg LwwRegisterConfig) !LwwRegister {
	cfg.validate()!
	if raw.len < 8 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated lww register encoding')
	}
	if raw[0] != u8(`S`) || raw[1] != u8(`L`) || raw[2] != u8(`W`) || raw[3] != u8(`1`) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid lww register magic')
	}
	if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-zero reserved bytes in lww register')
	}
	flags := raw[4]
	if flags == 0 {
		if raw.len != 8 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'trailing bytes in empty lww register')
		}
		return LwwRegister{
			cfg:         cfg
			initialized: true
			has_entry:   false
			tombstone:   false
			val:         []u8{}
		}
	}
	if flags != 1 && flags != 2 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid lww register flags')
	}
	if raw.len < 32 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated lww register entry')
	}
	ts := clock.decode_hybrid_timestamp(raw[8..28]) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt timestamp in lww register')
	}
	vlen := read_u32_le(raw, 28)
	is_tomb := flags == 2
	if is_tomb && vlen != 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-empty value on lww tombstone')
	}
	if u64(32) + u64(vlen) != u64(raw.len) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'lww register payload length mismatch')
	}
	if int(vlen) > cfg.max_value_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded lww value exceeds max_value_bytes')
	}
	val := if is_tomb { []u8{} } else { clone_bytes(raw[32..]) }
	return LwwRegister{
		cfg:         cfg
		initialized: true
		has_entry:   true
		tombstone:   is_tomb
		ts:          ts
		val:         val
	}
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

fn cmp_orset_tag(a &OrSetTag, b &OrSetTag) int {
	c := cmp_bytes(a.elem, b.elem)
	if c != 0 {
		return c
	}
	return a.dot.compare(b.dot)
}

fn orset_find_tag(tags []OrSetTag, elem []u8, dot clock.Dot) (int, bool) {
	mut lo := 0
	mut hi := tags.len
	for lo < hi {
		mid := lo + (hi - lo) / 2
		mut c := cmp_bytes(tags[mid].elem, elem)
		if c == 0 {
			c = tags[mid].dot.compare(dot)
		}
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

fn orset_has_elem(tags []OrSetTag, elem []u8) bool {
	mut lo := 0
	mut hi := tags.len
	for lo < hi {
		mid := lo + (hi - lo) / 2
		c := cmp_bytes(tags[mid].elem, elem)
		if c == 0 {
			return true
		}
		if c < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return false
}

fn orset_distinct_count(tags []OrSetTag) int {
	mut count := 0
	mut i := 0
	for i < tags.len {
		count++
		mut j := i + 1
		for j < tags.len && bytes_equal(tags[i].elem, tags[j].elem) {
			j++
		}
		i = j
	}
	return count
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
	ctx := clock.new_dotted_version_vector(clock.DotContextConfig{
		max_replicas:     cfg.max_replicas
		max_pending_dots: cfg.max_pending_dots
		max_counter:      cfg.max_counter
	}) or { return map_clock_err(err) }
	return OrSet{
		local_id:    local_id
		cfg:         cfg
		initialized: true
		ctx:         ctx
		tags:        []OrSetTag{}
	}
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
	if s.tags.len >= s.cfg.max_tags {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'orset max_tags exceeded')
	}
	if !orset_has_elem(s.tags, elem) && orset_distinct_count(s.tags) >= s.cfg.max_elements {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'orset max_elements exceeded')
	}
	dot := s.ctx.next_dot(s.local_id) or { return map_clock_err(err) }
	idx, _ := orset_find_tag(s.tags, elem, dot)
	mut next := []OrSetTag{len: s.tags.len + 1, cap: s.tags.len + 1}
	for i in 0 .. idx {
		next[i] = s.tags[i]
	}
	next[idx] = OrSetTag{
		elem: clone_bytes(elem)
		dot:  dot
	}
	for i in idx .. s.tags.len {
		next[i + 1] = s.tags[i]
	}
	if s.tags.cap > 0 {
		unsafe { s.tags.free() }
	}
	s.tags = next
	return dot
}

// remove removes all currently observed dots for elem, returning true if elem was present.
pub fn (mut s OrSet) remove(elem []u8) !bool {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	if elem.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'orset element must be non-empty')
	}
	mut match_cnt := 0
	for t in s.tags {
		if bytes_equal(t.elem, elem) {
			match_cnt++
		}
	}
	if match_cnt == 0 {
		return false
	}
	rem := s.tags.len - match_cnt
	mut next := if rem > 0 { []OrSetTag{len: rem, cap: rem} } else { []OrSetTag{} }
	mut k := 0
	for i in 0 .. s.tags.len {
		if bytes_equal(s.tags[i].elem, elem) {
			if s.tags[i].elem.cap > 0 {
				unsafe { s.tags[i].elem.free() }
			}
		} else {
			next[k] = s.tags[i]
			k++
		}
	}
	if s.tags.cap > 0 {
		unsafe { s.tags.free() }
	}
	s.tags = next
	return true
}

// contains reports whether elem has at least one live dot in s.
pub fn (s &OrSet) contains(elem []u8) bool {
	if !s.initialized || elem.len == 0 {
		return false
	}
	return orset_has_elem(s.tags, elem)
}

// len returns the count of distinct live elements in s.
pub fn (s &OrSet) len() int {
	if !s.initialized {
		return 0
	}
	return orset_distinct_count(s.tags)
}

// element_at returns a borrowed view of the i-th distinct live element in canonical byte order.
pub fn (s &OrSet) element_at(i int) ![]u8 {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	if i < 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'orset element index out of bounds')
	}
	mut cur := 0
	mut pos := 0
	for pos < s.tags.len {
		if cur == i {
			return s.tags[pos].elem
		}
		cur++
		mut next_pos := pos + 1
		for next_pos < s.tags.len && bytes_equal(s.tags[pos].elem, s.tags[next_pos].elem) {
			next_pos++
		}
		pos = next_pos
	}
	return errors.new_literal(err_invalid_input, .invalid_input, 'orset element index out of bounds')
}

// merge computes the exact causal add-wins join of s and other (ACI semilattice).
pub fn (mut s OrSet) merge(other &OrSet) ! {
	if !s.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	mut tmp_ctx := s.ctx.clone() or { return map_clock_err(err) }
	mut ok := false
	defer {
		if !ok {
			tmp_ctx.destroy()
		}
	}
	tmp_ctx.merge(&other.ctx) or { return map_clock_err(err) }

	mut i := 0
	mut j := 0
	mut kept_cnt := 0
	mut distinct_cnt := 0
	mut has_prev_elem := false
	mut prev_elem := []u8{}
	for i < s.tags.len || j < other.tags.len {
		mut picked := OrSetTag{}
		if i < s.tags.len && j < other.tags.len {
			c := cmp_orset_tag(&s.tags[i], &other.tags[j])
			if c == 0 {
				picked = s.tags[i]
				i++
				j++
			} else if c < 0 {
				t := s.tags[i]
				i++
				if other.ctx.contains(t.dot) {
					continue
				}
				picked = t
			} else {
				t := other.tags[j]
				j++
				if s.ctx.contains(t.dot) {
					continue
				}
				picked = t
			}
		} else if i < s.tags.len {
			t := s.tags[i]
			i++
			if other.ctx.contains(t.dot) {
				continue
			}
			picked = t
		} else {
			t := other.tags[j]
			j++
			if s.ctx.contains(t.dot) {
				continue
			}
			picked = t
		}
		if picked.elem.len > s.cfg.max_element_bytes {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged orset element exceeds max_element_bytes')
		}
		kept_cnt++
		if !has_prev_elem || !bytes_equal(prev_elem, picked.elem) {
			distinct_cnt++
			has_prev_elem = true
			prev_elem = picked.elem
		}
	}
	if kept_cnt > s.cfg.max_tags {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged orset exceeds max_tags')
	}
	if distinct_cnt > s.cfg.max_elements {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged orset exceeds max_elements')
	}

	mut new_tags := if kept_cnt > 0 {
		[]OrSetTag{len: kept_cnt, cap: kept_cnt}
	} else {
		[]OrSetTag{}
	}
	i = 0
	j = 0
	mut k := 0
	for i < s.tags.len || j < other.tags.len {
		mut picked := OrSetTag{}
		if i < s.tags.len && j < other.tags.len {
			c := cmp_orset_tag(&s.tags[i], &other.tags[j])
			if c == 0 {
				picked = s.tags[i]
				i++
				j++
			} else if c < 0 {
				t := s.tags[i]
				i++
				if other.ctx.contains(t.dot) {
					continue
				}
				picked = t
			} else {
				t := other.tags[j]
				j++
				if s.ctx.contains(t.dot) {
					continue
				}
				picked = t
			}
		} else if i < s.tags.len {
			t := s.tags[i]
			i++
			if other.ctx.contains(t.dot) {
				continue
			}
			picked = t
		} else {
			t := other.tags[j]
			j++
			if s.ctx.contains(t.dot) {
				continue
			}
			picked = t
		}
		new_tags[k] = OrSetTag{
			elem: clone_bytes(picked.elem)
			dot:  picked.dot
		}
		k++
	}

	for idx in 0 .. s.tags.len {
		if s.tags[idx].elem.cap > 0 {
			unsafe { s.tags[idx].elem.free() }
		}
	}
	if s.tags.cap > 0 {
		unsafe { s.tags.free() }
	}
	s.ctx.destroy()
	s.ctx = tmp_ctx
	s.tags = new_tags
	ok = true
}

// clone returns an independent owned copy of s.
pub fn (s &OrSet) clone() !OrSet {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized orset')
	}
	mut cloned_ctx := s.ctx.clone() or { return map_clock_err(err) }
	mut ok := false
	defer {
		if !ok {
			cloned_ctx.destroy()
		}
	}
	mut cloned_tags := if s.tags.len > 0 {
		[]OrSetTag{len: s.tags.len, cap: s.tags.len}
	} else {
		[]OrSetTag{}
	}
	for i in 0 .. s.tags.len {
		cloned_tags[i] = OrSetTag{
			elem: clone_bytes(s.tags[i].elem)
			dot:  s.tags[i].dot
		}
	}
	ok = true
	return OrSet{
		local_id:    s.local_id
		cfg:         s.cfg
		initialized: true
		ctx:         cloned_ctx
		tags:        cloned_tags
	}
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
	ctx_sz := s.ctx.encoded_size()
	dst[0] = u8(`S`)
	dst[1] = u8(`O`)
	dst[2] = u8(`S`)
	dst[3] = u8(`1`)
	write_u64_le(mut dst, 4, s.local_id.value())
	write_u32_le(mut dst, 12, u32(ctx_sz))
	write_u32_le(mut dst, 16, u32(s.tags.len))
	write_u32_le(mut dst, 20, 0)
	mut ctx_slice := unsafe { dst[24..24 + ctx_sz] }
	_ = s.ctx.encode_into(mut ctx_slice) or { return map_clock_err(err) }
	mut pos := 24 + ctx_sz
	for t in s.tags {
		write_u64_le(mut dst, pos, t.dot.replica_id().value())
		write_u64_le(mut dst, pos + 8, t.dot.counter())
		write_u32_le(mut dst, pos + 16, u32(t.elem.len))
		for i in 0 .. t.elem.len {
			dst[pos + 20 + i] = t.elem[i]
		}
		pos += 20 + t.elem.len
	}
	return sz
}

// decode_orset validates and decodes a canonical binary OrSet under cfg.
pub fn decode_orset(raw []u8, cfg OrSetConfig) !OrSet {
	cfg.validate()!
	if raw.len < 24 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated orset encoding')
	}
	if raw[0] != u8(`S`) || raw[1] != u8(`O`) || raw[2] != u8(`S`) || raw[3] != u8(`1`) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid orset magic')
	}
	local_u64 := read_u64_le(raw, 4)
	local_id := clock.new_replica_id(local_u64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid replica id in orset')
	}
	ctx_sz := read_u32_le(raw, 12)
	tag_cnt := read_u32_le(raw, 16)
	reserved := read_u32_le(raw, 20)
	if reserved != 0 || ctx_sz < 16 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid orset header')
	}
	if u64(24) + u64(ctx_sz) > u64(raw.len) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated orset context')
	}
	if u64(tag_cnt) > u64(cfg.max_tags) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded orset exceeds max_tags')
	}
	tags_start := 24 + int(ctx_sz)
	if u64(tag_cnt) > u64(raw.len - tags_start) / u64(21) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'orset tag count exceeds remaining bytes')
	}
	mut ctx := clock.decode_dotted_version_vector(raw[24..tags_start], clock.DotContextConfig{
		max_replicas:     cfg.max_replicas
		max_pending_dots: cfg.max_pending_dots
		max_counter:      cfg.max_counter
	}) or { return map_clock_err(err) }
	mut ok := false
	defer {
		if !ok {
			ctx.destroy()
		}
	}
	mut tags := if tag_cnt > 0 {
		[]OrSetTag{len: int(tag_cnt), cap: int(tag_cnt)}
	} else {
		[]OrSetTag{}
	}
	mut built := 0
	defer {
		if !ok {
			for idx in 0 .. built {
				if tags[idx].elem.cap > 0 {
					unsafe { tags[idx].elem.free() }
				}
			}
			if tags.cap > 0 {
				unsafe { tags.free() }
			}
		}
	}
	mut pos := 24 + int(ctx_sz)
	mut distinct_cnt := 0
	for i in 0 .. int(tag_cnt) {
		if u64(raw.len) < 20 || u64(pos) > u64(raw.len) - 20 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated orset tag')
		}
		rep_u64 := read_u64_le(raw, pos)
		cnt_u64 := read_u64_le(raw, pos + 8)
		elen := read_u32_le(raw, pos + 16)
		pos += 20
		if elen == 0 || u64(elen) > u64(raw.len - pos) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid orset element length')
		}
		if u64(elen) > u64(cfg.max_element_bytes) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded orset element exceeds max_element_bytes')
		}
		rep := clock.new_replica_id(rep_u64) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid tag replica id in orset')
		}
		dot := clock.new_dot(rep, cnt_u64) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid tag dot in orset')
		}
		if !ctx.contains(dot) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'orset tag dot not in causal context')
		}
		elem := clone_bytes(raw[pos..pos + int(elen)])
		pos += int(elen)
		tag := OrSetTag{
			elem: elem
			dot:  dot
		}
		if i > 0 {
			prev_tag := tags[i - 1]
			c := cmp_orset_tag(&prev_tag, &tag)
			if c >= 0 {
				if tag.elem.cap > 0 {
					unsafe { tag.elem.free() }
				}
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'unsorted or duplicate tag in orset')
			}
			if !bytes_equal(tags[i - 1].elem, tag.elem) {
				distinct_cnt++
			}
			for j in 0 .. i {
				if tags[j].dot.equal(dot) {
					if tag.elem.cap > 0 {
						unsafe { tag.elem.free() }
					}
					return errors.new_literal(err_corrupt_encoding, .corrupt, 'equivocating dot across elements in orset')
				}
			}
		} else {
			distinct_cnt = 1
		}
		if distinct_cnt > cfg.max_elements {
			if tag.elem.cap > 0 {
				unsafe { tag.elem.free() }
			}
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded orset exceeds max_elements')
		}
		tags[i] = tag
		built++
	}
	if pos != raw.len {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'trailing bytes in orset encoding')
	}
	ok = true
	return OrSet{
		local_id:    local_id
		cfg:         cfg
		initialized: true
		ctx:         ctx
		tags:        tags
	}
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
	ctx := clock.new_dotted_version_vector(clock.DotContextConfig{
		max_replicas:     cfg.max_replicas
		max_pending_dots: cfg.max_pending_dots
		max_counter:      cfg.max_counter
	}) or { return map_clock_err(err) }
	return MvRegister{
		cfg:         cfg
		initialized: true
		ctx:         ctx
		siblings:    []MvSibling{}
	}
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

fn (mut m MvRegister) replace_with_single(origin clock.ReplicaId, dot clock.Dot, ts clock.HybridTimestamp, is_tomb bool, value []u8) {
	mut next := []MvSibling{len: 1, cap: 1}
	next[0] = MvSibling{
		origin:       origin
		dot:          dot
		hlc:          ts
		is_tombstone: is_tomb
		value:        if is_tomb { []u8{} } else { clone_bytes(value) }
	}
	for i in 0 .. m.siblings.len {
		if m.siblings[i].value.cap > 0 {
			unsafe { m.siblings[i].value.free() }
		}
	}
	if m.siblings.cap > 0 {
		unsafe { m.siblings.free() }
	}
	m.siblings = next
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
	dot := m.ctx.next_dot(origin) or { return map_clock_err(err) }
	m.replace_with_single(origin, dot, ts, false, value)
	return dot
}

// delete writes an explicit tombstone at ts on behalf of origin, superseding observed siblings.
pub fn (mut m MvRegister) delete(origin clock.ReplicaId, ts clock.HybridTimestamp) !clock.Dot {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mvregister')
	}
	if !origin.is_valid() || !ts.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid origin or timestamp')
	}
	dot := m.ctx.next_dot(origin) or { return map_clock_err(err) }
	m.replace_with_single(origin, dot, ts, true, []u8{})
	return dot
}

// merge computes the exact causal sibling join of m and other (ACI semilattice).
pub fn (mut m MvRegister) merge(other &MvRegister) ! {
	if !m.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mvregister')
	}
	mut tmp_ctx := m.ctx.clone() or { return map_clock_err(err) }
	mut ok := false
	defer {
		if !ok {
			tmp_ctx.destroy()
		}
	}
	tmp_ctx.merge(&other.ctx) or { return map_clock_err(err) }

	mut i := 0
	mut j := 0
	mut kept_cnt := 0
	for i < m.siblings.len || j < other.siblings.len {
		mut picked := MvSibling{}
		if i < m.siblings.len && j < other.siblings.len {
			c := m.siblings[i].dot.compare(other.siblings[j].dot)
			if c == 0 {
				picked = m.siblings[i]
				i++
				j++
			} else if c < 0 {
				s := m.siblings[i]
				i++
				if other.ctx.contains(s.dot) {
					continue
				}
				picked = s
			} else {
				s := other.siblings[j]
				j++
				if m.ctx.contains(s.dot) {
					continue
				}
				picked = s
			}
		} else if i < m.siblings.len {
			s := m.siblings[i]
			i++
			if other.ctx.contains(s.dot) {
				continue
			}
			picked = s
		} else {
			s := other.siblings[j]
			j++
			if m.ctx.contains(s.dot) {
				continue
			}
			picked = s
		}
		if !picked.is_tombstone && picked.value.len > m.cfg.max_value_bytes {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged mvregister value exceeds max_value_bytes')
		}
		kept_cnt++
	}
	if kept_cnt > m.cfg.max_siblings {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged mvregister exceeds max_siblings')
	}

	mut new_sibs := if kept_cnt > 0 {
		[]MvSibling{len: kept_cnt, cap: kept_cnt}
	} else {
		[]MvSibling{}
	}
	i = 0
	j = 0
	mut k := 0
	for i < m.siblings.len || j < other.siblings.len {
		mut picked := MvSibling{}
		if i < m.siblings.len && j < other.siblings.len {
			c := m.siblings[i].dot.compare(other.siblings[j].dot)
			if c == 0 {
				picked = m.siblings[i]
				i++
				j++
			} else if c < 0 {
				s := m.siblings[i]
				i++
				if other.ctx.contains(s.dot) {
					continue
				}
				picked = s
			} else {
				s := other.siblings[j]
				j++
				if m.ctx.contains(s.dot) {
					continue
				}
				picked = s
			}
		} else if i < m.siblings.len {
			s := m.siblings[i]
			i++
			if other.ctx.contains(s.dot) {
				continue
			}
			picked = s
		} else {
			s := other.siblings[j]
			j++
			if m.ctx.contains(s.dot) {
				continue
			}
			picked = s
		}
		new_sibs[k] = MvSibling{
			origin:       picked.origin
			dot:          picked.dot
			hlc:          picked.hlc
			is_tombstone: picked.is_tombstone
			value:        if picked.is_tombstone { []u8{} } else { clone_bytes(picked.value) }
		}
		k++
	}

	for idx in 0 .. m.siblings.len {
		if m.siblings[idx].value.cap > 0 {
			unsafe { m.siblings[idx].value.free() }
		}
	}
	if m.siblings.cap > 0 {
		unsafe { m.siblings.free() }
	}
	m.ctx.destroy()
	m.ctx = tmp_ctx
	m.siblings = new_sibs
	ok = true
}

// clone returns an independent owned copy of m.
pub fn (m &MvRegister) clone() !MvRegister {
	if !m.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized mvregister')
	}
	mut cloned_ctx := m.ctx.clone() or { return map_clock_err(err) }
	mut ok := false
	defer {
		if !ok {
			cloned_ctx.destroy()
		}
	}
	mut cloned_sibs := if m.siblings.len > 0 {
		[]MvSibling{len: m.siblings.len, cap: m.siblings.len}
	} else {
		[]MvSibling{}
	}
	for i in 0 .. m.siblings.len {
		s := &m.siblings[i]
		cloned_sibs[i] = MvSibling{
			origin:       s.origin
			dot:          s.dot
			hlc:          s.hlc
			is_tombstone: s.is_tombstone
			value:        if s.is_tombstone { []u8{} } else { clone_bytes(s.value) }
		}
	}
	ok = true
	return MvRegister{
		cfg:         m.cfg
		initialized: true
		ctx:         cloned_ctx
		siblings:    cloned_sibs
	}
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
	ctx_sz := m.ctx.encoded_size()
	dst[0] = u8(`S`)
	dst[1] = u8(`M`)
	dst[2] = u8(`V`)
	dst[3] = u8(`1`)
	write_u32_le(mut dst, 4, u32(ctx_sz))
	write_u32_le(mut dst, 8, u32(m.siblings.len))
	write_u32_le(mut dst, 12, 0)
	mut ctx_slice := unsafe { dst[16..16 + ctx_sz] }
	_ = m.ctx.encode_into(mut ctx_slice) or { return map_clock_err(err) }
	mut pos := 16 + ctx_sz
	for s in m.siblings {
		write_u64_le(mut dst, pos, s.origin.value())
		write_u64_le(mut dst, pos + 8, s.dot.replica_id().value())
		write_u64_le(mut dst, pos + 16, s.dot.counter())
		mut hlc_slice := unsafe { dst[pos + 24..pos + 44] }
		_ = s.hlc.encode_into(mut hlc_slice) or { return map_clock_err(err) }
		dst[pos + 44] = if s.is_tombstone { u8(1) } else { u8(0) }
		write_u32_le(mut dst, pos + 45, u32(s.value.len))
		for i in 0 .. s.value.len {
			dst[pos + 49 + i] = s.value[i]
		}
		pos += 49 + s.value.len
	}
	return sz
}

// decode_mv_register validates and decodes a canonical binary MvRegister under cfg.
pub fn decode_mv_register(raw []u8, cfg MvRegisterConfig) !MvRegister {
	cfg.validate()!
	if raw.len < 16 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated mvregister encoding')
	}
	if raw[0] != u8(`S`) || raw[1] != u8(`M`) || raw[2] != u8(`V`) || raw[3] != u8(`1`) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid mvregister magic')
	}
	ctx_sz := read_u32_le(raw, 4)
	sib_cnt := read_u32_le(raw, 8)
	reserved := read_u32_le(raw, 12)
	if reserved != 0 || ctx_sz < 16 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid mvregister header')
	}
	if u64(16) + u64(ctx_sz) > u64(raw.len) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated mvregister context')
	}
	if u64(sib_cnt) > u64(cfg.max_siblings) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded mvregister exceeds max_siblings')
	}
	sibs_start := 16 + int(ctx_sz)
	if u64(sib_cnt) > u64(raw.len - sibs_start) / u64(49) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'mvregister sibling count exceeds remaining bytes')
	}
	mut ctx := clock.decode_dotted_version_vector(raw[16..sibs_start], clock.DotContextConfig{
		max_replicas:     cfg.max_replicas
		max_pending_dots: cfg.max_pending_dots
		max_counter:      cfg.max_counter
	}) or { return map_clock_err(err) }
	mut ok := false
	defer {
		if !ok {
			ctx.destroy()
		}
	}
	mut sibs := if sib_cnt > 0 {
		[]MvSibling{len: int(sib_cnt), cap: int(sib_cnt)}
	} else {
		[]MvSibling{}
	}
	mut built := 0
	defer {
		if !ok {
			for idx in 0 .. built {
				if sibs[idx].value.cap > 0 {
					unsafe { sibs[idx].value.free() }
				}
			}
			if sibs.cap > 0 {
				unsafe { sibs.free() }
			}
		}
	}
	mut pos := 16 + int(ctx_sz)
	for i in 0 .. int(sib_cnt) {
		if u64(raw.len) < 49 || u64(pos) > u64(raw.len) - 49 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated mvregister sibling')
		}
		orig_u64 := read_u64_le(raw, pos)
		dot_rep_u64 := read_u64_le(raw, pos + 8)
		dot_cnt_u64 := read_u64_le(raw, pos + 16)
		hlc := clock.decode_hybrid_timestamp(raw[pos + 24..pos + 44]) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt hlc in mvregister sibling')
		}
		tomb_b := raw[pos + 44]
		if tomb_b > 1 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid tombstone flag in mvregister')
		}
		is_tomb := tomb_b == 1
		vlen := read_u32_le(raw, pos + 45)
		pos += 49
		if is_tomb && vlen != 0 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-empty value on mvregister tombstone')
		}
		if u64(vlen) > u64(raw.len - pos) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated mvregister sibling value')
		}
		if u64(vlen) > u64(cfg.max_value_bytes) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded mvregister value exceeds max_value_bytes')
		}
		origin := clock.new_replica_id(orig_u64) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid origin in mvregister')
		}
		dot_rep := clock.new_replica_id(dot_rep_u64) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid dot replica in mvregister')
		}
		if !origin.equal(dot_rep) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'mvregister sibling origin disagrees with dot replica')
		}
		dot := clock.new_dot(dot_rep, dot_cnt_u64) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid dot in mvregister')
		}
		if !ctx.contains(dot) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'mvregister sibling dot not in causal context')
		}
		if i > 0 && sibs[i - 1].dot.compare(dot) >= 0 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'unsorted or duplicate sibling dot in mvregister')
		}
		val := if is_tomb { []u8{} } else { clone_bytes(raw[pos..pos + int(vlen)]) }
		pos += int(vlen)
		sibs[i] = MvSibling{
			origin:       origin
			dot:          dot
			hlc:          hlc
			is_tombstone: is_tomb
			value:        val
		}
		built++
	}
	if pos != raw.len {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'trailing bytes in mvregister encoding')
	}
	ok = true
	return MvRegister{
		cfg:         cfg
		initialized: true
		ctx:         ctx
		siblings:    sibs
	}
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
