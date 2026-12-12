// DottedVersionVector (compact causal context) storing a contiguous VectorClock prefix
// plus an auto-compacting bounded set of out-of-order isolated Dots.
module clock

import base.errors
import codec
import memory

// DotContextConfig configures replica, pending-dot, and counter ceilings for DottedVersionVector.
pub struct DotContextConfig {
pub:
	max_replicas     int
	max_pending_dots int
	max_counter      u64
}

// validate verifies strictly positive max_replicas, max_pending_dots, and max_counter.
pub fn (c DotContextConfig) validate() ! {
	if c.max_replicas <= 0 || c.max_pending_dots <= 0 || c.max_counter == 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid dot context config')
	}
}

// DottedVersionVector represents a compact causal dot set as a contiguous VectorClock
// prefix plus sorted out-of-order pending Dots that compact automatically when gaps close.
// Single owner; call destroy() idempotently under -gc none.
pub struct DottedVersionVector {
	cfg         DotContextConfig
	initialized bool
mut:
	base         VectorClock
	pending_dots []Dot
}

fn dvv_dot_find(dots []Dot, dot Dot) (int, bool) {
	mut lo := 0
	mut hi := dots.len
	for lo < hi {
		mid := lo + (hi - lo) / 2
		cmp := dots[mid].compare(dot)
		if cmp == 0 {
			return mid, true
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, false
}

fn dvv_has_replica_in_pending(dots []Dot, replica_val u64) bool {
	mut lo := 0
	mut hi := dots.len
	for lo < hi {
		mid := lo + (hi - lo) / 2
		r := dots[mid].replica
		if r == replica_val {
			return true
		}
		if r < replica_val {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return false
}

fn dvv_count_distinct_replicas(base_entries []VectorClockEntry, pending []Dot) int {
	mut i := 0
	mut j := 0
	mut count := 0
	for i < base_entries.len && j < pending.len {
		r_b := base_entries[i].replica_id.val
		r_p := pending[j].replica
		if r_b < r_p {
			count++
			i++
		} else if r_p < r_b {
			count++
			for j < pending.len && pending[j].replica == r_p {
				j++
			}
		} else {
			count++
			i++
			for j < pending.len && pending[j].replica == r_p {
				j++
			}
		}
	}
	for i < base_entries.len {
		count++
		i++
	}
	for j < pending.len {
		r_p := pending[j].replica
		count++
		for j < pending.len && pending[j].replica == r_p {
			j++
		}
	}
	return count
}

fn dvv_is_subset(a &DottedVersionVector, b &DottedVersionVector) bool {
	for e in a.base.entries {
		if e.counter > b.base.get(e.replica_id) {
			return false
		}
	}
	for p in a.pending_dots {
		if !b.contains(p) {
			return false
		}
	}
	return true
}

// new_dotted_version_vector constructs an empty bounded DottedVersionVector.
pub fn new_dotted_version_vector(cfg DotContextConfig) !DottedVersionVector {
	cfg.validate()!
	base := new_vector_clock(VectorClockConfig{
		max_replicas: cfg.max_replicas
		max_counter:  cfg.max_counter
	})!
	return DottedVersionVector{
		cfg:          cfg
		initialized:  true
		base:         base
		pending_dots: []Dot{}
	}
}

// is_initialized reports whether dvv was constructed validly and not destroyed.
pub fn (dvv &DottedVersionVector) is_initialized() bool {
	return dvv.initialized
}

// replica_count returns the number of replicas present in the contiguous prefix.
pub fn (dvv &DottedVersionVector) replica_count() int {
	return dvv.base.len()
}

// pending_dot_count returns the number of uncompacted out-of-order dots currently retained.
pub fn (dvv &DottedVersionVector) pending_dot_count() int {
	return dvv.pending_dots.len
}

// contiguous_counter returns the contiguous prefix counter for replica (0 if absent).
pub fn (dvv &DottedVersionVector) contiguous_counter(replica ReplicaId) u64 {
	if !dvv.initialized {
		return 0
	}
	return dvv.base.get(replica)
}

// contains reports whether dot has been observed (either within contiguous base or pending_dots).
pub fn (dvv &DottedVersionVector) contains(dot Dot) bool {
	if !dvv.initialized || !dot.is_valid() {
		return false
	}
	if dot.cnt <= dvv.base.get(dot.replica_id()) {
		return true
	}
	_, found := dvv_dot_find(dvv.pending_dots, dot)
	return found
}

// next_dot generates and observes the next monotonic Dot for replica strictly above
// both the contiguous prefix and any pending dot for replica.
pub fn (mut dvv DottedVersionVector) next_dot(replica ReplicaId) !Dot {
	if !dvv.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized dotted version vector')
	}
	if !replica.is_valid() {
		return errors.new_literal(err_invalid_replica_id, .invalid_input, 'invalid replica id')
	}
	mut max_c := dvv.base.get(replica)
	for p in dvv.pending_dots {
		if p.replica == replica.val && p.cnt > max_c {
			max_c = p.cnt
		}
	}
	if max_c >= dvv.cfg.max_counter {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dot counter reached max_counter')
	}
	if max_c == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'dot counter overflow')
	}
	d := Dot{
		replica: replica.val
		cnt:     max_c + 1
	}
	dvv.observe(d)!
	return d
}

// observe records dot idempotently and compacts contiguous pending dots into the base prefix.
// Fails atomically on invalid dot, max_replicas, max_pending_dots, or max_counter limits.
pub fn (mut dvv DottedVersionVector) observe(dot Dot) ! {
	if !dvv.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized dotted version vector')
	}
	if !dot.is_valid() {
		return errors.new_literal(err_invalid_dot, .invalid_input, 'invalid dot')
	}
	if dot.cnt > dvv.cfg.max_counter {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dot counter exceeds max_counter')
	}
	b_cnt := dvv.base.get(dot.replica_id())
	if dot.cnt <= b_cnt {
		return
	}
	idx, found := dvv_dot_find(dvv.pending_dots, dot)
	if found {
		return
	}
	if b_cnt == 0 && !dvv_has_replica_in_pending(dvv.pending_dots, dot.replica) {
		if dvv_count_distinct_replicas(dvv.base.entries, dvv.pending_dots) >= dvv.cfg.max_replicas {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dotted version vector max_replicas reached')
		}
	}
	if dot.cnt == b_cnt + 1 {
		mut new_base := dot.cnt
		mut remove_start := idx
		mut remove_end := idx
		for remove_end < dvv.pending_dots.len && dvv.pending_dots[remove_end].replica == dot.replica
			&& dvv.pending_dots[remove_end].cnt == new_base + 1 {
			new_base++
			remove_end++
		}
		dvv.base.observe(Dot{
			replica: dot.replica
			cnt:     new_base
		})!
		if remove_end > remove_start {
			rem_count := dvv.pending_dots.len - (remove_end - remove_start)
			mut next := if rem_count > 0 { []Dot{len: rem_count} } else { []Dot{} }
			for i in 0 .. remove_start {
				next[i] = dvv.pending_dots[i]
			}
			for i in remove_end .. dvv.pending_dots.len {
				next[i - (remove_end - remove_start)] = dvv.pending_dots[i]
			}
			if dvv.pending_dots.cap > 0 {
				unsafe { dvv.pending_dots.free() }
			}
			dvv.pending_dots = next
		}
		return
	}
	if dvv.pending_dots.len >= dvv.cfg.max_pending_dots {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'dotted version vector max_pending_dots reached')
	}
	mut next := []Dot{len: dvv.pending_dots.len + 1}
	for i in 0 .. idx {
		next[i] = dvv.pending_dots[i]
	}
	next[idx] = dot
	for i in idx .. dvv.pending_dots.len {
		next[i + 1] = dvv.pending_dots[i]
	}
	if dvv.pending_dots.cap > 0 {
		unsafe { dvv.pending_dots.free() }
	}
	dvv.pending_dots = next
}

// merge computes the exact semilattice union of dvv and other with full compaction.
// Associative, commutative, idempotent, and error-atomic on limit overflow.
pub fn (mut dvv DottedVersionVector) merge(other &DottedVersionVector) ! {
	if !dvv.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized dotted version vector')
	}
	mut tmp_base := dvv.base.clone()!
	mut ok := false
	defer {
		if !ok {
			tmp_base.destroy()
		}
	}
	tmp_base.merge(&other.base)!

	max_cand := dvv.pending_dots.len + other.pending_dots.len
	mut cand := if max_cand > 0 { []Dot{len: max_cand} } else { []Dot{} }
	defer {
		if cand.cap > 0 {
			unsafe { cand.free() }
		}
	}
	mut i := 0
	mut j := 0
	mut c_len := 0
	for i < dvv.pending_dots.len && j < other.pending_dots.len {
		pa := dvv.pending_dots[i]
		pb := other.pending_dots[j]
		cmp := pa.compare(pb)
		mut picked := pa
		if cmp < 0 {
			i++
		} else if cmp > 0 {
			picked = pb
			j++
		} else {
			i++
			j++
		}
		if picked.cnt > dvv.cfg.max_counter {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged dot counter exceeds max_counter')
		}
		if picked.cnt > tmp_base.get(picked.replica_id()) {
			cand[c_len] = picked
			c_len++
		}
	}
	for i < dvv.pending_dots.len {
		pa := dvv.pending_dots[i]
		i++
		if pa.cnt > dvv.cfg.max_counter {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged dot counter exceeds max_counter')
		}
		if pa.cnt > tmp_base.get(pa.replica_id()) {
			cand[c_len] = pa
			c_len++
		}
	}
	for j < other.pending_dots.len {
		pb := other.pending_dots[j]
		j++
		if pb.cnt > dvv.cfg.max_counter {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged dot counter exceeds max_counter')
		}
		if pb.cnt > tmp_base.get(pb.replica_id()) {
			cand[c_len] = pb
			c_len++
		}
	}

	mut out_len := 0
	mut k := 0
	for k < c_len {
		rep := cand[k].replica
		mut run_end := k
		for run_end < c_len && cand[run_end].replica == rep {
			run_end++
		}
		mut cur_b := tmp_base.get(ReplicaId{
			val: rep
		})
		orig_b := cur_b
		for k < run_end && cand[k].cnt == cur_b + 1 {
			cur_b++
			k++
		}
		if cur_b > orig_b {
			tmp_base.observe(Dot{
				replica: rep
				cnt:     cur_b
			})!
		}
		for k < run_end {
			cand[out_len] = cand[k]
			out_len++
			k++
		}
	}
	if out_len > dvv.cfg.max_pending_dots {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged pending dots exceed max_pending_dots')
	}
	if dvv_count_distinct_replicas(tmp_base.entries, cand[..out_len]) > dvv.cfg.max_replicas {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merged dotted version vector exceeds max_replicas')
	}

	mut final_p := if out_len > 0 { []Dot{len: out_len} } else { []Dot{} }
	for idx in 0 .. out_len {
		final_p[idx] = cand[idx]
	}

	dvv.base.destroy()
	dvv.base = tmp_base
	if dvv.pending_dots.cap > 0 {
		unsafe { dvv.pending_dots.free() }
	}
	dvv.pending_dots = final_p
	ok = true
}

// compare returns the exact CausalOrder between the full dot sets of dvv and other.
pub fn (dvv &DottedVersionVector) compare(other &DottedVersionVector) !CausalOrder {
	if !dvv.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized dotted version vector')
	}
	a_le_b := dvv_is_subset(dvv, other)
	b_le_a := dvv_is_subset(other, dvv)
	if a_le_b && b_le_a {
		return .equal
	}
	if a_le_b {
		return .happens_before
	}
	if b_le_a {
		return .happens_after
	}
	return .concurrent
}

// clone returns an independent owned copy of dvv.
pub fn (dvv &DottedVersionVector) clone() !DottedVersionVector {
	if !dvv.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized dotted version vector')
	}
	mut cloned_base := dvv.base.clone()!
	mut ok := false
	defer {
		if !ok {
			cloned_base.destroy()
		}
	}
	mut cloned_p := if dvv.pending_dots.len > 0 {
		[]Dot{len: dvv.pending_dots.len}
	} else {
		[]Dot{}
	}
	for i in 0 .. dvv.pending_dots.len {
		cloned_p[i] = dvv.pending_dots[i]
	}
	ok = true
	return DottedVersionVector{
		cfg:          dvv.cfg
		initialized:  true
		base:         cloned_base
		pending_dots: cloned_p
	}
}

// encoded_size returns the canonical binary byte length of dvv (0 if uninitialized or overflow).
pub fn (dvv &DottedVersionVector) encoded_size() int {
	if !dvv.initialized {
		return 0
	}
	base_b := memory.checked_mul_u64(u64(dvv.base.len()), 16) or {
		errors.destroy_error(err)
		return 0
	}
	pend_b := memory.checked_mul_u64(u64(dvv.pending_dots.len), 16) or {
		errors.destroy_error(err)
		return 0
	}
	s1 := memory.checked_add_u64(16, base_b) or {
		errors.destroy_error(err)
		return 0
	}
	total := memory.checked_add_u64(s1, pend_b) or {
		errors.destroy_error(err)
		return 0
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes dvv into dst in canonical binary format without mutating dst on error.
pub fn (dvv &DottedVersionVector) encode_into(mut dst []u8) !int {
	if !dvv.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized dotted version vector')
	}
	sz := dvv.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for dotted version vector')
	}
	mut w := codec.new_writer_into(mut dst, .little, clock_codec_limits(u64(sz), dvv.base.len() + dvv.pending_dots.len + 4))!
	w.write_u8(u8(`S`))!
	w.write_u8(u8(`D`))!
	w.write_u8(u8(`V`))!
	w.write_u8(u8(`1`))!
	w.write_u32_le(u32(dvv.base.len()))!
	w.write_u32_le(u32(dvv.pending_dots.len))!
	w.write_u32_le(0)!
	for e in dvv.base.entries {
		w.write_u64_le(e.replica_id.val)!
		w.write_u64_le(e.counter)!
	}
	for p in dvv.pending_dots {
		w.write_u64_le(p.replica)!
		w.write_u64_le(p.cnt)!
	}
	return w.written_len()
}

// decode_dotted_version_vector decodes and validates a canonical binary DottedVersionVector,
// rejecting duplicate, unsorted, zero-counter, covered (<= base), or immediately compactable
// (== base + 1) pending dots fail-closed with err_corrupt_encoding.
pub fn decode_dotted_version_vector(raw []u8, cfg DotContextConfig) !DottedVersionVector {
	cfg.validate()!
	if raw.len < 16 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated dotted version vector encoding')
	}
	mut r := codec.new_reader(raw, .little, clock_codec_limits(u64(raw.len), cfg.max_replicas + cfg.max_pending_dots + 4)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid dotted version vector encoding')
	}
	m0 := read_u8_corrupt(mut r)!
	m1 := read_u8_corrupt(mut r)!
	m2 := read_u8_corrupt(mut r)!
	m3 := read_u8_corrupt(mut r)!
	if m0 != u8(`S`) || m1 != u8(`D`) || m2 != u8(`V`) || m3 != u8(`1`) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid dotted version vector magic')
	}
	base_count := read_u32_le_corrupt(mut r)!
	pending_count := read_u32_le_corrupt(mut r)!
	flags := read_u32_le_corrupt(mut r)!
	if flags != 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-zero dotted version vector flags')
	}
	if base_count > u32(cfg.max_replicas) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded base_count exceeds max_replicas')
	}
	if pending_count > u32(cfg.max_pending_dots) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded pending_count exceeds max_pending_dots')
	}
	total_items := memory.checked_add_u64(u64(base_count), u64(pending_count)) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'dotted version vector count overflow')
	}
	item_bytes := memory.checked_mul_u64(total_items, 16) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'dotted version vector byte size overflow')
	}
	expected_bytes := memory.checked_add_u64(16, item_bytes) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'dotted version vector byte size overflow')
	}
	if u64(raw.len) != expected_bytes {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'dotted version vector byte length mismatch')
	}

	mut base_entries := if base_count > 0 {
		[]VectorClockEntry{len: int(base_count)}
	} else {
		[]VectorClockEntry{}
	}
	mut ok := false
	defer {
		if !ok && base_entries.cap > 0 {
			unsafe { base_entries.free() }
		}
	}
	mut prev_rep := u64(0)
	for i in 0 .. int(base_count) {
		rep_id := read_u64_le_corrupt(mut r)!
		cnt := read_u64_le_corrupt(mut r)!
		if rep_id == 0 || cnt == 0 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'zero replica or counter in dvv base')
		}
		if i > 0 && rep_id <= prev_rep {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-canonical replica order in dvv base')
		}
		if cnt > cfg.max_counter {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded base counter exceeds max_counter')
		}
		prev_rep = rep_id
		base_entries[i] = VectorClockEntry{
			replica_id: ReplicaId{
				val: rep_id
			}
			counter:    cnt
		}
	}

	mut pending := if pending_count > 0 { []Dot{len: int(pending_count)} } else { []Dot{} }
	defer {
		if !ok && pending.cap > 0 {
			unsafe { pending.free() }
		}
	}
	mut prev_dot := Dot{}
	for i in 0 .. int(pending_count) {
		rep_id := read_u64_le_corrupt(mut r)!
		cnt := read_u64_le_corrupt(mut r)!
		if rep_id == 0 || cnt == 0 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'zero replica or counter in dvv pending dots')
		}
		d := Dot{
			replica: rep_id
			cnt:     cnt
		}
		if i > 0 && d.compare(prev_dot) <= 0 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'duplicate or unsorted pending dot in dvv')
		}
		if cnt > cfg.max_counter {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded pending counter exceeds max_counter')
		}
		b_idx, b_found := vc_find_idx(base_entries, rep_id)
		base_cnt := if b_found { base_entries[b_idx].counter } else { u64(0) }
		if cnt <= base_cnt || cnt == base_cnt + 1 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'covered or immediately compactable pending dot in dvv')
		}
		prev_dot = d
		pending[i] = d
	}

	if dvv_count_distinct_replicas(base_entries, pending) > cfg.max_replicas {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded dvv exceeds max_replicas')
	}

	ok = true
	return DottedVersionVector{
		cfg:          cfg
		initialized:  true
		base:         VectorClock{
			cfg:         VectorClockConfig{
				max_replicas: cfg.max_replicas
				max_counter:  cfg.max_counter
			}
			initialized: true
			entries:     base_entries
		}
		pending_dots: pending
	}
}

// destroy releases dvv's owned memory idempotently under -gc none.
pub fn (mut dvv DottedVersionVector) destroy() {
	if !dvv.initialized {
		return
	}
	dvv.base.destroy()
	if dvv.pending_dots.cap > 0 {
		unsafe { dvv.pending_dots.free() }
	}
	dvv = DottedVersionVector{}
}
