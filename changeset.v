// Schema- and mode-bound delta ChangeSet for incremental synchronization between
// LocalReplicas, with canonical binary encoding/decoding and strict compatibility checks.
module syncdata

import base.errors
import memory
import syncdata.clock

// ChangeSetLimits configures decode and encode bounds for binary ChangeSet payloads
// (zero hidden ceilings).
pub struct ChangeSetLimits {
pub:
	max_entries      int
	max_key_bytes    int
	max_value_bytes  int
	max_replicas     int
	max_counter      u64
	max_pending_dots int
	max_total_bytes  int
}

// validate verifies all ChangeSetLimits ceilings are strictly positive.
pub fn (l ChangeSetLimits) validate() ! {
	if l.max_entries <= 0 || l.max_key_bytes <= 0 || l.max_value_bytes <= 0
		|| l.max_replicas <= 0 || l.max_counter == 0 || l.max_pending_dots <= 0
		|| l.max_total_bytes < 32 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid changeset limits')
	}
}

// DeltaEntryView is a zero-allocation borrowed view of one entry inside a ChangeSet.
pub struct DeltaEntryView {
pub:
	key          []u8
	origin       clock.ReplicaId
	dot          clock.Dot
	hlc          clock.HybridTimestamp
	is_tombstone bool
	value        []u8
}

struct DeltaEntry {
mut:
	key          []u8
	origin       clock.ReplicaId
	dot          clock.Dot
	hlc          clock.HybridTimestamp
	is_tombstone bool
	value        []u8
}

// ChangeSet is an owned, schema-versioned and conflict-mode-bound delta bundle exported by
// LocalReplica.export_changeset_since and applied via ChangeSet.apply_to or LocalReplica.apply_changeset.
// Single owner; call destroy() idempotently under -gc none.
pub struct ChangeSet {
	origin_val        clock.ReplicaId
	schema_val        u32
	conflict_mode_val ConflictMode
	initialized       bool
mut:
	domain  string
	context clock.DottedVersionVector
	entries []DeltaEntry
}

// is_valid reports whether cs is initialized with valid origin, schema_version, mode, and domain_tag.
pub fn (cs &ChangeSet) is_valid() bool {
	return cs.initialized && cs.origin_val.is_valid() && cs.schema_val != 0
		&& cs.conflict_mode_val != .unset && cs.domain != ''
}

// origin returns the exporting ReplicaId of cs.
pub fn (cs &ChangeSet) origin() clock.ReplicaId {
	return cs.origin_val
}

// schema_version returns the schema version enforced by cs.
pub fn (cs &ChangeSet) schema_version() u32 {
	return cs.schema_val
}

// conflict_mode returns the ConflictMode bound to cs.
pub fn (cs &ChangeSet) conflict_mode() ConflictMode {
	return cs.conflict_mode_val
}

// domain_tag returns a borrowed view of cs's domain separation tag.
pub fn (cs &ChangeSet) domain_tag() string {
	return cs.domain
}

// len returns the number of delta entries carried by cs.
pub fn (cs &ChangeSet) len() int {
	return cs.entries.len
}

// at returns a borrowed DeltaEntryView for the i-th delta entry.
pub fn (cs &ChangeSet) at(i int) !DeltaEntryView {
	if !cs.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized changeset')
	}
	if i < 0 || i >= cs.entries.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'changeset entry index out of bounds')
	}
	e := &cs.entries[i]
	return DeltaEntryView{
		key:          e.key
		origin:       e.origin
		dot:          e.dot
		hlc:          e.hlc
		is_tombstone: e.is_tombstone
		value:        e.value
	}
}

// apply_to applies cs into target LocalReplica atomically (strict schema, domain, and mode check).
pub fn (cs &ChangeSet) apply_to(mut target LocalReplica) !ApplyReport {
	return target.apply_changeset(cs)
}

// encoded_size returns the exact canonical binary size of cs in bytes (0 if uninitialized or overflow).
pub fn (cs &ChangeSet) encoded_size() int {
	if !cs.is_valid() {
		return 0
	}
	if u64(cs.domain.len) > u64(max_u32) || u64(cs.entries.len) > u64(max_u32) {
		return 0
	}
	ctx_sz := cs.context.encoded_size()
	if ctx_sz <= 0 || u64(ctx_sz) > u64(max_u32) {
		return 0
	}
	mut total := memory.checked_add_u64(32, u64(cs.domain.len) + u64(ctx_sz)) or {
		errors.destroy_error(err)
		return 0
	}
	for e in cs.entries {
		if u64(e.key.len) > u64(max_u32) || u64(e.value.len) > u64(max_u32) {
			return 0
		}
		entry_sz := u64(53) + u64(e.key.len) + u64(e.value.len)
		total = memory.checked_add_u64(total, entry_sz) or {
			errors.destroy_error(err)
			return 0
		}
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes cs into dst in canonical binary format without mutating dst on error.
pub fn (cs &ChangeSet) encode_into(mut dst []u8) !int {
	if !cs.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized changeset')
	}
	sz := cs.encoded_size()
	if sz <= 0 {
		return errors.new_literal(err_overflow, .invalid_input, 'changeset exceeds wire representable size')
	}
	if dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for changeset')
	}
	ctx_sz := cs.context.encoded_size()
	dst[0] = u8(`S`)
	dst[1] = u8(`C`)
	dst[2] = u8(`S`)
	dst[3] = u8(`1`)
	write_u64_le(mut dst, 4, cs.origin_val.value())
	write_u32_le(mut dst, 12, cs.schema_val)
	dst[16] = u8(cs.conflict_mode_val)
	dst[17] = 0
	dst[18] = 0
	dst[19] = 0
	write_u32_le(mut dst, 20, u32(cs.domain.len))
	write_u32_le(mut dst, 24, u32(ctx_sz))
	write_u32_le(mut dst, 28, u32(cs.entries.len))
	mut pos := 32
	for i in 0 .. cs.domain.len {
		dst[pos + i] = cs.domain[i]
	}
	pos += cs.domain.len
	mut ctx_slice := unsafe { dst[pos..pos + ctx_sz] }
	_ = cs.context.encode_into(mut ctx_slice) or { return map_clock_err(err) }
	pos += ctx_sz
	for e in cs.entries {
		write_u64_le(mut dst, pos, e.origin.value())
		write_u64_le(mut dst, pos + 8, e.dot.replica_id().value())
		write_u64_le(mut dst, pos + 16, e.dot.counter())
		mut hlc_slice := unsafe { dst[pos + 24..pos + 44] }
		_ = e.hlc.encode_into(mut hlc_slice) or { return map_clock_err(err) }
		dst[pos + 44] = if e.is_tombstone { u8(1) } else { u8(0) }
		write_u32_le(mut dst, pos + 45, u32(e.key.len))
		write_u32_le(mut dst, pos + 49, u32(e.value.len))
		pos += 53
		for i in 0 .. e.key.len {
			dst[pos + i] = e.key[i]
		}
		pos += e.key.len
		for i in 0 .. e.value.len {
			dst[pos + i] = e.value[i]
		}
		pos += e.value.len
	}
	return sz
}

// decode_changeset validates and decodes a canonical binary ChangeSet under explicit limits.
pub fn decode_changeset(raw []u8, limits ChangeSetLimits) !ChangeSet {
	limits.validate()!
	if raw.len < 32 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated changeset encoding')
	}
	if raw.len > limits.max_total_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'changeset exceeds max_total_bytes')
	}
	if raw[0] != u8(`S`) || raw[1] != u8(`C`) || raw[2] != u8(`S`) || raw[3] != u8(`1`) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid changeset magic')
	}
	orig_u64 := read_u64_le(raw, 4)
	origin := clock.new_replica_id(orig_u64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid origin in changeset')
	}
	schema_val := read_u32_le(raw, 12)
	if schema_val == 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'zero schema_version in changeset')
	}
	mode_b := raw[16]
	if raw[17] != 0 || raw[18] != 0 || raw[19] != 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-zero reserved bytes in changeset')
	}
	mode := match mode_b {
		1 { ConflictMode.multi_value_explicit }
		2 { ConflictMode.lww_hybrid_clock }
		else {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid conflict_mode in changeset')
		}
	}
	dom_len := read_u32_le(raw, 20)
	ctx_sz := read_u32_le(raw, 24)
	ent_cnt := read_u32_le(raw, 28)
	if dom_len == 0 || dom_len > 128 || ctx_sz < 16 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid domain or context size in changeset')
	}
	if u64(32) + u64(dom_len) + u64(ctx_sz) > u64(raw.len) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated changeset domain or context')
	}
	if u64(ent_cnt) > u64(limits.max_entries) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded changeset exceeds max_entries')
	}
	ctx_start := 32 + int(dom_len)
	entries_start := ctx_start + int(ctx_sz)
	if u64(ent_cnt) > u64(raw.len - entries_start) / u64(54) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'changeset entry count exceeds remaining bytes')
	}
	mut dom_buf := []u8{len: int(dom_len), cap: int(dom_len)}
	for i in 0 .. int(dom_len) {
		dom_buf[i] = raw[32 + i]
	}
	domain := dom_buf.bytestr()
	unsafe { dom_buf.free() }
	mut ok := false
	defer {
		if !ok {
			unsafe { domain.free() }
		}
	}
	mut ctx := clock.decode_dotted_version_vector(raw[ctx_start..entries_start],
		clock.DotContextConfig{
			max_replicas:     limits.max_replicas
			max_pending_dots: limits.max_pending_dots
			max_counter:      limits.max_counter
		}) or { return map_clock_err(err) }
	defer {
		if !ok {
			ctx.destroy()
		}
	}
	mut entries := if ent_cnt > 0 {
		[]DeltaEntry{len: int(ent_cnt), cap: int(ent_cnt)}
	} else {
		[]DeltaEntry{}
	}
	mut built := 0
	defer {
		if !ok {
			for idx in 0 .. built {
				if entries[idx].key.cap > 0 {
					unsafe { entries[idx].key.free() }
				}
				if entries[idx].value.cap > 0 {
					unsafe { entries[idx].value.free() }
				}
			}
			if entries.cap > 0 {
				unsafe { entries.free() }
			}
		}
	}
	mut pos := entries_start
	for i in 0 .. int(ent_cnt) {
		if u64(pos) + 53 > u64(raw.len) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated changeset entry')
		}
		e_orig_u64 := read_u64_le(raw, pos)
		dot_rep_u64 := read_u64_le(raw, pos + 8)
		dot_cnt_u64 := read_u64_le(raw, pos + 16)
		hlc := clock.decode_hybrid_timestamp(raw[pos + 24..pos + 44]) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt hlc in changeset entry')
		}
		tomb_b := raw[pos + 44]
		if tomb_b > 1 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid tombstone flag in changeset')
		}
		is_tomb := tomb_b == 1
		klen := read_u32_le(raw, pos + 45)
		vlen := read_u32_le(raw, pos + 49)
		pos += 53
		if klen == 0 || (is_tomb && vlen != 0) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid key or tombstone value in changeset')
		}
		if u64(klen) > u64(limits.max_key_bytes) || u64(vlen) > u64(limits.max_value_bytes) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'decoded changeset entry exceeds key/value limit')
		}
		if u64(pos) + u64(klen) + u64(vlen) > u64(raw.len) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated changeset key or value')
		}
		e_orig := clock.new_replica_id(e_orig_u64) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid entry origin in changeset')
		}
		dot_rep := clock.new_replica_id(dot_rep_u64) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid entry dot replica in changeset')
		}
		if !e_orig.equal(dot_rep) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'changeset entry origin disagrees with dot replica')
		}
		dot := clock.new_dot(dot_rep, dot_cnt_u64) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid entry dot in changeset')
		}
		if !ctx.contains(dot) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'changeset entry dot not in context')
		}
		key := clone_bytes(raw[pos..pos + int(klen)])
		pos += int(klen)
		val := if is_tomb { []u8{} } else { clone_bytes(raw[pos..pos + int(vlen)]) }
		pos += int(vlen)
		if i > 0 {
			kc := cmp_bytes(entries[i - 1].key, key)
			if kc > 0 || (kc == 0 && (mode == .lww_hybrid_clock
				|| entries[i - 1].dot.compare(dot) >= 0)) {
				if key.cap > 0 {
					unsafe { key.free() }
				}
				if val.cap > 0 {
					unsafe { val.free() }
				}
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'unsorted or duplicate entry in changeset')
			}
		}
		entries[i] = DeltaEntry{
			key:          key
			origin:       e_orig
			dot:          dot
			hlc:          hlc
			is_tombstone: is_tomb
			value:        val
		}
		built++
	}
	if pos != raw.len {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'trailing bytes in changeset encoding')
	}
	if built >= 2 {
		mut dots := []clock.Dot{len: built, cap: built}
		defer {
			if dots.cap > 0 {
				unsafe { dots.free() }
			}
		}
		for i in 0 .. built {
			dots[i] = entries[i].dot
		}
		mut start := built / 2 - 1
		for start >= 0 {
			sift_down_dots(mut dots, start, built)
			start--
		}
		mut end := built - 1
		for end > 0 {
			tmp := dots[0]
			dots[0] = dots[end]
			dots[end] = tmp
			sift_down_dots(mut dots, 0, end)
			end--
		}
		for i in 1 .. built {
			if dots[i - 1].equal(dots[i]) {
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'equivocating dot across entries in changeset')
			}
		}
	}
	ok = true
	return ChangeSet{
		origin_val:        origin
		schema_val:        schema_val
		conflict_mode_val: mode
		initialized:       true
		domain:            domain
		context:           ctx
		entries:           entries
	}
}

// destroy frees cs's owned context, entry buffers, and domain string idempotently under -gc none.
pub fn (mut cs ChangeSet) destroy() {
	if !cs.initialized {
		return
	}
	for i in 0 .. cs.entries.len {
		if cs.entries[i].key.cap > 0 {
			unsafe { cs.entries[i].key.free() }
		}
		if cs.entries[i].value.cap > 0 {
			unsafe { cs.entries[i].value.free() }
		}
	}
	if cs.entries.cap > 0 {
		unsafe { cs.entries.free() }
	}
	cs.context.destroy()
	unsafe { cs.domain.free() }
	cs = ChangeSet{}
}
