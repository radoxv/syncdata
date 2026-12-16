// Immutable source snapshot pinning, deterministic paginated wire export, and
// full-state receiver staging + single atomic causal merge (RM-13 / invariant C1).
//
// Invariant C1: NEVER merge remote pages incrementally with the full remote DVV
// (doing so would treat keys on pages 2..K whose dots are covered by remote DVV as
// deleted). Instead, SnapshotStaging accumulates all pages of one pinned generation
// (verifying SHA-256 page digests, sequential cursors, canonical key ordering, and
// non-equivocating dots) before LocalReplica.merge_staged_snapshot performs ONE
// single atomic causal merge verified against expected_local_generation.
module syncdata

import base.errors
import inspect
import memory
import security.primitives
import syncdata.clock
import syncdata.merkle

const snapshot_page_header_bytes = 132
const snapshot_page_digest_prefix = 'SSP1-DIGEST-V1'
const snapshot_hdr_commit_prefix = 'SSP1-SNAP-HDR1'
const snapshot_ent_commit_prefix = 'SSP1-SNAP-ENT1'
const snapshot_hex_digits = '0123456789abcdef'
const min_snapshot_page_bytes = 256

// PageLimits bounds deterministic paginated snapshot export (zero hidden defaults).
// max_bytes bounds the total encoded wire page size (header + domain + body).
pub struct PageLimits {
pub:
	max_records int
	max_bytes   int
}

// validate verifies strictly positive max_records and minimum total-frame max_bytes ceiling.
pub fn (l PageLimits) validate() ! {
	if l.max_records <= 0 || l.max_records > max_i32 || l.max_bytes < min_snapshot_page_bytes
		|| l.max_bytes > max_i32 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid snapshot page limits')
	}
}

// SnapshotDecodeLimits bounds SnapshotStaging decoding and accumulation (zero hidden defaults).
// max_page_bytes bounds the total encoded wire page size (header + domain + body).
pub struct SnapshotDecodeLimits {
pub:
	max_keys         int
	max_replicas     int
	max_counter      u64
	max_pending_dots int
	max_siblings     int
	max_key_bytes    int
	max_value_bytes  int
	max_page_bytes   int
}

// validate verifies all SnapshotDecodeLimits ceilings are strictly positive and wire-representable.
pub fn (l SnapshotDecodeLimits) validate() ! {
	if l.max_keys <= 0 || l.max_keys > max_i32 || l.max_replicas <= 0
		|| l.max_replicas > max_i32 || l.max_counter == 0 || l.max_pending_dots <= 0
		|| l.max_pending_dots > max_i32 || l.max_siblings <= 0 || l.max_siblings > max_i32
		|| l.max_key_bytes <= 0 || l.max_key_bytes > max_i32 || l.max_value_bytes <= 0
		|| l.max_value_bytes > max_i32 || l.max_page_bytes < min_snapshot_page_bytes
		|| l.max_page_bytes > max_i32 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid snapshot decode limits')
	}
}

// snapshot_decode_limits constructs SnapshotDecodeLimits matching r's configured ceilings
// and the caller-supplied max_page_bytes bound.
pub fn (r &LocalReplica) snapshot_decode_limits(max_page_bytes int) !SnapshotDecodeLimits {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	lim := SnapshotDecodeLimits{
		max_keys:         r.max_keys_val
		max_replicas:     r.max_replicas_val
		max_counter:      r.max_counter_val
		max_pending_dots: r.max_pending_val
		max_siblings:     r.max_siblings_val
		max_key_bytes:    r.max_key_bytes_val
		max_value_bytes:  r.max_value_bytes_val
		max_page_bytes:   max_page_bytes
	}
	lim.validate()!
	return lim
}

fn write_u16_le_snap(mut dst []u8, off int, v u16) {
	dst[off] = u8(v & u16(0xff))
	dst[off + 1] = u8((v >> 8) & u16(0xff))
}

fn read_u16_le_snap(src []u8, off int) u16 {
	return u16(src[off]) | (u16(src[off + 1]) << 8)
}

fn digest_from_raw32_snap(src []u8, off int) !inspect.Digest {
	mut hex_buf := []u8{len: 64, cap: 64}
	for i in 0 .. 32 {
		b := src[off + i]
		hex_buf[i * 2] = snapshot_hex_digits[b >> 4]
		hex_buf[i * 2 + 1] = snapshot_hex_digits[b & 0x0f]
	}
	hex_str := hex_buf.bytestr()
	unsafe { hex_buf.free() }
	d := inspect.digest_from_hex(hex_str) or {
		unsafe { hex_str.free() }
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid snapshot page digest bytes')
	}
	unsafe { hex_str.free() }
	return d
}

fn fill_snapshot_page_prefix(mut dst []u8, origin clock.ReplicaId, schema u32, mode ConflictMode, is_last bool, domain_len int, generation u64, epoch u64, cursor u64, next_cursor u64, total_entries u64, record_count u32, body_len u32, snap_digest inspect.Digest) {
	dst[0] = `S`
	dst[1] = `S`
	dst[2] = `P`
	dst[3] = `1`
	write_u64_le(mut dst, 4, origin.value())
	write_u32_le(mut dst, 12, schema)
	dst[16] = u8(mode)
	dst[17] = if is_last { u8(1) } else { u8(0) }
	write_u16_le_snap(mut dst, 18, u16(domain_len))
	write_u64_le(mut dst, 20, generation)
	write_u64_le(mut dst, 28, epoch)
	write_u64_le(mut dst, 36, cursor)
	write_u64_le(mut dst, 44, next_cursor)
	write_u64_le(mut dst, 52, total_entries)
	write_u32_le(mut dst, 60, record_count)
	write_u32_le(mut dst, 64, body_len)
	sdb := snap_digest.bytes()
	for i in 0 .. 32 {
		dst[68 + i] = sdb[i]
	}
}

fn compute_snapshot_page_digest(origin clock.ReplicaId, schema u32, mode ConflictMode, is_last bool, domain string, generation u64, epoch u64, cursor u64, next_cursor u64, total_entries u64, record_count u32, snap_digest inspect.Digest, body []u8) inspect.Digest {
	pfx_len := snapshot_page_digest_prefix.len
	total := pfx_len + 100 + domain.len + body.len
	mut buf := []u8{len: total, cap: total}
	for i in 0 .. pfx_len {
		buf[i] = snapshot_page_digest_prefix[i]
	}
	mut hdr := unsafe { buf[pfx_len..pfx_len + 100] }
	fill_snapshot_page_prefix(mut hdr, origin, schema, mode, is_last, domain.len, generation,
		epoch, cursor, next_cursor, total_entries, record_count, u32(body.len), snap_digest)
	mut pos := pfx_len + 100
	for i in 0 .. domain.len {
		buf[pos + i] = domain[i]
	}
	pos += domain.len
	for i in 0 .. body.len {
		buf[pos + i] = body[i]
	}
	d := primitives.sha256(buf)
	unsafe { buf.free() }
	return d
}

fn snapshot_commit_header(origin clock.ReplicaId, schema u32, mode ConflictMode, domain string, generation u64, epoch u64, total_entries u64, vv &clock.VectorClock, dvv &clock.DottedVersionVector, has_gc bool, gc_h &clock.VectorClock) !inspect.Digest {
	vv_sz := vv.encoded_size()
	dvv_sz := dvv.encoded_size()
	gc_sz := if has_gc { gc_h.encoded_size() } else { 0 }
	if vv_sz <= 0 || dvv_sz <= 0 || (has_gc && gc_sz <= 0) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid snapshot clock size for commitment')
	}
	pfx_len := snapshot_hdr_commit_prefix.len
	total := pfx_len + 53 + domain.len + vv_sz + dvv_sz + gc_sz
	mut buf := []u8{len: total, cap: total}
	defer {
		if buf.cap > 0 {
			unsafe { buf.free() }
		}
	}
	for i in 0 .. pfx_len {
		buf[i] = snapshot_hdr_commit_prefix[i]
	}
	mut pos := pfx_len
	write_u64_le(mut buf, pos, origin.value())
	write_u32_le(mut buf, pos + 8, schema)
	buf[pos + 12] = u8(mode)
	write_u16_le_snap(mut buf, pos + 13, u16(domain.len))
	buf[pos + 15] = if has_gc { u8(1) } else { u8(0) }
	write_u64_le(mut buf, pos + 16, generation)
	write_u64_le(mut buf, pos + 24, epoch)
	write_u64_le(mut buf, pos + 32, total_entries)
	write_u32_le(mut buf, pos + 40, u32(vv_sz))
	write_u32_le(mut buf, pos + 44, u32(dvv_sz))
	write_u32_le(mut buf, pos + 48, u32(gc_sz))
	buf[pos + 52] = 0
	pos += 53
	for i in 0 .. domain.len {
		buf[pos + i] = domain[i]
	}
	pos += domain.len
	mut vv_sl := unsafe { buf[pos..pos + vv_sz] }
	_ = vv.encode_into(mut vv_sl) or { return map_clock_err(err) }
	pos += vv_sz
	mut dvv_sl := unsafe { buf[pos..pos + dvv_sz] }
	_ = dvv.encode_into(mut dvv_sl) or { return map_clock_err(err) }
	pos += dvv_sz
	if has_gc {
		mut gc_sl := unsafe { buf[pos..pos + gc_sz] }
		_ = gc_h.encode_into(mut gc_sl) or { return map_clock_err(err) }
	}
	return primitives.sha256(buf)
}

fn snapshot_commit_entry(prev inspect.Digest, entry_index u64, e &ReplicaEntry, mode ConflictMode) !inspect.Digest {
	esz := entry_encoded_size(e, mode)!
	pfx_len := snapshot_ent_commit_prefix.len
	total := pfx_len + 40 + esz
	mut buf := []u8{len: total, cap: total}
	defer {
		if buf.cap > 0 {
			unsafe { buf.free() }
		}
	}
	for i in 0 .. pfx_len {
		buf[i] = snapshot_ent_commit_prefix[i]
	}
	pb := prev.bytes()
	for i in 0 .. 32 {
		buf[pfx_len + i] = pb[i]
	}
	write_u64_le(mut buf, pfx_len + 32, entry_index)
	_ = encode_replica_entry_into(e, mode, mut buf, pfx_len + 40)!
	return primitives.sha256(buf)
}

fn commit_snapshot_entries(prev inspect.Digest, start_index u64, entries []ReplicaEntry, mode ConflictMode) !inspect.Digest {
	mut acc := prev
	for i in 0 .. entries.len {
		acc = snapshot_commit_entry(acc, start_index + u64(i), &entries[i], mode)!
	}
	return acc
}

fn compute_full_snapshot_digest(origin clock.ReplicaId, schema u32, mode ConflictMode, domain string, generation u64, epoch u64, entries []ReplicaEntry, vv &clock.VectorClock, dvv &clock.DottedVersionVector, has_gc bool, gc_h &clock.VectorClock) !inspect.Digest {
	hdr := snapshot_commit_header(origin, schema, mode, domain, generation, epoch, u64(entries.len),
		vv, dvv, has_gc, gc_h)!
	return commit_snapshot_entries(hdr, 0, entries, mode)
}

fn validate_snapshot_clock_invariants(vv &clock.VectorClock, dvv &clock.DottedVersionVector, has_gc bool, gc_h &clock.VectorClock) ! {
	vv_len := vv.len()
	if vv_len != dvv.replica_count() {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot version vector disagrees with dvv contiguous base')
	}
	if vv_len > 0 {
		mut vv_entries := []clock.VectorClockEntry{len: vv_len, cap: vv_len}
		defer {
			if vv_entries.cap > 0 {
				unsafe { vv_entries.free() }
			}
		}
		_ = vv.entries_copy_into(mut vv_entries) or { return map_clock_err(err) }
		for e in vv_entries {
			if e.counter != dvv.contiguous_counter(e.replica_id) {
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot version vector disagrees with dvv contiguous counter')
			}
		}
	}
	if has_gc {
		dom := vv.dominates(gc_h) or { return map_clock_err(err) }
		if !dom {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot version vector does not dominate gc_horizon')
		}
		gc_len := gc_h.len()
		if gc_len > 0 {
			mut gc_entries := []clock.VectorClockEntry{len: gc_len, cap: gc_len}
			defer {
				if gc_entries.cap > 0 {
					unsafe { gc_entries.free() }
				}
			}
			_ = gc_h.entries_copy_into(mut gc_entries) or { return map_clock_err(err) }
			for e in gc_entries {
				if e.counter > dvv.contiguous_counter(e.replica_id) {
					return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot gc_horizon exceeds dvv contiguous counter')
				}
			}
		}
	}
}

fn entry_encoded_size(e &ReplicaEntry, mode ConflictMode) !int {
	mut total := u64(8) + u64(e.key.len)
	for s in e.mv.siblings {
		sib_sz := u64(49) + u64(s.value.len)
		total = memory.checked_add_u64(total, sib_sz) or {
			errors.destroy_error(err)
			return errors.new_literal(err_overflow, .invalid_input, 'snapshot entry size overflow')
		}
	}
	if mode == .lww_hybrid_clock {
		lww_extra := if !e.lww.has_entry {
			u64(1)
		} else if e.lww.tombstone {
			u64(25)
		} else {
			u64(25) + u64(e.lww.val.len)
		}
		total = memory.checked_add_u64(total, lww_extra) or {
			errors.destroy_error(err)
			return errors.new_literal(err_overflow, .invalid_input, 'snapshot lww entry size overflow')
		}
	}
	if total > u64(max_int) {
		return errors.new_literal(err_overflow, .invalid_input, 'snapshot entry size exceeds int')
	}
	return int(total)
}

fn encode_replica_entry_into(e &ReplicaEntry, mode ConflictMode, mut dst []u8, start int) !int {
	mut pos := start
	write_u32_le(mut dst, pos, u32(e.key.len))
	pos += 4
	for i in 0 .. e.key.len {
		dst[pos + i] = e.key[i]
	}
	pos += e.key.len
	write_u32_le(mut dst, pos, u32(e.mv.siblings.len))
	pos += 4
	for s in e.mv.siblings {
		write_u64_le(mut dst, pos, s.origin.value())
		write_u64_le(mut dst, pos + 8, s.dot.replica_id().value())
		write_u64_le(mut dst, pos + 16, s.dot.counter())
		mut hlc_slice := unsafe { dst[pos + 24..pos + 44] }
		_ = s.hlc.encode_into(mut hlc_slice) or { return map_clock_err(err) }
		dst[pos + 44] = if s.is_tombstone { u8(1) } else { u8(0) }
		write_u32_le(mut dst, pos + 45, u32(s.value.len))
		pos += 49
		for i in 0 .. s.value.len {
			dst[pos + i] = s.value[i]
		}
		pos += s.value.len
	}
	if mode == .lww_hybrid_clock {
		if !e.lww.has_entry {
			dst[pos] = 0
			pos++
		} else if e.lww.tombstone {
			dst[pos] = 2
			mut ts_slice := unsafe { dst[pos + 1..pos + 21] }
			_ = e.lww.ts.encode_into(mut ts_slice) or { return map_clock_err(err) }
			write_u32_le(mut dst, pos + 21, u32(0))
			pos += 25
		} else {
			dst[pos] = 1
			mut ts_slice := unsafe { dst[pos + 1..pos + 21] }
			_ = e.lww.ts.encode_into(mut ts_slice) or { return map_clock_err(err) }
			write_u32_le(mut dst, pos + 21, u32(e.lww.val.len))
			pos += 25
			for i in 0 .. e.lww.val.len {
				dst[pos + i] = e.lww.val[i]
			}
			pos += e.lww.val.len
		}
	}
	return pos
}

// SnapshotPageView is a zero-allocation borrowed view of one SnapshotPage.
pub struct SnapshotPageView {
pub:
	generation       u64
	membership_epoch u64
	cursor           u64
	next_cursor      u64
	total_entries    u64
	record_count     u32
	is_last          bool
	snapshot_digest  inspect.Digest
	digest           inspect.Digest
	body             []u8
}

// SnapshotPage is an owned, SHA-256 integrity-checked, wire-serializable page exported
// from an immutable PinnedSnapshot. Every page commits to the full pinned snapshot's
// snapshot_digest so pages from distinct incarnations cannot be mixed.
// Single owner; call destroy() idempotently under -gc none.
pub struct SnapshotPage {
	origin_val           clock.ReplicaId
	schema_val           u32
	conflict_mode_val    ConflictMode
	generation_val       u64
	membership_epoch_val u64
	cursor_val           u64
	next_cursor_val      u64
	total_entries_val    u64
	record_count_val     u32
	is_last_val          bool
	snapshot_digest_val  inspect.Digest
	digest_val           inspect.Digest
	initialized          bool
mut:
	domain string
	body   []u8
}

// is_valid reports whether p is initialized with valid header metadata and digests.
pub fn (p &SnapshotPage) is_valid() bool {
	return p.initialized && p.origin_val.is_valid() && p.schema_val != 0
		&& p.conflict_mode_val != .unset && p.generation_val != 0
		&& p.membership_epoch_val != 0 && p.domain != '' && p.snapshot_digest_val.is_valid()
		&& p.digest_val.is_valid()
}

// origin returns the exporting ReplicaId of p.
pub fn (p &SnapshotPage) origin() clock.ReplicaId {
	return p.origin_val
}

// schema_version returns the schema version bound to p.
pub fn (p &SnapshotPage) schema_version() u32 {
	return p.schema_val
}

// domain_tag returns a borrowed view of p's domain separation tag.
pub fn (p &SnapshotPage) domain_tag() string {
	return p.domain
}

// conflict_mode returns the ConflictMode bound to p.
pub fn (p &SnapshotPage) conflict_mode() ConflictMode {
	return p.conflict_mode_val
}

// generation returns the pinned source mutation generation of p.
pub fn (p &SnapshotPage) generation() u64 {
	return p.generation_val
}

// membership_epoch returns the pinned membership epoch of p.
pub fn (p &SnapshotPage) membership_epoch() u64 {
	return p.membership_epoch_val
}

// cursor returns the inclusive starting entry offset of p.
pub fn (p &SnapshotPage) cursor() u64 {
	return p.cursor_val
}

// next_cursor returns the exclusive ending entry offset (cursor for the next page).
pub fn (p &SnapshotPage) next_cursor() u64 {
	return p.next_cursor_val
}

// total_entries returns the total entry count of the pinned source snapshot.
pub fn (p &SnapshotPage) total_entries() u64 {
	return p.total_entries_val
}

// record_count returns the number of entry records carried in p's body.
pub fn (p &SnapshotPage) record_count() u32 {
	return p.record_count_val
}

// is_last reports whether p is the final page covering total_entries.
pub fn (p &SnapshotPage) is_last() bool {
	return p.is_last_val
}

// snapshot_digest returns the SHA-256 commitment binding p to one unique PinnedSnapshot.
pub fn (p &SnapshotPage) snapshot_digest() inspect.Digest {
	return p.snapshot_digest_val
}

// digest returns the SHA-256 integrity digest covering p's header, domain, and body.
pub fn (p &SnapshotPage) digest() inspect.Digest {
	return p.digest_val
}

// view returns a zero-allocation borrowed SnapshotPageView of p.
pub fn (p &SnapshotPage) view() !SnapshotPageView {
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized snapshot page')
	}
	return SnapshotPageView{
		generation:       p.generation_val
		membership_epoch: p.membership_epoch_val
		cursor:           p.cursor_val
		next_cursor:      p.next_cursor_val
		total_entries:    p.total_entries_val
		record_count:     p.record_count_val
		is_last:          p.is_last_val
		snapshot_digest:  p.snapshot_digest_val
		digest:           p.digest_val
		body:             p.body
	}
}

// verify_digest recomputes and verifies p's SHA-256 integrity digest over its header, domain, and body.
pub fn (p &SnapshotPage) verify_digest() ! {
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized snapshot page')
	}
	expected := compute_snapshot_page_digest(p.origin_val, p.schema_val, p.conflict_mode_val,
		p.is_last_val, p.domain, p.generation_val, p.membership_epoch_val, p.cursor_val,
		p.next_cursor_val, p.total_entries_val, p.record_count_val, p.snapshot_digest_val,
		p.body)
	if !expected.equal(p.digest_val) {
		return errors.new_literal(err_digest_mismatch, .corrupt, 'snapshot page digest verification failed')
	}
}

// encoded_size returns the canonical binary wire size of p (0 if uninitialized or overflow).
pub fn (p &SnapshotPage) encoded_size() int {
	if !p.is_valid() {
		return 0
	}
	t1 := memory.checked_add_u64(u64(snapshot_page_header_bytes), u64(p.domain.len)) or {
		errors.destroy_error(err)
		return 0
	}
	total := memory.checked_add_u64(t1, u64(p.body.len)) or {
		errors.destroy_error(err)
		return 0
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes p into dst in canonical binary format without mutating dst on error.
pub fn (p &SnapshotPage) encode_into(mut dst []u8) !int {
	if !p.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized snapshot page')
	}
	sz := p.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for snapshot page')
	}
	fill_snapshot_page_prefix(mut dst, p.origin_val, p.schema_val, p.conflict_mode_val,
		p.is_last_val, p.domain.len, p.generation_val, p.membership_epoch_val, p.cursor_val,
		p.next_cursor_val, p.total_entries_val, p.record_count_val, u32(p.body.len),
		p.snapshot_digest_val)
	db := p.digest_val.bytes()
	for i in 0 .. 32 {
		dst[100 + i] = db[i]
	}
	mut pos := snapshot_page_header_bytes
	for i in 0 .. p.domain.len {
		dst[pos + i] = p.domain[i]
	}
	pos += p.domain.len
	for i in 0 .. p.body.len {
		dst[pos + i] = p.body[i]
	}
	return sz
}

// decode_snapshot_page validates and decodes a canonical binary SnapshotPage, enforcing
// total wire frame ceiling max_page_bytes, header invariants, and SHA-256 integrity digest.
pub fn decode_snapshot_page(raw []u8, max_page_bytes int) !SnapshotPage {
	if max_page_bytes < min_snapshot_page_bytes || max_page_bytes > max_i32 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid max_page_bytes')
	}
	if raw.len > max_page_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot page exceeds max_page_bytes')
	}
	if raw.len < snapshot_page_header_bytes {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated snapshot page')
	}
	if raw[0] != `S` || raw[1] != `S` || raw[2] != `P` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid snapshot page magic')
	}
	orig_u64 := read_u64_le(raw, 4)
	origin := clock.new_replica_id(orig_u64) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid origin in snapshot page')
	}
	schema := read_u32_le(raw, 12)
	mode_b := raw[16]
	flags := raw[17]
	dom_len := int(read_u16_le_snap(raw, 18))
	generation := read_u64_le(raw, 20)
	epoch := read_u64_le(raw, 28)
	cursor := read_u64_le(raw, 36)
	next_cursor := read_u64_le(raw, 44)
	total_entries := read_u64_le(raw, 52)
	rec_cnt := read_u32_le(raw, 60)
	body_len_u32 := read_u32_le(raw, 64)
	if schema == 0 || flags > 1 || dom_len == 0 || dom_len > merkle.max_domain_tag_bytes
		|| generation == 0 || epoch == 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid snapshot page header fields')
	}
	mode := match mode_b {
		1 { ConflictMode.multi_value_explicit }
		2 { ConflictMode.lww_hybrid_clock }
		else {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid conflict_mode in snapshot page')
		}
	}
	is_last := flags == 1
	if cursor > next_cursor || next_cursor > total_entries || next_cursor - cursor != u64(rec_cnt)
		|| is_last != (next_cursor == total_entries) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'inconsistent cursor bounds in snapshot page')
	}
	if total_entries > 0 && rec_cnt == 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-empty snapshot page carries zero records')
	}
	remaining := raw.len - snapshot_page_header_bytes
	if remaining < dom_len || u64(remaining - dom_len) != u64(body_len_u32) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot page length mismatch')
	}
	body_len := int(body_len_u32)
	snap_dig := digest_from_raw32_snap(raw, 68)!
	dig := digest_from_raw32_snap(raw, 100)!
	mut dom_buf := []u8{len: dom_len, cap: dom_len}
	for i in 0 .. dom_len {
		dom_buf[i] = raw[snapshot_page_header_bytes + i]
	}
	domain := dom_buf.bytestr()
	unsafe { dom_buf.free() }
	body_start := snapshot_page_header_bytes + dom_len
	body := clone_bytes(raw[body_start..body_start + body_len])
	expected := compute_snapshot_page_digest(origin, schema, mode, is_last, domain, generation,
		epoch, cursor, next_cursor, total_entries, rec_cnt, snap_dig, body)
	if !expected.equal(dig) {
		unsafe { domain.free() }
		if body.cap > 0 {
			unsafe { body.free() }
		}
		return errors.new_literal(err_digest_mismatch, .corrupt, 'snapshot page digest verification failed')
	}
	return SnapshotPage{
		origin_val:           origin
		schema_val:           schema
		conflict_mode_val:    mode
		generation_val:       generation
		membership_epoch_val: epoch
		cursor_val:           cursor
		next_cursor_val:      next_cursor
		total_entries_val:    total_entries
		record_count_val:     rec_cnt
		is_last_val:          is_last
		snapshot_digest_val:  snap_dig
		digest_val:           dig
		initialized:          true
		domain:               domain
		body:                 body
	}
}

// destroy frees p's owned domain and body buffers idempotently under -gc none.
pub fn (mut p SnapshotPage) destroy() {
	if !p.initialized {
		return
	}
	if p.body.cap > 0 {
		unsafe { p.body.free() }
	}
	unsafe { p.domain.free() }
	p = SnapshotPage{}
}

// PinnedSnapshot is an immutable owned snapshot of a LocalReplica pinned at a specific
// mutation generation and membership_epoch, bound to a canonical SHA-256 snapshot_digest.
// Concurrent writes, deletes, or tombstone GC on the source LocalReplica never affect a pinned snapshot.
// Single owner; call destroy() idempotently under -gc none.
pub struct PinnedSnapshot {
	origin_val           clock.ReplicaId
	schema_val           u32
	conflict_mode_val    ConflictMode
	generation_val       u64
	membership_epoch_val u64
	delta_seq_val        u64
	snapshot_digest_val  inspect.Digest
	initialized          bool
mut:
	domain         string
	vv             clock.VectorClock
	dvv            clock.DottedVersionVector
	gc_horizon_val clock.VectorClock
	has_gc         bool
	entries        []ReplicaEntry
}

// pin_snapshot captures an immutable owned snapshot of r at r's current mutation generation
// and membership epoch with a snapshot-wide SHA-256 commitment for deterministic paginated export.
pub fn (r &LocalReplica) pin_snapshot() !PinnedSnapshot {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	snap_dig := compute_full_snapshot_digest(r.id_val, r.schema_val, r.conflict_mode_val,
		r.domain_owned, r.generation_val, r.membership_epoch_val, r.entries, &r.vv, &r.dvv,
		r.has_gc, &r.gc_horizon_val)!
	mut ok := false
	mut vv := r.vv.clone() or { return map_clock_err(err) }
	defer {
		if !ok {
			vv.destroy()
		}
	}
	mut dvv := r.dvv.clone() or { return map_clock_err(err) }
	defer {
		if !ok {
			dvv.destroy()
		}
	}
	mut gc_h := r.gc_horizon_val.clone() or { return map_clock_err(err) }
	defer {
		if !ok {
			gc_h.destroy()
		}
	}
	mut entries := lr_clone_entries(r.entries)!
	defer {
		if !ok {
			lr_free_entries(mut entries)
		}
	}
	domain := clone_string(r.domain_owned)
	ok = true
	return PinnedSnapshot{
		origin_val:           r.id_val
		schema_val:           r.schema_val
		conflict_mode_val:    r.conflict_mode_val
		generation_val:       r.generation_val
		membership_epoch_val: r.membership_epoch_val
		delta_seq_val:        if r.has_delta_buf { r.delta_buf.head_seq_val } else { u64(0) }
		snapshot_digest_val:  snap_dig
		initialized:          true
		domain:               domain
		vv:                   vv
		dvv:                  dvv
		gc_horizon_val:       gc_h
		has_gc:               r.has_gc
		entries:              entries
	}
}

// is_valid reports whether s is initialized and not destroyed.
pub fn (s &PinnedSnapshot) is_valid() bool {
	return s.initialized && s.snapshot_digest_val.is_valid()
}

// snapshot_digest returns the SHA-256 commitment covering s's metadata, causal context, and entries.
pub fn (s &PinnedSnapshot) snapshot_digest() inspect.Digest {
	return s.snapshot_digest_val
}

// origin returns the ReplicaId that produced s.
pub fn (s &PinnedSnapshot) origin() clock.ReplicaId {
	return s.origin_val
}

// schema_version returns the schema version pinned in s.
pub fn (s &PinnedSnapshot) schema_version() u32 {
	return s.schema_val
}

// domain_tag returns a borrowed view of s's domain tag.
pub fn (s &PinnedSnapshot) domain_tag() string {
	return s.domain
}

// conflict_mode returns the ConflictMode pinned in s.
pub fn (s &PinnedSnapshot) conflict_mode() ConflictMode {
	return s.conflict_mode_val
}

// generation returns the exact source mutation generation pinned in s.
pub fn (s &PinnedSnapshot) generation() u64 {
	return s.generation_val
}

// membership_epoch returns the membership epoch pinned in s.
pub fn (s &PinnedSnapshot) membership_epoch() u64 {
	return s.membership_epoch_val
}

// delta_seq returns the local delta-interval head_seq captured when s was pinned
// (0 when delta-interval tracking was disabled or empty at pin time).
pub fn (s &PinnedSnapshot) delta_seq() u64 {
	return s.delta_seq_val
}

// entry_count returns the number of canonical sorted entries pinned in s.
pub fn (s &PinnedSnapshot) entry_count() int {
	return s.entries.len
}

// has_gc_horizon reports whether s pinned a tombstone GC horizon.
pub fn (s &PinnedSnapshot) has_gc_horizon() bool {
	return s.initialized && s.has_gc
}

// version_vector returns a borrowed view of s's pinned VersionVector.
pub fn (s &PinnedSnapshot) version_vector() &clock.VectorClock {
	return &s.vv
}

// gc_horizon returns a borrowed view of s's pinned GC horizon VectorClock.
pub fn (s &PinnedSnapshot) gc_horizon() &clock.VectorClock {
	return &s.gc_horizon_val
}

// min_page_bytes returns the minimum total wire frame PageLimits.max_bytes required to
// export every page of s (covering frame header, domain, page-0 causal context + entry 0,
// and the largest single entry in s).
pub fn (s &PinnedSnapshot) min_page_bytes() !int {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pinned snapshot')
	}
	frame_overhead := u64(snapshot_page_header_bytes) + u64(s.domain.len)
	vv_sz := s.vv.encoded_size()
	dvv_sz := s.dvv.encoded_size()
	gc_sz := if s.has_gc { s.gc_horizon_val.encoded_size() } else { 0 }
	if vv_sz <= 0 || dvv_sz <= 0 || (s.has_gc && gc_sz <= 0) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid pinned snapshot clock size')
	}
	ctx_bytes := u64(13) + u64(vv_sz) + u64(dvv_sz) + u64(gc_sz)
	mut req := frame_overhead + ctx_bytes
	if s.entries.len > 0 {
		e0 := entry_encoded_size(&s.entries[0], s.conflict_mode_val)!
		req = memory.checked_add_u64(req, u64(e0)) or {
			errors.destroy_error(err)
			return errors.new_literal(err_overflow, .invalid_input, 'snapshot min_page_bytes overflow')
		}
		for i in 1 .. s.entries.len {
			ei := entry_encoded_size(&s.entries[i], s.conflict_mode_val)!
			cand := memory.checked_add_u64(frame_overhead, u64(ei)) or {
				errors.destroy_error(err)
				return errors.new_literal(err_overflow, .invalid_input, 'snapshot min_page_bytes overflow')
			}
			if cand > req {
				req = cand
			}
		}
	}
	if req < u64(min_snapshot_page_bytes) {
		req = u64(min_snapshot_page_bytes)
	}
	if req > u64(max_i32) {
		return errors.new_literal(err_overflow, .invalid_input, 'snapshot min_page_bytes exceeds i32')
	}
	return int(req)
}

// export_page exports one deterministic canonical SnapshotPage starting at entry offset
// cursor under limits (limits.max_bytes bounds the total encoded wire frame size).
// Page 0 (cursor == 0) includes the pinned causal context (vv, dvv, has_gc, gc_horizon).
// Fails closed if cursor is out of range or limits.max_bytes cannot fit the frame header,
// domain, required causal context, and first record.
pub fn (s &PinnedSnapshot) export_page(cursor u64, limits PageLimits) !SnapshotPage {
	if !s.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized pinned snapshot')
	}
	limits.validate()!
	total_u64 := u64(s.entries.len)
	if total_u64 == 0 {
		if cursor != 0 {
			return errors.new_literal(err_invalid_input, .invalid_input, 'snapshot cursor out of range for empty snapshot')
		}
	} else if cursor >= total_u64 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'snapshot cursor past end of snapshot')
	}

	frame_overhead := snapshot_page_header_bytes + s.domain.len
	if frame_overhead > limits.max_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot page header exceeds max_bytes')
	}
	body_budget := limits.max_bytes - frame_overhead

	mut header_bytes := 0
	mut vv_sz := 0
	mut dvv_sz := 0
	mut gc_sz := 0
	if cursor == 0 {
		vv_sz = s.vv.encoded_size()
		dvv_sz = s.dvv.encoded_size()
		gc_sz = if s.has_gc { s.gc_horizon_val.encoded_size() } else { 0 }
		if vv_sz <= 0 || dvv_sz <= 0 || (s.has_gc && gc_sz <= 0) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid pinned snapshot clock size')
		}
		h_u64 := u64(13) + u64(vv_sz) + u64(dvv_sz) + u64(gc_sz)
		if h_u64 > u64(body_budget) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot causal context exceeds page max_bytes')
		}
		header_bytes = int(h_u64)
	}

	start_idx := int(cursor)
	mut used := header_bytes
	mut count := 0
	for start_idx + count < s.entries.len && count < limits.max_records {
		esz := entry_encoded_size(&s.entries[start_idx + count], s.conflict_mode_val)!
		if esz > body_budget - used {
			if count == 0 {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot entry exceeds page max_bytes')
			}
			break
		}
		used += esz
		count++
	}

	mut body := if used > 0 { []u8{len: used, cap: used} } else { []u8{} }
	mut ok := false
	defer {
		if !ok && body.cap > 0 {
			unsafe { body.free() }
		}
	}
	mut pos := 0
	if cursor == 0 {
		write_u32_le(mut body, 0, u32(vv_sz))
		write_u32_le(mut body, 4, u32(dvv_sz))
		body[8] = if s.has_gc { u8(1) } else { u8(0) }
		write_u32_le(mut body, 9, u32(gc_sz))
		pos = 13
		mut vv_sl := unsafe { body[pos..pos + vv_sz] }
		_ = s.vv.encode_into(mut vv_sl) or { return map_clock_err(err) }
		pos += vv_sz
		mut dvv_sl := unsafe { body[pos..pos + dvv_sz] }
		_ = s.dvv.encode_into(mut dvv_sl) or { return map_clock_err(err) }
		pos += dvv_sz
		if s.has_gc {
			mut gc_sl := unsafe { body[pos..pos + gc_sz] }
			_ = s.gc_horizon_val.encode_into(mut gc_sl) or { return map_clock_err(err) }
			pos += gc_sz
		}
	}
	for i in 0 .. count {
		pos = encode_replica_entry_into(&s.entries[start_idx + i], s.conflict_mode_val, mut
			body, pos)!
	}

	next_cursor := cursor + u64(count)
	is_last := next_cursor == total_u64
	dig := compute_snapshot_page_digest(s.origin_val, s.schema_val, s.conflict_mode_val,
		is_last, s.domain, s.generation_val, s.membership_epoch_val, cursor, next_cursor,
		total_u64, u32(count), s.snapshot_digest_val, body)
	dom_copy := clone_string(s.domain)
	ok = true
	return SnapshotPage{
		origin_val:           s.origin_val
		schema_val:           s.schema_val
		conflict_mode_val:    s.conflict_mode_val
		generation_val:       s.generation_val
		membership_epoch_val: s.membership_epoch_val
		cursor_val:           cursor
		next_cursor_val:      next_cursor
		total_entries_val:    total_u64
		record_count_val:     u32(count)
		is_last_val:          is_last
		snapshot_digest_val:  s.snapshot_digest_val
		digest_val:           dig
		initialized:          true
		domain:               dom_copy
		body:                 body
	}
}

// destroy frees s's owned entries, clocks, and domain string idempotently under -gc none.
pub fn (mut s PinnedSnapshot) destroy() {
	if !s.initialized {
		return
	}
	lr_free_entries(mut s.entries)
	s.vv.destroy()
	s.dvv.destroy()
	s.gc_horizon_val.destroy()
	unsafe { s.domain.free() }
	s = PinnedSnapshot{}
}

// SnapshotStaging accumulates every page of one pinned remote snapshot before
// LocalReplica.merge_staged_snapshot performs ONE single atomic causal merge (C1).
// Single owner; call destroy() idempotently under -gc none.
pub struct SnapshotStaging {
	limits      SnapshotDecodeLimits
	initialized bool
mut:
	header_received      bool
	complete             bool
	origin_val           clock.ReplicaId
	schema_val           u32
	conflict_mode_val    ConflictMode
	generation_val       u64
	membership_epoch_val u64
	total_entries_val    u64
	expected_cursor_val  u64
	pages_cnt            int
	snapshot_digest_val  inspect.Digest
	running_commit       inspect.Digest
	domain               string
	vv                   clock.VectorClock
	dvv                  clock.DottedVersionVector
	gc_horizon_val       clock.VectorClock
	has_gc               bool
	entries              []ReplicaEntry
	staged_len           int
}

// new_snapshot_staging constructs an empty SnapshotStaging bounded by limits.
pub fn new_snapshot_staging(limits SnapshotDecodeLimits) !SnapshotStaging {
	limits.validate()!
	return SnapshotStaging{
		limits:      limits
		initialized: true
	}
}

// is_initialized reports whether s was constructed validly and not destroyed.
pub fn (s &SnapshotStaging) is_initialized() bool {
	return s.initialized
}

// has_header reports whether page 0 (causal context + metadata) has been staged.
pub fn (s &SnapshotStaging) has_header() bool {
	return s.initialized && s.header_received
}

// is_complete reports whether all pages through is_last have been staged and verified.
pub fn (s &SnapshotStaging) is_complete() bool {
	return s.initialized && s.header_received && s.complete
}

// origin returns the staged remote ReplicaId (invalid before page 0).
pub fn (s &SnapshotStaging) origin() clock.ReplicaId {
	return s.origin_val
}

// schema_version returns the staged schema version (0 before page 0).
pub fn (s &SnapshotStaging) schema_version() u32 {
	return s.schema_val
}

// domain_tag returns a borrowed view of the staged domain tag.
pub fn (s &SnapshotStaging) domain_tag() string {
	return s.domain
}

// conflict_mode returns the staged ConflictMode.
pub fn (s &SnapshotStaging) conflict_mode() ConflictMode {
	return s.conflict_mode_val
}

// generation returns the pinned remote generation staged in s (0 before page 0).
pub fn (s &SnapshotStaging) generation() u64 {
	return s.generation_val
}

// membership_epoch returns the pinned remote membership epoch staged in s (0 before page 0).
pub fn (s &SnapshotStaging) membership_epoch() u64 {
	return s.membership_epoch_val
}

// total_entries returns the expected total entry count of the remote snapshot.
pub fn (s &SnapshotStaging) total_entries() u64 {
	return s.total_entries_val
}

// staged_entries returns the number of entries accumulated so far.
pub fn (s &SnapshotStaging) staged_entries() int {
	return s.staged_len
}

// expected_cursor returns the next cursor offset expected by stage_page.
pub fn (s &SnapshotStaging) expected_cursor() u64 {
	return s.expected_cursor_val
}

// pages_staged returns the number of verified pages accumulated so far.
pub fn (s &SnapshotStaging) pages_staged() int {
	return s.pages_cnt
}

// snapshot_digest returns the SHA-256 snapshot commitment pinned by page 0.
pub fn (s &SnapshotStaging) snapshot_digest() inspect.Digest {
	return s.snapshot_digest_val
}

fn sift_down_dots(mut dots []clock.Dot, start int, end int) {
	mut root := start
	for root * 2 + 1 < end {
		mut child := root * 2 + 1
		if child + 1 < end && dots[child].compare(dots[child + 1]) < 0 {
			child++
		}
		if dots[root].compare(dots[child]) < 0 {
			tmp := dots[root]
			dots[root] = dots[child]
			dots[child] = tmp
			root = child
		} else {
			return
		}
	}
}

fn verify_no_equivocating_dots(existing []ReplicaEntry, existing_len int, added []ReplicaEntry) ! {
	mut total_dots := 0
	for i in 0 .. existing_len {
		total_dots += existing[i].mv.siblings.len
	}
	for i in 0 .. added.len {
		total_dots += added[i].mv.siblings.len
	}
	if total_dots < 2 {
		return
	}
	mut dots := []clock.Dot{len: total_dots, cap: total_dots}
	defer {
		if dots.cap > 0 {
			unsafe { dots.free() }
		}
	}
	mut k := 0
	for i in 0 .. existing_len {
		for s in existing[i].mv.siblings {
			dots[k] = s.dot
			k++
		}
	}
	for i in 0 .. added.len {
		for s in added[i].mv.siblings {
			dots[k] = s.dot
			k++
		}
	}
	mut start := total_dots / 2 - 1
	for start >= 0 {
		sift_down_dots(mut dots, start, total_dots)
		start--
	}
	mut end := total_dots - 1
	for end > 0 {
		tmp := dots[0]
		dots[0] = dots[end]
		dots[end] = tmp
		sift_down_dots(mut dots, 0, end)
		end--
	}
	for i in 1 .. total_dots {
		if dots[i - 1].equal(dots[i]) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'equivocating dot across snapshot entries')
		}
	}
}

fn decode_snapshot_page_entries(body []u8, start_pos int, record_count int, mode ConflictMode, dvv &clock.DottedVersionVector, prev_last_key []u8, limits SnapshotDecodeLimits) ![]ReplicaEntry {
	if record_count == 0 {
		if start_pos != body.len {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'trailing bytes in empty snapshot page body')
		}
		return []ReplicaEntry{}
	}
	min_entry_bytes := if mode == .lww_hybrid_clock { 83 } else { 58 }
	if record_count > (body.len - start_pos) / min_entry_bytes {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot page record_count exceeds remaining bytes')
	}
	mut out := []ReplicaEntry{len: record_count, cap: record_count}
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
	mv_cfg := MvRegisterConfig{
		max_siblings:     limits.max_siblings
		max_value_bytes:  limits.max_value_bytes
		max_replicas:     limits.max_replicas
		max_pending_dots: limits.max_pending_dots
		max_counter:      limits.max_counter
	}
	lww_cfg := LwwRegisterConfig{
		max_value_bytes: limits.max_value_bytes
	}
	mut pos := start_pos
	for i in 0 .. record_count {
		if body.len - pos < 8 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated snapshot entry header')
		}
		klen_u32 := read_u32_le(body, pos)
		pos += 4
		if klen_u32 == 0 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'empty key in snapshot entry')
		}
		if u64(klen_u32) > u64(limits.max_key_bytes) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot entry key exceeds max_key_bytes')
		}
		klen := int(klen_u32)
		if body.len - pos < klen || body.len - pos - klen < 4 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated snapshot entry key')
		}
		key_view := body[pos..pos + klen]
		if i == 0 {
			if prev_last_key.len > 0 && cmp_bytes(prev_last_key, key_view) >= 0 {
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'unsorted key across snapshot page boundary')
			}
		} else if cmp_bytes(out[i - 1].key, key_view) >= 0 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'unsorted or duplicate key in snapshot page')
		}
		pos += klen
		sib_cnt_u32 := read_u32_le(body, pos)
		pos += 4
		if sib_cnt_u32 == 0 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'zero siblings in snapshot entry')
		}
		if mode == .lww_hybrid_clock && sib_cnt_u32 != 1 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'lww snapshot entry must carry exactly one sibling')
		}
		if u64(sib_cnt_u32) > u64(limits.max_siblings) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot entry exceeds max_siblings')
		}
		sib_cnt := int(sib_cnt_u32)
		if sib_cnt > (body.len - pos) / 49 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot sibling_count exceeds remaining bytes')
		}
		mut sibs := []MvSibling{len: sib_cnt, cap: sib_cnt}
		mut sibs_built := 0
		mut sibs_owned := true
		for s_idx in 0 .. sib_cnt {
			if body.len - pos < 49 {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated snapshot sibling')
			}
			e_orig_u64 := read_u64_le(body, pos)
			dot_rep_u64 := read_u64_le(body, pos + 8)
			dot_cnt_u64 := read_u64_le(body, pos + 16)
			hlc := clock.decode_hybrid_timestamp(body[pos + 24..pos + 44]) or {
				errors.destroy_error(err)
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt hlc in snapshot sibling')
			}
			tomb_b := body[pos + 44]
			vlen_u32 := read_u32_le(body, pos + 45)
			pos += 49
			if tomb_b > 1 || (tomb_b == 1 && vlen_u32 != 0) {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid tombstone flag in snapshot sibling')
			}
			if u64(vlen_u32) > u64(limits.max_value_bytes) {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot sibling value exceeds max_value_bytes')
			}
			vlen := int(vlen_u32)
			if body.len - pos < vlen {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated snapshot sibling value')
			}
			e_orig := clock.new_replica_id(e_orig_u64) or {
				errors.destroy_error(err)
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid sibling origin in snapshot')
			}
			dot_rep := clock.new_replica_id(dot_rep_u64) or {
				errors.destroy_error(err)
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid sibling dot replica in snapshot')
			}
			if !e_orig.equal(dot_rep) {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot sibling origin disagrees with dot replica')
			}
			dot := clock.new_dot(dot_rep, dot_cnt_u64) or {
				errors.destroy_error(err)
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid sibling dot in snapshot')
			}
			if !dvv.contains(dot) {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot entry dot not covered by snapshot dvv')
			}
			if s_idx > 0 && sibs[s_idx - 1].dot.compare(dot) >= 0 {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'unsorted or duplicate sibling dot in snapshot')
			}
			val := if tomb_b == 1 { []u8{} } else { clone_bytes(body[pos..pos + vlen]) }
			pos += vlen
			sibs[s_idx] = MvSibling{
				origin:       e_orig
				dot:          dot
				hlc:          hlc
				is_tombstone: tomb_b == 1
				value:        val
			}
			sibs_built++
		}

		mut lww := LwwRegister{
			cfg:         lww_cfg
			initialized: true
		}
		if mode == .lww_hybrid_clock {
			if body.len - pos < 25 {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated lww entry in snapshot')
			}
			lww_flag := body[pos]
			pos++
			if lww_flag != 1 && lww_flag != 2 {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'missing or invalid lww winner in snapshot entry')
			}
			lww_ts := clock.decode_hybrid_timestamp(body[pos..pos + 20]) or {
				errors.destroy_error(err)
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt lww timestamp in snapshot')
			}
			lww_vlen_u32 := read_u32_le(body, pos + 20)
			pos += 24
			if lww_flag == 2 && lww_vlen_u32 != 0 {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-empty lww tombstone value in snapshot')
			}
			if u64(lww_vlen_u32) > u64(limits.max_value_bytes) {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot lww value exceeds max_value_bytes')
			}
			lww_vlen := int(lww_vlen_u32)
			if body.len - pos < lww_vlen {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated lww value in snapshot')
			}
			lww_val := if lww_flag == 1 {
				clone_bytes(body[pos..pos + lww_vlen])
			} else {
				[]u8{}
			}
			pos += lww_vlen
			// Cross-validate canonical LWW state against its single causal MV sibling.
			lww_is_tomb := lww_flag == 2
			if lww_is_tomb != sibs[0].is_tombstone || !lww_ts.equal(sibs[0].hlc)
				|| !bytes_equal(lww_val, sibs[0].value) {
				if lww_val.cap > 0 {
					unsafe { lww_val.free() }
				}
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'contradictory lww and causal sibling in snapshot entry')
			}
			lww = LwwRegister{
				cfg:         lww_cfg
				initialized: true
				has_entry:   true
				tombstone:   lww_is_tomb
				ts:          lww_ts
				val:         lww_val
			}
		}

		mv_ctx := clock.new_dotted_version_vector(clock.DotContextConfig{
			max_replicas:     limits.max_replicas
			max_pending_dots: limits.max_pending_dots
			max_counter:      limits.max_counter
		}) or {
			lww.destroy()
			if sibs_owned {
				for f in 0 .. sibs_built {
					if sibs[f].value.cap > 0 {
						unsafe { sibs[f].value.free() }
					}
				}
				unsafe { sibs.free() }
			}
			return map_clock_err(err)
		}
		sibs_owned = false
		out[i] = ReplicaEntry{
			key: clone_bytes(key_view)
			mv:  MvRegister{
				cfg:         mv_cfg
				initialized: true
				ctx:         mv_ctx
				siblings:    sibs
			}
			lww: lww
		}
		built++
	}
	if pos != body.len {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'trailing bytes in snapshot page body')
	}
	ok = true
	return out
}

@[heap]
struct StageHeaderScratch {
mut:
	tmp_vv       clock.VectorClock
	tmp_dvv      clock.DottedVersionVector
	tmp_gc       clock.VectorClock
	page_entries []ReplicaEntry
	ok           bool
}

// stage_page verifies total wire frame bounds, page SHA-256 integrity digest, snapshot-wide
// commitment (snapshot_digest), metadata consistency (generation, membership_epoch, schema,
// domain, conflict_mode, origin), causal clock cross-invariants, strict sequential cursor
// order, canonical key order, and dot coverage, then appends page's records into s
// atomically without mutating any LocalReplica.
pub fn (mut s SnapshotStaging) stage_page(page &SnapshotPage) ! {
	if !s.initialized || !page.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized snapshot staging or page')
	}
	pg_sz := page.encoded_size()
	if pg_sz <= 0 || pg_sz > s.limits.max_page_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot page exceeds max_page_bytes')
	}
	page.verify_digest()!
	if s.complete {
		return errors.new_literal(err_page_order, .conflict, 'snapshot staging already complete')
	}

	if !s.header_received {
		if page.cursor_val != 0 {
			return errors.new_literal(err_page_order, .conflict, 'first snapshot page must start at cursor 0')
		}
		if page.total_entries_val > u64(s.limits.max_keys) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'remote snapshot exceeds max_keys')
		}
		if page.body.len < 13 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated causal header in snapshot page 0')
		}
		vv_sz_u32 := read_u32_le(page.body, 0)
		dvv_sz_u32 := read_u32_le(page.body, 4)
		has_gc_b := page.body[8]
		gc_sz_u32 := read_u32_le(page.body, 9)
		if has_gc_b > 1 || (has_gc_b == 0 && gc_sz_u32 != 0) || (has_gc_b == 1 && gc_sz_u32 == 0) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid gc header in snapshot page 0')
		}
		rem0 := page.body.len - 13
		if u64(vv_sz_u32) > u64(rem0) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated vv in snapshot page 0')
		}
		vv_sz := int(vv_sz_u32)
		rem1 := rem0 - vv_sz
		if u64(dvv_sz_u32) > u64(rem1) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated dvv in snapshot page 0')
		}
		dvv_sz := int(dvv_sz_u32)
		rem2 := rem1 - dvv_sz
		if u64(gc_sz_u32) > u64(rem2) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated gc_horizon in snapshot page 0')
		}
		gc_sz := int(gc_sz_u32)

		vc_cfg := clock.VectorClockConfig{
			max_replicas: s.limits.max_replicas
			max_counter:  s.limits.max_counter
		}
		mut sh := &StageHeaderScratch{}
		defer {
			if !sh.ok {
				sh.tmp_vv.destroy()
				sh.tmp_dvv.destroy()
				sh.tmp_gc.destroy()
				lr_free_entries(mut sh.page_entries)
			}
			unsafe { free(sh) }
		}
		mut pos := 13
		sh.tmp_vv = clock.decode_vector_clock(page.body[pos..pos + vv_sz], vc_cfg) or {
			return map_clock_err(err)
		}
		pos += vv_sz
		sh.tmp_dvv = clock.decode_dotted_version_vector(page.body[pos..pos + dvv_sz],
			clock.DotContextConfig{
				max_replicas:     s.limits.max_replicas
				max_pending_dots: s.limits.max_pending_dots
				max_counter:      s.limits.max_counter
			}) or { return map_clock_err(err) }
		pos += dvv_sz
		sh.tmp_gc = if has_gc_b == 1 {
			clock.decode_vector_clock(page.body[pos..pos + gc_sz], vc_cfg) or {
				return map_clock_err(err)
			}
		} else {
			clock.new_vector_clock(vc_cfg) or { return map_clock_err(err) }
		}
		pos += gc_sz

		validate_snapshot_clock_invariants(&sh.tmp_vv, &sh.tmp_dvv, has_gc_b == 1, &sh.tmp_gc)!

		sh.page_entries = decode_snapshot_page_entries(page.body, pos, int(page.record_count_val),
			page.conflict_mode_val, &sh.tmp_dvv, []u8{}, s.limits)!
		hdr_commit := snapshot_commit_header(page.origin_val, page.schema_val, page.conflict_mode_val,
			page.domain, page.generation_val, page.membership_epoch_val, page.total_entries_val,
			&sh.tmp_vv, &sh.tmp_dvv, has_gc_b == 1, &sh.tmp_gc)!
		acc := commit_snapshot_entries(hdr_commit, 0, sh.page_entries, page.conflict_mode_val)!
		if page.is_last_val {
			if u64(sh.page_entries.len) != page.total_entries_val {
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'final snapshot page entry count mismatch')
			}
			if !acc.equal(page.snapshot_digest_val) {
				return errors.new_literal(err_digest_mismatch, .corrupt, 'snapshot-wide commitment mismatch on final page')
			}
			verify_no_equivocating_dots([]ReplicaEntry{}, 0, sh.page_entries)!
		}

		total_cap := int(page.total_entries_val)
		mut all_entries := if total_cap > 0 {
			[]ReplicaEntry{len: total_cap, cap: total_cap}
		} else {
			[]ReplicaEntry{}
		}
		for i in 0 .. sh.page_entries.len {
			all_entries[i] = sh.page_entries[i]
		}
		if sh.page_entries.cap > 0 {
			unsafe { sh.page_entries.free() }
		}
		s.origin_val = page.origin_val
		s.schema_val = page.schema_val
		s.conflict_mode_val = page.conflict_mode_val
		s.generation_val = page.generation_val
		s.membership_epoch_val = page.membership_epoch_val
		s.total_entries_val = page.total_entries_val
		s.expected_cursor_val = page.next_cursor_val
		s.pages_cnt = 1
		s.snapshot_digest_val = page.snapshot_digest_val
		s.running_commit = acc
		s.domain = clone_string(page.domain)
		s.vv = sh.tmp_vv
		s.dvv = sh.tmp_dvv
		s.gc_horizon_val = sh.tmp_gc
		s.has_gc = has_gc_b == 1
		s.entries = all_entries
		s.staged_len = int(page.record_count_val)
		s.header_received = true
		s.complete = page.is_last_val
		sh.ok = true
		return
	}

	if page.schema_val != s.schema_val {
		return errors.new_literal(err_schema_mismatch, .conflict, 'snapshot page schema mismatch')
	}
	if page.domain != s.domain {
		return errors.new_literal(err_domain_mismatch, .conflict, 'snapshot page domain mismatch')
	}
	if page.conflict_mode_val != s.conflict_mode_val {
		return errors.new_literal(err_conflict_mode_mismatch, .conflict, 'snapshot page conflict mode mismatch')
	}
	if !page.origin_val.equal(s.origin_val) {
		return errors.new_literal(err_replica_mismatch, .conflict, 'snapshot page origin mismatch')
	}
	if page.membership_epoch_val != s.membership_epoch_val {
		return errors.new_literal(err_membership_epoch_mismatch, .conflict, 'snapshot page membership epoch mismatch')
	}
	if page.generation_val != s.generation_val {
		return errors.new_literal(err_generation_mismatch, .conflict, 'snapshot page generation mismatch')
	}
	if !page.snapshot_digest_val.equal(s.snapshot_digest_val) {
		return errors.new_literal(err_digest_mismatch, .corrupt, 'snapshot page belongs to a different snapshot commitment')
	}
	if page.total_entries_val != s.total_entries_val {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'snapshot page total_entries mismatch')
	}
	if page.cursor_val != s.expected_cursor_val {
		return errors.new_literal(err_page_order, .conflict, 'snapshot page cursor out of order or duplicate')
	}

	prev_key := if s.staged_len > 0 { s.entries[s.staged_len - 1].key } else { []u8{} }
	mut page_entries := decode_snapshot_page_entries(page.body, 0, int(page.record_count_val),
		s.conflict_mode_val, &s.dvv, prev_key, s.limits)!
	mut ok := false
	defer {
		if !ok {
			lr_free_entries(mut page_entries)
		}
	}
	rem_entries := s.total_entries_val - u64(s.staged_len)
	if u64(page_entries.len) > rem_entries {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'staged snapshot entries exceed total_entries')
	}
	acc := commit_snapshot_entries(s.running_commit, u64(s.staged_len), page_entries,
		s.conflict_mode_val)!
	if page.is_last_val {
		if u64(page_entries.len) != rem_entries {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'incomplete entries on final snapshot page')
		}
		if !acc.equal(s.snapshot_digest_val) {
			return errors.new_literal(err_digest_mismatch, .corrupt, 'snapshot-wide commitment mismatch on final page')
		}
		verify_no_equivocating_dots(s.entries, s.staged_len, page_entries)!
	}

	for i in 0 .. page_entries.len {
		s.entries[s.staged_len + i] = page_entries[i]
	}
	if page_entries.cap > 0 {
		unsafe { page_entries.free() }
	}
	s.staged_len += int(page.record_count_val)
	s.expected_cursor_val = page.next_cursor_val
	s.running_commit = acc
	s.pages_cnt++
	s.complete = page.is_last_val
	ok = true
}

// destroy frees every staged entry, clock, and domain string idempotently under -gc none.
pub fn (mut s SnapshotStaging) destroy() {
	if !s.initialized {
		return
	}
	for i in 0 .. s.staged_len {
		if s.entries[i].key.cap > 0 {
			unsafe { s.entries[i].key.free() }
		}
		s.entries[i].mv.destroy()
		s.entries[i].lww.destroy()
	}
	if s.entries.cap > 0 {
		unsafe { s.entries.free() }
	}
	if s.header_received {
		s.vv.destroy()
		s.dvv.destroy()
		s.gc_horizon_val.destroy()
		unsafe { s.domain.free() }
	}
	s = SnapshotStaging{}
}

// merge_staged_snapshot performs ONE single atomic causal merge of a completely staged
// remote snapshot into r after verifying schema, domain, conflict_mode, membership_epoch,
// and expected_local_generation (invariant C1: never merges partial pages).
// Leaves r completely untouched on any rejection.
pub fn (mut r LocalReplica) merge_staged_snapshot(staging &SnapshotStaging, expected_local_generation u64) !MergeReport {
	if !r.initialized || !staging.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica or snapshot staging')
	}
	if expected_local_generation == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'expected local generation must be non-zero')
	}
	if !staging.is_complete() {
		return errors.new_literal(err_snapshot_incomplete, .conflict, 'cannot merge incomplete staged snapshot')
	}
	if r.schema_val != staging.schema_val {
		return errors.new_literal(err_schema_mismatch, .conflict, 'staged snapshot schema version mismatch')
	}
	if r.domain_owned != staging.domain {
		return errors.new_literal(err_domain_mismatch, .conflict, 'staged snapshot domain tag mismatch')
	}
	if r.conflict_mode_val != staging.conflict_mode_val {
		return errors.new_literal(err_conflict_mode_mismatch, .conflict, 'staged snapshot conflict mode mismatch')
	}
	if r.membership_epoch_val != staging.membership_epoch_val {
		return errors.new_literal(err_membership_epoch_mismatch, .conflict, 'staged snapshot membership epoch mismatch')
	}
	if r.generation_val != expected_local_generation {
		return errors.new_literal(err_generation_mismatch, .conflict, 'local replica generation drifted before staged merge')
	}
	return r.merge_raw_state(staging.origin_val, staging.entries, &staging.dvv, &staging.vv,
		staging.has_gc, &staging.gc_horizon_val)
}
