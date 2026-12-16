// Persistent Raft ReplicatedLog backed by storage.journal.Journal (CRC32C) and
// SHA-256 verified ReplicaSnapshot for monotonic log compaction.
module replica

import base.context as bctx
import base.errors
import inspect
import memory
import security.primitives
import storage.journal

// LogEntryKind classifies a Raft replicated log entry.
// Zero value .unset fails closed.
pub enum LogEntryKind {
	unset
	command
	config_joint
	config_simple
	noop
}

// LogEntryView is a zero-allocation borrowed view of one entry in ReplicatedLog.
pub struct LogEntryView {
pub:
	index   u64
	term    u64
	kind    LogEntryKind
	payload []u8
}

// LogEntry is an owned Raft log entry.
// Single owner; call destroy() idempotently under -gc none.
pub struct LogEntry {
	idx_val     u64
	term_val    u64
	kind_val    LogEntryKind
	initialized bool
mut:
	data []u8
}

fn clone_bytes_exact(src []u8) []u8 {
	if src.len == 0 {
		return []u8{}
	}
	mut out := []u8{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		out[i] = src[i]
	}
	return out
}

fn push_log_entry(mut arr []LogEntry, entry LogEntry) {
	if arr.len < arr.cap {
		arr << entry
		return
	}
	new_cap := if arr.cap == 0 { 16 } else { arr.cap * 2 }
	mut next := []LogEntry{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = entry
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	unsafe {
		arr = next
	}
}

fn byte_to_entry_kind(b u8) !LogEntryKind {
	return match b {
		1 { LogEntryKind.command }
		2 { LogEntryKind.config_joint }
		3 { LogEntryKind.config_simple }
		4 { LogEntryKind.noop }
		else { errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid log entry kind') }
	}
}

fn entry_kind_to_byte(k LogEntryKind) u8 {
	return match k {
		.command { u8(1) }
		.config_joint { u8(2) }
		.config_simple { u8(3) }
		.noop { u8(4) }
		.unset { u8(0) }
	}
}

// new_log_entry constructs an owned validated LogEntry copying payload.
pub fn new_log_entry(index u64, term u64, kind LogEntryKind, payload []u8) !LogEntry {
	if index == 0 || index == max_u64 || term == 0 || kind == .unset {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid log entry metadata')
	}
	return LogEntry{
		idx_val:     index
		term_val:    term
		kind_val:    kind
		initialized: true
		data:        clone_bytes_exact(payload)
	}
}

// is_valid reports whether e is initialized.
pub fn (e &LogEntry) is_valid() bool {
	return e.initialized && e.idx_val > 0 && e.term_val > 0 && e.kind_val != .unset
}

// index returns the 1-based Raft log index of e.
pub fn (e &LogEntry) index() u64 {
	return e.idx_val
}

// term returns the Raft election term of e.
pub fn (e &LogEntry) term() u64 {
	return e.term_val
}

// kind returns the LogEntryKind of e.
pub fn (e &LogEntry) kind() LogEntryKind {
	return e.kind_val
}

// payload_view returns a borrowed view of e's payload bytes.
pub fn (e &LogEntry) payload_view() []u8 {
	return e.data
}

// clone returns an independent owned copy of e.
pub fn (e &LogEntry) clone() !LogEntry {
	if !e.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized log entry')
	}
	return LogEntry{
		idx_val:     e.idx_val
		term_val:    e.term_val
		kind_val:    e.kind_val
		initialized: true
		data:        clone_bytes_exact(e.data)
	}
}

// destroy frees e's owned payload buffer idempotently under -gc none.
pub fn (mut e LogEntry) destroy() {
	if !e.initialized {
		return
	}
	if e.data.cap > 0 {
		unsafe { e.data.free() }
	}
	e = LogEntry{}
}

// ReplicaSnapshot is a SHA-256 verified Raft log compaction checkpoint binding
// (last_included_index, last_included_term, membership, state_bytes).
// Single owner; call destroy() idempotently under -gc none.
pub struct ReplicaSnapshot {
	last_idx    u64
	last_term   u64
	digest_val  inspect.Digest
	initialized bool
mut:
	memb       Membership
	state_data []u8
}

fn compute_snapshot_digest(last_idx u64, last_term u64, memb Membership, state_bytes []u8) !inspect.Digest {
	m_sz := memb.encoded_size()
	if m_sz <= 0 {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'invalid snapshot membership')
	}
	total := 4 + 8 + 8 + 4 + m_sz + 4 + state_bytes.len
	mut buf := []u8{len: total, cap: total}
	defer {
		unsafe { buf.free() }
	}
	buf[0] = `S`
	buf[1] = `R`
	buf[2] = `S`
	buf[3] = `N`
	write_u64_le_at(mut buf, 4, last_idx)
	write_u64_le_at(mut buf, 12, last_term)
	write_u32_le_at(mut buf, 20, u32(m_sz))
	mut m_dst := unsafe { buf[24..24 + m_sz] }
	_ = memb.encode_into(mut m_dst)!
	s_off := 24 + m_sz
	write_u32_le_at(mut buf, s_off, u32(state_bytes.len))
	for i in 0 .. state_bytes.len {
		buf[s_off + 4 + i] = state_bytes[i]
	}
	return primitives.sha256(buf)
}

fn new_replica_snapshot_val(last_included_index u64, last_included_term u64, membership Membership, state_bytes []u8, max_snapshot_bytes int) !ReplicaSnapshot {
	if max_snapshot_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_snapshot_bytes must be positive')
	}
	if last_included_index == 0 || last_included_index == max_u64 || last_included_term == 0
		|| !membership.is_valid() {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'invalid snapshot metadata or membership')
	}
	if state_bytes.len > max_snapshot_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot exceeds max_snapshot_bytes')
	}
	mut ok := false
	mut memb_copy := membership.clone()!
	defer {
		if !ok {
			memb_copy.destroy()
		}
	}
	dig := compute_snapshot_digest(last_included_index, last_included_term, memb_copy,
		state_bytes)!
	state_copy := clone_bytes_exact(state_bytes)
	ok = true
	return ReplicaSnapshot{
		last_idx:    last_included_index
		last_term:   last_included_term
		digest_val:  dig
		initialized: true
		memb:        memb_copy
		state_data:  state_copy
	}
}

// new_replica_snapshot constructs and digests a validated ReplicaSnapshot.
pub fn new_replica_snapshot(last_included_index u64, last_included_term u64, membership &Membership, state_bytes []u8, max_snapshot_bytes int) !ReplicaSnapshot {
	return new_replica_snapshot_val(last_included_index, last_included_term, *membership,
		state_bytes, max_snapshot_bytes)
}

// is_valid reports whether s is initialized.
pub fn (s &ReplicaSnapshot) is_valid() bool {
	return s.initialized && s.last_idx > 0 && s.last_term > 0 && s.digest_val.is_valid()
		&& s.memb.is_valid()
}

// last_included_index returns the highest Raft log index compacted into s.
pub fn (s &ReplicaSnapshot) last_included_index() u64 {
	return s.last_idx
}

// last_included_term returns the Raft term of last_included_index().
pub fn (s &ReplicaSnapshot) last_included_term() u64 {
	return s.last_term
}

// membership returns a borrowed reference to the Membership captured in s.
pub fn (s &ReplicaSnapshot) membership() &Membership {
	return &s.memb
}

// state_view returns a borrowed view of s's opaque state-machine checkpoint bytes.
pub fn (s &ReplicaSnapshot) state_view() []u8 {
	return s.state_data
}

// digest returns the SHA-256 inspect.Digest protecting s.
pub fn (s &ReplicaSnapshot) digest() inspect.Digest {
	return s.digest_val
}

// verify recomputes the canonical SHA-256 digest of s and fails closed with err_snapshot_corrupt on mismatch.
pub fn (s &ReplicaSnapshot) verify() ! {
	if !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica snapshot')
	}
	expected := compute_snapshot_digest(s.last_idx, s.last_term, s.memb, s.state_data) or {
		errors.destroy_error(err)
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'snapshot digest recompute failed')
	}
	if !s.digest_val.equal(expected) {
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'snapshot sha256 digest mismatch')
	}
}

// clone returns an independent owned copy of s.
pub fn (s ReplicaSnapshot) clone() !ReplicaSnapshot {
	if !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica snapshot')
	}
	memb_copy := s.memb.clone()!
	return ReplicaSnapshot{
		last_idx:    s.last_idx
		last_term:   s.last_term
		digest_val:  s.digest_val
		initialized: true
		memb:        memb_copy
		state_data:  clone_bytes_exact(s.state_data)
	}
}

// encoded_size returns the canonical binary byte length of s (0 if uninitialized or overflow).
pub fn (s &ReplicaSnapshot) encoded_size() int {
	if !s.is_valid() {
		return 0
	}
	m_sz := s.memb.encoded_size()
	if m_sz <= 0 {
		return 0
	}
	t1 := memory.checked_add_u64(64, u64(m_sz)) or {
		errors.destroy_error(err)
		return 0
	}
	total := memory.checked_add_u64(t1, u64(s.state_data.len)) or {
		errors.destroy_error(err)
		return 0
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes s into dst in canonical binary format without mutating dst on error.
pub fn (s &ReplicaSnapshot) encode_into(mut dst []u8) !int {
	if !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica snapshot')
	}
	sz := s.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for snapshot')
	}
	m_sz := s.memb.encoded_size()
	dst[0] = `S`
	dst[1] = `R`
	dst[2] = `S`
	dst[3] = `1`
	write_u32_le_at(mut dst, 4, 0)
	write_u64_le_at(mut dst, 8, s.last_idx)
	write_u64_le_at(mut dst, 16, s.last_term)
	dig_bytes := s.digest_val.bytes()
	for i in 0 .. 32 {
		dst[24 + i] = dig_bytes[i]
	}
	write_u32_le_at(mut dst, 56, u32(m_sz))
	write_u32_le_at(mut dst, 60, u32(s.state_data.len))
	mut m_dst := unsafe { dst[64..64 + m_sz] }
	_ = s.memb.encode_into(mut m_dst)!
	s_off := 64 + m_sz
	for i in 0 .. s.state_data.len {
		dst[s_off + i] = s.state_data[i]
	}
	return sz
}

// decode_replica_snapshot decodes and SHA-256 verifies a canonical binary ReplicaSnapshot.
pub fn decode_replica_snapshot(raw []u8, max_nodes int, max_snapshot_bytes int) !ReplicaSnapshot {
	if max_nodes <= 0 || max_snapshot_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid snapshot decode limits')
	}
	if raw.len < 64 {
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'truncated replica snapshot')
	}
	if raw[0] != `S` || raw[1] != `R` || raw[2] != `S` || raw[3] != `1` {
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'invalid snapshot magic')
	}
	if read_u32_le_at(raw, 4) != 0 {
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'invalid snapshot flags')
	}
	last_idx := read_u64_le_at(raw, 8)
	last_term := read_u64_le_at(raw, 16)
	if last_idx == 0 || last_idx == max_u64 || last_term == 0 {
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'snapshot index and term must be valid non-zero')
	}
	memb_len := read_u32_le_at(raw, 56)
	state_len := read_u32_le_at(raw, 60)
	if memb_len < 16 || u64(state_len) > u64(max_snapshot_bytes) {
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'invalid snapshot section lengths')
	}
	expected := u64(64) + u64(memb_len) + u64(state_len)
	if u64(raw.len) != expected {
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'snapshot length mismatch')
	}
	mut ok := false
	mut memb := decode_membership(raw[64..64 + int(memb_len)], max_nodes) or {
		errors.destroy_error(err)
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'corrupt snapshot membership')
	}
	defer {
		if !ok {
			memb.destroy()
		}
	}
	state_slice := raw[64 + int(memb_len)..]
	computed := compute_snapshot_digest(last_idx, last_term, memb, state_slice) or {
		errors.destroy_error(err)
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'snapshot digest computation failed')
	}
	comp_bytes := computed.bytes()
	for i in 0 .. 32 {
		if comp_bytes[i] != raw[24 + i] {
			return errors.new_literal(err_snapshot_corrupt, .corrupt, 'snapshot sha256 digest mismatch')
		}
	}
	state_copy := clone_bytes_exact(state_slice)
	ok = true
	return ReplicaSnapshot{
		last_idx:    last_idx
		last_term:   last_term
		digest_val:  computed
		initialized: true
		memb:        memb
		state_data:  state_copy
	}
}

// destroy frees s's owned membership and state bytes idempotently under -gc none.
pub fn (mut s ReplicaSnapshot) destroy() {
	if !s.initialized {
		return
	}
	s.memb.destroy()
	if s.state_data.cap > 0 {
		unsafe { s.state_data.free() }
	}
	s = ReplicaSnapshot{}
}

// ReplicatedLogConfig configures log ceilings and backing storage.journal.JournalConfig.
pub struct ReplicatedLogConfig {
pub:
	max_entries        int
	max_entry_bytes    int
	max_nodes          int
	max_snapshot_bytes int
	journal            journal.JournalConfig
}

// validate checks positive ceilings and delegates to journal.validate().
pub fn (c ReplicatedLogConfig) validate() ! {
	if c.max_entries <= 0 || c.max_entry_bytes <= 0 || c.max_nodes <= 0
		|| c.max_snapshot_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid replicated log config')
	}
	c.journal.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid backing journal config')
	}
}

// ReplicatedLog is a durable Raft log backed by storage.journal.Journal enforcing
// contiguous indices, non-decreasing terms, committed-entry truncation protection,
// persistent (current_term, voted_for), and snapshot compaction.
// Single owner; call destroy() idempotently under -gc none.
pub struct ReplicatedLog {
	cfg         ReplicatedLogConfig
	initialized bool
mut:
	jnl            journal.Journal
	persisted_term u64
	persisted_vote u64
	snap_index     u64
	snap_term      u64
	commit_idx     u64
	has_snap       bool
	latest_snap    ReplicaSnapshot
	entries        []LogEntry
}

fn (mut l ReplicatedLog) apply_snapshot_in_memory(snap ReplicaSnapshot) !bool {
	snap.verify()!
	if snap.last_idx <= l.snap_index {
		return false
	}
	mut snap_copy := snap.clone()!
	mut ok := false
	defer {
		if !ok {
			snap_copy.destroy()
		}
	}
	old_snap_idx := l.snap_index
	if snap.last_idx <= l.last_index() {
		local_term := l.term_at(snap.last_idx)!
		if local_term == snap.last_term {
			cut := int(snap.last_idx - old_snap_idx)
			for i in 0 .. cut {
				l.entries[i].destroy()
			}
			rem := l.entries.len - cut
			for i in 0 .. rem {
				l.entries[i] = l.entries[cut + i]
			}
			l.entries.trim(rem)
		} else {
			if snap.last_idx <= l.commit_idx {
				return errors.new_literal(err_snapshot_invalid, .conflict, 'snapshot conflicts with committed log prefix')
			}
			for i in 0 .. l.entries.len {
				l.entries[i].destroy()
			}
			l.entries.clear()
		}
	} else {
		for i in 0 .. l.entries.len {
			l.entries[i].destroy()
		}
		l.entries.clear()
	}
	if l.has_snap {
		l.latest_snap.destroy()
	}
	l.latest_snap = snap_copy
	l.has_snap = true
	l.snap_index = snap.last_idx
	l.snap_term = snap.last_term
	if l.commit_idx < l.snap_index {
		l.commit_idx = l.snap_index
	}
	ok = true
	return true
}

fn (mut l ReplicatedLog) replay_initial_snapshot() ! {
	if mut jsnap := l.jnl.latest_snapshot() {
		defer {
			jsnap.destroy()
		}
		pv := jsnap.payload_view()
		if pv.len >= 24 && pv[0] == `S` && pv[1] == `R` && pv[2] == `C` && pv[3] == `P` {
			p_term := read_u64_le_at(pv, 4)
			p_vote := read_u64_le_at(pv, 12)
			s_len := read_u32_le_at(pv, 20)
			if u64(pv.len) != u64(24) + u64(s_len) {
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt journal checkpoint length')
			}
			if p_term < l.persisted_term {
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'term regression in journal checkpoint')
			}
			mut decoded := decode_replica_snapshot(pv[24..], l.cfg.max_nodes, l.cfg.max_snapshot_bytes) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt journal checkpoint snapshot')
			}
			defer {
				decoded.destroy()
			}
			l.persisted_term = p_term
			l.persisted_vote = p_vote
			_ = l.apply_snapshot_in_memory(decoded)!
		} else {
			mut decoded := decode_replica_snapshot(pv, l.cfg.max_nodes, l.cfg.max_snapshot_bytes) or {
				errors.destroy_error(err)
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt journal snapshot')
			}
			defer {
				decoded.destroy()
			}
			_ = l.apply_snapshot_in_memory(decoded)!
		}
	} else {
		errors.destroy_error(err)
	}
}

fn (mut l ReplicatedLog) replay_from_journal() ! {
	l.replay_initial_snapshot()!
	first := l.jnl.first_seq()
	if first == 0 {
		return
	}
	mut ctx_ptr := &bctx.Context{}
	unsafe {
		*ctx_ptr = bctx.background()
	}
	defer {
		unsafe { free(ctx_ptr) }
	}
	mut cur := l.jnl.replay_from(first) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'failed to open journal replay cursor')
	}
	defer {
		cur.destroy()
	}
	for {
		mut rec, more := cur.next(ctx_ptr, mut l.jnl) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt journal record during replay')
		}
		if !more {
			break
		}
		pv := rec.payload_view()
		if pv.len == 0 {
			rec.destroy()
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'empty replicated log frame')
		}
		ftype := pv[0]
		match ftype {
			1 {
				if pv.len != 17 {
					rec.destroy()
					return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid vote frame length')
				}
				term := read_u64_le_at(pv, 1)
				voted := read_u64_le_at(pv, 9)
				if term < l.persisted_term {
					rec.destroy()
					return errors.new_literal(err_corrupt_encoding, .corrupt, 'term regression in journal')
				}
				l.persisted_term = term
				l.persisted_vote = voted
			}
			2 {
				if pv.len < 22 {
					rec.destroy()
					return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid append frame length')
				}
				idx := read_u64_le_at(pv, 1)
				term := read_u64_le_at(pv, 9)
				kind := byte_to_entry_kind(pv[17]) or {
					rec.destroy()
					return err
				}
				plen := read_u32_le_at(pv, 18)
				if u64(pv.len) != u64(22) + u64(plen) || u64(plen) > u64(l.cfg.max_entry_bytes) {
					rec.destroy()
					return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid append payload length')
				}
				if idx > l.snap_index {
					if idx != l.last_index() + 1 || term < l.last_term() {
						rec.destroy()
						return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-contiguous or regressive entry in journal')
					}
					if l.entries.len >= l.cfg.max_entries {
						rec.destroy()
						return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'replayed log exceeds max_entries')
					}
					entry := new_log_entry(idx, term, kind, pv[22..]) or {
						rec.destroy()
						return err
					}
					push_log_entry(mut l.entries, entry)
				}
			}
			3 {
				if pv.len != 9 {
					rec.destroy()
					return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid truncate frame length')
				}
				from_idx := read_u64_le_at(pv, 1)
				if from_idx > l.snap_index && from_idx <= l.last_index() {
					keep := int(from_idx - l.snap_index - 1)
					for i in keep .. l.entries.len {
						l.entries[i].destroy()
					}
					l.entries.trim(keep)
				}
			}
			4 {
				if pv.len < 65 {
					rec.destroy()
					return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid snapshot frame length')
				}
				mut snap := decode_replica_snapshot(pv[1..], l.cfg.max_nodes, l.cfg.max_snapshot_bytes) or {
					rec.destroy()
					return err
				}
				_ = l.apply_snapshot_in_memory(snap) or {
					snap.destroy()
					rec.destroy()
					return err
				}
				snap.destroy()
			}
			else {
				rec.destroy()
				return errors.new_literal(err_corrupt_encoding, .corrupt, 'unknown replicated log frame type')
			}
		}
		rec.destroy()
	}
}

// open_replicated_log_memory creates a fresh in-memory journal-backed ReplicatedLog.
pub fn open_replicated_log_memory(cfg ReplicatedLogConfig) !ReplicatedLog {
	cfg.validate()!
	jnl := journal.open_memory(cfg.journal)!
	cap_hint := if cfg.max_entries < 16 { cfg.max_entries } else { 16 }
	return ReplicatedLog{
		cfg:         cfg
		initialized: true
		jnl:         jnl
		entries:     []LogEntry{cap: cap_hint}
	}
}

// open_replicated_log_file opens or creates a file-backed durable ReplicatedLog at path.
pub fn open_replicated_log_file(path string, cfg ReplicatedLogConfig) !ReplicatedLog {
	cfg.validate()!
	if cfg.journal.durability != .fsync_data && cfg.journal.durability != .fsync_full {
		return errors.new_literal(err_invalid_config, .invalid_input, 'file-backed replicated log requires fsync_data or fsync_full durability')
	}
	if path == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'replicated log path must be non-empty')
	}
	mut jnl := journal.open_file(path, cfg.journal)!
	cap_hint := if cfg.max_entries < 16 { cfg.max_entries } else { 16 }
	mut l := ReplicatedLog{
		cfg:         cfg
		initialized: true
		jnl:         jnl
		entries:     []LogEntry{cap: cap_hint}
	}
	mut ok := false
	defer {
		if !ok {
			l.destroy()
		}
	}
	l.replay_from_journal()!
	ok = true
	return l
}

// open_replicated_log_memory_from_bytes recovers a ReplicatedLog from persisted journal bytes.
pub fn open_replicated_log_memory_from_bytes(raw []u8, cfg ReplicatedLogConfig) !ReplicatedLog {
	cfg.validate()!
	if raw.len == 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'empty raw replicated log bytes')
	}
	mut jnl := journal.open_memory_from_bytes(raw, cfg.journal) or {
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'corrupt replicated log journal bytes')
	}
	cap_hint := if cfg.max_entries < 16 { cfg.max_entries } else { 16 }
	mut l := ReplicatedLog{
		cfg:         cfg
		initialized: true
		jnl:         jnl
		entries:     []LogEntry{cap: cap_hint}
	}
	mut ok := false
	defer {
		if !ok {
			l.destroy()
		}
	}
	l.replay_from_journal()!
	ok = true
	return l
}

// sync flushes the backing storage.journal.Journal to the configured durability barrier.
pub fn (mut l ReplicatedLog) sync() ! {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replicated log')
	}
	l.jnl.sync()!
}

// synced_journal_seq returns the highest backing journal sequence confirmed synced.
pub fn (l &ReplicatedLog) synced_journal_seq() u64 {
	if !l.initialized {
		return 0
	}
	return l.jnl.synced_seq()
}

// is_initialized reports whether l is open and valid.
pub fn (l &ReplicatedLog) is_initialized() bool {
	return l.initialized
}

// persisted_current_term returns the durably persisted Raft current_term.
pub fn (l &ReplicatedLog) persisted_current_term() u64 {
	return l.persisted_term
}

// persisted_voted_for returns the durably persisted Raft voted_for node ID (0 if none).
pub fn (l &ReplicatedLog) persisted_voted_for() u64 {
	return l.persisted_vote
}

// snapshot_index returns last_included_index of the latest installed snapshot (0 if none).
pub fn (l &ReplicatedLog) snapshot_index() u64 {
	return l.snap_index
}

// snapshot_term returns last_included_term of the latest installed snapshot (0 if none).
pub fn (l &ReplicatedLog) snapshot_term() u64 {
	return l.snap_term
}

// commit_index returns the highest committed log index known to l.
pub fn (l &ReplicatedLog) commit_index() u64 {
	return l.commit_idx
}

// last_index returns the highest log index (snapshot_index + retained entries count).
pub fn (l &ReplicatedLog) last_index() u64 {
	return l.snap_index + u64(l.entries.len)
}

// last_term returns the Raft term of last_index() (0 when empty).
pub fn (l &ReplicatedLog) last_term() u64 {
	if l.entries.len > 0 {
		return l.entries[l.entries.len - 1].term_val
	}
	return l.snap_term
}

// term_at returns the Raft term at index (0 for index 0), failing on out-of-range/compacted index.
pub fn (l &ReplicatedLog) term_at(index u64) !u64 {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replicated log')
	}
	if index == 0 {
		return 0
	}
	if index == l.snap_index {
		return l.snap_term
	}
	if index < l.snap_index || index > l.last_index() {
		return errors.new_literal(err_log_gap, .conflict, 'log index outside retained range')
	}
	return l.entries[int(index - l.snap_index - 1)].term_val
}

// entry_view returns a borrowed LogEntryView at index, failing if outside retained entries.
pub fn (l &ReplicatedLog) entry_view(index u64) !LogEntryView {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replicated log')
	}
	if index <= l.snap_index || index > l.last_index() {
		return errors.new_literal(err_log_gap, .conflict, 'log entry not retained at index')
	}
	e := &l.entries[int(index - l.snap_index - 1)]
	return LogEntryView{
		index:   e.idx_val
		term:    e.term_val
		kind:    e.kind_val
		payload: e.data
	}
}

// matches reports whether l satisfies the Raft Log Matching check at (prev_index, prev_term).
pub fn (l &ReplicatedLog) matches(prev_index u64, prev_term u64) bool {
	if !l.initialized {
		return false
	}
	if prev_index == 0 {
		return prev_term == 0
	}
	t := l.term_at(prev_index) or {
		errors.destroy_error(err)
		return false
	}
	return t == prev_term
}

// persist_vote durably records (term, voted_for) into the backing journal, rejecting term regression.
pub fn (mut l ReplicatedLog) persist_vote(term u64, voted_for u64) ! {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replicated log')
	}
	if term < l.persisted_term {
		return errors.new_literal(err_term_regression, .conflict, 'persisted term cannot regress')
	}
	mut frame := []u8{len: 17, cap: 17}
	defer {
		unsafe { frame.free() }
	}
	frame[0] = 1
	write_u64_le_at(mut frame, 1, term)
	write_u64_le_at(mut frame, 9, voted_for)
	_ = l.jnl.append(frame)!
	l.persisted_term = term
	l.persisted_vote = voted_for
}

fn append_entry_to_journal(mut jnl journal.Journal, entry &LogEntry) ! {
	flen := 22 + entry.data.len
	mut frame := []u8{len: flen, cap: flen}
	defer {
		unsafe { frame.free() }
	}
	frame[0] = 2
	write_u64_le_at(mut frame, 1, entry.idx_val)
	write_u64_le_at(mut frame, 9, entry.term_val)
	frame[17] = entry_kind_to_byte(entry.kind_val)
	write_u32_le_at(mut frame, 18, u32(entry.data.len))
	for i in 0 .. entry.data.len {
		frame[22 + i] = entry.data[i]
	}
	_ = jnl.append(frame)!
}

// append validates contiguous index == last_index()+1 and non-decreasing term >= last_term(),
// persists the entry to storage.journal.Journal, and appends it atomically.
pub fn (mut l ReplicatedLog) append(entry &LogEntry) ! {
	if !l.initialized || !entry.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized log or entry')
	}
	if entry.idx_val != l.last_index() + 1 {
		return errors.new_literal(err_log_gap, .conflict, 'non-contiguous log entry index')
	}
	if entry.term_val < l.last_term() {
		return errors.new_literal(err_term_regression, .conflict, 'log entry term regression')
	}
	if l.entries.len >= l.cfg.max_entries {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'replicated log max_entries exceeded')
	}
	if entry.data.len > l.cfg.max_entry_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'log entry exceeds max_entry_bytes')
	}
	mut owned := entry.clone()!
	mut ok := false
	defer {
		if !ok {
			owned.destroy()
		}
	}
	append_entry_to_journal(mut l.jnl, entry)!
	push_log_entry(mut l.entries, owned)
	ok = true
}

// truncate_from removes uncommitted entries from from_index onwards.
// Fails closed with err_committed_truncation if from_index <= commit_index or <= snapshot_index.
pub fn (mut l ReplicatedLog) truncate_from(from_index u64) ! {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replicated log')
	}
	if from_index == 0 || from_index <= l.commit_idx || from_index <= l.snap_index {
		return errors.new_literal(err_committed_truncation, .conflict, 'cannot truncate committed or snapshotted log entries')
	}
	if from_index > l.last_index() {
		return
	}
	mut frame := []u8{len: 9, cap: 9}
	defer {
		unsafe { frame.free() }
	}
	frame[0] = 3
	write_u64_le_at(mut frame, 1, from_index)
	_ = l.jnl.append(frame)!
	keep := int(from_index - l.snap_index - 1)
	for i in keep .. l.entries.len {
		l.entries[i].destroy()
	}
	l.entries.trim(keep)
}

// mark_committed advances commit_index monotonically up to new_commit (<= last_index()).
pub fn (mut l ReplicatedLog) mark_committed(new_commit u64) ! {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replicated log')
	}
	if new_commit < l.commit_idx || new_commit > l.last_index() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid commit_index advancement')
	}
	l.commit_idx = new_commit
}

fn (mut l ReplicatedLog) write_snapshot_checkpoint(snap &ReplicaSnapshot) ! {
	s_sz := snap.encoded_size()
	if s_sz <= 0 {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'invalid snapshot size')
	}
	mut checkpoint := []u8{len: 24 + s_sz, cap: 24 + s_sz}
	defer {
		unsafe { checkpoint.free() }
	}
	checkpoint[0] = `S`
	checkpoint[1] = `R`
	checkpoint[2] = `C`
	checkpoint[3] = `P`
	write_u64_le_at(mut checkpoint, 4, l.persisted_term)
	write_u64_le_at(mut checkpoint, 12, l.persisted_vote)
	write_u32_le_at(mut checkpoint, 20, u32(s_sz))
	mut s_dst := unsafe { checkpoint[24..] }
	_ = snap.encode_into(mut s_dst)!
	mut jsnp := l.jnl.snapshot(checkpoint)!
	jsnp.destroy()
	_ = l.jnl.compact_before(l.jnl.next_seq())!
}

// install_snapshot verifies snap and compacts the log prefix up to snap.last_included_index().
// Ignores stale snapshots (last_included_index <= snap_index) without regressing state.
pub fn (mut l ReplicatedLog) install_snapshot(snap &ReplicaSnapshot) !bool {
	if !l.initialized || !snap.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized log or snapshot')
	}
	if snap.state_view().len > l.cfg.max_snapshot_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot exceeds max_snapshot_bytes')
	}
	if snap.memb.old_voters.len > l.cfg.max_nodes || snap.memb.new_voters.len > l.cfg.max_nodes {
		return errors.new_literal(err_invalid_membership, .invalid_input, 'snapshot membership exceeds max_nodes')
	}
	snap.verify()!
	if snap.last_idx <= l.snap_index {
		return false
	}
	if snap.last_idx <= l.last_index() {
		local_term := l.term_at(snap.last_idx)!
		if local_term != snap.last_term && snap.last_idx <= l.commit_idx {
			return errors.new_literal(err_snapshot_invalid, .conflict, 'snapshot conflicts with committed log prefix')
		}
	}
	l.write_snapshot_checkpoint(snap)!
	applied := l.apply_snapshot_in_memory(*snap)!
	for i in 0 .. l.entries.len {
		append_entry_to_journal(mut l.jnl, &l.entries[i])!
	}
	return applied
}

// journal_size_bytes returns the current valid byte size of the backing storage.journal.Journal.
pub fn (l &ReplicatedLog) journal_size_bytes() u64 {
	if !l.initialized {
		return 0
	}
	return l.jnl.size_bytes()
}

// copy_journal_bytes_into copies the backing journal bytes into dst without mutating dst on error.
pub fn (l &ReplicatedLog) copy_journal_bytes_into(mut dst []u8) !int {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replicated log')
	}
	sz := l.jnl.size_bytes()
	if u64(dst.len) < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for journal bytes')
	}
	return l.jnl.copy_raw_bytes_into(mut dst)
}

// destroy frees l's backing journal, snapshot, and entries idempotently under -gc none.
pub fn (mut l ReplicatedLog) destroy() {
	if !l.initialized {
		return
	}
	for i in 0 .. l.entries.len {
		l.entries[i].destroy()
	}
	if l.entries.cap > 0 {
		unsafe { l.entries.free() }
	}
	if l.has_snap {
		l.latest_snap.destroy()
	}
	l.jnl.destroy()
	l = ReplicatedLog{}
}
