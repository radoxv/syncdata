// Module replica implements standard Raft consensus (Ongaro & Ousterhout, 2014,
// §§5–8), Raft §6 two-phase joint-consensus Membership, journal-persisted
// ReplicatedLog, SHA-256 verified ReplicaSnapshot compaction, explicit ReadIndex
// vs stale-read ConsistencyMode, and the mandatory deterministic ClusterSim built
// on radoxv/simulation.
// Layer 0 (independent within syncdata): zero internal syncdata imports.
module replica

import base.errors
import memory

// Local stable error codes for module syncdata.replica (253000..253999).
pub const err_invalid_config = 253001
pub const err_uninitialized = 253002
pub const err_invalid_input = 253003
pub const err_not_leader = 253004
pub const err_stale_term = 253005
pub const err_log_gap = 253006
pub const err_term_regression = 253007
pub const err_committed_truncation = 253008
pub const err_membership_in_progress = 253009
pub const err_membership_not_joint = 253010
pub const err_invalid_membership = 253011
pub const err_snapshot_corrupt = 253012
pub const err_snapshot_invalid = 253013
pub const err_limit_exceeded = 253014
pub const err_read_not_confirmed = 253015
pub const err_safety_violation = 253016
pub const err_liveness_timeout = 253017
pub const err_corrupt_encoding = 253018
pub const err_buffer_too_small = 253019
pub const err_canceled = 253020
pub const err_deadline_exceeded = 253021
pub const err_invalid_context = 253022

// MembershipPhase distinguishes a single voter set (C_old) from a Raft §6 joint
// consensus configuration (C_old,new). Zero value .unset fails closed.
pub enum MembershipPhase {
	unset
	simple
	joint
}

// Membership holds a validated Raft voter configuration (simple or joint C_old,new)
// with sorted unique non-zero voter IDs.
// Single owner; call destroy() idempotently under -gc none.
pub struct Membership {
	phase_val   MembershipPhase
	max_n       int
	initialized bool
mut:
	old_voters []u64
	new_voters []u64
}

fn validate_voter_list(voters []u64, max_nodes int) ! {
	if max_nodes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_nodes must be positive')
	}
	if voters.len == 0 || voters.len > max_nodes {
		return errors.new_literal(err_invalid_membership, .invalid_input, 'invalid voter count')
	}
	for i in 0 .. voters.len {
		if voters[i] == 0 {
			return errors.new_literal(err_invalid_membership, .invalid_input, 'voter id must be non-zero')
		}
		for j in i + 1 .. voters.len {
			if voters[i] == voters[j] {
				return errors.new_literal(err_invalid_membership, .invalid_input, 'duplicate voter id')
			}
		}
	}
}

fn sort_unique_u64_copy(src []u64) []u64 {
	if src.len == 0 {
		return []u64{}
	}
	mut out := []u64{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		out[i] = src[i]
	}
	for i in 1 .. out.len {
		key := out[i]
		mut j := i - 1
		for j >= 0 && out[j] > key {
			out[j + 1] = out[j]
			j--
		}
		out[j + 1] = key
	}
	return out
}

fn write_u16_le_at(mut dst []u8, off int, v u16) {
	dst[off] = u8(v & u16(0xff))
	dst[off + 1] = u8((v >> 8) & u16(0xff))
}

fn write_u32_le_at(mut dst []u8, off int, v u32) {
	dst[off] = u8(v & u32(0xff))
	dst[off + 1] = u8((v >> 8) & u32(0xff))
	dst[off + 2] = u8((v >> 16) & u32(0xff))
	dst[off + 3] = u8((v >> 24) & u32(0xff))
}

fn write_u64_le_at(mut dst []u8, off int, v u64) {
	dst[off] = u8(v & u64(0xff))
	dst[off + 1] = u8((v >> 8) & u64(0xff))
	dst[off + 2] = u8((v >> 16) & u64(0xff))
	dst[off + 3] = u8((v >> 24) & u64(0xff))
	dst[off + 4] = u8((v >> 32) & u64(0xff))
	dst[off + 5] = u8((v >> 40) & u64(0xff))
	dst[off + 6] = u8((v >> 48) & u64(0xff))
	dst[off + 7] = u8((v >> 56) & u64(0xff))
}

fn read_u16_le_at(src []u8, off int) u16 {
	return u16(src[off]) | (u16(src[off + 1]) << 8)
}

fn read_u32_le_at(src []u8, off int) u32 {
	return u32(src[off]) | (u32(src[off + 1]) << 8) | (u32(src[off + 2]) << 16) | (u32(src[off + 3]) << 24)
}

fn read_u64_le_at(src []u8, off int) u64 {
	return u64(src[off]) | (u64(src[off + 1]) << 8) | (u64(src[off + 2]) << 16) | (u64(src[off + 3]) << 24) | (u64(src[off + 4]) << 32) | (u64(src[off + 5]) << 40) | (u64(src[off + 6]) << 48) | (u64(src[off + 7]) << 56)
}

// new_membership constructs a .simple Membership from voters (non-empty, unique, non-zero, <= max_nodes).
pub fn new_membership(voters []u64, max_nodes int) !Membership {
	validate_voter_list(voters, max_nodes)!
	old_v := sort_unique_u64_copy(voters)
	return Membership{
		phase_val:   .simple
		max_n:       max_nodes
		initialized: true
		old_voters:  old_v
		new_voters:  []u64{}
	}
}

// is_valid reports whether m is initialized with a non-unset phase.
pub fn (m &Membership) is_valid() bool {
	return m.initialized && m.phase_val != .unset && m.old_voters.len > 0
}

// phase returns the current MembershipPhase (.simple or .joint).
pub fn (m &Membership) phase() MembershipPhase {
	return m.phase_val
}

// old_voters_view returns a borrowed sorted view of the C_old voter IDs.
pub fn (m &Membership) old_voters_view() []u64 {
	return m.old_voters
}

// new_voters_view returns a borrowed sorted view of the C_new voter IDs (empty when .simple).
pub fn (m &Membership) new_voters_view() []u64 {
	return m.new_voters
}

// voter_count returns the number of distinct voters across C_old union C_new (status only;
// quorum evaluation in .joint requires strict majority in C_old AND strict majority in C_new).
pub fn (m &Membership) voter_count() int {
	if !m.is_valid() {
		return 0
	}
	if m.phase_val != .joint || m.new_voters.len == 0 {
		return m.old_voters.len
	}
	mut total := m.old_voters.len
	for nv in m.new_voters {
		mut seen := false
		for ov in m.old_voters {
			if ov == nv {
				seen = true
				break
			}
		}
		if !seen {
			total++
		}
	}
	return total
}

// contains_voter reports whether node_id participates in C_old or C_new.
pub fn (m &Membership) contains_voter(node_id u64) bool {
	if !m.is_valid() || node_id == 0 {
		return false
	}
	for v in m.old_voters {
		if v == node_id {
			return true
		}
	}
	for v in m.new_voters {
		if v == node_id {
			return true
		}
	}
	return false
}

// has_quorum reports whether ack_nodes satisfies strict majority in C_old (and also
// strict majority in C_new when phase == .joint). Duplicates and non-voters are ignored.
pub fn (m &Membership) has_quorum(ack_nodes []u64) bool {
	if !m.is_valid() || ack_nodes.len == 0 {
		return false
	}
	mut old_hits := 0
	for ov in m.old_voters {
		for ack in ack_nodes {
			if ack == ov {
				old_hits++
				break
			}
		}
	}
	if old_hits <= m.old_voters.len / 2 {
		return false
	}
	if m.phase_val == .joint {
		if m.new_voters.len == 0 {
			return false
		}
		mut new_hits := 0
		for nv in m.new_voters {
			for ack in ack_nodes {
				if ack == nv {
					new_hits++
					break
				}
			}
		}
		if new_hits <= m.new_voters.len / 2 {
			return false
		}
	}
	return true
}

// begin_joint_change transitions a .simple Membership into a .joint (C_old,new) Membership.
// Fails with err_membership_in_progress if m is already .joint, or err_invalid_membership
// on invalid next_voters. Does not mutate m.
pub fn (m Membership) begin_joint_change(next_voters []u64) !Membership {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized membership')
	}
	if m.phase_val == .joint {
		return errors.new_literal(err_membership_in_progress, .conflict, 'joint membership change already in progress')
	}
	validate_voter_list(next_voters, m.max_n)!
	old_v := sort_unique_u64_copy(m.old_voters)
	new_v := sort_unique_u64_copy(next_voters)
	return Membership{
		phase_val:   .joint
		max_n:       m.max_n
		initialized: true
		old_voters:  old_v
		new_voters:  new_v
	}
}

// finalize_joint_change completes a .joint transition into a .simple Membership over C_new.
// Fails with err_membership_not_joint if m is not .joint. Does not mutate m.
pub fn (m Membership) finalize_joint_change() !Membership {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized membership')
	}
	if m.phase_val != .joint {
		return errors.new_literal(err_membership_not_joint, .conflict, 'membership is not in joint phase')
	}
	old_v := sort_unique_u64_copy(m.new_voters)
	return Membership{
		phase_val:   .simple
		max_n:       m.max_n
		initialized: true
		old_voters:  old_v
		new_voters:  []u64{}
	}
}

// verify_quorum_overlap checks whether two valid quorums q1 and q2 under m (or across
// C_old / C_old,new / C_new) share at least one common voter.
pub fn (m &Membership) verify_quorum_overlap(q1 []u64, q2 []u64) !bool {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized membership')
	}
	for a in q1 {
		if !m.contains_voter(a) {
			continue
		}
		for b in q2 {
			if a == b {
				return true
			}
		}
	}
	return false
}

// clone returns an independent owned copy of m.
pub fn (m Membership) clone() !Membership {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized membership')
	}
	old_v := sort_unique_u64_copy(m.old_voters)
	new_v := sort_unique_u64_copy(m.new_voters)
	return Membership{
		phase_val:   m.phase_val
		max_n:       m.max_n
		initialized: true
		old_voters:  old_v
		new_voters:  new_v
	}
}

// encoded_size returns the canonical binary byte length of m (0 if uninitialized or overflow).
pub fn (m &Membership) encoded_size() int {
	if !m.is_valid() {
		return 0
	}
	v_cnt := memory.checked_add_u64(u64(m.old_voters.len), u64(m.new_voters.len)) or {
		errors.destroy_error(err)
		return 0
	}
	v_bytes := memory.checked_mul_u64(v_cnt, 8) or {
		errors.destroy_error(err)
		return 0
	}
	total := memory.checked_add_u64(16, v_bytes) or {
		errors.destroy_error(err)
		return 0
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes m into dst in canonical binary format without mutating dst on error.
pub fn (m &Membership) encode_into(mut dst []u8) !int {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized membership')
	}
	sz := m.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for membership')
	}
	dst[0] = `S`
	dst[1] = `M`
	dst[2] = `B`
	dst[3] = `1`
	dst[4] = if m.phase_val == .joint { u8(2) } else { u8(1) }
	dst[5] = 0
	write_u16_le_at(mut dst, 6, 0)
	write_u32_le_at(mut dst, 8, u32(m.old_voters.len))
	write_u32_le_at(mut dst, 12, u32(m.new_voters.len))
	mut off := 16
	for v in m.old_voters {
		write_u64_le_at(mut dst, off, v)
		off += 8
	}
	for v in m.new_voters {
		write_u64_le_at(mut dst, off, v)
		off += 8
	}
	return sz
}

// decode_membership validates and decodes a canonical binary Membership bounded by max_nodes.
pub fn decode_membership(raw []u8, max_nodes int) !Membership {
	if max_nodes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_nodes must be positive')
	}
	if raw.len < 16 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated membership encoding')
	}
	if raw[0] != `S` || raw[1] != `M` || raw[2] != `B` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid membership magic')
	}
	phase_b := raw[4]
	if (phase_b != 1 && phase_b != 2) || raw[5] != 0 || read_u16_le_at(raw, 6) != 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid membership header')
	}
	old_len := read_u32_le_at(raw, 8)
	new_len := read_u32_le_at(raw, 12)
	if old_len == 0 || u64(old_len) > u64(max_nodes) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid membership old_len')
	}
	if phase_b == 1 && new_len != 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'simple membership must have new_len == 0')
	}
	if phase_b == 2 && (new_len == 0 || u64(new_len) > u64(max_nodes)) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid joint membership new_len')
	}
	expected := u64(16) + (u64(old_len) + u64(new_len)) * u64(8)
	if u64(raw.len) != expected {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'membership length mismatch')
	}
	mut old_v := []u64{len: int(old_len), cap: int(old_len)}
	mut ok := false
	mut new_v := []u64{len: int(new_len), cap: int(new_len)}
	defer {
		if !ok {
			if old_v.cap > 0 {
				unsafe { old_v.free() }
			}
			if new_v.cap > 0 {
				unsafe { new_v.free() }
			}
		}
	}
	mut off := 16
	mut prev := u64(0)
	for i in 0 .. int(old_len) {
		v := read_u64_le_at(raw, off)
		if v == 0 || (i > 0 && v <= prev) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'unsorted or zero voter in old_voters')
		}
		old_v[i] = v
		prev = v
		off += 8
	}
	prev = 0
	for i in 0 .. int(new_len) {
		v := read_u64_le_at(raw, off)
		if v == 0 || (i > 0 && v <= prev) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'unsorted or zero voter in new_voters')
		}
		new_v[i] = v
		prev = v
		off += 8
	}
	ok = true
	return Membership{
		phase_val:   if phase_b == 2 { MembershipPhase.joint } else { MembershipPhase.simple }
		max_n:       max_nodes
		initialized: true
		old_voters:  old_v
		new_voters:  new_v
	}
}

// destroy frees m's owned voter slices idempotently under -gc none.
pub fn (mut m Membership) destroy() {
	if !m.initialized {
		return
	}
	if m.old_voters.cap > 0 {
		unsafe { m.old_voters.free() }
	}
	if m.new_voters.cap > 0 {
		unsafe { m.new_voters.free() }
	}
	m = Membership{}
}
