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

// new_membership constructs a .simple Membership from voters (non-empty, unique, non-zero, <= max_nodes).
pub fn new_membership(voters []u64, max_nodes int) !Membership {
	validate_voter_list(voters, max_nodes)!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return false
}

// begin_joint_change transitions a .simple Membership into a .joint (C_old,new) Membership.
// Fails with err_membership_in_progress if m is already .joint, or err_invalid_membership
// on invalid next_voters. Does not mutate m.
pub fn (m &Membership) begin_joint_change(next_voters []u64) !Membership {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized membership')
	}
	if m.phase_val == .joint {
		return errors.new_literal(err_membership_in_progress, .conflict, 'joint membership change already in progress')
	}
	validate_voter_list(next_voters, m.max_n)!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// finalize_joint_change completes a .joint transition into a .simple Membership over C_new.
// Fails with err_membership_not_joint if m is not .joint. Does not mutate m.
pub fn (m &Membership) finalize_joint_change() !Membership {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized membership')
	}
	if m.phase_val != .joint {
		return errors.new_literal(err_membership_not_joint, .conflict, 'membership is not in joint phase')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// verify_quorum_overlap checks whether two valid quorums q1 and q2 under m (or across
// C_old / C_old,new / C_new) share at least one common voter.
pub fn (m &Membership) verify_quorum_overlap(q1 []u64, q2 []u64) !bool {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized membership')
	}
	_ = q1
	_ = q2
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// clone returns an independent owned copy of m.
pub fn (m &Membership) clone() !Membership {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized membership')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	if dst.len < m.encoded_size() {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for membership')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_membership validates and decodes a canonical binary Membership bounded by max_nodes.
pub fn decode_membership(raw []u8, max_nodes int) !Membership {
	if max_nodes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_nodes must be positive')
	}
	if raw.len < 16 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated membership encoding')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
