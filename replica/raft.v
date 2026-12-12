// Sans-I/O Raft consensus replica state machine (Ongaro & Ousterhout, 2014, §§5–8)
// enforcing election safety, §5.4.2 current-term commitment, §6 two-phase joint
// membership changes, §7 snapshot installation, and §8 quorum-confirmed ReadIndex.
module replica

import base.context as bctx
import base.errors
import kernels.random
import memory
import storage.journal

// Role enumerates the standard Raft node states.
// Zero value .unset fails closed.
pub enum Role {
	unset
	follower
	candidate
	leader
}

// ConsistencyMode selects explicit read consistency guarantees on RaftReplica.
// Zero value .unset fails closed; unverified clock leases are intentionally absent.
pub enum ConsistencyMode {
	unset
	leader_linearizable_read_index
	local_stale_read
}

// RpcKind identifies a Sans-I/O Raft protocol message.
// Zero value .unset fails closed.
pub enum RpcKind {
	unset
	request_vote
	request_vote_resp
	append_entries
	append_entries_resp
	install_snapshot
	install_snapshot_resp
}

// ReplicaStatus is a value snapshot returned by RaftReplica.status().
pub struct ReplicaStatus {
pub:
	node_id          u64
	role             Role
	current_term     u64
	voted_for        u64
	leader_id        u64
	commit_index     u64
	applied_index    u64
	last_log_index   u64
	last_log_term    u64
	snapshot_index   u64
	snapshot_term    u64
	membership_phase MembershipPhase
	voter_count      int
}

// ReadResult describes an answered ReadIndex or explicit stale local read.
pub struct ReadResult {
pub:
	read_index      u64
	applied_index   u64
	term            u64
	mode            ConsistencyMode
	is_linearizable bool
}

// RpcMessage is an owned Sans-I/O Raft RPC emitted or consumed by RaftReplica.
// Single owner; call destroy() idempotently under -gc none.
pub struct RpcMessage {
pub:
	kind           RpcKind
	from           u64
	to             u64
	term           u64
	prev_log_index u64
	prev_log_term  u64
	leader_commit  u64
	last_log_index u64
	last_log_term  u64
	match_index    u64
	read_seq       u64
	success        bool
	vote_granted   bool
	has_snapshot   bool
mut:
	entries     []LogEntry
	snapshot    ReplicaSnapshot
	initialized bool
}

// is_valid reports whether m has a non-unset kind and valid sender/recipient IDs.
pub fn (m &RpcMessage) is_valid() bool {
	return m.initialized && m.kind != .unset && m.from != 0 && m.to != 0
}

// entry_count returns the number of Raft log entries carried by an AppendEntries message.
pub fn (m &RpcMessage) entry_count() int {
	return m.entries.len
}

// entry_at returns a borrowed LogEntryView for the i-th entry in m.
pub fn (m &RpcMessage) entry_at(i int) !LogEntryView {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized rpc message')
	}
	if i < 0 || i >= m.entries.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'rpc entry index out of bounds')
	}
	e := &m.entries[i]
	return LogEntryView{
		index:   e.idx_val
		term:    e.term_val
		kind:    e.kind_val
		payload: e.data
	}
}

// snapshot_clone returns an owned copy of the ReplicaSnapshot carried by an InstallSnapshot RPC.
pub fn (m &RpcMessage) snapshot_clone() !ReplicaSnapshot {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized rpc message')
	}
	if !m.has_snapshot || !m.snapshot.is_valid() {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'rpc message does not carry a snapshot')
	}
	return m.snapshot.clone()
}

// encoded_size returns the canonical binary wire size of m in bytes (0 if uninitialized or overflow).
pub fn (m &RpcMessage) encoded_size() int {
	if !m.is_valid() {
		return 0
	}
	mut total := u64(96)
	for e in m.entries {
		total = memory.checked_add_u64(total, u64(21) + u64(e.data.len)) or {
			errors.destroy_error(err)
			return 0
		}
	}
	if m.has_snapshot {
		s_sz := m.snapshot.encoded_size()
		if s_sz <= 0 {
			return 0
		}
		total = memory.checked_add_u64(total, u64(4) + u64(s_sz)) or {
			errors.destroy_error(err)
			return 0
		}
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes m into dst in canonical binary wire format so host transports can
// send Raft RPCs across process boundaries without mutating dst on error.
pub fn (m &RpcMessage) encode_into(mut dst []u8) !int {
	if !m.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized rpc message')
	}
	sz := m.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for rpc message')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_rpc_message validates and decodes a canonical binary RpcMessage bounded by caller limits.
pub fn decode_rpc_message(raw []u8, max_nodes int, max_entries int, max_entry_bytes int, max_snapshot_bytes int) !RpcMessage {
	if max_nodes <= 0 || max_entries <= 0 || max_entry_bytes <= 0 || max_snapshot_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid rpc decode limits')
	}
	if raw.len < 96 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated rpc message encoding')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy frees m's owned entries and snapshot idempotently under -gc none.
pub fn (mut m RpcMessage) destroy() {
	if !m.initialized {
		return
	}
	for i in 0 .. m.entries.len {
		m.entries[i].destroy()
	}
	if m.entries.cap > 0 {
		unsafe { m.entries.free() }
	}
	if m.has_snapshot {
		m.snapshot.destroy()
	}
	m = RpcMessage{}
}

// ReplicaConfig configures node identity, initial voters, bounds, deterministic election RNG,
// heartbeat/election ticks, pending ReadIndex cap, AppendEntries batch cap, and backing journal.
pub struct ReplicaConfig {
pub:
	node_id              u64
	voters               []u64
	election_seed        u64
	rng_algorithm        random.Algorithm
	max_nodes            int
	max_log_entries      int
	max_entry_bytes      int
	max_append_batch     int
	max_outbound         int
	max_pending_reads    int
	max_snapshot_bytes   int
	election_timeout_min int
	election_timeout_max int
	heartbeat_interval   int
	journal              journal.JournalConfig
}

// validate checks every node, voter list (non-zero, unique), RNG, timeout, capacity, and journal invariant.
pub fn (c ReplicaConfig) validate() ! {
	if c.node_id == 0 || c.rng_algorithm == .unset || c.max_nodes <= 0 || c.max_log_entries <= 0
		|| c.max_entry_bytes <= 0 || c.max_append_batch <= 0 || c.max_outbound <= 0
		|| c.max_pending_reads <= 0 || c.max_snapshot_bytes <= 0 || c.heartbeat_interval <= 0
		|| c.election_timeout_min <= c.heartbeat_interval
		|| c.election_timeout_max < c.election_timeout_min {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid raft replica config')
	}
	validate_voter_list(c.voters, c.max_nodes)!
	c.journal.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid replica journal config')
	}
}

struct PeerProgress {
mut:
	node_id     u64
	next_index  u64
	match_index u64
	last_read   u64
}

struct PendingRead {
mut:
	read_id    u64
	read_index u64
	term       u64
	confirmed  bool
	acks       []u64
}

// RaftReplica is a single-owner Sans-I/O Raft consensus replica backed by ReplicatedLog.
// Stores scalar-only configuration limits (never retains borrowed caller voter slices).
// Persists term, vote, and log entries to ReplicatedLog BEFORE queueing outbound RPCs.
// Call destroy() idempotently under -gc none.
pub struct RaftReplica {
	node_id_val          u64
	max_nodes_val        int
	max_entry_bytes_val  int
	max_append_batch_val int
	max_outbound_val     int
	max_pending_reads_v  int
	max_snap_bytes_val   int
	elec_min_val         int
	elec_max_val         int
	hb_interval_val      int
	initialized          bool
mut:
	role_val           Role
	leader_val         u64
	delivered_idx      u64
	applied_idx        u64
	committed_cur_term bool
	election_elapsed   int
	election_target    int
	heartbeat_elapsed  int
	next_read_id       u64
	rng                random.Rng
	log                ReplicatedLog
	memb               Membership
	votes_granted      []u64
	peers              []PeerProgress
	outbound           []RpcMessage
	pending_reads      []PendingRead
}

// new_raft_replica constructs a fresh in-memory follower RaftReplica with validated cfg.
pub fn new_raft_replica(cfg ReplicaConfig) !RaftReplica {
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// open_raft_replica_file opens or recovers a file-backed durable RaftReplica at path.
pub fn open_raft_replica_file(path string, cfg ReplicaConfig) !RaftReplica {
	cfg.validate()!
	if path == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'raft replica journal path must be non-empty')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// restart_raft_replica_from_bytes recovers a RaftReplica from persisted journal bytes.
pub fn restart_raft_replica_from_bytes(raw []u8, cfg ReplicaConfig) !RaftReplica {
	cfg.validate()!
	if raw.len == 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'empty raw replica journal bytes')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether r was constructed validly and not destroyed.
pub fn (r &RaftReplica) is_initialized() bool {
	return r.initialized
}

// status returns an immutable ReplicaStatus snapshot of r's current protocol state.
pub fn (r &RaftReplica) status() ReplicaStatus {
	if !r.initialized {
		return ReplicaStatus{}
	}
	return ReplicaStatus{
		node_id:          r.node_id_val
		role:             r.role_val
		current_term:     r.log.persisted_current_term()
		voted_for:        r.log.persisted_voted_for()
		leader_id:        r.leader_val
		commit_index:     r.log.commit_index()
		applied_index:    r.applied_idx
		last_log_index:   r.log.last_index()
		last_log_term:    r.log.last_term()
		snapshot_index:   r.log.snapshot_index()
		snapshot_term:    r.log.snapshot_term()
		membership_phase: r.memb.phase()
		voter_count:      r.memb.voter_count()
	}
}

// membership returns a borrowed reference to r's active Membership.
pub fn (r &RaftReplica) membership() &Membership {
	return &r.memb
}

// propose appends a client command on the leader in current_term, persists it, and queues AppendEntries RPCs.
// Fails with err_not_leader if r is not currently .leader.
pub fn (mut r RaftReplica) propose(cmd []u8) !u64 {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if r.role_val != .leader {
		return errors.new_literal(err_not_leader, .conflict, 'propose requires leader role')
	}
	if cmd.len > r.max_entry_bytes_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'command exceeds max_entry_bytes')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// propose_membership_change initiates Raft §6 two-phase joint consensus by appending a
// .config_joint entry. Rejects non-leaders (err_not_leader) and concurrent transitions
// (err_membership_in_progress).
pub fn (mut r RaftReplica) propose_membership_change(next_voters []u64) !u64 {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if r.role_val != .leader {
		return errors.new_literal(err_not_leader, .conflict, 'membership change requires leader role')
	}
	if r.memb.phase() == .joint {
		return errors.new_literal(err_membership_in_progress, .conflict, 'membership change already in progress')
	}
	validate_voter_list(next_voters, r.max_nodes_val)!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// request_read_index initiates a Raft §8 quorum-confirmed ReadIndex round on the leader.
// Checks ctx cancellation/deadline first, fails with err_not_leader on non-leaders,
// err_read_not_confirmed if leader has not yet committed an entry in current_term,
// and err_limit_exceeded if max_pending_reads is reached.
pub fn (mut r RaftReplica) request_read_index(ctx &bctx.Context) !u64 {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == bctx.err_canceled {
			return errors.new_literal(err_canceled, .canceled, 'read_index canceled')
		}
		if code == bctx.err_deadline_exceeded {
			return errors.new_literal(err_deadline_exceeded, .timeout, 'read_index deadline exceeded')
		}
		return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
	}
	if r.role_val != .leader {
		return errors.new_literal(err_not_leader, .conflict, 'read_index requires leader role')
	}
	if !r.committed_cur_term {
		return errors.new_literal(err_read_not_confirmed, .unavailable, 'leader has not committed an entry in current term')
	}
	if r.pending_reads.len >= r.max_pending_reads_v {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'max_pending_reads reached')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// complete_read evaluates and retires a read under an explicit ConsistencyMode.
// Under .leader_linearizable_read_index, fails closed with err_read_not_confirmed unless
// r is still .leader in the same term, read_id received a fresh distinct-voter quorum
// heartbeat ack under the active configuration, AND applied_index >= read_index.
// Under .local_stale_read, returns immediately with is_linearizable == false.
pub fn (mut r RaftReplica) complete_read(read_id u64, mode ConsistencyMode) !ReadResult {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if mode == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'unset consistency mode')
	}
	_ = read_id
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// tick_election advances r's election timer by 1 tick, starting an election on expiry.
pub fn (mut r RaftReplica) tick_election() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// tick_heartbeat advances r's leader heartbeat timer by 1 tick, queueing AppendEntries heartbeats.
pub fn (mut r RaftReplica) tick_heartbeat() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// step processes one inbound Sans-I/O Raft RpcMessage and updates r's state and outbound queue.
// Persists term, vote, and entries to ReplicatedLog before queueing outbound responses.
// Step-down from .leader immediately invalidates all pending ReadIndex rounds.
pub fn (mut r RaftReplica) step(msg &RpcMessage) ! {
	if !r.initialized || !msg.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica or rpc message')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// sync flushes r's backing ReplicatedLog journal to its configured DurabilityMode barrier.
pub fn (mut r RaftReplica) sync() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	return r.log.sync()
}

// outbound_count returns the number of queued outbound RpcMessages awaiting delivery.
pub fn (r &RaftReplica) outbound_count() int {
	return r.outbound.len
}

// pop_outbound pops the oldest queued outbound RpcMessage, or returns (RpcMessage{}, false) when empty.
pub fn (mut r RaftReplica) pop_outbound() !(RpcMessage, bool) {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// next_committed_entry delivers the next committed LogEntry (delivered_index + 1) to the host
// state machine without advancing applied_index; call ack_applied(entry.index()) once applied.
pub fn (mut r RaftReplica) next_committed_entry() !(LogEntry, bool) {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// ack_applied records host state-machine application up to index (monotonic, <= max(delivered_index, snapshot_index)).
pub fn (mut r RaftReplica) ack_applied(index u64) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	upper := if r.delivered_idx > r.log.snapshot_index() {
		r.delivered_idx
	} else {
		r.log.snapshot_index()
	}
	if index < r.applied_idx || index > upper {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid ack_applied index')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// create_snapshot builds a SHA-256 verified ReplicaSnapshot at applied_index and compacts the log.
pub fn (mut r RaftReplica) create_snapshot(state_bytes []u8) !ReplicaSnapshot {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	_ = state_bytes
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// install_snapshot verifies and installs snap monotonically into r's log and membership.
pub fn (mut r RaftReplica) install_snapshot(snap &ReplicaSnapshot) !bool {
	if !r.initialized || !snap.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica or snapshot')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// journal_size_bytes returns the current valid byte size of r's backing journal.
pub fn (r &RaftReplica) journal_size_bytes() u64 {
	if !r.initialized {
		return 0
	}
	return r.log.journal_size_bytes()
}

// copy_journal_bytes_into copies r's backing journal bytes into dst without mutating dst on error.
pub fn (r &RaftReplica) copy_journal_bytes_into(mut dst []u8) !int {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	return r.log.copy_journal_bytes_into(mut dst)
}

// destroy frees r's log, membership, queues, and peer state idempotently under -gc none.
pub fn (mut r RaftReplica) destroy() {
	if !r.initialized {
		return
	}
	for i in 0 .. r.outbound.len {
		r.outbound[i].destroy()
	}
	if r.outbound.cap > 0 {
		unsafe { r.outbound.free() }
	}
	for i in 0 .. r.pending_reads.len {
		if r.pending_reads[i].acks.cap > 0 {
			unsafe { r.pending_reads[i].acks.free() }
		}
	}
	if r.pending_reads.cap > 0 {
		unsafe { r.pending_reads.free() }
	}
	if r.votes_granted.cap > 0 {
		unsafe { r.votes_granted.free() }
	}
	if r.peers.cap > 0 {
		unsafe { r.peers.free() }
	}
	r.memb.destroy()
	r.log.destroy()
	r = RaftReplica{}
}
