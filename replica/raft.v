// Sans-I/O Raft consensus replica state machine (Ongaro & Ousterhout, 2014, §§5–8)
// enforcing election safety, §5.4.2 current-term commitment, §6 two-phase joint
// membership changes, §7 snapshot installation, and §8 quorum-confirmed ReadIndex.
module replica

import base.context as bctx
import base.errors
import kernels.bits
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
	for i in 0 .. m.entries.len {
		total = memory.checked_add_u64(total, u64(21) + u64(m.entries[i].data.len)) or {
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

fn push_u64(mut arr []u64, v u64) {
	if arr.len < arr.cap {
		arr << v
		return
	}
	new_cap := if arr.cap == 0 { 8 } else { arr.cap * 2 }
	mut next := []u64{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = v
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	unsafe {
		arr = next
	}
}

fn push_rpc_msg(mut arr []RpcMessage, msg RpcMessage) {
	if arr.len < arr.cap {
		arr << msg
		return
	}
	new_cap := if arr.cap == 0 { 8 } else { arr.cap * 2 }
	mut next := []RpcMessage{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = msg
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	unsafe {
		arr = next
	}
}

fn push_peer_progress(mut arr []PeerProgress, p PeerProgress) {
	if arr.len < arr.cap {
		arr << p
		return
	}
	new_cap := if arr.cap == 0 { 8 } else { arr.cap * 2 }
	mut next := []PeerProgress{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = p
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	unsafe {
		arr = next
	}
}

fn push_pending_read(mut arr []PendingRead, pr PendingRead) {
	if arr.len < arr.cap {
		arr << pr
		return
	}
	new_cap := if arr.cap == 0 { 8 } else { arr.cap * 2 }
	mut next := []PendingRead{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = pr
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	unsafe {
		arr = next
	}
}

fn rpc_kind_to_byte(k RpcKind) u8 {
	return match k {
		.request_vote { u8(1) }
		.request_vote_resp { u8(2) }
		.append_entries { u8(3) }
		.append_entries_resp { u8(4) }
		.install_snapshot { u8(5) }
		.install_snapshot_resp { u8(6) }
		.unset { u8(0) }
	}
}

fn byte_to_rpc_kind(b u8) !RpcKind {
	return match b {
		1 { RpcKind.request_vote }
		2 { RpcKind.request_vote_resp }
		3 { RpcKind.append_entries }
		4 { RpcKind.append_entries_resp }
		5 { RpcKind.install_snapshot }
		6 { RpcKind.install_snapshot_resp }
		else { errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid rpc kind') }
	}
}

fn compute_rpc_crc32c(buf []u8) u32 {
	mut crc := bits.crc32c_init()
	crc = bits.crc32c_update(crc, buf[0..92])
	mut zeros := []u8{len: 4}
	defer {
		unsafe { zeros.free() }
	}
	crc = bits.crc32c_update(crc, zeros)
	if buf.len > 96 {
		crc = bits.crc32c_update(crc, buf[96..])
	}
	return bits.crc32c_finalize(crc)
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
	dst[0] = `S`
	dst[1] = `R`
	dst[2] = `P`
	dst[3] = `C`
	dst[4] = rpc_kind_to_byte(m.kind)
	mut flags := u8(0)
	if m.success {
		flags |= u8(1)
	}
	if m.vote_granted {
		flags |= u8(2)
	}
	if m.has_snapshot {
		flags |= u8(4)
	}
	dst[5] = flags
	write_u16_le_at(mut dst, 6, 0)
	write_u64_le_at(mut dst, 8, m.from)
	write_u64_le_at(mut dst, 16, m.to)
	write_u64_le_at(mut dst, 24, m.term)
	write_u64_le_at(mut dst, 32, m.prev_log_index)
	write_u64_le_at(mut dst, 40, m.prev_log_term)
	write_u64_le_at(mut dst, 48, m.leader_commit)
	write_u64_le_at(mut dst, 56, m.last_log_index)
	write_u64_le_at(mut dst, 64, m.last_log_term)
	write_u64_le_at(mut dst, 72, m.match_index)
	write_u64_le_at(mut dst, 80, m.read_seq)
	write_u32_le_at(mut dst, 88, u32(m.entries.len))
	write_u32_le_at(mut dst, 92, 0)
	mut off := 96
	for ei in 0 .. m.entries.len {
		e := &m.entries[ei]
		write_u64_le_at(mut dst, off, e.idx_val)
		write_u64_le_at(mut dst, off + 8, e.term_val)
		dst[off + 16] = entry_kind_to_byte(e.kind_val)
		write_u32_le_at(mut dst, off + 17, u32(e.data.len))
		off += 21
		for i in 0 .. e.data.len {
			dst[off + i] = e.data[i]
		}
		off += e.data.len
	}
	if m.has_snapshot {
		s_sz := m.snapshot.encoded_size()
		write_u32_le_at(mut dst, off, u32(s_sz))
		off += 4
		mut s_dst := unsafe { dst[off..off + s_sz] }
		_ = m.snapshot.encode_into(mut s_dst)!
		off += s_sz
	}
	crc := compute_rpc_crc32c(dst[0..off])
	write_u32_le_at(mut dst, 92, crc)
	return off
}

// decode_rpc_message validates and decodes a canonical binary RpcMessage bounded by caller limits.
pub fn decode_rpc_message(raw []u8, max_nodes int, max_entries int, max_entry_bytes int, max_snapshot_bytes int) !RpcMessage {
	if max_nodes <= 0 || max_entries <= 0 || max_entry_bytes <= 0 || max_snapshot_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid rpc decode limits')
	}
	if raw.len < 96 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated rpc message encoding')
	}
	if raw[0] != `S` || raw[1] != `R` || raw[2] != `P` || raw[3] != `C` {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid rpc magic')
	}
	kind := byte_to_rpc_kind(raw[4])!
	flags := raw[5]
	if (flags & ~u8(7)) != 0 || read_u16_le_at(raw, 6) != 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid rpc flags or reserved field')
	}
	expected_crc := read_u32_le_at(raw, 92)
	if compute_rpc_crc32c(raw) != expected_crc {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'rpc crc32c mismatch')
	}
	from := read_u64_le_at(raw, 8)
	to := read_u64_le_at(raw, 16)
	if from == 0 || to == 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'rpc from/to must be non-zero')
	}
	term := read_u64_le_at(raw, 24)
	prev_idx := read_u64_le_at(raw, 32)
	prev_term := read_u64_le_at(raw, 40)
	leader_commit := read_u64_le_at(raw, 48)
	last_idx := read_u64_le_at(raw, 56)
	last_term := read_u64_le_at(raw, 64)
	match_idx := read_u64_le_at(raw, 72)
	read_seq := read_u64_le_at(raw, 80)
	entry_cnt := read_u32_le_at(raw, 88)
	if u64(entry_cnt) > u64(max_entries) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'rpc entry count exceeds max_entries')
	}
	has_snap := (flags & u8(4)) != 0
	if entry_cnt > 0 && kind != .append_entries {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'non-append_entries rpc carries log entries')
	}
	if has_snap != (kind == .install_snapshot) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'rpc snapshot flag disagrees with rpc kind')
	}
	if u64(entry_cnt) > u64(raw.len - 96) / u64(21) {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'rpc entry count exceeds remaining bytes')
	}
	mut ok := false
	mut entries := []LogEntry{cap: int(entry_cnt)}
	mut snap := ReplicaSnapshot{}
	defer {
		if !ok {
			for i in 0 .. entries.len {
				entries[i].destroy()
			}
			if entries.cap > 0 {
				unsafe { entries.free() }
			}
			if has_snap {
				snap.destroy()
			}
		}
	}
	mut off := 96
	for _ in 0 .. int(entry_cnt) {
		if raw.len - off < 21 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated rpc log entry header')
		}
		e_idx := read_u64_le_at(raw, off)
		e_term := read_u64_le_at(raw, off + 8)
		e_kind := byte_to_entry_kind(raw[off + 16])!
		e_len := read_u32_le_at(raw, off + 17)
		if u64(e_len) > u64(max_entry_bytes) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'rpc entry exceeds max_entry_bytes')
		}
		off += 21
		if u64(e_len) > u64(raw.len - off) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated rpc log entry payload')
		}
		entry := new_log_entry(e_idx, e_term, e_kind, raw[off..off + int(e_len)]) or {
			errors.destroy_error(err)
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'invalid rpc log entry')
		}
		push_log_entry(mut entries, entry)
		off += int(e_len)
	}
	if has_snap {
		if raw.len - off < 4 {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated rpc snapshot length')
		}
		s_len := read_u32_le_at(raw, off)
		off += 4
		if s_len == 0 || u64(s_len) > u64(raw.len - off) {
			return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated rpc snapshot payload')
		}
		snap = decode_replica_snapshot(raw[off..off + int(s_len)], max_nodes, max_snapshot_bytes)!
		off += int(s_len)
	}
	if off != raw.len {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'trailing bytes in rpc message')
	}
	ok = true
	return RpcMessage{
		kind:           kind
		from:           from
		to:             to
		term:           term
		prev_log_index: prev_idx
		prev_log_term:  prev_term
		leader_commit:  leader_commit
		last_log_index: last_idx
		last_log_term:  last_term
		match_index:    match_idx
		read_seq:       read_seq
		success:        (flags & u8(1)) != 0
		vote_granted:   (flags & u8(2)) != 0
		has_snapshot:   has_snap
		entries:        entries
		snapshot:       snap
		initialized:    true
	}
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

struct ReplicaRng {
mut:
	rng random.Rng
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
	joint_config_idx   u64
	final_config_idx   u64
	committed_cur_term bool
	election_elapsed   int
	election_target    int
	heartbeat_elapsed  int
	next_read_id       u64
	term_min_read_id   u64
	rng_box            &ReplicaRng = unsafe { nil }
	log                ReplicatedLog
	memb               Membership
	init_voters        []u64
	votes_granted      []u64
	peers              []PeerProgress
	outbound           []RpcMessage
	pending_reads      []PendingRead
}

fn build_replica_from_log(cfg ReplicaConfig, mut log ReplicatedLog) !RaftReplica {
	mut ok := false
	defer {
		if !ok {
			log.destroy()
		}
	}
	mut joint_cfg_idx := u64(0)
	mut final_cfg_idx := u64(0)
	mut memb := if log.has_snap {
		snap_m := log.latest_snap.membership().clone()!
		if snap_m.phase() == .joint {
			joint_cfg_idx = log.snapshot_index()
		} else {
			final_cfg_idx = log.snapshot_index()
		}
		snap_m
	} else {
		new_membership(cfg.voters, cfg.max_nodes)!
	}
	defer {
		if !ok {
			memb.destroy()
		}
	}
	// Replay any retained config entries on top of initial/snapshot membership.
	start_idx := log.snapshot_index() + 1
	end_idx := log.last_index()
	for idx := start_idx; idx <= end_idx; idx++ {
		ev := log.entry_view(idx)!
		if ev.kind == .config_joint || ev.kind == .config_simple {
			next_m := decode_membership(ev.payload, cfg.max_nodes)!
			memb.destroy()
			memb = next_m
			if ev.kind == .config_joint {
				joint_cfg_idx = idx
				final_cfg_idx = 0
			} else {
				final_cfg_idx = idx
			}
		}
	}
	mut init_v := sort_unique_u64_copy(cfg.voters)
	defer {
		if !ok {
			if init_v.cap > 0 {
				unsafe { init_v.free() }
			}
		}
	}
	mut rng := random.seeded(random.seed_from_u64(cfg.election_seed), cfg.rng_algorithm)!
	span := u64(cfg.election_timeout_max - cfg.election_timeout_min + 1)
	offset := int(rng.next_u64_bounded(span)!)
	target := cfg.election_timeout_min + offset
	mut rng_box := &ReplicaRng{
		rng: rng
	}
	defer {
		if !ok {
			unsafe { free(rng_box) }
		}
	}
	snap_idx := log.snapshot_index()
	ok = true
	return RaftReplica{
		node_id_val:          cfg.node_id
		max_nodes_val:        cfg.max_nodes
		max_entry_bytes_val:  cfg.max_entry_bytes
		max_append_batch_val: cfg.max_append_batch
		max_outbound_val:     cfg.max_outbound
		max_pending_reads_v:  cfg.max_pending_reads
		max_snap_bytes_val:   cfg.max_snapshot_bytes
		elec_min_val:         cfg.election_timeout_min
		elec_max_val:         cfg.election_timeout_max
		hb_interval_val:      cfg.heartbeat_interval
		initialized:          true
		role_val:             .follower
		leader_val:           0
		delivered_idx:        snap_idx
		applied_idx:          0
		joint_config_idx:     joint_cfg_idx
		final_config_idx:     final_cfg_idx
		committed_cur_term:   false
		election_elapsed:     0
		election_target:      target
		heartbeat_elapsed:    0
		next_read_id:         1
		rng_box:              rng_box
		log:                  log
		memb:                 memb
		init_voters:          init_v
		votes_granted:        []u64{cap: cfg.max_nodes}
		peers:                []PeerProgress{cap: cfg.max_nodes}
		outbound:             []RpcMessage{cap: cfg.max_outbound}
		pending_reads:        []PendingRead{cap: cfg.max_pending_reads}
	}
}

fn log_cfg_from_replica_cfg(cfg ReplicaConfig) ReplicatedLogConfig {
	return ReplicatedLogConfig{
		max_entries:        cfg.max_log_entries
		max_entry_bytes:    cfg.max_entry_bytes
		max_nodes:          cfg.max_nodes
		max_snapshot_bytes: cfg.max_snapshot_bytes
		journal:            cfg.journal
	}
}

// new_raft_replica constructs a fresh in-memory follower RaftReplica with validated cfg.
pub fn new_raft_replica(cfg ReplicaConfig) !RaftReplica {
	cfg.validate()!
	mut log := open_replicated_log_memory(log_cfg_from_replica_cfg(cfg))!
	return build_replica_from_log(cfg, mut log)
}

// open_raft_replica_file opens or recovers a file-backed durable RaftReplica at path.
pub fn open_raft_replica_file(path string, cfg ReplicaConfig) !RaftReplica {
	cfg.validate()!
	if cfg.journal.durability != .fsync_data && cfg.journal.durability != .fsync_full {
		return errors.new_literal(err_invalid_config, .invalid_input, 'file-backed raft replica requires fsync_data or fsync_full durability')
	}
	if path == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'raft replica journal path must be non-empty')
	}
	mut log := open_replicated_log_file(path, log_cfg_from_replica_cfg(cfg))!
	return build_replica_from_log(cfg, mut log)
}

// restart_raft_replica_from_bytes recovers a RaftReplica from persisted journal bytes.
pub fn restart_raft_replica_from_bytes(raw []u8, cfg ReplicaConfig) !RaftReplica {
	cfg.validate()!
	if raw.len == 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'empty raw replica journal bytes')
	}
	mut log := open_replicated_log_memory_from_bytes(raw, log_cfg_from_replica_cfg(cfg))!
	return build_replica_from_log(cfg, mut log)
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

fn (mut r RaftReplica) reset_election_target() ! {
	span := u64(r.elec_max_val - r.elec_min_val + 1)
	off := int(r.rng_box.rng.next_u64_bounded(span)!)
	r.election_target = r.elec_min_val + off
}

fn (mut r RaftReplica) clear_pending_reads() {
	for i in 0 .. r.pending_reads.len {
		if r.pending_reads[i].acks.cap > 0 {
			unsafe { r.pending_reads[i].acks.free() }
		}
	}
	r.pending_reads.clear()
}

fn (mut r RaftReplica) queue_outbound(msg RpcMessage) ! {
	if r.outbound.len >= r.max_outbound_val {
		mut m := msg
		m.destroy()
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'outbound rpc queue full')
	}
	push_rpc_msg(mut r.outbound, msg)
}

fn (mut r RaftReplica) rebuild_peers_from_membership() {
	mut next_peers := []PeerProgress{cap: r.max_nodes_val}
	last_next := r.log.last_index() + 1
	// Collect distinct voters from old_voters union new_voters.
	for v in r.memb.old_voters_view() {
		if v == r.node_id_val {
			continue
		}
		mut found := false
		for op in r.peers {
			if op.node_id == v {
				push_peer_progress(mut next_peers, op)
				found = true
				break
			}
		}
		if !found {
			push_peer_progress(mut next_peers, PeerProgress{
				node_id:     v
				next_index:  last_next
				match_index: 0
				last_read:   0
			})
		}
	}
	for v in r.memb.new_voters_view() {
		if v == r.node_id_val {
			continue
		}
		mut already := false
		for np in next_peers {
			if np.node_id == v {
				already = true
				break
			}
		}
		if already {
			continue
		}
		mut found := false
		for op in r.peers {
			if op.node_id == v {
				push_peer_progress(mut next_peers, op)
				found = true
				break
			}
		}
		if !found {
			push_peer_progress(mut next_peers, PeerProgress{
				node_id:     v
				next_index:  last_next
				match_index: 0
				last_read:   0
			})
		}
	}
	if r.peers.cap > 0 {
		unsafe { r.peers.free() }
	}
	r.peers = next_peers
}

fn (mut r RaftReplica) become_follower(term u64, leader_id u64) ! {
	if term > r.log.persisted_current_term() {
		r.log.persist_vote(term, 0)!
	}
	r.role_val = .follower
	r.leader_val = leader_id
	r.committed_cur_term = false
	r.election_elapsed = 0
	r.reset_election_target()!
	r.votes_granted.clear()
	r.peers.clear()
	r.clear_pending_reads()
}

fn (mut r RaftReplica) latest_unconfirmed_read_id() u64 {
	if r.pending_reads.len == 0 {
		return 0
	}
	return r.pending_reads[r.pending_reads.len - 1].read_id
}

fn (mut r RaftReplica) send_append_to_peer(peer_idx int, read_seq u64) ! {
	if r.outbound.len >= r.max_outbound_val {
		return
	}
	p := r.peers[peer_idx]
	cur_term := r.log.persisted_current_term()
	if p.next_index <= r.log.snapshot_index() && r.log.has_snap {
		snap_copy := r.log.latest_snap.clone()!
		msg := RpcMessage{
			kind:         .install_snapshot
			from:         r.node_id_val
			to:           p.node_id
			term:         cur_term
			has_snapshot: true
			snapshot:     snap_copy
			initialized:  true
		}
		r.queue_outbound(msg)!
		return
	}
	prev_idx := if p.next_index > 0 { p.next_index - 1 } else { 0 }
	prev_term := r.log.term_at(prev_idx)!
	last_idx := r.log.last_index()
	mut count := 0
	if p.next_index <= last_idx {
		avail := int(last_idx - p.next_index + 1)
		count = if avail < r.max_append_batch_val { avail } else { r.max_append_batch_val }
	}
	mut batch := []LogEntry{cap: count}
	mut ok := false
	defer {
		if !ok {
			for i in 0 .. batch.len {
				batch[i].destroy()
			}
			if batch.cap > 0 {
				unsafe { batch.free() }
			}
		}
	}
	for i in 0 .. count {
		ev := r.log.entry_view(p.next_index + u64(i))!
		e := new_log_entry(ev.index, ev.term, ev.kind, ev.payload)!
		push_log_entry(mut batch, e)
	}
	msg := RpcMessage{
		kind:           .append_entries
		from:           r.node_id_val
		to:             p.node_id
		term:           cur_term
		prev_log_index: prev_idx
		prev_log_term:  prev_term
		leader_commit:  r.log.commit_index()
		read_seq:       read_seq
		entries:        batch
		initialized:    true
	}
	ok = true
	r.queue_outbound(msg)!
}

fn (mut r RaftReplica) send_append_to_all(read_seq u64) ! {
	for i in 0 .. r.peers.len {
		r.send_append_to_peer(i, read_seq)!
	}
}

fn (mut r RaftReplica) maybe_finalize_joint_config(cur_term u64) ! {
	if r.role_val != .leader || r.memb.phase() != .joint || r.joint_config_idx == 0
		|| r.joint_config_idx > r.log.commit_index() {
		return
	}
	mut c_new := r.memb.finalize_joint_change()!
	mut ok_c := false
	defer {
		if !ok_c {
			c_new.destroy()
		}
	}
	enc_sz := c_new.encoded_size()
	mut payload := []u8{len: enc_sz, cap: enc_sz}
	defer {
		unsafe { payload.free() }
	}
	_ = c_new.encode_into(mut payload)!
	if r.log.last_index() == max_u64 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'raft log index exhausted')
	}
	next_idx := r.log.last_index() + 1
	mut entry := new_log_entry(next_idx, cur_term, .config_simple, payload)!
	defer {
		entry.destroy()
	}
	r.log.append(&entry)!
	r.memb.destroy()
	r.memb = c_new
	ok_c = true
	r.final_config_idx = next_idx
	r.rebuild_peers_from_membership()
	self_acks := [r.node_id_val]
	defer {
		unsafe { self_acks.free() }
	}
	if r.memb.has_quorum(self_acks) {
		r.log.mark_committed(next_idx)!
		if !r.memb.contains_voter(r.node_id_val) {
			r.become_follower(cur_term, 0)!
			return
		}
	}
	r.send_append_to_all(r.latest_unconfirmed_read_id())!
}

fn (mut r RaftReplica) advance_commit_index() ! {
	cur_term := r.log.persisted_current_term()
	last_idx := r.log.last_index()
	cur_commit := r.log.commit_index()
	mut acks := []u64{cap: r.max_nodes_val}
	defer {
		unsafe { acks.free() }
	}
	mut new_commit := cur_commit
	for n := last_idx; n > cur_commit; n-- {
		t := r.log.term_at(n)!
		if t != cur_term {
			continue
		}
		acks.clear()
		if r.memb.contains_voter(r.node_id_val) {
			push_u64(mut acks, r.node_id_val)
		}
		for p in r.peers {
			if p.match_index >= n {
				push_u64(mut acks, p.node_id)
			}
		}
		if r.memb.has_quorum(acks) {
			new_commit = n
			break
		}
	}
	if new_commit > cur_commit {
		r.log.mark_committed(new_commit)!
		r.committed_cur_term = true
		r.maybe_finalize_joint_config(cur_term)!
		if r.role_val == .leader && r.final_config_idx > 0
			&& r.log.commit_index() >= r.final_config_idx && !r.memb.contains_voter(r.node_id_val) {
			r.become_follower(cur_term, 0)!
		}
	}
}

fn (mut r RaftReplica) become_leader() ! {
	r.role_val = .leader
	r.leader_val = r.node_id_val
	r.committed_cur_term = false
	r.heartbeat_elapsed = 0
	r.term_min_read_id = r.next_read_id
	r.votes_granted.clear()
	r.clear_pending_reads()
	r.peers.clear()
	r.rebuild_peers_from_membership()
	cur_term := r.log.persisted_current_term()
	if r.log.last_index() == max_u64 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'raft log index exhausted')
	}
	noop_idx := r.log.last_index() + 1
	empty_p := []u8{}
	mut noop_e := new_log_entry(noop_idx, cur_term, .noop, empty_p)!
	defer {
		noop_e.destroy()
	}
	r.log.append(&noop_e)!
	self_acks := [r.node_id_val]
	defer {
		unsafe { self_acks.free() }
	}
	if r.memb.has_quorum(self_acks) {
		r.log.mark_committed(noop_idx)!
		r.committed_cur_term = true
	}
	r.maybe_finalize_joint_config(cur_term)!
	if r.role_val != .leader {
		return
	}
	r.send_append_to_all(0)!
}

fn (mut r RaftReplica) start_election() ! {
	new_term := r.log.persisted_current_term() + 1
	r.log.persist_vote(new_term, r.node_id_val)!
	r.role_val = .candidate
	r.leader_val = 0
	r.committed_cur_term = false
	r.election_elapsed = 0
	r.reset_election_target()!
	r.clear_pending_reads()
	r.peers.clear()
	r.votes_granted.clear()
	if r.memb.contains_voter(r.node_id_val) {
		push_u64(mut r.votes_granted, r.node_id_val)
	}
	if r.memb.has_quorum(r.votes_granted) {
		r.become_leader()!
		return
	}
	r.rebuild_peers_from_membership()
	last_idx := r.log.last_index()
	last_term := r.log.last_term()
	for p in r.peers {
		if r.outbound.len >= r.max_outbound_val {
			break
		}
		msg := RpcMessage{
			kind:           .request_vote
			from:           r.node_id_val
			to:             p.node_id
			term:           new_term
			last_log_index: last_idx
			last_log_term:  last_term
			initialized:    true
		}
		r.queue_outbound(msg)!
	}
}

fn (mut r RaftReplica) rebuild_membership_from_log() ! {
	mut joint_cfg_idx := u64(0)
	mut final_cfg_idx := u64(0)
	mut m := if r.log.has_snap {
		snap_m := r.log.latest_snap.membership().clone()!
		if snap_m.phase() == .joint {
			joint_cfg_idx = r.log.snapshot_index()
		} else {
			final_cfg_idx = r.log.snapshot_index()
		}
		snap_m
	} else {
		new_membership(r.init_voters, r.max_nodes_val)!
	}
	mut ok := false
	defer {
		if !ok {
			m.destroy()
		}
	}
	start_idx := r.log.snapshot_index() + 1
	end_idx := r.log.last_index()
	for idx := start_idx; idx <= end_idx; idx++ {
		ev := r.log.entry_view(idx)!
		if ev.kind == .config_joint || ev.kind == .config_simple {
			next_m := decode_membership(ev.payload, r.max_nodes_val)!
			m.destroy()
			m = next_m
			if ev.kind == .config_joint {
				joint_cfg_idx = idx
				final_cfg_idx = 0
			} else {
				final_cfg_idx = idx
			}
		}
	}
	r.memb.destroy()
	r.memb = m
	r.joint_config_idx = joint_cfg_idx
	r.final_config_idx = final_cfg_idx
	ok = true
}

fn (mut r RaftReplica) record_read_ack(read_seq u64, from u64, term u64) {
	if read_seq == 0 || read_seq < r.term_min_read_id || read_seq >= r.next_read_id {
		return
	}
	for i in 0 .. r.pending_reads.len {
		if r.pending_reads[i].read_id <= read_seq && r.pending_reads[i].term == term {
			mut seen := false
			for a in r.pending_reads[i].acks {
				if a == from {
					seen = true
					break
				}
			}
			if !seen {
				push_u64(mut r.pending_reads[i].acks, from)
			}
			if r.memb.has_quorum(r.pending_reads[i].acks) {
				r.pending_reads[i].confirmed = true
			}
		}
	}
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
	if r.outbound.len + r.peers.len > r.max_outbound_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'outbound rpc queue full')
	}
	if r.log.last_index() == max_u64 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'raft log index exhausted')
	}
	cur_term := r.log.persisted_current_term()
	idx := r.log.last_index() + 1
	mut entry := new_log_entry(idx, cur_term, .command, cmd)!
	defer {
		entry.destroy()
	}
	r.log.append(&entry)!
	self_acks := [r.node_id_val]
	defer {
		unsafe { self_acks.free() }
	}
	if r.memb.has_quorum(self_acks) {
		r.log.mark_committed(idx)!
		r.committed_cur_term = true
	} else {
		r.send_append_to_all(r.latest_unconfirmed_read_id())!
	}
	return idx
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
	if r.memb.phase() == .joint || r.final_config_idx > r.log.commit_index() {
		return errors.new_literal(err_membership_in_progress, .conflict, 'membership change already in progress')
	}
	if r.outbound.len + r.peers.len > r.max_outbound_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'outbound rpc queue full')
	}
	if r.log.last_index() == max_u64 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'raft log index exhausted')
	}
	validate_voter_list(next_voters, r.max_nodes_val)!
	mut joint_m := r.memb.begin_joint_change(next_voters)!
	mut ok := false
	defer {
		if !ok {
			joint_m.destroy()
		}
	}
	enc_sz := joint_m.encoded_size()
	mut payload := []u8{len: enc_sz, cap: enc_sz}
	defer {
		unsafe { payload.free() }
	}
	_ = joint_m.encode_into(mut payload)!
	cur_term := r.log.persisted_current_term()
	idx := r.log.last_index() + 1
	mut entry := new_log_entry(idx, cur_term, .config_joint, payload)!
	defer {
		entry.destroy()
	}
	r.log.append(&entry)!
	r.memb.destroy()
	r.memb = joint_m
	ok = true
	r.joint_config_idx = idx
	r.final_config_idx = 0
	r.rebuild_peers_from_membership()
	self_acks := [r.node_id_val]
	defer {
		unsafe { self_acks.free() }
	}
	if r.memb.has_quorum(self_acks) {
		r.advance_commit_index()!
	} else {
		r.send_append_to_all(r.latest_unconfirmed_read_id())!
	}
	return idx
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
	if r.outbound.len + r.peers.len > r.max_outbound_val {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'outbound rpc queue full')
	}
	if r.next_read_id == max_u64 {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'read_id counter exhausted')
	}
	rid := r.next_read_id
	r.next_read_id++
	mut acks := []u64{cap: r.max_nodes_val}
	mut ok := false
	defer {
		if !ok && acks.cap > 0 {
			unsafe { acks.free() }
		}
	}
	if r.memb.contains_voter(r.node_id_val) {
		push_u64(mut acks, r.node_id_val)
	}
	confirmed := r.memb.has_quorum(acks)
	push_pending_read(mut r.pending_reads, PendingRead{
		read_id:    rid
		read_index: r.log.commit_index()
		term:       r.log.persisted_current_term()
		confirmed:  confirmed
		acks:       acks
	})
	ok = true
	if !confirmed {
		r.send_append_to_all(rid)!
	}
	return rid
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
	if mode == .local_stale_read {
		return ReadResult{
			read_index:      r.applied_idx
			applied_index:   r.applied_idx
			term:            r.log.persisted_current_term()
			mode:            .local_stale_read
			is_linearizable: false
		}
	}
	if r.role_val != .leader {
		return errors.new_literal(err_read_not_confirmed, .unavailable, 'replica is no longer leader')
	}
	cur_term := r.log.persisted_current_term()
	mut found_idx := -1
	for i in 0 .. r.pending_reads.len {
		if r.pending_reads[i].read_id == read_id {
			found_idx = i
			break
		}
	}
	if found_idx < 0 {
		return errors.new_literal(err_read_not_confirmed, .unavailable, 'read_id not found or invalidated')
	}
	pr := &r.pending_reads[found_idx]
	if pr.term != cur_term || !pr.confirmed || !r.memb.has_quorum(pr.acks)
		|| r.applied_idx < pr.read_index {
		return errors.new_literal(err_read_not_confirmed, .unavailable, 'read_index not yet confirmed or applied')
	}
	res := ReadResult{
		read_index:      pr.read_index
		applied_index:   r.applied_idx
		term:            cur_term
		mode:            .leader_linearizable_read_index
		is_linearizable: true
	}
	if r.pending_reads[found_idx].acks.cap > 0 {
		unsafe { r.pending_reads[found_idx].acks.free() }
	}
	for i := found_idx; i + 1 < r.pending_reads.len; i++ {
		r.pending_reads[i] = r.pending_reads[i + 1]
	}
	r.pending_reads.trim(r.pending_reads.len - 1)
	return res
}

// tick_election advances r's election timer by 1 tick, starting an election on expiry.
pub fn (mut r RaftReplica) tick_election() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if r.role_val == .leader {
		return
	}
	r.election_elapsed++
	if r.election_elapsed >= r.election_target {
		if r.memb.contains_voter(r.node_id_val) {
			r.start_election()!
		} else {
			r.election_elapsed = 0
		}
	}
}

// tick_heartbeat advances r's leader heartbeat timer by 1 tick, queueing AppendEntries heartbeats.
pub fn (mut r RaftReplica) tick_heartbeat() ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if r.role_val != .leader {
		return
	}
	r.heartbeat_elapsed++
	if r.heartbeat_elapsed >= r.hb_interval_val {
		r.heartbeat_elapsed = 0
		r.send_append_to_all(r.latest_unconfirmed_read_id())!
	}
}

fn validate_membership_payload(data []u8, kind LogEntryKind, max_nodes int) ! {
	mut valid_m := decode_membership(data, max_nodes)!
	phase := valid_m.phase()
	valid_m.destroy()
	if (kind == .config_joint && phase != .joint) || (kind == .config_simple && phase != .simple) {
		return errors.new_literal(err_invalid_membership, .invalid_input, 'membership phase disagrees with log entry kind')
	}
}

fn (r &RaftReplica) prevalidate_inbound_rpc(msg &RpcMessage) ! {
	match msg.kind {
		.request_vote {
			if r.outbound.len >= r.max_outbound_val {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'outbound rpc queue full')
			}
		}
		.append_entries {
			if r.outbound.len >= r.max_outbound_val {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'outbound rpc queue full')
			}
			if msg.entries.len > 0 {
				if msg.prev_log_index == max_u64 {
					return errors.new_literal(err_log_gap, .conflict, 'append_entries prev_log_index overflow')
				}
				mut expected_idx := msg.prev_log_index + 1
				mut prev_e_term := msg.prev_log_term
				for i in 0 .. msg.entries.len {
					me := &msg.entries[i]
					if !me.is_valid() || me.term_val > msg.term {
						return errors.new_literal(err_invalid_input, .invalid_input, 'invalid append_entries entry or term exceeds rpc term')
					}
					if me.idx_val != expected_idx {
						return errors.new_literal(err_log_gap, .conflict, 'non-contiguous entry index in append_entries')
					}
					if me.term_val < prev_e_term {
						return errors.new_literal(err_term_regression, .conflict, 'term regression in append_entries batch')
					}
					if me.data.len > r.max_entry_bytes_val {
						return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'append_entries entry exceeds max_entry_bytes')
					}
					if me.kind_val == .config_joint || me.kind_val == .config_simple {
						validate_membership_payload(me.data, me.kind_val, r.max_nodes_val)!
					}
					if expected_idx == max_u64 && i + 1 < msg.entries.len {
						return errors.new_literal(err_log_gap, .conflict, 'append_entries index overflow')
					}
					expected_idx++
					prev_e_term = me.term_val
				}
			}
		}
		.install_snapshot {
			if r.outbound.len >= r.max_outbound_val {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'outbound rpc queue full')
			}
			if !msg.has_snapshot || !msg.snapshot.is_valid()
				|| msg.snapshot.last_included_index() == max_u64 {
				return errors.new_literal(err_snapshot_invalid, .invalid_input, 'install_snapshot requires a valid snapshot')
			}
			msg.snapshot.verify()!
		}
		.unset {
			return errors.new_literal(err_invalid_input, .invalid_input, 'unset rpc kind')
		}
		else {}
	}
}

// step processes one inbound Sans-I/O Raft RpcMessage and updates r's state and outbound queue.
// Persists term, vote, and entries to ReplicatedLog before queueing outbound responses.
// Step-down from .leader immediately invalidates all pending ReadIndex rounds.
pub fn (mut r RaftReplica) step(msg &RpcMessage) ! {
	if !r.initialized || !msg.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica or rpc message')
	}
	if msg.to != r.node_id_val {
		return errors.new_literal(err_invalid_input, .invalid_input, 'rpc recipient does not match node_id')
	}
	r.prevalidate_inbound_rpc(msg)!
	if msg.term > r.log.persisted_current_term() {
		r.become_follower(msg.term, 0)!
	}
	my_term := r.log.persisted_current_term()
	match msg.kind {
		.request_vote {
			mut grant := false
			if msg.term == my_term {
				voted := r.log.persisted_voted_for()
				can_vote := (voted == 0 || voted == msg.from)
				my_last_term := r.log.last_term()
				my_last_idx := r.log.last_index()
				up_to_date := msg.last_log_term > my_last_term
					|| (msg.last_log_term == my_last_term && msg.last_log_index >= my_last_idx)
				if can_vote && up_to_date {
					r.log.persist_vote(my_term, msg.from)!
					r.election_elapsed = 0
					grant = true
				}
			}
			resp := RpcMessage{
				kind:         .request_vote_resp
				from:         r.node_id_val
				to:           msg.from
				term:         my_term
				vote_granted: grant
				initialized:  true
			}
			r.queue_outbound(resp)!
		}
		.request_vote_resp {
			if r.role_val != .candidate || msg.term != my_term || !msg.vote_granted {
				return
			}
			mut seen := false
			for v in r.votes_granted {
				if v == msg.from {
					seen = true
					break
				}
			}
			if !seen && r.memb.contains_voter(msg.from) {
				push_u64(mut r.votes_granted, msg.from)
			}
			if r.memb.has_quorum(r.votes_granted) {
				r.become_leader()!
			}
		}
		.append_entries {
			if msg.term < my_term {
				resp := RpcMessage{
					kind:        .append_entries_resp
					from:        r.node_id_val
					to:          msg.from
					term:        my_term
					match_index: 0
					read_seq:    msg.read_seq
					success:     false
					initialized: true
				}
				r.queue_outbound(resp)!
				return
			}
			if r.role_val != .follower {
				r.become_follower(msg.term, msg.from)!
			} else {
				r.leader_val = msg.from
				r.election_elapsed = 0
			}
			if !r.log.matches(msg.prev_log_index, msg.prev_log_term) {
				resp := RpcMessage{
					kind:        .append_entries_resp
					from:        r.node_id_val
					to:          msg.from
					term:        my_term
					match_index: r.log.last_index()
					read_seq:    msg.read_seq
					success:     false
					initialized: true
				}
				r.queue_outbound(resp)!
				return
			}
			mut trunc_from := u64(0)
			mut append_cnt := 0
			for i in 0 .. msg.entries.len {
				me := &msg.entries[i]
				if me.idx_val <= r.log.snapshot_index() {
					if me.idx_val == r.log.snapshot_index() && me.term_val != r.log.snapshot_term() {
						return errors.new_literal(err_committed_truncation, .conflict, 'append_entries conflicts with snapshot term')
					}
					continue
				}
				if trunc_from == 0 && me.idx_val <= r.log.last_index() {
					ex_term := r.log.term_at(me.idx_val)!
					if ex_term == me.term_val {
						continue
					}
					if me.idx_val <= r.log.commit_index() {
						return errors.new_literal(err_committed_truncation, .conflict, 'append_entries conflicts with committed log entry')
					}
					trunc_from = me.idx_val
				}
				append_cnt++
			}
			base_retained := if trunc_from > 0 {
				int(trunc_from - r.log.snapshot_index() - 1)
			} else {
				r.log.entries.len
			}
			if base_retained + append_cnt > r.log.cfg.max_entries {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'append_entries exceeds max_log_entries')
			}
			for i in 0 .. msg.entries.len {
				me := &msg.entries[i]
				if me.idx_val <= r.log.snapshot_index() {
					continue
				}
				if me.idx_val <= r.log.last_index() {
					ex_term := r.log.term_at(me.idx_val)!
					if ex_term == me.term_val {
						continue
					}
					r.log.truncate_from(me.idx_val)!
					r.rebuild_membership_from_log()!
				}
				r.log.append(me)!
				if me.kind_val == .config_joint || me.kind_val == .config_simple {
					next_m := decode_membership(me.data, r.max_nodes_val)!
					r.memb.destroy()
					r.memb = next_m
					if me.kind_val == .config_joint {
						r.joint_config_idx = me.idx_val
						r.final_config_idx = 0
					} else {
						r.final_config_idx = me.idx_val
					}
				}
			}
			last_new := if msg.entries.len > 0 {
				msg.entries[msg.entries.len - 1].idx_val
			} else {
				msg.prev_log_index
			}
			target_commit := if msg.leader_commit < last_new {
				msg.leader_commit
			} else {
				last_new
			}
			if target_commit > r.log.commit_index() {
				r.log.mark_committed(target_commit)!
			}
			resp := RpcMessage{
				kind:        .append_entries_resp
				from:        r.node_id_val
				to:          msg.from
				term:        my_term
				match_index: last_new
				read_seq:    msg.read_seq
				success:     true
				initialized: true
			}
			r.queue_outbound(resp)!
		}
		.append_entries_resp {
			if r.role_val != .leader || msg.term != my_term {
				return
			}
			mut pi := -1
			for i in 0 .. r.peers.len {
				if r.peers[i].node_id == msg.from {
					pi = i
					break
				}
			}
			if pi < 0 {
				return
			}
			if msg.success {
				if msg.match_index > r.log.last_index() {
					return
				}
				if msg.match_index > r.peers[pi].match_index {
					r.peers[pi].match_index = msg.match_index
					r.peers[pi].next_index = msg.match_index + 1
				}
				r.advance_commit_index()!
				if r.role_val != .leader {
					return
				}
				if msg.read_seq > 0 {
					r.record_read_ack(msg.read_seq, msg.from, my_term)
				}
				mut cur_pi := -1
				for i in 0 .. r.peers.len {
					if r.peers[i].node_id == msg.from {
						cur_pi = i
						break
					}
				}
				if cur_pi >= 0 && r.peers[cur_pi].next_index <= r.log.last_index() {
					r.send_append_to_peer(cur_pi, r.latest_unconfirmed_read_id())!
				}
			} else {
				if r.peers[pi].next_index > 1 {
					if msg.match_index < max_u64 && msg.match_index + 1 < r.peers[pi].next_index {
						r.peers[pi].next_index = msg.match_index + 1
					} else {
						r.peers[pi].next_index--
					}
					if r.peers[pi].next_index == 0 {
						r.peers[pi].next_index = 1
					}
				}
				r.send_append_to_peer(pi, r.latest_unconfirmed_read_id())!
			}
		}
		.install_snapshot {
			if msg.term < my_term {
				resp := RpcMessage{
					kind:        .install_snapshot_resp
					from:        r.node_id_val
					to:          msg.from
					term:        my_term
					match_index: r.log.snapshot_index()
					initialized: true
				}
				r.queue_outbound(resp)!
				return
			}
			if r.role_val != .follower {
				r.become_follower(msg.term, msg.from)!
			} else {
				r.leader_val = msg.from
				r.election_elapsed = 0
			}
			if msg.has_snapshot {
				installed := r.log.install_snapshot(&msg.snapshot)!
				if installed {
					r.rebuild_membership_from_log()!
					s_idx := r.log.snapshot_index()
					if r.delivered_idx < s_idx {
						r.delivered_idx = s_idx
					}
				}
			}
			resp := RpcMessage{
				kind:        .install_snapshot_resp
				from:        r.node_id_val
				to:          msg.from
				term:        my_term
				match_index: r.log.snapshot_index()
				initialized: true
			}
			r.queue_outbound(resp)!
		}
		.install_snapshot_resp {
			if r.role_val != .leader || msg.term != my_term {
				return
			}
			if msg.match_index > r.log.last_index() {
				return
			}
			for i in 0 .. r.peers.len {
				if r.peers[i].node_id == msg.from {
					if msg.match_index > r.peers[i].match_index {
						r.peers[i].match_index = msg.match_index
						r.peers[i].next_index = msg.match_index + 1
					}
					r.advance_commit_index()!
					if r.role_val != .leader {
						return
					}
					mut cur_pi := -1
					for j in 0 .. r.peers.len {
						if r.peers[j].node_id == msg.from {
							cur_pi = j
							break
						}
					}
					if cur_pi >= 0 && r.peers[cur_pi].next_index <= r.log.last_index() {
						r.send_append_to_peer(cur_pi, 0)!
					}
					break
				}
			}
		}
		.unset {
			return errors.new_literal(err_invalid_input, .invalid_input, 'unset rpc kind')
		}
	}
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
// Refuses to release outbound RPCs under .buffered_write if journal state is not yet synced.
pub fn (mut r RaftReplica) pop_outbound() !(RpcMessage, bool) {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if r.outbound.len == 0 {
		return RpcMessage{}, false
	}
	if r.log.cfg.journal.durability == .buffered_write
		&& r.log.synced_journal_seq() < r.log.jnl.last_seq() {
		return errors.new_literal(err_read_not_confirmed, .unavailable, 'unflushed journal state must be synced before sending outbound RPC')
	}
	msg := r.outbound[0]
	for i := 0; i + 1 < r.outbound.len; i++ {
		r.outbound[i] = r.outbound[i + 1]
	}
	r.outbound.trim(r.outbound.len - 1)
	return msg, true
}

// pending_snapshot returns a cloned ReplicaSnapshot if a newer snapshot is persisted in the log
// than has been acknowledged via ack_applied(), or (ReplicaSnapshot{}, false) otherwise.
pub fn (r &RaftReplica) pending_snapshot() !(ReplicaSnapshot, bool) {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if r.log.has_snap && r.applied_idx < r.log.snapshot_index() {
		return r.log.latest_snap.clone()!, true
	}
	return ReplicaSnapshot{}, false
}

// next_committed_entry delivers the next committed LogEntry (delivered_index + 1) to the host
// state machine without advancing applied_index; call ack_applied(entry.index()) once applied.
// Blocks entry delivery while a persisted snapshot awaits host restoration and ack_applied().
pub fn (mut r RaftReplica) next_committed_entry() !(LogEntry, bool) {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if r.log.has_snap && r.applied_idx < r.log.snapshot_index() {
		return LogEntry{}, false
	}
	if r.delivered_idx < r.log.snapshot_index() {
		r.delivered_idx = r.log.snapshot_index()
	}
	if r.delivered_idx >= r.log.commit_index() {
		return LogEntry{}, false
	}
	next_idx := r.delivered_idx + 1
	ev := r.log.entry_view(next_idx)!
	entry := new_log_entry(ev.index, ev.term, ev.kind, ev.payload)!
	r.delivered_idx = next_idx
	return entry, true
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
	r.applied_idx = index
}

fn (mut r RaftReplica) install_created_snapshot(snap &ReplicaSnapshot) ! {
	_ = r.log.install_snapshot(snap)!
}

// create_snapshot builds a SHA-256 verified ReplicaSnapshot at applied_index and compacts the log.
pub fn (mut r RaftReplica) create_snapshot(state_bytes []u8) !ReplicaSnapshot {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica')
	}
	if r.applied_idx == 0 || r.applied_idx <= r.log.snapshot_index() {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'no newly applied entries to snapshot')
	}
	snap_term := r.log.term_at(r.applied_idx)!
	mut m := if r.log.has_snap {
		r.log.latest_snap.membership().clone()!
	} else {
		new_membership(r.init_voters, r.max_nodes_val)!
	}
	mut ok := false
	defer {
		if !ok {
			m.destroy()
		}
	}
	start_idx := r.log.snapshot_index() + 1
	for idx := start_idx; idx <= r.applied_idx; idx++ {
		ev := r.log.entry_view(idx)!
		if ev.kind == .config_joint || ev.kind == .config_simple {
			next_m := decode_membership(ev.payload, r.max_nodes_val)!
			m.destroy()
			m = next_m
		}
	}
	mut snap := new_replica_snapshot_val(r.applied_idx, snap_term, m, state_bytes, r.max_snap_bytes_val)!
	defer {
		if !ok {
			snap.destroy()
		}
	}
	r.install_created_snapshot(&snap)!
	ok = true
	m.destroy()
	return snap
}

// install_snapshot verifies and installs snap monotonically into r's log and membership.
pub fn (mut r RaftReplica) install_snapshot(snap &ReplicaSnapshot) !bool {
	if !r.initialized || !snap.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized raft replica or snapshot')
	}
	installed := r.log.install_snapshot(snap)!
	if installed {
		r.rebuild_membership_from_log()!
		s_idx := r.log.snapshot_index()
		if r.delivered_idx < s_idx {
			r.delivered_idx = s_idx
		}
	}
	return installed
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
	if r.init_voters.cap > 0 {
		unsafe { r.init_voters.free() }
	}
	if r.rng_box != unsafe { nil } {
		unsafe { free(r.rng_box) }
	}
	r.memb.destroy()
	r.log.destroy()
	r = RaftReplica{}
}
