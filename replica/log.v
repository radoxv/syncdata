// Persistent Raft ReplicatedLog backed by storage.journal.Journal (CRC32C) and
// SHA-256 verified ReplicaSnapshot for monotonic log compaction.
module replica

import base.errors
import inspect
import memory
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

// new_log_entry constructs an owned validated LogEntry copying payload.
pub fn new_log_entry(index u64, term u64, kind LogEntryKind, payload []u8) !LogEntry {
	if index == 0 || term == 0 || kind == .unset {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid log entry metadata')
	}
	_ = payload
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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

// new_replica_snapshot constructs and digests a validated ReplicaSnapshot.
pub fn new_replica_snapshot(last_included_index u64, last_included_term u64, membership &Membership, state_bytes []u8, max_snapshot_bytes int) !ReplicaSnapshot {
	if max_snapshot_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'max_snapshot_bytes must be positive')
	}
	if last_included_index == 0 || last_included_term == 0 || !membership.is_valid() {
		return errors.new_literal(err_snapshot_invalid, .invalid_input, 'invalid snapshot metadata or membership')
	}
	if state_bytes.len > max_snapshot_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'snapshot exceeds max_snapshot_bytes')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// clone returns an independent owned copy of s.
pub fn (s &ReplicaSnapshot) clone() !ReplicaSnapshot {
	if !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica snapshot')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	if dst.len < s.encoded_size() {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for snapshot')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_replica_snapshot decodes and SHA-256 verifies a canonical binary ReplicaSnapshot.
pub fn decode_replica_snapshot(raw []u8, max_nodes int, max_snapshot_bytes int) !ReplicaSnapshot {
	if max_nodes <= 0 || max_snapshot_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid snapshot decode limits')
	}
	if raw.len < 64 {
		return errors.new_literal(err_snapshot_corrupt, .corrupt, 'truncated replica snapshot')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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

// open_replicated_log_memory creates a fresh in-memory journal-backed ReplicatedLog.
pub fn open_replicated_log_memory(cfg ReplicatedLogConfig) !ReplicatedLog {
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// open_replicated_log_file opens or creates a file-backed durable ReplicatedLog at path.
pub fn open_replicated_log_file(path string, cfg ReplicatedLogConfig) !ReplicatedLog {
	cfg.validate()!
	if path == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'replicated log path must be non-empty')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// open_replicated_log_memory_from_bytes recovers a ReplicatedLog from persisted journal bytes.
pub fn open_replicated_log_memory_from_bytes(raw []u8, cfg ReplicatedLogConfig) !ReplicatedLog {
	cfg.validate()!
	if raw.len == 0 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'empty raw replicated log bytes')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// sync flushes the backing storage.journal.Journal to the configured durability barrier.
pub fn (mut l ReplicatedLog) sync() ! {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replicated log')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	_ = voted_for
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// mark_committed advances commit_index monotonically up to new_commit (<= last_index()).
pub fn (mut l ReplicatedLog) mark_committed(new_commit u64) ! {
	if !l.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replicated log')
	}
	if new_commit < l.commit_idx || new_commit > l.last_index() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid commit_index advancement')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// install_snapshot verifies snap and compacts the log prefix up to snap.last_included_index().
// Ignores stale snapshots (last_included_index <= snap_index) without regressing state.
pub fn (mut l ReplicatedLog) install_snapshot(snap &ReplicaSnapshot) !bool {
	if !l.initialized || !snap.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized log or snapshot')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	_ = dst
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
