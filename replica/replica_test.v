module replica

import base.context as bctx
import base.errors
import os
import storage.journal

fn unit_journal_cfg() journal.JournalConfig {
	return journal.JournalConfig{
		durability:       .memory_only
		checksum:         .crc32c
		recovery:         .strict_fail
		max_record_bytes: 8192
		max_total_bytes:  131072
	}
}

fn unit_file_journal_cfg() journal.JournalConfig {
	return journal.JournalConfig{
		durability:       .fsync_full
		checksum:         .crc32c
		recovery:         .strict_fail
		max_record_bytes: 8192
		max_total_bytes:  131072
	}
}

fn unit_replica_cfg(node_id u64, voters []u64, seed u64, batch int) ReplicaConfig {
	return ReplicaConfig{
		node_id:              node_id
		voters:               voters
		election_seed:        seed
		rng_algorithm:        .pcg32_v1
		max_nodes:            8
		max_log_entries:      64
		max_entry_bytes:      512
		max_append_batch:     batch
		max_outbound:         32
		max_pending_reads:    8
		max_snapshot_bytes:   4096
		election_timeout_min: 3
		election_timeout_max: 5
		heartbeat_interval:   1
		journal:              unit_journal_cfg()
	}
}

fn test_membership_and_joint_quorum() ! {
	v_bad_zero := [u64(1), 0]
	defer {
		unsafe { v_bad_zero.free() }
	}
	if mut bad := new_membership(v_bad_zero, 8) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_membership
		errors.destroy_error(err)
	}

	v_dup := [u64(2), 2]
	defer {
		unsafe { v_dup.free() }
	}
	if mut bad := new_membership(v_dup, 8) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_membership
		errors.destroy_error(err)
	}

	v_old := [u64(3), 1, 2]
	v_new := [u64(2), 3, 4]
	defer {
		unsafe {
			v_old.free()
			v_new.free()
		}
	}
	mut m := new_membership(v_old, 8)!
	defer {
		m.destroy()
	}
	assert m.is_valid()
	assert m.phase() == .simple
	assert m.voter_count() == 3

	// Simple quorum ignores duplicates and non-voters.
	acks_dup := [u64(1), 1, 99]
	defer {
		unsafe { acks_dup.free() }
	}
	assert !m.has_quorum(acks_dup)

	mut jm := m.begin_joint_change(v_new)!
	defer {
		jm.destroy()
	}
	assert jm.phase() == .joint
	assert jm.voter_count() == 4

	// Overlapping joint change fails.
	if mut bad_j := jm.begin_joint_change(v_old) {
		bad_j.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_membership_in_progress
		errors.destroy_error(err)
	}

	// Finalize on .simple fails.
	if mut bad_f := m.finalize_joint_change() {
		bad_f.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_membership_not_joint
		errors.destroy_error(err)
	}

	// Joint quorum requires majority in BOTH old and new.
	only_old := [u64(1), 2]
	both_maj := [u64(1), 2, 4]
	defer {
		unsafe {
			only_old.free()
			both_maj.free()
		}
	}
	assert !jm.has_quorum(only_old)
	assert jm.has_quorum(both_maj)

	mut fm := jm.finalize_joint_change()!
	defer {
		fm.destroy()
	}
	assert fm.phase() == .simple
	assert fm.voter_count() == 3

	// Encode/decode round-trip.
	sz := jm.encoded_size()
	mut buf := []u8{len: sz}
	defer {
		unsafe { buf.free() }
	}
	_ = jm.encode_into(mut buf)!
	mut dec := decode_membership(buf, 8)!
	defer {
		dec.destroy()
	}
	assert dec.phase() == .joint
	assert dec.voter_count() == 4
}

fn test_replicated_log_invariants_and_file_recovery() ! {
	lcfg := ReplicatedLogConfig{
		max_entries:        32
		max_entry_bytes:    256
		max_nodes:          8
		max_snapshot_bytes: 2048
		journal:            unit_journal_cfg()
	}
	mut log := open_replicated_log_memory(lcfg)!
	defer {
		log.destroy()
	}
	log.persist_vote(1, 2)!
	if _ := log.persist_vote(0, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_term_regression
		errors.destroy_error(err)
	}

	p1 := [u8(`a`), `1`]
	p2 := [u8(`b`), `2`]
	defer {
		unsafe {
			p1.free()
			p2.free()
		}
	}
	mut e1 := new_log_entry(1, 1, .command, p1)!
	mut e2 := new_log_entry(2, 2, .command, p2)!
	mut e_gap := new_log_entry(4, 2, .command, p1)!
	mut e_reg := new_log_entry(3, 1, .command, p1)!
	defer {
		e1.destroy()
		e2.destroy()
		e_gap.destroy()
		e_reg.destroy()
	}
	log.append(&e1)!
	log.append(&e2)!
	if _ := log.append(&e_gap) {
		assert false
	} else {
		assert errors.code_of(err) == err_log_gap
		errors.destroy_error(err)
	}
	if _ := log.append(&e_reg) {
		assert false
	} else {
		assert errors.code_of(err) == err_term_regression
		errors.destroy_error(err)
	}

	log.mark_committed(1)!
	if _ := log.truncate_from(1) {
		assert false
	} else {
		assert errors.code_of(err) == err_committed_truncation
		errors.destroy_error(err)
	}
	log.truncate_from(2)!
	assert log.last_index() == 1

	// Reopen from journal bytes.
	jsz := int(log.journal_size_bytes())
	mut jbytes := []u8{len: jsz}
	defer {
		unsafe { jbytes.free() }
	}
	_ = log.copy_journal_bytes_into(mut jbytes)!
	mut rec := open_replicated_log_memory_from_bytes(jbytes, lcfg)!
	defer {
		rec.destroy()
	}
	assert rec.persisted_current_term() == 1
	assert rec.persisted_voted_for() == 2
	assert rec.last_index() == 1

	// File-backed ReplicatedLog & RaftReplica test using os.temp_dir().
	tmp_dir := os.temp_dir()
	defer {
		unsafe { tmp_dir.free() }
	}
	fname := 'syncdata_raft_test_log_${os.getpid()}.jnl'
	defer {
		unsafe { fname.free() }
	}
	fpath := '${tmp_dir}/${fname}'
	defer {
		os.rm(fpath) or {}
		unsafe { fpath.free() }
	}
	flcfg := ReplicatedLogConfig{
		max_entries:        32
		max_entry_bytes:    256
		max_nodes:          8
		max_snapshot_bytes: 2048
		journal:            unit_file_journal_cfg()
	}
	{
		mut flog := open_replicated_log_file(fpath, flcfg)!
		defer {
			flog.destroy()
		}
		flog.persist_vote(3, 1)!
		flog.append(&e1)!
		flog.sync()!
	}
	mut flog2 := open_replicated_log_file(fpath, flcfg)!
	defer {
		flog2.destroy()
	}
	assert flog2.persisted_current_term() == 3
	assert flog2.persisted_voted_for() == 1
	assert flog2.last_index() == 1
}

fn test_rpc_wire_roundtrip_destroy_sender_before_step() ! {
	voters := [u64(1), 2, 3]
	defer {
		unsafe { voters.free() }
	}
	mut n1 := new_raft_replica(unit_replica_cfg(1, voters, 11, 4))!
	mut n2 := new_raft_replica(unit_replica_cfg(2, voters, 22, 4))!
	defer {
		n1.destroy()
		n2.destroy()
	}
	for _ in 0 .. 6 {
		n1.tick_election()!
		if n1.outbound_count() > 0 {
			break
		}
	}
	assert n1.outbound_count() > 0
	mut wire := []u8{}
	defer {
		if wire.cap > 0 {
			unsafe { wire.free() }
		}
	}
	mut msg, has := n1.pop_outbound()!
	assert has
	sz := msg.encoded_size()
	wire = []u8{len: sz, cap: sz}
	_ = msg.encode_into(mut wire)!
	// Destroy sender message BEFORE receiver decodes and steps.
	msg.destroy()

	mut dec := decode_rpc_message(wire, 8, 16, 512, 4096)!
	defer {
		dec.destroy()
	}
	if dec.to == 2 {
		n2.step(&dec)!
		assert n2.outbound_count() == 1
	}

	// 1-byte-short encode_into fails atomically without touching dst.
	mut short := []u8{len: sz - 1, init: u8(0xaa)}
	defer {
		unsafe { short.free() }
	}
	if _ := dec.encode_into(mut short) {
		assert false
	} else {
		assert errors.code_of(err) == err_buffer_too_small
		assert short[0] == 0xaa
		errors.destroy_error(err)
	}

	// Single-bit tamper fails closed with err_corrupt_encoding.
	wire[wire.len - 1] ^= 0x01
	if mut bad := decode_rpc_message(wire, 8, 16, 512, 4096) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}
}

fn test_raft_figure8_current_term_commit_and_crash_no_double_vote() ! {
	voters := [u64(1), 2, 3]
	defer {
		unsafe { voters.free() }
	}
	// Pre-populate node 1 and node 2 with an uncommitted term-1 entry at index 1.
	mut n1 := new_raft_replica(unit_replica_cfg(1, voters, 1, 1))!
	mut n2 := new_raft_replica(unit_replica_cfg(2, voters, 2, 1))!
	mut n3 := new_raft_replica(unit_replica_cfg(3, voters, 3, 1))!
	defer {
		n1.destroy()
		n2.destroy()
		n3.destroy()
	}
	payload := [u8(`f`), `8`]
	defer {
		unsafe { payload.free() }
	}
	mut e1 := new_log_entry(1, 1, .command, payload)!
	defer {
		e1.destroy()
	}
	n1.log.persist_vote(1, 1)!
	n1.log.append(&e1)!
	n2.log.persist_vote(1, 1)!
	n2.log.append(&e1)!

	// Node 2 starts election in term 2, gets vote from node 3, becomes leader,
	// and appends a term-2 .noop at index 2.
	for _ in 0 .. 6 {
		n2.tick_election()!
		if n2.status().role == .candidate {
			break
		}
	}
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 3 {
			n3.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n3.pop_outbound()!
		if !ok {
			break
		}
		n2.step(&m)!
		m.destroy()
	}
	assert n2.status().role == .leader
	assert n2.status().current_term == 2
	assert n2.status().last_log_index == 2

	// With max_append_batch == 1, n2 initially probes prev_log_index=1 which n3 rejects,
	// then sends index 1 (term 1) which n3 accepts.
	for _ in 0 .. 2 {
		for {
			mut m, ok := n2.pop_outbound()!
			if !ok {
				break
			}
			if m.to == 3 {
				n3.step(&m)!
			}
			m.destroy()
		}
		for {
			mut m, ok := n3.pop_outbound()!
			if !ok {
				break
			}
			n2.step(&m)!
			m.destroy()
		}
	}
	// Quorum (n2 + n3) now has index 1 (term 1), but Raft §5.4.2 forbids committing it yet!
	assert n2.status().commit_index == 0

	// Next AppendEntries from n2 to n3 carries index 2 (term 2). Once n3 ACKs, BOTH commit!
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 3 {
			n3.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n3.pop_outbound()!
		if !ok {
			break
		}
		n2.step(&m)!
		m.destroy()
	}
	assert n2.status().commit_index == 2

	// Crash-recovery no-double-vote test: n3 voted for n2 in term 2.
	jsz := int(n3.journal_size_bytes())
	mut jbuf := []u8{len: jsz}
	defer {
		unsafe { jbuf.free() }
	}
	_ = n3.copy_journal_bytes_into(mut jbuf)!
	mut n3_restarted := restart_raft_replica_from_bytes(jbuf, unit_replica_cfg(3, voters, 3, 1))!
	defer {
		n3_restarted.destroy()
	}
	// Candidate 1 asks n3_restarted for a vote in term 2 -> must deny!
	mut rv := RpcMessage{
		kind:           .request_vote
		from:           1
		to:             3
		term:           2
		last_log_index: 2
		last_log_term:  2
		initialized:    true
	}
	defer {
		rv.destroy()
	}
	n3_restarted.step(&rv)!
	mut rv_resp, has_resp := n3_restarted.pop_outbound()!
	defer {
		rv_resp.destroy()
	}
	assert has_resp
	assert !rv_resp.vote_granted
}

fn test_read_index_lagging_applied_and_step_down_invalidation() ! {
	voters := [u64(1), 2, 3]
	defer {
		unsafe { voters.free() }
	}
	mut n1 := new_raft_replica(unit_replica_cfg(1, voters, 42, 8))!
	mut n2 := new_raft_replica(unit_replica_cfg(2, voters, 43, 8))!
	mut n3 := new_raft_replica(unit_replica_cfg(3, voters, 44, 8))!
	defer {
		n1.destroy()
		n2.destroy()
		n3.destroy()
	}
	// Elect n1.
	for _ in 0 .. 6 {
		n1.tick_election()!
		if n1.status().role == .candidate {
			break
		}
	}
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 2 {
			n2.step(&m)!
		} else {
			n3.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		n1.step(&m)!
		m.destroy()
	}
	assert n1.status().role == .leader
	// Replicate .noop so committed_cur_term becomes true.
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 2 {
			n2.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		n1.step(&m)!
		m.destroy()
	}
	assert n1.status().commit_index == 1

	ctx := bctx.background()
	// Request ReadIndex while applied_index == 0 < read_index == 1.
	rid := n1.request_read_index(&ctx)!
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 2 {
			n2.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		n1.step(&m)!
		m.destroy()
	}
	// Confirmed by quorum, but applied_index < read_index -> must fail with err_read_not_confirmed!
	if _ := n1.complete_read(rid, .leader_linearizable_read_index) {
		assert false
	} else {
		assert errors.code_of(err) == err_read_not_confirmed
		errors.destroy_error(err)
	}
	// Stale read succeeds with is_linearizable == false.
	stale := n1.complete_read(rid, .local_stale_read)!
	assert !stale.is_linearizable

	// Now apply committed entry and ack_applied -> ReadIndex succeeds!
	mut ce, has_ce := n1.next_committed_entry()!
	assert has_ce
	n1.ack_applied(ce.index())!
	ce.destroy()
	lin := n1.complete_read(rid, .leader_linearizable_read_index)!
	assert lin.is_linearizable

	// Start another ReadIndex, then force step-down via higher-term RequestVote -> invalidated!
	rid2 := n1.request_read_index(&ctx)!
	mut higher_rv := RpcMessage{
		kind:           .request_vote
		from:           2
		to:             1
		term:           n1.status().current_term + 1
		last_log_index: 1
		last_log_term:  1
		initialized:    true
	}
	defer {
		higher_rv.destroy()
	}
	n1.step(&higher_rv)!
	assert n1.status().role == .follower
	if _ := n1.complete_read(rid2, .leader_linearizable_read_index) {
		assert false
	} else {
		assert errors.code_of(err) == err_read_not_confirmed
		errors.destroy_error(err)
	}
}

fn sim_worker(seed u64) bool {
	cfg := ClusterSimConfig{
		seed:                 seed
		rng_algorithm:        .pcg32_v1
		node_count:           3
		initial_voter_count:  3
		max_log_entries:      64
		max_entry_bytes:      128
		max_append_batch:     4
		max_outbound:         32
		max_pending_reads:    8
		max_snapshot_bytes:   2048
		max_in_flight_rpcs:   64
		base_latency_ns:      100
		max_jitter_ns:        50
		tick_ns:              100
		election_timeout_min: 6
		election_timeout_max: 14
		heartbeat_interval:   1
		safety_policy:        .check_every_step
		journal:              unit_journal_cfg()
	}
	mut cs := new_cluster_sim(cfg) or {
		errors.destroy_error(err)
		return false
	}
	defer {
		cs.destroy()
	}
	ctx := bctx.background()
	_ = cs.run_until_leader(&ctx, 60) or {
		errors.destroy_error(err)
		return false
	}
	cmd := [u8(`t`), `s`, `a`, `n`]
	defer {
		unsafe { cmd.free() }
	}
	_ = cs.propose_on_leader(cmd) or {
		errors.destroy_error(err)
		return false
	}
	rep := cs.run_scenario(&ctx, ClusterRunOptions{
		max_ticks:       30
		liveness_policy: .require_leader
	}) or {
		errors.destroy_error(err)
		return false
	}
	return rep.leader_id != 0 && rep.safety_checks > 0
}

fn test_concurrent_independent_simulations_tsan() {
	mut t1 := spawn sim_worker(101)
	mut t2 := spawn sim_worker(202)
	mut t3 := spawn sim_worker(303)
	mut t4 := spawn sim_worker(404)
	assert t1.wait()
	assert t2.wait()
	assert t3.wait()
	assert t4.wait()
}

fn test_partial_batch_stale_suffix_match_index() ! {
	voters := [u64(1), 2, 3]
	p := [u8(`d`), `a`, `t`, `a`]
	defer {
		unsafe {
			voters.free()
			p.free()
		}
	}
	lcfg := ReplicatedLogConfig{
		max_entries:        64
		max_entry_bytes:    512
		max_nodes:          8
		max_snapshot_bytes: 4096
		journal:            unit_journal_cfg()
	}
	// Leader 1 has [1:t1, 2:t2, 3:t2] and is leader in term 2 (via 1->2 election).
	mut l1 := open_replicated_log_memory(lcfg)!
	defer {
		l1.destroy()
	}
	l1.persist_vote(1, 1)!
	mut e1 := new_log_entry(1, 1, .command, p)!
	defer {
		e1.destroy()
	}
	l1.append(&e1)!
	mut j1 := []u8{len: int(l1.journal_size_bytes())}
	defer {
		unsafe { j1.free() }
	}
	_ = l1.copy_journal_bytes_into(mut j1)!
	mut n1 := restart_raft_replica_from_bytes(j1, unit_replica_cfg(1, voters, 11, 1))!
	mut n3 := new_raft_replica(unit_replica_cfg(3, voters, 33, 1))!
	defer {
		n1.destroy()
		n3.destroy()
	}
	for _ in 0 .. 6 {
		n1.tick_election()!
		if n1.status().role == .candidate {
			break
		}
	}
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 3 {
			n3.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n3.pop_outbound()!
		if !ok {
			break
		}
		n1.step(&m)!
		m.destroy()
	}
	assert n1.status().role == .leader
	// n1 now has [1:t1, 2:t2(.noop)]; propose index 3 (term 2).
	_ = n1.propose(p)!
	assert n1.status().last_log_index == 3
	// Drain n1 outbound so we can deliver a controlled AppendEntries(prev=1, entries=[]).
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		m.destroy()
	}

	// Follower 2 has stale divergent suffix [1:t1, 2:t1, 3:t1].
	mut l2 := open_replicated_log_memory(lcfg)!
	defer {
		l2.destroy()
	}
	l2.persist_vote(1, 2)!
	mut e2 := new_log_entry(2, 1, .command, p)!
	mut e3 := new_log_entry(3, 1, .command, p)!
	defer {
		e2.destroy()
		e3.destroy()
	}
	l2.append(&e1)!
	l2.append(&e2)!
	l2.append(&e3)!
	mut j2 := []u8{len: int(l2.journal_size_bytes())}
	defer {
		unsafe { j2.free() }
	}
	_ = l2.copy_journal_bytes_into(mut j2)!
	mut n2 := restart_raft_replica_from_bytes(j2, unit_replica_cfg(2, voters, 22, 1))!
	defer {
		n2.destroy()
	}

	// Send AppendEntries(prev=1, prev_term=1, entries=[]) to n2 (does NOT truncate 2..3).
	mut ae := RpcMessage{
		kind:           .append_entries
		from:           1
		to:             2
		term:           2
		prev_log_index: 1
		prev_log_term:  1
		leader_commit:  0
		entries:        []LogEntry{}
		initialized:    true
	}
	defer {
		ae.destroy()
	}
	n2.step(&ae)!
	mut aer, has_aer := n2.pop_outbound()!
	assert has_aer
	defer {
		aer.destroy()
	}
	// Crucial check: match_index MUST be 1 (last_new), NOT 3 (n2.log.last_index())!
	assert aer.success
	assert aer.match_index == 1

	// Feed aer to n1: n1 MUST NOT commit index 2 or 3!
	n1.step(&aer)!
	assert n1.status().commit_index == 0
}

fn test_durability_barriers_and_buffered_write_crash_recovery() ! {
	tmp_dir := os.temp_dir()
	defer {
		unsafe { tmp_dir.free() }
	}
	fname := 'syncdata_durability_barrier_${os.getpid()}.jnl'
	defer {
		unsafe { fname.free() }
	}
	fpath := '${tmp_dir}/${fname}'
	defer {
		if os.exists(fpath) {
			os.rm(fpath) or { errors.destroy_error(err) }
		}
		unsafe { fpath.free() }
	}
	voters := [u64(1), 2, 3]
	defer {
		unsafe { voters.free() }
	}
	bad_jcfgs := [
		journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  32768
		},
		journal.JournalConfig{
			durability:       .buffered_write
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  32768
		},
	]
	defer {
		unsafe { bad_jcfgs.free() }
	}
	for bad_jcfg in bad_jcfgs {
		bad_lcfg := ReplicatedLogConfig{
			max_entries:        16
			max_entry_bytes:    128
			max_nodes:          8
			max_snapshot_bytes: 1024
			journal:            bad_jcfg
		}
		if mut bad_log := open_replicated_log_file(fpath, bad_lcfg) {
			bad_log.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_config
			errors.destroy_error(err)
		}
		mut bad_rcfg := unit_replica_cfg(1, voters, 1, 2)
		bad_rcfg = ReplicaConfig{
			...bad_rcfg
			journal: bad_lcfg.journal
		}
		if mut bad_rep := open_raft_replica_file(fpath, bad_rcfg) {
			bad_rep.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_invalid_config
			errors.destroy_error(err)
		}
	}

	// RaftReplica.pop_outbound() must fail closed under .buffered_write until sync().
	buf_jcfg := journal.JournalConfig{
		durability:       .buffered_write
		checksum:         .crc32c
		recovery:         .strict_fail
		max_record_bytes: 8192
		max_total_bytes:  131072
	}
	mut bcfg := unit_replica_cfg(1, voters, 1, 2)
	bcfg = ReplicaConfig{
		...bcfg
		journal: buf_jcfg
	}
	mut br := new_raft_replica(bcfg)!
	defer {
		br.destroy()
	}
	for _ in 0 .. 6 {
		br.tick_election()!
		if br.outbound_count() > 0 {
			break
		}
	}
	assert br.outbound_count() > 0
	if mut m, _ := br.pop_outbound() {
		m.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_read_not_confirmed
		errors.destroy_error(err)
	}
	br.sync()!
	mut m_ok, has_m := br.pop_outbound()!
	assert has_m
	m_ok.destroy()

	// ClusterSim under .buffered_write: unsynced write disappears on crash, synced write survives.
	sim_cfg := ClusterSimConfig{
		seed:                 42
		rng_algorithm:        .pcg32_v1
		node_count:           3
		initial_voter_count:  3
		max_log_entries:      64
		max_entry_bytes:      256
		max_append_batch:     4
		max_outbound:         32
		max_pending_reads:    8
		max_snapshot_bytes:   2048
		max_in_flight_rpcs:   64
		base_latency_ns:      100
		max_jitter_ns:        50
		tick_ns:              100
		election_timeout_min: 6
		election_timeout_max: 12
		heartbeat_interval:   1
		safety_policy:        .check_every_step
		journal:              buf_jcfg
	}
	mut cs := new_cluster_sim(sim_cfg)!
	defer {
		cs.destroy()
	}
	ctx := bctx.background()
	lid := cs.run_until_leader(&ctx, 50)!
	_ = cs.run_scenario(&ctx, ClusterRunOptions{
		max_ticks:       10
		liveness_policy: .require_leader
	})!
	base_idx := cs.node_status(lid)!.last_log_index
	c_unsynced := [u8(`u`), `n`, `s`]
	c_synced := [u8(`s`), `y`, `n`]
	defer {
		unsafe {
			c_unsynced.free()
			c_synced.free()
		}
	}
	u_idx := cs.propose_on_leader(c_unsynced)!
	assert u_idx == base_idx + 1
	// Crash before sync/step -> unsynced write must disappear!
	cs.crash_node(lid)!
	cs.restart_node(lid)!
	assert cs.node_status(lid)!.last_log_index == base_idx

	// Now wait for leader again, propose, sync via step() -> synced write survives crash!
	lid2 := cs.run_until_leader(&ctx, 50)!
	s_idx := cs.propose_on_leader(c_synced)!
	cs.step(&ctx)!
	cs.crash_node(lid2)!
	cs.restart_node(lid2)!
	assert cs.node_status(lid2)!.last_log_index >= s_idx
}

fn test_snapshot_install_suffix_term_check_and_reopen() ! {
	voters := [u64(1), 2, 3]
	p := [u8(`x`)]
	st := [u8(`s`)]
	defer {
		unsafe {
			voters.free()
			p.free()
			st.free()
		}
	}
	mut m_ptr := &Membership{}
	unsafe {
		*m_ptr = new_membership(voters, 8)!
	}
	defer {
		m_ptr.destroy()
		unsafe { free(m_ptr) }
	}
	lcfg := ReplicatedLogConfig{
		max_entries:        32
		max_entry_bytes:    256
		max_nodes:          8
		max_snapshot_bytes: 2048
		journal:            unit_journal_cfg()
	}
	mut e1_ptr := &LogEntry{}
	mut e2_ptr := &LogEntry{}
	mut e3_ptr := &LogEntry{}
	mut e3_t1_ptr := &LogEntry{}
	unsafe {
		*e1_ptr = new_log_entry(1, 1, .command, p)!
		*e2_ptr = new_log_entry(2, 1, .command, p)!
		*e3_ptr = new_log_entry(3, 2, .command, p)!
		*e3_t1_ptr = new_log_entry(3, 1, .command, p)!
	}
	defer {
		e1_ptr.destroy()
		e2_ptr.destroy()
		e3_ptr.destroy()
		e3_t1_ptr.destroy()
		unsafe {
			free(e1_ptr)
			free(e2_ptr)
			free(e3_ptr)
			free(e3_t1_ptr)
		}
	}

	// 1. Matching term retains suffix (idx 3) and reopens cleanly.
	mut log_match := &ReplicatedLog{}
	defer {
		log_match.destroy()
		unsafe { free(log_match) }
	}
	unsafe {
		*log_match = open_replicated_log_memory(lcfg)!
	}
	log_match.append(e1_ptr)!
	log_match.append(e2_ptr)!
	log_match.append(e3_ptr)!
	mut snap_match_ptr := &ReplicaSnapshot{}
	defer {
		snap_match_ptr.destroy()
		unsafe { free(snap_match_ptr) }
	}
	unsafe {
		*snap_match_ptr = new_replica_snapshot(2, 1, m_ptr, st, 2048)!
	}
	inst_m := log_match.install_snapshot(snap_match_ptr)!
	assert inst_m
	assert log_match.snapshot_index() == 2
	assert log_match.last_index() == 3
	ev_m := log_match.entry_view(3)!
	assert ev_m.term == 2
	mut jm := []u8{len: int(log_match.journal_size_bytes())}
	defer {
		unsafe { jm.free() }
	}
	_ = log_match.copy_journal_bytes_into(mut jm)!
	mut rec_m := &ReplicatedLog{}
	defer {
		rec_m.destroy()
		unsafe { free(rec_m) }
	}
	unsafe {
		*rec_m = open_replicated_log_memory_from_bytes(jm, lcfg)!
	}
	assert rec_m.snapshot_index() == 2
	assert rec_m.last_index() == 3
	ev_rm := rec_m.entry_view(3)!
	assert ev_rm.term == 2

	// 2. Conflicting term discards ALL entries (and fails closed if <= commit_idx).
	mut log_conf := &ReplicatedLog{}
	defer {
		log_conf.destroy()
		unsafe { free(log_conf) }
	}
	unsafe {
		*log_conf = open_replicated_log_memory(lcfg)!
	}
	log_conf.append(e1_ptr)!
	log_conf.append(e2_ptr)!
	log_conf.append(e3_t1_ptr)!
	mut snap_conf_ptr := &ReplicaSnapshot{}
	defer {
		snap_conf_ptr.destroy()
		unsafe { free(snap_conf_ptr) }
	}
	unsafe {
		*snap_conf_ptr = new_replica_snapshot(2, 2, m_ptr, st, 2048)!
	}
	inst_c := log_conf.install_snapshot(snap_conf_ptr)!
	assert inst_c
	assert log_conf.snapshot_index() == 2
	assert log_conf.snapshot_term() == 2
	assert log_conf.last_index() == 2
	mut jc := []u8{len: int(log_conf.journal_size_bytes())}
	defer {
		unsafe { jc.free() }
	}
	_ = log_conf.copy_journal_bytes_into(mut jc)!
	mut rec_c := &ReplicatedLog{}
	defer {
		rec_c.destroy()
		unsafe { free(rec_c) }
	}
	unsafe {
		*rec_c = open_replicated_log_memory_from_bytes(jc, lcfg)!
	}
	assert rec_c.snapshot_index() == 2
	assert rec_c.snapshot_term() == 2
	assert rec_c.last_index() == 2

	// Committed prefix conflict fails closed with err_snapshot_invalid.
	mut log_comm := &ReplicatedLog{}
	defer {
		log_comm.destroy()
		unsafe { free(log_comm) }
	}
	unsafe {
		*log_comm = open_replicated_log_memory(lcfg)!
	}
	log_comm.append(e1_ptr)!
	log_comm.append(e2_ptr)!
	log_comm.mark_committed(2)!
	if _ := log_comm.install_snapshot(snap_conf_ptr) {
		assert false
	} else {
		assert errors.code_of(err) == err_snapshot_invalid
		errors.destroy_error(err)
	}
}

fn test_pending_snapshot_gates_apply_and_read_index() ! {
	voters := [u64(1)]
	cmd := [u8(`a`), `b`]
	st := [u8(`s`), `t`]
	defer {
		unsafe {
			voters.free()
			cmd.free()
			st.free()
		}
	}
	mut r := new_raft_replica(unit_replica_cfg(1, voters, 7, 4))!
	defer {
		r.destroy()
	}
	for _ in 0 .. 6 {
		r.tick_election()!
		if r.status().role == .leader {
			break
		}
	}
	assert r.status().role == .leader
	_ = r.propose(cmd)!
	for {
		mut ce, ok := r.next_committed_entry()!
		if !ok {
			break
		}
		r.ack_applied(ce.index())!
		ce.destroy()
	}
	mut snap := r.create_snapshot(st)!
	snap_idx := snap.last_included_index()
	snap.destroy()

	// Recover from journal bytes: applied_index must be 0 until pending_snapshot is acked.
	mut jb := []u8{len: int(r.journal_size_bytes())}
	defer {
		unsafe { jb.free() }
	}
	_ = r.copy_journal_bytes_into(mut jb)!
	mut rec := restart_raft_replica_from_bytes(jb, unit_replica_cfg(1, voters, 8, 4))!
	defer {
		rec.destroy()
	}
	assert rec.status().snapshot_index == snap_idx
	assert rec.status().applied_index == 0
	mut ce_pre, ok_pre := rec.next_committed_entry()!
	if ok_pre {
		ce_pre.destroy()
		assert false
	}
	// Elect 1-node leader; ReadIndex must fail until pending_snapshot is consumed and acked.
	for _ in 0 .. 6 {
		rec.tick_election()!
		if rec.status().role == .leader {
			break
		}
	}
	assert rec.status().role == .leader
	ctx := bctx.background()
	rid := rec.request_read_index(&ctx)!
	if _ := rec.complete_read(rid, .leader_linearizable_read_index) {
		assert false
	} else {
		assert errors.code_of(err) == err_read_not_confirmed
		errors.destroy_error(err)
	}
	mut ps, has_ps := rec.pending_snapshot()!
	assert has_ps
	assert ps.last_included_index() == snap_idx
	ps.destroy()
	rec.ack_applied(snap_idx)!
	assert rec.status().applied_index == snap_idx

	// Now next_committed_entry delivers .noop; after ack_applied, ReadIndex succeeds.
	for {
		mut ce, ok := rec.next_committed_entry()!
		if !ok {
			break
		}
		rec.ack_applied(ce.index())!
		ce.destroy()
	}
	lin := rec.complete_read(rid, .leader_linearizable_read_index)!
	assert lin.is_linearizable
}

fn test_joint_consensus_ack_peer_rebuild_no_oob() ! {
	old_v := [u64(1), 2, 3]
	new_v := [u64(1), 4, 5]
	defer {
		unsafe {
			old_v.free()
			new_v.free()
		}
	}
	mut n1 := new_raft_replica(unit_replica_cfg(1, old_v, 11, 4))!
	mut n2 := new_raft_replica(unit_replica_cfg(2, old_v, 22, 4))!
	defer {
		n1.destroy()
		n2.destroy()
	}
	for _ in 0 .. 6 {
		n1.tick_election()!
		if n1.status().role == .candidate {
			break
		}
	}
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 2 {
			n2.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		n1.step(&m)!
		m.destroy()
	}
	assert n1.status().role == .leader
	// Commit .noop via n2.
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 2 {
			n2.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		n1.step(&m)!
		m.destroy()
	}
	j_idx := n1.propose_membership_change(new_v)!
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		m.destroy()
	}
	// Feed synthetic ACKs for j_idx from node 2 and node 4 (rebuilds peers, removing 2 & 3).
	mut ack2 := RpcMessage{
		kind:        .append_entries_resp
		from:        2
		to:          1
		term:        n1.status().current_term
		match_index: j_idx
		success:     true
		initialized: true
	}
	mut ack4 := RpcMessage{
		kind:        .append_entries_resp
		from:        4
		to:          1
		term:        n1.status().current_term
		match_index: j_idx
		success:     true
		initialized: true
	}
	defer {
		ack2.destroy()
		ack4.destroy()
	}
	n1.step(&ack4)!
	n1.step(&ack2)!
	assert n1.status().membership_phase == .simple
	assert n1.membership().contains_voter(4)
	assert !n1.membership().contains_voter(2)
}

fn append_and_compact_cycle(mut log ReplicatedLog, m &Membership, idx_in u64, term u64, payload []u8, st []u8) !u64 {
	mut idx := idx_in
	for _ in 0 .. 5 {
		idx++
		mut e_ptr := &LogEntry{}
		unsafe {
			*e_ptr = new_log_entry(idx, term, .command, payload)!
		}
		log.append(e_ptr)!
		e_ptr.destroy()
		unsafe { free(e_ptr) }
	}
	log.mark_committed(idx)!
	mut snap_ptr := &ReplicaSnapshot{}
	unsafe {
		*snap_ptr = new_replica_snapshot(idx, term, m, st, 1024)!
	}
	_ = log.install_snapshot(snap_ptr)!
	snap_ptr.destroy()
	unsafe { free(snap_ptr) }
	return idx
}

fn test_snapshot_compaction_reclaims_journal_space() ! {
	voters := [u64(1), 2, 3]
	payload := [u8(`p`), `a`, `y`, `l`, `o`, `a`, `d`]
	st := [u8(`s`), `t`, `a`, `t`, `e`]
	defer {
		unsafe {
			voters.free()
			payload.free()
			st.free()
		}
	}
	mut m := new_membership(voters, 8)!
	defer {
		m.destroy()
	}
	lcfg := ReplicatedLogConfig{
		max_entries:        32
		max_entry_bytes:    256
		max_nodes:          8
		max_snapshot_bytes: 1024
		journal:            journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 1024
			max_total_bytes:  4096
		}
	}
	mut log := open_replicated_log_memory(lcfg)!
	defer {
		log.destroy()
	}
	log.persist_vote(3, 2)!
	mut idx := u64(0)
	for cycle in 0 .. 20 {
		idx = append_and_compact_cycle(mut log, &m, idx, u64(3 + cycle), payload, st)!
		assert log.journal_size_bytes() < 4096
	}
	mut jb := []u8{len: int(log.journal_size_bytes())}
	defer {
		unsafe { jb.free() }
	}
	_ = log.copy_journal_bytes_into(mut jb)!
	mut rec := open_replicated_log_memory_from_bytes(jb, lcfg)!
	defer {
		rec.destroy()
	}
	assert rec.persisted_current_term() == 3
	assert rec.persisted_voted_for() == 2
	assert rec.snapshot_index() == idx
}

fn elect_leader_pair(mut n1 RaftReplica, mut n2 RaftReplica) ! {
	for _ in 0 .. 8 {
		n1.tick_election()!
		if n1.status().role == .candidate {
			break
		}
	}
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 2 {
			n2.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		n1.step(&m)!
		m.destroy()
	}
	assert n1.status().role == .leader
	// Commit .noop via n2 so committed_cur_term == true.
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 2 {
			n2.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		n1.step(&m)!
		m.destroy()
	}
	for {
		mut ce, ok := n1.next_committed_entry()!
		if !ok {
			break
		}
		n1.ack_applied(ce.index())!
		ce.destroy()
	}
}

fn test_raft_read_index_concurrent_dropped_heartbeat_no_starvation() ! {
	voters := [u64(1), 2, 3]
	defer {
		unsafe { voters.free() }
	}
	mut n1 := new_raft_replica(unit_replica_cfg(1, voters, 11, 4))!
	mut n2 := new_raft_replica(unit_replica_cfg(2, voters, 22, 4))!
	defer {
		n1.destroy()
		n2.destroy()
	}
	elect_leader_pair(mut n1, mut n2)!
	ctx := bctx.background()

	// Start ReadIndex #1 and DROP all its outbound heartbeats!
	rid1 := n1.request_read_index(&ctx)!
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		m.destroy()
	}

	// Start ReadIndex #2 and deliver its heartbeats to n2 -> n2 replies with read_seq == rid2!
	rid2 := n1.request_read_index(&ctx)!
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		if m.to == 2 {
			n2.step(&m)!
		}
		m.destroy()
	}
	for {
		mut m, ok := n2.pop_outbound()!
		if !ok {
			break
		}
		n1.step(&m)!
		m.destroy()
	}

	// Regression R1: Quorum heartbeat confirmation for rid2 in the same term proves
	// leadership at >= rid1's start time, so rid1 MUST NOT starve!
	res1 := n1.complete_read(rid1, .leader_linearizable_read_index)!
	assert res1.is_linearizable
	res2 := n1.complete_read(rid2, .leader_linearizable_read_index)!
	assert res2.is_linearizable

	// Regression R1b (Adv-H7): forged future read_seq >= next_read_id MUST NOT confirm pending ReadIndex!
	rid3 := n1.request_read_index(&ctx)!
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		m.destroy()
	}
	mut forged_rseq := RpcMessage{
		kind:        .append_entries_resp
		from:        2
		to:          1
		term:        n1.status().current_term
		match_index: n1.status().last_log_index
		read_seq:    max_u64
		success:     true
		initialized: true
	}
	defer {
		forged_rseq.destroy()
	}
	n1.step(&forged_rseq)!
	if _ := n1.complete_read(rid3, .leader_linearizable_read_index) {
		assert false
	} else {
		assert errors.code_of(err) == err_read_not_confirmed
		errors.destroy_error(err)
	}
}

fn assert_install_snapshot_true(mut log ReplicatedLog, snap &ReplicaSnapshot) ! {
	inst := log.install_snapshot(snap)!
	assert inst
}

fn test_raft_append_entries_malformed_atomicity_and_match_index_bounds() ! {
	voters := [u64(1), 2, 3]
	p := [u8(`o`), `k`]
	defer {
		unsafe {
			voters.free()
			p.free()
		}
	}
	mut n1 := new_raft_replica(unit_replica_cfg(1, voters, 11, 4))!
	mut n2 := new_raft_replica(unit_replica_cfg(2, voters, 22, 4))!
	defer {
		n1.destroy()
		n2.destroy()
	}
	elect_leader_pair(mut n1, mut n2)!
	term := n1.status().current_term

	// 1. Follower n2 has [1:t1]. Send malformed AppendEntries with gap [idx=2, idx=4] ->
	// MUST fail atomically leaving n2.last_log_index == 1!
	mut ae_gap := RpcMessage{
		kind:           .append_entries
		from:           1
		to:             2
		term:           term
		prev_log_index: 1
		prev_log_term:  term
		leader_commit:  4
		entries:        []LogEntry{cap: 2}
		initialized:    true
	}
	defer {
		ae_gap.destroy()
	}
	push_log_entry(mut ae_gap.entries, new_log_entry(2, term, .command, p)!)
	push_log_entry(mut ae_gap.entries, new_log_entry(4, term, .command, p)!)
	if _ := n2.step(&ae_gap) {
		assert false
	} else {
		assert errors.code_of(err) == err_log_gap
		errors.destroy_error(err)
	}
	assert n2.status().last_log_index == 1

	// 2. Entry with term > msg.term MUST be rejected atomically!
	mut ae_fut := RpcMessage{
		kind:           .append_entries
		from:           1
		to:             2
		term:           term
		prev_log_index: 1
		prev_log_term:  term
		leader_commit:  0
		entries:        []LogEntry{cap: 1}
		initialized:    true
	}
	defer {
		ae_fut.destroy()
	}
	push_log_entry(mut ae_fut.entries, new_log_entry(2, term + 5, .command, p)!)
	if _ := n2.step(&ae_fut) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	assert n2.status().last_log_index == 1

	// 2b (Adv-H1): malformed higher-term AppendEntries MUST NOT step down leader or persist term!
	mut ae_hi_bad := RpcMessage{
		kind:           .append_entries
		from:           2
		to:             1
		term:           term + 10
		prev_log_index: 1
		prev_log_term:  term
		leader_commit:  0
		entries:        []LogEntry{cap: 1}
		initialized:    true
	}
	defer {
		ae_hi_bad.destroy()
	}
	push_log_entry(mut ae_hi_bad.entries, new_log_entry(5, term + 10, .command, p)!)
	if _ := n1.step(&ae_hi_bad) {
		assert false
	} else {
		assert errors.code_of(err) == err_log_gap
		errors.destroy_error(err)
	}
	assert n1.status().role == .leader && n1.status().current_term == term

	// 2c (Adv-H6): config_simple entry carrying a .joint membership payload MUST be rejected!
	v_ja := [u64(1), 2, 3]
	v_jb := [u64(2), 3, 4]
	defer {
		unsafe {
			v_ja.free()
			v_jb.free()
		}
	}
	mut ma := new_membership(v_ja, 4)!
	defer {
		ma.destroy()
	}
	mut mj := ma.begin_joint_change(v_jb)!
	defer {
		mj.destroy()
	}
	mut mj_enc := []u8{len: mj.encoded_size(), cap: mj.encoded_size()}
	defer {
		unsafe { mj_enc.free() }
	}
	_ = mj.encode_into(mut mj_enc)!
	mut ae_phase_bad := RpcMessage{
		kind:           .append_entries
		from:           1
		to:             2
		term:           term
		prev_log_index: 1
		prev_log_term:  term
		leader_commit:  0
		entries:        []LogEntry{cap: 1}
		initialized:    true
	}
	defer {
		ae_phase_bad.destroy()
	}
	push_log_entry(mut ae_phase_bad.entries, new_log_entry(2, term, .config_simple, mj_enc)!)
	if _ := n2.step(&ae_phase_bad) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_membership
		errors.destroy_error(err)
	}
	assert n2.status().last_log_index == 1

	// 2d (Adv-H8): max_u64 index rejected in new_log_entry and new_replica_snapshot!
	if mut bad_e := new_log_entry(max_u64, 1, .command, p) {
		bad_e.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	if mut bad_s := new_replica_snapshot(max_u64, 1, &ma, p, 1024) {
		bad_s.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_snapshot_invalid
		errors.destroy_error(err)
	}

	// 3. Leader proposes index 2 (uncommitted). Bogus append_entries_resp with match_index == max_u64
	// MUST NOT commit index 2 or wrap next_index to 0!
	_ = n1.propose(p)!
	for {
		mut m, ok := n1.pop_outbound()!
		if !ok {
			break
		}
		m.destroy()
	}
	assert n1.status().commit_index == 1 && n1.status().last_log_index == 2
	mut bogus_aer := RpcMessage{
		kind:        .append_entries_resp
		from:        2
		to:          1
		term:        term
		match_index: max_u64
		success:     true
		initialized: true
	}
	defer {
		bogus_aer.destroy()
	}
	n1.step(&bogus_aer)!
	assert n1.status().commit_index == 1

	mut bogus_isr := RpcMessage{
		kind:        .install_snapshot_resp
		from:        2
		to:          1
		term:        term
		match_index: max_u64
		initialized: true
	}
	defer {
		bogus_isr.destroy()
	}
	n1.step(&bogus_isr)!
	assert n1.status().commit_index == 1

	// 4 (Rev-H1): Raft §6 voter swap at capacity (max_nodes=3, [1,2,3] -> [2,3,4], union=4)
	// MUST succeed for begin_joint_change, decode_membership, AND ReplicatedLog.install_snapshot!
	mut m3 := new_membership(v_ja, 3)!
	defer {
		m3.destroy()
	}
	mut jm3 := m3.begin_joint_change(v_jb)!
	defer {
		jm3.destroy()
	}
	assert jm3.voter_count() == 4
	mut jm3_buf := []u8{len: jm3.encoded_size(), cap: jm3.encoded_size()}
	defer {
		unsafe { jm3_buf.free() }
	}
	_ = jm3.encode_into(mut jm3_buf)!
	mut jm3_dec := decode_membership(jm3_buf, 3)!
	defer {
		jm3_dec.destroy()
	}
	assert jm3_dec.phase() == .joint && jm3_dec.voter_count() == 4
	mut snap_jm3 := new_replica_snapshot(2, 1, &jm3, p, 1024)!
	defer {
		snap_jm3.destroy()
	}
	mut log_m3 := open_replicated_log_memory(ReplicatedLogConfig{
		max_entries:        16
		max_entry_bytes:    256
		max_nodes:          3
		max_snapshot_bytes: 1024
		journal:            unit_journal_cfg()
	})!
	defer {
		log_m3.destroy()
	}
	assert_install_snapshot_true(mut log_m3, &snap_jm3)!
	assert log_m3.snapshot_index() == 2
}

struct RaftFuzzRng {
mut:
	state u64
}

fn (mut r RaftFuzzRng) next() u64 {
	mut x := r.state
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	r.state = x
	return x
}

fn test_rpc_wire_untrusted_randomized_property() ! {
	p := [u8(`r`), `p`, `c`]
	defer {
		unsafe { p.free() }
	}
	mut msg := RpcMessage{
		kind:           .append_entries
		from:           1
		to:             2
		term:           1
		prev_log_index: 0
		prev_log_term:  0
		leader_commit:  0
		entries:        []LogEntry{cap: 1}
		initialized:    true
	}
	defer {
		msg.destroy()
	}
	push_log_entry(mut msg.entries, new_log_entry(1, 1, .command, p)!)
	sz := msg.encoded_size()
	mut raw := []u8{len: sz, cap: sz}
	defer {
		unsafe { raw.free() }
	}
	_ = msg.encode_into(mut raw)!

	// 1. Pre-allocation amplification bomb with valid recomputed CRC32C rejected cleanly!
	mut bomb := []u8{len: 96, cap: 96}
	defer {
		unsafe { bomb.free() }
	}
	for i in 0 .. 96 {
		bomb[i] = raw[i]
	}
	write_u32_le_at(mut bomb, 88, u32(100_000))
	write_u32_le_at(mut bomb, 92, compute_rpc_crc32c(bomb))
	if mut bad := decode_rpc_message(bomb, 8, 200_000, 512, 4096) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// 2. Kind vs payload invariant: install_snapshot with has_snapshot=false rejected!
	mut bad_is := []u8{len: 96, cap: 96}
	defer {
		unsafe { bad_is.free() }
	}
	for i in 0 .. 96 {
		bad_is[i] = raw[i]
	}
	bad_is[4] = rpc_kind_to_byte(.install_snapshot)
	bad_is[5] = 0 // has_snapshot = false!
	write_u32_le_at(mut bad_is, 88, u32(0))
	write_u32_le_at(mut bad_is, 92, compute_rpc_crc32c(bad_is))
	if mut bad := decode_rpc_message(bad_is, 8, 16, 512, 4096) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// 3. Kind vs payload invariant: request_vote carrying entries rejected!
	mut bad_rv := clone_bytes_exact(raw)
	defer {
		unsafe { bad_rv.free() }
	}
	bad_rv[4] = rpc_kind_to_byte(.request_vote)
	write_u32_le_at(mut bad_rv, 92, compute_rpc_crc32c(bad_rv))
	if mut bad := decode_rpc_message(bad_rv, 8, 16, 512, 4096) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// 4. Exhaustive truncation + randomized bit flips (both invalid CRC and recomputed-CRC mutations).
	for trunc_len in 0 .. sz {
		if mut d := decode_rpc_message(raw[..trunc_len], 8, 16, 512, 4096) {
			d.destroy()
			assert false
		} else {
			errors.destroy_error(err)
		}
	}
	mut rng := RaftFuzzRng{
		state: 0xabcdef0123456789
	}
	mut scratch := []u8{len: sz, cap: sz}
	defer {
		unsafe { scratch.free() }
	}
	for iter in 0 .. 150 {
		for j in 0 .. sz {
			scratch[j] = raw[j]
		}
		flips := int(rng.next() % 3) + 1
		for _ in 0 .. flips {
			idx := int(rng.next() % u64(sz))
			mask := u8(1 << (rng.next() & 7))
			scratch[idx] ^= mask
		}
		if iter % 2 == 0 {
			// Also test valid-CRC mutated frames so payload validators are exercised!
			write_u32_le_at(mut scratch, 92, compute_rpc_crc32c(scratch))
		}
		if mut d := decode_rpc_message(scratch, 8, 16, 512, 4096) {
			assert d.is_valid()
			mut reenc := []u8{len: d.encoded_size(), cap: d.encoded_size()}
			_ = d.encode_into(mut reenc) or {
				unsafe { reenc.free() }
				d.destroy()
				return err
			}
			assert bytes_equal(reenc, scratch)
			unsafe { reenc.free() }
			d.destroy()
		} else {
			errors.destroy_error(err)
		}
	}
}
