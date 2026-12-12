// Mandatory deterministic Raft ClusterSim built on radoxv/simulation
// (VirtualClock, SimNet, FaultInjector, seeded Rng) checking Election Safety,
// Log Matching, Leader Completeness, and State Machine Safety after every step.
module replica

import base.clock
import base.context as bctx
import base.errors
import kernels.random
import simulation
import storage.journal

// max_sim_nodes is the explicit upper bound on simulated Raft nodes in ClusterSim.
pub const max_sim_nodes = 16

// ClusterSafetyPolicy controls Raft safety-invariant verification in ClusterSim.
// Zero value .unset fails closed with err_invalid_config.
pub enum ClusterSafetyPolicy {
	unset
	check_every_step
}

// ClusterLivenessPolicy controls liveness goal checks in ClusterSim.run_scenario.
// Zero value .unset fails closed with err_invalid_config.
pub enum ClusterLivenessPolicy {
	unset
	none
	require_leader
}

// ClusterSimConfig configures node count, deterministic RNG seed, simulated network
// bounds, per-node Raft bounds, backing journal policy, and safety policy (zero hidden defaults).
pub struct ClusterSimConfig {
pub:
	seed                 u64
	rng_algorithm        random.Algorithm
	node_count           int
	initial_voter_count  int
	max_log_entries      int
	max_entry_bytes      int
	max_append_batch     int
	max_outbound         int
	max_pending_reads    int
	max_snapshot_bytes   int
	max_in_flight_rpcs   int
	base_latency_ns      u64
	max_jitter_ns        u64
	tick_ns              u64
	election_timeout_min int
	election_timeout_max int
	heartbeat_interval   int
	safety_policy        ClusterSafetyPolicy
	journal              journal.JournalConfig
}

// validate verifies all ClusterSimConfig bounds, algorithms, timeouts, safety_policy, and journal config.
pub fn (c ClusterSimConfig) validate() ! {
	if c.rng_algorithm == .unset || c.safety_policy == .unset || c.node_count <= 0
		|| c.node_count > max_sim_nodes || c.initial_voter_count <= 0
		|| c.initial_voter_count > c.node_count || c.max_log_entries <= 0
		|| c.max_entry_bytes <= 0 || c.max_append_batch <= 0 || c.max_outbound <= 0
		|| c.max_pending_reads <= 0 || c.max_snapshot_bytes <= 0 || c.max_in_flight_rpcs <= 0
		|| c.tick_ns == 0 || c.heartbeat_interval <= 0
		|| c.election_timeout_min <= c.heartbeat_interval
		|| c.election_timeout_max < c.election_timeout_min {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid cluster sim config')
	}
	c.journal.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid cluster sim journal config')
	}
}

// ClusterRunOptions configures bounded ticks and liveness policy for ClusterSim.run_scenario.
pub struct ClusterRunOptions {
pub:
	max_ticks       int
	liveness_policy ClusterLivenessPolicy
}

// validate verifies positive max_ticks and explicit non-unset liveness_policy.
pub fn (o ClusterRunOptions) validate() ! {
	if o.max_ticks <= 0 || o.liveness_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid cluster run options')
	}
}

// ClusterRunReport summarizes the deterministic outcome of ClusterSim.run_scenario.
pub struct ClusterRunReport {
pub:
	ticks_executed   int
	final_time_ns    u64
	leader_id        u64
	highest_term     u64
	min_commit_index u64
	max_commit_index u64
	rpcs_delivered   u64
	safety_checks    u64
}

struct AppliedRecord {
mut:
	index       u64
	term        u64
	commit_term u64
	kind        LogEntryKind
	payload     []u8
}

struct TermLeaderRecord {
	term      u64
	leader_id u64
}

struct SimNodeSlot {
mut:
	node_id         u64
	crashed         bool
	last_synced_seq u64
	node            RaftReplica
	applied         []AppliedRecord
	durable_jl      []u8
}

// ClusterSim is a deterministic multi-node Raft simulator backed by simulation.VirtualClock,
// simulation.SimNet, and simulation.FaultInjector verifying all 4 Raft safety invariants.
// Tracks each node's last durably synced journal image separately so crash_node faithfully
// models loss of unflushed writes rather than orderly shutdown.
// Single owner; call destroy() idempotently under -gc none.
pub struct ClusterSim {
	cfg         ClusterSimConfig
	initialized bool
mut:
	vclock         simulation.VirtualClock
	net            simulation.SimNet
	faults         simulation.FaultInjector
	trace          simulation.Trace
	rng_box        &ReplicaRng = unsafe { nil }
	nodes          []SimNodeSlot
	term_leaders   []TermLeaderRecord
	committed_hist []AppliedRecord
	ticks_run      u64
	rpcs_delivered u64
	safety_checked u64
}

fn push_applied_record(mut arr []AppliedRecord, rec AppliedRecord) {
	if arr.len < arr.cap {
		arr << rec
		return
	}
	new_cap := if arr.cap == 0 { 16 } else { arr.cap * 2 }
	mut next := []AppliedRecord{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = rec
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	unsafe {
		arr = next
	}
}

fn push_term_leader(mut arr []TermLeaderRecord, rec TermLeaderRecord) {
	if arr.len < arr.cap {
		arr << rec
		return
	}
	new_cap := if arr.cap == 0 { 16 } else { arr.cap * 2 }
	mut next := []TermLeaderRecord{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = rec
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	unsafe {
		arr = next
	}
}

fn bytes_equal(a []u8, b []u8) bool {
	if a.len != b.len {
		return false
	}
	for i in 0 .. a.len {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

fn sim_replica_config(cfg ClusterSimConfig, node_id u64, voters []u64) ReplicaConfig {
	return ReplicaConfig{
		node_id:              node_id
		voters:               voters
		election_seed:        cfg.seed ^ (node_id * u64(0x9e3779b97f4a7c15))
		rng_algorithm:        cfg.rng_algorithm
		max_nodes:            cfg.node_count
		max_log_entries:      cfg.max_log_entries
		max_entry_bytes:      cfg.max_entry_bytes
		max_append_batch:     cfg.max_append_batch
		max_outbound:         cfg.max_outbound
		max_pending_reads:    cfg.max_pending_reads
		max_snapshot_bytes:   cfg.max_snapshot_bytes
		election_timeout_min: cfg.election_timeout_min
		election_timeout_max: cfg.election_timeout_max
		heartbeat_interval:   cfg.heartbeat_interval
		journal:              cfg.journal
	}
}

fn capture_durable_journal(mut slot SimNodeSlot) ! {
	sz := int(slot.node.journal_size_bytes())
	mut buf := []u8{len: sz, cap: sz}
	mut ok := false
	defer {
		if !ok && buf.cap > 0 {
			unsafe { buf.free() }
		}
	}
	_ = slot.node.copy_journal_bytes_into(mut buf)!
	if slot.durable_jl.cap > 0 {
		unsafe { slot.durable_jl.free() }
	}
	slot.durable_jl = buf
	slot.last_synced_seq = slot.node.log.synced_journal_seq()
	ok = true
}

fn maybe_capture_durable_journal(mut slot SimNodeSlot) ! {
	cur_synced := slot.node.log.synced_journal_seq()
	if cur_synced > slot.last_synced_seq {
		capture_durable_journal(mut slot)!
	}
}

// new_cluster_sim constructs a deterministic ClusterSim with node IDs 1..node_count.
pub fn new_cluster_sim(cfg ClusterSimConfig) !ClusterSim {
	cfg.validate()!
	init_wall := clock.new_timestamp(1_700_000_000, 0, 0, .utc_z, 0, .manual)!
	mut ok := false
	mut vclock := simulation.new_virtual_clock(simulation.VirtualClockConfig{
		initial_wall:     init_wall
		initial_mono_ns:  0
		max_advance_ns:   cfg.tick_ns * 16
		wall_skew_policy: .forbid_wall_jumps
	})!
	defer {
		if !ok {
			vclock.destroy()
		}
	}
	max_rpc_bytes := 96 + cfg.max_append_batch * (21 + cfg.max_entry_bytes) + 4 + 64 + 16 +
		cfg.node_count * 16 + cfg.max_snapshot_bytes
	mut net := simulation.new_sim_net(simulation.NetConfig{
		node_count:        cfg.node_count
		max_in_flight:     cfg.max_in_flight_rpcs
		max_payload_bytes: max_rpc_bytes
		base_latency_ns:   cfg.base_latency_ns
		max_jitter_ns:     cfg.max_jitter_ns
		delivery_order:    .timestamp_stable
	})!
	defer {
		if !ok {
			net.destroy()
		}
	}
	mut faults := simulation.new_fault_injector(simulation.FaultInjectorConfig{
		max_rules:         32
		max_custom_points: 8
		max_tag_bytes:     32
	})!
	defer {
		if !ok {
			faults.destroy()
		}
	}
	mut trace := simulation.new_trace(simulation.TraceConfig{
		build_tag:         'cluster-sim'
		seed:              cfg.seed
		rng_algorithm:     cfg.rng_algorithm
		checksum:          .crc32c
		max_entries:       256
		max_payload_bytes: 64
		max_tag_bytes:     32
	})!
	defer {
		if !ok {
			trace.destroy()
		}
	}
	rng := random.seeded(random.seed_from_u64(cfg.seed), cfg.rng_algorithm)!
	mut rng_box := &ReplicaRng{
		rng: rng
	}
	defer {
		if !ok {
			unsafe { free(rng_box) }
		}
	}
	mut voters := []u64{len: cfg.initial_voter_count, cap: cfg.initial_voter_count}
	defer {
		unsafe { voters.free() }
	}
	for i in 0 .. cfg.initial_voter_count {
		voters[i] = u64(i + 1)
	}
	mut nodes := []SimNodeSlot{cap: cfg.node_count}
	defer {
		if !ok {
			for i in 0 .. nodes.len {
				nodes[i].node.destroy()
				if nodes[i].durable_jl.cap > 0 {
					unsafe { nodes[i].durable_jl.free() }
				}
			}
			if nodes.cap > 0 {
				unsafe { nodes.free() }
			}
		}
	}
	for i in 0 .. cfg.node_count {
		nid := u64(i + 1)
		rcfg := sim_replica_config(cfg, nid, voters)
		mut node := new_raft_replica(rcfg)!
		node.sync()!
		sz := int(node.journal_size_bytes())
		mut dur_buf := []u8{len: sz, cap: sz}
		_ = node.copy_journal_bytes_into(mut dur_buf) or {
			unsafe { dur_buf.free() }
			node.destroy()
			return err
		}
		nodes << SimNodeSlot{
			node_id:         nid
			crashed:         false
			last_synced_seq: node.log.synced_journal_seq()
			node:            node
			applied:         []AppliedRecord{cap: 16}
			durable_jl:      dur_buf
		}
	}
	ok = true
	return ClusterSim{
		cfg:            cfg
		initialized:    true
		vclock:         vclock
		net:            net
		faults:         faults
		trace:          trace
		rng_box:        rng_box
		nodes:          nodes
		term_leaders:   []TermLeaderRecord{cap: 16}
		committed_hist: []AppliedRecord{cap: 32}
	}
}

// is_initialized reports whether cs was constructed validly and not destroyed.
pub fn (cs &ClusterSim) is_initialized() bool {
	return cs.initialized
}

// now_ns returns the current monotonic virtual time of cs in nanoseconds.
pub fn (cs &ClusterSim) now_ns() u64 {
	return cs.vclock.now_ns()
}

fn (cs &ClusterSim) valid_node_id(node_id u64) bool {
	return node_id > 0 && node_id <= u64(cs.nodes.len)
}

// node_status returns the ReplicaStatus of node_id (1-based).
pub fn (cs &ClusterSim) node_status(node_id u64) !ReplicaStatus {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !cs.valid_node_id(node_id) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid cluster node_id')
	}
	return cs.nodes[int(node_id - 1)].node.status()
}

// applied_command_count returns the count of unique committed .command entries applied on node_id
// (excluding .config_joint, .config_simple, and .noop records).
pub fn (cs &ClusterSim) applied_command_count(node_id u64) !int {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !cs.valid_node_id(node_id) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid cluster node_id')
	}
	mut cnt := 0
	for rec in cs.nodes[int(node_id - 1)].applied {
		if rec.kind == .command {
			cnt++
		}
	}
	return cnt
}

// leader_id returns the highest-term live leader node ID (0 if none currently elected).
pub fn (cs &ClusterSim) leader_id() u64 {
	if !cs.initialized {
		return 0
	}
	mut best_id := u64(0)
	mut best_term := u64(0)
	for i in 0 .. cs.nodes.len {
		if cs.nodes[i].crashed {
			continue
		}
		st := cs.nodes[i].node.status()
		if st.role == .leader && st.current_term >= best_term {
			best_term = st.current_term
			best_id = st.node_id
		}
	}
	return best_id
}

// inject_fault installs a deterministic simulation.FaultRule (e.g. .net_send drop/delay/duplicate)
// on cs's underlying simulation.FaultInjector.
pub fn (mut cs ClusterSim) inject_fault(rule simulation.FaultRule) ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	rule.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid simulation fault rule')
	}
	cs.faults.inject(rule) or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_input, .invalid_input, 'failed to inject simulation fault rule')
	}
}

// snapshot_node triggers ReplicaSnapshot creation and log compaction on node_id.
pub fn (mut cs ClusterSim) snapshot_node(node_id u64, state_bytes []u8) !ReplicaSnapshot {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !cs.valid_node_id(node_id) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid cluster node_id')
	}
	idx := int(node_id - 1)
	if cs.nodes[idx].crashed {
		return errors.new_literal(err_invalid_input, .conflict, 'cannot snapshot crashed node')
	}
	snap := cs.nodes[idx].node.create_snapshot(state_bytes)!
	maybe_capture_durable_journal(mut cs.nodes[idx])!
	return snap
}

// partition installs symmetric SimNet partitions between every pair (a in group_a, b in group_b).
pub fn (mut cs ClusterSim) partition(group_a []u64, group_b []u64) ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if group_a.len == 0 || group_b.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'partition groups must be non-empty')
	}
	for a in group_a {
		if !cs.valid_node_id(a) {
			return errors.new_literal(err_invalid_input, .invalid_input, 'invalid node_id in partition group_a')
		}
	}
	for b in group_b {
		if !cs.valid_node_id(b) {
			return errors.new_literal(err_invalid_input, .invalid_input, 'invalid node_id in partition group_b')
		}
	}
	for a in group_a {
		for b in group_b {
			if a != b {
				cs.net.partition(u32(a - 1), u32(b - 1))!
			}
		}
	}
}

// heal_all clears all active network partitions in SimNet.
pub fn (mut cs ClusterSim) heal_all() ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	cs.net.heal_all()
}

// crash_node abruptly terminates node_id, discarding volatile in-memory state so restart_node
// recovers strictly from node_id's last durably synced journal image (durable_jl).
pub fn (mut cs ClusterSim) crash_node(node_id u64) ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !cs.valid_node_id(node_id) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid cluster node_id')
	}
	idx := int(node_id - 1)
	if cs.nodes[idx].crashed {
		return
	}
	cs.nodes[idx].node.destroy()
	cs.nodes[idx].crashed = true
}

// restart_node recovers a crashed node_id strictly from its last durably synced journal image.
pub fn (mut cs ClusterSim) restart_node(node_id u64) ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !cs.valid_node_id(node_id) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid cluster node_id')
	}
	idx := int(node_id - 1)
	if !cs.nodes[idx].crashed {
		return
	}
	mut voters := []u64{len: cs.cfg.initial_voter_count, cap: cs.cfg.initial_voter_count}
	defer {
		unsafe { voters.free() }
	}
	for i in 0 .. cs.cfg.initial_voter_count {
		voters[i] = u64(i + 1)
	}
	rcfg := sim_replica_config(cs.cfg, node_id, voters)
	cs.nodes[idx].node = restart_raft_replica_from_bytes(cs.nodes[idx].durable_jl, rcfg)!
	cs.nodes[idx].crashed = false
	cs.nodes[idx].last_synced_seq = cs.nodes[idx].node.log.synced_journal_seq()
}

// propose_on_leader proposes cmd on the current live leader (failing with err_not_leader if none).
pub fn (mut cs ClusterSim) propose_on_leader(cmd []u8) !u64 {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	lid := cs.leader_id()
	if lid == 0 {
		return errors.new_literal(err_not_leader, .conflict, 'no active leader in cluster sim')
	}
	idx := cs.nodes[int(lid - 1)].node.propose(cmd)!
	maybe_capture_durable_journal(mut cs.nodes[int(lid - 1)])!
	return idx
}

// propose_membership_change initiates a Raft §6 joint reconfiguration on the current live leader.
pub fn (mut cs ClusterSim) propose_membership_change(next_voters []u64) !u64 {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	lid := cs.leader_id()
	if lid == 0 {
		return errors.new_literal(err_not_leader, .conflict, 'no active leader in cluster sim')
	}
	idx := cs.nodes[int(lid - 1)].node.propose_membership_change(next_voters)!
	maybe_capture_durable_journal(mut cs.nodes[int(lid - 1)])!
	return idx
}

// request_read_index initiates a quorum-confirmed ReadIndex request on target_node.
pub fn (mut cs ClusterSim) request_read_index(ctx &bctx.Context, target_node u64) !u64 {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !cs.valid_node_id(target_node) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid target_node')
	}
	return cs.nodes[int(target_node - 1)].node.request_read_index(ctx)
}

// complete_read evaluates and retires a read on target_node under the explicit ConsistencyMode.
pub fn (mut cs ClusterSim) complete_read(target_node u64, read_id u64, mode ConsistencyMode) !ReadResult {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !cs.valid_node_id(target_node) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid target_node')
	}
	return cs.nodes[int(target_node - 1)].node.complete_read(read_id, mode)
}

fn (mut cs ClusterSim) record_term_leader(term u64, lid u64) ! {
	for tl in cs.term_leaders {
		if tl.term == term {
			if tl.leader_id != lid {
				return errors.new_literal(err_safety_violation, .conflict, 'election safety violated: two leaders in same term')
			}
			return
		}
	}
	push_term_leader(mut cs.term_leaders, TermLeaderRecord{
		term:      term
		leader_id: lid
	})
}

fn (mut cs ClusterSim) drain_node_outbound(idx int, now_ns u64) ! {
	if cs.nodes[idx].crashed {
		return
	}
	cs.nodes[idx].node.sync()!
	maybe_capture_durable_journal(mut cs.nodes[idx])!
	for {
		mut msg, has_msg := cs.nodes[idx].node.pop_outbound()!
		if !has_msg {
			break
		}
		sz := msg.encoded_size()
		mut wire := []u8{len: sz, cap: sz}
		_ = msg.encode_into(mut wire) or {
			unsafe { wire.free() }
			msg.destroy()
			return err
		}
		src := u32(msg.from - 1)
		dst := u32(msg.to - 1)
		msg.destroy()
		if cs.trace.len() >= cs.trace.cap() - 4 {
			cs.trace.clear()
		}
		_ = cs.net.send(src, dst, now_ns, wire, mut cs.rng_box.rng, mut cs.rng_box.rng, mut cs.faults,
			mut cs.trace) or {
			code := errors.code_of(err)
			errors.destroy_error(err)
			unsafe { wire.free() }
			if code == simulation.err_network_partitioned || code == simulation.err_fault_injected {
				continue
			}
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'sim net send failed')
		}
		unsafe { wire.free() }
	}
}

fn (mut cs ClusterSim) apply_committed_for_node(idx int) ! {
	if cs.nodes[idx].crashed {
		return
	}
	mut psnap, has_psnap := cs.nodes[idx].node.pending_snapshot()!
	if has_psnap {
		ps_idx := psnap.last_included_index()
		psnap.destroy()
		cs.nodes[idx].node.ack_applied(ps_idx)!
	}
	for {
		mut entry, has_entry := cs.nodes[idx].node.next_committed_entry()!
		if !has_entry {
			break
		}
		e_idx := entry.index()
		e_term := entry.term()
		e_kind := entry.kind()
		e_payload := clone_bytes_exact(entry.payload_view())
		cs.nodes[idx].node.ack_applied(e_idx)!
		entry.destroy()

		mut dup := false
		for rec in cs.nodes[idx].applied {
			if rec.index == e_idx {
				if rec.term != e_term || rec.kind != e_kind
					|| !bytes_equal(rec.payload, e_payload) {
					if e_payload.cap > 0 {
						unsafe { e_payload.free() }
					}
					return errors.new_literal(err_safety_violation, .conflict, 'state machine safety violated: node re-applied divergent entry')
				}
				dup = true
				break
			}
		}
		if !dup {
			push_applied_record(mut cs.nodes[idx].applied, AppliedRecord{
				index:       e_idx
				term:        e_term
				commit_term: e_term
				kind:        e_kind
				payload:     clone_bytes_exact(e_payload)
			})
		}
		mut in_hist := false
		for h in cs.committed_hist {
			if h.index == e_idx {
				if h.term != e_term || h.kind != e_kind || !bytes_equal(h.payload, e_payload) {
					if e_payload.cap > 0 {
						unsafe { e_payload.free() }
					}
					return errors.new_literal(err_safety_violation, .conflict, 'state machine safety violated: committed history mismatch')
				}
				in_hist = true
				break
			}
		}
		if !in_hist {
			push_applied_record(mut cs.committed_hist, AppliedRecord{
				index:       e_idx
				term:        e_term
				commit_term: cs.nodes[idx].node.status().current_term
				kind:        e_kind
				payload:     e_payload
			})
		} else if e_payload.cap > 0 {
			unsafe { e_payload.free() }
		}
	}
}

fn (mut cs ClusterSim) deliver_decoded_rpc(dst_idx int, mut rmsg RpcMessage) ! {
	defer {
		rmsg.destroy()
	}
	if !cs.nodes[dst_idx].crashed {
		cs.nodes[dst_idx].node.step(&rmsg)!
		st := cs.nodes[dst_idx].node.status()
		if st.role == .leader {
			cs.record_term_leader(st.current_term, st.node_id)!
		}
		cs.nodes[dst_idx].node.sync()!
		maybe_capture_durable_journal(mut cs.nodes[dst_idx])!
	}
}

// step advances virtual time by cfg.tick_ns, ticks live nodes, syncs & captures durable images
// before routing SimNet RPCs through wire encode/decode, applies committed entries + ack_applied,
// and verifies all 4 Raft safety invariants.
pub fn (mut cs ClusterSim) step(ctx &bctx.Context) ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == bctx.err_canceled {
			return errors.new_literal(err_canceled, .canceled, 'cluster sim step canceled')
		}
		if code == bctx.err_deadline_exceeded {
			return errors.new_literal(err_deadline_exceeded, .timeout, 'cluster sim step deadline exceeded')
		}
		return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
	}
	now_ns := cs.vclock.advance_ns(cs.cfg.tick_ns)!
	cs.ticks_run++
	for i in 0 .. cs.nodes.len {
		if cs.nodes[i].crashed {
			continue
		}
		cs.nodes[i].node.tick_election()!
		cs.nodes[i].node.tick_heartbeat()!
		st := cs.nodes[i].node.status()
		if st.role == .leader {
			cs.record_term_leader(st.current_term, st.node_id)!
		}
		cs.drain_node_outbound(i, now_ns)!
	}
	for {
		if cs.trace.len() >= cs.trace.cap() - 4 {
			cs.trace.clear()
		}
		mut pkt, status := cs.net.try_deliver(now_ns, mut cs.rng_box.rng, mut cs.rng_box.rng,
			mut cs.faults, mut cs.trace) or {
			code := errors.code_of(err)
			if code == simulation.err_fault_injected {
				errors.destroy_error(err)
				continue
			}
			return err
		}
		if status == .empty {
			break
		}
		if status != .delivered {
			continue
		}
		dst_idx := int(pkt.dst_node())
		mut rmsg := decode_rpc_message(pkt.payload_view(), cs.cfg.node_count, cs.cfg.max_append_batch,
			cs.cfg.max_entry_bytes, cs.cfg.max_snapshot_bytes) or {
			errors.destroy_error(err)
			pkt.destroy()
			continue
		}
		pkt.destroy()
		cs.deliver_decoded_rpc(dst_idx, mut rmsg)!
		cs.rpcs_delivered++
	}
	for i in 0 .. cs.nodes.len {
		cs.apply_committed_for_node(i)!
	}
	if cs.cfg.safety_policy == .check_every_step {
		cs.verify_safety_invariants()!
	}
}

// run_until_leader steps cs up to max_ticks until a leader is elected, or fails with err_liveness_timeout.
pub fn (mut cs ClusterSim) run_until_leader(ctx &bctx.Context, max_ticks int) !u64 {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if max_ticks <= 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'max_ticks must be positive')
	}
	for _ in 0 .. max_ticks {
		cs.step(ctx)!
		lid := cs.leader_id()
		if lid != 0 {
			return lid
		}
	}
	return errors.new_literal(err_liveness_timeout, .timeout, 'no leader elected within max_ticks')
}

// run_scenario runs bounded deterministic ticks enforcing safety every step and opts.liveness_policy.
pub fn (mut cs ClusterSim) run_scenario(ctx &bctx.Context, opts ClusterRunOptions) !ClusterRunReport {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	opts.validate()!
	for _ in 0 .. opts.max_ticks {
		cs.step(ctx)!
	}
	lid := cs.leader_id()
	if opts.liveness_policy == .require_leader && lid == 0 {
		return errors.new_literal(err_liveness_timeout, .timeout, 'expected leader at end of scenario')
	}
	mut highest_term := u64(0)
	mut min_commit := u64(0)
	mut max_commit := u64(0)
	mut first_live := true
	for i in 0 .. cs.nodes.len {
		if cs.nodes[i].crashed {
			continue
		}
		st := cs.nodes[i].node.status()
		if st.current_term > highest_term {
			highest_term = st.current_term
		}
		if first_live {
			min_commit = st.commit_index
			max_commit = st.commit_index
			first_live = false
		} else {
			if st.commit_index < min_commit {
				min_commit = st.commit_index
			}
			if st.commit_index > max_commit {
				max_commit = st.commit_index
			}
		}
	}
	return ClusterRunReport{
		ticks_executed:   opts.max_ticks
		final_time_ns:    cs.vclock.now_ns()
		leader_id:        lid
		highest_term:     highest_term
		min_commit_index: min_commit
		max_commit_index: max_commit
		rpcs_delivered:   cs.rpcs_delivered
		safety_checks:    cs.safety_checked
	}
}

// verify_safety_invariants checks Election Safety, Log Matching, Leader Completeness,
// and State Machine Safety across all nodes and historical records.
pub fn (mut cs ClusterSim) verify_safety_invariants() ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	cs.safety_checked++
	// 1. Election Safety: at most one leader per term.
	for i in 0 .. cs.term_leaders.len {
		for j := i + 1; j < cs.term_leaders.len; j++ {
			if cs.term_leaders[i].term == cs.term_leaders[j].term
				&& cs.term_leaders[i].leader_id != cs.term_leaders[j].leader_id {
				return errors.new_literal(err_safety_violation, .conflict, 'election safety violated')
			}
		}
	}
	// 2. Log Matching: matching (index, term) implies identical entries and prefixes.
	for i in 0 .. cs.nodes.len {
		if cs.nodes[i].crashed {
			continue
		}
		for j := i + 1; j < cs.nodes.len; j++ {
			if cs.nodes[j].crashed {
				continue
			}
			s_i := cs.nodes[i].node.log.snapshot_index()
			s_j := cs.nodes[j].node.log.snapshot_index()
			lo := if s_i > s_j { s_i + 1 } else { s_j + 1 }
			l_i := cs.nodes[i].node.log.last_index()
			l_j := cs.nodes[j].node.log.last_index()
			hi := if l_i < l_j { l_i } else { l_j }
			mut matched := false
			for idx := hi; idx >= lo; idx-- {
				ei := cs.nodes[i].node.log.entry_view(idx)!
				ej := cs.nodes[j].node.log.entry_view(idx)!
				if ei.term == ej.term {
					matched = true
					if ei.kind != ej.kind || !bytes_equal(ei.payload, ej.payload) {
						return errors.new_literal(err_safety_violation, .conflict, 'log matching payload mismatch')
					}
				} else if matched {
					return errors.new_literal(err_safety_violation, .conflict, 'log matching prefix divergence')
				}
			}
		}
	}
	// 3. Leader Completeness: every committed entry is present on any leader of a higher term.
	for ni in 0 .. cs.nodes.len {
		if cs.nodes[ni].crashed {
			continue
		}
		st := cs.nodes[ni].node.status()
		if st.role != .leader {
			continue
		}
		for hi in 0 .. cs.committed_hist.len {
			h := &cs.committed_hist[hi]
			if h.commit_term < st.current_term {
				if h.index <= cs.nodes[ni].node.log.snapshot_index() {
					continue
				}
				if h.index > cs.nodes[ni].node.log.last_index() {
					return errors.new_literal(err_safety_violation, .conflict, 'leader completeness violated: missing index')
				}
				ev := cs.nodes[ni].node.log.entry_view(h.index)!
				if ev.term != h.term || ev.kind != h.kind || !bytes_equal(ev.payload, h.payload) {
					return errors.new_literal(err_safety_violation, .conflict, 'leader completeness violated: entry mismatch')
				}
			}
		}
	}
	// 4. State Machine Safety: no two nodes apply different entries at the same index,
	// and every live node's snapshot_index matches committed_hist (index, term).
	for i in 0 .. cs.nodes.len {
		if !cs.nodes[i].crashed {
			s_idx := cs.nodes[i].node.log.snapshot_index()
			if s_idx > 0 {
				s_term := cs.nodes[i].node.log.snapshot_term()
				for hi in 0 .. cs.committed_hist.len {
					h := &cs.committed_hist[hi]
					if h.index == s_idx && h.term != s_term {
						return errors.new_literal(err_safety_violation, .conflict, 'state machine safety violated: snapshot term mismatch')
					}
				}
			}
		}
		for j := i + 1; j < cs.nodes.len; j++ {
			for ai in 0 .. cs.nodes[i].applied.len {
				a := &cs.nodes[i].applied[ai]
				for bi in 0 .. cs.nodes[j].applied.len {
					b := &cs.nodes[j].applied[bi]
					if a.index == b.index {
						if a.term != b.term || a.kind != b.kind
							|| !bytes_equal(a.payload, b.payload) {
							return errors.new_literal(err_safety_violation, .conflict, 'state machine safety violated')
						}
					}
				}
			}
		}
	}
}

// destroy frees every simulated node, applied record, SimNet, FaultInjector, and VirtualClock idempotently.
pub fn (mut cs ClusterSim) destroy() {
	if !cs.initialized {
		return
	}
	for i in 0 .. cs.nodes.len {
		cs.nodes[i].node.destroy()
		for j in 0 .. cs.nodes[i].applied.len {
			if cs.nodes[i].applied[j].payload.cap > 0 {
				unsafe { cs.nodes[i].applied[j].payload.free() }
			}
		}
		if cs.nodes[i].applied.cap > 0 {
			unsafe { cs.nodes[i].applied.free() }
		}
		if cs.nodes[i].durable_jl.cap > 0 {
			unsafe { cs.nodes[i].durable_jl.free() }
		}
	}
	if cs.nodes.cap > 0 {
		unsafe { cs.nodes.free() }
	}
	for i in 0 .. cs.committed_hist.len {
		if cs.committed_hist[i].payload.cap > 0 {
			unsafe { cs.committed_hist[i].payload.free() }
		}
	}
	if cs.committed_hist.cap > 0 {
		unsafe { cs.committed_hist.free() }
	}
	if cs.term_leaders.cap > 0 {
		unsafe { cs.term_leaders.free() }
	}
	if cs.rng_box != unsafe { nil } {
		unsafe { free(cs.rng_box) }
	}
	cs.trace.destroy()
	cs.faults.destroy()
	cs.net.destroy()
	cs.vclock.destroy()
	cs = ClusterSim{}
}
