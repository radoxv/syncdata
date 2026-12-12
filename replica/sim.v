// Mandatory deterministic Raft ClusterSim built on radoxv/simulation
// (VirtualClock, SimNet, FaultInjector, seeded Rng) checking Election Safety,
// Log Matching, Leader Completeness, and State Machine Safety after every step.
module replica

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
	node_id    u64
	crashed    bool
	node       RaftReplica
	applied    []AppliedRecord
	durable_jl []u8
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
	rng            random.Rng
	nodes          []SimNodeSlot
	term_leaders   []TermLeaderRecord
	committed_hist []AppliedRecord
	ticks_run      u64
	rpcs_delivered u64
	safety_checked u64
}

// new_cluster_sim constructs a deterministic ClusterSim with node IDs 1..node_count.
pub fn new_cluster_sim(cfg ClusterSimConfig) !ClusterSim {
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	for slot in cs.nodes {
		if slot.crashed {
			continue
		}
		st := slot.node.status()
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// snapshot_node triggers ReplicaSnapshot creation and log compaction on node_id.
pub fn (mut cs ClusterSim) snapshot_node(node_id u64, state_bytes []u8) !ReplicaSnapshot {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !cs.valid_node_id(node_id) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid cluster node_id')
	}
	_ = state_bytes
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// heal_all clears all active network partitions in SimNet.
pub fn (mut cs ClusterSim) heal_all() ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// restart_node recovers a crashed node_id strictly from its last durably synced journal image.
pub fn (mut cs ClusterSim) restart_node(node_id u64) ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if !cs.valid_node_id(node_id) {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid cluster node_id')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// propose_on_leader proposes cmd on the current live leader (failing with err_not_leader if none).
pub fn (mut cs ClusterSim) propose_on_leader(cmd []u8) !u64 {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	_ = cmd
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// propose_membership_change initiates a Raft §6 joint reconfiguration on the current live leader.
pub fn (mut cs ClusterSim) propose_membership_change(next_voters []u64) !u64 {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	_ = next_voters
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// run_until_leader steps cs up to max_ticks until a leader is elected, or fails with err_liveness_timeout.
pub fn (mut cs ClusterSim) run_until_leader(ctx &bctx.Context, max_ticks int) !u64 {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	if max_ticks <= 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'max_ticks must be positive')
	}
	_ = ctx
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// run_scenario runs bounded deterministic ticks enforcing safety every step and opts.liveness_policy.
pub fn (mut cs ClusterSim) run_scenario(ctx &bctx.Context, opts ClusterRunOptions) !ClusterRunReport {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	opts.validate()!
	_ = ctx
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// verify_safety_invariants checks Election Safety, Log Matching, Leader Completeness,
// and State Machine Safety across all nodes and historical records.
pub fn (mut cs ClusterSim) verify_safety_invariants() ! {
	if !cs.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized cluster sim')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	cs.faults.destroy()
	cs.net.destroy()
	cs.vclock.destroy()
	cs = ClusterSim{}
}
