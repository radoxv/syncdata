module replica

import base.context as bctx
import base.errors
import simulation
import storage.journal

fn law_journal_cfg() journal.JournalConfig {
	return journal.JournalConfig{
		durability:       .memory_only
		checksum:         .crc32c
		recovery:         .strict_fail
		max_record_bytes: 16384
		max_total_bytes:  262144
	}
}

fn law_sim_cfg(seed u64, n int, v int) ClusterSimConfig {
	return ClusterSimConfig{
		seed:                 seed
		rng_algorithm:        .pcg32_v1
		node_count:           n
		initial_voter_count:  v
		max_log_entries:      128
		max_entry_bytes:      256
		max_append_batch:     4
		max_outbound:         64
		max_pending_reads:    8
		max_snapshot_bytes:   4096
		max_in_flight_rpcs:   128
		base_latency_ns:      100
		max_jitter_ns:        50
		tick_ns:              100
		election_timeout_min: 8
		election_timeout_max: 16
		heartbeat_interval:   1
		safety_policy:        .check_every_step
		journal:              law_journal_cfg()
	}
}

fn check_quorum_overlap_ok(m &Membership, q1 []u64, q2 []u64) bool {
	return m.verify_quorum_overlap(q1, q2) or {
		errors.destroy_error(err)
		return false
	}
}

fn test_law_exhaustive_joint_quorum_overlap() ! {
	old_v := [u64(1), 2, 3]
	new_v := [u64(2), 3, 4]
	defer {
		unsafe {
			old_v.free()
			new_v.free()
		}
	}
	mut m_old := new_membership(old_v, 8)!
	mut m_joint := m_old.begin_joint_change(new_v)!
	mut m_new := m_joint.finalize_joint_change()!
	defer {
		m_old.destroy()
		m_joint.destroy()
		m_new.destroy()
	}

	// Enumerate all subsets of {1,2,3,4} (1..15) and verify every joint quorum
	// intersects every C_old quorum AND every C_new quorum.
	mut q1 := []u64{cap: 4}
	mut q2 := []u64{cap: 4}
	defer {
		unsafe {
			q1.free()
			q2.free()
		}
	}
	for mask1 in 1 .. 16 {
		q1.clear()
		for b in 0 .. 4 {
			if (mask1 & (1 << b)) != 0 {
				q1 << u64(b + 1)
			}
		}
		if !m_joint.has_quorum(q1) {
			continue
		}
		for mask2 in 1 .. 16 {
			q2.clear()
			for b in 0 .. 4 {
				if (mask2 & (1 << b)) != 0 {
					q2 << u64(b + 1)
				}
			}
			if m_old.has_quorum(q2) {
				assert check_quorum_overlap_ok(&m_joint, q1, q2)
			}
			if m_new.has_quorum(q2) {
				assert check_quorum_overlap_ok(&m_joint, q1, q2)
			}
		}
	}
}

fn test_law_partition_heal_and_fault_injection() ! {
	mut cs := new_cluster_sim(law_sim_cfg(77, 3, 3))!
	defer {
		cs.destroy()
	}
	ctx := bctx.background()
	old_leader := cs.run_until_leader(&ctx, 50)!
	assert old_leader >= 1 && old_leader <= 3

	// Partition old_leader into minority.
	mut maj := []u64{cap: 2}
	defer {
		unsafe { maj.free() }
	}
	for id in 1 .. 4 {
		if u64(id) != old_leader {
			maj << u64(id)
		}
	}
	min_grp := [old_leader]
	defer {
		unsafe { min_grp.free() }
	}
	cs.partition(min_grp, maj)!

	// Old leader cannot commit while partitioned.
	stale_cmd := [u8(`s`), `t`, `a`, `l`, `e`]
	defer {
		unsafe { stale_cmd.free() }
	}
	_ = cs.nodes[int(old_leader - 1)].node.propose(stale_cmd)!
	_ = cs.run_scenario(&ctx, ClusterRunOptions{
		max_ticks:       50
		liveness_policy: .none
	})!

	// Majority elects a new leader and commits 2 commands.
	new_leader := cs.leader_id()
	assert new_leader != 0 && new_leader != old_leader
	c1 := [u8(`k`), `1`]
	c2 := [u8(`k`), `2`]
	defer {
		unsafe {
			c1.free()
			c2.free()
		}
	}
	_ = cs.nodes[int(new_leader - 1)].node.propose(c1)!
	_ = cs.nodes[int(new_leader - 1)].node.propose(c2)!
	_ = cs.run_scenario(&ctx, ClusterRunOptions{
		max_ticks:       20
		liveness_policy: .require_leader
	})!
	assert cs.applied_command_count(maj[0])! == 2
	assert cs.applied_command_count(maj[1])! == 2

	// Inject packet drop, delay, and duplicate faults, then heal_all.
	cs.inject_fault(simulation.FaultRule{
		rule_id:         1
		point:           .network_send
		kind:            .drop
		schedule:        .probabilistic
		probability:     0.15
		max_activations: 5
	})!
	cs.inject_fault(simulation.FaultRule{
		rule_id:         2
		point:           .network_send
		kind:            .duplicate
		schedule:        .nth_hit
		trigger_hit:     3
		max_activations: 2
	})!
	cs.inject_fault(simulation.FaultRule{
		rule_id:         3
		point:           .network_deliver
		kind:            .delay
		schedule:        .nth_hit
		trigger_hit:     4
		delay_ns:        150
		max_activations: 2
	})!
	cs.heal_all()!

	rep := cs.run_scenario(&ctx, ClusterRunOptions{
		max_ticks:       40
		liveness_policy: .require_leader
	})!
	assert rep.safety_checks > 0
	assert cs.applied_command_count(old_leader)! == 2
	assert cs.node_status(old_leader)!.role != .leader
}

fn test_law_crash_restart_and_snapshot_install() ! {
	mut cs := new_cluster_sim(law_sim_cfg(555, 3, 3))!
	defer {
		cs.destroy()
	}
	ctx := bctx.background()
	lid := cs.run_until_leader(&ctx, 50)!
	// Pick a follower to crash.
	follower := if lid == 1 { u64(2) } else { u64(1) }
	cs.crash_node(follower)!

	// Leader proposes 5 commands and creates a snapshot.
	cmd := [u8(`s`), `n`, `a`, `p`]
	defer {
		unsafe { cmd.free() }
	}
	for _ in 0 .. 5 {
		_ = cs.propose_on_leader(cmd)!
	}
	_ = cs.run_scenario(&ctx, ClusterRunOptions{
		max_ticks:       20
		liveness_policy: .require_leader
	})!
	sstate := [u8(`c`), `k`, `p`, `t`]
	defer {
		unsafe { sstate.free() }
	}
	mut snap := cs.snapshot_node(lid, sstate)!
	defer {
		snap.destroy()
	}
	assert snap.last_included_index() >= 5

	// Restart crashed follower; it must catch up via InstallSnapshot + safety checks.
	cs.restart_node(follower)!
	_ = cs.run_scenario(&ctx, ClusterRunOptions{
		max_ticks:       30
		liveness_policy: .require_leader
	})!
	assert cs.node_status(follower)!.snapshot_index >= snap.last_included_index()
}

fn test_law_joint_reconfiguration_removes_leader() ! {
	mut cs := new_cluster_sim(law_sim_cfg(99, 4, 3))!
	defer {
		cs.destroy()
	}
	ctx := bctx.background()
	// Wait for initial leader among {1,2,3}.
	lid := cs.run_until_leader(&ctx, 50)!
	assert lid >= 1 && lid <= 3
	// Ensure we step until .noop commits.
	_ = cs.run_scenario(&ctx, ClusterRunOptions{
		max_ticks:       10
		liveness_policy: .require_leader
	})!

	// Propose membership change removing current leader `lid` (keep the other two + node 4).
	mut next_v := []u64{cap: 3}
	defer {
		unsafe { next_v.free() }
	}
	for id in 1 .. 5 {
		if u64(id) != lid {
			next_v << u64(id)
		}
	}
	_ = cs.propose_membership_change(next_v)!
	_ = cs.run_scenario(&ctx, ClusterRunOptions{
		max_ticks:       80
		liveness_policy: .require_leader
	})!

	// Old leader `lid` must have stepped down upon C_new commit.
	assert cs.node_status(lid)!.role == .follower
	new_lid := cs.leader_id()
	assert new_lid != 0 && new_lid != lid
	m := cs.nodes[int(new_lid - 1)].node.membership()
	assert m.phase() == .simple
	assert m.voter_count() == 3
	assert !m.contains_voter(lid)
}
