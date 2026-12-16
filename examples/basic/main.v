module main

import base.context as bctx
import base.errors
import storage.journal
import syncdata
import syncdata.clock
import syncdata.merkle
import syncdata.replica

fn run() ! {
	assert syncdata.version == '0.3.0'
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!

	mut vc1 := clock.new_vector_clock(clock.VectorClockConfig{
		max_replicas: 8
		max_counter:  1000
	})!
	defer {
		vc1.destroy()
	}
	mut vc2 := clock.new_vector_clock(clock.VectorClockConfig{
		max_replicas: 8
		max_counter:  1000
	})!
	defer {
		vc2.destroy()
	}
	_ = vc1.increment(r1)!
	_ = vc2.increment(r2)!
	assert vc1.compare(&vc2)! == .concurrent
	vc1.merge(&vc2)!
	assert vc1.compare(&vc2)! == .happens_after

	mut gc_a := syncdata.new_gcounter(r1, syncdata.CounterConfig{
		max_replicas:    8
		max_per_replica: 1000
	})!
	defer {
		gc_a.destroy()
	}
	mut gc_b := syncdata.new_gcounter(r2, syncdata.CounterConfig{
		max_replicas:    8
		max_per_replica: 1000
	})!
	defer {
		gc_b.destroy()
	}
	gc_a.increment(3)!
	gc_b.increment(5)!
	gc_a.merge(&gc_b)!
	assert gc_a.value() == 8

	mut tree := merkle.new_merkle_tree(merkle.MerkleTreeConfig{
		schema_version:  1
		domain_tag:      'example.v1'
		max_entries:     32
		max_key_bytes:   64
		max_value_bytes: 128
	})!
	defer {
		tree.destroy()
	}
	key := [u8(`a`), `l`, `p`, `h`, `a`]
	defer {
		unsafe { key.free() }
	}
	val := [u8(`1`)]
	defer {
		unsafe { val.free() }
	}
	tree.put(key, val)!
	mut proof := tree.prove(key)!
	defer {
		proof.destroy()
	}
	tree.verify_proof(key, val, &proof)!

	mut sim := replica.new_cluster_sim(replica.ClusterSimConfig{
		seed:                 42
		rng_algorithm:        .pcg32_v1
		node_count:           4
		initial_voter_count:  3
		max_log_entries:      64
		max_entry_bytes:      256
		max_append_batch:     8
		max_outbound:         32
		max_pending_reads:    8
		max_snapshot_bytes:   4096
		max_in_flight_rpcs:   128
		base_latency_ns:      1_000_000
		max_jitter_ns:        500_000
		tick_ns:              10_000_000
		election_timeout_min: 3
		election_timeout_max: 6
		heartbeat_interval:   1
		safety_policy:        .check_every_step
		journal:              journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  65536
		}
	})!
	defer {
		sim.destroy()
	}
	ctx := bctx.background()
	leader := sim.run_until_leader(&ctx, 50)!
	assert leader > 0
	cmd := [u8(`s`), `e`, `t`]
	defer {
		unsafe { cmd.free() }
	}
	_ = sim.propose_on_leader(cmd)!
	grp_a := [u64(1)]
	defer {
		unsafe { grp_a.free() }
	}
	grp_b := [u64(2), 3]
	defer {
		unsafe { grp_b.free() }
	}
	sim.partition(grp_a, grp_b)!
	sim.heal_all()!
	next_voters := [u64(2), 3, 4]
	defer {
		unsafe { next_voters.free() }
	}
	_ = sim.propose_membership_change(next_voters)!
	_ = sim.run_scenario(&ctx, replica.ClusterRunOptions{
		max_ticks:       80
		liveness_policy: .require_leader
	})!
	println('syncdata example ok')
}

fn main() {
	run() or {
		msg := err.msg()
		eprintln('syncdata example failed: ${msg}')
		unsafe { msg.free() }
		errors.destroy_error(err)
		exit(1)
	}
}
