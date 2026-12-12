module clock

import base.errors
import kernels.random

// Independent reference oracle for VectorClock over replicas 1..4.
struct VcOracle {
mut:
	c [4]u64
}

fn (a VcOracle) compare(b VcOracle) CausalOrder {
	mut lt := false
	mut gt := false
	for i in 0 .. 4 {
		if a.c[i] < b.c[i] {
			lt = true
		} else if a.c[i] > b.c[i] {
			gt = true
		}
	}
	if lt && gt {
		return .concurrent
	}
	if lt {
		return .happens_before
	}
	if gt {
		return .happens_after
	}
	return .equal
}

fn (a VcOracle) join(b VcOracle) VcOracle {
	mut out := VcOracle{}
	for i in 0 .. 4 {
		out.c[i] = if a.c[i] > b.c[i] { a.c[i] } else { b.c[i] }
	}
	return out
}

fn test_law_lamport_causal_dag_oracle() ! {
	mut rng := random.seeded(random.seed_from_u64(0x51A0_0001), .pcg32_v1)!
	r1 := new_replica_id(1)!
	r2 := new_replica_id(2)!
	r3 := new_replica_id(3)!
	mut c1 := new_lamport_clock(LamportClockConfig{ replica_id: r1, max_counter: 1000 })!
	mut c2 := new_lamport_clock(LamportClockConfig{ replica_id: r2, max_counter: 1000 })!
	mut c3 := new_lamport_clock(LamportClockConfig{ replica_id: r3, max_counter: 1000 })!
	defer {
		c1.destroy()
		c2.destroy()
		c3.destroy()
	}

	mut last_ts := [
		c1.tick()!,
		c2.tick()!,
		c3.tick()!,
	]
	defer {
		unsafe { last_ts.free() }
	}

	for _ in 0 .. 120 {
		src := int(rng.next_u64_bounded(3)!)
		dst := int(rng.next_u64_bounded(3)!)
		if src == dst {
			prev := last_ts[src]
			next := match src {
				0 { c1.tick()! }
				1 { c2.tick()! }
				else { c3.tick()! }
			}
			assert prev.counter() < next.counter()
			last_ts[src] = next
		} else {
			send_ts := last_ts[src]
			prev_dst := last_ts[dst]
			recv_ts := match dst {
				0 { c1.receive(send_ts)! }
				1 { c2.receive(send_ts)! }
				else { c3.receive(send_ts)! }
			}
			assert send_ts.counter() < recv_ts.counter()
			assert prev_dst.counter() < recv_ts.counter()
			last_ts[dst] = recv_ts
		}
	}
}

fn test_law_vector_clock_partial_order_and_aci_oracle() ! {
	mut rng := random.seeded(random.seed_from_u64(0x51A0_0002), .pcg32_v1)!
	cfg := VectorClockConfig{
		max_replicas: 4
		max_counter:  1000
	}
	reps := [
		new_replica_id(1)!,
		new_replica_id(2)!,
		new_replica_id(3)!,
		new_replica_id(4)!,
	]
	defer {
		unsafe { reps.free() }
	}

	mut c0 := new_vector_clock(cfg)!
	mut c1 := new_vector_clock(cfg)!
	mut c2 := new_vector_clock(cfg)!
	mut oracles := [VcOracle{}, VcOracle{}, VcOracle{}]
	defer {
		c0.destroy()
		c1.destroy()
		c2.destroy()
		unsafe {
			oracles.free()
		}
	}

	for _ in 0 .. 80 {
		op := int(rng.next_u64_bounded(3)!)
		idx := int(rng.next_u64_bounded(3)!)
		if op == 0 {
			r_idx := int(rng.next_u64_bounded(4)!)
			match idx {
				0 { _ = c0.increment(reps[r_idx])! }
				1 { _ = c1.increment(reps[r_idx])! }
				else { _ = c2.increment(reps[r_idx])! }
			}
			oracles[idx].c[r_idx] += 1
		} else if op == 1 {
			other := int(rng.next_u64_bounded(3)!)
			if idx != other {
				match idx {
					0 {
						match other {
							1 { c0.merge(&c1)! }
							else { c0.merge(&c2)! }
						}
					}
					1 {
						match other {
							0 { c1.merge(&c0)! }
							else { c1.merge(&c2)! }
						}
					}
					else {
						match other {
							0 { c2.merge(&c0)! }
							else { c2.merge(&c1)! }
						}
					}
				}
				oracles[idx] = oracles[idx].join(oracles[other])
			}
		} else {
			assert c0.compare(&c0)! == .equal
			assert c1.compare(&c1)! == .equal
			assert c2.compare(&c2)! == .equal
			assert c0.compare(&c1)! == oracles[0].compare(oracles[1])
			assert c0.compare(&c2)! == oracles[0].compare(oracles[2])
			assert c1.compare(&c0)! == oracles[1].compare(oracles[0])
			assert c1.compare(&c2)! == oracles[1].compare(oracles[2])
			assert c2.compare(&c0)! == oracles[2].compare(oracles[0])
			assert c2.compare(&c1)! == oracles[2].compare(oracles[1])
		}
	}

	// Verify ACI semilattice laws on final states: c0, c1, c2
	mut ab := c0.clone()!
	mut ba := c1.clone()!
	mut ab_c := c0.clone()!
	mut bc := c1.clone()!
	mut a_bc := c0.clone()!
	mut aa := c0.clone()!
	defer {
		ab.destroy()
		ba.destroy()
		ab_c.destroy()
		bc.destroy()
		a_bc.destroy()
		aa.destroy()
	}
	ab.merge(&c1)!
	ba.merge(&c0)!
	assert ab.compare(&ba)! == .equal

	ab_c.merge(&c1)!
	ab_c.merge(&c2)!
	bc.merge(&c2)!
	a_bc.merge(&bc)!
	assert ab_c.compare(&a_bc)! == .equal

	aa.merge(&c0)!
	assert aa.compare(&c0)! == .equal

	// Canonical binary order-independence
	mut x := new_vector_clock(cfg)!
	mut y := new_vector_clock(cfg)!
	defer {
		x.destroy()
		y.destroy()
	}
	x.observe(new_dot(reps[0], 3)!)!
	x.observe(new_dot(reps[2], 5)!)!
	y.observe(new_dot(reps[2], 5)!)!
	y.observe(new_dot(reps[0], 3)!)!
	sz := x.encoded_size()
	mut bx := []u8{len: sz}
	mut by := []u8{len: sz}
	defer {
		unsafe {
			bx.free()
			by.free()
		}
	}
	_ = x.encode_into(mut bx)!
	_ = y.encode_into(mut by)!
	assert bx == by
}

fn run_hlc_law_loop(mut hlc HybridClock, mut rng random.Rng, r2 ReplicaId, max_skew u64) ! {
	mut prev := hlc.last()
	mut pt := u64(10_000)
	for _ in 0 .. 100 {
		delta := i64(rng.range_i64(-100, 200)!)
		if delta >= 0 {
			pt += u64(delta)
		} else if pt > u64(-delta) {
			pt -= u64(-delta)
		}
		if rng.next_bool()! {
			l_prev := prev.physical_ns()
			c_prev := prev.logical()
			exp_phys := if pt > l_prev { pt } else { l_prev }
			exp_log := if pt > l_prev { u32(0) } else { c_prev + 1 }
			next := hlc.tick(pt)!
			assert next.physical_ns() == exp_phys
			assert next.logical() == exp_log
			assert next.compare(prev)! > 0
			assert next.physical_ns() >= pt
			prev = next
		} else {
			rem_offset := i64(rng.range_i64(-50, 700)!)
			rem_pt := if rem_offset >= 0 { pt + u64(rem_offset) } else { pt - u64(-rem_offset) }
			rem_log := u32(rng.next_u64_bounded(5)!)
			rem := new_hybrid_timestamp(rem_pt, rem_log, r2)!
			if rem_pt > pt && rem_pt - pt > max_skew {
				if _ := hlc.receive(rem, pt) {
					assert false
				} else {
					code := errors.code_of(err)
					errors.destroy_error(err)
					assert code == err_clock_skew_exceeded
				}
				assert hlc.last().equal(prev)
			} else {
				l_prev := prev.physical_ns()
				c_prev := prev.logical()
				mut exp_phys := l_prev
				if rem_pt > exp_phys {
					exp_phys = rem_pt
				}
				if pt > exp_phys {
					exp_phys = pt
				}
				mut exp_log := u32(0)
				if exp_phys == l_prev && exp_phys == rem_pt {
					max_c := if c_prev > rem_log { c_prev } else { rem_log }
					exp_log = max_c + 1
				} else if exp_phys == l_prev {
					exp_log = c_prev + 1
				} else if exp_phys == rem_pt {
					exp_log = rem_log + 1
				} else {
					exp_log = 0
				}
				next := hlc.receive(rem, pt)!
				assert next.physical_ns() == exp_phys
				assert next.logical() == exp_log
				assert next.compare(prev)! > 0
				assert next.compare(rem)! > 0
				assert next.physical_ns() >= pt
				prev = next
			}
		}
	}
}

fn test_law_hlc_monotonicity_and_skew_oracle() ! {
	mut rng := random.seeded(random.seed_from_u64(0x51A0_0003), .pcg32_v1)!
	r1 := new_replica_id(1)!
	r2 := new_replica_id(2)!
	max_skew := u64(500)
	mut hlc := new_hybrid_clock(HybridClockConfig{
		replica_id:  r1
		max_skew_ns: max_skew
		max_logical: 500
		skew_policy: .reject_remote_only
	}, 10_000)!
	defer {
		hlc.destroy()
	}
	run_hlc_law_loop(mut hlc, mut rng, r2, max_skew)!
}

fn test_law_hlc_kulkarni_branches_tie_break_and_max_u32() ! {
	r1 := new_replica_id(1)!
	r2 := new_replica_id(2)!

	// Exact Kulkarni 4-branch receive oracle:
	mut hlc := new_hybrid_clock(HybridClockConfig{
		replica_id:  r1
		max_skew_ns: 10_000
		max_logical: 100
		skew_policy: .reject_remote_only
	}, 1_000)!
	defer {
		hlc.destroy()
	}

	// Setup local state (1000, 2)
	_ = hlc.tick(1_000)!
	t_init := hlc.tick(1_000)!
	assert t_init.physical_ns() == 1_000 && t_init.logical() == 2

	// Branch 1a: l_next == l_prev && l_next == remote.phys (remote.c >= c_prev) -> max(2, 5) + 1 = 6
	b1a := hlc.receive(new_hybrid_timestamp(1_000, 5, r2)!, 900)!
	assert b1a.physical_ns() == 1_000 && b1a.logical() == 6

	// Branch 1b: l_next == l_prev && l_next == remote.phys (c_prev > remote.c) -> max(6, 4) + 1 = 7
	b1b := hlc.receive(new_hybrid_timestamp(1_000, 4, r2)!, 1_000)!
	assert b1b.physical_ns() == 1_000 && b1b.logical() == 7

	// Branch 2: l_next == l_prev (strictly > remote.phys and pt) -> c_prev + 1 = 8
	b2 := hlc.receive(new_hybrid_timestamp(950, 20, r2)!, 980)!
	assert b2.physical_ns() == 1_000 && b2.logical() == 8

	// Branch 3: l_next == remote.phys (strictly > l_prev and pt) -> remote.c + 1 = 5
	b3 := hlc.receive(new_hybrid_timestamp(1_100, 4, r2)!, 1_050)!
	assert b3.physical_ns() == 1_100 && b3.logical() == 5

	// Branch 4: l_next == pt (strictly > l_prev and remote.phys) -> 0
	b4 := hlc.receive(new_hybrid_timestamp(1_150, 9, r2)!, 1_200)!
	assert b4.physical_ns() == 1_200 && b4.logical() == 0

	// Tied (phys, log) tie-breaking in both ReplicaId orders
	t_low := new_hybrid_timestamp(5_000, 3, r1)!
	t_high := new_hybrid_timestamp(5_000, 3, r2)!
	t_low_dup := new_hybrid_timestamp(5_000, 3, r1)!
	assert t_low.compare(t_high)! == -1
	assert t_high.compare(t_low)! == 1
	assert t_low.compare(t_low_dup)! == 0

	// max_logical == max_u32 exhaustion fails closed atomically without wrapping
	mut hlc_max := new_hybrid_clock(HybridClockConfig{
		replica_id:  r1
		max_skew_ns: 10_000
		max_logical: max_u32
		skew_policy: .reject_remote_only
	}, 10_000)!
	defer {
		hlc_max.destroy()
	}
	t_sat := hlc_max.receive(new_hybrid_timestamp(10_500, max_u32 - 1, r2)!, 10_500)!
	assert t_sat.physical_ns() == 10_500 && t_sat.logical() == max_u32

	if _ := hlc_max.tick(10_500) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_limit_exceeded
	}
	assert hlc_max.last().equal(t_sat)

	// Branch 1 overflow at max_u32
	if _ := hlc_max.receive(new_hybrid_timestamp(10_500, 0, r2)!, 10_500) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_limit_exceeded
	}
	assert hlc_max.last().equal(t_sat)

	// Branch 2 overflow at max_u32
	if _ := hlc_max.receive(new_hybrid_timestamp(10_400, 0, r2)!, 10_400) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_limit_exceeded
	}
	assert hlc_max.last().equal(t_sat)

	// Branch 3 overflow at max_u32
	if _ := hlc_max.receive(new_hybrid_timestamp(10_600, max_u32, r2)!, 10_600) {
		assert false
	} else {
		code := errors.code_of(err)
		errors.destroy_error(err)
		assert code == err_limit_exceeded
	}
	assert hlc_max.last().equal(t_sat)

	// Physical time advance resets logical to 0 cleanly
	t_adv := hlc_max.tick(10_600)!
	assert t_adv.physical_ns() == 10_600 && t_adv.logical() == 0
}

// Independent dot-set oracle over replicas 1..4 and counters 1..16.
struct DvvOracle {
mut:
	has [4][16]bool
}

fn (mut o DvvOracle) add(r_idx int, cnt u64) {
	o.has[r_idx][int(cnt) - 1] = true
}

fn (o DvvOracle) join(b DvvOracle) DvvOracle {
	mut out := DvvOracle{}
	for r in 0 .. 4 {
		for c in 0 .. 16 {
			out.has[r][c] = o.has[r][c] || b.has[r][c]
		}
	}
	return out
}

fn (a DvvOracle) compare(b DvvOracle) CausalOrder {
	mut a_le_b := true
	mut b_le_a := true
	for r in 0 .. 4 {
		for c in 0 .. 16 {
			if a.has[r][c] && !b.has[r][c] {
				a_le_b = false
			}
			if b.has[r][c] && !a.has[r][c] {
				b_le_a = false
			}
		}
	}
	if a_le_b && b_le_a {
		return .equal
	}
	if a_le_b {
		return .happens_before
	}
	if b_le_a {
		return .happens_after
	}
	return .concurrent
}

fn run_dvv_law_loop(mut d0 DottedVersionVector, mut d1 DottedVersionVector, mut d2 DottedVersionVector, reps []ReplicaId) ! {
	mut rng := random.seeded(random.seed_from_u64(0x51A0_0005), .pcg32_v1)!
	mut oracles := [DvvOracle{}, DvvOracle{}, DvvOracle{}]
	defer {
		unsafe {
			oracles.free()
		}
	}
	for _ in 0 .. 120 {
		op := int(rng.next_u64_bounded(3)!)
		idx := int(rng.next_u64_bounded(3)!)
		if op == 0 {
			r_idx := int(rng.next_u64_bounded(4)!)
			cnt := rng.next_u64_bounded(16)! + 1
			d := new_dot(reps[r_idx], cnt)!
			match idx {
				0 { d0.observe(d)! }
				1 { d1.observe(d)! }
				else { d2.observe(d)! }
			}
			oracles[idx].add(r_idx, cnt)
		} else if op == 1 {
			other := int(rng.next_u64_bounded(3)!)
			if idx != other {
				match idx {
					0 {
						match other {
							1 { d0.merge(&d1)! }
							else { d0.merge(&d2)! }
						}
					}
					1 {
						match other {
							0 { d1.merge(&d0)! }
							else { d1.merge(&d2)! }
						}
					}
					else {
						match other {
							0 { d2.merge(&d0)! }
							else { d2.merge(&d1)! }
						}
					}
				}
				oracles[idx] = oracles[idx].join(oracles[other])
			}
		} else {
			assert d0.compare(&d1)! == oracles[0].compare(oracles[1])
			assert d0.compare(&d2)! == oracles[0].compare(oracles[2])
			assert d1.compare(&d0)! == oracles[1].compare(oracles[0])
			assert d1.compare(&d2)! == oracles[1].compare(oracles[2])
			assert d2.compare(&d0)! == oracles[2].compare(oracles[0])
			assert d2.compare(&d1)! == oracles[2].compare(oracles[1])
			for r in 0 .. 4 {
				for c in 1 .. 17 {
					d := new_dot(reps[r], u64(c))!
					assert d0.contains(d) == oracles[0].has[r][c - 1]
					assert d1.contains(d) == oracles[1].has[r][c - 1]
					assert d2.contains(d) == oracles[2].has[r][c - 1]
				}
			}
		}
	}
}

fn run_dvv_perm_check(mut d_perm DottedVersionVector, reps []ReplicaId) ! {
	mut rng := random.seeded(random.seed_from_u64(0x51A0_0004), .pcg32_v1)!
	mut all_dots := []Dot{cap: 32}
	defer {
		unsafe {
			all_dots.free()
		}
	}
	for r in 0 .. 4 {
		for c in 1 .. 9 {
			all_dots << new_dot(reps[r], u64(c))!
		}
	}
	for i := all_dots.len - 1; i > 0; i-- {
		j := int(rng.next_u64_bounded(u64(i + 1))!)
		tmp := all_dots[i]
		all_dots[i] = all_dots[j]
		all_dots[j] = tmp
	}
	for d in all_dots {
		d_perm.observe(d)!
		assert d_perm.contains(d)
	}
	assert d_perm.pending_dot_count() == 0
	for r in 0 .. 4 {
		assert d_perm.contiguous_counter(reps[r]) == 8
	}
}

fn test_law_dvv_out_of_order_compaction_and_semilattice_oracle() ! {
	cfg := DotContextConfig{
		max_replicas:     4
		max_pending_dots: 64
		max_counter:      16
	}
	reps := [
		new_replica_id(1)!,
		new_replica_id(2)!,
		new_replica_id(3)!,
		new_replica_id(4)!,
	]
	defer {
		unsafe { reps.free() }
	}

	// Test out-of-order permutation invariance
	mut d_perm := new_dotted_version_vector(cfg)!
	defer {
		d_perm.destroy()
	}
	run_dvv_perm_check(mut d_perm, reps)!

	// Randomized DVV operations & semilattice comparison against independent dot-set oracle
	mut d0 := new_dotted_version_vector(cfg)!
	mut d1 := new_dotted_version_vector(cfg)!
	mut d2 := new_dotted_version_vector(cfg)!
	defer {
		d0.destroy()
		d1.destroy()
		d2.destroy()
	}
	run_dvv_law_loop(mut d0, mut d1, mut d2, reps)!
}
