module main

import base.errors
import drift_v
import syncdata.clock
import x.json2

fn cat_name(c errors.Code) string {
	return errors.code_name(c)
}

fn causal_order_name(o clock.CausalOrder) string {
	return match o {
		.unset { 'unset' }
		.equal { 'equal' }
		.happens_before { 'happens_before' }
		.happens_after { 'happens_after' }
		.concurrent { 'concurrent' }
	}
}

fn run_syncdata_clock_case(mut ctx drift_v.DriftContext, case_id string) ! {
	op := ctx.when_str(case_id, 'operation')!
	mut ok := true
	mut err_code := ''
	mut category := ''
	mut cat_sec := ''
	mut int_out := i64(0)
	mut int_sec := i64(0)
	mut int_tert := i64(0)
	mut bool_out := false
	mut bool_sec := false
	mut bool_tert := false
	mut text_out := ''
	mut items_out := []json2.Any{}

	match op {
		'lamport_causal_and_overflow' {
			rem_cnt := u64(ctx.when_int(case_id, 'int_input')!)
			max_cnt := u64(ctx.when_int(case_id, 'int_limit')!)
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			mut c1 := clock.new_lamport_clock(clock.LamportClockConfig{
				replica_id:  r1
				max_counter: max_cnt
			})!
			defer {
				c1.destroy()
			}
			t1 := c1.tick()!
			rem := clock.new_lamport_timestamp(rem_cnt, r2)!
			t2 := c1.receive(rem)!
			bool_out = t1.compare_total(t2)! < 0
			int_out = i64(c1.value())
			if _ := c1.tick() {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_sec = c1.value() == u64(int_out)
		}
		'vc_partial_order_and_merge' {
			id_a := u64(ctx.when_int(case_id, 'int_input')!)
			id_b := u64(ctx.when_int(case_id, 'int_arg')!)
			r1 := clock.new_replica_id(id_a)!
			r2 := clock.new_replica_id(id_b)!
			r3 := clock.new_replica_id(id_b + 1)!
			cfg := clock.VectorClockConfig{
				max_replicas: 4
				max_counter:  100
			}
			mut vc1 := clock.new_vector_clock(cfg)!
			mut vc2 := clock.new_vector_clock(cfg)!
			mut vc3 := clock.new_vector_clock(cfg)!
			defer {
				vc1.destroy()
				vc2.destroy()
				vc3.destroy()
			}
			_ = vc1.increment(r1)!
			_ = vc2.increment(r2)!
			_ = vc3.increment(r3)!
			category = causal_order_name(vc1.compare(&vc2)!)

			// Verify ACI merge laws
			mut ab := vc1.clone()!
			mut ba := vc2.clone()!
			mut ab_c := vc1.clone()!
			mut bc := vc2.clone()!
			mut a_bc := vc1.clone()!
			mut aa := vc1.clone()!
			defer {
				ab.destroy()
				ba.destroy()
				ab_c.destroy()
				bc.destroy()
				a_bc.destroy()
				aa.destroy()
			}
			ab.merge(&vc2)!
			ba.merge(&vc1)!
			ab_c.merge(&vc2)!
			ab_c.merge(&vc3)!
			bc.merge(&vc3)!
			a_bc.merge(&bc)!
			aa.merge(&vc1)!
			bool_out = ab.compare(&ba)! == .equal && ab_c.compare(&a_bc)! == .equal
				&& aa.compare(&vc1)! == .equal

			vc1.merge(&vc2)!
			cat_sec = causal_order_name(vc1.compare(&vc2)!)
			int_out = i64(vc1.len())
		}
		'vc_bounds_and_roundtrip' {
			max_rep := int(ctx.when_int(case_id, 'int_limit')!)
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			r3 := clock.new_replica_id(3)!
			cfg := clock.VectorClockConfig{
				max_replicas: max_rep
				max_counter:  100
			}
			mut va := clock.new_vector_clock(cfg)!
			mut vb := clock.new_vector_clock(cfg)!
			defer {
				va.destroy()
				vb.destroy()
			}
			va.observe(clock.new_dot(r1, 2)!)!
			va.observe(clock.new_dot(r2, 3)!)!
			vb.observe(clock.new_dot(r2, 3)!)!
			vb.observe(clock.new_dot(r1, 2)!)!

			sz := va.encoded_size()
			mut ba := []u8{len: sz}
			mut bb := []u8{len: sz}
			defer {
				unsafe {
					ba.free()
					bb.free()
				}
			}
			_ = va.encode_into(mut ba)!
			_ = vb.encode_into(mut bb)!
			mut dec := clock.decode_vector_clock(ba, cfg)!
			defer {
				dec.destroy()
			}
			bool_out = ba == bb && dec.compare(&va)! == .equal

			mut short := []u8{len: sz - 1, init: u8(0x5A)}
			defer {
				unsafe { short.free() }
			}
			if _ := va.encode_into(mut short) {
			} else {
				int_out = i64(errors.code_of(err))
				bool_sec = short[0] == 0x5A
				errors.destroy_error(err)
			}

			if _ := va.increment(r3) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_tert = va.len() == max_rep
		}
		'hlc_monotonic_and_receive' {
			init_ns := u64(ctx.when_int(case_id, 'int_input')!)
			recv_ns := u64(ctx.when_int(case_id, 'int_arg')!)
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			mut hlc := clock.new_hybrid_clock(clock.HybridClockConfig{
				replica_id:  r1
				max_skew_ns: 10_000
				max_logical: 100
				skew_policy: .reject_remote_only
			}, init_ns)!
			defer {
				hlc.destroy()
			}
			t1 := hlc.tick(init_ns)!
			t2 := hlc.tick(init_ns - 100)!
			rem := clock.new_hybrid_timestamp(recv_ns, 1, r2)!
			t3 := hlc.receive(rem, recv_ns)!
			bool_out = t1.compare(t2)! < 0 && t2.compare(t3)! < 0 && t3.compare(rem)! > 0
			int_out = i64(t3.logical())
			int_sec = i64(t3.physical_ns())
		}
		'hlc_skew_and_logical_overflow' {
			base_ns := u64(ctx.when_int(case_id, 'int_input')!)
			max_skew := u64(ctx.when_int(case_id, 'int_arg')!)
			max_log := u32(ctx.when_int(case_id, 'int_limit')!)
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			mut hlc := clock.new_hybrid_clock(clock.HybridClockConfig{
				replica_id:  r1
				max_skew_ns: max_skew
				max_logical: max_log
				skew_policy: .strict_reject
			}, base_ns)!
			defer {
				hlc.destroy()
			}
			_ = hlc.tick(base_ns)!
			t2 := hlc.tick(base_ns)!
			if _ := hlc.tick(base_ns) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			snap1 := hlc.last()
			far_rem := clock.new_hybrid_timestamp(base_ns + max_skew + 1, 0, r2)!
			if _ := hlc.receive(far_rem, base_ns) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_out = snap1.equal(t2) && hlc.last().equal(t2)
		}
		'hlc_timestamp_roundtrip_and_unix' {
			sec := ctx.when_int(case_id, 'int_input')!
			nsec := int(ctx.when_int(case_id, 'int_arg')!)
			r1 := clock.new_replica_id(1)!
			ns := clock.physical_ns_from_unix(sec, nsec)!
			bool_sec = ns == u64(sec) * 1_000_000_000 + u64(nsec)
			ts := clock.new_hybrid_timestamp(ns, 7, r1)!
			mut buf := []u8{len: clock.hybrid_timestamp_bytes}
			defer {
				unsafe { buf.free() }
			}
			_ = ts.encode_into(mut buf)!
			dec := clock.decode_hybrid_timestamp(buf)!
			bool_out = dec.equal(ts)
			if _ := clock.physical_ns_from_unix(-1, 0) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'dvv_out_of_order_compaction' {
			id_a := u64(ctx.when_int(case_id, 'int_input')!)
			r1 := clock.new_replica_id(id_a)!
			mut dvv := clock.new_dotted_version_vector(clock.DotContextConfig{
				max_replicas:     4
				max_pending_dots: 8
				max_counter:      100
			})!
			defer {
				dvv.destroy()
			}
			d1 := clock.new_dot(r1, 1)!
			d2 := clock.new_dot(r1, 2)!
			d3 := clock.new_dot(r1, 3)!
			dvv.observe(d2)!
			dvv.observe(d3)!
			int_out = i64(dvv.pending_dot_count())
			c_before := dvv.contains(d2) && dvv.contains(d3) && !dvv.contains(d1)
			dvv.observe(d1)!
			int_sec = i64(dvv.pending_dot_count())
			int_tert = i64(dvv.contiguous_counter(r1))
			bool_out = c_before && dvv.contains(d1) && dvv.contains(d2) && dvv.contains(d3)
		}
		'dvv_merge_and_compare' {
			id_a := u64(ctx.when_int(case_id, 'int_input')!)
			id_b := u64(ctx.when_int(case_id, 'int_arg')!)
			r1 := clock.new_replica_id(id_a)!
			r2 := clock.new_replica_id(id_b)!
			r3 := clock.new_replica_id(id_b + 1)!
			cfg := clock.DotContextConfig{
				max_replicas:     4
				max_pending_dots: 8
				max_counter:      100
			}
			mut da := clock.new_dotted_version_vector(cfg)!
			mut db := clock.new_dotted_version_vector(cfg)!
			mut dc := clock.new_dotted_version_vector(cfg)!
			defer {
				da.destroy()
				db.destroy()
				dc.destroy()
			}
			da.observe(clock.new_dot(r1, 1)!)!
			da.observe(clock.new_dot(r1, 3)!)!
			db.observe(clock.new_dot(r2, 1)!)!
			db.observe(clock.new_dot(r1, 2)!)!
			dc.observe(clock.new_dot(r1, 4)!)!
			dc.observe(clock.new_dot(r2, 2)!)!
			dc.observe(clock.new_dot(r3, 2)!)!
			category = causal_order_name(da.compare(&db)!)

			mut da_m := da.clone()!
			mut db_m := db.clone()!
			defer {
				da_m.destroy()
				db_m.destroy()
			}
			da_m.merge(&db)!
			db_m.merge(&da)!
			cat_sec = causal_order_name(da_m.compare(&db_m)!)
			mut idem := da_m.clone()!
			defer {
				idem.destroy()
			}
			idem.merge(&da_m)!

			// Verify 3-way join associativity: merge(merge(a, b), c) == merge(a, merge(b, c))
			// against an independent dot-set union oracle.
			mut ab_c := da_m.clone()!
			mut bc := db.clone()!
			mut a_bc := da.clone()!
			defer {
				ab_c.destroy()
				bc.destroy()
				a_bc.destroy()
			}
			ab_c.merge(&dc)!
			bc.merge(&dc)!
			a_bc.merge(&bc)!

			reps := [r1, r2, r3]
			defer {
				unsafe { reps.free() }
			}
			mut oracle_ok := ab_c.compare(&a_bc)! == .equal
				&& ab_c.contiguous_counter(r1) == 4 && ab_c.contiguous_counter(r2) == 2
				&& ab_c.contiguous_counter(r3) == 0 && ab_c.pending_dot_count() == 1
			for rep in reps {
				for cnt in u64(1) .. u64(5) {
					d := clock.new_dot(rep, cnt)!
					expected := da.contains(d) || db.contains(d) || dc.contains(d)
					if ab_c.contains(d) != expected || a_bc.contains(d) != expected {
						oracle_ok = false
					}
				}
			}

			bool_out = da_m.contiguous_counter(r1) == 3 && da_m.contiguous_counter(r2) == 1
				&& da_m.pending_dot_count() == 0 && idem.compare(&da_m)! == .equal
				&& oracle_ok
		}
		'clock_zero_and_unset' {
			r1 := clock.new_replica_id(1)!
			if mut _ := clock.new_hybrid_clock(clock.HybridClockConfig{
				replica_id:  r1
				max_skew_ns: 10
				max_logical: 10
				skew_policy: .unset
			}, 0) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if _ := clock.new_replica_id(0) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut zvc := clock.VectorClock{}
			if _ := zvc.increment(r1) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		else {
			return error('unsupported operation: ${op}')
		}
	}

	mut obs_map := map[string]json2.Any{}
	obs_map['ok'] = json2.Any(ok)
	obs_map['error_code'] = json2.Any(err_code)
	obs_map['category'] = json2.Any(category)
	obs_map['category_secondary'] = json2.Any(cat_sec)
	obs_map['int_output'] = json2.Any(int_out)
	obs_map['int_secondary'] = json2.Any(int_sec)
	obs_map['int_tertiary'] = json2.Any(int_tert)
	obs_map['bool_output'] = json2.Any(bool_out)
	obs_map['bool_secondary'] = json2.Any(bool_sec)
	obs_map['bool_tertiary'] = json2.Any(bool_tert)
	obs_map['text_output'] = json2.Any(text_out)
	obs_map['items'] = json2.Any(items_out)
	obs := json2.Any(obs_map).json_str()
	defer {
		unsafe {
			if items_out.cap > 0 {
				items_out.free()
			}
			obs.free()
			if err_code != '' {
				err_code.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_syncdata_clock_contract() ! {
	cases := [
		'clock-lamport-causal-and-overflow',
		'clock-vector-partial-order-and-merge',
		'clock-vector-bounds-and-roundtrip',
		'clock-hlc-monotonic-and-receive',
		'clock-hlc-skew-and-logical-overflow',
		'clock-hlc-timestamp-roundtrip-and-unix',
		'clock-dvv-out-of-order-compaction',
		'clock-dvv-merge-and-compare',
		'clock-zero-and-unset-rejected',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'syncdata-clock'
		test:     'tools.drift.tests.syncdata_clock_drift_test#test_syncdata_clock_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_syncdata_clock_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
