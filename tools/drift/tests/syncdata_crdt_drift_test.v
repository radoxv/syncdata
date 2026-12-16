module main

import base.errors
import drift_v
import syncdata
import syncdata.clock
import x.json2

fn cat_name(c errors.Code) string {
	return errors.code_name(c)
}

fn max_i64_join(a i64, b i64, _ voidptr) !i64 {
	return if a > b { a } else { b }
}

fn drift_ts(phys u64, log u32, rep u64) !clock.HybridTimestamp {
	r := clock.new_replica_id(rep)!
	return clock.new_hybrid_timestamp(phys, log, r)
}

fn str_to_bytes(s string) []u8 {
	if s == '' {
		return []u8{}
	}
	mut out := []u8{len: s.len, cap: s.len}
	for i in 0 .. s.len {
		out[i] = s[i]
	}
	return out
}

fn run_syncdata_crdt_case(mut ctx drift_v.DriftContext, case_id string) ! {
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
		'counters_aci_and_bounds' {
			in_a := u64(ctx.when_int(case_id, 'int_input')!)
			in_b := u64(ctx.when_int(case_id, 'int_arg')!)
			lim := u64(ctx.when_int(case_id, 'int_limit')!)
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			cfg := syncdata.CounterConfig{
				max_replicas:    4
				max_per_replica: lim
			}
			mut g1 := syncdata.new_gcounter(r1, cfg)!
			mut g2 := syncdata.new_gcounter(r2, cfg)!
			defer {
				g1.destroy()
				g2.destroy()
			}
			g1.increment(in_a)!
			g2.increment(in_b)!

			// ACI laws on GCounter
			mut ab := g1.clone()!
			mut ba := g2.clone()!
			mut aa := g1.clone()!
			defer {
				ab.destroy()
				ba.destroy()
				aa.destroy()
			}
			ab.merge(&g2)!
			ba.merge(&g1)!
			aa.merge(&g1)!
			bool_out = ab.value() == ba.value() && aa.value() == g1.value()

			g1.merge(&g2)!
			int_out = i64(g1.value())

			// Limit exceeded on g1
			if _ := g1.increment(lim) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_sec = g1.value() == u64(int_out)

			// PNCounter merged value and i64 overflow
			mut p1 := syncdata.new_pncounter(r1, syncdata.CounterConfig{
				max_replicas:    4
				max_per_replica: 100
			})!
			mut p2 := syncdata.new_pncounter(r2, syncdata.CounterConfig{
				max_replicas:    4
				max_per_replica: 100
			})!
			defer {
				p1.destroy()
				p2.destroy()
			}
			p1.increment(in_a + in_b)!
			p2.decrement(in_b)!
			p1.merge(&p2)!
			int_sec = p1.value()!

			pn_big_cfg := syncdata.CounterConfig{
				max_replicas:    2
				max_per_replica: max_u64 / 2
			}
			mut pb1 := syncdata.new_pncounter(r1, pn_big_cfg)!
			mut pb2 := syncdata.new_pncounter(r2, pn_big_cfg)!
			defer {
				pb1.destroy()
				pb2.destroy()
			}
			pb1.increment(u64(max_i64))!
			pb2.increment(1)!
			pb1.merge(&pb2)!
			if _ := pb1.value() {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'lww_register_total_order_and_tombstone' {
			phys := u64(ctx.when_int(case_id, 'int_input')!)
			cfg := syncdata.LwwRegisterConfig{
				max_value_bytes: 32
			}
			mut la := syncdata.new_lww_register(cfg)!
			mut lb := syncdata.new_lww_register(cfg)!
			mut lc := syncdata.new_lww_register(cfg)!
			defer {
				la.destroy()
				lb.destroy()
				lc.destroy()
			}
			v1 := str_to_bytes('alpha')
			v2 := str_to_bytes('zeta')
			defer {
				unsafe {
					v1.free()
					v2.free()
				}
			}
			t1 := drift_ts(phys, 0, 1)!
			t2 := drift_ts(phys, 0, 2)!
			_ = la.set(v1, t1)!
			_ = lb.set(v2, t1)! // identical full timestamp -> higher bytes 'zeta' wins
			_ = lc.set(v1, t2)! // higher ReplicaId t2 wins over t1

			mut ab := la.clone()!
			mut ba := lb.clone()!
			defer {
				ab.destroy()
				ba.destroy()
			}
			ab.merge(&lb)!
			ba.merge(&la)!
			v_ab := ab.value_view() or { []u8{} }
			v_ba := ba.value_view() or { []u8{} }
			bool_out = v_ab == v2 && v_ba == v2

			// Tombstone at t2 beats live at t2, and newer HLC tombstone deletes
			t3 := drift_ts(phys + 10, 0, 1)!
			_ = lc.delete(t2)!
			bool_sec = lc.is_tombstone() && lc.delete(t3)! && lc.is_tombstone()
			ab.merge(&lc)!
			ba.merge(&lc)!
			bool_sec = bool_sec && ab.is_tombstone()

			mut aa := la.clone()!
			defer {
				aa.destroy()
			}
			aa.merge(&la)!
			v_aa := aa.value_view() or { []u8{} }
			v_la := la.value_view() or { []u8{} }
			bool_tert = ab.is_tombstone() == ba.is_tombstone() && v_aa == v_la
		}
		'orset_add_wins_and_causal_remove' {
			elem_s := ctx.when_str(case_id, 'text_arg')!
			elem := str_to_bytes(elem_s)
			defer {
				unsafe { elem.free() }
			}
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			cfg := syncdata.OrSetConfig{
				max_elements:      4
				max_tags:          8
				max_element_bytes: 32
				max_replicas:      4
				max_pending_dots:  8
				max_counter:       100
			}
			mut s1 := syncdata.new_orset(r1, cfg)!
			mut s2 := syncdata.new_orset(r2, cfg)!
			defer {
				s1.destroy()
				s2.destroy()
			}
			_ = s1.add(elem)!
			mut stale := s1.clone()!
			defer {
				stale.destroy()
			}
			// Concurrent add on s2 while s1 removes
			_ = s2.add(elem)!
			_ = s1.remove(elem)!
			s1.merge(&s2)!
			bool_out = s1.contains(elem) // add-wins!

			// Causal remove after observing all dots
			s2.merge(&s1)!
			_ = s1.remove(elem)!
			s2.merge(&s1)!
			bool_sec = !s1.contains(elem) && !s2.contains(elem)

			// Stale merge does not resurrect
			s1.merge(&stale)!
			bool_tert = !s1.contains(elem)
		}
		'mv_conflict_resolve_provenance' {
			key_s := ctx.when_str(case_id, 'text_arg')!
			reason_s := ctx.when_str(case_id, 'text_extra')!
			key := str_to_bytes(key_s)
			v1 := str_to_bytes('title-a')
			v2 := str_to_bytes('title-b')
			v3 := str_to_bytes('title-c')
			defer {
				unsafe {
					key.free()
					v1.free()
					v2.free()
					v3.free()
				}
			}
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			r3 := clock.new_replica_id(3)!
			cfg := syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'docs.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .gc_after_causal_stability
				provenance_overflow: .reject_when_full
				max_keys:            16
				max_replicas:        8
				max_counter:         100
				max_pending_dots:    8
				max_siblings:        8
				max_key_bytes:       64
				max_value_bytes:     128
				max_provenance:      8
			}
			mut a := syncdata.new_local_replica(r1, cfg)!
			mut b := syncdata.new_local_replica(r2, cfg)!
			mut c := syncdata.new_local_replica(r3, cfg)!
			defer {
				a.destroy()
				b.destroy()
				c.destroy()
			}
			_ = a.put(key, v1, drift_ts(100, 0, 1)!)!
			_ = b.put(key, v2, drift_ts(101, 0, 2)!)!
			_ = a.merge(&b)!

			mut dst := []u8{len: 64, cap: 64}
			defer {
				unsafe { dst.free() }
			}
			if _, _ := a.get_value_copy_into(key, mut dst) {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut conf := a.conflict(key)!
			defer {
				conf.destroy()
			}
			int_out = i64(conf.branch_count())
			mut stale_res := conf.resolve(syncdata.ResolutionChoice{
				strategy:     .choose_branch
				branch_index: 0
				resolver:     r1
				resolved_at:  drift_ts(200, 0, 1)!
				reason:       reason_s
			})!
			defer {
				stale_res.destroy()
			}

			// Third concurrent sibling arrives -> stale resolution rejected with 252018
			_ = c.put(key, v3, drift_ts(102, 0, 3)!)!
			_ = a.merge(&c)!
			if _ := a.apply_resolution(&stale_res) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			// Fresh resolution on 2-branch replica b (after merging a's first 2? No, resolve on a with 3 or test provenance on fresh conflict on b!)
			// Actually let's resolve fresh on b after merging c? No, b has 1 sibling; let's merge b with a? No, resolve fresh on a? Wait: int_secondary is 2!
			// Let's resolve fresh on a separate 2-branch replica or capture fresh conflict on b+c!
			mut b2 := syncdata.new_local_replica(r1, cfg)!
			mut c2 := syncdata.new_local_replica(r2, cfg)!
			defer {
				b2.destroy()
				c2.destroy()
			}
			_ = b2.put(key, v1, drift_ts(100, 0, 1)!)!
			_ = c2.put(key, v2, drift_ts(101, 0, 2)!)!
			_ = b2.merge(&c2)!
			mut conf2 := b2.conflict(key)!
			defer {
				conf2.destroy()
			}
			mut fresh_res := conf2.resolve(syncdata.ResolutionChoice{
				strategy:     .choose_branch
				branch_index: 1
				resolver:     r1
				resolved_at:  drift_ts(210, 0, 1)!
				reason:       reason_s
			})!
			defer {
				fresh_res.destroy()
			}
			b2.apply_resolution(&fresh_res)!
			n, found := b2.get_value_copy_into(key, mut dst)!
			bool_out = !b2.has_conflict(key) && found && dst[..n] == v2
			prov := b2.provenance_at(0)!
			int_sec = i64(prov.superseded_count())
			bool_sec = prov.resolver().equal(r1) && prov.domain_tag() == 'docs.v1'
				&& prov.reason() == reason_s
		}
		'changeset_delta_sync_and_schema' {
			s1 := u32(ctx.when_int(case_id, 'int_input')!)
			s2 := u32(ctx.when_int(case_id, 'int_arg')!)
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			cfg1 := syncdata.LocalReplicaConfig{
				schema_version:      s1
				domain_tag:          'sync.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .gc_after_causal_stability
				provenance_overflow: .reject_when_full
				max_keys:            16
				max_replicas:        8
				max_counter:         100
				max_pending_dots:    8
				max_siblings:        8
				max_key_bytes:       64
				max_value_bytes:     128
				max_provenance:      8
			}
			mut a := syncdata.new_local_replica(r1, cfg1)!
			mut b_delta := syncdata.new_local_replica(r2, cfg1)!
			mut b_full := syncdata.new_local_replica(r2, cfg1)!
			mut b_bad_schema := syncdata.new_local_replica(r2, syncdata.LocalReplicaConfig{
				...cfg1
				schema_version: s2
			})!
			mut b_bad_mode := syncdata.new_local_replica(r2, syncdata.LocalReplicaConfig{
				...cfg1
				conflict_mode: .lww_hybrid_clock
			})!
			defer {
				a.destroy()
				b_delta.destroy()
				b_full.destroy()
				b_bad_schema.destroy()
				b_bad_mode.destroy()
			}
			k1 := str_to_bytes('k1')
			k2 := str_to_bytes('k2')
			v1 := str_to_bytes('v1')
			v2 := str_to_bytes('v2')
			defer {
				unsafe {
					k1.free()
					k2.free()
					v1.free()
					v2.free()
				}
			}
			_ = a.put(k1, v1, drift_ts(100, 0, 1)!)!
			_ = a.put(k2, v2, drift_ts(101, 0, 1)!)!
			mut empty_vv := syncdata.new_version_vector(clock.VectorClockConfig{
				max_replicas: 8
				max_counter:  100
			})!
			defer {
				empty_vv.destroy()
			}
			mut cs := a.export_changeset_since(&empty_vv)!
			defer {
				cs.destroy()
			}
			sz := cs.encoded_size()
			mut raw := []u8{len: sz, cap: sz}
			defer {
				unsafe { raw.free() }
			}
			_ = cs.encode_into(mut raw)!
			mut cs_dec := syncdata.decode_changeset(raw, syncdata.ChangeSetLimits{
				max_entries:      16
				max_key_bytes:    64
				max_value_bytes:  128
				max_replicas:     8
				max_counter:      100
				max_pending_dots: 8
				max_total_bytes:  4096
			})!
			defer {
				cs_dec.destroy()
			}
			rep := cs_dec.apply_to(mut b_delta)!
			int_out = i64(rep.entries_applied)
			_ = b_full.merge(&a)!
			mut mt1 := b_delta.build_merkle_tree()!
			mut mt2 := b_full.build_merkle_tree()!
			defer {
				mt1.destroy()
				mt2.destroy()
			}
			bool_out = mt1.root()!.equal(mt2.root()!)

			if _ := b_bad_mode.apply_changeset(&cs_dec) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if _ := b_bad_schema.apply_changeset(&cs_dec) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_sec = b_bad_schema.key_count() == 0 && b_bad_mode.key_count() == 0
		}
		'tombstone_gc_causal_stability' {
			key_s := ctx.when_str(case_id, 'text_arg')!
			key := str_to_bytes(key_s)
			v1 := str_to_bytes('val-1')
			v2 := str_to_bytes('val-2')
			defer {
				unsafe {
					key.free()
					v1.free()
					v2.free()
				}
			}
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			cfg := syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'gc.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .gc_after_causal_stability
				provenance_overflow: .reject_when_full
				max_keys:            16
				max_replicas:        8
				max_counter:         100
				max_pending_dots:    8
				max_siblings:        8
				max_key_bytes:       64
				max_value_bytes:     128
				max_provenance:      8
			}
			mut a := syncdata.new_local_replica(r1, cfg)!
			mut stale := syncdata.new_local_replica(r1, cfg)!
			mut b := syncdata.new_local_replica(r2, cfg)!
			mut never_r := syncdata.new_local_replica(r1, syncdata.LocalReplicaConfig{
				...cfg
				tombstone_gc: .never_gc
			})!
			defer {
				a.destroy()
				stale.destroy()
				b.destroy()
				never_r.destroy()
			}
			_ = a.put(key, v1, drift_ts(100, 0, 1)!)!
			_ = stale.merge(&a)!
			mut empty_vv := syncdata.new_version_vector(clock.VectorClockConfig{
				max_replicas: 8
				max_counter:  100
			})!
			defer {
				empty_vv.destroy()
			}
			mut stale_cs := stale.export_changeset_since(&empty_vv)!
			defer {
				stale_cs.destroy()
			}
			stale_sz := stale_cs.encoded_size()
			mut stale_raw := []u8{len: stale_sz, cap: stale_sz}
			defer {
				unsafe { stale_raw.free() }
			}
			_ = stale_cs.encode_into(mut stale_raw)!
			mut stale_cs_dec := syncdata.decode_changeset(stale_raw, syncdata.ChangeSetLimits{
				max_entries:      16
				max_key_bytes:    64
				max_value_bytes:  128
				max_replicas:     8
				max_counter:      100
				max_pending_dots: 8
				max_total_bytes:  4096
			})!
			defer {
				stale_cs_dec.destroy()
			}

			_ = a.delete(key, drift_ts(200, 0, 1)!)!
			_ = never_r.put(key, v1, drift_ts(100, 0, 1)!)!
			_ = never_r.delete(key, drift_ts(200, 0, 1)!)!
			if _ := never_r.gc_tombstones(never_r.version_vector()) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// Unsafe premature horizon
			mut bad_h := syncdata.new_version_vector(clock.VectorClockConfig{
				max_replicas: 8
				max_counter:  100
			})!
			defer {
				bad_h.destroy()
			}
			bad_h.observe(clock.new_dot(r1, 99)!)!
			if _ := a.gc_tombstones(&bad_h) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			// Valid horizon reclaims 1 tombstone
			gc_rep := a.gc_tombstones(a.version_vector())!
			int_out = i64(gc_rep.tombstones_reclaimed)

			// Stale merge & stale ChangeSet do not resurrect; new concurrent dot survives
			_ = a.merge(&stale)!
			_ = a.apply_changeset(&stale_cs_dec)!
			mut dst := []u8{len: 64, cap: 64}
			defer {
				unsafe { dst.free() }
			}
			_, found_stale := a.get_value_copy_into(key, mut dst)!
			_ = b.put(key, v2, drift_ts(250, 0, 2)!)!
			_ = a.merge(&b)!
			n, found_new := a.get_value_copy_into(key, mut dst)!
			bool_out = !found_stale && found_new && dst[..n] == v2
		}
		'generic_replica_and_merkle_bridge' {
			in_a := ctx.when_int(case_id, 'int_input')!
			in_b := ctx.when_int(case_id, 'int_arg')!
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			vv_cfg := clock.VectorClockConfig{
				max_replicas: 4
				max_counter:  100
			}
			mut ga := syncdata.new_replica[i64](r1, 1, 0, vv_cfg, max_i64_join, unsafe { nil })!
			mut gb := syncdata.new_replica[i64](r2, 1, in_b, vv_cfg, max_i64_join, unsafe { nil })!
			defer {
				ga.destroy()
				gb.destroy()
			}
			_ = ga.update(in_a)!
			ga.merge(&gb)!
			int_out = ga.state()

			cfg := syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'bridge.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .gc_after_causal_stability
				provenance_overflow: .reject_when_full
				max_keys:            16
				max_replicas:        8
				max_counter:         100
				max_pending_dots:    8
				max_siblings:        8
				max_key_bytes:       64
				max_value_bytes:     128
				max_provenance:      8
			}
			mut la := syncdata.new_local_replica(r1, cfg)!
			mut lb := syncdata.new_local_replica(r2, cfg)!
			defer {
				la.destroy()
				lb.destroy()
			}
			k := str_to_bytes('k')
			v := str_to_bytes('v')
			defer {
				unsafe {
					k.free()
					v.free()
				}
			}
			_ = la.put(k, v, drift_ts(10, 0, 1)!)!
			_ = lb.merge(&la)!
			mut m1 := la.build_merkle_tree()!
			mut m2 := lb.build_merkle_tree()!
			defer {
				m1.destroy()
				m2.destroy()
			}
			bool_out = m1.root()!.equal(m2.root()!)
			bool_sec = la.guarantees_global_invariants() == false
		}
		'invalid_resolution_and_no_conflict' {
			key_s := ctx.when_str(case_id, 'text_arg')!
			key := str_to_bytes(key_s)
			v1 := str_to_bytes('v1')
			v2 := str_to_bytes('v2')
			defer {
				unsafe {
					key.free()
					v1.free()
					v2.free()
				}
			}
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			cfg := syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'res.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .gc_after_causal_stability
				provenance_overflow: .reject_when_full
				max_keys:            16
				max_replicas:        8
				max_counter:         100
				max_pending_dots:    8
				max_siblings:        8
				max_key_bytes:       64
				max_value_bytes:     128
				max_provenance:      8
			}
			mut a := syncdata.new_local_replica(r1, cfg)!
			mut b := syncdata.new_local_replica(r2, cfg)!
			defer {
				a.destroy()
				b.destroy()
			}
			_ = a.put(key, v1, drift_ts(10, 0, 1)!)!
			if mut c_none := a.conflict(key) {
				c_none.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			_ = b.put(key, v2, drift_ts(11, 0, 2)!)!
			_ = a.merge(&b)!
			mut conf := a.conflict(key)!
			defer {
				conf.destroy()
			}
			if mut bad := conf.resolve(syncdata.ResolutionChoice{
				strategy:     .choose_branch
				branch_index: 99
				resolver:     r1
				resolved_at:  drift_ts(20, 0, 1)!
				reason:       'bad index'
			}) {
				bad.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_out = a.has_conflict(key) && a.provenance_count() == 0
		}
		'crdt_zero_and_unset' {
			max_k := int(ctx.when_int(case_id, 'int_limit')!)
			r1 := clock.new_replica_id(1)!
			if mut bad_r := syncdata.new_local_replica(r1, syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'z.v1'
				conflict_mode:       .unset
				tombstone_gc:        .never_gc
				provenance_overflow: .reject_when_full
				max_keys:            max_k
				max_replicas:        4
				max_counter:         100
				max_pending_dots:    4
				max_siblings:        4
				max_key_bytes:       32
				max_value_bytes:     64
				max_provenance:      4
			}) {
				bad_r.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut zlr := syncdata.LocalReplica{}
			k1 := str_to_bytes('k1')
			k2 := str_to_bytes('k2')
			v1 := str_to_bytes('v1')
			defer {
				unsafe {
					k1.free()
					k2.free()
					v1.free()
				}
			}
			if _ := zlr.put(k1, v1, drift_ts(10, 0, 1)!) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			mut cap_r := syncdata.new_local_replica(r1, syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'cap.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .never_gc
				provenance_overflow: .reject_when_full
				max_keys:            max_k
				max_replicas:        4
				max_counter:         100
				max_pending_dots:    4
				max_siblings:        4
				max_key_bytes:       32
				max_value_bytes:     64
				max_provenance:      4
			})!
			defer {
				cap_r.destroy()
			}
			_ = cap_r.put(k1, v1, drift_ts(10, 0, 1)!)!
			if _ := cap_r.put(k2, v1, drift_ts(11, 0, 1)!) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'paginated_snapshot_c1_and_gc' {
			n_keys := int(ctx.when_int(case_id, 'int_input')!)
			max_rec := int(ctx.when_int(case_id, 'int_limit')!)
			r_a := clock.new_replica_id(1)!
			r_b := clock.new_replica_id(2)!
			r_c := clock.new_replica_id(3)!
			cfg := syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'drift.rm13.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .gc_after_causal_stability
				provenance_overflow: .reject_when_full
				max_keys:            64
				max_replicas:        8
				max_counter:         10_000
				max_pending_dots:    64
				max_siblings:        8
				max_key_bytes:       64
				max_value_bytes:     128
				max_provenance:      8
			}
			mut rep_a := syncdata.new_local_replica(r_a, cfg)!
			mut rep_b := syncdata.new_local_replica(r_b, cfg)!
			mut rep_c := syncdata.new_local_replica(r_c, cfg)!
			mut rep_a_pin_oracle := syncdata.new_local_replica(r_a, cfg)!
			mut rep_c_oracle := syncdata.new_local_replica(r_c, cfg)!
			defer {
				rep_a.destroy()
				rep_b.destroy()
				rep_c.destroy()
				rep_a_pin_oracle.destroy()
				rep_c_oracle.destroy()
			}
			for i in 0 .. n_keys {
				k := [u8(`k`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				v := [u8(`v`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				_ = rep_a.put(k, v, drift_ts(u64(100 + i), 0, 1)!)!
				unsafe {
					k.free()
					v.free()
				}
			}
			_ = rep_b.merge(&rep_a)!
			_ = rep_c.merge(&rep_a)!
			_ = rep_c_oracle.merge(&rep_a)!

			// C offline: A deletes k01, adds k_new, syncs with B, and GCs.
			k_del := [u8(`k`), `0`, `1`]
			k_new := [u8(`n`), `0`, `1`]
			v_new := [u8(`w`), `0`, `1`]
			k_loc := [u8(`c`), `0`, `1`]
			v_loc := [u8(`l`), `0`, `1`]
			k_post := [u8(`z`), `9`, `9`]
			v_post := [u8(`p`), `9`, `9`]
			defer {
				unsafe {
					k_del.free()
					k_new.free()
					v_new.free()
					k_loc.free()
					v_loc.free()
					k_post.free()
					v_post.free()
				}
			}
			_ = rep_a.delete(k_del, drift_ts(200, 0, 1)!)!
			_ = rep_a.put(k_new, v_new, drift_ts(201, 0, 1)!)!
			_ = rep_b.merge(&rep_a)!
			_ = rep_a.gc_tombstones(rep_b.version_vector())!
			bool_out = rep_a.has_gc_horizon() && rep_a.gc_horizon().get(r_a) > 0
			_ = rep_a_pin_oracle.merge(&rep_a)!

			_ = rep_c.put(k_loc, v_loc, drift_ts(205, 0, 3)!)!
			_ = rep_c_oracle.put(k_loc, v_loc, drift_ts(205, 0, 3)!)!

			if mut cs := rep_a.export_changeset_since(rep_c.version_vector()) {
				cs.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// Pin immutable snapshot on A, then mutate A concurrently during export.
			mut snap := rep_a.pin_snapshot()!
			defer {
				snap.destroy()
			}
			_ = rep_a.put(k_post, v_post, drift_ts(400, 0, 1)!)!

			mut stg := syncdata.new_snapshot_staging(rep_c.snapshot_decode_limits(4096)!)!
			defer {
				stg.destroy()
			}
			plim := syncdata.PageLimits{
				max_records: max_rec
				max_bytes:   4096
			}
			mut cur := u64(0)
			mut page_cnt := 0
			for {
				mut pg := snap.export_page(cur, plim)!
				sz := pg.encoded_size()
				mut wire := []u8{len: sz, cap: sz}
				_ = pg.encode_into(mut wire)!
				pg.destroy()
				mut dec := syncdata.decode_snapshot_page(wire, 4096)!
				unsafe { wire.free() }
				stg.stage_page(&dec)!
				page_cnt++
				done := dec.is_last()
				cur = dec.next_cursor()
				dec.destroy()
				if page_cnt == 1 {
					if _ := rep_c.merge_staged_snapshot(&stg, rep_c.generation()) {
					} else {
						ok = false
						err_code = '${errors.code_of(err)}'
						category = cat_name(errors.category_of(err))
						errors.destroy_error(err)
					}
				}
				if done {
					break
				}
			}

			_ = rep_c.merge_staged_snapshot(&stg, rep_c.generation())!
			_ = rep_c_oracle.merge(&rep_a_pin_oracle)!
			mut mt_c := rep_c.build_merkle_tree()!
			mut mt_o := rep_c_oracle.build_merkle_tree()!
			defer {
				mt_c.destroy()
				mt_o.destroy()
			}
			bool_sec = page_cnt >= 3 && mt_c.root()!.equal(mt_o.root()!)
				&& rep_c.version_vector().compare(rep_c_oracle.version_vector())! == .equal
				&& rep_c.gc_horizon().compare(rep_c_oracle.gc_horizon())! == .equal

			// Direct C1 & non-resurrection check: k_del absent, k_post absent, k_loc & page-2/3 keys present.
			mut dst := []u8{len: 32, cap: 32}
			defer {
				unsafe { dst.free() }
			}
			_, f_del := rep_c.get_value_copy_into(k_del, mut dst)!
			_, f_post := rep_c.get_value_copy_into(k_post, mut dst)!
			_, f_loc := rep_c.get_value_copy_into(k_loc, mut dst)!
			k_late := [u8(`k`), `0`, `9`]
			defer {
				unsafe { k_late.free() }
			}
			_, f_late := rep_c.get_value_copy_into(k_late, mut dst)!
			bool_tert = !f_del && !f_post && f_loc && f_late && rep_c.has_gc_horizon()
			// Expected live keys: n_keys (10) - 1 deleted + 1 new on A + 1 local on C = 11; wait: count = n_keys - 1 + 1 = 10 from A + 1 from C -> let's report A's pinned entries (10).
			int_out = i64(snap.entry_count())
		}
		'snapshot_guards_and_epoch' {
			n_keys := int(ctx.when_int(case_id, 'int_input')!)
			max_rec := int(ctx.when_int(case_id, 'int_limit')!)
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			cfg := syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'drift.guard.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .gc_after_causal_stability
				provenance_overflow: .reject_when_full
				max_keys:            32
				max_replicas:        4
				max_counter:         1000
				max_pending_dots:    16
				max_siblings:        4
				max_key_bytes:       64
				max_value_bytes:     128
				max_provenance:      8
			}
			mut src := syncdata.new_local_replica(r1, cfg)!
			mut dst_r := syncdata.new_local_replica(r2, cfg)!
			defer {
				src.destroy()
				dst_r.destroy()
			}
			for i in 0 .. n_keys {
				k := [u8(`g`), u8(`0` + i)]
				v := [u8(`v`), u8(`0` + i)]
				_ = src.put(k, v, drift_ts(u64(100 + i), 0, 1)!)!
				unsafe {
					k.free()
					v.free()
				}
			}
			mut snap1 := src.pin_snapshot()!
			defer {
				snap1.destroy()
			}
			kx := [u8(`x`), `1`]
			vx := [u8(`v`), `x`]
			defer {
				unsafe {
					kx.free()
					vx.free()
				}
			}
			_ = src.put(kx, vx, drift_ts(200, 0, 1)!)!
			mut snap2 := src.pin_snapshot()!
			defer {
				snap2.destroy()
			}

			plim := syncdata.PageLimits{
				max_records: max_rec
				max_bytes:   2048
			}
			mut p0 := snap1.export_page(0, plim)!
			mut p1 := snap1.export_page(p0.next_cursor(), plim)!
			mut p2 := snap1.export_page(p1.next_cursor(), plim)!
			mut p1_g2 := snap2.export_page(p0.next_cursor(), plim)!
			defer {
				p0.destroy()
				p1.destroy()
				p2.destroy()
				p1_g2.destroy()
			}

			// Out-of-order first page -> 252021 (err_page_order).
			mut stg := syncdata.new_snapshot_staging(dst_r.snapshot_decode_limits(2048)!)!
			defer {
				stg.destroy()
			}
			if _ := stg.stage_page(&p1) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// Tampered page digest -> 252023 (err_digest_mismatch).
			sz := p0.encoded_size()
			mut raw := []u8{len: sz, cap: sz}
			defer {
				unsafe { raw.free() }
			}
			_ = p0.encode_into(mut raw)!
			raw[raw.len - 1] ^= 0x01
			if mut bad := syncdata.decode_snapshot_page(raw, 2048) {
				bad.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// Cross-generation page rejected (252019), staging intact.
			stg.stage_page(&p0)!
			if _ := stg.stage_page(&p1_g2) {
			} else {
				bool_sec = errors.code_of(err) == syncdata.err_generation_mismatch
				errors.destroy_error(err)
			}
			stg.stage_page(&p1)!
			stg.stage_page(&p2)!

			// Local generation drift rejected (252019), target intact.
			stale_gen := dst_r.generation()
			_ = dst_r.put(kx, vx, drift_ts(300, 0, 2)!)!
			gen_after_write := dst_r.generation()
			if _ := dst_r.merge_staged_snapshot(&stg, stale_gen) {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_out = dst_r.generation() == gen_after_write && dst_r.key_count() == 1

			// Membership epoch change invalidates both gc_tombstones_for_epoch and merge_staged_snapshot (252020).
			dst_r.advance_membership_epoch(2)!
			gen_ep2 := dst_r.generation()
			if _ := dst_r.merge_staged_snapshot(&stg, gen_ep2) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			bool_tert = dst_r.generation() == gen_ep2 && dst_r.key_count() == 1
		}
		'delta_interval_peer_sync_and_gc' {
			n_keys := int(ctx.when_int(case_id, 'int_input')!)
			hot_k := int(ctx.when_int(case_id, 'int_arg')!)
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			r3 := clock.new_replica_id(3)!
			cfg := syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'drift.delta.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .gc_after_causal_stability
				provenance_overflow: .reject_when_full
				max_keys:            64
				max_replicas:        8
				max_counter:         10_000
				max_pending_dots:    64
				max_siblings:        8
				max_key_bytes:       64
				max_value_bytes:     128
				max_provenance:      8
			}
			mut a := syncdata.new_local_replica(r1, cfg)!
			mut p2 := syncdata.new_local_replica(r2, cfg)!
			mut p3 := syncdata.new_local_replica(r3, cfg)!
			mut p2_oracle := syncdata.new_local_replica(r2, cfg)!
			mut p3_oracle := syncdata.new_local_replica(r3, cfg)!
			defer {
				a.destroy()
				p2.destroy()
				p3.destroy()
				p2_oracle.destroy()
				p3_oracle.destroy()
			}
			a.enable_delta_intervals(syncdata.DeltaIntervalConfig{
				max_peers:       8
				max_intervals:   64
				max_key_bytes:   64
				overflow_policy: .evict_oldest
			})!
			a.register_delta_peer(r2, 0)!
			a.register_delta_peer(r3, 0)!

			for i in 0 .. n_keys {
				k := [u8(`k`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				v := [u8(`v`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				_ = a.put(k, v, drift_ts(u64(100 + i), 0, 1)!)!
				unsafe {
					k.free()
					v.free()
				}
			}
			// Sync both peers on initial state and compact buffer to 0 retained keys.
			mut e2_init := a.export_changeset_for_peer(r2)!
			mut e3_init := a.export_changeset_for_peer(r3)!
			_ = p2.apply_changeset(e2_init.changeset())!
			_ = p3.apply_changeset(e3_init.changeset())!
			_ = p2_oracle.merge(&a)!
			_ = p3_oracle.merge(&a)!
			a.ack_delta_peer(r2, e2_init.exported_seq())!
			a.ack_delta_peer(r3, e3_init.exported_seq())!
			e2_init.destroy()
			e3_init.destroy()
			_ = a.compact_delta_intervals()!

			// Overwrite hot_k keys 4 times each (coalescing -> exactly hot_k retained keys!).
			for round in 0 .. 4 {
				for h in 0 .. hot_k {
					k := [u8(`k`), `0`, u8(`0` + h)]
					v := [u8(`h`), u8(`0` + round), u8(`0` + h)]
					_ = a.put(k, v, drift_ts(u64(300 + round * 10 + h), 0, 1)!)!
					unsafe {
						k.free()
						v.free()
					}
				}
			}
			int_out = i64(a.delta_interval_stats()!.retained_keys)

			// Export to p2 (VV-filtered, below crossover: 2*16=32 < 40!) and verify BIT-EXACT encoded bytes vs export_changeset_since + full merge!
			mut e2_hot := a.export_changeset_for_peer_since(r2, p2.version_vector())!
			mut cs_lin := a.export_changeset_since(p2.version_vector())!
			s_hot := e2_hot.changeset().encoded_size()
			s_lin := cs_lin.encoded_size()
			mut bytes_match := s_hot == s_lin && e2_hot.len() == cs_lin.len()
			if bytes_match && s_hot > 0 {
				mut bh := []u8{len: s_hot, cap: s_hot}
				mut bl := []u8{len: s_lin, cap: s_lin}
				_ = e2_hot.changeset().encode_into(mut bh)!
				_ = cs_lin.encode_into(mut bl)!
				bytes_match = bh == bl
				unsafe {
					bh.free()
					bl.free()
				}
			}
			bool_out = bytes_match
			_ = p2.apply_peer_delta(&e2_hot)!
			_ = p2_oracle.merge(&a)!
			a.ack_delta_peer_with_vv(r2, e2_hot.exported_seq(), e2_hot.peer_incarnation(),
				p2.version_vector())!
			a.ack_delta_peer(r2, 1)! // stale ACK ignored monotonically
			e2_hot.destroy()
			cs_lin.destroy()
			mut mt2 := p2.build_merkle_tree()!
			mut mt2o := p2_oracle.build_merkle_tree()!
			bool_out = bool_out && mt2.root()!.equal(mt2o.root()!)
			mt2.destroy()
			mt2o.destroy()

			// Delete k00 while p3 is offline; p2 syncs delete; A runs gc_tombstones.
			k_del := [u8(`k`), `0`, `0`]
			k_post := [u8(`z`), `9`, `9`]
			v_post := [u8(`p`), `9`, `9`]
			defer {
				unsafe {
					k_del.free()
					k_post.free()
					v_post.free()
				}
			}
			_ = a.delete(k_del, drift_ts(500, 0, 1)!)!
			mut e2_del := a.export_changeset_for_peer(r2)!
			_ = p2.apply_changeset(e2_del.changeset())!
			a.ack_delta_peer(r2, e2_del.exported_seq())!
			e2_del.destroy()
			_ = a.gc_tombstones(p2.version_vector())!

			// Offline p3 fails closed with 252011 (err_unsafe_gc_horizon)!
			if mut bad_gc := a.export_changeset_for_peer(r3) {
				bad_gc.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			// Recover p3 via PinnedSnapshot + snap.delta_seq() despite concurrent write k_post on A!
			mut snap := a.pin_snapshot()!
			defer {
				snap.destroy()
			}
			snap_seq := snap.delta_seq()
			_ = a.put(k_post, v_post, drift_ts(600, 0, 1)!)!
			mut stg := syncdata.new_snapshot_staging(p3.snapshot_decode_limits(4096)!)!
			defer {
				stg.destroy()
			}
			mut cur := u64(0)
			for {
				mut pg := snap.export_page(cur, syncdata.PageLimits{
					max_records: 8
					max_bytes:   4096
				})!
				stg.stage_page(&pg)!
				done := pg.is_last()
				cur = pg.next_cursor()
				pg.destroy()
				if done {
					break
				}
			}
			_ = p3.merge_staged_snapshot(&stg, p3.generation())!
			a.reset_delta_peer(r3, snap_seq)!
			mut e3_tail := a.export_changeset_for_peer(r3)!
			int_tert = i64(e3_tail.len())
			_ = p3.apply_changeset(e3_tail.changeset())!
			a.ack_delta_peer(r3, e3_tail.exported_seq())!
			e3_tail.destroy()

			// Resync p2 past direct-GC removal_barrier_seq via snapshot + reset_delta_peer_with_vv,
			// deliver k_post via delta, and compact all acknowledged slots -> 0 retained keys!
			mut p2_barrier_ok := false
			if mut bad_p2 := a.export_changeset_for_peer_since(r2, p2.version_vector()) {
				bad_p2.destroy()
			} else {
				p2_barrier_ok = errors.code_of(err) == syncdata.err_interval_expired
				errors.destroy_error(err)
			}
			_ = p2.merge_staged_snapshot(&stg, p2.generation())!
			a.reset_delta_peer_with_vv(r2, snap_seq, snap.version_vector())!
			mut e2_tail := a.export_changeset_for_peer_since(r2, p2.version_vector())!
			_ = p2.apply_peer_delta(&e2_tail)!
			a.ack_delta_peer_with_vv(r2, e2_tail.exported_seq(), e2_tail.peer_incarnation(),
				p2.version_vector())!
			e2_tail.destroy()
			_ = a.compact_delta_intervals()!
			int_sec = i64(a.delta_interval_stats()!.retained_keys)

			_ = p3_oracle.merge(&a)!
			mut mt3 := p3.build_merkle_tree()!
			mut mt3o := p3_oracle.build_merkle_tree()!
			bool_sec = p2_barrier_ok && mt3.root()!.equal(mt3o.root()!)
			mt3.destroy()
			mt3o.destroy()

			mut dst := []u8{len: 32, cap: 32}
			defer {
				unsafe { dst.free() }
			}
			_, f_del := p3.get_value_copy_into(k_del, mut dst)!
			n_post, f_post := p3.get_value_copy_into(k_post, mut dst)!
			bool_tert = !f_del && f_post && dst[..n_post] == v_post
		}
		'delta_interval_bounds_and_expiry' {
			lim := int(ctx.when_int(case_id, 'int_limit')!)
			r1 := clock.new_replica_id(1)!
			r2 := clock.new_replica_id(2)!
			cfg := syncdata.LocalReplicaConfig{
				schema_version:      1
				domain_tag:          'drift.delta.bnd.v1'
				conflict_mode:       .multi_value_explicit
				tombstone_gc:        .gc_after_causal_stability
				provenance_overflow: .reject_when_full
				max_keys:            32
				max_replicas:        4
				max_counter:         1000
				max_pending_dots:    16
				max_siblings:        4
				max_key_bytes:       64
				max_value_bytes:     128
				max_provenance:      8
			}
			mut a_rej := syncdata.new_local_replica(r1, cfg)!
			mut a_ev := syncdata.new_local_replica(r1, cfg)!
			mut p2 := syncdata.new_local_replica(r2, cfg)!
			defer {
				a_rej.destroy()
				a_ev.destroy()
				p2.destroy()
			}

			// Disabled delta tracking -> 252026 (err_delta_tracking_disabled).
			if _ := a_rej.delta_interval_stats() {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// .unset overflow policy -> 252001 (err_invalid_config).
			if _ := a_rej.enable_delta_intervals(syncdata.DeltaIntervalConfig{
				max_peers:       4
				max_intervals:   lim
				max_key_bytes:   64
				overflow_policy: .unset
			}) {
			} else {
				bool_out = errors.code_of(err) == syncdata.err_invalid_config
				errors.destroy_error(err)
			}

			// .reject_when_full: unregistered peer -> 252025; overflow key -> 252005 atomically.
			a_rej.enable_delta_intervals(syncdata.DeltaIntervalConfig{
				max_peers:       4
				max_intervals:   lim
				max_key_bytes:   64
				overflow_policy: .reject_when_full
			})!
			if mut bad_p := a_rej.export_changeset_for_peer(r2) {
				bad_p.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			for i in 0 .. lim {
				k := [u8(`r`), u8(`0` + i)]
				v := [u8(`v`), u8(`0` + i)]
				_ = a_rej.put(k, v, drift_ts(u64(100 + i), 0, 1)!)!
				unsafe {
					k.free()
					v.free()
				}
			}
			gen_before := a_rej.generation()
			kx := [u8(`r`), `9`]
			vx := [u8(`v`), `9`]
			defer {
				unsafe {
					kx.free()
					vx.free()
				}
			}
			if _ := a_rej.put(kx, vx, drift_ts(200, 0, 1)!) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			bool_sec = a_rej.generation() == gen_before && a_rej.key_count() == lim

			// .evict_oldest: exceeding max_intervals evicts oldest and fails closed with 252024;
			// silent peer restart VV regression also fails closed with 252024.
			a_ev.enable_delta_intervals(syncdata.DeltaIntervalConfig{
				max_peers:       4
				max_intervals:   lim
				max_key_bytes:   64
				overflow_policy: .evict_oldest
			})!
			a_ev.register_delta_peer(r2, 0)!
			for i in 0 .. lim + 2 {
				k := [u8(`e`), u8(`0` + i)]
				v := [u8(`v`), u8(`0` + i)]
				_ = a_ev.put(k, v, drift_ts(u64(100 + i), 0, 1)!)!
				unsafe {
					k.free()
					v.free()
				}
			}
			if mut bad_exp := a_ev.export_changeset_for_peer(r2) {
				bad_exp.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			// Reset peer to head_seq, then verify:
			// (1) silent peer restart with empty VV -> 252024,
			// (2) delayed pre-restart partial export rejected by apply_peer_delta -> 252024,
			// (3) stale incarnation ACK rejected -> 252019!
			st_ev := a_ev.delta_interval_stats()!
			a_ev.reset_delta_peer(r2, st_ev.head_seq)!
			inc_after := a_ev.delta_peer_watermark(r2)!.incarnation
			mut reg_ok := false
			if mut bad_reg := a_ev.export_changeset_for_peer_since(r2, p2.version_vector()) {
				bad_reg.destroy()
			} else {
				reg_ok = errors.code_of(err) == syncdata.err_interval_expired
				errors.destroy_error(err)
			}
			_ = a_ev.put(kx, vx, drift_ts(300, 0, 1)!)!
			mut part_pe := a_ev.export_changeset_for_peer(r2)!
			mut delayed_ok := false
			if _ := p2.apply_peer_delta(&part_pe) {
			} else {
				delayed_ok = errors.code_of(err) == syncdata.err_interval_expired
					&& p2.key_count() == 0
				errors.destroy_error(err)
			}
			part_pe.destroy()
			mut inc_ok := false
			if _ := a_ev.ack_delta_peer_with_vv(r2, a_ev.delta_interval_stats()!.head_seq,
				inc_after - 1, p2.version_vector())
			{
			} else {
				inc_ok = errors.code_of(err) == syncdata.err_generation_mismatch
				errors.destroy_error(err)
			}
			bool_tert = reg_ok && delayed_ok && inc_ok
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

fn test_syncdata_crdt_contract() ! {
	cases := [
		'crdt-counters-aci-and-bounds',
		'crdt-lww-register-total-order-and-tombstone',
		'crdt-orset-add-wins-and-causal-remove',
		'crdt-mv-conflict-resolve-provenance',
		'crdt-changeset-delta-sync-and-schema',
		'crdt-tombstone-gc-causal-stability',
		'crdt-generic-replica-and-merkle-bridge',
		'crdt-invalid-resolution-and-no-conflict',
		'crdt-zero-and-unset-rejected',
		'crdt-paginated-snapshot-c1-and-gc',
		'crdt-snapshot-guards-and-epoch',
		'crdt-delta-interval-peer-sync-and-gc',
		'crdt-delta-interval-bounds-and-expiry',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'syncdata-crdt'
		test:     'tools.drift.tests.syncdata_crdt_drift_test#test_syncdata_crdt_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_syncdata_crdt_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
