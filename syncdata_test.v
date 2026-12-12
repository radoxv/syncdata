module syncdata

import base.errors
import syncdata.clock

@[heap]
struct TestBox[T] {
mut:
	v T
}

fn make_ts(phys u64, log u32, rep u64) !clock.HybridTimestamp {
	r := clock.new_replica_id(rep)!
	return clock.new_hybrid_timestamp(phys, log, r)
}

fn default_lr_cfg() LocalReplicaConfig {
	return LocalReplicaConfig{
		schema_version:      1
		domain_tag:          'syncdata.test.v1'
		conflict_mode:       .multi_value_explicit
		tombstone_gc:        .gc_after_causal_stability
		provenance_overflow: .reject_when_full
		max_keys:            16
		max_replicas:        8
		max_counter:         1000
		max_pending_dots:    16
		max_siblings:        8
		max_key_bytes:       64
		max_value_bytes:     256
		max_provenance:      8
	}
}

fn test_gcounter_and_pncounter_unit_bounds_and_codec() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!

	// Unset / invalid config rejected
	if _ := new_gcounter(r1, CounterConfig{ max_replicas: 0, max_per_replica: 10 }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if _ := new_gcounter(r1, CounterConfig{ max_replicas: 4, max_per_replica: max_u64 }) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// Zero-value CRDT rejected
	mut zg := GCounter{}
	if _ := zg.increment(1) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}

	cfg := CounterConfig{
		max_replicas:    2
		max_per_replica: 10
	}
	mut g1 := new_gcounter(r1, cfg)!
	mut g2 := new_gcounter(r2, cfg)!
	mut g3 := new_gcounter(r3, cfg)!
	defer {
		g1.destroy()
		g2.destroy()
		g3.destroy()
	}

	g1.increment(7)!
	if _ := g1.increment(4) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert g1.value() == 7

	g2.increment(5)!
	g1.merge(&g2)!
	assert g1.value() == 12

	// Merging 3rd replica exceeds max_replicas=2 atomically
	g3.increment(1)!
	if _ := g1.merge(&g3) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert g1.value() == 12

	// Binary round-trip & tamper
	sz := g1.encoded_size()
	mut buf := []u8{len: sz, cap: sz}
	defer {
		unsafe { buf.free() }
	}
	mut short := []u8{len: sz - 1, cap: sz - 1, init: u8(0xAA)}
	defer {
		unsafe { short.free() }
	}
	if _ := g1.encode_into(mut short) {
		assert false
	} else {
		assert errors.code_of(err) == err_buffer_too_small
		assert short[0] == 0xAA
		errors.destroy_error(err)
	}
	written := g1.encode_into(mut buf)!
	assert written == sz
	mut dec := decode_gcounter(buf, cfg)!
	defer {
		dec.destroy()
	}
	assert dec.value() == 12
	buf[0] = u8(`X`)
	if _ := decode_gcounter(buf, cfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// PNCounter exact i64 boundary & overflow
	pn_cfg := CounterConfig{
		max_replicas:    2
		max_per_replica: max_u64 / 2
	}
	mut pn1 := new_pncounter(r1, pn_cfg)!
	mut pn2 := new_pncounter(r2, pn_cfg)!
	defer {
		pn1.destroy()
		pn2.destroy()
	}
	pn1.increment(u64(max_i64))!
	pn2.increment(10)!
	pn1.merge(&pn2)!
	if _ := pn1.value() {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	pn1.decrement(10)!
	assert pn1.value()! == max_i64

	// PNCounter codec round-trip & tamper
	mut pn_small := new_pncounter(r1, CounterConfig{ max_replicas: 4, max_per_replica: 100 })!
	defer {
		pn_small.destroy()
	}
	pn_small.increment(12)!
	pn_small.decrement(5)!
	assert pn_small.value()! == 7
	pn_sz := pn_small.encoded_size()
	mut pn_buf := []u8{len: pn_sz, cap: pn_sz}
	defer {
		unsafe { pn_buf.free() }
	}
	_ = pn_small.encode_into(mut pn_buf)!
	mut pn_dec := decode_pncounter(pn_buf, CounterConfig{ max_replicas: 4, max_per_replica: 100 })!
	defer {
		pn_dec.destroy()
	}
	assert pn_dec.value()! == 7
	pn_buf[12] = u8(`X`)
	if _ := decode_pncounter(pn_buf, CounterConfig{ max_replicas: 4, max_per_replica: 100 }) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}
}

fn test_lww_register_unit_and_codec() ! {
	cfg := LwwRegisterConfig{
		max_value_bytes: 16
	}
	mut l1 := &TestBox[LwwRegister]{
		v: new_lww_register(cfg)!
	}
	mut l2 := &TestBox[LwwRegister]{
		v: new_lww_register(cfg)!
	}
	defer {
		l1.v.destroy()
		l2.v.destroy()
		unsafe {
			free(l1)
			free(l2)
		}
	}
	ts1 := make_ts(1000, 0, 1)!
	ts2 := make_ts(1000, 0, 2)!
	va := [u8(`a`), `b`]
	vb := [u8(`c`), `d`]
	defer {
		unsafe {
			va.free()
			vb.free()
		}
	}
	assert l1.v.set(va, ts1)! == true
	assert l1.v.set(va, ts1)! == false
	assert l2.v.set(vb, ts2)! == true
	l1.v.merge(&l2.v)!
	assert l1.v.value_view()? == vb
	assert l1.v.delete(ts2)! == true // tombstone beats live at identical ts2!
	assert l1.v.is_tombstone()
	assert l1.v.value_view() == none

	sz := l1.v.encoded_size()
	mut buf := []u8{len: sz, cap: sz}
	defer {
		unsafe { buf.free() }
	}
	_ = l1.v.encode_into(mut buf)!
	mut dec := &TestBox[LwwRegister]{
		v: decode_lww_register(buf, cfg)!
	}
	defer {
		dec.v.destroy()
		unsafe { free(dec) }
	}
	assert dec.v.is_tombstone()
	buf[4] = 9
	if _ := decode_lww_register(buf, cfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}
}

fn test_orset_unit_and_codec() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	cfg := OrSetConfig{
		max_elements:      4
		max_tags:          8
		max_element_bytes: 16
		max_replicas:      4
		max_pending_dots:  8
		max_counter:       100
	}
	mut s1 := &TestBox[OrSet]{
		v: new_orset(r1, cfg)!
	}
	mut s2 := &TestBox[OrSet]{
		v: new_orset(r2, cfg)!
	}
	defer {
		s1.v.destroy()
		s2.v.destroy()
		unsafe {
			free(s1)
			free(s2)
		}
	}
	e1 := [u8(`x`)]
	e2 := [u8(`y`)]
	defer {
		unsafe {
			e1.free()
			e2.free()
		}
	}
	_ = s1.v.add(e1)!
	_ = s2.v.add(e2)!
	s1.v.merge(&s2.v)!
	assert s1.v.len() == 2
	assert s1.v.element_at(0)! == e1
	assert s1.v.element_at(1)! == e2
	assert s1.v.remove(e1)! == true
	assert s1.v.contains(e1) == false
	assert s1.v.len() == 1

	sz := s1.v.encoded_size()
	mut buf := []u8{len: sz, cap: sz}
	defer {
		unsafe { buf.free() }
	}
	_ = s1.v.encode_into(mut buf)!
	mut dec := &TestBox[OrSet]{
		v: decode_orset(buf, cfg)!
	}
	defer {
		dec.v.destroy()
		unsafe { free(dec) }
	}
	assert dec.v.len() == 1
	assert dec.v.contains(e2)
	buf[4] = 0 // zero local_id -> corrupt
	buf[5] = 0
	buf[6] = 0
	buf[7] = 0
	buf[8] = 0
	buf[9] = 0
	buf[10] = 0
	buf[11] = 0
	if _ := decode_orset(buf, cfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}
}

fn test_mv_register_unit_and_codec() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	cfg := MvRegisterConfig{
		max_siblings:     4
		max_value_bytes:  32
		max_replicas:     4
		max_pending_dots: 8
		max_counter:      100
	}
	mut m1 := new_mv_register(cfg)!
	mut m2 := new_mv_register(cfg)!
	defer {
		m1.destroy()
		m2.destroy()
	}
	v1 := [u8(`1`)]
	v2 := [u8(`2`)]
	defer {
		unsafe {
			v1.free()
			v2.free()
		}
	}
	_ = m1.set(r1, v1, make_ts(100, 0, 1)!)!
	_ = m2.set(r2, v2, make_ts(101, 0, 2)!)!
	m1.merge(&m2)!
	assert m1.has_conflict()
	assert m1.sibling_count() == 2

	sz := m1.encoded_size()
	mut buf := []u8{len: sz, cap: sz}
	defer {
		unsafe { buf.free() }
	}
	_ = m1.encode_into(mut buf)!
	mut dec := decode_mv_register(buf, cfg)!
	defer {
		dec.destroy()
	}
	assert dec.sibling_count() == 2
	buf[sz - 1] ^= 0xFF
	// Mutating value bytes is valid payload, but mutating header reserved byte is corrupt:
	buf[12] = 1
	if _ := decode_mv_register(buf, cfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}
}

fn test_local_replica_conflict_stale_foreign_domain_and_changeset() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!

	cfg := default_lr_cfg()
	mut a := new_local_replica(r1, cfg)!
	mut b := new_local_replica(r2, cfg)!
	mut c := new_local_replica(r3, cfg)!
	defer {
		a.destroy()
		b.destroy()
		c.destroy()
	}

	k := [u8(`d`), `o`, `c`]
	va := [u8(`v`), `A`]
	vb := [u8(`v`), `B`]
	vc := [u8(`v`), `C`]
	defer {
		unsafe {
			k.free()
			va.free()
			vb.free()
			vc.free()
		}
	}

	_ = a.put(k, va, make_ts(100, 0, 1)!)!
	_ = b.put(k, vb, make_ts(101, 0, 2)!)!
	_ = a.merge(&b)!
	assert a.has_conflict(k)

	mut dst := []u8{len: 64, cap: 64}
	defer {
		unsafe { dst.free() }
	}
	if _, _ := a.get_value_copy_into(k, mut dst) {
		assert false
	} else {
		assert errors.code_of(err) == err_conflict_unresolved
		errors.destroy_error(err)
	}

	// Capture conflict on 2 siblings, then merge a 3rd sibling -> stale resolution rejected!
	mut conf := a.conflict(k)!
	defer {
		conf.destroy()
	}
	mut stale_res := conf.resolve(ResolutionChoice{
		strategy:     .choose_branch
		branch_index: 0
		resolver:     r1
		resolved_at:  make_ts(200, 0, 1)!
		reason:       'stale check'
	})!
	defer {
		stale_res.destroy()
	}
	_ = c.put(k, vc, make_ts(102, 0, 3)!)!
	_ = a.merge(&c)!
	if _ := a.apply_resolution(&stale_res) {
		assert false
	} else {
		assert errors.code_of(err) == err_stale_conflict
		errors.destroy_error(err)
	}

	// Foreign domain resolution rejected
	mut foreign_cfg := LocalReplicaConfig{
		...cfg
		domain_tag: 'other.domain.v1'
	}
	mut f_rep := new_local_replica(r1, foreign_cfg)!
	mut f_rep2 := new_local_replica(r2, foreign_cfg)!
	defer {
		f_rep.destroy()
		f_rep2.destroy()
	}
	_ = f_rep.put(k, va, make_ts(100, 0, 1)!)!
	_ = f_rep2.put(k, vb, make_ts(101, 0, 2)!)!
	_ = f_rep.merge(&f_rep2)!
	mut f_conf := f_rep.conflict(k)!
	defer {
		f_conf.destroy()
	}
	mut f_res := f_conf.resolve(ResolutionChoice{
		strategy:     .choose_branch
		branch_index: 0
		resolver:     r1
		resolved_at:  make_ts(200, 0, 1)!
		reason:       'foreign domain'
	})!
	defer {
		f_res.destroy()
	}
	if _ := a.apply_resolution(&f_res) {
		assert false
	} else {
		assert errors.code_of(err) == err_domain_mismatch
		errors.destroy_error(err)
	}

	// Cross-mode ChangeSet rejected atomically
	mut lww_rep := new_local_replica(r2, LocalReplicaConfig{
		...cfg
		conflict_mode: .lww_hybrid_clock
	})!
	defer {
		lww_rep.destroy()
	}
	mut empty_vv := new_version_vector(clock.VectorClockConfig{ max_replicas: 8, max_counter: 1000 })!
	defer {
		empty_vv.destroy()
	}
	mut cs := a.export_changeset_since(&empty_vv)!
	defer {
		cs.destroy()
	}
	if _ := lww_rep.apply_changeset(&cs) {
		assert false
	} else {
		assert errors.code_of(err) == err_conflict_mode_mismatch
		errors.destroy_error(err)
	}
	assert lww_rep.key_count() == 0

	// ChangeSet binary round-trip & tamper
	cs_sz := cs.encoded_size()
	mut cs_buf := []u8{len: cs_sz, cap: cs_sz}
	defer {
		unsafe { cs_buf.free() }
	}
	_ = cs.encode_into(mut cs_buf)!
	cs_lim := ChangeSetLimits{
		max_entries:      16
		max_key_bytes:    64
		max_value_bytes:  256
		max_replicas:     8
		max_counter:      1000
		max_pending_dots: 16
		max_total_bytes:  4096
	}
	mut cs_dec := decode_changeset(cs_buf, cs_lim)!
	defer {
		cs_dec.destroy()
	}
	assert cs_dec.len() == cs.len()
	cs_buf[16] = 9
	if _ := decode_changeset(cs_buf, cs_lim) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}
}

fn shared_worker(sr_in SharedReplica, worker_id u64, count int) {
	mut sr := sr_in
	rep := clock.new_replica_id(worker_id) or {
		errors.destroy_error(err)
		return
	}
	mut empty_vv := new_version_vector(clock.VectorClockConfig{
		max_replicas: 8
		max_counter:  1000
	}) or {
		errors.destroy_error(err)
		return
	}
	defer {
		empty_vv.destroy()
	}
	mut dst := []u8{len: 64, cap: 64}
	defer {
		unsafe { dst.free() }
	}
	for i in 0 .. count {
		k := [u8(`k`), u8(worker_id), u8(i)]
		v := [u8(`v`), u8(worker_id), u8(i)]
		ts := clock.new_hybrid_timestamp(u64(1000 + i), u32(i), rep) or {
			unsafe {
				k.free()
				v.free()
			}
			errors.destroy_error(err)
			return
		}
		if _ := sr.put(k, v, ts) {
		} else {
			errors.destroy_error(err)
		}
		if _, _ := sr.get_value_copy_into(k, mut dst) {
		} else {
			errors.destroy_error(err)
		}
		if mut cs := sr.export_changeset_since(&empty_vv) {
			cs.destroy()
		} else {
			errors.destroy_error(err)
		}
		if mut mt := sr.build_merkle_tree() {
			mt.destroy()
		} else {
			errors.destroy_error(err)
		}
		unsafe {
			k.free()
			v.free()
		}
	}
}

fn test_shared_replica_concurrent_tsan() ! {
	r1 := clock.new_replica_id(1)!
	mut sr := new_shared_replica(r1, LocalReplicaConfig{
		...default_lr_cfg()
		max_keys: 64
	})!
	defer {
		sr.destroy()
	}
	mut threads := []thread{len: 4, cap: 4}
	defer {
		unsafe { threads.free() }
	}
	for t in 0 .. 4 {
		threads[t] = spawn shared_worker(sr, u64(t + 1), 8)
	}
	threads.wait()
	assert sr.key_count() == 32
	mut mt := sr.build_merkle_tree()!
	defer {
		mt.destroy()
	}
	assert mt.len() == 32
}

fn test_changeset_preserves_concurrent_siblings_repro_a_and_b() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!
	cfg := default_lr_cfg()

	k := [u8(`k`), `1`]
	v_a := [u8(`v`), `a`]
	v_b := [u8(`v`), `b`]
	v_c := [u8(`v`), `c`]
	defer {
		unsafe {
			k.free()
			v_a.free()
			v_b.free()
			v_c.free()
		}
	}

	// Repro A: A and B write k concurrently; A merges B (2 siblings).
	// Fresh C applies A.export_changeset_since(empty_vv) -> C must have 2 siblings
	// with exact same sibling dots/values and exact same Merkle root as C_full.merge(&A).
	mut a := new_local_replica(r1, cfg)!
	mut b := new_local_replica(r2, cfg)!
	mut c_delta := new_local_replica(r3, cfg)!
	mut c_full := new_local_replica(r3, cfg)!
	defer {
		a.destroy()
		b.destroy()
		c_delta.destroy()
		c_full.destroy()
	}
	_ = a.put(k, v_a, make_ts(100, 0, 1)!)!
	_ = b.put(k, v_b, make_ts(101, 0, 2)!)!
	_ = a.merge(&b)!
	assert a.has_conflict(k)

	mut empty_vv := new_version_vector(clock.VectorClockConfig{
		max_replicas: 8
		max_counter:  1000
	})!
	defer {
		empty_vv.destroy()
	}
	mut cs_a := a.export_changeset_since(&empty_vv)!
	defer {
		cs_a.destroy()
	}
	_ = c_delta.apply_changeset(&cs_a)!
	_ = c_full.merge(&a)!
	assert c_delta.has_conflict(k)
	assert c_full.has_conflict(k)

	mut conf_d := c_delta.conflict(k)!
	mut conf_f := c_full.conflict(k)!
	defer {
		conf_d.destroy()
		conf_f.destroy()
	}
	assert conf_d.branch_count() == 2
	assert conf_f.branch_count() == 2
	for i in 0 .. 2 {
		bd := conf_d.branch_at(i)!
		bf := conf_f.branch_at(i)!
		assert bd.dot.equal(bf.dot)
		assert bd.value == bf.value
	}
	mut mt_d := c_delta.build_merkle_tree()!
	mut mt_f := c_full.build_merkle_tree()!
	defer {
		mt_d.destroy()
		mt_f.destroy()
	}
	assert mt_d.root()!.equal(mt_f.root()!)

	// Repro B: B2 already holds sibling A1 on k; A2 merges concurrent C1 (holding A1 & C1)
	// and exports A2.export_changeset_since(B2.vv) -> B2 applies delta -> B2 must retain
	// BOTH A1 and C1 (has_conflict(k) == true) and exact same Merkle root as full merge.
	mut a2 := new_local_replica(r1, cfg)!
	mut b2 := new_local_replica(r2, cfg)!
	mut b2_full := new_local_replica(r2, cfg)!
	mut c2 := new_local_replica(r3, cfg)!
	defer {
		a2.destroy()
		b2.destroy()
		b2_full.destroy()
		c2.destroy()
	}
	_ = a2.put(k, v_a, make_ts(200, 0, 1)!)!
	_ = b2.merge(&a2)!
	_ = b2_full.merge(&a2)!
	_ = c2.put(k, v_c, make_ts(201, 0, 3)!)!
	_ = a2.merge(&c2)!

	mut cs_b := a2.export_changeset_since(b2.version_vector())!
	defer {
		cs_b.destroy()
	}
	_ = b2.apply_changeset(&cs_b)!
	_ = b2_full.merge(&a2)!
	assert b2.has_conflict(k)
	assert b2_full.has_conflict(k)

	mut mt_b2 := b2.build_merkle_tree()!
	mut mt_b2f := b2_full.build_merkle_tree()!
	defer {
		mt_b2.destroy()
		mt_b2f.destroy()
	}
	assert mt_b2.root()!.equal(mt_b2f.root()!)
}

fn test_post_gc_changeset_fail_closed_and_full_merge_resync() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	cfg := LocalReplicaConfig{
		...default_lr_cfg()
		tombstone_gc: .gc_after_causal_stability
	}
	k_del := [u8(`k`), `d`]
	k_live := [u8(`k`), `l`]
	v1 := [u8(`v`), `1`]
	v2 := [u8(`v`), `2`]
	v3 := [u8(`v`), `3`]
	defer {
		unsafe {
			k_del.free()
			k_live.free()
			v1.free()
			v2.free()
			v3.free()
		}
	}

	mut sender := new_local_replica(r1, cfg)!
	mut stale := new_local_replica(r2, cfg)!
	mut caught_up := new_local_replica(r2, cfg)!
	defer {
		sender.destroy()
		stale.destroy()
		caught_up.destroy()
	}

	_ = sender.put(k_del, v1, make_ts(100, 0, 1)!)!
	_ = stale.merge(&sender)!
	mut stale_cs := stale.export_changeset_since(caught_up.version_vector())!
	defer {
		stale_cs.destroy()
	}

	// Sender deletes k_del, caught_up merges before GC, then sender GCs tombstone.
	_ = sender.delete(k_del, make_ts(200, 0, 1)!)!
	_ = caught_up.merge(&sender)!
	gc_rep := sender.gc_tombstones(sender.version_vector())!
	assert gc_rep.tombstones_reclaimed == 1

	// Post-GC sender -> stale pre-delete receiver: export_changeset_since(stale.vv) fails closed!
	if _ := sender.export_changeset_since(stale.version_vector()) {
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}

	// Full merge from post-GC sender cleanly removes the deleted key on stale!
	_ = stale.merge(&sender)!
	mut dst := []u8{len: 32, cap: 32}
	defer {
		unsafe { dst.free() }
	}
	_, found_after_full := stale.get_value_copy_into(k_del, mut dst)!
	assert found_after_full == false

	// Peer whose vv dominates gc_horizon CAN still export/apply deltas cleanly!
	_ = sender.put(k_live, v2, make_ts(300, 0, 1)!)!
	mut delta_ok := sender.export_changeset_since(caught_up.version_vector())!
	defer {
		delta_ok.destroy()
	}
	_ = caught_up.apply_changeset(&delta_ok)!
	n_live, found_live := caught_up.get_value_copy_into(k_live, mut dst)!
	assert found_live == true
	assert dst[..n_live] == v2

	// Stale pre-GC sender -> post-GC receiver: replaying stale ChangeSet does NOT resurrect k_del,
	// while a genuinely new concurrent dot DOES survive.
	_ = sender.apply_changeset(&stale_cs)!
	_, found_resurrect := sender.get_value_copy_into(k_del, mut dst)!
	assert found_resurrect == false

	_ = caught_up.put(k_del, v3, make_ts(350, 0, 2)!)!
	mut new_cs := caught_up.export_changeset_since(sender.version_vector())!
	defer {
		new_cs.destroy()
	}
	_ = sender.apply_changeset(&new_cs)!
	n_new, found_new := sender.get_value_copy_into(k_del, mut dst)!
	assert found_new == true
	assert dst[..n_new] == v3
}

fn test_decode_changeset_and_orset_reject_equivocating_dots() ! {
	r1 := clock.new_replica_id(1)!
	cfg := default_lr_cfg()
	mut rep := new_local_replica(r1, cfg)!
	defer {
		rep.destroy()
	}
	k1 := [u8(`k`), `1`]
	k2 := [u8(`k`), `2`]
	v1 := [u8(`v`), `1`]
	v2 := [u8(`v`), `2`]
	defer {
		unsafe {
			k1.free()
			k2.free()
			v1.free()
			v2.free()
		}
	}
	_ = rep.put(k1, v1, make_ts(100, 0, 1)!)!
	_ = rep.put(k2, v2, make_ts(101, 0, 1)!)!
	mut empty_vv := new_version_vector(clock.VectorClockConfig{
		max_replicas: 8
		max_counter:  1000
	})!
	defer {
		empty_vv.destroy()
	}
	mut cs := rep.export_changeset_since(&empty_vv)!
	defer {
		cs.destroy()
	}
	sz := cs.encoded_size()
	mut cs_raw := []u8{len: sz, cap: sz}
	defer {
		unsafe { cs_raw.free() }
	}
	_ = cs.encode_into(mut cs_raw)!

	// Patch entry 1's dot (replica, counter) to equal entry 0's dot (equivocation across k1 and k2).
	dom_len := int(read_u32_le(cs_raw, 20))
	ctx_sz := int(read_u32_le(cs_raw, 24))
	ent0_off := 32 + dom_len + ctx_sz
	ent0_klen := int(read_u32_le(cs_raw, ent0_off + 45))
	ent0_vlen := int(read_u32_le(cs_raw, ent0_off + 49))
	ent1_off := ent0_off + 53 + ent0_klen + ent0_vlen
	for b in 0 .. 16 {
		cs_raw[ent1_off + 8 + b] = cs_raw[ent0_off + 8 + b]
	}
	cs_lim := ChangeSetLimits{
		max_entries:      16
		max_key_bytes:    64
		max_value_bytes:  256
		max_replicas:     8
		max_counter:      1000
		max_pending_dots: 16
		max_total_bytes:  4096
	}
	if _ := decode_changeset(cs_raw, cs_lim) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// OrSet equivocating dot across two distinct elements e1 and e2.
	os_cfg := OrSetConfig{
		max_elements:      8
		max_tags:          16
		max_element_bytes: 16
		max_replicas:      4
		max_pending_dots:  8
		max_counter:       100
	}
	mut os := new_orset(r1, os_cfg)!
	defer {
		os.destroy()
	}
	e1 := [u8(`e`), `1`]
	e2 := [u8(`e`), `2`]
	defer {
		unsafe {
			e1.free()
			e2.free()
		}
	}
	_ = os.add(e1)!
	_ = os.add(e2)!
	os_sz := os.encoded_size()
	mut os_raw := []u8{len: os_sz, cap: os_sz}
	defer {
		unsafe { os_raw.free() }
	}
	_ = os.encode_into(mut os_raw)!
	os_ctx_sz := int(read_u32_le(os_raw, 12))
	tag0_off := 24 + os_ctx_sz
	tag0_elen := int(read_u32_le(os_raw, tag0_off + 16))
	tag1_off := tag0_off + 20 + tag0_elen
	for b in 0 .. 16 {
		os_raw[tag1_off + b] = os_raw[tag0_off + b]
	}
	if _ := decode_orset(os_raw, os_cfg) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}
}
