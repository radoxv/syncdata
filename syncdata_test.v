module syncdata

import base.errors
import syncdata.clock
import sync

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

fn make_snap_key(prefix u8, idx int) []u8 {
	mut b := []u8{len: 5, cap: 5}
	b[0] = prefix
	b[1] = `-`
	b[2] = u8(`0` + ((idx / 100) % 10))
	b[3] = u8(`0` + ((idx / 10) % 10))
	b[4] = u8(`0` + (idx % 10))
	return b
}

fn make_snap_val(tag u8, idx int) []u8 {
	mut b := []u8{len: 6, cap: 6}
	b[0] = tag
	b[1] = `-`
	b[2] = `v`
	b[3] = u8(`0` + ((idx / 100) % 10))
	b[4] = u8(`0` + ((idx / 10) % 10))
	b[5] = u8(`0` + (idx % 10))
	return b
}

fn test_local_replica_generation_gc_horizon_and_membership_epoch() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	cfg := default_lr_cfg()
	mut rep := new_local_replica(r1, cfg)!
	defer {
		rep.destroy()
	}
	assert rep.generation() == 1
	assert rep.membership_epoch() == 1
	assert !rep.has_gc_horizon()
	assert rep.gc_horizon().len() == 0

	k1 := make_snap_key(`k`, 1)
	v1 := make_snap_val(`a`, 1)
	defer {
		unsafe {
			k1.free()
			v1.free()
		}
	}
	_ = rep.put(k1, v1, make_ts(100, 0, 1)!)!
	assert rep.generation() == 2

	// Rejected put (empty key) MUST NOT increment generation.
	if _ := rep.put([]u8{}, v1, make_ts(101, 0, 1)!) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	assert rep.generation() == 2

	_ = rep.delete(k1, make_ts(102, 0, 1)!)!
	assert rep.generation() == 3

	// Advance membership epoch strictly monotonically; stale epoch fails closed on GC.
	if _ := rep.advance_membership_epoch(1) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	assert rep.generation() == 3

	mut stab := rep.version_vector().clone()!
	defer {
		stab.destroy()
	}
	rep.advance_membership_epoch(2)!
	assert rep.membership_epoch() == 2
	assert rep.generation() == 4

	if _ := rep.gc_tombstones_for_epoch(&stab, 1) {
		assert false
	} else {
		assert errors.code_of(err) == err_membership_epoch_mismatch
		errors.destroy_error(err)
	}
	assert rep.generation() == 4
	assert !rep.has_gc_horizon()
	assert rep.key_count() == 1

	gc_rep := rep.gc_tombstones_for_epoch(&stab, 2)!
	assert gc_rep.tombstones_reclaimed == 1
	assert rep.generation() == 5
	assert rep.has_gc_horizon()
	assert rep.gc_horizon().get(r1) == 2
	assert rep.gc_horizon().get(r2) == 0
}

fn test_paginated_snapshot_c1_regression_and_concurrent_gc_oracle() ! {
	r_a := clock.new_replica_id(1)!
	r_b := clock.new_replica_id(2)!
	r_c := clock.new_replica_id(3)!
	cfg := LocalReplicaConfig{
		schema_version:      1
		domain_tag:          'rm13.c1.v1'
		conflict_mode:       .multi_value_explicit
		tombstone_gc:        .gc_after_causal_stability
		provenance_overflow: .reject_when_full
		max_keys:            64
		max_replicas:        8
		max_counter:         10_000
		max_pending_dots:    64
		max_siblings:        8
		max_key_bytes:       64
		max_value_bytes:     256
		max_provenance:      16
	}
	mut rep_a := new_local_replica(r_a, cfg)!
	mut rep_b := new_local_replica(r_b, cfg)!
	mut rep_c := new_local_replica(r_c, cfg)!
	mut rep_a_at_pin := new_local_replica(r_a, cfg)!
	mut rep_c_oracle := new_local_replica(r_c, cfg)!
	defer {
		rep_a.destroy()
		rep_b.destroy()
		rep_c.destroy()
		rep_a_at_pin.destroy()
		rep_c_oracle.destroy()
	}

	// Step 1: A writes k00..k11; B and C both sync so C already owns dots covered by A's DVV (C1 trigger!).
	for i in 0 .. 12 {
		k := make_snap_key(`k`, i)
		v := make_snap_val(`i`, i)
		_ = rep_a.put(k, v, make_ts(u64(100 + i), 0, 1)!)!
		unsafe {
			k.free()
			v.free()
		}
	}
	_ = rep_b.merge(&rep_a)!
	_ = rep_c.merge(&rep_a)!
	_ = rep_c_oracle.merge(&rep_a)!

	// Step 2: C goes offline; A deletes k02 & k07, updates k05, inserts k12..k17, syncs with B, and GCs tombstones.
	k02 := make_snap_key(`k`, 2)
	k05 := make_snap_key(`k`, 5)
	k07 := make_snap_key(`k`, 7)
	v05_a := make_snap_val(`a`, 5)
	v05_c := make_snap_val(`c`, 5)
	k_local_c := make_snap_key(`c`, 1)
	v_local_c := make_snap_val(`c`, 1)
	k_conc_c := make_snap_key(`c`, 2)
	v_conc_c := make_snap_val(`c`, 2)
	k_after_pin := make_snap_key(`z`, 9)
	v_after_pin := make_snap_val(`z`, 9)
	k00 := make_snap_key(`k`, 0)
	defer {
		unsafe {
			k02.free()
			k05.free()
			k07.free()
			v05_a.free()
			v05_c.free()
			k_local_c.free()
			v_local_c.free()
			k_conc_c.free()
			v_conc_c.free()
			k_after_pin.free()
			v_after_pin.free()
			k00.free()
		}
	}
	_ = rep_a.delete(k02, make_ts(200, 0, 1)!)!
	_ = rep_a.delete(k07, make_ts(201, 0, 1)!)!
	_ = rep_a.put(k05, v05_a, make_ts(202, 0, 1)!)!
	for i in 12 .. 18 {
		k := make_snap_key(`k`, i)
		v := make_snap_val(`n`, i)
		_ = rep_a.put(k, v, make_ts(u64(210 + i), 0, 1)!)!
		unsafe {
			k.free()
			v.free()
		}
	}
	_ = rep_b.merge(&rep_a)!
	gc_r := rep_a.gc_tombstones(rep_b.version_vector())!
	assert gc_r.tombstones_reclaimed == 2
	assert rep_a.has_gc_horizon()

	// Capture exact oracle copy of A right before pinning.
	_ = rep_a_at_pin.merge(&rep_a)!

	// Meanwhile C makes concurrent offline writes (including concurrent conflict on k05).
	_ = rep_c.put(k_local_c, v_local_c, make_ts(205, 0, 3)!)!
	_ = rep_c.put(k05, v05_c, make_ts(206, 0, 3)!)!
	_ = rep_c_oracle.put(k_local_c, v_local_c, make_ts(205, 0, 3)!)!
	_ = rep_c_oracle.put(k05, v05_c, make_ts(206, 0, 3)!)!

	// Step 3: Delta export to lagging C fails closed with err_unsafe_gc_horizon (252011).
	if mut cs := rep_a.export_changeset_since(rep_c.version_vector()) {
		cs.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}

	// Step 4: Pin immutable snapshot on A, then mutate + GC A concurrently during export!
	mut snap := rep_a.pin_snapshot()!
	defer {
		snap.destroy()
	}
	pin_gen := snap.generation()
	assert pin_gen == rep_a.generation()

	_ = rep_a.delete(k00, make_ts(500, 0, 1)!)!
	_ = rep_a.put(k_after_pin, v_after_pin, make_ts(501, 0, 1)!)!
	_ = rep_b.merge(&rep_a)!
	_ = rep_a.gc_tombstones(rep_b.version_vector())!
	assert rep_a.generation() > pin_gen
	assert snap.generation() == pin_gen

	// Step 5: Stream paginated snapshot (max_records = 2 -> 8 pages!) over wire into SnapshotStaging.
	c_start_gen := rep_c.generation()
	dec_lim := rep_c.snapshot_decode_limits(4096)!
	mut staging := new_snapshot_staging(dec_lim)!
	defer {
		staging.destroy()
	}
	page_lim := PageLimits{
		max_records: 2
		max_bytes:   4096
	}
	mut cur := u64(0)
	mut pages := 0
	for {
		mut pg := snap.export_page(cur, page_lim)!
		pv := pg.view()!
		assert pv.generation == pin_gen
		assert pv.cursor == cur
		assert pv.digest.is_valid()
		sz := pg.encoded_size()
		mut wire := []u8{len: sz, cap: sz}
		written := pg.encode_into(mut wire) or {
			pg.destroy()
			unsafe { wire.free() }
			return err
		}
		assert written == sz
		pg.destroy()

		mut dec_pg := decode_snapshot_page(wire, 4096) or {
			unsafe { wire.free() }
			return err
		}
		unsafe { wire.free() }
		staging.stage_page(&dec_pg) or {
			dec_pg.destroy()
			return err
		}
		pages++
		is_last := dec_pg.is_last()
		cur = dec_pg.next_cursor()
		dec_pg.destroy()

		if pages == 1 {
			// Incomplete staging MUST NOT merge!
			assert !staging.is_complete()
			if _ := rep_c.merge_staged_snapshot(&staging, c_start_gen) {
				assert false
			} else {
				assert errors.code_of(err) == err_snapshot_incomplete
				errors.destroy_error(err)
			}
			// Simulate concurrent local write on C midway through paging!
			_ = rep_c.put(k_conc_c, v_conc_c, make_ts(300, 0, 3)!)!
			_ = rep_c_oracle.put(k_conc_c, v_conc_c, make_ts(300, 0, 3)!)!
		}
		if is_last {
			break
		}
	}
	assert pages >= 8
	assert staging.is_complete()

	// Step 6: Stale local generation rejected fail-closed without mutating C!
	gen_before_reject := rep_c.generation()
	if _ := rep_c.merge_staged_snapshot(&staging, c_start_gen) {
		assert false
	} else {
		assert errors.code_of(err) == err_generation_mismatch
		errors.destroy_error(err)
	}
	assert rep_c.generation() == gen_before_reject

	// Retry with current local generation -> single atomic causal merge!
	mrep := rep_c.merge_staged_snapshot(&staging, rep_c.generation())!
	oracle_mrep := rep_c_oracle.merge(&rep_a_at_pin)!
	assert mrep.keys_merged == oracle_mrep.keys_merged
	assert mrep.conflicts_active == 1 && oracle_mrep.conflicts_active == 1

	// Bit-exact Merkle root comparison against in-memory merge oracle!
	mut mt_c := rep_c.build_merkle_tree()!
	mut mt_o := rep_c_oracle.build_merkle_tree()!
	defer {
		mt_c.destroy()
		mt_o.destroy()
	}
	assert mt_c.root()!.equal(mt_o.root()!)

	// Direct C1 assertions: keys on pages 2..8 preserved, deleted+GC'd keys not resurrected,
	// concurrent local writes preserved, post-pin mutations on A absent.
	mut dst := []u8{len: 64, cap: 64}
	defer {
		unsafe { dst.free() }
	}
	_, f02 := rep_c.get_value_copy_into(k02, mut dst)!
	_, f07 := rep_c.get_value_copy_into(k07, mut dst)!
	_, f_after := rep_c.get_value_copy_into(k_after_pin, mut dst)!
	assert !f02 && !f07 && !f_after
	_, f00 := rep_c.get_value_copy_into(k00, mut dst)!
	assert f00
	n_lc, f_lc := rep_c.get_value_copy_into(k_local_c, mut dst)!
	assert f_lc && bytes_equal(dst[..n_lc], v_local_c)
	n_cc, f_cc := rep_c.get_value_copy_into(k_conc_c, mut dst)!
	assert f_cc && bytes_equal(dst[..n_cc], v_conc_c)
	assert rep_c.has_conflict(k05)
	for i in [1, 3, 4, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17] {
		k := make_snap_key(`k`, i)
		_, found := rep_c.get_value_copy_into(k, mut dst)!
		unsafe { k.free() }
		assert found
	}
	assert rep_c.has_gc_horizon()
}

fn test_paginated_snapshot_lww_and_empty_post_gc() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	lww_cfg := LocalReplicaConfig{
		schema_version:      1
		domain_tag:          'rm13.lww.v1'
		conflict_mode:       .lww_hybrid_clock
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
	mut a := new_local_replica(r1, lww_cfg)!
	mut b := new_local_replica(r2, lww_cfg)!
	mut b_oracle := new_local_replica(r2, lww_cfg)!
	defer {
		a.destroy()
		b.destroy()
		b_oracle.destroy()
	}
	for i in 0 .. 10 {
		k := make_snap_key(`l`, i)
		va := make_snap_val(`a`, i)
		vb := make_snap_val(`b`, i)
		_ = a.put(k, va, make_ts(u64(100 + i * 10), 0, 1)!)!
		if i % 2 == 0 {
			_ = b.put(k, vb, make_ts(u64(105 + i * 10), 0, 2)!)!
			_ = b_oracle.put(k, vb, make_ts(u64(105 + i * 10), 0, 2)!)!
		}
		unsafe {
			k.free()
			va.free()
			vb.free()
		}
	}
	mut snap := a.pin_snapshot()!
	defer {
		snap.destroy()
	}
	lim := b.snapshot_decode_limits(2048)!
	mut stg := new_snapshot_staging(lim)!
	defer {
		stg.destroy()
	}
	mut cur := u64(0)
	for {
		mut pg := snap.export_page(cur, PageLimits{ max_records: 3, max_bytes: 2048 })!
		stg.stage_page(&pg)!
		done := pg.is_last()
		cur = pg.next_cursor()
		pg.destroy()
		if done {
			break
		}
	}
	_ = b.merge_staged_snapshot(&stg, b.generation())!
	_ = b_oracle.merge(&a)!
	mut mt_b := b.build_merkle_tree()!
	mut mt_o := b_oracle.build_merkle_tree()!
	defer {
		mt_b.destroy()
		mt_o.destroy()
	}
	assert mt_b.root()!.equal(mt_o.root()!)

	// 0-entry post-GC source replica: delete and GC all keys, verify receiver removes them cleanly.
	mv_cfg := default_lr_cfg()
	mut src := new_local_replica(r1, mv_cfg)!
	mut dst_r := new_local_replica(r2, mv_cfg)!
	defer {
		src.destroy()
		dst_r.destroy()
	}
	kd := make_snap_key(`d`, 1)
	vd := make_snap_val(`d`, 1)
	defer {
		unsafe {
			kd.free()
			vd.free()
		}
	}
	_ = src.put(kd, vd, make_ts(100, 0, 1)!)!
	_ = dst_r.merge(&src)!
	_ = src.delete(kd, make_ts(200, 0, 1)!)!
	mut hor := src.version_vector().clone()!
	defer {
		hor.destroy()
	}
	_ = src.gc_tombstones(&hor)!
	assert src.key_count() == 0 && src.has_gc_horizon()

	mut snap0 := src.pin_snapshot()!
	defer {
		snap0.destroy()
	}
	mut pg0 := snap0.export_page(0, PageLimits{ max_records: 4, max_bytes: 2048 })!
	defer {
		pg0.destroy()
	}
	assert pg0.is_last() && pg0.total_entries() == 0 && pg0.record_count() == 0
	mut stg0 := new_snapshot_staging(dst_r.snapshot_decode_limits(2048)!)!
	defer {
		stg0.destroy()
	}
	stg0.stage_page(&pg0)!
	_ = dst_r.merge_staged_snapshot(&stg0, dst_r.generation())!
	assert dst_r.key_count() == 0 && dst_r.has_gc_horizon()
}

fn test_paginated_snapshot_error_guards_and_tamper() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	cfg := default_lr_cfg()
	mut src := new_local_replica(r1, cfg)!
	mut dst_r := new_local_replica(r2, cfg)!
	defer {
		src.destroy()
		dst_r.destroy()
	}
	for i in 0 .. 6 {
		k := make_snap_key(`g`, i)
		v := make_snap_val(`g`, i)
		_ = src.put(k, v, make_ts(u64(100 + i), 0, 1)!)!
		unsafe {
			k.free()
			v.free()
		}
	}
	mut snap1 := src.pin_snapshot()!
	defer {
		snap1.destroy()
	}
	// Mutate src to create a second distinct generation.
	kx := make_snap_key(`g`, 9)
	vx := make_snap_val(`g`, 9)
	defer {
		unsafe {
			kx.free()
			vx.free()
		}
	}
	_ = src.put(kx, vx, make_ts(200, 0, 1)!)!
	mut snap2 := src.pin_snapshot()!
	defer {
		snap2.destroy()
	}

	plim := PageLimits{
		max_records: 2
		max_bytes:   2048
	}
	mut p0 := snap1.export_page(0, plim)!
	mut p1 := snap1.export_page(p0.next_cursor(), plim)!
	mut p2 := snap1.export_page(p1.next_cursor(), plim)!
	mut p1_gen2 := snap2.export_page(p0.next_cursor(), plim)!
	defer {
		p0.destroy()
		p1.destroy()
		p2.destroy()
		p1_gen2.destroy()
	}

	// 1-byte-short encode leaves dst untouched.
	sz := p0.encoded_size()
	mut short_buf := []u8{len: sz - 1, cap: sz - 1, init: 0x33}
	defer {
		unsafe { short_buf.free() }
	}
	if _ := p0.encode_into(mut short_buf) {
		assert false
	} else {
		assert errors.code_of(err) == err_buffer_too_small
		errors.destroy_error(err)
	}
	for b in short_buf {
		assert b == 0x33
	}

	// Tampered body byte -> err_digest_mismatch (252023).
	mut raw := []u8{len: sz, cap: sz}
	defer {
		unsafe { raw.free() }
	}
	_ = p0.encode_into(mut raw)!
	raw[raw.len - 1] ^= 0x01
	if mut bad := decode_snapshot_page(raw, 2048) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_digest_mismatch
		errors.destroy_error(err)
	}

	// Staging guards: out-of-order first page, duplicate page, gap page, cross-generation page, extra page after is_last.
	mut stg := new_snapshot_staging(dst_r.snapshot_decode_limits(2048)!)!
	defer {
		stg.destroy()
	}
	if _ := stg.stage_page(&p1) {
		assert false
	} else {
		assert errors.code_of(err) == err_page_order
		errors.destroy_error(err)
	}
	assert !stg.has_header()

	stg.stage_page(&p0)!
	// Duplicate p0 rejected atomically.
	if _ := stg.stage_page(&p0) {
		assert false
	} else {
		assert errors.code_of(err) == err_page_order
		errors.destroy_error(err)
	}
	// Skipped p1 (giving p2 directly) rejected atomically.
	if _ := stg.stage_page(&p2) {
		assert false
	} else {
		assert errors.code_of(err) == err_page_order
		errors.destroy_error(err)
	}
	// Cross-generation page rejected atomically.
	if _ := stg.stage_page(&p1_gen2) {
		assert false
	} else {
		assert errors.code_of(err) == err_generation_mismatch
		errors.destroy_error(err)
	}
	assert stg.pages_staged() == 1 && stg.expected_cursor() == p0.next_cursor()

	// Complete staging cleanly, then extra page rejected.
	stg.stage_page(&p1)!
	stg.stage_page(&p2)!
	assert stg.is_complete()
	if _ := stg.stage_page(&p2) {
		assert false
	} else {
		assert errors.code_of(err) == err_page_order
		errors.destroy_error(err)
	}

	// Membership epoch mismatch on merge leaves target untouched.
	dst_r.advance_membership_epoch(2)!
	gen_before := dst_r.generation()
	if _ := dst_r.merge_staged_snapshot(&stg, gen_before) {
		assert false
	} else {
		assert errors.code_of(err) == err_membership_epoch_mismatch
		errors.destroy_error(err)
	}
	assert dst_r.generation() == gen_before && dst_r.key_count() == 0

	// Schema mismatch leaves target untouched.
	mut wrong_schema := new_local_replica(r2, LocalReplicaConfig{
		...cfg
		schema_version: 2
	})!
	defer {
		wrong_schema.destroy()
	}
	if _ := wrong_schema.merge_staged_snapshot(&stg, wrong_schema.generation()) {
		assert false
	} else {
		assert errors.code_of(err) == err_schema_mismatch
		errors.destroy_error(err)
	}
	assert wrong_schema.key_count() == 0

	// Zero-value teardown idempotency.
	mut zp := PinnedSnapshot{}
	zp.destroy()
	mut zpg := SnapshotPage{}
	zpg.destroy()
	mut zs := SnapshotStaging{}
	zs.destroy()
}

fn shared_snapshot_writer(sr_in SharedReplica, worker_id u64, count int) {
	mut sr := sr_in
	for i in 0 .. count {
		k := make_snap_key(u8(`w` + int(worker_id % 3)), int(worker_id) * 100 + i)
		v := make_snap_val(`t`, i)
		ts := make_ts(u64(1000 + int(worker_id) * 100 + i), 0, worker_id) or {
			errors.destroy_error(err)
			unsafe {
				k.free()
				v.free()
			}
			return
		}
		if _ := sr.put(k, v, ts) {
		} else {
			errors.destroy_error(err)
		}
		unsafe {
			k.free()
			v.free()
		}
	}
}

fn shared_snapshot_pinner(sr SharedReplica, rounds int) {
	for _ in 0 .. rounds {
		_ = sr.generation()
		_ = sr.membership_epoch()
		_ = sr.has_gc_horizon()
		if mut snap := sr.pin_snapshot() {
			mut cur := u64(0)
			for {
				if mut pg := snap.export_page(cur, PageLimits{ max_records: 4, max_bytes: 4096 }) {
					done := pg.is_last()
					cur = pg.next_cursor()
					pg.destroy()
					if done {
						break
					}
				} else {
					errors.destroy_error(err)
					break
				}
			}
			snap.destroy()
		} else {
			errors.destroy_error(err)
		}
	}
}

fn test_paginated_snapshot_cross_incarnation_lww_gc_and_rollback() ! {
	r_a := clock.new_replica_id(1)!
	r_x := clock.new_replica_id(2)!
	r_c := clock.new_replica_id(3)!
	cfg := default_lr_cfg()

	// 1. Adv-C1: Two incarnations of relay X both at generation 2, epoch 1, total_entries = 2.
	// Mixing page 0 from incarnation 2 and page 1 from incarnation 1 MUST fail closed!
	mut writer_a := new_local_replica(r_a, cfg)!
	mut relay_old := new_local_replica(r_x, cfg)!
	mut relay_new := new_local_replica(r_x, cfg)!
	mut recv := new_local_replica(r_c, cfg)!
	defer {
		writer_a.destroy()
		relay_old.destroy()
		relay_new.destroy()
		recv.destroy()
	}
	ka := [u8(`a`), `1`]
	kb := [u8(`b`), `1`]
	kc := [u8(`c`), `1`]
	va := [u8(`v`), `a`]
	vb := [u8(`v`), `b`]
	vc := [u8(`v`), `c`]
	defer {
		unsafe {
			ka.free()
			kb.free()
			kc.free()
			va.free()
			vb.free()
			vc.free()
		}
	}
	_ = writer_a.put(kc, vc, make_ts(100, 0, 1)!)!
	_ = writer_a.put(ka, va, make_ts(101, 0, 1)!)!
	_ = relay_old.merge(&writer_a)!
	assert relay_old.generation() == 2 && relay_old.key_count() == 2
	mut snap_old := relay_old.pin_snapshot()!
	defer {
		snap_old.destroy()
	}

	// Writer A deletes kc, GCs kc, and inserts kb; reconstructed relay_new merges A -> gen 2, 2 keys.
	_ = writer_a.delete(kc, make_ts(200, 0, 1)!)!
	mut h_a := writer_a.version_vector().clone()!
	defer {
		h_a.destroy()
	}
	_ = writer_a.gc_tombstones(&h_a)!
	_ = writer_a.put(kb, vb, make_ts(201, 0, 1)!)!
	_ = relay_new.merge(&writer_a)!
	assert relay_new.generation() == 2 && relay_new.key_count() == 2
	mut snap_new := relay_new.pin_snapshot()!
	defer {
		snap_new.destroy()
	}
	assert !snap_old.snapshot_digest().equal(snap_new.snapshot_digest())

	plim1 := PageLimits{
		max_records: 1
		max_bytes:   2048
	}
	mut p0_new := snap_new.export_page(0, plim1)!
	mut p1_old := snap_old.export_page(1, plim1)!
	mut p1_new := snap_new.export_page(1, plim1)!
	defer {
		p0_new.destroy()
		p1_old.destroy()
		p1_new.destroy()
	}
	mut stg := new_snapshot_staging(recv.snapshot_decode_limits(2048)!)!
	defer {
		stg.destroy()
	}
	stg.stage_page(&p0_new)!
	if _ := stg.stage_page(&p1_old) {
		assert false
	} else {
		assert errors.code_of(err) == err_digest_mismatch
		errors.destroy_error(err)
	}
	// Staging state remained completely intact after rejection; retrying valid p1_new succeeds!
	assert stg.pages_staged() == 1 && stg.staged_entries() == 1 && !stg.is_complete()
	stg.stage_page(&p1_new)!
	assert stg.is_complete()
	_ = recv.merge_staged_snapshot(&stg, recv.generation())!
	// Full CRDT-state oracle check: VV, DVV, GC horizon, and key set match relay_new!
	assert recv.version_vector().compare(relay_new.version_vector())! == .equal
	assert recv.has_gc_horizon() && recv.gc_horizon().compare(relay_new.gc_horizon())! == .equal
	min_b := snap_new.min_page_bytes()!
	mut p_tight := snap_new.export_page(0, PageLimits{ max_records: 1, max_bytes: min_b })!
	assert p_tight.encoded_size() <= min_b
	p_tight.destroy()

	// 2. Adv-H1: 3-state LWW GC + recreation + stale replay permutation regression!
	lww_cfg := LocalReplicaConfig{
		...cfg
		conflict_mode: .lww_hybrid_clock
	}
	mut lww_a := new_local_replica(r_a, lww_cfg)!
	mut lww_stale := new_local_replica(r_x, lww_cfg)!
	mut lww_c := new_local_replica(r_c, lww_cfg)!
	defer {
		lww_a.destroy()
		lww_stale.destroy()
		lww_c.destroy()
	}
	v_old := [u8(`o`), `l`, `d`]
	v_new := [u8(`n`), `e`, `w`]
	defer {
		unsafe {
			v_old.free()
			v_new.free()
		}
	}
	_ = lww_a.put(ka, v_old, make_ts(100, 0, 1)!)!
	_ = lww_stale.merge(&lww_a)! // retains ka=old @ ts=100 (dot A:1)
	_ = lww_a.delete(ka, make_ts(200, 0, 1)!)!
	mut h_lww := lww_a.version_vector().clone()!
	defer {
		h_lww.destroy()
	}
	_ = lww_a.gc_tombstones(&h_lww)!
	_ = lww_c.put(ka, v_new, make_ts(50, 0, 3)!)! // genuinely concurrent lower HLC

	// Order 1: lww_a merges C, then replays lww_stale via staged snapshot.
	mut ord1 := new_local_replica(r_a, lww_cfg)!
	mut ord2 := new_local_replica(r_a, lww_cfg)!
	defer {
		ord1.destroy()
		ord2.destroy()
	}
	_ = ord1.merge(&lww_a)!
	_ = ord1.merge(&lww_c)!
	mut snap_stale := lww_stale.pin_snapshot()!
	defer {
		snap_stale.destroy()
	}
	mut pg_st := snap_stale.export_page(0, PageLimits{ max_records: 8, max_bytes: 2048 })!
	defer {
		pg_st.destroy()
	}
	mut stg_st := new_snapshot_staging(ord1.snapshot_decode_limits(2048)!)!
	defer {
		stg_st.destroy()
	}
	stg_st.stage_page(&pg_st)!
	_ = ord1.merge_staged_snapshot(&stg_st, ord1.generation())!

	// Order 2: lww_a replays lww_stale first, then merges C.
	_ = ord2.merge(&lww_a)!
	_ = ord2.merge(&lww_stale)!
	_ = ord2.merge(&lww_c)!

	mut dst_buf := []u8{len: 16, cap: 16}
	defer {
		unsafe { dst_buf.free() }
	}
	n1, f1 := ord1.get_value_copy_into(ka, mut dst_buf)!
	assert f1 && bytes_equal(dst_buf[..n1], v_new)
	n2, f2 := ord2.get_value_copy_into(ka, mut dst_buf)!
	assert f2 && bytes_equal(dst_buf[..n2], v_new)

	// 3. Adv-H2: Inconsistent page 0 (VV > DVV) rejected cleanly by validate_snapshot_clock_invariants.
	mut vv_hi := new_version_vector(clock.VectorClockConfig{ max_replicas: 4, max_counter: 100 })!
	mut dvv_lo := clock.new_dotted_version_vector(clock.DotContextConfig{
		max_replicas:     4
		max_pending_dots: 8
		max_counter:      100
	})!
	mut gc_empty := new_version_vector(clock.VectorClockConfig{ max_replicas: 4, max_counter: 100 })!
	defer {
		vv_hi.destroy()
		dvv_lo.destroy()
		gc_empty.destroy()
	}
	_ = vv_hi.increment(r_a)!
	if _ := validate_snapshot_clock_invariants(&vv_hi, &dvv_lo, false, &gc_empty) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// 4. Adv-H3: Contradictory LWW entry (LWW value != MV sibling value) rejected on decode.
	mut snap_lww := lww_c.pin_snapshot()!
	defer {
		snap_lww.destroy()
	}
	mut pg_lww := snap_lww.export_page(0, PageLimits{ max_records: 4, max_bytes: 2048 })!
	defer {
		pg_lww.destroy()
	}
	mut bad_body := clone_bytes(pg_lww.body)
	defer {
		unsafe { bad_body.free() }
	}
	// Flip last byte of body (inside lww_val), leaving MV sibling value unchanged -> contradiction!
	bad_body[bad_body.len - 1] ^= 0x01
	vv_sz_l := int(read_u32_le(bad_body, 0))
	dvv_sz_l := int(read_u32_le(bad_body, 4))
	ent_start_l := 13 + vv_sz_l + dvv_sz_l
	if mut bad_ents := decode_snapshot_page_entries(bad_body, ent_start_l, 1, .lww_hybrid_clock,
		&snap_lww.dvv, []u8{}, lww_c.snapshot_decode_limits(2048)!)
	{
		lr_free_entries(mut bad_ents)
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// 5. Adv-L1: Generation counter exhaustion fails closed with err_overflow without mutating state.
	mut gen_cap := new_local_replica(r_a, cfg)!
	defer {
		gen_cap.destroy()
	}
	gen_cap.generation_val = max_u64
	if _ := gen_cap.put(ka, va, make_ts(999, 0, 1)!) {
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
	assert gen_cap.generation() == max_u64 && gen_cap.key_count() == 0
}

fn shared_snapshot_merger_worker(dst_in SharedReplica, src_in SharedReplica, rounds int) {
	mut dst := dst_in
	for _ in 0 .. rounds {
		if mut snap := src_in.pin_snapshot() {
			if lim := dst.snapshot_decode_limits(4096) {
				if mut stg := new_snapshot_staging(lim) {
					mut cur := u64(0)
					mut ok_pages := true
					for {
						if mut pg := snap.export_page(cur, PageLimits{
							max_records: 4
							max_bytes:   4096
						}) {
							if _ := stg.stage_page(&pg) {
							} else {
								errors.destroy_error(err)
								pg.destroy()
								ok_pages = false
								break
							}
							done := pg.is_last()
							cur = pg.next_cursor()
							pg.destroy()
							if done {
								break
							}
						} else {
							errors.destroy_error(err)
							ok_pages = false
							break
						}
					}
					if ok_pages && stg.is_complete() {
						gen := dst.generation()
						if _ := dst.merge_staged_snapshot(&stg, gen) {
						} else {
							code := errors.code_of(err)
							errors.destroy_error(err)
							assert code == err_generation_mismatch
						}
					}
					stg.destroy()
				} else {
					errors.destroy_error(err)
				}
			} else {
				errors.destroy_error(err)
			}
			snap.destroy()
		} else {
			errors.destroy_error(err)
		}
	}
}

fn test_shared_replica_concurrent_snapshot_pin_and_merge_tsan() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	cfg := LocalReplicaConfig{
		schema_version:      1
		domain_tag:          'tsan.snap.v1'
		conflict_mode:       .multi_value_explicit
		tombstone_gc:        .gc_after_causal_stability
		provenance_overflow: .reject_when_full
		max_keys:            128
		max_replicas:        8
		max_counter:         10_000
		max_pending_dots:    64
		max_siblings:        8
		max_key_bytes:       64
		max_value_bytes:     128
		max_provenance:      16
	}
	mut sr := new_shared_replica(r1, cfg)!
	mut dst_sr := new_shared_replica(r2, cfg)!
	defer {
		sr.destroy()
		dst_sr.destroy()
	}

	mut threads := []thread{len: 5, cap: 5}
	defer {
		unsafe { threads.free() }
	}
	threads[0] = spawn shared_snapshot_writer(sr, 1, 12)
	threads[1] = spawn shared_snapshot_writer(sr, 2, 12)
	threads[2] = spawn shared_snapshot_pinner(sr, 6)
	threads[3] = spawn shared_snapshot_writer(dst_sr, 3, 10)
	threads[4] = spawn shared_snapshot_merger_worker(dst_sr, sr, 6)
	threads.wait()

	assert sr.key_count() == 24
	assert sr.generation() >= 25

	// Pin final snapshot from sr and commit into dst_sr via SharedReplica.merge_staged_snapshot.
	mut snap := sr.pin_snapshot()!
	defer {
		snap.destroy()
	}
	mut stg := new_snapshot_staging(dst_sr.snapshot_decode_limits(4096)!)!
	defer {
		stg.destroy()
	}
	mut cur := u64(0)
	for {
		mut pg := snap.export_page(cur, PageLimits{ max_records: 5, max_bytes: 4096 })!
		stg.stage_page(&pg)!
		done := pg.is_last()
		cur = pg.next_cursor()
		pg.destroy()
		if done {
			break
		}
	}
	mrep := dst_sr.merge_staged_snapshot(&stg, dst_sr.generation())!
	assert mrep.keys_merged == 34
	assert dst_sr.key_count() == 34
	mut gc_c := dst_sr.gc_horizon_clone()!
	gc_c.destroy()
}

fn verify_changeset_bit_exact(a &ChangeSet, b &ChangeSet) ! {
	sa := a.encoded_size()
	sb := b.encoded_size()
	assert sa == sb
	mut ba := []u8{len: sa, cap: sa}
	mut bb := []u8{len: sb, cap: sb}
	defer {
		unsafe {
			ba.free()
			bb.free()
		}
	}
	_ = a.encode_into(mut ba)!
	_ = b.encode_into(mut bb)!
	assert bytes_equal(ba, bb)
}

fn test_delta_interval_buffer_standalone_and_hash_shift() ! {
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!

	// Invalid / unset configs fail closed.
	if mut bad := new_delta_interval_buffer(DeltaIntervalConfig{
		max_peers:       4
		max_intervals:   8
		max_key_bytes:   32
		overflow_policy: .unset
	}) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
	if mut bad := new_delta_interval_buffer(DeltaIntervalConfig{
		max_peers:       0
		max_intervals:   8
		max_key_bytes:   32
		overflow_policy: .evict_oldest
	}) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// Zero-value DeltaIntervalBuffer / DeltaKeyInterval / PeerDeltaExport fail closed & destroy idempotently.
	mut zb := DeltaIntervalBuffer{}
	assert !zb.is_initialized() && zb.head_seq() == 0 && zb.retained_key_count() == 0
	k0 := [u8(`k`), `0`]
	defer {
		unsafe { k0.free() }
	}
	if _ := zb.record_key(k0) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	zb.destroy()
	zb.destroy()
	mut zki := DeltaKeyInterval{}
	assert !zki.is_valid()
	if _ := zki.key_at(0) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	zki.destroy()
	zki.destroy()
	mut zpe := PeerDeltaExport{}
	assert !zpe.is_valid()
	zpe.destroy()
	zpe.destroy()

	// Standalone buffer: backward-shift hash deletion stress across 300 keys, coalescing, compaction + RAM shrink.
	mut buf := new_delta_interval_buffer(DeltaIntervalConfig{
		max_peers:       4
		max_intervals:   32
		max_key_bytes:   32
		overflow_policy: .evict_oldest
	})!
	defer {
		buf.destroy()
	}
	// Compact with 0 peers must be a no-op (never silently drop history).
	_ = buf.record_key(k0)!
	assert buf.compact_acknowledged()! == 0
	assert buf.retained_key_count() == 1

	buf.register_peer(r2, 0)!
	buf.register_peer(r3, buf.head_seq())!
	for i in 0 .. 120 {
		k := make_snap_key(`h`, i)
		_ = buf.record_key(k)!
		unsafe { k.free() }
	}
	st := buf.stats()
	assert st.retained_keys == 32
	assert st.evicted_count == 89
	assert st.compacted_through_seq > 0

	// Lagging r2 fails closed with err_interval_expired.
	if mut ki := buf.export_peer_keys(r2) {
		ki.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
	wm2 := buf.peer_watermark(r2)!
	assert wm2.needs_resync && wm2.pending_keys == 0

	// Reset both peers to compacted_through_seq and verify canonical sorted key export of all 32 retained keys.
	buf.reset_peer(r2, st.compacted_through_seq)!
	buf.reset_peer(r3, st.compacted_through_seq)!
	mut ki2 := buf.export_peer_keys(r2)!
	defer {
		ki2.destroy()
	}
	assert ki2.is_valid() && ki2.len() == 32 && ki2.exported_seq() == st.head_seq
	for i in 1 .. ki2.len() {
		prev_k := ki2.key_at(i - 1)!
		cur_k := ki2.key_at(i)!
		assert cmp_bytes(prev_k, cur_k) < 0
	}

	// Ack both peers through head_seq and compact -> 32 reclaimed, RAM shrinks to peer table only!
	buf.ack_peer(r2, st.head_seq)!
	buf.ack_peer(r3, st.head_seq)!
	assert buf.compact_acknowledged()! == 32
	st_empty := buf.stats()
	assert st_empty.retained_keys == 0
	assert st_empty.approx_ram_bytes == u64(2) * u64(sizeof(DeltaPeerSlot))

	// Regrowth after full shrink + hot-key coalescing + GC barrier precedence (252011 before 252024).
	for rep_i in 0 .. 50 {
		kh := make_snap_key(`x`, rep_i % 3)
		_ = buf.record_key(kh)!
		unsafe { kh.free() }
	}
	assert buf.retained_key_count() == 3
	// Compact r3 only, leave r2 behind, then record GC barrier -> r2 must see err_unsafe_gc_horizon (252011)!
	buf.ack_peer(r3, buf.head_seq())!
	gc_seq := buf.record_gc_barrier()!
	assert buf.gc_barrier_seq() == gc_seq
	if mut ki_gc := buf.export_peer_keys(r2) {
		ki_gc.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}
	buf.unregister_peer(r2)!
	assert buf.peer_count() == 1
	buf.destroy()
	buf.destroy()
}

fn test_delta_interval_multi_peer_lossy_dup_crossover_and_lww() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!
	r4 := clock.new_replica_id(4)!
	cfg := LocalReplicaConfig{
		...default_lr_cfg()
		max_keys: 128
	}
	mut a := new_local_replica(r1, cfg)!
	mut p2_idx := new_local_replica(r2, cfg)!
	mut p2_vv := new_local_replica(r2, cfg)!
	mut p2_full := new_local_replica(r2, cfg)!
	mut p3_idx := new_local_replica(r3, cfg)!
	mut p3_full := new_local_replica(r3, cfg)!
	mut ext := new_local_replica(r4, cfg)!
	defer {
		a.destroy()
		p2_idx.destroy()
		p2_vv.destroy()
		p2_full.destroy()
		p3_idx.destroy()
		p3_full.destroy()
		ext.destroy()
	}
	a.enable_delta_intervals(DeltaIntervalConfig{
		max_peers:       8
		max_intervals:   128
		max_key_bytes:   64
		overflow_policy: .evict_oldest
	})!
	a.register_delta_peer(r2, 0)!
	a.register_delta_peer(r3, 0)!

	// Seed 40 keys (k10..k49) -> above crossover (40/40 >= 1/16) on initial sync!
	for i in 10 .. 50 {
		k := make_snap_key(`k`, i)
		v := make_snap_val(`v`, i)
		_ = a.put(k, v, make_ts(u64(100 + i), 0, 1)!)!
		unsafe {
			k.free()
			v.free()
		}
	}
	// Sync p2 (above crossover sequential mut_seq path) and check bit-exact parity!
	mut exp_init := a.export_changeset_for_peer(r2)!
	mut exp_init_vv := a.export_changeset_for_peer_since(r2, p2_vv.version_vector())!
	mut cs_oracle := a.export_changeset_since(p2_idx.version_vector())!
	verify_changeset_bit_exact(&cs_oracle, exp_init.changeset())!
	verify_changeset_bit_exact(&cs_oracle, exp_init_vv.changeset())!
	// Duplicate delivery & duplicate/stale ACKs must be idempotent.
	_ = p2_idx.apply_changeset(exp_init.changeset())!
	_ = p2_idx.apply_changeset(exp_init.changeset())!
	_ = p2_vv.apply_changeset(exp_init_vv.changeset())!
	_ = p2_full.merge(&a)!
	a.ack_delta_peer(r2, exp_init.exported_seq())!
	a.ack_delta_peer(r2, exp_init.exported_seq())!
	a.ack_delta_peer(r2, 1)! // stale out-of-order ACK ignored monotonically
	assert a.delta_peer_watermark(r2)!.ack_seq == exp_init.exported_seq()
	exp_init.destroy()
	exp_init_vv.destroy()
	cs_oracle.destroy()

	// Empty delta fast-path (cand_cnt == 0).
	mut exp_zero := a.export_changeset_for_peer(r2)!
	assert exp_zero.len() == 0 && exp_zero.from_seq() == exp_zero.exported_seq()
	exp_zero.destroy()

	// Lossy drop + stale entry_hint test (below crossover: 2 changed keys out of 42):
	// Update k30 (hint recorded), then insert k00 (shifts k30 index by +1, making k30's hint stale!),
	// drop first export to p2, create conflict on k15 via merge with ext, resolve k15, then re-export!
	k30 := make_snap_key(`k`, 30)
	k00 := make_snap_key(`k`, 0)
	k15 := make_snap_key(`k`, 15)
	v_new := make_snap_val(`n`, 1)
	v_ext := make_snap_val(`e`, 2)
	defer {
		unsafe {
			k30.free()
			k00.free()
			k15.free()
			v_new.free()
			v_ext.free()
		}
	}
	_ = a.put(k30, v_new, make_ts(300, 0, 1)!)!
	_ = a.put(k00, v_new, make_ts(301, 0, 1)!)!
	// Dropped packet (2/41 => 2*16 = 32 < 41 -> TRUE indexed below-crossover path with stale hint on k30!).
	// Verify bit-exact parity against export_changeset_since BEFORE dropping!
	mut dropped := a.export_changeset_for_peer(r2)!
	mut dropped_vv := a.export_changeset_for_peer_since(r2, p2_vv.version_vector())!
	mut drop_oracle := a.export_changeset_since(p2_idx.version_vector())!
	assert dropped.len() == 2
	verify_changeset_bit_exact(&drop_oracle, dropped.changeset())!
	verify_changeset_bit_exact(&drop_oracle, dropped_vv.changeset())!
	dropped.destroy()
	dropped_vv.destroy()
	drop_oracle.destroy()

	// Concurrent conflict on k15 via merge, then explicit apply_resolution.
	_ = ext.put(k15, v_ext, make_ts(305, 0, 4)!)!
	_ = a.merge(&ext)!
	assert a.has_conflict(k15)
	mut cf := a.conflict(k15)!
	mut rc := cf.resolve(ResolutionChoice{
		strategy:     .choose_branch
		branch_index: 0
		resolver:     r1
		resolved_at:  make_ts(310, 0, 1)!
		reason:       'delta resolution test'
	})!
	a.apply_resolution(&rc)!
	cf.destroy()
	rc.destroy()

	// Re-export to p2 (still unacked since init!): covers k00, k15, k30 (3/41 -> 3*16=48 >= 41 sequential crossover).
	mut exp_p2 := a.export_changeset_for_peer(r2)!
	mut exp_p2_vv := a.export_changeset_for_peer_since(r2, p2_vv.version_vector())!
	mut cs_p2_oracle := a.export_changeset_since(p2_idx.version_vector())!
	verify_changeset_bit_exact(&cs_p2_oracle, exp_p2.changeset())!
	verify_changeset_bit_exact(&cs_p2_oracle, exp_p2_vv.changeset())!
	_ = p2_idx.apply_changeset(exp_p2.changeset())!
	_ = p2_vv.apply_changeset(exp_p2_vv.changeset())!
	_ = p2_full.merge(&a)!
	a.ack_delta_peer(r2, exp_p2.exported_seq())!
	exp_p2.destroy()
	exp_p2_vv.destroy()
	cs_p2_oracle.destroy()

	// Lagging p3 still at ack_seq = 0 catches up in one export!
	mut exp_p3 := a.export_changeset_for_peer(r3)!
	_ = p3_idx.apply_changeset(exp_p3.changeset())!
	_ = p3_full.merge(&a)!
	a.ack_delta_peer(r3, exp_p3.exported_seq())!
	exp_p3.destroy()

	// Verify bit-exact Merkle root parity across all peers and full-merge oracles!
	mut mt_a := a.build_merkle_tree()!
	mut mt_p2i := p2_idx.build_merkle_tree()!
	mut mt_p2v := p2_vv.build_merkle_tree()!
	mut mt_p2f := p2_full.build_merkle_tree()!
	mut mt_p3i := p3_idx.build_merkle_tree()!
	mut mt_p3f := p3_full.build_merkle_tree()!
	defer {
		mt_a.destroy()
		mt_p2i.destroy()
		mt_p2v.destroy()
		mt_p2f.destroy()
		mt_p3i.destroy()
		mt_p3f.destroy()
	}
	assert mt_a.root()!.equal(mt_p2i.root()!)
	assert mt_a.root()!.equal(mt_p2v.root()!)
	assert mt_a.root()!.equal(mt_p2f.root()!)
	assert mt_a.root()!.equal(mt_p3i.root()!)
	assert mt_a.root()!.equal(mt_p3f.root()!)

	// LWW mode: losing LWW write must NOT corrupt ack_min_self_counter or emit spurious entries!
	lww_cfg := LocalReplicaConfig{
		...cfg
		conflict_mode: .lww_hybrid_clock
	}
	mut la := new_local_replica(r1, lww_cfg)!
	mut lb := new_local_replica(r2, lww_cfg)!
	defer {
		la.destroy()
		lb.destroy()
	}
	la.enable_delta_intervals(DeltaIntervalConfig{
		max_peers:       4
		max_intervals:   64
		max_key_bytes:   64
		overflow_policy: .evict_oldest
	})!
	la.register_delta_peer(r2, 0)!
	_ = la.put(k30, v_new, make_ts(500, 0, 1)!)!
	mut l_exp1 := la.export_changeset_for_peer(r2)!
	_ = lb.apply_changeset(l_exp1.changeset())!
	seq_before_loser := l_exp1.exported_seq()
	l_exp1.destroy()
	// Losing LWW write (older ts 100 < 500) advances r1 dot counter without advancing head_seq.
	_ = la.put(k30, v_ext, make_ts(100, 0, 1)!)!
	la.ack_delta_peer(r2, seq_before_loser)!
	// Subsequent export_changeset_for_peer_since with lb.vv must succeed (NOT false-positive regression)!
	mut l_exp2 := la.export_changeset_for_peer_since(r2, lb.version_vector())!
	assert l_exp2.len() == 0
	l_exp2.destroy()
}

fn test_delta_interval_gc_horizon_transitive_and_snapshot_recovery() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!
	cfg := default_lr_cfg()

	mut a := new_local_replica(r1, cfg)!
	mut caught_up := new_local_replica(r2, cfg)!
	mut offline := new_local_replica(r3, cfg)!
	mut offline_oracle := new_local_replica(r3, cfg)!
	defer {
		a.destroy()
		caught_up.destroy()
		offline.destroy()
		offline_oracle.destroy()
	}
	a.enable_delta_intervals(DeltaIntervalConfig{
		max_peers:       8
		max_intervals:   64
		max_key_bytes:   64
		overflow_policy: .evict_oldest
	})!
	a.register_delta_peer(r2, 0)!
	a.register_delta_peer(r3, 0)!

	kd := [u8(`k`), `d`]
	kl := [u8(`k`), `l`]
	kc := [u8(`k`), `c`]
	v1 := [u8(`v`), `1`]
	v2 := [u8(`v`), `2`]
	v3 := [u8(`v`), `3`]
	defer {
		unsafe {
			kd.free()
			kl.free()
			kc.free()
			v1.free()
			v2.free()
			v3.free()
		}
	}
	_ = a.put(kd, v1, make_ts(100, 0, 1)!)!
	// Both peers sync kd and ack.
	mut e2 := a.export_changeset_for_peer(r2)!
	mut e3 := a.export_changeset_for_peer(r3)!
	_ = caught_up.apply_changeset(e2.changeset())!
	_ = offline.apply_changeset(e3.changeset())!
	_ = offline_oracle.merge(&a)!
	a.ack_delta_peer(r2, e2.exported_seq())!
	a.ack_delta_peer(r3, e3.exported_seq())!
	e2.destroy()
	e3.destroy()

	// Offline disconnects; A deletes kd, caught_up receives delete, A runs gc_tombstones.
	_ = a.delete(kd, make_ts(200, 0, 1)!)!
	mut e2_del := a.export_changeset_for_peer(r2)!
	_ = caught_up.apply_changeset(e2_del.changeset())!
	a.ack_delta_peer(r2, e2_del.exported_seq())!
	e2_del.destroy()
	_ = a.gc_tombstones(caught_up.version_vector())!
	_ = a.put(kl, v2, make_ts(300, 0, 1)!)!

	// Offline predates gc_horizon -> BOTH peer delta export methods fail closed with 252011!
	if mut bad := a.export_changeset_for_peer(r3) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}
	if mut bad := a.export_changeset_for_peer_since(r3, offline.version_vector()) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}

	// Caught_up dominates gc_horizon, yet direct GC physically removed kd (removal_barrier_seq),
	// so _since fails closed with err_interval_expired (252024) rather than risking unrepresented
	// removal divergence; once resynced via snapshot/merge + reset_delta_peer_with_vv, plain and
	// VV-filtered delta exports resume cleanly!
	if mut bad_c := a.export_changeset_for_peer_since(r2, caught_up.version_vector()) {
		bad_c.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
	_ = caught_up.merge(&a)!
	a.reset_delta_peer_with_vv(r2, a.delta_interval_stats()!.head_seq, caught_up.version_vector())!
	mut e2_plain := a.export_changeset_for_peer(r2)!
	assert e2_plain.len() == 0
	e2_plain.destroy()

	// Offline recovers via PinnedSnapshot while A writes kc concurrently during page export!
	mut snap := a.pin_snapshot()!
	defer {
		snap.destroy()
	}
	snap_seq := snap.delta_seq()
	assert snap_seq > 0
	_ = a.put(kc, v3, make_ts(400, 0, 1)!)! // concurrent write after pin!

	mut stg := new_snapshot_staging(offline.snapshot_decode_limits(4096)!)!
	defer {
		stg.destroy()
	}
	mut cur := u64(0)
	for {
		mut pg := snap.export_page(cur, PageLimits{ max_records: 4, max_bytes: 4096 })!
		stg.stage_page(&pg)!
		done := pg.is_last()
		cur = pg.next_cursor()
		pg.destroy()
		if done {
			break
		}
	}
	_ = offline.merge_staged_snapshot(&stg, offline.generation())!
	// Reset offline to snap.delta_seq() -> next delta export delivers kc with zero gap!
	a.reset_delta_peer(r3, snap_seq)!
	mut e3_tail := a.export_changeset_for_peer(r3)!
	assert e3_tail.len() == 1
	_ = offline.apply_changeset(e3_tail.changeset())!
	a.ack_delta_peer(r3, e3_tail.exported_seq())!
	e3_tail.destroy()

	_ = offline_oracle.merge(&a)!
	mut mt_off := offline.build_merkle_tree()!
	mut mt_ora := offline_oracle.build_merkle_tree()!
	defer {
		mt_off.destroy()
		mt_ora.destroy()
	}
	assert mt_off.root()!.equal(mt_ora.root()!)
	mut dst := []u8{len: 32, cap: 32}
	defer {
		unsafe { dst.free() }
	}
	_, f_kd := offline.get_value_copy_into(kd, mut dst)!
	n_kc, f_kc := offline.get_value_copy_into(kc, mut dst)!
	assert !f_kd && f_kc && bytes_equal(dst[..n_kc], v3)

	// Transitive GC via merge: B deletes+GCs k_tr, A merges B -> lagging peer on A fails closed 252011!
	mut ta := new_local_replica(r1, cfg)!
	mut tb := new_local_replica(r2, cfg)!
	mut tp := new_local_replica(r3, cfg)!
	defer {
		ta.destroy()
		tb.destroy()
		tp.destroy()
	}
	ta.enable_delta_intervals(DeltaIntervalConfig{
		max_peers:       4
		max_intervals:   32
		max_key_bytes:   64
		overflow_policy: .evict_oldest
	})!
	ta.register_delta_peer(r3, 0)!
	_ = ta.put(kd, v1, make_ts(100, 0, 1)!)!
	_ = tb.merge(&ta)!
	mut etp := ta.export_changeset_for_peer(r3)!
	_ = tp.apply_changeset(etp.changeset())!
	ta.ack_delta_peer(r3, etp.exported_seq())!
	etp.destroy()
	_ = tb.delete(kd, make_ts(200, 0, 2)!)!
	_ = tb.gc_tombstones(tb.version_vector())!
	_ = ta.merge(&tb)! // kd dropped transitively & gc_horizon merged!
	if mut bad_tr := ta.export_changeset_for_peer(r3) {
		bad_tr.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}
}

fn test_delta_interval_bounds_atomicity_and_restarts() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	cfg := default_lr_cfg()

	mut a := new_local_replica(r1, cfg)!
	mut b := new_local_replica(r2, cfg)!
	defer {
		a.destroy()
		b.destroy()
	}

	// Operations before enable_delta_intervals fail closed with 252026.
	assert !a.has_delta_intervals()
	if _ := a.delta_interval_stats() {
		assert false
	} else {
		assert errors.code_of(err) == err_delta_tracking_disabled
		errors.destroy_error(err)
	}
	if _ := a.register_delta_peer(r2, 0) {
		assert false
	} else {
		assert errors.code_of(err) == err_delta_tracking_disabled
		errors.destroy_error(err)
	}

	// max_key_bytes < replica max_key_bytes rejected.
	if _ := a.enable_delta_intervals(DeltaIntervalConfig{
		max_peers:       4
		max_intervals:   2
		max_key_bytes:   8
		overflow_policy: .reject_when_full
	}) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}

	// Enable with .reject_when_full, max_intervals = 2.
	a.enable_delta_intervals(DeltaIntervalConfig{
		max_peers:       2
		max_intervals:   2
		max_key_bytes:   64
		overflow_policy: .reject_when_full
	})!
	// Double enable fails closed.
	if _ := a.enable_delta_intervals(DeltaIntervalConfig{
		max_peers:       2
		max_intervals:   2
		max_key_bytes:   64
		overflow_policy: .reject_when_full
	}) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	// Self-registration rejected with err_replica_mismatch (252014).
	if _ := a.register_delta_peer(r1, 0) {
		assert false
	} else {
		assert errors.code_of(err) == err_replica_mismatch
		errors.destroy_error(err)
	}
	// Unregistered peer fails closed with 252025.
	if mut bad := a.export_changeset_for_peer(r2) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_peer_not_found
		errors.destroy_error(err)
	}

	k1 := [u8(`k`), `1`]
	k2 := [u8(`k`), `2`]
	k3 := [u8(`k`), `3`]
	v1 := [u8(`v`), `1`]
	v2 := [u8(`v`), `2`]
	defer {
		unsafe {
			k1.free()
			k2.free()
			k3.free()
			v1.free()
			v2.free()
		}
	}
	a.register_delta_peer(r2, 0)!
	_ = a.put(k1, v1, make_ts(100, 0, 1)!)!
	_ = a.put(k2, v1, make_ts(101, 0, 1)!)!
	// Overwriting existing k1 coalesces and SUCCEEDS even at max_intervals = 2!
	_ = a.put(k1, v2, make_ts(102, 0, 1)!)!
	assert a.delta_interval_stats()!.retained_keys == 2

	// Inserting 3rd distinct key k3 fails atomically under .reject_when_full!
	gen_before := a.generation()
	vv_before := a.version_vector().get(r1)
	if _ := a.put(k3, v1, make_ts(103, 0, 1)!) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert a.generation() == gen_before && a.key_count() == 2
	assert a.version_vector().get(r1) == vv_before

	// Merge adding k3 also fails atomically under .reject_when_full!
	_ = b.put(k3, v1, make_ts(104, 0, 2)!)!
	if _ := a.merge(&b) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert a.generation() == gen_before && a.key_count() == 2

	// Silent peer restart detection: r2 syncs and acks head_seq, then crashes and passes empty vv!
	mut exp_ok := a.export_changeset_for_peer(r2)!
	_ = b.apply_changeset(exp_ok.changeset())!
	a.ack_delta_peer(r2, exp_ok.exported_seq())!
	exp_ok.destroy()
	mut restarted_empty_vv := new_version_vector(clock.VectorClockConfig{
		max_replicas: 8
		max_counter:  1000
	})!
	defer {
		restarted_empty_vv.destroy()
	}
	if mut bad_reg := a.export_changeset_for_peer_since(r2, &restarted_empty_vv) {
		bad_reg.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}

	// Explicit cold restart (reset_delta_peer to 0) works before compaction, fails closed after compaction!
	a.reset_delta_peer(r2, 0)!
	mut exp_cold := a.export_changeset_for_peer(r2)!
	assert exp_cold.len() == 2
	a.ack_delta_peer(r2, exp_cold.exported_seq())!
	exp_cold.destroy()
	assert a.compact_delta_intervals()! == 2
	a.reset_delta_peer(r2, 0)!
	if mut bad_exp := a.export_changeset_for_peer(r2) {
		bad_exp.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}

	// Mid-life enable_delta_intervals on post-GC replica sets gc_barrier_seq = 1!
	mut pgc := new_local_replica(r1, cfg)!
	defer {
		pgc.destroy()
	}
	_ = pgc.put(k1, v1, make_ts(100, 0, 1)!)!
	_ = pgc.delete(k1, make_ts(200, 0, 1)!)!
	_ = pgc.gc_tombstones(pgc.version_vector())!
	pgc.enable_delta_intervals(DeltaIntervalConfig{
		max_peers:       4
		max_intervals:   8
		max_key_bytes:   64
		overflow_policy: .evict_oldest
	})!
	pgc.register_delta_peer(r2, 0)!
	if mut bad_pgc := pgc.export_changeset_for_peer(r2) {
		bad_pgc.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}
}

@[heap]
struct TsanDeltaCounters {
mut:
	mtx         &sync.Mutex = unsafe { nil }
	sync_ok     int
	errors_seen int
}

fn (mut c TsanDeltaCounters) inc_ok() {
	c.mtx.lock()
	c.sync_ok++
	c.mtx.unlock()
}

fn (mut c TsanDeltaCounters) inc_err() {
	c.mtx.lock()
	c.errors_seen++
	c.mtx.unlock()
}

fn shared_delta_writer_checked(sr_in SharedReplica, worker_id u64, count int, mut ctr TsanDeltaCounters) {
	mut sr := sr_in
	for i in 0 .. count {
		k := make_snap_key(u8(`d` + int(worker_id % 3)), (int(worker_id) * 17 + i) % 24)
		v := make_snap_val(`z`, i)
		ts := make_ts(u64(2000 + int(worker_id) * 100 + i), 0, worker_id) or {
			errors.destroy_error(err)
			ctr.inc_err()
			unsafe {
				k.free()
				v.free()
			}
			return
		}
		if _ := sr.put(k, v, ts) {
			ctr.inc_ok()
		} else {
			errors.destroy_error(err)
			ctr.inc_err()
		}
		unsafe {
			k.free()
			v.free()
		}
	}
}

fn shared_delta_peer_syncer_checked(sr_in SharedReplica, peer_sr_in SharedReplica, peer_id_u64 u64, rounds int, mut ctr TsanDeltaCounters) {
	mut sr := sr_in
	mut local_peer := peer_sr_in
	peer := clock.new_replica_id(peer_id_u64) or {
		errors.destroy_error(err)
		ctr.inc_err()
		return
	}
	for r in 0 .. rounds {
		_ = sr.has_delta_intervals()
		if _ := sr.delta_interval_stats() {
		} else {
			errors.destroy_error(err)
			ctr.inc_err()
		}
		if _ := sr.delta_peer_watermark(peer) {
		} else {
			errors.destroy_error(err)
			ctr.inc_err()
		}
		if r % 2 == 0 {
			if mut pe := sr.export_changeset_for_peer(peer) {
				if _ := local_peer.apply_peer_delta(&pe) {
					if mut lvv := local_peer.version_vector_clone() {
						if _ := sr.ack_delta_peer_with_vv(peer, pe.exported_seq(), pe.peer_incarnation(),
							&lvv)
						{
							ctr.inc_ok()
						} else {
							errors.destroy_error(err)
							ctr.inc_err()
						}
						lvv.destroy()
					} else {
						errors.destroy_error(err)
						ctr.inc_err()
					}
				} else {
					errors.destroy_error(err)
					ctr.inc_err()
				}
				pe.destroy()
			} else {
				errors.destroy_error(err)
				ctr.inc_err()
			}
		} else {
			if mut lvv_pre := local_peer.version_vector_clone() {
				if mut pe := sr.export_changeset_for_peer_since(peer, &lvv_pre) {
					if _ := local_peer.apply_peer_delta(&pe) {
						if mut lvv := local_peer.version_vector_clone() {
							if _ := sr.ack_delta_peer_with_vv(peer, pe.exported_seq(),
								pe.peer_incarnation(), &lvv)
							{
								ctr.inc_ok()
							} else {
								errors.destroy_error(err)
								ctr.inc_err()
							}
							lvv.destroy()
						} else {
							errors.destroy_error(err)
							ctr.inc_err()
						}
					} else {
						errors.destroy_error(err)
						ctr.inc_err()
					}
					pe.destroy()
				} else {
					errors.destroy_error(err)
					ctr.inc_err()
				}
				lvv_pre.destroy()
			} else {
				errors.destroy_error(err)
				ctr.inc_err()
			}
		}
		if r % 3 == 0 {
			if _ := sr.compact_delta_intervals() {
			} else {
				errors.destroy_error(err)
				ctr.inc_err()
			}
		}
		if r == rounds / 2 {
			if mut snap := sr.pin_snapshot() {
				_ = snap.delta_seq()
				snap.destroy()
			} else {
				errors.destroy_error(err)
				ctr.inc_err()
			}
		}
	}
}

fn test_shared_replica_delta_intervals_concurrent_tsan() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!
	cfg := LocalReplicaConfig{
		schema_version:      1
		domain_tag:          'tsan.delta.v1'
		conflict_mode:       .multi_value_explicit
		tombstone_gc:        .gc_after_causal_stability
		provenance_overflow: .reject_when_full
		max_keys:            128
		max_replicas:        8
		max_counter:         10_000
		max_pending_dots:    64
		max_siblings:        8
		max_key_bytes:       64
		max_value_bytes:     128
		max_provenance:      16
	}
	mut sr := new_shared_replica(r1, cfg)!
	mut p2_sr := new_shared_replica(r2, cfg)!
	mut p3_sr := new_shared_replica(r3, cfg)!
	mut verify_sr := new_shared_replica(r3, cfg)!
	defer {
		sr.destroy()
		p2_sr.destroy()
		p3_sr.destroy()
		verify_sr.destroy()
	}
	sr.enable_delta_intervals(DeltaIntervalConfig{
		max_peers:       8
		max_intervals:   128
		max_key_bytes:   64
		overflow_policy: .evict_oldest
	})!
	sr.register_delta_peer(r2, 0)!
	sr.register_delta_peer(r3, 0)!

	mut ctr := &TsanDeltaCounters{
		mtx: sync.new_mutex()
	}
	defer {
		ctr.mtx.destroy()
		unsafe {
			free(ctr.mtx)
			free(ctr)
		}
	}

	mut threads := []thread{len: 5, cap: 5}
	defer {
		unsafe { threads.free() }
	}
	threads[0] = spawn shared_delta_writer_checked(sr, 1, 20, mut ctr)
	threads[1] = spawn shared_delta_writer_checked(sr, 4, 20, mut ctr)
	threads[2] = spawn shared_delta_peer_syncer_checked(sr, p2_sr, 2, 12, mut ctr)
	threads[3] = spawn shared_delta_peer_syncer_checked(sr, p3_sr, 3, 12, mut ctr)
	threads[4] = spawn shared_delta_writer_checked(sr, 5, 15, mut ctr)
	threads.wait()

	assert ctr.errors_seen == 0
	assert ctr.sync_ok == 20 + 20 + 15 + 12 + 12
	st := sr.delta_interval_stats()!
	assert st.head_seq > 0 && st.peer_count == 2

	// Pure-delta final drain on p2_sr (which received live concurrent deltas — NO snapshot!)
	// proves the concurrent delta deliveries themselves converge bit-for-bit with sr!
	mut p2_vv := p2_sr.version_vector_clone()!
	defer {
		p2_vv.destroy()
	}
	mut pe_r2 := sr.export_changeset_for_peer_since(r2, &p2_vv)!
	defer {
		pe_r2.destroy()
	}
	_ = p2_sr.apply_peer_delta(&pe_r2)!
	mut p2_vv2 := p2_sr.version_vector_clone()!
	defer {
		p2_vv2.destroy()
	}
	sr.ack_delta_peer_with_vv(r2, pe_r2.exported_seq(), pe_r2.peer_incarnation(), &p2_vv2)!

	// Also verify snapshot + reset_delta_peer_with_vv + post-pin delta tail into verify_sr!
	mut snap := sr.pin_snapshot()!
	defer {
		snap.destroy()
	}
	mut stg := new_snapshot_staging(verify_sr.snapshot_decode_limits(4096)!)!
	defer {
		stg.destroy()
	}
	mut cur := u64(0)
	for {
		mut pg := snap.export_page(cur, PageLimits{ max_records: 8, max_bytes: 4096 })!
		stg.stage_page(&pg)!
		done := pg.is_last()
		cur = pg.next_cursor()
		pg.destroy()
		if done {
			break
		}
	}
	_ = verify_sr.merge_staged_snapshot(&stg, verify_sr.generation())!
	sr.reset_delta_peer_with_vv(r3, snap.delta_seq(), snap.version_vector())!
	kf := [u8(`f`), `i`, `n`]
	vf := [u8(`o`), `k`]
	defer {
		unsafe {
			kf.free()
			vf.free()
		}
	}
	_ = sr.put(kf, vf, make_ts(9999, 0, 1)!)!
	mut pe_fin := sr.export_changeset_for_peer(r3)!
	defer {
		pe_fin.destroy()
	}
	_ = verify_sr.apply_peer_delta(&pe_fin)!
	mut pe_r2_fin := sr.export_changeset_for_peer(r2)!
	defer {
		pe_r2_fin.destroy()
	}
	_ = p2_sr.apply_peer_delta(&pe_r2_fin)!

	mut mt1 := sr.build_merkle_tree()!
	mut mt2 := verify_sr.build_merkle_tree()!
	mut mt_r2 := p2_sr.build_merkle_tree()!
	defer {
		mt1.destroy()
		mt2.destroy()
		mt_r2.destroy()
	}
	assert mt1.root()!.equal(mt2.root()!)
	assert mt1.root()!.equal(mt_r2.root()!)
	sr.unregister_delta_peer(r3)!
	assert sr.delta_interval_stats()!.peer_count == 1
}

// Explicit deterministic regression proofs for ADV-01 through ADV-07.
fn test_delta_interval_adv_counterexamples_01_to_07() ! {
	r_a := clock.new_replica_id(1)!
	r_b := clock.new_replica_id(2)!
	r_c := clock.new_replica_id(3)!
	r_r := clock.new_replica_id(4)!
	mv_cfg := LocalReplicaConfig{
		...default_lr_cfg()
		max_keys: 64
	}
	lww_cfg := LocalReplicaConfig{
		...mv_cfg
		conflict_mode: .lww_hybrid_clock
	}
	dcfg := DeltaIntervalConfig{
		max_peers:       8
		max_intervals:   64
		max_key_bytes:   64
		overflow_policy: .evict_oldest
	}
	kx := [u8(`x`), `1`]
	ky := [u8(`y`), `1`]
	kk := [u8(`k`), `1`]
	vx := [u8(`v`), `x`]
	vy := [u8(`v`), `y`]
	vc := [u8(`v`), `c`]
	mut dst := []u8{len: 32, cap: 32}
	defer {
		unsafe {
			kx.free()
			ky.free()
			kk.free()
			vx.free()
			vy.free()
			vc.free()
			dst.free()
		}
	}

	// ADV-01: Delayed historical ACK (seq=1 < head=2) + silent peer restart empty.
	// Path A (plain ack_delta_peer): _since falls back to complete peer_vv scan -> delivers BOTH x and y!
	mut a1 := new_local_replica(r_a, mv_cfg)!
	mut b1 := new_local_replica(r_b, mv_cfg)!
	mut b1_restarted := new_local_replica(r_b, mv_cfg)!
	defer {
		a1.destroy()
		b1.destroy()
		b1_restarted.destroy()
	}
	a1.enable_delta_intervals(dcfg)!
	a1.register_delta_peer(r_b, 0)!
	_ = a1.put(kx, vx, make_ts(100, 0, 1)!)!
	mut exp1 := a1.export_changeset_for_peer(r_b)!
	_ = b1.apply_peer_delta(&exp1)!
	exp1_seq := exp1.exported_seq()
	exp1_inc := exp1.peer_incarnation()
	exp1.destroy()
	_ = a1.put(ky, vy, make_ts(101, 0, 1)!)! // head advances to 2 before ACK 1 arrives!
	a1.ack_delta_peer(r_b, exp1_seq)! // delayed plain ACK 1
	mut exp1_rec := a1.export_changeset_for_peer_since(r_b, b1_restarted.version_vector())!
	assert exp1_rec.len() == 2 // BOTH x and y recovered!
	_ = b1_restarted.apply_peer_delta(&exp1_rec)!
	exp1_rec.destroy()
	nx1, fx1 := b1_restarted.get_value_copy_into(kx, mut dst)!
	assert fx1 && bytes_equal(dst[..nx1], vx)
	// Path B (ack_delta_peer_with_vv): exact causal frontier catches silent restart -> fails closed 252024!
	a1.ack_delta_peer_with_vv(r_b, exp1_seq, exp1_inc, b1.version_vector())!
	mut b1_empty := new_local_replica(r_b, mv_cfg)!
	defer {
		b1_empty.destroy()
	}
	if mut bad1 := a1.export_changeset_for_peer_since(r_b, b1_empty.version_vector()) {
		bad1.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}

	// ADV-02: Relayed write C:1 (0 local writes on A) + silent restart empty OR partial rollback of C:1 -> 252024!
	mut a2 := new_local_replica(r_a, mv_cfg)!
	mut b2 := new_local_replica(r_b, mv_cfg)!
	mut c2 := new_local_replica(r_c, mv_cfg)!
	mut b2_empty := new_local_replica(r_b, mv_cfg)!
	defer {
		a2.destroy()
		b2.destroy()
		c2.destroy()
		b2_empty.destroy()
	}
	_ = c2.put(kx, vx, make_ts(100, 0, 3)!)!
	a2.enable_delta_intervals(dcfg)!
	a2.register_delta_peer(r_b, 0)!
	_ = a2.merge(&c2)!
	assert a2.version_vector().get(r_a) == 0 && a2.version_vector().get(r_c) == 1
	mut exp2 := a2.export_changeset_for_peer(r_b)!
	_ = b2.apply_peer_delta(&exp2)!
	a2.ack_delta_peer(r_b, exp2.exported_seq())!
	exp2.destroy()
	if mut bad2 := a2.export_changeset_for_peer_since(r_b, b2_empty.version_vector()) {
		bad2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
	// Even if A also has local write A:1 and B partially rolls back only C:1 (keeping A:1), must fail closed!
	_ = a2.put(ky, vy, make_ts(101, 0, 1)!)!
	mut exp2b := a2.export_changeset_for_peer(r_b)!
	_ = b2.apply_peer_delta(&exp2b)!
	a2.ack_delta_peer(r_b, exp2b.exported_seq())!
	exp2b.destroy()
	mut partial_vv := new_version_vector(clock.VectorClockConfig{ max_replicas: 8, max_counter: 1000 })!
	defer {
		partial_vv.destroy()
	}
	partial_vv.observe(clock.new_dot(r_a, 1)!)!
	if mut bad2p := a2.export_changeset_for_peer_since(r_b, &partial_vv) {
		bad2p.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}

	// ADV-03: Delayed pre-restart delta (1,2] rejected by apply_peer_delta (252024) AND stale ACK
	// rejected by incarnation fencing (252019), leaving restarted B clean for full recovery (0,2]!
	mut a3 := new_local_replica(r_a, mv_cfg)!
	mut b3 := new_local_replica(r_b, mv_cfg)!
	mut b3_restarted := new_local_replica(r_b, mv_cfg)!
	defer {
		a3.destroy()
		b3.destroy()
		b3_restarted.destroy()
	}
	a3.enable_delta_intervals(dcfg)!
	a3.register_delta_peer(r_b, 0)!
	_ = a3.put(kx, vx, make_ts(100, 0, 1)!)!
	mut e3_1 := a3.export_changeset_for_peer(r_b)!
	_ = b3.apply_peer_delta(&e3_1)!
	a3.ack_delta_peer_with_vv(r_b, e3_1.exported_seq(), e3_1.peer_incarnation(), b3.version_vector())!
	old_inc := e3_1.peer_incarnation()
	e3_1.destroy()
	_ = a3.put(ky, vy, make_ts(101, 0, 1)!)!
	mut delayed_12 := a3.export_changeset_for_peer(r_b)!
	defer {
		delayed_12.destroy()
	}
	assert delayed_12.from_seq() == 1 && delayed_12.has_base_frontier()
	// B restarts empty; A resets peer (incarnation advances 1 -> 2).
	a3.reset_delta_peer(r_b, 0)!
	assert a3.delta_peer_watermark(r_b)!.incarnation == old_inc + 1
	// Delayed ACK from incarnation 1 is rejected with err_generation_mismatch (252019)!
	if _ := a3.ack_delta_peer_with_vv(r_b, 2, old_inc, b3.version_vector()) {
		assert false
	} else {
		assert errors.code_of(err) == err_generation_mismatch
		errors.destroy_error(err)
	}
	assert a3.delta_peer_watermark(r_b)!.ack_seq == 0
	// Delayed packet (1,2] arrives at restarted empty B -> rejected with err_interval_expired (252024)!
	if _ := b3_restarted.apply_peer_delta(&delayed_12) {
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
	assert b3_restarted.key_count() == 0 && b3_restarted.version_vector().get(r_a) == 0
	// Recovery export (0,2] restores BOTH x and y!
	mut e3_rec := a3.export_changeset_for_peer(r_b)!
	defer {
		e3_rec.destroy()
	}
	_ = b3_restarted.apply_peer_delta(&e3_rec)!
	assert b3_restarted.key_count() == 2

	// ADV-04: MV sibling-set reduction ({R:1 tomb, C:1 live} -> {C:1 live} after R GCs) emitted even
	// though P.vv already dominates C:1 (tested on indexed path with N=24 keys so 1*16 < 24!).
	mut rep_r := new_local_replica(r_r, mv_cfg)!
	mut rep_c4 := new_local_replica(r_c, mv_cfg)!
	mut a4 := new_local_replica(r_a, mv_cfg)!
	mut p4 := new_local_replica(r_b, mv_cfg)!
	mut p4_full := new_local_replica(r_b, mv_cfg)!
	defer {
		rep_r.destroy()
		rep_c4.destroy()
		a4.destroy()
		p4.destroy()
		p4_full.destroy()
	}
	for i in 0 .. 24 {
		ki := make_snap_key(`m`, i)
		vi := make_snap_val(`m`, i)
		_ = a4.put(ki, vi, make_ts(u64(50 + i), 0, 1)!)!
		unsafe {
			ki.free()
			vi.free()
		}
	}
	_ = rep_r.delete(kk, make_ts(100, 0, 4)!)!
	_ = rep_c4.put(kk, vc, make_ts(101, 0, 3)!)!
	_ = a4.merge(&rep_r)!
	_ = a4.merge(&rep_c4)!
	_ = p4.merge(&a4)!
	_ = p4_full.merge(&a4)!
	assert a4.has_conflict(kk) && p4.has_conflict(kk)
	a4.enable_delta_intervals(dcfg)!
	a4.register_delta_peer_with_vv(r_b, a4.delta_interval_stats()!.head_seq, p4.version_vector())!
	_ = rep_r.gc_tombstones(rep_r.version_vector())!
	_ = a4.merge(&rep_r)! // drops R:1 from kk, keeping only C:1 (sibling reduction!)
	assert !a4.has_conflict(kk)
	mut exp4 := a4.export_changeset_for_peer_since(r_b, p4.version_vector())!
	defer {
		exp4.destroy()
	}
	assert exp4.len() == 1 // kk MUST NOT be suppressed by VV filter!
	_ = p4.apply_peer_delta(&exp4)!
	_ = p4_full.merge(&a4)!
	assert !p4.has_conflict(kk) && !p4_full.has_conflict(kk)
	n4, f4 := p4.get_value_copy_into(kk, mut dst)!
	assert f4 && bytes_equal(dst[..n4], vc)

	// ADV-05: Unrepresented physical causal removal (kept.len == 0) sets removal_barrier_seq
	// that is NEVER bypassed by gc_horizon dominance in export_changeset_for_peer_since!
	mut r5 := new_local_replica(r_r, mv_cfg)!
	mut c5 := new_local_replica(r_c, mv_cfg)!
	mut a5 := new_local_replica(r_a, mv_cfg)!
	mut p5 := new_local_replica(r_b, mv_cfg)!
	defer {
		r5.destroy()
		c5.destroy()
		a5.destroy()
		p5.destroy()
	}
	_ = r5.delete(kk, make_ts(100, 0, 4)!)!
	_ = c5.put(kk, vc, make_ts(101, 0, 3)!)!
	_ = a5.merge(&r5)!
	_ = p5.merge(&r5)!
	_ = p5.merge(&c5)! // P has {R:1 tomb, C:1 live} and dominates R:1!
	a5.enable_delta_intervals(dcfg)!
	a5.register_delta_peer_with_vv(r_b, a5.delta_interval_stats()!.head_seq, p5.version_vector())!
	_ = r5.gc_tombstones(r5.version_vector())!
	_ = a5.merge(&r5)! // kk drops to kept.len == 0 in A5!
	assert a5.delta_interval_stats()!.removal_barrier_seq > 0
	if mut bad5 := a5.export_changeset_for_peer_since(r_b, p5.version_vector()) {
		bad5.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}

	// ADV-06: LWW changeset application matches full merge after GC (live concurrent C@50 beats
	// P's GC'd local tombstone @200).
	mut a6 := new_local_replica(r_a, lww_cfg)!
	mut p6_delta := new_local_replica(r_b, lww_cfg)!
	mut p6_full := new_local_replica(r_b, lww_cfg)!
	mut c6 := new_local_replica(r_c, lww_cfg)!
	defer {
		a6.destroy()
		p6_delta.destroy()
		p6_full.destroy()
		c6.destroy()
	}
	_ = a6.put(kk, vx, make_ts(100, 0, 1)!)!
	_ = a6.delete(kk, make_ts(200, 0, 1)!)!
	_ = p6_delta.merge(&a6)!
	_ = p6_full.merge(&a6)!
	_ = a6.gc_tombstones(a6.version_vector())!
	_ = c6.put(kk, vc, make_ts(50, 0, 3)!)! // concurrent live value at LOWER ts=50!
	_ = a6.merge(&c6)!
	mut e6_live := a6.export_changeset_since(p6_delta.version_vector())!
	defer {
		e6_live.destroy()
	}
	_ = p6_delta.apply_changeset(&e6_live)!
	_ = p6_full.merge(&a6)!
	n6d, f6d := p6_delta.get_value_copy_into(kk, mut dst)!
	assert f6d && bytes_equal(dst[..n6d], vc)
	n6f, f6f := p6_full.get_value_copy_into(kk, mut dst)!
	assert f6f && bytes_equal(dst[..n6f], vc)

	// ADV-07: Identical LWW (ts, tomb, val) with distinct dots A:1 and B:1 converges on B:1
	// across delta exchange AND subsequent full merge (zero mutual elimination!), AND seq=0
	// never infers a non-zero acknowledgment frontier.
	mut a7 := new_local_replica(r_a, lww_cfg)!
	mut b7 := new_local_replica(r_b, lww_cfg)!
	defer {
		a7.destroy()
		b7.destroy()
	}
	same_ts := make_ts(500, 0, 1)!
	_ = a7.put(kk, vx, same_ts)!
	_ = b7.put(kk, vx, same_ts)!
	mut e_ab := a7.export_changeset_since(b7.version_vector())!
	mut e_ba := b7.export_changeset_since(a7.version_vector())!
	_ = b7.apply_changeset(&e_ab)!
	_ = a7.apply_changeset(&e_ba)!
	e_ab.destroy()
	e_ba.destroy()
	_ = a7.merge(&b7)!
	_ = b7.merge(&a7)!
	n7a, f7a := a7.get_value_copy_into(kk, mut dst)!
	assert f7a && bytes_equal(dst[..n7a], vx)
	n7b, f7b := b7.get_value_copy_into(kk, mut dst)!
	assert f7b && bytes_equal(dst[..n7b], vx)

	// Seq=0 registration on empty replica with non-zero VV never false-rejects empty peer,
	// and explicit ACK at seq=0 preserves empty-frontier invariant.
	mut emp_a := new_local_replica(r_a, mv_cfg)!
	mut emp_b := new_local_replica(r_b, mv_cfg)!
	defer {
		emp_a.destroy()
		emp_b.destroy()
	}
	_ = emp_a.vv.increment(r_a)!
	emp_a.enable_delta_intervals(dcfg)!
	emp_a.register_delta_peer(r_b, 0)!
	emp_inc := emp_a.delta_peer_watermark(r_b)!.incarnation
	emp_a.ack_delta_peer_with_vv(r_b, 0, emp_inc, emp_a.version_vector())!
	mut emp_exp := emp_a.export_changeset_for_peer_since(r_b, emp_b.version_vector())!
	assert emp_exp.len() == 0
	emp_exp.destroy()

	// Re-audit hardening regressions:
	// (a) Stale explicit ACK (seq=1 < current ack_seq=2) must NOT mark inexact watermark 2 exact!
	mut ar := new_local_replica(r_a, mv_cfg)!
	mut br := new_local_replica(r_b, mv_cfg)!
	mut br_rb1 := new_local_replica(r_b, mv_cfg)!
	defer {
		ar.destroy()
		br.destroy()
		br_rb1.destroy()
	}
	ar.enable_delta_intervals(dcfg)!
	ar.register_delta_peer(r_b, 0)!
	_ = ar.put(kx, vx, make_ts(100, 0, 1)!)! // seq 1
	mut er1 := ar.export_changeset_for_peer(r_b)!
	_ = br_rb1.apply_peer_delta(&er1)!
	er1_inc := er1.peer_incarnation()
	er1.destroy()
	_ = ar.put(ky, vy, make_ts(101, 0, 1)!)! // seq 2
	_ = ar.put(kk, vc, make_ts(102, 0, 1)!)! // seq 3 (head=3)
	ar.ack_delta_peer(r_b, 2)! // plain historical ACK 2 -> inexact!
	ar.ack_delta_peer_with_vv(r_b, 1, er1_inc, br_rb1.version_vector())! // stale explicit ACK 1 ignored!
	mut er_rec := ar.export_changeset_for_peer_since(r_b, br_rb1.version_vector())!
	assert er_rec.len() == 2 // MUST include BOTH y (seq 2) and k (seq 3), NOT omit y!
	er_rec.destroy()

	// (b) Overwritten relayed origin C:1 -> A:1 syncs C:1 into receiver's VV via apply_changeset!
	mut cr := new_local_replica(r_c, mv_cfg)!
	mut rel_a := new_local_replica(r_a, mv_cfg)!
	mut rel_b := new_local_replica(r_b, mv_cfg)!
	defer {
		cr.destroy()
		rel_a.destroy()
		rel_b.destroy()
	}
	_ = cr.put(kx, vx, make_ts(100, 0, 3)!)! // C:1
	_ = rel_a.merge(&cr)!
	_ = rel_a.put(kx, vy, make_ts(101, 0, 1)!)! // A:1 overwrites C:1
	rel_a.enable_delta_intervals(dcfg)!
	rel_a.register_delta_peer(r_b, 0)!
	mut erel := rel_a.export_changeset_for_peer(r_b)!
	_ = rel_b.apply_peer_delta(&erel)!
	rel_a.ack_delta_peer(r_b, erel.exported_seq())!
	erel.destroy()
	assert rel_b.version_vector().get(r_c) == 1
	// Subsequent _since with rel_b.vv succeeds (no false resync!).
	mut erel2 := rel_a.export_changeset_for_peer_since(r_b, rel_b.version_vector())!
	assert erel2.len() == 0
	erel2.destroy()

	// (c) _since filtered export at ack=0 binds peer_vv as base_frontier -> rejected after empty restart!
	mut sf_a := new_local_replica(r_a, mv_cfg)!
	mut sf_b := new_local_replica(r_b, mv_cfg)!
	mut sf_empty := new_local_replica(r_b, mv_cfg)!
	defer {
		sf_a.destroy()
		sf_b.destroy()
		sf_empty.destroy()
	}
	sf_a.enable_delta_intervals(dcfg)!
	sf_a.register_delta_peer(r_b, 0)!
	_ = sf_a.put(kx, vx, make_ts(100, 0, 1)!)!
	_ = sf_b.merge(&sf_a)!
	_ = sf_a.put(ky, vy, make_ts(101, 0, 1)!)!
	mut sf_exp := sf_a.export_changeset_for_peer_since(r_b, sf_b.version_vector())!
	defer {
		sf_exp.destroy()
	}
	assert sf_exp.from_seq() == 0 && sf_exp.len() == 1 && sf_exp.has_base_frontier()
	if _ := sf_empty.apply_peer_delta(&sf_exp) {
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
	assert sf_empty.key_count() == 0 && sf_empty.version_vector().get(r_a) == 0

	// (d) Unregister + re-register peer allocates non-repeating incarnation (blocks stale ACK!).
	old_i := sf_a.delta_peer_watermark(r_b)!.incarnation
	sf_a.unregister_delta_peer(r_b)!
	sf_a.register_delta_peer(r_b, 0)!
	new_i := sf_a.delta_peer_watermark(r_b)!.incarnation
	assert new_i > old_i
	if _ := sf_a.ack_delta_peer_with_vv(r_b, 1, old_i, sf_b.version_vector()) {
		assert false
	} else {
		assert errors.code_of(err) == err_generation_mismatch
		errors.destroy_error(err)
	}

	// (e) Direct gc_tombstones sets removal_barrier_seq -> peer with {R:tomb, C:live} fails closed 252024!
	mut dgc_a := new_local_replica(r_a, mv_cfg)!
	mut dgc_c := new_local_replica(r_c, mv_cfg)!
	mut dgc_p := new_local_replica(r_b, mv_cfg)!
	defer {
		dgc_a.destroy()
		dgc_c.destroy()
		dgc_p.destroy()
	}
	dgc_a.enable_delta_intervals(dcfg)!
	dgc_a.register_delta_peer(r_b, 0)!
	_ = dgc_a.delete(kk, make_ts(100, 0, 1)!)!
	mut e_dgc := dgc_a.export_changeset_for_peer(r_b)!
	_ = dgc_p.apply_peer_delta(&e_dgc)!
	dgc_a.ack_delta_peer_with_vv(r_b, e_dgc.exported_seq(), e_dgc.peer_incarnation(),
		dgc_p.version_vector())!
	e_dgc.destroy()
	_ = dgc_c.put(kk, vc, make_ts(101, 0, 3)!)!
	_ = dgc_p.merge(&dgc_c)! // P holds {A:1 tomb, C:1 live} and dominates A:1!
	_ = dgc_a.gc_tombstones(dgc_a.version_vector())!
	if mut bad_dgc := dgc_a.export_changeset_for_peer_since(r_b, dgc_p.version_vector()) {
		bad_dgc.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
}

// Explicit indexed vs sequential crossover boundary test (16*d < N vs 16*d == N) for MV and LWW modes.
fn test_delta_interval_crossover_boundary_mv_and_lww() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!
	modes := [ConflictMode.multi_value_explicit, ConflictMode.lww_hybrid_clock]
	defer {
		unsafe { modes.free() }
	}
	for mode in modes {
		cfg := LocalReplicaConfig{
			...default_lr_cfg()
			conflict_mode: mode
			max_keys:      128
		}
		mut a := new_local_replica(r1, cfg)!
		mut p := new_local_replica(r2, cfg)!
		mut ext := new_local_replica(r3, cfg)!
		defer {
			a.destroy()
			p.destroy()
			ext.destroy()
		}
		// Seed 64 keys (k10..k73).
		for i in 10 .. 74 {
			k := make_snap_key(`k`, i)
			v := make_snap_val(`v`, i)
			_ = a.put(k, v, make_ts(u64(100 + i), 0, 1)!)!
			unsafe {
				k.free()
				v.free()
			}
		}
		_ = p.merge(&a)!
		a.enable_delta_intervals(DeltaIntervalConfig{
			max_peers:       4
			max_intervals:   128
			max_key_bytes:   64
			overflow_policy: .evict_oldest
		})!
		a.register_delta_peer_with_vv(r2, a.delta_interval_stats()!.head_seq, p.version_vector())!

		// Update 3 keys (including 1 insert k00 shifting hints + 1 conflict via ext on k30 -> d=3, 3*16=48 < 65: INDEXED PATH!).
		k30 := make_snap_key(`k`, 30)
		k50 := make_snap_key(`k`, 50)
		k00 := make_snap_key(`k`, 0)
		k60 := make_snap_key(`k`, 60)
		k61 := make_snap_key(`k`, 61)
		v_u := make_snap_val(`u`, 1)
		v_e := make_snap_val(`e`, 2)
		defer {
			unsafe {
				k30.free()
				k50.free()
				k00.free()
				k60.free()
				k61.free()
				v_u.free()
				v_e.free()
			}
		}
		_ = a.put(k50, v_u, make_ts(500, 0, 1)!)!
		_ = a.put(k00, v_u, make_ts(501, 0, 1)!)! // shifts k50 hint!
		_ = ext.put(k30, v_e, make_ts(502, 0, 3)!)!
		_ = a.merge(&ext)!
		assert a.key_count() == 65
		// Verify d=3 (48 < 65 -> indexed path) is 100% bit-exact against export_changeset_since!
		mut pe3 := a.export_changeset_for_peer(r2)!
		mut pe3_vv := a.export_changeset_for_peer_since(r2, p.version_vector())!
		mut cs3 := a.export_changeset_since(p.version_vector())!
		verify_changeset_bit_exact(&cs3, pe3.changeset())!
		verify_changeset_bit_exact(&cs3, pe3_vv.changeset())!
		pe3.destroy()
		pe3_vv.destroy()
		cs3.destroy()

		// Add 4th changed key k60 -> d=4, 4*16=64 < 65 (exact N-1 indexed boundary)!
		_ = a.put(k60, v_u, make_ts(503, 0, 1)!)!
		mut pe4 := a.export_changeset_for_peer(r2)!
		mut pe4_vv := a.export_changeset_for_peer_since(r2, p.version_vector())!
		mut cs4 := a.export_changeset_since(p.version_vector())!
		verify_changeset_bit_exact(&cs4, pe4.changeset())!
		verify_changeset_bit_exact(&cs4, pe4_vv.changeset())!
		pe4.destroy()
		pe4_vv.destroy()
		cs4.destroy()

		// Add 5th changed key k61 -> d=5, 5*16=80 >= 65 (sequential crossover path)!
		_ = a.put(k61, v_u, make_ts(504, 0, 1)!)!
		mut pe5 := a.export_changeset_for_peer(r2)!
		mut pe5_vv := a.export_changeset_for_peer_since(r2, p.version_vector())!
		mut cs5 := a.export_changeset_since(p.version_vector())!
		verify_changeset_bit_exact(&cs5, pe5.changeset())!
		verify_changeset_bit_exact(&cs5, pe5_vv.changeset())!
		_ = p.apply_peer_delta(&pe5_vv)!
		a.ack_delta_peer_with_vv(r2, pe5_vv.exported_seq(), pe5_vv.peer_incarnation(),
			p.version_vector())!
		pe5.destroy()
		pe5_vv.destroy()
		cs5.destroy()
	}
}

struct SdFuzzRng {
mut:
	state u64
}

fn (mut r SdFuzzRng) next() u64 {
	mut x := r.state
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	r.state = x
	return x
}

fn test_wire_untrusted_scs1_ssp1_randomized_property() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	cfg := default_lr_cfg()
	mut a := new_local_replica(r1, cfg)!
	mut b := new_local_replica(r2, cfg)!
	defer {
		a.destroy()
		b.destroy()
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
	_ = a.put(k1, v1, make_ts(100, 0, 1)!)!
	_ = a.put(k2, v2, make_ts(101, 0, 1)!)!
	_ = b.put(k1, v2, make_ts(102, 0, 2)!)!
	_ = a.merge(&b)!

	mut empty_vv := new_version_vector(clock.VectorClockConfig{
		max_replicas: 8
		max_counter:  1000
	})!
	defer {
		empty_vv.destroy()
	}
	mut cs := a.export_changeset_since(&empty_vv)!
	defer {
		cs.destroy()
	}
	cs_sz := cs.encoded_size()
	mut cs_raw := []u8{len: cs_sz, cap: cs_sz}
	defer {
		unsafe { cs_raw.free() }
	}
	_ = cs.encode_into(mut cs_raw)!

	cs_lim := ChangeSetLimits{
		max_entries:      64
		max_key_bytes:    64
		max_value_bytes:  256
		max_replicas:     8
		max_counter:      1000
		max_pending_dots: 16
		max_total_bytes:  4096
	}

	// Regression W2a: forged SCS1 entry where origin != dot.replica_id() must be rejected!
	mut forged_orig := clone_bytes(cs_raw)
	defer {
		unsafe { forged_orig.free() }
	}
	dom_len := int(read_u32_le(forged_orig, 20))
	ctx_sz := int(read_u32_le(forged_orig, 24))
	ent0_off := 32 + dom_len + ctx_sz
	write_u64_le(mut forged_orig, ent0_off, u64(999)) // entry origin=999 while dot.replica=1
	if mut bad := decode_changeset(forged_orig, cs_lim) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// Regression W2b: forged SMV1 MvRegister sibling where origin != dot.replica_id() must be rejected!
	mv_cfg := MvRegisterConfig{
		max_siblings:     8
		max_value_bytes:  64
		max_replicas:     8
		max_pending_dots: 16
		max_counter:      1000
	}
	mut mv := new_mv_register(mv_cfg)!
	defer {
		mv.destroy()
	}
	_ = mv.set(r1, v1, make_ts(100, 0, 1)!)!
	mv_sz := mv.encoded_size()
	mut mv_raw := []u8{len: mv_sz, cap: mv_sz}
	defer {
		unsafe { mv_raw.free() }
	}
	_ = mv.encode_into(mut mv_raw)!
	mv_ctx_sz := int(read_u32_le(mv_raw, 4))
	write_u64_le(mut mv_raw, 16 + mv_ctx_sz, u64(777))
	if mut bad_mv := decode_mv_register(mv_raw, mv_cfg) {
		bad_mv.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// Regression W1c: forged SCS1 in lww_hybrid_clock mode with 2 entries for the same key must fail closed!
	mut forged_lww := clone_bytes(cs_raw)
	defer {
		unsafe { forged_lww.free() }
	}
	forged_lww[16] = u8(ConflictMode.lww_hybrid_clock)
	if mut bad_lww := decode_changeset(forged_lww, cs_lim) {
		bad_lww.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// Regression W1: SCS1/SOS1/SMV1 pre-allocation amplification bombs rejected before allocating!
	mut bomb_cs := clone_bytes(cs_raw[..ent0_off])
	defer {
		unsafe { bomb_cs.free() }
	}
	write_u32_le(mut bomb_cs, 28, u32(100_000))
	if mut bad_bomb := decode_changeset(bomb_cs, ChangeSetLimits{
		...cs_lim
		max_entries: 200_000
	}) {
		bad_bomb.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	mut bomb_mv := clone_bytes(mv_raw[..16 + mv_ctx_sz])
	defer {
		unsafe { bomb_mv.free() }
	}
	write_u32_le(mut bomb_mv, 8, u32(100_000))
	if mut bad_mvb := decode_mv_register(bomb_mv, MvRegisterConfig{
		...mv_cfg
		max_siblings: 200_000
	}) {
		bad_mvb.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	os_cfg := OrSetConfig{
		max_elements:      8
		max_tags:          200_000
		max_element_bytes: 16
		max_replicas:      4
		max_pending_dots:  8
		max_counter:       100
	}
	mut ors := new_orset(r1, os_cfg)!
	defer {
		ors.destroy()
	}
	_ = ors.add(k1)!
	os_sz := ors.encoded_size()
	mut os_raw := []u8{len: os_sz, cap: os_sz}
	defer {
		unsafe { os_raw.free() }
	}
	_ = ors.encode_into(mut os_raw)!
	os_ctx_sz := int(read_u32_le(os_raw, 12))
	mut bomb_os := clone_bytes(os_raw[..24 + os_ctx_sz])
	defer {
		unsafe { bomb_os.free() }
	}
	write_u32_le(mut bomb_os, 16, u32(100_000))
	if mut bad_osb := decode_orset(bomb_os, os_cfg) {
		bad_osb.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}

	// Regression W3a: SSP1 page 0 with valid SHA-256 digests but impossible (vv={}, dvv={R1:1})
	// must be rejected by validate_snapshot_clock_invariants / SnapshotStaging.stage_page!
	mut vv_empty := new_version_vector(clock.VectorClockConfig{ max_replicas: 8, max_counter: 1000 })!
	mut dvv_nonempty := clock.new_dotted_version_vector(clock.DotContextConfig{
		max_replicas:     8
		max_pending_dots: 16
		max_counter:      1000
	})!
	mut gc_emp := new_version_vector(clock.VectorClockConfig{ max_replicas: 8, max_counter: 1000 })!
	defer {
		vv_empty.destroy()
		dvv_nonempty.destroy()
		gc_emp.destroy()
	}
	dvv_nonempty.observe(clock.new_dot(r1, 1)!)!
	if _ := validate_snapshot_clock_invariants(&vv_empty, &dvv_nonempty, false, &gc_emp) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}
	// Also construct a full valid-SHA256 SSP1 page 0 with (vv={}, dvv={R1:1}) and pass through wire + stage_page!
	vvs := vv_empty.encoded_size()
	dvvs := dvv_nonempty.encoded_size()
	mut bad_p0_body := []u8{len: 13 + vvs + dvvs, cap: 13 + vvs + dvvs}
	defer {
		unsafe { bad_p0_body.free() }
	}
	write_u32_le(mut bad_p0_body, 0, u32(vvs))
	write_u32_le(mut bad_p0_body, 4, u32(dvvs))
	bad_p0_body[8] = 0
	write_u32_le(mut bad_p0_body, 9, u32(0))
	mut b_vv_sl := unsafe { bad_p0_body[13..13 + vvs] }
	_ = vv_empty.encode_into(mut b_vv_sl)!
	mut b_dvv_sl := unsafe { bad_p0_body[13 + vvs..13 + vvs + dvvs] }
	_ = dvv_nonempty.encode_into(mut b_dvv_sl)!
	fake_snap_dig := snapshot_commit_header(r1, 1, .multi_value_explicit, 'syncdata.test.v1',
		1, 1, 0, &vv_empty, &dvv_nonempty, false, &gc_emp)!
	fake_page_dig := compute_snapshot_page_digest(r1, 1, .multi_value_explicit, true,
		'syncdata.test.v1', 1, 1, 0, 0, 0, 0, fake_snap_dig, bad_p0_body)
	mut fake_pg := SnapshotPage{
		origin_val:           r1
		schema_val:           1
		conflict_mode_val:    .multi_value_explicit
		generation_val:       1
		membership_epoch_val: 1
		cursor_val:           0
		next_cursor_val:      0
		total_entries_val:    0
		record_count_val:     0
		is_last_val:          true
		snapshot_digest_val:  fake_snap_dig
		digest_val:           fake_page_dig
		initialized:          true
		domain:               clone_string('syncdata.test.v1')
		body:                 clone_bytes(bad_p0_body)
	}
	defer {
		fake_pg.destroy()
	}
	mut fake_wire := []u8{len: fake_pg.encoded_size(), cap: fake_pg.encoded_size()}
	defer {
		unsafe { fake_wire.free() }
	}
	_ = fake_pg.encode_into(mut fake_wire)!
	mut dec_fake := decode_snapshot_page(fake_wire, 4096)!
	defer {
		dec_fake.destroy()
	}
	mut stg_fake := new_snapshot_staging(b.snapshot_decode_limits(4096)!)!
	defer {
		stg_fake.destroy()
	}
	if _ := stg_fake.stage_page(&dec_fake) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_encoding
		errors.destroy_error(err)
	}
	assert !stg_fake.has_header()

	// Exhaustive truncation + oversize + randomized bit-flip fuzzing on SCS1 and SSP1 frames.
	for trunc_len in 0 .. cs_sz {
		if mut d := decode_changeset(cs_raw[..trunc_len], cs_lim) {
			d.destroy()
			assert false
		} else {
			errors.destroy_error(err)
		}
	}
	if mut d := decode_changeset(cs_raw, ChangeSetLimits{
		...cs_lim
		max_total_bytes: cs_sz - 1
	}) {
		d.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}

	mut snap := a.pin_snapshot()!
	defer {
		snap.destroy()
	}
	mut pg0 := snap.export_page(0, PageLimits{ max_records: 8, max_bytes: 4096 })!
	defer {
		pg0.destroy()
	}
	pg_sz := pg0.encoded_size()
	mut pg_raw := []u8{len: pg_sz, cap: pg_sz}
	defer {
		unsafe { pg_raw.free() }
	}
	_ = pg0.encode_into(mut pg_raw)!
	for trunc_len in 0 .. pg_sz {
		if mut d := decode_snapshot_page(pg_raw[..trunc_len], 4096) {
			d.destroy()
			assert false
		} else {
			errors.destroy_error(err)
		}
	}
	if mut d := decode_snapshot_page(pg_raw, if pg_sz - 1 >= min_snapshot_page_bytes {
		pg_sz - 1
	} else {
		min_snapshot_page_bytes
	}) {
		if pg_sz > min_snapshot_page_bytes {
			d.destroy()
			assert false
		}
		d.destroy()
	} else {
		errors.destroy_error(err)
	}

	mut rng := SdFuzzRng{
		state: 0x13579bdf2468ace0
	}
	mut cs_mut := []u8{len: cs_sz, cap: cs_sz}
	mut pg_mut := []u8{len: pg_sz, cap: pg_sz}
	defer {
		unsafe {
			cs_mut.free()
			pg_mut.free()
		}
	}
	for _ in 0 .. 200 {
		for j in 0 .. cs_sz {
			cs_mut[j] = cs_raw[j]
		}
		flips := int(rng.next() % 4) + 1
		for _ in 0 .. flips {
			idx := int(rng.next() % u64(cs_sz))
			mask := u8(1 << (rng.next() & 7))
			cs_mut[idx] ^= mask
		}
		if mut d := decode_changeset(cs_mut, cs_lim) {
			mut reenc := []u8{len: d.encoded_size(), cap: d.encoded_size()}
			_ = d.encode_into(mut reenc) or {
				unsafe { reenc.free() }
				d.destroy()
				return err
			}
			assert bytes_equal(reenc, cs_mut)
			unsafe { reenc.free() }
			d.destroy()
		} else {
			errors.destroy_error(err)
		}

		for j in 0 .. pg_sz {
			pg_mut[j] = pg_raw[j]
		}
		pflips := int(rng.next() % 4) + 1
		for _ in 0 .. pflips {
			idx := int(rng.next() % u64(pg_sz))
			mask := u8(1 << (rng.next() & 7))
			pg_mut[idx] ^= mask
		}
		if mut d := decode_snapshot_page(pg_mut, 4096) {
			d.verify_digest() or {
				d.destroy()
				return err
			}
			mut reenc_pg := []u8{len: d.encoded_size(), cap: d.encoded_size()}
			_ = d.encode_into(mut reenc_pg) or {
				unsafe { reenc_pg.free() }
				d.destroy()
				return err
			}
			assert bytes_equal(reenc_pg, pg_mut)
			unsafe { reenc_pg.free() }
			d.destroy()
		} else {
			errors.destroy_error(err)
		}
	}
}

fn test_merge_raw_state_syncs_compacted_third_party_vv_and_merkle_overflow() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!
	cfg := default_lr_cfg()
	mut rep1 := new_local_replica(r1, cfg)!
	mut rep2 := new_local_replica(r2, cfg)!
	mut rep3 := new_local_replica(r3, cfg)!
	defer {
		rep1.destroy()
		rep2.destroy()
		rep3.destroy()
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
	// R3 writes k1 -> (R3,1); R2 merges R3 and overwrites k1 -> no R3 siblings left in R2!
	_ = rep3.put(k1, v1, make_ts(100, 0, 3)!)!
	_ = rep2.merge(&rep3)!
	_ = rep2.put(k1, v2, make_ts(101, 0, 2)!)!
	// R1 observes out-of-order pending dot (R3,2) in its DVV without any surviving R3 entry.
	rep1.dvv.observe(clock.new_dot(r3, 2)!)!
	assert rep1.dvv.pending_dot_count() == 1
	assert rep1.version_vector().get(r3) == 0

	// Regression W3b: merging rep2 into rep1 compacts (R3,1)+(R3,2) -> contiguous(R3)=2;
	// rep1.version_vector().get(r3) MUST advance to 2 (not lag at 1)!
	_ = rep1.merge(&rep2)!
	assert rep1.dvv.contiguous_counter(r3) == 2
	assert rep1.version_vector().get(r3) == 2

	// Regression 2c: build_merkle_tree must reject huge max_value_bytes*max_siblings with err_overflow
	// instead of signed-int UB!
	mut big_rep := new_local_replica(r1, LocalReplicaConfig{
		...cfg
		max_value_bytes: max_i32
		max_siblings:    max_i32
	})!
	defer {
		big_rep.destroy()
	}
	if mut mt := big_rep.build_merkle_tree() {
		mt.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_overflow
		errors.destroy_error(err)
	}
}

fn test_delta_interval_defensive_ack_regression_and_fallback_reduction() ! {
	r_a := clock.new_replica_id(1)!
	r_b := clock.new_replica_id(2)!
	r_c := clock.new_replica_id(3)!
	r_r := clock.new_replica_id(4)!
	cfg := LocalReplicaConfig{
		...default_lr_cfg()
		max_keys: 64
	}
	dcfg := DeltaIntervalConfig{
		max_peers:       8
		max_intervals:   64
		max_key_bytes:   64
		overflow_policy: .evict_oldest
	}
	k1 := [u8(`k`), `1`]
	k2 := [u8(`k`), `2`]
	kk := [u8(`k`), `k`]
	v1 := [u8(`v`), `1`]
	v2 := [u8(`v`), `2`]
	vc := [u8(`v`), `c`]
	mut dst := []u8{len: 32, cap: 32}
	defer {
		unsafe {
			k1.free()
			k2.free()
			kk.free()
			v1.free()
			v2.free()
			vc.free()
			dst.free()
		}
	}

	// Regression D1a: ack_delta_peer_with_vv with regressed peer_vv MUST fail closed (err_interval_expired)
	// and MUST NOT advance ack_seq or allow compaction of unapplied deltas!
	mut a := new_local_replica(r_a, cfg)!
	mut b := new_local_replica(r_b, cfg)!
	mut b_empty := new_local_replica(r_b, cfg)!
	defer {
		a.destroy()
		b.destroy()
		b_empty.destroy()
	}
	a.enable_delta_intervals(dcfg)!
	a.register_delta_peer(r_b, 0)!
	_ = a.put(k1, v1, make_ts(100, 0, 1)!)!
	mut e1 := a.export_changeset_for_peer(r_b)!
	_ = b.apply_peer_delta(&e1)!
	inc1 := e1.peer_incarnation()
	a.ack_delta_peer_with_vv(r_b, e1.exported_seq(), inc1, b.version_vector())!
	e1.destroy()
	assert a.delta_peer_watermark(r_b)!.ack_seq == 1

	_ = a.put(k2, v2, make_ts(101, 0, 1)!)! // head_seq == 2
	// B silently restarts empty and tries to ACK seq=2 with empty_vv -> MUST reject!
	if _ := a.ack_delta_peer_with_vv(r_b, 2, inc1, b_empty.version_vector()) {
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
	assert a.delta_peer_watermark(r_b)!.ack_seq == 1

	// Regression D1b: ack_delta_peer_with_vv at head_seq with peer_vv not dominating head_vv MUST reject!
	if _ := a.ack_delta_peer_with_vv(r_b, 2, inc1, b.version_vector()) {
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
	assert a.delta_peer_watermark(r_b)!.ack_seq == 1

	// Regression D1c (Rev-M2): reordered duplicate explicit ACK at the SAME seq with vv1 < vv2
	// MUST be an idempotent no-op (not a false resync error)!
	mut vv_plus := b.version_vector().clone()!
	defer {
		vv_plus.destroy()
	}
	_ = vv_plus.increment(r_c)! // vv_plus strictly dominates b.version_vector()
	a.ack_delta_peer_with_vv(r_b, 1, inc1, &vv_plus)!
	a.ack_delta_peer_with_vv(r_b, 1, inc1, b.version_vector())! // reordered older duplicate at seq=1 -> no-op!
	assert a.delta_peer_watermark(r_b)!.ack_seq == 1

	// Regression D1d (Adv-H5): register_delta_peer_with_vv / reset_delta_peer_with_vv at head_seq > 0
	// with peer_vv not dominating head_vv MUST fail closed with err_interval_expired!
	if _ := a.register_delta_peer_with_vv(r_c, 2, b_empty.version_vector()) {
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
	if _ := a.reset_delta_peer_with_vv(r_b, 2, b_empty.version_vector()) {
		assert false
	} else {
		assert errors.code_of(err) == err_interval_expired
		errors.destroy_error(err)
	}
	assert a.delta_peer_watermark(r_b)!.ack_seq == 1

	// Regression D2: plain historical ACK at seq=1 where a sibling reduction occurred + peer rollback
	// to pre-reduction state ({R4:1 tomb, R3:1 live}, vv={R3:1, R4:1}) -> fallback full scan MUST
	// still emit reduced key kk so phantom conflict clears!
	mut rep_r := new_local_replica(r_r, cfg)!
	mut rep_c := new_local_replica(r_c, cfg)!
	mut a2 := new_local_replica(r_a, cfg)!
	mut p2_old := new_local_replica(r_b, cfg)!
	defer {
		rep_r.destroy()
		rep_c.destroy()
		a2.destroy()
		p2_old.destroy()
	}
	_ = rep_r.delete(kk, make_ts(100, 0, 4)!)!
	_ = rep_c.put(kk, vc, make_ts(101, 0, 3)!)!
	_ = a2.merge(&rep_r)!
	_ = a2.merge(&rep_c)!
	_ = p2_old.merge(&a2)!
	assert a2.has_conflict(kk) && p2_old.has_conflict(kk)
	a2.enable_delta_intervals(dcfg)!
	a2.register_delta_peer(r_b, 0)!
	_ = rep_r.gc_tombstones(rep_r.version_vector())!
	_ = a2.merge(&rep_r)! // sibling reduction at seq=2 (enable seeded seq=1)!
	red_seq := a2.delta_interval_stats()!.head_seq
	_ = a2.put(k2, v2, make_ts(200, 0, 1)!)! // head advances past red_seq!
	a2.ack_delta_peer(r_b, red_seq)! // plain historical ACK at red_seq -> ack_frontier_exact=false!
	mut exp_fb := a2.export_changeset_for_peer_since(r_b, p2_old.version_vector())!
	defer {
		exp_fb.destroy()
	}
	_ = p2_old.apply_peer_delta(&exp_fb)!
	assert !p2_old.has_conflict(kk)
	n_kk, f_kk := p2_old.get_value_copy_into(kk, mut dst)!
	assert f_kk && bytes_equal(dst[..n_kk], vc)
}
