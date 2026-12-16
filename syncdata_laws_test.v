module syncdata

import base.errors
import syncdata.clock

@[heap]
struct LawBox[T] {
mut:
	v T
}

struct Prng {
mut:
	state u64
}

fn (mut p Prng) next_u64() u64 {
	p.state += u64(0x9e3779b97f4a7c15)
	mut z := p.state
	z = (z ^ (z >> 30)) * u64(0xbf58476d1ce4e5b9)
	z = (z ^ (z >> 27)) * u64(0x94d049bb133111eb)
	return z ^ (z >> 31)
}

fn (mut p Prng) next_range(n u64) u64 {
	return p.next_u64() % n
}

fn law_ts(phys u64, log u32, rep u64) !clock.HybridTimestamp {
	r := clock.new_replica_id(rep)!
	return clock.new_hybrid_timestamp(phys, log, r)
}

fn law_lr_cfg(gc_pol TombstoneGcPolicy) LocalReplicaConfig {
	return LocalReplicaConfig{
		schema_version:      1
		domain_tag:          'syncdata.laws.v1'
		conflict_mode:       .multi_value_explicit
		tombstone_gc:        gc_pol
		provenance_overflow: .reject_when_full
		max_keys:            32
		max_replicas:        8
		max_counter:         10000
		max_pending_dots:    32
		max_siblings:        8
		max_key_bytes:       64
		max_value_bytes:     256
		max_provenance:      8
	}
}

fn gcounter_equal(a &GCounter, b &GCounter) !bool {
	if a.value() != b.value() {
		return false
	}
	sa := a.encoded_size()
	sb := b.encoded_size()
	if sa != sb {
		return false
	}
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
	// Compare slots (skipping local_id at 4..12)
	return ba[12..] == bb[12..]
}

fn pncounter_equal(a &PNCounter, b &PNCounter) !bool {
	return gcounter_equal(&a.pos, &b.pos)! && gcounter_equal(&a.neg, &b.neg)!
}

fn check_lww_eq(a &LwwRegister, b &LwwRegister) bool {
	return lww_equal(a, b) or {
		errors.destroy_error(err)
		false
	}
}

fn lww_equal(a &LwwRegister, b &LwwRegister) !bool {
	sa := a.encoded_size()
	sb := b.encoded_size()
	if sa != sb {
		return false
	}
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
	return ba == bb
}

fn orset_equal(a &OrSet, b &OrSet) bool {
	if a.len() != b.len() {
		return false
	}
	for i in 0 .. a.len() {
		ea := a.element_at(i) or {
			errors.destroy_error(err)
			return false
		}
		eb := b.element_at(i) or {
			errors.destroy_error(err)
			return false
		}
		if ea != eb {
			return false
		}
	}
	return true
}

fn mv_equal(a &MvRegister, b &MvRegister) bool {
	if a.sibling_count() != b.sibling_count() {
		return false
	}
	for i in 0 .. a.sibling_count() {
		sa := a.sibling_at(i) or {
			errors.destroy_error(err)
			return false
		}
		sb := b.sibling_at(i) or {
			errors.destroy_error(err)
			return false
		}
		if !sa.dot.equal(sb.dot) || sa.is_tombstone != sb.is_tombstone || sa.value != sb.value {
			return false
		}
	}
	return true
}

fn check_counter_aci_once(mut rng Prng, r1 clock.ReplicaId, r2 clock.ReplicaId, r3 clock.ReplicaId, cfg CounterConfig) ! {
	mut ga := &LawBox[GCounter]{
		v: new_gcounter(r1, cfg)!
	}
	mut gb := &LawBox[GCounter]{
		v: new_gcounter(r2, cfg)!
	}
	mut gc := &LawBox[GCounter]{
		v: new_gcounter(r3, cfg)!
	}
	mut pa := &LawBox[PNCounter]{
		v: new_pncounter(r1, cfg)!
	}
	mut pb := &LawBox[PNCounter]{
		v: new_pncounter(r2, cfg)!
	}
	mut pc := &LawBox[PNCounter]{
		v: new_pncounter(r3, cfg)!
	}

	d1 := rng.next_range(500) + 1
	d2 := rng.next_range(500) + 1
	d3 := rng.next_range(500) + 1
	ga.v.increment(d1)!
	gb.v.increment(d2)!
	gc.v.increment(d3)!
	pa.v.increment(d1)!
	pa.v.decrement(rng.next_range(300))!
	pb.v.increment(d2)!
	pb.v.decrement(rng.next_range(300))!
	pc.v.increment(d3)!
	pc.v.decrement(rng.next_range(300))!

	// GCounter ACI
	mut g_ab := &LawBox[GCounter]{
		v: ga.v.clone()!
	}
	mut g_ba := &LawBox[GCounter]{
		v: gb.v.clone()!
	}
	mut g_abc1 := &LawBox[GCounter]{
		v: ga.v.clone()!
	}
	mut g_bc := &LawBox[GCounter]{
		v: gb.v.clone()!
	}
	mut g_abc2 := &LawBox[GCounter]{
		v: ga.v.clone()!
	}
	mut g_aa := &LawBox[GCounter]{
		v: ga.v.clone()!
	}
	g_ab.v.merge(&gb.v)!
	g_ba.v.merge(&ga.v)!
	g_abc1.v.merge(&gb.v)!
	g_abc1.v.merge(&gc.v)!
	g_bc.v.merge(&gc.v)!
	g_abc2.v.merge(&g_bc.v)!
	g_aa.v.merge(&ga.v)!
	assert gcounter_equal(&g_ab.v, &g_ba.v)!
	assert gcounter_equal(&g_abc1.v, &g_abc2.v)!
	assert gcounter_equal(&g_aa.v, &ga.v)!

	// PNCounter ACI
	mut p_ab := &LawBox[PNCounter]{
		v: pa.v.clone()!
	}
	mut p_ba := &LawBox[PNCounter]{
		v: pb.v.clone()!
	}
	mut p_abc1 := &LawBox[PNCounter]{
		v: pa.v.clone()!
	}
	mut p_bc := &LawBox[PNCounter]{
		v: pb.v.clone()!
	}
	mut p_abc2 := &LawBox[PNCounter]{
		v: pa.v.clone()!
	}
	mut p_aa := &LawBox[PNCounter]{
		v: pa.v.clone()!
	}
	p_ab.v.merge(&pb.v)!
	p_ba.v.merge(&pa.v)!
	p_abc1.v.merge(&pb.v)!
	p_abc1.v.merge(&pc.v)!
	p_bc.v.merge(&pc.v)!
	p_abc2.v.merge(&p_bc.v)!
	p_aa.v.merge(&pa.v)!
	assert pncounter_equal(&p_ab.v, &p_ba.v)!
	assert pncounter_equal(&p_abc1.v, &p_abc2.v)!
	assert pncounter_equal(&p_aa.v, &pa.v)!

	ga.v.destroy()
	gb.v.destroy()
	gc.v.destroy()
	g_ab.v.destroy()
	g_ba.v.destroy()
	g_abc1.v.destroy()
	g_bc.v.destroy()
	g_abc2.v.destroy()
	g_aa.v.destroy()
	pa.v.destroy()
	pb.v.destroy()
	pc.v.destroy()
	p_ab.v.destroy()
	p_ba.v.destroy()
	p_abc1.v.destroy()
	p_bc.v.destroy()
	p_abc2.v.destroy()
	p_aa.v.destroy()
	unsafe {
		free(ga)
		free(gb)
		free(gc)
		free(g_ab)
		free(g_ba)
		free(g_abc1)
		free(g_bc)
		free(g_abc2)
		free(g_aa)
		free(pa)
		free(pb)
		free(pc)
		free(p_ab)
		free(p_ba)
		free(p_abc1)
		free(p_bc)
		free(p_abc2)
		free(p_aa)
	}
}

fn test_laws_gcounter_and_pncounter_aci() ! {
	mut rng := Prng{
		state: 0x123456789abcdef0
	}
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!
	cfg := CounterConfig{
		max_replicas:    4
		max_per_replica: 100000
	}
	for _ in 0 .. 20 {
		check_counter_aci_once(mut rng, r1, r2, r3, cfg)!
	}
}

fn test_laws_lww_register_aci_and_identical_ts_tiebreak() ! {
	cfg := LwwRegisterConfig{
		max_value_bytes: 32
	}
	same_ts := law_ts(5000, 3, 1)!
	v_lo := [u8(`a`), `a`]
	v_hi := [u8(`z`), `z`]
	defer {
		unsafe {
			v_lo.free()
			v_hi.free()
		}
	}

	// Identical timestamp tie-break in BOTH operand orders:
	mut a := &LawBox[LwwRegister]{
		v: new_lww_register(cfg)!
	}
	mut b := &LawBox[LwwRegister]{
		v: new_lww_register(cfg)!
	}
	mut c := &LawBox[LwwRegister]{
		v: new_lww_register(cfg)!
	}
	defer {
		a.v.destroy()
		b.v.destroy()
		c.v.destroy()
		unsafe {
			free(a)
			free(b)
			free(c)
		}
	}
	_ = a.v.set(v_lo, same_ts)!
	_ = b.v.set(v_hi, same_ts)!
	_ = c.v.delete(same_ts)! // tombstone beats live at identical ts!

	mut ab := &LawBox[LwwRegister]{
		v: a.v.clone()!
	}
	mut ba := &LawBox[LwwRegister]{
		v: b.v.clone()!
	}
	mut abc1 := &LawBox[LwwRegister]{
		v: a.v.clone()!
	}
	mut bc := &LawBox[LwwRegister]{
		v: b.v.clone()!
	}
	mut abc2 := &LawBox[LwwRegister]{
		v: a.v.clone()!
	}
	mut cc := &LawBox[LwwRegister]{
		v: c.v.clone()!
	}
	defer {
		ab.v.destroy()
		ba.v.destroy()
		abc1.v.destroy()
		bc.v.destroy()
		abc2.v.destroy()
		cc.v.destroy()
		unsafe {
			free(ab)
			free(ba)
			free(abc1)
			free(bc)
			free(abc2)
			free(cc)
		}
	}
	ab.v.merge(&b.v)!
	ba.v.merge(&a.v)!
	assert check_lww_eq(&ab.v, &ba.v)
	assert ab.v.value_view()? == v_hi

	abc1.v.merge(&b.v)!
	abc1.v.merge(&c.v)!
	bc.v.merge(&c.v)!
	abc2.v.merge(&bc.v)!
	assert check_lww_eq(&abc1.v, &abc2.v)
	assert abc1.v.is_tombstone()

	cc.v.merge(&c.v)!
	assert check_lww_eq(&cc.v, &c.v)
}

// Independent add-wins OR-Set reference oracle for 3 replicas and elements 0..3.
struct OrSetOracleTag {
	elem u8
	rep  u64
	cnt  u64
}

struct OrSetOracle {
mut:
	next_cnt [4]u64
	seen     []bool // indexed by rep*64 + cnt
	tags     []OrSetOracleTag
}

fn new_orset_oracle() OrSetOracle {
	return OrSetOracle{
		seen: []bool{len: 256, cap: 256}
		tags: []OrSetOracleTag{cap: 256}
	}
}

fn (mut o OrSetOracle) destroy() {
	if o.seen.cap > 0 {
		unsafe { o.seen.free() }
	}
	if o.tags.cap > 0 {
		unsafe { o.tags.free() }
	}
}

fn (mut o OrSetOracle) add(rep u64, elem u8) {
	o.next_cnt[rep]++
	cnt := o.next_cnt[rep]
	o.seen[int(rep) * 64 + int(cnt)] = true
	o.tags << OrSetOracleTag{
		elem: elem
		rep:  rep
		cnt:  cnt
	}
}

fn (mut o OrSetOracle) remove(elem u8) {
	mut k := 0
	for i in 0 .. o.tags.len {
		if o.tags[i].elem != elem {
			o.tags[k] = o.tags[i]
			k++
		}
	}
	o.tags.trim(k)
}

fn (mut o OrSetOracle) merge(other &OrSetOracle) {
	cap_n := if o.tags.len + other.tags.len > 256 {
		o.tags.len + other.tags.len
	} else {
		256
	}
	mut next := []OrSetOracleTag{cap: cap_n}
	for t in o.tags {
		mut in_other := false
		for ot in other.tags {
			if ot.elem == t.elem && ot.rep == t.rep && ot.cnt == t.cnt {
				in_other = true
				break
			}
		}
		if in_other || !other.seen[int(t.rep) * 64 + int(t.cnt)] {
			next << t
		}
	}
	for ot in other.tags {
		if !o.seen[int(ot.rep) * 64 + int(ot.cnt)] {
			next << ot
		}
	}
	for i in 0 .. 256 {
		if other.seen[i] {
			o.seen[i] = true
		}
	}
	for r in 1 .. 4 {
		if other.next_cnt[r] > o.next_cnt[r] {
			o.next_cnt[r] = other.next_cnt[r]
		}
	}
	unsafe { o.tags.free() }
	o.tags = next
}

fn (o &OrSetOracle) contains(elem u8) bool {
	for t in o.tags {
		if t.elem == elem {
			return true
		}
	}
	return false
}

fn orset_oracle_step(mut s []&LawBox[OrSet], mut o []&LawBox[OrSetOracle], idx int, op u64, el_b u8, other_idx int) ! {
	el := [el_b]
	defer {
		unsafe { el.free() }
	}
	if op == 0 {
		_ = s[idx].v.add(el)!
		o[idx].v.add(u64(idx + 1), el_b)
	} else if op == 1 {
		_ = s[idx].v.remove(el)!
		o[idx].v.remove(el_b)
	} else {
		s[idx].v.merge(&s[other_idx].v)!
		if idx != other_idx {
			o[idx].v.merge(&o[other_idx].v)
		}
	}
}

fn test_laws_orset_aci_max_elements_1_and_oracle() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!

	// Concurrent add of same element at max_elements == 1 must converge cleanly!
	cfg1 := OrSetConfig{
		max_elements:      1
		max_tags:          4
		max_element_bytes: 8
		max_replicas:      4
		max_pending_dots:  8
		max_counter:       100
	}
	mut u1 := &LawBox[OrSet]{
		v: new_orset(r1, cfg1)!
	}
	mut u2 := &LawBox[OrSet]{
		v: new_orset(r2, cfg1)!
	}
	defer {
		u1.v.destroy()
		u2.v.destroy()
		unsafe {
			free(u1)
			free(u2)
		}
	}
	same_el := [u8(`k`)]
	defer {
		unsafe { same_el.free() }
	}
	_ = u1.v.add(same_el)!
	_ = u2.v.add(same_el)!
	u1.v.merge(&u2.v)!
	assert u1.v.len() == 1
	assert u1.v.contains(same_el)

	// Randomized 3-replica simulation vs independent add-wins reference oracle + ACI laws
	cfg := OrSetConfig{
		max_elements:      8
		max_tags:          64
		max_element_bytes: 8
		max_replicas:      4
		max_pending_dots:  32
		max_counter:       100
	}
	mut s := [
		&LawBox[OrSet]{
			v: new_orset(r1, cfg)!
		},
		&LawBox[OrSet]{
			v: new_orset(r2, cfg)!
		},
		&LawBox[OrSet]{
			v: new_orset(r3, cfg)!
		},
	]
	mut o := [
		&LawBox[OrSetOracle]{
			v: new_orset_oracle()
		},
		&LawBox[OrSetOracle]{
			v: new_orset_oracle()
		},
		&LawBox[OrSetOracle]{
			v: new_orset_oracle()
		},
	]
	defer {
		for i in 0 .. 3 {
			s[i].v.destroy()
			o[i].v.destroy()
			unsafe {
				free(s[i])
				free(o[i])
			}
		}
		unsafe {
			s.free()
			o.free()
		}
	}

	mut rng := Prng{
		state: 0xdeadbeefcafe1234
	}
	for _ in 0 .. 40 {
		idx := int(rng.next_range(3))
		op := rng.next_range(3)
		el_b := u8(`a`) + u8(rng.next_range(4))
		other_idx := int(rng.next_range(3))
		orset_oracle_step(mut s, mut o, idx, op, el_b, other_idx)!
		for eb in u8(`a`) .. u8(`d`) + 1 {
			probe := [eb]
			assert s[idx].v.contains(probe) == o[idx].v.contains(eb)
			unsafe { probe.free() }
		}
	}

	// ACI check on final states s[0], s[1], s[2]
	mut ab := &LawBox[OrSet]{
		v: s[0].v.clone()!
	}
	mut ba := &LawBox[OrSet]{
		v: s[1].v.clone()!
	}
	mut abc1 := &LawBox[OrSet]{
		v: s[0].v.clone()!
	}
	mut bc := &LawBox[OrSet]{
		v: s[1].v.clone()!
	}
	mut abc2 := &LawBox[OrSet]{
		v: s[0].v.clone()!
	}
	mut aa := &LawBox[OrSet]{
		v: s[0].v.clone()!
	}
	defer {
		ab.v.destroy()
		ba.v.destroy()
		abc1.v.destroy()
		bc.v.destroy()
		abc2.v.destroy()
		aa.v.destroy()
		unsafe {
			free(ab)
			free(ba)
			free(abc1)
			free(bc)
			free(abc2)
			free(aa)
		}
	}
	ab.v.merge(&s[1].v)!
	ba.v.merge(&s[0].v)!
	abc1.v.merge(&s[1].v)!
	abc1.v.merge(&s[2].v)!
	bc.v.merge(&s[2].v)!
	abc2.v.merge(&bc.v)!
	aa.v.merge(&s[0].v)!
	assert orset_equal(&ab.v, &ba.v)
	assert orset_equal(&abc1.v, &abc2.v)
	assert orset_equal(&aa.v, &s[0].v)
}

fn max_i64_join(a i64, b i64, _ voidptr) !i64 {
	return if a > b { a } else { b }
}

fn test_laws_mv_register_and_generic_replica_aci() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!
	mv_cfg := MvRegisterConfig{
		max_siblings:     8
		max_value_bytes:  32
		max_replicas:     4
		max_pending_dots: 16
		max_counter:      100
	}
	mut m1 := new_mv_register(mv_cfg)!
	mut m2 := new_mv_register(mv_cfg)!
	mut m3 := new_mv_register(mv_cfg)!
	v1 := [u8(`1`)]
	v2 := [u8(`2`)]
	v3 := [u8(`3`)]
	defer {
		unsafe {
			v1.free()
			v2.free()
			v3.free()
		}
	}
	_ = m1.set(r1, v1, law_ts(10, 0, 1)!)!
	_ = m2.set(r2, v2, law_ts(11, 0, 2)!)!
	_ = m3.set(r3, v3, law_ts(12, 0, 3)!)!

	mut mab := m1.clone()!
	mut mba := m2.clone()!
	mut mabc1 := m1.clone()!
	mut mbc := m2.clone()!
	mut mabc2 := m1.clone()!
	mut maa := m1.clone()!
	mab.merge(&m2)!
	mba.merge(&m1)!
	mabc1.merge(&m2)!
	mabc1.merge(&m3)!
	mbc.merge(&m3)!
	mabc2.merge(&mbc)!
	maa.merge(&m1)!
	assert mv_equal(&mab, &mba)
	assert mv_equal(&mabc1, &mabc2)
	assert mv_equal(&maa, &m1)

	m1.destroy()
	m2.destroy()
	m3.destroy()
	mab.destroy()
	mba.destroy()
	mabc1.destroy()
	mbc.destroy()
	mabc2.destroy()
	maa.destroy()

	vv_cfg := clock.VectorClockConfig{
		max_replicas: 4
		max_counter:  100
	}
	mut g1 := new_replica[i64](r1, 1, 10, vv_cfg, max_i64_join, unsafe { nil })!
	mut g2 := new_replica[i64](r2, 1, 42, vv_cfg, max_i64_join, unsafe { nil })!
	mut g3 := new_replica[i64](r3, 1, 25, vv_cfg, max_i64_join, unsafe { nil })!
	_ = g1.update(19)!
	g1.merge(&g2)!
	assert g1.state() == 42
	g1.merge(&g3)!
	assert g1.state() == 42
	g2.merge(&g3)!
	g2.merge(&g1)!
	assert g2.state() == 42
	g1.destroy()
	g2.destroy()
	g3.destroy()
}

fn test_laws_local_replica_delta_provenance_and_tombstone_gc_non_resurrection() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	cfg := law_lr_cfg(.gc_after_causal_stability)

	mut a := new_local_replica(r1, cfg)!
	mut b := new_local_replica(r2, cfg)!
	mut b_full := new_local_replica(r2, cfg)!
	defer {
		a.destroy()
		b.destroy()
		b_full.destroy()
	}
	assert a.guarantees_global_invariants() == false

	k1 := [u8(`k`), `1`]
	k2 := [u8(`k`), `2`]
	va := [u8(`v`), `a`]
	vb := [u8(`v`), `b`]
	vc := [u8(`v`), `c`]
	defer {
		unsafe {
			k1.free()
			k2.free()
			va.free()
			vb.free()
			vc.free()
		}
	}

	// Delta ChangeSet equivalence vs full merge
	_ = a.put(k1, va, law_ts(100, 0, 1)!)!
	_ = a.put(k2, vb, law_ts(101, 0, 1)!)!
	mut empty_vv := new_version_vector(clock.VectorClockConfig{ max_replicas: 8, max_counter: 10000 })!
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
	mut cs_dec := decode_changeset(cs_raw, ChangeSetLimits{
		max_entries:      32
		max_key_bytes:    64
		max_value_bytes:  256
		max_replicas:     8
		max_counter:      10000
		max_pending_dots: 32
		max_total_bytes:  4096
	})!
	defer {
		cs_dec.destroy()
	}

	_ = b.apply_changeset(&cs_dec)!
	_ = b_full.merge(&a)!
	mut mt_delta := b.build_merkle_tree()!
	mut mt_full := b_full.build_merkle_tree()!
	defer {
		mt_delta.destroy()
		mt_full.destroy()
	}
	assert mt_delta.root()!.equal(mt_full.root()!)

	// Stale full state & stale binary ChangeSet before tombstone GC
	mut stale_a := new_local_replica(r1, cfg)!
	defer {
		stale_a.destroy()
	}
	_ = stale_a.merge(&a)!
	mut stale_cs := stale_a.export_changeset_since(&empty_vv)!
	defer {
		stale_cs.destroy()
	}

	// Delete k1 on a, sync to b, then GC with valid stable_horizon
	_ = a.delete(k1, law_ts(200, 0, 1)!)!
	_ = b.merge(&a)!

	// Unsafe premature horizon fails closed
	mut unsafe_h := new_version_vector(clock.VectorClockConfig{ max_replicas: 8, max_counter: 10000 })!
	defer {
		unsafe_h.destroy()
	}
	unsafe_h.observe(clock.new_dot(r1, 999)!)!
	if _ := a.gc_tombstones(&unsafe_h) {
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}

	// Valid horizon reclaims 1 tombstone
	gc_rep := a.gc_tombstones(a.version_vector())!
	assert gc_rep.tombstones_reclaimed == 1
	assert a.key_count() == 1

	// Replaying stale full merge AND stale ChangeSet MUST NOT resurrect k1!
	_ = a.merge(&stale_a)!
	_ = a.apply_changeset(&stale_cs)!
	mut dst := []u8{len: 32, cap: 32}
	defer {
		unsafe { dst.free() }
	}
	_, found_k1 := a.get_value_copy_into(k1, mut dst)!
	assert found_k1 == false

	// Genuinely new concurrent dot on k1 from r2 DOES survive!
	_ = b.put(k1, vc, law_ts(250, 0, 2)!)!
	_ = a.merge(&b)!
	n_k1, found_new := a.get_value_copy_into(k1, mut dst)!
	assert found_new == true
	assert dst[..n_k1] == vc

	// Conflict provenance retention (concurrent writes on k3)
	k3 := [u8(`k`), `3`]
	defer {
		unsafe { k3.free() }
	}
	_ = a.put(k3, va, law_ts(290, 0, 1)!)!
	_ = b.put(k3, vc, law_ts(300, 0, 2)!)!
	_ = a.merge(&b)!
	assert a.has_conflict(k3)
	mut conf := a.conflict(k3)!
	defer {
		conf.destroy()
	}
	mut res := conf.resolve(ResolutionChoice{
		strategy:     .choose_branch
		branch_index: 1
		resolver:     r1
		resolved_at:  law_ts(310, 0, 1)!
		reason:       'law provenance check'
	})!
	defer {
		res.destroy()
	}
	a.apply_resolution(&res)!
	assert !a.has_conflict(k3)
	assert a.provenance_count() == 1
	prov := a.provenance_at(0)!
	assert prov.superseded_count() == 2
	assert prov.reason() == 'law provenance check'
}

fn test_laws_delta_changeset_converges_with_full_merge_on_concurrent_siblings() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	r3 := clock.new_replica_id(3)!
	cfg := law_lr_cfg(.gc_after_causal_stability)

	k := [u8(`k`), `s`]
	v1 := [u8(`v`), `1`]
	v2 := [u8(`v`), `2`]
	v3 := [u8(`v`), `3`]
	defer {
		unsafe {
			k.free()
			v1.free()
			v2.free()
			v3.free()
		}
	}

	// Repro A & Repro B law check: delta ChangeSet always converges to exact same Merkle root as full merge.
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
	_ = a.put(k, v1, law_ts(100, 0, 1)!)!
	_ = b.put(k, v2, law_ts(101, 0, 2)!)!
	_ = a.merge(&b)!

	mut empty_vv := new_version_vector(clock.VectorClockConfig{ max_replicas: 8, max_counter: 10000 })!
	defer {
		empty_vv.destroy()
	}
	mut cs := a.export_changeset_since(&empty_vv)!
	defer {
		cs.destroy()
	}
	_ = c_delta.apply_changeset(&cs)!
	_ = c_full.merge(&a)!

	// Now c_delta and c_full have {v1, v2}; b already has v2, and receives delta from a.
	mut cs_b := a.export_changeset_since(b.version_vector())!
	defer {
		cs_b.destroy()
	}
	mut b_full := new_local_replica(r2, cfg)!
	defer {
		b_full.destroy()
	}
	_ = b_full.merge(&b)!
	_ = b.apply_changeset(&cs_b)!
	_ = b_full.merge(&a)!

	mut mt_cd := c_delta.build_merkle_tree()!
	mut mt_cf := c_full.build_merkle_tree()!
	mut mt_bd := b.build_merkle_tree()!
	mut mt_bf := b_full.build_merkle_tree()!
	defer {
		mt_cd.destroy()
		mt_cf.destroy()
		mt_bd.destroy()
		mt_bf.destroy()
	}
	assert c_delta.has_conflict(k)
	assert b.has_conflict(k)
	assert mt_cd.root()!.equal(mt_cf.root()!)
	assert mt_bd.root()!.equal(mt_bf.root()!)

	// Post-GC sender -> stale pre-delete receiver fails closed with err_unsafe_gc_horizon,
	// while full merge cleanly deletes k and dominating peers can still delta-sync.
	mut stale := new_local_replica(r3, cfg)!
	defer {
		stale.destroy()
	}
	_ = stale.put(k, v3, law_ts(50, 0, 3)!)!
	_ = a.merge(&stale)!
	_ = a.delete(k, law_ts(200, 0, 1)!)!
	_ = b.merge(&a)!
	_ = a.gc_tombstones(a.version_vector())!
	if _ := a.export_changeset_since(stale.version_vector()) {
		assert false
	} else {
		assert errors.code_of(err) == err_unsafe_gc_horizon
		errors.destroy_error(err)
	}
	_ = stale.merge(&a)!
	mut dst := []u8{len: 32, cap: 32}
	defer {
		unsafe { dst.free() }
	}
	_, found_stale := stale.get_value_copy_into(k, mut dst)!
	assert found_stale == false
}

fn law_make_key(idx int) []u8 {
	return [u8(`k`), u8(`0` + (idx / 10)), u8(`0` + (idx % 10))]
}

fn law_make_val(tag u8, ver int) []u8 {
	return [tag, u8(`0` + ((ver / 10) % 10)), u8(`0` + (ver % 10))]
}

fn law_export_delta(src &LocalReplica, peer clock.ReplicaId, peer_vv &clock.VectorClock, use_vv bool) !PeerDeltaExport {
	if use_vv {
		return src.export_changeset_for_peer_since(peer, peer_vv)
	}
	return src.export_changeset_for_peer(peer)
}

fn law_gc_node(mut n LocalReplica, mut o LocalReplica) !int {
	mut hor := n.version_vector().clone()!
	defer {
		hor.destroy()
	}
	rep := n.gc_tombstones(&hor)!
	_ = o.gc_tombstones(&hor)!
	return rep.tombstones_reclaimed
}

fn law_snapshot_resync_peer(mut src LocalReplica, mut dst LocalReplica, dst_id clock.ReplicaId) ! {
	mut snap := src.pin_snapshot()!
	defer {
		snap.destroy()
	}
	mut stg := new_snapshot_staging(dst.snapshot_decode_limits(4096)!)!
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
	_ = dst.merge_staged_snapshot(&stg, dst.generation())!
	src.reset_delta_peer_with_vv(dst_id, snap.delta_seq(), snap.version_vector())!
}

fn law_assert_replica_equal(a &LocalReplica, b &LocalReplica, check_gc bool) ! {
	mut mt_a := a.build_merkle_tree()!
	mut mt_b := b.build_merkle_tree()!
	defer {
		mt_a.destroy()
		mt_b.destroy()
	}
	assert mt_a.root()!.equal(mt_b.root()!)
	assert a.version_vector().compare(b.version_vector())! == .equal
	if check_gc {
		assert a.has_gc_horizon() == b.has_gc_horizon()
		if a.has_gc_horizon() {
			assert a.gc_horizon().compare(b.gc_horizon())! == .equal
		}
	}
}

fn run_delta_mesh_oracle(mode ConflictMode, max_intervals int, seed u64) ! {
	cfg := LocalReplicaConfig{
		schema_version:      1
		domain_tag:          'law.delta.mesh.v1'
		conflict_mode:       mode
		tombstone_gc:        .gc_after_causal_stability
		provenance_overflow: .evict_oldest
		max_keys:            64
		max_replicas:        8
		max_counter:         10_000
		max_pending_dots:    64
		max_siblings:        8
		max_key_bytes:       32
		max_value_bytes:     64
		max_provenance:      16
	}
	dcfg := DeltaIntervalConfig{
		max_peers:       8
		max_intervals:   max_intervals
		max_key_bytes:   32
		overflow_policy: .evict_oldest
	}
	n_nodes := 4
	mut ids := []clock.ReplicaId{len: n_nodes, cap: n_nodes}
	mut nodes := []LocalReplica{len: n_nodes, cap: n_nodes}
	mut oracle_full := []LocalReplica{len: n_nodes, cap: n_nodes}
	defer {
		for i in 0 .. n_nodes {
			nodes[i].destroy()
			oracle_full[i].destroy()
		}
		unsafe {
			nodes.free()
			oracle_full.free()
			ids.free()
		}
	}
	for i in 0 .. n_nodes {
		ids[i] = clock.new_replica_id(u64(i + 1))!
		nodes[i] = new_local_replica(ids[i], cfg)!
		oracle_full[i] = new_local_replica(ids[i], cfg)!
		nodes[i].enable_delta_intervals(dcfg)!
	}
	for i in 0 .. n_nodes {
		for j in 0 .. n_nodes {
			if i != j {
				nodes[i].register_delta_peer(ids[j], 0)!
			}
		}
	}

	mut rng := seed
	mut ts_ns := u64(10_000)
	mut resync_triggered := 0
	mut gc_triggered := 0
	for step in 0 .. 180 {
		rng = (rng ^ (rng << 13)) ^ ((rng ^ (rng << 13)) >> 7)
		rng ^= rng << 17
		op := int(rng % 12)
		src := int((rng >> 8) % u64(n_nodes))
		dst := int((rng >> 12) % u64(n_nodes))
		key_id := int((rng >> 16) % 20)
		if step == 60 || step == 120 {
			// Deterministic periodic tombstone GC across nodes!
			for g_i in 0 .. n_nodes {
				reclaimed := law_gc_node(mut nodes[g_i], mut oracle_full[g_i])!
				if reclaimed > 0 {
					gc_triggered++
				}
			}
		} else if op < 5 {
			k := law_make_key(if op == 0 { key_id % 3 } else { key_id })
			v := law_make_val(u8(`a` + src), step)
			ts_ns++
			ts := law_ts(ts_ns, 0, u64(src + 1))!
			_ = nodes[src].put(k, v, ts)!
			_ = oracle_full[src].put(k, v, ts)!
			unsafe {
				k.free()
				v.free()
			}
		} else if op == 5 {
			k := law_make_key(key_id)
			ts_ns++
			ts := law_ts(ts_ns, 0, u64(src + 1))!
			_ = nodes[src].delete(k, ts)!
			_ = oracle_full[src].delete(k, ts)!
			unsafe { k.free() }
		} else if op == 6 && src != dst {
			// Full merge directly into a delta-tracked node!
			nsrc_ref := unsafe { &nodes[src] }
			osrc_ref := unsafe { &oracle_full[src] }
			_ = nodes[dst].merge(nsrc_ref)!
			_ = oracle_full[dst].merge(osrc_ref)!
			law_assert_replica_equal(unsafe { &nodes[dst] }, unsafe { &oracle_full[dst] },
				false)!
		} else if src != dst {
			// Per-peer delta sync with drops, duplicates, delayed ACKs, eviction/GC snapshot recovery!
			use_vv := (step % 2) == 1
			if mut exp := law_export_delta(unsafe { &nodes[src] }, ids[dst], nodes[dst].version_vector(),
				use_vv)
			{
				if op != 8 {
					_ = nodes[dst].apply_peer_delta(&exp)!
					if op == 9 {
						_ = nodes[dst].apply_peer_delta(&exp)!
					}
					osrc_ref := unsafe { &oracle_full[src] }
					_ = oracle_full[dst].merge(osrc_ref)!
					// Unconditional immediate per-delivery check against full-state merge oracle!
					law_assert_replica_equal(unsafe { &nodes[dst] }, unsafe { &oracle_full[dst] },
						false)!
					if op != 9 {
						nodes[src].ack_delta_peer_with_vv(ids[dst], exp.exported_seq(),
							exp.peer_incarnation(), nodes[dst].version_vector())!
						if exp.from_seq() > 0 {
							nodes[src].ack_delta_peer(ids[dst], exp.from_seq())!
						}
					}
				}
				exp.destroy()
			} else {
				code := errors.code_of(err)
				errors.destroy_error(err)
				assert code == err_interval_expired || code == err_unsafe_gc_horizon
				law_snapshot_resync_peer(mut nodes[src], mut nodes[dst], ids[dst])!
				osrc_ref := unsafe { &oracle_full[src] }
				_ = oracle_full[dst].merge(osrc_ref)!
				law_assert_replica_equal(unsafe { &nodes[dst] }, unsafe { &oracle_full[dst] },
					false)!
				resync_triggered++
			}
			if step % 15 == 0 {
				_ = nodes[src].compact_delta_intervals()!
			}
		}
	}

	// Final anti-entropy drain across all pairs so every replica converges completely!
	for _ in 0 .. 2 {
		for i in 0 .. n_nodes {
			for j in 0 .. n_nodes {
				if i == j {
					continue
				}
				if mut exp := nodes[i].export_changeset_for_peer_since(ids[j], nodes[j].version_vector()) {
					_ = nodes[j].apply_peer_delta(&exp)!
					nodes[i].ack_delta_peer_with_vv(ids[j], exp.exported_seq(), exp.peer_incarnation(),
						nodes[j].version_vector())!
					exp.destroy()
				} else {
					code := errors.code_of(err)
					errors.destroy_error(err)
					assert code == err_interval_expired || code == err_unsafe_gc_horizon
					law_snapshot_resync_peer(mut nodes[i], mut nodes[j], ids[j])!
					resync_triggered++
				}
				of_ref := unsafe { &oracle_full[i] }
				_ = oracle_full[j].merge(of_ref)!
			}
		}
	}

	// Every node in delta-interval mesh must match full-state oracle bit-for-bit (Merkle root & VV)!
	for i in 0 .. n_nodes {
		law_assert_replica_equal(unsafe { &nodes[i] }, unsafe { &oracle_full[0] }, false)!
		_ = nodes[i].compact_delta_intervals()!
		assert nodes[i].delta_interval_stats()!.retained_keys == 0
	}
	if max_intervals < 12 {
		assert resync_triggered > 0
	}
	assert gc_triggered > 0
}

// Differential oracle law test: 4-replica mesh under packet loss, duplicates, delayed/stale
// ACKs, hot-key overwrites, conflicts, deletes, full merges, compaction, eviction, and
// GC + PinnedSnapshot recovery in BOTH .multi_value_explicit and .lww_hybrid_clock modes.
fn test_law_delta_interval_differential_oracle_mesh() ! {
	run_delta_mesh_oracle(.multi_value_explicit, 64, u64(0x5eed_cafe_1234_5678))!
	run_delta_mesh_oracle(.multi_value_explicit, 8, u64(0xdead_beef_8765_4321))!
	run_delta_mesh_oracle(.lww_hybrid_clock, 16, u64(0xcafe_babe_0123_4567))!
}
