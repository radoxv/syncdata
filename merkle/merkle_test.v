module merkle

import base.context as bctx
import base.errors
import os
import security.primitives
import storage.journal
import storage.pages

fn mk_tree_cfg(schema u32, domain string, max_entries int) MerkleTreeConfig {
	return MerkleTreeConfig{
		schema_version:  schema
		domain_tag:      domain
		max_entries:     max_entries
		max_key_bytes:   128
		max_value_bytes: 256
	}
}

fn mk_cj_cfg(schema u32, max_delta int, dur pages.DurabilityMode) ChangeJournalConfig {
	return ChangeJournalConfig{
		schema_version:    schema
		max_key_bytes:     128
		max_value_bytes:   256
		max_delta_records: max_delta
		journal:           journal.JournalConfig{
			durability:       dur
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  65536
		}
	}
}

@[heap]
struct TreeBox {
mut:
	t MerkleTree
}

@[heap]
struct SnapDigestBox {
mut:
	s SnapshotDigest
}

fn run_canonical_sha256_vectors() ! {
	// Independent empty root vector: SHA-256(0x00 || u32_le(1) || u32_le(3) || "d.1")
	t_val := new_merkle_tree(mk_tree_cfg(1, 'd.1', 16))!
	mut tb := &TreeBox{
		t: t_val
	}
	defer {
		tb.t.destroy()
		unsafe { free(tb) }
	}
	r0 := tb.t.root()!
	empty_raw := [u8(0x00), 1, 0, 0, 0, 3, 0, 0, 0, `d`, `.`, `1`]
	exp0 := primitives.sha256(empty_raw)
	unsafe { empty_raw.free() }
	assert r0.as_inspect_digest().equal(exp0)

	// Independent 1-leaf vector: SHA-256(0x01 || u32_le(1) || u32_le(3) || "d.1" || u32_le(1) || "a" || u32_le(2) || "v1")
	ka := [u8(`a`)]
	va := [u8(`v`), `1`]
	defer {
		unsafe {
			ka.free()
			va.free()
		}
	}
	tb.t.put(ka, va)!
	r1 := tb.t.root()!
	leaf_a_raw := [u8(0x01), 1, 0, 0, 0, 3, 0, 0, 0, `d`, `.`, `1`, 1, 0, 0, 0, `a`, 2, 0, 0, 0,
		`v`, `1`]
	exp1 := primitives.sha256(leaf_a_raw)
	unsafe { leaf_a_raw.free() }
	assert r1.as_inspect_digest().equal(exp1)

	// Independent 2-leaf vector: insert "b" -> "v2" and verify internal node digest
	kb := [u8(`b`)]
	vb := [u8(`v`), `2`]
	defer {
		unsafe {
			kb.free()
			vb.free()
		}
	}
	tb.t.put(kb, vb)!
	r2 := tb.t.root()!
	leaf_b_raw := [u8(0x01), 1, 0, 0, 0, 3, 0, 0, 0, `d`, `.`, `1`, 1, 0, 0, 0, `b`, 2, 0, 0, 0,
		`v`, `2`]
	exp_b := primitives.sha256(leaf_b_raw)
	unsafe { leaf_b_raw.free() }

	kha := routing_key_hash(ka)
	khb := routing_key_hash(kb)
	diff_bit := first_diff_bit(kha, khb)
	assert diff_bit >= 0 && diff_bit < 256
	a_is_left := digest_bit(kha, u16(diff_bit)) == 0
	left_b := if a_is_left { exp1.bytes() } else { exp_b.bytes() }
	right_b := if a_is_left { exp_b.bytes() } else { exp1.bytes() }

	mut int_raw := []u8{len: 14 + 64, cap: 14 + 64}
	int_raw[0] = 0x02
	int_raw[1] = 1
	int_raw[5] = 3
	int_raw[9] = `d`
	int_raw[10] = `.`
	int_raw[11] = `1`
	int_raw[12] = u8(diff_bit & 0xff)
	int_raw[13] = u8((diff_bit >> 8) & 0xff)
	for i in 0 .. 32 {
		int_raw[14 + i] = left_b[i]
		int_raw[14 + 32 + i] = right_b[i]
	}
	exp2 := primitives.sha256(int_raw)
	unsafe { int_raw.free() }
	assert r2.as_inspect_digest().equal(exp2)

	// Remove collapses 2-leaf -> 1-leaf -> empty root
	removed_b := tb.t.remove(kb)!
	assert removed_b
	r1_after := tb.t.root()!
	assert r1_after.equal(r1)

	removed_a := tb.t.remove(ka)!
	assert removed_a
	r0_after := tb.t.root()!
	assert r0_after.equal(r0)
}

fn test_merkle_canonical_sha256_vectors() {
	run_canonical_sha256_vectors() or {
		errors.destroy_error(err)
		assert false
	}
}

fn test_merkle_routing_hash_collision_rejected_atomically() {
	mut t := new_merkle_tree(mk_tree_cfg(1, 'col.v1', 8)) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		t.destroy()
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
	kh := routing_key_hash(k1)
	t.put_with_hash(k1, v1, kh) or {
		errors.destroy_error(err)
		assert false
		return
	}
	r_before := t.root() or {
		errors.destroy_error(err)
		assert false
		return
	}
	if _ := t.put_with_hash(k2, v2, kh) {
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_record
		errors.destroy_error(err)
	}
	assert t.len() == 1
	r_after := t.root() or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert r_before.equal(r_after)
}

fn run_key_at_get_copy_hex_and_snapshot_matches() ! {
	t_val := new_merkle_tree(mk_tree_cfg(2, 'lex.v1', 4))!
	mut tb := &TreeBox{
		t: t_val
	}
	defer {
		tb.t.destroy()
		unsafe { free(tb) }
	}
	k_ff := [u8(0xff)]
	k_01 := [u8(0x01)]
	k_80 := [u8(0x80)]
	val := [u8(1), 2, 3, 4]
	defer {
		unsafe {
			k_ff.free()
			k_01.free()
			k_80.free()
			val.free()
		}
	}
	tb.t.put(k_ff, val)!
	tb.t.put(k_80, val)!
	tb.t.put(k_01, val)!
	// Unsigned lexicographical order: 0x01 < 0x80 < 0xff
	a0 := tb.t.key_at(0)!
	a1 := tb.t.key_at(1)!
	a2 := tb.t.key_at(2)!
	assert a0[0] == 0x01 && a1[0] == 0x80 && a2[0] == 0xff

	mut small_dst := []u8{len: 2, init: u8(0xaa)}
	defer {
		unsafe { small_dst.free() }
	}
	if _, _ := tb.t.get_copy_into(k_01, mut small_dst) {
		assert false
	} else {
		assert errors.code_of(err) == err_buffer_too_small
		assert small_dst[0] == 0xaa
		errors.destroy_error(err)
	}
	mut ok_dst := []u8{len: 8}
	defer {
		unsafe { ok_dst.free() }
	}
	n, found := tb.t.get_copy_into(k_80, mut ok_dst)!
	assert found && n == 4 && ok_dst[3] == 4

	r := tb.t.root()!
	mut hex_dst := []u8{len: 64}
	defer {
		unsafe { hex_dst.free() }
	}
	hn := r.hex_into(mut hex_dst)!
	assert hn == 64

	mut s1 := tb.t.snapshot_digest()!
	s2_val := tb.t.snapshot_digest()!
	mut s2b := &SnapDigestBox{
		s: s2_val
	}
	defer {
		s1.destroy()
		s2b.s.destroy()
		unsafe { free(s2b) }
	}
	matched := s1.matches(&s2b.s)!
	assert matched
}

fn test_merkle_key_at_get_copy_hex_and_snapshot_matches() {
	run_key_at_get_copy_hex_and_snapshot_matches() or {
		errors.destroy_error(err)
		assert false
	}
}

fn test_change_journal_file_backed_and_reopen() {
	tmp := os.temp_dir()
	path := '${tmp}/syncdata_cj_test_${os.getpid()}.jnl'
	unsafe { tmp.free() }
	if os.exists(path) {
		os.rm(path) or { errors.destroy_error(err) }
	}
	cfg := mk_cj_cfg(1, 8, .buffered_write)
	mut cj := open_change_journal_file(path, cfg) or {
		errors.destroy_error(err)
		unsafe { path.free() }
		assert false
		return
	}
	k1 := [u8(`f`), `1`]
	v1 := [u8(`v`), `1`]
	k2 := [u8(`f`), `2`]
	v2 := [u8(`v`), `2`]
	c1 := cj.append_put(k1, v1) or {
		errors.destroy_error(err)
		cj.destroy()
		os.rm(path) or { errors.destroy_error(err) }
		unsafe { path.free() }
		assert false
		return
	}
	c2 := cj.append_put(k2, v2) or {
		errors.destroy_error(err)
		cj.destroy()
		os.rm(path) or { errors.destroy_error(err) }
		unsafe { path.free() }
		assert false
		return
	}
	unsafe {
		k1.free()
		v1.free()
		k2.free()
		v2.free()
	}
	cj.sync() or {
		errors.destroy_error(err)
		cj.destroy()
		os.rm(path) or { errors.destroy_error(err) }
		unsafe { path.free() }
		assert false
		return
	}
	assert c1.seq == 1 && c2.seq == 2
	cj.close() or {
		errors.destroy_error(err)
		cj.destroy()
		os.rm(path) or { errors.destroy_error(err) }
		unsafe { path.free() }
		assert false
		return
	}
	cj.destroy()

	mut cj2 := open_change_journal_file(path, cfg) or {
		errors.destroy_error(err)
		os.rm(path) or { errors.destroy_error(err) }
		unsafe { path.free() }
		assert false
		return
	}
	assert cj2.last_seq() == 2
	ctx := bctx.background()
	mut delta := cj2.since(&ctx, cj2.cursor_at_start(), 10) or {
		errors.destroy_error(err)
		cj2.destroy()
		os.rm(path) or { errors.destroy_error(err) }
		unsafe { path.free() }
		assert false
		return
	}
	assert delta.len() == 2
	delta.destroy()
	cj2.destroy()
	os.rm(path) or { errors.destroy_error(err) }
	unsafe { path.free() }
}

@[heap]
struct CjHolder {
mut:
	cj ChangeJournal
}

fn cj_worker(mut holder CjHolder, worker_id u8) {
	ctx := bctx.background()
	for i in 0 .. 10 {
		k := [u8(`w`), worker_id, u8(`0` + i)]
		v := [u8(`v`), u8(`0` + i)]
		if _ := holder.cj.append_put(k, v) {
		} else {
			errors.destroy_error(err)
		}
		unsafe {
			k.free()
			v.free()
		}
		cur := holder.cj.cursor_at_start()
		if mut d := holder.cj.since(&ctx, cur, 4) {
			d.destroy()
		} else {
			errors.destroy_error(err)
		}
	}
}

fn test_change_journal_concurrent_tsan() {
	cfg := mk_cj_cfg(1, 16, .memory_only)
	cj := open_change_journal_memory(cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut holder := &CjHolder{
		cj: cj
	}
	t1 := spawn cj_worker(mut holder, u8(`A`))
	t2 := spawn cj_worker(mut holder, u8(`B`))
	t1.wait()
	t2.wait()
	assert holder.cj.last_seq() == 20
	holder.cj.destroy()
	unsafe { free(holder) }
}

fn run_interrupted_compaction_recovers_on_reopen() ! {
	cfg := mk_cj_cfg(1, 8, .memory_only)
	mut cj := open_change_journal_memory(cfg)!
	defer {
		cj.destroy()
	}
	for i in 0 .. 4 {
		k := [u8(`i`), u8(`0` + i)]
		v := [u8(`v`), u8(`0` + i)]
		_ = cj.append_put(k, v) or {
			unsafe {
				k.free()
				v.free()
			}
			return err
		}
		unsafe {
			k.free()
			v.free()
		}
	}
	mut mt := new_merkle_tree(mk_tree_cfg(1, 'cj.interrupt.v1', 16))!
	defer {
		mt.destroy()
	}
	snap_root := mt.root()!
	// Persist SCS1 snapshot metadata at seq=2 without running compact_before(3).
	mut meta := encode_compaction_meta(1, 2, snap_root)
	mut snap := cj.st.inner.snapshot(meta) or {
		unsafe { meta.free() }
		return map_journal_err(err)
	}
	snap.destroy()
	unsafe { meta.free() }

	raw_sz := int(cj.size_bytes())
	mut raw := []u8{len: raw_sz, cap: raw_sz}
	defer {
		unsafe { raw.free() }
	}
	_ = cj.copy_raw_bytes_into(mut raw)!

	mut reopened := open_change_journal_memory_from_bytes(raw, cfg)!
	defer {
		reopened.destroy()
	}
	assert reopened.compacted_through_seq() == 2

	ctx := bctx.background()
	c0 := ChangeCursor{
		journal_id:     reopened.id()
		seq:            0
		schema_version: 1
	}
	if mut expired_d := reopened.since(&ctx, c0, 10) {
		expired_d.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_cursor_expired
		errors.destroy_error(err)
	}

	c2 := ChangeCursor{
		journal_id:     reopened.id()
		seq:            2
		schema_version: 1
	}
	mut delta := reopened.since(&ctx, c2, 10)!
	defer {
		delta.destroy()
	}
	assert delta.len() == 2
	r3 := delta.at(0)!
	r4 := delta.at(1)!
	assert r3.seq == 3 && r3.key.len == 2 && r3.key[0] == `i` && r3.key[1] == `2`
	assert r4.seq == 4 && r4.key.len == 2 && r4.key[0] == `i` && r4.key[1] == `3`
}

fn test_change_journal_interrupted_compaction_recovers_on_reopen() {
	run_interrupted_compaction_recovers_on_reopen() or {
		errors.destroy_error(err)
		assert false
	}
}

fn run_forged_compaction_gap_rejected() ! {
	cfg := mk_cj_cfg(1, 8, .memory_only)
	mut cj := open_change_journal_memory(cfg)!
	defer {
		cj.destroy()
	}
	for i in 0 .. 4 {
		k := [u8(`g`), u8(`0` + i)]
		v := [u8(`v`), u8(`0` + i)]
		_ = cj.append_put(k, v) or {
			unsafe {
				k.free()
				v.free()
			}
			return err
		}
		unsafe {
			k.free()
			v.free()
		}
	}
	mut mt := new_merkle_tree(mk_tree_cfg(1, 'cj.gap.v1', 16))!
	defer {
		mt.destroy()
	}
	snap_root := mt.root()!
	// Snapshot at seq=3 and compact_before(4) (first_seq becomes 4), then write latest snapshot claiming meta_seq=2.
	mut meta3 := encode_compaction_meta(1, 3, snap_root)
	mut snap3 := cj.st.inner.snapshot(meta3) or {
		unsafe { meta3.free() }
		return map_journal_err(err)
	}
	snap3.destroy()
	unsafe { meta3.free() }
	_ = cj.st.inner.compact_before(4) or { return map_journal_err(err) }
	mut meta := encode_compaction_meta(1, 2, snap_root)
	mut snap := cj.st.inner.snapshot(meta) or {
		unsafe { meta.free() }
		return map_journal_err(err)
	}
	snap.destroy()
	unsafe { meta.free() }

	raw_sz := int(cj.size_bytes())
	mut raw := []u8{len: raw_sz, cap: raw_sz}
	defer {
		unsafe { raw.free() }
	}
	_ = cj.copy_raw_bytes_into(mut raw)!

	if mut reopened := open_change_journal_memory_from_bytes(raw, cfg) {
		reopened.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_record
		errors.destroy_error(err)
	}
}

fn test_change_journal_forged_compaction_gap_rejected() {
	run_forged_compaction_gap_rejected() or {
		errors.destroy_error(err)
		assert false
	}
}

fn make_test_kv(prefix u8, idx int) ([]u8, []u8) {
	mut k := []u8{len: 6, cap: 6}
	k[0] = prefix
	k[1] = `-`
	k[2] = u8(`0` + ((idx / 1000) % 10))
	k[3] = u8(`0` + ((idx / 100) % 10))
	k[4] = u8(`0` + ((idx / 10) % 10))
	k[5] = u8(`0` + (idx % 10))
	mut v := []u8{len: 8, cap: 8}
	v[0] = `v`
	v[1] = `-`
	v[2] = prefix
	v[3] = `-`
	v[4] = u8(`0` + ((idx / 1000) % 10))
	v[5] = u8(`0` + ((idx / 100) % 10))
	v[6] = u8(`0` + ((idx / 10) % 10))
	v[7] = u8(`0` + (idx % 10))
	return k, v
}

fn seq_remove_helper(mut t MerkleTree, key []u8) ! {
	_ = t.remove(key)!
}

@[heap]
struct ProofBox {
mut:
	p InclusionProof
}

fn verify_batch_key_proof(t &MerkleTree, root MerkleDigest, domain string, k []u8, v []u8) ! {
	pr_val := t.prove(k)!
	mut pb := &ProofBox{
		p: pr_val
	}
	defer {
		pb.p.destroy()
		unsafe { free(pb) }
	}
	verify_inclusion_proof(root, 1, domain, k, v, &pb.p)!
}

fn run_merkle_batch_dirty_ancestors_vs_oracle() ! {
	cfg := mk_tree_cfg(1, 'batch.oracle.v1', 256)
	t_batch_val := new_merkle_tree(cfg)!
	mut tb_batch := &TreeBox{
		t: t_batch_val
	}
	defer {
		tb_batch.t.destroy()
		unsafe { free(tb_batch) }
	}
	t_seq_val := new_merkle_tree(cfg)!
	mut tb_seq := &TreeBox{
		t: t_seq_val
	}
	defer {
		tb_seq.t.destroy()
		unsafe { free(tb_seq) }
	}
	t_rebuild_val := new_merkle_tree(cfg)!
	mut tb_rebuild := &TreeBox{
		t: t_rebuild_val
	}
	defer {
		tb_rebuild.t.destroy()
		unsafe { free(tb_rebuild) }
	}

	// Empty batch on initialized tree is a valid no-op.
	r_empty := tb_batch.t.root()!
	rep0 := tb_batch.t.apply_batch([]MerkleBatchOp{})!
	assert rep0.ops_applied == 0 && rep0.nodes_rehashed == 0
	assert tb_batch.t.root()!.equal(r_empty)

	// Seed 128 initial entries via put_batch and verify bit-exact parity with sequential put.
	mut seed_keys := [][]u8{len: 128, cap: 128}
	mut seed_vals := [][]u8{len: 128, cap: 128}
	mut put_items := []BatchPutItem{len: 128, cap: 128}
	for i in 0 .. 128 {
		k, v := make_test_kv(`k`, i)
		seed_keys[i] = k
		seed_vals[i] = v
		put_items[i] = BatchPutItem{
			key:   seed_keys[i]
			value: seed_vals[i]
		}
		tb_seq.t.put(seed_keys[i], seed_vals[i])!
	}
	defer {
		for i in 0 .. 128 {
			unsafe {
				seed_keys[i].free()
				seed_vals[i].free()
			}
		}
		seed_keys.clear()
		seed_vals.clear()
		unsafe {
			seed_keys.free()
			seed_vals.free()
			put_items.free()
		}
	}
	seed_rep := tb_batch.t.put_batch(put_items)!
	assert seed_rep.ops_applied == 128 && seed_rep.leaves_inserted == 128
	assert tb_batch.t.len() == 128
	assert tb_batch.t.root()!.equal(tb_seq.t.root()!)
	// Single-pass bottom-up hashing computes 128 leaves + 127 internal nodes = 255 hashes
	// (strictly less than sequential per-leaf ancestor recomputation).
	assert seed_rep.nodes_rehashed == 255

	// Mixed batch exercising:
	// - updates, removals, node-index reuse (remove followed by new inserts),
	// - repeated keys within the same batch (put -> put -> remove -> put, and put -> remove),
	// - borrowed views from t_batch.get_view() and t_batch.key_at() replaced/removed in the same batch!
	borrowed_val := tb_batch.t.get_view(seed_keys[1]) or {
		return errors.new_literal(err_not_found, .not_found, 'missing seed key 1')
	}
	borrowed_key := tb_batch.t.key_at(0)!
	k_reuse_a, v_reuse_a := make_test_kv(`n`, 1)
	k_reuse_b, v_reuse_b := make_test_kv(`n`, 2)
	k_ephem, v_ephem := make_test_kv(`e`, 9)
	k_borrow_dst, v_borrow_unused := make_test_kv(`b`, 1)
	v_new1 := [u8(`x`), `1`, `1`]
	v_new2 := [u8(`x`), `2`, `2`]
	v_new3 := [u8(`x`), `3`, `3`]
	defer {
		unsafe {
			k_reuse_a.free()
			v_reuse_a.free()
			k_reuse_b.free()
			v_reuse_b.free()
			k_ephem.free()
			v_ephem.free()
			k_borrow_dst.free()
			v_borrow_unused.free()
			v_new1.free()
			v_new2.free()
			v_new3.free()
		}
	}

	mut ops := []MerkleBatchOp{len: 14, cap: 14}
	defer {
		unsafe { ops.free() }
	}
	ops[0] = MerkleBatchOp{
		kind: .remove
		key:  seed_keys[1]
	}
	ops[1] = MerkleBatchOp{
		kind:  .put
		key:   k_borrow_dst
		value: borrowed_val // borrowed from seed_keys[1], removed at ops[0]!
	}
	ops[2] = MerkleBatchOp{
		kind: .remove
		key:  borrowed_key // borrowed from key_at(0)
	}
	ops[3] = MerkleBatchOp{
		kind:  .put
		key:   k_reuse_a
		value: v_reuse_a
	}
	ops[4] = MerkleBatchOp{
		kind:  .put
		key:   k_reuse_b
		value: v_reuse_b
	}
	ops[5] = MerkleBatchOp{
		kind:  .put
		key:   seed_keys[5]
		value: v_new1
	}
	ops[6] = MerkleBatchOp{
		kind:  .put
		key:   seed_keys[5]
		value: v_new2
	}
	ops[7] = MerkleBatchOp{
		kind: .remove
		key:  seed_keys[5]
	}
	ops[8] = MerkleBatchOp{
		kind:  .put
		key:   seed_keys[5]
		value: v_new3
	}
	ops[9] = MerkleBatchOp{
		kind:  .put
		key:   k_ephem
		value: v_ephem
	}
	ops[10] = MerkleBatchOp{
		kind: .remove
		key:  k_ephem
	}
	ops[11] = MerkleBatchOp{
		kind: .remove
		key:  seed_keys[10]
	}
	ops[12] = MerkleBatchOp{
		kind: .remove
		key:  seed_keys[11]
	}
	ops[13] = MerkleBatchOp{
		kind: .remove
		key:  k_ephem // removing absent key is a no-op
	}

	// Execute same exact sequence on tb_seq (using cloned safe copies of borrowed inputs).
	borrowed_val_copy := clone_u8_slice(borrowed_val)
	borrowed_key_copy := clone_u8_slice(borrowed_key)
	defer {
		unsafe {
			borrowed_val_copy.free()
			borrowed_key_copy.free()
		}
	}
	seq_remove_helper(mut tb_seq.t, seed_keys[1])!
	tb_seq.t.put(k_borrow_dst, borrowed_val_copy)!
	seq_remove_helper(mut tb_seq.t, borrowed_key_copy)!
	tb_seq.t.put(k_reuse_a, v_reuse_a)!
	tb_seq.t.put(k_reuse_b, v_reuse_b)!
	tb_seq.t.put(seed_keys[5], v_new1)!
	tb_seq.t.put(seed_keys[5], v_new2)!
	seq_remove_helper(mut tb_seq.t, seed_keys[5])!
	tb_seq.t.put(seed_keys[5], v_new3)!
	tb_seq.t.put(k_ephem, v_ephem)!
	seq_remove_helper(mut tb_seq.t, k_ephem)!
	seq_remove_helper(mut tb_seq.t, seed_keys[10])!
	seq_remove_helper(mut tb_seq.t, seed_keys[11])!
	seq_remove_helper(mut tb_seq.t, k_ephem)!

	mix_rep := tb_batch.t.apply_batch(ops)!
	assert mix_rep.ops_applied == 14
	assert tb_batch.t.len() == tb_seq.t.len()

	// Independent full-rebuild oracle from tb_seq's final keys/values.
	for i in 0 .. tb_seq.t.len() {
		k := tb_seq.t.key_at(i)!
		v := tb_seq.t.get_view(k) or {
			return errors.new_literal(err_not_found, .not_found, 'oracle key missing')
		}
		tb_rebuild.t.put(k, v)!
	}
	root_batch := tb_batch.t.root()!
	root_seq := tb_seq.t.root()!
	root_rebuild := tb_rebuild.t.root()!
	assert root_batch.equal(root_seq)
	assert root_batch.equal(root_rebuild)

	// Verify inclusion proofs bit-for-bit on surviving keys against fresh rebuild root.
	for i in 0 .. tb_batch.t.len() {
		k := tb_batch.t.key_at(i)!
		v := tb_batch.t.get_view(k) or {
			return errors.new_literal(err_not_found, .not_found, 'batch key missing')
		}
		verify_batch_key_proof(&tb_batch.t, root_rebuild, 'batch.oracle.v1', k, v)!
	}
}

fn test_merkle_batch_dirty_ancestors_vs_oracle() {
	run_merkle_batch_dirty_ancestors_vs_oracle() or {
		errors.destroy_error(err)
		assert false
	}
}

fn run_merkle_batch_strict_error_atomicity() ! {
	// Zero-value tree rejected fail-closed.
	mut zt := MerkleTree{}
	if _ := zt.apply_batch([]MerkleBatchOp{}) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}
	if _ := zt.put_batch([]BatchPutItem{}) {
		assert false
	} else {
		assert errors.code_of(err) == err_uninitialized
		errors.destroy_error(err)
	}

	cfg := MerkleTreeConfig{
		schema_version:  1
		domain_tag:      'batch.atomic.v1'
		max_entries:     5
		max_key_bytes:   16
		max_value_bytes: 8
	}
	mut t := new_merkle_tree(cfg)!
	defer {
		t.destroy()
	}
	k0, v0 := make_test_kv(`a`, 0)
	k1, v1 := make_test_kv(`a`, 1)
	k2, v2 := make_test_kv(`a`, 2)
	k3, v3 := make_test_kv(`a`, 3)
	k4, v4 := make_test_kv(`a`, 4)
	k5, v5 := make_test_kv(`a`, 5)
	v_big := [u8(`0`), `1`, `2`, `3`, `4`, `5`, `6`, `7`, `8`]
	defer {
		unsafe {
			k0.free()
			v0.free()
			k1.free()
			v1.free()
			k2.free()
			v2.free()
			k3.free()
			v3.free()
			k4.free()
			v4.free()
			k5.free()
			v5.free()
			v_big.free()
		}
	}
	t.put(k0, v0)!
	t.put(k1, v1)!
	t.put(k2, v2)!
	t.put(k3, v3)!
	root_before := t.root()!
	assert t.len() == 4

	// 1. Transitory max_entries overflow: put(k4) -> 5, put(k5) -> 6 > 5 (FAIL!), remove(k0) -> 5.
	// Final cardinality would be 5, yet sequential execution fails at step 1!
	mut trans_ops := []MerkleBatchOp{len: 3, cap: 3}
	trans_ops[0] = MerkleBatchOp{
		kind:  .put
		key:   k4
		value: v4
	}
	trans_ops[1] = MerkleBatchOp{
		kind:  .put
		key:   k5
		value: v5
	}
	trans_ops[2] = MerkleBatchOp{
		kind: .remove
		key:  k0
	}
	defer {
		unsafe { trans_ops.free() }
	}
	if _ := t.apply_batch(trans_ops) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert t.len() == 4
	assert t.root()!.equal(root_before)
	assert !t.contains(k4) && !t.contains(k5) && t.contains(k0)

	// 2. Unset op kind at index 1 leaves tree 100% untouched.
	mut bad_kind := []MerkleBatchOp{len: 2, cap: 2}
	bad_kind[0] = MerkleBatchOp{
		kind:  .put
		key:   k4
		value: v4
	}
	bad_kind[1] = MerkleBatchOp{
		kind:  .unset
		key:   k1
		value: v1
	}
	defer {
		unsafe { bad_kind.free() }
	}
	if _ := t.apply_batch(bad_kind) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	assert t.len() == 4 && t.root()!.equal(root_before)

	// 3. Oversized value at index 1 leaves tree 100% untouched.
	mut bad_val := []MerkleBatchOp{len: 2, cap: 2}
	bad_val[0] = MerkleBatchOp{
		kind: .remove
		key:  k0
	}
	bad_val[1] = MerkleBatchOp{
		kind:  .put
		key:   k1
		value: v_big
	}
	defer {
		unsafe { bad_val.free() }
	}
	if _ := t.apply_batch(bad_val) {
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}
	assert t.len() == 4 && t.root()!.equal(root_before)

	// 4. Remove with non-empty value rejected atomically.
	mut bad_rem := []MerkleBatchOp{len: 1, cap: 1}
	bad_rem[0] = MerkleBatchOp{
		kind:  .remove
		key:   k0
		value: v0
	}
	defer {
		unsafe { bad_rem.free() }
	}
	if _ := t.apply_batch(bad_rem) {
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_input
		errors.destroy_error(err)
	}
	assert t.len() == 4 && t.root()!.equal(root_before)
}

fn test_merkle_batch_strict_error_atomicity() {
	run_merkle_batch_strict_error_atomicity() or {
		errors.destroy_error(err)
		assert false
	}
}

fn verify_wire_subtree_matches_diff(ta &MerkleTree, tb &MerkleTree, max_depth int, max_nodes int) !int {
	lim := SubtreeLimits{
		max_depth:       max_depth
		max_nodes:       max_nodes
		max_key_bytes:   128
		max_total_bytes: 65536
	}
	mut queue := []SubtreePrefix{cap: 16}
	queue << root_subtree_prefix()
	defer {
		if queue.cap > 0 {
			unsafe { queue.free() }
		}
	}
	mut only_l := [][]u8{cap: 16}
	mut only_r := [][]u8{cap: 16}
	mut mods := [][]u8{cap: 16}
	defer {
		for i in 0 .. only_l.len {
			unsafe { only_l[i].free() }
		}
		only_l.clear()
		unsafe { only_l.free() }
		for i in 0 .. only_r.len {
			unsafe { only_r[i].free() }
		}
		only_r.clear()
		unsafe { only_r.free() }
		for i in 0 .. mods.len {
			unsafe { mods[i].free() }
		}
		mods.clear()
		unsafe { mods.free() }
	}
	mut skipped_total := 0
	mut head := 0
	for head < queue.len {
		pfx := queue[head]
		head++
		mut snap := tb.export_subtree(pfx, lim)!
		sz := snap.encoded_size()
		mut wire := []u8{len: sz, cap: sz}
		written := snap.encode_into(mut wire) or {
			snap.destroy()
			unsafe { wire.free() }
			return err
		}
		assert written == sz
		snap.destroy()

		mut dec := decode_subtree_snapshot(wire, lim) or {
			unsafe { wire.free() }
			return err
		}
		unsafe { wire.free() }
		mut sdiff := ta.diff_subtree(&dec) or {
			dec.destroy()
			return err
		}
		dec.destroy()
		skipped_total += sdiff.subtrees_skipped()
		for i in 0 .. sdiff.only_in_local_count() {
			push_owned_bytes(mut only_l, clone_u8_slice(sdiff.only_in_local_at(i)!))
		}
		for i in 0 .. sdiff.only_in_remote_count() {
			push_owned_bytes(mut only_r, clone_u8_slice(sdiff.only_in_remote_at(i)!))
		}
		for i in 0 .. sdiff.modified_count() {
			push_owned_bytes(mut mods, clone_u8_slice(sdiff.modified_at(i)!))
		}
		for i in 0 .. sdiff.divergent_prefix_count() {
			push_prefix(mut queue, sdiff.divergent_prefix_at(i)!)
		}
		sdiff.destroy()
	}
	sort_owned_bytes(mut only_l)
	sort_owned_bytes(mut only_r)
	sort_owned_bytes(mut mods)

	mut oracle := ta.diff(tb)!
	defer {
		oracle.destroy()
	}
	assert only_l.len == oracle.only_in_left_count()
	for i in 0 .. only_l.len {
		assert bytes_equal(only_l[i], oracle.only_in_left_at(i)!)
	}
	assert only_r.len == oracle.only_in_right_count()
	for i in 0 .. only_r.len {
		assert bytes_equal(only_r[i], oracle.only_in_right_at(i)!)
	}
	assert mods.len == oracle.modified_count()
	for i in 0 .. mods.len {
		assert bytes_equal(mods[i], oracle.modified_at(i)!)
	}
	return skipped_total
}

fn run_merkle_subtree_wire_sync_and_tamper() ! {
	cfg := mk_tree_cfg(1, 'subtree.sync.v1', 256)
	mut ta := new_merkle_tree(cfg)!
	mut tb := new_merkle_tree(cfg)!
	mut t_empty := new_merkle_tree(cfg)!
	mut t_other_schema := new_merkle_tree(mk_tree_cfg(2, 'subtree.sync.v1', 256))!
	mut t_other_dom := new_merkle_tree(mk_tree_cfg(1, 'subtree.other.v1', 256))!
	defer {
		ta.destroy()
		tb.destroy()
		t_empty.destroy()
		t_other_schema.destroy()
		t_other_dom.destroy()
	}

	for i in 0 .. 96 {
		k, va := make_test_kv(`s`, i)
		ta.put(k, va)!
		if i == 7 || i == 42 || i == 88 {
			mut vb := clone_u8_slice(va)
			vb[0] = `m`
			tb.put(k, vb)!
			unsafe { vb.free() }
		} else if i != 13 && i != 61 {
			tb.put(k, va)!
		}
		unsafe {
			k.free()
			va.free()
		}
	}
	for i in 100 .. 104 {
		k, vb := make_test_kv(`r`, i)
		tb.put(k, vb)!
		unsafe {
			k.free()
			vb.free()
		}
	}

	// Verify multi-round wire drilldown matches in-memory diff bit-for-bit across depth/node caps.
	sk1 := verify_wire_subtree_matches_diff(&ta, &tb, 1, 8)!
	assert sk1 > 0
	sk2 := verify_wire_subtree_matches_diff(&ta, &tb, 2, 16)!
	assert sk2 > 0
	sk4 := verify_wire_subtree_matches_diff(&ta, &tb, 4, 64)!
	assert sk4 > 0
	_ = verify_wire_subtree_matches_diff(&ta, &tb, 256, 512)!

	// Empty vs non-empty and equal trees.
	_ = verify_wire_subtree_matches_diff(&t_empty, &tb, 2, 16)!
	_ = verify_wire_subtree_matches_diff(&ta, &t_empty, 2, 16)!
	sk_eq := verify_wire_subtree_matches_diff(&ta, &ta, 2, 16)!
	assert sk_eq == 1

	// Tampered SubtreeSnapshot rejected on decode; schema/domain mismatch rejected on diff_subtree.
	lim := SubtreeLimits{
		max_depth:       3
		max_nodes:       32
		max_key_bytes:   128
		max_total_bytes: 65536
	}
	mut snap := tb.export_subtree(root_subtree_prefix(), lim)!
	defer {
		snap.destroy()
	}
	sz := snap.encoded_size()
	// 1-byte-short encode leaves dst untouched.
	mut short_buf := []u8{len: sz - 1, cap: sz - 1, init: 0x5a}
	defer {
		unsafe { short_buf.free() }
	}
	if _ := snap.encode_into(mut short_buf) {
		assert false
	} else {
		assert errors.code_of(err) == err_buffer_too_small
		errors.destroy_error(err)
	}
	for b in short_buf {
		assert b == 0x5a
	}

	mut raw := []u8{len: sz, cap: sz}
	defer {
		unsafe { raw.free() }
	}
	_ = snap.encode_into(mut raw)!

	// Flip a byte inside node 1's digest (after header + domain + node 0 fixed 80 bytes).
	dom_len := int(read_u16_le(raw, 8))
	tamper_off := 116 + dom_len + 80 + 16
	raw[tamper_off] ^= 0x01
	if mut bad := decode_subtree_snapshot(raw, lim) {
		bad.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_record
		errors.destroy_error(err)
	}

	if mut d1 := t_other_schema.diff_subtree(&snap) {
		d1.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_schema_mismatch
		errors.destroy_error(err)
	}
	if mut d2 := t_other_dom.diff_subtree(&snap) {
		d2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_domain_mismatch
		errors.destroy_error(err)
	}

	// Zero-value SubtreeSnapshot / SubtreeDiff idempotent destroy & invalid limits.
	mut zs := SubtreeSnapshot{}
	zs.destroy()
	mut zd := SubtreeDiff{}
	zd.destroy()
	if mut bad_s := tb.export_subtree(root_subtree_prefix(), SubtreeLimits{
		max_depth:       0
		max_nodes:       8
		max_key_bytes:   64
		max_total_bytes: 1024
	}) {
		bad_s.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_invalid_config
		errors.destroy_error(err)
	}
}

fn run_merkle_batch_edge_transitions() ! {
	cfg := mk_tree_cfg(1, 'batch.edge.v1', 32)
	t_val := new_merkle_tree(cfg)!
	mut tb := &TreeBox{
		t: t_val
	}
	defer {
		tb.t.destroy()
		unsafe { free(tb) }
	}
	empty_r := tb.t.root()!
	k0, v0 := make_test_kv(`z`, 0)
	k1, v1 := make_test_kv(`z`, 1)
	k2, v2 := make_test_kv(`z`, 2)
	v0_b := [u8(`b`), `0`]
	defer {
		unsafe {
			k0.free()
			v0.free()
			k1.free()
			v1.free()
			k2.free()
			v2.free()
			v0_b.free()
		}
	}
	// Single-leaf insert -> remove -> reinsert in one batch.
	mut ops1 := []MerkleBatchOp{len: 3, cap: 3}
	ops1[0] = MerkleBatchOp{
		kind:  .put
		key:   k0
		value: v0
	}
	ops1[1] = MerkleBatchOp{
		kind: .remove
		key:  k0
	}
	ops1[2] = MerkleBatchOp{
		kind:  .put
		key:   k0
		value: v0_b
	}
	defer {
		unsafe { ops1.free() }
	}
	_ = tb.t.apply_batch(ops1)!
	assert tb.t.len() == 1

	// All-removed batch collapses tree cleanly back to canonical empty root.
	mut ops_add := []MerkleBatchOp{len: 2, cap: 2}
	ops_add[0] = MerkleBatchOp{
		kind:  .put
		key:   k1
		value: v1
	}
	ops_add[1] = MerkleBatchOp{
		kind:  .put
		key:   k2
		value: v2
	}
	defer {
		unsafe { ops_add.free() }
	}
	_ = tb.t.apply_batch(ops_add)!
	assert tb.t.len() == 3

	mut ops_clear := []MerkleBatchOp{len: 3, cap: 3}
	ops_clear[0] = MerkleBatchOp{
		kind: .remove
		key:  k0
	}
	ops_clear[1] = MerkleBatchOp{
		kind: .remove
		key:  k1
	}
	ops_clear[2] = MerkleBatchOp{
		kind: .remove
		key:  k2
	}
	defer {
		unsafe { ops_clear.free() }
	}
	_ = tb.t.apply_batch(ops_clear)!
	assert tb.t.len() == 0
	assert tb.t.root()!.equal(empty_r)

	// Re-insert into collapsed tree (slot reuse after full clear) matches fresh oracle.
	o_val := new_merkle_tree(cfg)!
	mut ob := &TreeBox{
		t: o_val
	}
	defer {
		ob.t.destroy()
		unsafe { free(ob) }
	}
	_ = tb.t.apply_batch(ops_add)!
	ob.t.put(k1, v1)!
	ob.t.put(k2, v2)!
	assert tb.t.root()!.equal(ob.t.root()!)
}

fn test_merkle_batch_all_removed_and_single_leaf_transitions() {
	run_merkle_batch_edge_transitions() or {
		errors.destroy_error(err)
		assert false
	}
}

fn run_merkle_subtree_progress_depth_checked_and_prefix_codec() ! {
	// Invalid SubtreePrefix.equal returns false without OOB (Adv-L3).
	bad_pfx := SubtreePrefix{
		prefix_len: 300
	}
	assert !bad_pfx.is_valid()
	assert !bad_pfx.equal(bad_pfx)

	// SubtreePrefix wire round-trip (Rev-L3).
	rpfx := root_subtree_prefix()
	mut pbuf := []u8{len: 34, cap: 34}
	defer {
		unsafe { pbuf.free() }
	}
	assert rpfx.encode_into(mut pbuf)! == 34
	dec_rpfx := decode_subtree_prefix(pbuf)!
	assert dec_rpfx.equal(rpfx)

	cfg := mk_tree_cfg(1, 'subtree.hard.v1', 64)
	mut ta := new_merkle_tree(cfg)!
	mut tb := new_merkle_tree(cfg)!
	defer {
		ta.destroy()
		tb.destroy()
	}
	for i in 0 .. 24 {
		k, va := make_test_kv(`h`, i)
		ta.put(k, va)!
		if i == 3 {
			mut vb := clone_u8_slice(va)
			vb[0] = `q`
			tb.put(k, vb)!
			unsafe { vb.free() }
		} else {
			tb.put(k, va)!
		}
		unsafe {
			k.free()
			va.free()
		}
	}

	// Adv-M1: decode_subtree_snapshot enforces limits.max_depth strictly.
	lim_deep := SubtreeLimits{
		max_depth:       4
		max_nodes:       64
		max_key_bytes:   64
		max_total_bytes: 16384
	}
	lim_shallow := SubtreeLimits{
		max_depth:       1
		max_nodes:       64
		max_key_bytes:   64
		max_total_bytes: 16384
	}
	mut deep_snap := tb.export_subtree(root_subtree_prefix(), lim_deep)!
	defer {
		deep_snap.destroy()
	}
	dsz := deep_snap.encoded_size()
	mut draw := []u8{len: dsz, cap: dsz}
	defer {
		unsafe { draw.free() }
	}
	_ = deep_snap.encode_into(mut draw)!
	if mut bad_d := decode_subtree_snapshot(draw, lim_shallow) {
		bad_d.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_limit_exceeded
		errors.destroy_error(err)
	}

	// Adv-H4: synthetic snapshot with unexpanded frontier at node 0 rejected on decode.
	mut front_raw := []u8{len: 116 + 'subtree.hard.v1'.len + 80, cap: 116 + 'subtree.hard.v1'.len + 80}
	defer {
		unsafe { front_raw.free() }
	}
	for i in 0 .. 116 + 'subtree.hard.v1'.len {
		front_raw[i] = draw[i]
	}
	write_u32_le(mut front_raw, 12, u32(1)) // node_count = 1
	n0_off := 116 + 'subtree.hard.v1'.len
	for i in 0 .. 80 {
		front_raw[n0_off + i] = draw[n0_off + i]
	}
	front_raw[n0_off] = u8(2) // internal_frontier at node 0!
	write_u32_le(mut front_raw, n0_off + 4, u32(0))
	write_u32_le(mut front_raw, n0_off + 8, u32(0))
	if mut bad_f := decode_subtree_snapshot(front_raw, lim_deep) {
		bad_f.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_record
		errors.destroy_error(err)
	}

	// Adv-M4: cross-round diff_subtree_checked verifies strict prefix progress and detects remote mutation!
	mut r1_snap := tb.export_subtree(root_subtree_prefix(), lim_shallow)!
	defer {
		r1_snap.destroy()
	}
	mut r1_diff := ta.diff_subtree(&r1_snap)!
	defer {
		r1_diff.destroy()
	}
	assert r1_diff.divergent_prefix_count() > 0
	next_pfx := r1_diff.divergent_prefix_at(0)!
	next_dig := r1_diff.divergent_digest_at(0)!
	assert next_pfx.prefix_len > 0
	assert next_pfx.encode_into(mut pbuf)! == 34
	dec_npfx := decode_subtree_prefix(pbuf)!
	assert dec_npfx.equal(next_pfx)

	// Stable remote tree passes diff_subtree_checked.
	mut r2_ok_snap := tb.export_subtree(next_pfx, lim_shallow)!
	defer {
		r2_ok_snap.destroy()
	}
	mut r2_ok_diff := ta.diff_subtree_checked(&r2_ok_snap, r1_diff.remote_tree_root(),
		next_pfx, next_dig)!
	r2_ok_diff.destroy()

	// Mutate tb between rounds -> diff_subtree_checked rejects stale tree_root fail-closed!
	km, vm := make_test_kv(`m`, 99)
	defer {
		unsafe {
			km.free()
			vm.free()
		}
	}
	tb.put(km, vm)!
	mut r2_mut_snap := tb.export_subtree(next_pfx, lim_shallow)!
	defer {
		r2_mut_snap.destroy()
	}
	if mut bad_r2 := ta.diff_subtree_checked(&r2_mut_snap, r1_diff.remote_tree_root(),
		next_pfx, next_dig) {
		bad_r2.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_record
		errors.destroy_error(err)
	}
}

fn test_merkle_subtree_progress_depth_checked_and_prefix_codec() {
	run_merkle_subtree_progress_depth_checked_and_prefix_codec() or {
		errors.destroy_error(err)
		assert false
	}
}

fn test_merkle_subtree_wire_sync_and_tamper() {
	run_merkle_subtree_wire_sync_and_tamper() or {
		errors.destroy_error(err)
		assert false
	}
}

struct MerkleFuzzRng {
mut:
	state u64
}

fn (mut r MerkleFuzzRng) next() u64 {
	mut x := r.state
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	r.state = x
	return x
}

fn run_merkle_proof_and_subtree_wire_property() ! {
	cfg := mk_tree_cfg(1, 'proof.prop.v1', 64)
	mut t := new_merkle_tree(cfg)!
	defer {
		t.destroy()
	}
	for i in 0 .. 20 {
		k, v := make_test_kv(`p`, i)
		t.put(k, v)!
		unsafe {
			k.free()
			v.free()
		}
	}
	tk, tv := make_test_kv(`p`, 7)
	defer {
		unsafe {
			tk.free()
			tv.free()
		}
	}
	root := t.root()!
	mut proof := t.prove(tk)!
	defer {
		proof.destroy()
	}
	psz := proof.encoded_size()
	mut praw := []u8{len: psz, cap: psz}
	defer {
		unsafe { praw.free() }
	}
	_ = proof.encode_into(mut praw)!

	// 1. Exhaustive truncation at EVERY length 0 .. psz-1 must fail closed.
	for trunc_len in 0 .. psz {
		if mut d := decode_inclusion_proof(praw[..trunc_len], 256, max_domain_tag_bytes) {
			d.destroy()
			assert false
		} else {
			assert errors.code_of(err) == err_corrupt_record
			errors.destroy_error(err)
		}
	}
	// Trailing byte rejected.
	mut ptrail := []u8{len: psz + 1, cap: psz + 1}
	defer {
		unsafe { ptrail.free() }
	}
	for i in 0 .. psz {
		ptrail[i] = praw[i]
	}
	ptrail[psz] = 0
	if mut d := decode_inclusion_proof(ptrail, 256, max_domain_tag_bytes) {
		d.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_record
		errors.destroy_error(err)
	}

	// 2. Single-bit flip at EVERY byte offset of encoded InclusionProof must fail either decode or verify!
	mut pmut := []u8{len: psz, cap: psz}
	defer {
		unsafe { pmut.free() }
	}
	for off in 0 .. psz {
		for j in 0 .. psz {
			pmut[j] = praw[j]
		}
		pmut[off] ^= 0x01
		if mut d := decode_inclusion_proof(pmut, 256, max_domain_tag_bytes) {
			if _ := verify_inclusion_proof(root, 1, 'proof.prop.v1', tk, tv, &d) {
				d.destroy()
				assert false
			} else {
				errors.destroy_error(err)
			}
			d.destroy()
		} else {
			errors.destroy_error(err)
		}
	}

	// 3. Single-leaf proof (0 steps) tamper check.
	mut t1 := new_merkle_tree(cfg)!
	defer {
		t1.destroy()
	}
	t1.put(tk, tv)!
	r1 := t1.root()!
	mut pr1 := t1.prove(tk)!
	defer {
		pr1.destroy()
	}
	assert pr1.step_count() == 0
	verify_inclusion_proof(r1, 1, 'proof.prop.v1', tk, tv, &pr1)!
	bad_v := [u8(`b`), `a`, `d`]
	defer {
		unsafe { bad_v.free() }
	}
	if _ := verify_inclusion_proof(r1, 1, 'proof.prop.v1', tk, bad_v, &pr1) {
		assert false
	} else {
		assert errors.code_of(err) == err_proof_invalid
		errors.destroy_error(err)
	}

	// 4. Exhaustive truncation & randomized mutation on SubtreeSnapshot SMS1 frames.
	lim := SubtreeLimits{
		max_depth:       4
		max_nodes:       64
		max_key_bytes:   64
		max_total_bytes: 16384
	}
	mut sub := t.export_subtree(root_subtree_prefix(), lim)!
	defer {
		sub.destroy()
	}
	ssz := sub.encoded_size()
	mut sraw := []u8{len: ssz, cap: ssz}
	defer {
		unsafe { sraw.free() }
	}
	_ = sub.encode_into(mut sraw)!
	for trunc_len in 0 .. ssz {
		if mut d := decode_subtree_snapshot(sraw[..trunc_len], lim) {
			d.destroy()
			assert false
		} else {
			errors.destroy_error(err)
		}
	}
	mut rng := MerkleFuzzRng{
		state: 0x9876543210fedcba
	}
	mut smut := []u8{len: ssz, cap: ssz}
	defer {
		unsafe { smut.free() }
	}
	for _ in 0 .. 150 {
		for j in 0 .. ssz {
			smut[j] = sraw[j]
		}
		flips := int(rng.next() % 3) + 1
		for _ in 0 .. flips {
			idx := int(rng.next() % u64(ssz))
			mask := u8(1 << (rng.next() & 7))
			smut[idx] ^= mask
		}
		if mut d := decode_subtree_snapshot(smut, lim) {
			assert d.is_valid()
			mut reenc := []u8{len: d.encoded_size(), cap: d.encoded_size()}
			_ = d.encode_into(mut reenc) or {
				unsafe { reenc.free() }
				d.destroy()
				return err
			}
			assert bytes_equal(reenc, smut)
			unsafe { reenc.free() }
			d.destroy()
		} else {
			errors.destroy_error(err)
		}
	}

	// 5. Journal record decode u64 length overflow check.
	mut jbad := []u8{len: 17, cap: 17}
	defer {
		unsafe { jbad.free() }
	}
	jbad[0] = `S`
	jbad[1] = `C`
	jbad[2] = `J`
	jbad[3] = `1`
	write_u32_le(mut jbad, 4, u32(1))
	jbad[8] = u8(1)
	write_u32_le(mut jbad, 9, u32(0x4000_0000))
	write_u32_le(mut jbad, 13, u32(0x4000_0000))
	jcfg := mk_cj_cfg(1, 8, .memory_only)
	if mut rec := decode_journal_record_payload(1, jbad, ChangeJournalConfig{
		...jcfg
		max_key_bytes:   max_i32
		max_value_bytes: max_i32
	}) {
		rec.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_corrupt_record
		errors.destroy_error(err)
	}
}

fn test_merkle_proof_and_subtree_wire_truncation_and_integrity_property() {
	run_merkle_proof_and_subtree_wire_property() or {
		errors.destroy_error(err)
		assert false
	}
}
