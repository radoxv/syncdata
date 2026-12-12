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
