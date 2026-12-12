module merkle

import base.context as bctx
import base.errors
import storage.journal

fn lcg_next(state u64) u64 {
	return state * u64(6364136223846793005) + u64(1442695040888963407)
}

fn make_kv_pair(idx int, tag u8) ([]u8, []u8) {
	k := [u8(`k`), u8(`_`), u8(`0` + (idx / 10)), u8(`0` + (idx % 10))]
	v := [u8(`v`), tag, u8(`0` + (idx % 10))]
	return k, v
}

fn test_law_merkle_permutation_invariance() {
	cfg := MerkleTreeConfig{
		schema_version:  3
		domain_tag:      'laws.perm.v1'
		max_entries:     64
		max_key_bytes:   64
		max_value_bytes: 64
	}
	n := 20
	mut base_tree := new_merkle_tree(cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		base_tree.destroy()
	}
	for i in 0 .. n {
		k, v := make_kv_pair(i, u8(`a`))
		base_tree.put(k, v) or {
			errors.destroy_error(err)
			unsafe {
				k.free()
				v.free()
			}
			assert false
			return
		}
		unsafe {
			k.free()
			v.free()
		}
	}
	base_root := base_tree.root() or {
		errors.destroy_error(err)
		assert false
		return
	}

	mut seed := u64(0x5eed123456789abc)
	for _ in 0 .. 8 {
		mut perm := []int{len: n, cap: n}
		for i in 0 .. n {
			perm[i] = i
		}
		for i := n - 1; i > 0; i-- {
			seed = lcg_next(seed)
			j := int(seed % u64(i + 1))
			tmp := perm[i]
			perm[i] = perm[j]
			perm[j] = tmp
		}
		mut t := new_merkle_tree(cfg) or {
			errors.destroy_error(err)
			unsafe { perm.free() }
			assert false
			return
		}
		for idx in perm {
			k, v := make_kv_pair(idx, u8(`a`))
			t.put(k, v) or {
				errors.destroy_error(err)
				unsafe {
					k.free()
					v.free()
					perm.free()
				}
				t.destroy()
				assert false
				return
			}
			unsafe {
				k.free()
				v.free()
			}
		}
		unsafe { perm.free() }
		r := t.root() or {
			errors.destroy_error(err)
			t.destroy()
			assert false
			return
		}
		assert r.equal(base_root)
		t.destroy()
	}
}

fn test_law_merkle_diff_vs_bruteforce_oracle() {
	cfg := MerkleTreeConfig{
		schema_version:  1
		domain_tag:      'laws.diff.v1'
		max_entries:     128
		max_key_bytes:   64
		max_value_bytes: 64
	}
	mut ta := new_merkle_tree(cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut tb := new_merkle_tree(cfg) or {
		errors.destroy_error(err)
		ta.destroy()
		assert false
		return
	}
	defer {
		ta.destroy()
		tb.destroy()
	}
	n := 64
	for i in 0 .. n {
		k, va := make_kv_pair(i, u8(`a`))
		ta.put(k, va) or {
			errors.destroy_error(err)
			unsafe {
				k.free()
				va.free()
			}
			assert false
			return
		}
		if i == 10 {
			vb := [u8(`v`), `b`, `x`]
			tb.put(k, vb) or {
				errors.destroy_error(err)
				unsafe {
					k.free()
					va.free()
					vb.free()
				}
				assert false
				return
			}
			unsafe { vb.free() }
		} else if i != 20 {
			tb.put(k, va) or {
				errors.destroy_error(err)
				unsafe {
					k.free()
					va.free()
				}
				assert false
				return
			}
		}
		unsafe {
			k.free()
			va.free()
		}
	}
	k_extra := [u8(`k`), `_`, `9`, `9`]
	v_extra := [u8(`v`), `z`]
	defer {
		unsafe {
			k_extra.free()
			v_extra.free()
		}
	}
	tb.put(k_extra, v_extra) or {
		errors.destroy_error(err)
		assert false
		return
	}

	mut rep := ta.diff(&tb) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		rep.destroy()
	}
	assert rep.subtrees_skipped() > 0
	assert rep.only_in_left_count() == 1
	assert rep.only_in_right_count() == 1
	assert rep.modified_count() == 1

	ol := rep.only_in_left_at(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	or_k := rep.only_in_right_at(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mk := rep.modified_at(0) or {
		errors.destroy_error(err)
		assert false
		return
	}
	exp_ol, exp_ol_v := make_kv_pair(20, u8(`a`))
	exp_mk, exp_mk_v := make_kv_pair(10, u8(`a`))
	defer {
		unsafe {
			exp_ol.free()
			exp_ol_v.free()
			exp_mk.free()
			exp_mk_v.free()
		}
	}
	assert bytes_equal(ol, exp_ol)
	assert bytes_equal(or_k, k_extra)
	assert bytes_equal(mk, exp_mk)
}

fn test_law_inclusion_proof_tamper_matrix() {
	cfg := MerkleTreeConfig{
		schema_version:  1
		domain_tag:      'laws.proof.v1'
		max_entries:     16
		max_key_bytes:   64
		max_value_bytes: 64
	}
	mut t := new_merkle_tree(cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		t.destroy()
	}
	for i in 0 .. 8 {
		k, v := make_kv_pair(i, u8(`p`))
		t.put(k, v) or {
			errors.destroy_error(err)
			unsafe {
				k.free()
				v.free()
			}
			assert false
			return
		}
		unsafe {
			k.free()
			v.free()
		}
	}
	tk, tv := make_kv_pair(3, u8(`p`))
	defer {
		unsafe {
			tk.free()
			tv.free()
		}
	}
	mut proof := t.prove(tk) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		proof.destroy()
	}
	root := t.root() or {
		errors.destroy_error(err)
		assert false
		return
	}
	verify_inclusion_proof(root, 1, 'laws.proof.v1', tk, tv, &proof) or {
		errors.destroy_error(err)
		assert false
		return
	}

	// Tamper key
	bad_k := [u8(`k`), `_`, `0`, `4`]
	defer {
		unsafe { bad_k.free() }
	}
	if _ := verify_inclusion_proof(root, 1, 'laws.proof.v1', bad_k, tv, &proof) {
		assert false
	} else {
		assert errors.code_of(err) == err_proof_invalid
		errors.destroy_error(err)
	}

	// Tamper value
	bad_v := [u8(`v`), `p`, `9`]
	defer {
		unsafe { bad_v.free() }
	}
	if _ := verify_inclusion_proof(root, 1, 'laws.proof.v1', tk, bad_v, &proof) {
		assert false
	} else {
		assert errors.code_of(err) == err_proof_invalid
		errors.destroy_error(err)
	}

	// Tamper schema & domain
	if _ := verify_inclusion_proof(root, 2, 'laws.proof.v1', tk, tv, &proof) {
		assert false
	} else {
		assert errors.code_of(err) == err_schema_mismatch
		errors.destroy_error(err)
	}
	if _ := verify_inclusion_proof(root, 1, 'laws.proof.v2', tk, tv, &proof) {
		assert false
	} else {
		assert errors.code_of(err) == err_domain_mismatch
		errors.destroy_error(err)
	}

	// Encode, tamper binary sibling byte, verify decode/verify rejects
	sz := proof.encoded_size()
	mut enc := []u8{len: sz, cap: sz}
	defer {
		unsafe { enc.free() }
	}
	_ = proof.encode_into(mut enc) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut dec := decode_inclusion_proof(enc, 256, max_domain_tag_bytes) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		dec.destroy()
	}
	verify_inclusion_proof(root, 1, 'laws.proof.v1', tk, tv, &dec) or {
		errors.destroy_error(err)
		assert false
		return
	}
	enc[sz - 1] ^= 0x01
	mut tampered_dec := decode_inclusion_proof(enc, 256, max_domain_tag_bytes) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		tampered_dec.destroy()
	}
	if _ := verify_inclusion_proof(root, 1, 'laws.proof.v1', tk, tv, &tampered_dec) {
		assert false
	} else {
		assert errors.code_of(err) == err_proof_invalid
		errors.destroy_error(err)
	}
}

fn test_law_change_journal_paginated_and_compaction_oracle() {
	cfg := ChangeJournalConfig{
		schema_version:    1
		max_key_bytes:     64
		max_value_bytes:   64
		max_delta_records: 2
		journal:           journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  65536
		}
	}
	mut cj := open_change_journal_memory(cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		cj.destroy()
	}
	c0 := cj.cursor_at_start()
	for i in 0 .. 5 {
		k, v := make_kv_pair(i, u8(`j`))
		_ = cj.append_put(k, v) or {
			errors.destroy_error(err)
			unsafe {
				k.free()
				v.free()
			}
			assert false
			return
		}
		unsafe {
			k.free()
			v.free()
		}
	}
	ctx := bctx.background()
	mut total_seen := 0
	mut cur := c0
	for {
		mut d := cj.since(&ctx, cur, 2) or {
			errors.destroy_error(err)
			assert false
			return
		}
		total_seen += d.len()
		cur = d.next_cursor()
		more := d.has_more()
		d.destroy()
		if !more {
			break
		}
	}
	assert total_seen == 5

	mut mt := new_merkle_tree(MerkleTreeConfig{
		schema_version:  1
		domain_tag:      'laws.cj.v1'
		max_entries:     16
		max_key_bytes:   64
		max_value_bytes: 64
	}) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		mt.destroy()
	}
	snap_root := mt.root() or {
		errors.destroy_error(err)
		assert false
		return
	}
	cj.compact_through(3, snap_root) or {
		errors.destroy_error(err)
		assert false
		return
	}
	assert cj.compacted_through_seq() == 3

	raw_len := int(cj.size_bytes())
	mut raw := []u8{len: raw_len, cap: raw_len}
	defer {
		unsafe { raw.free() }
	}
	_ = cj.copy_raw_bytes_into(mut raw) or {
		errors.destroy_error(err)
		assert false
		return
	}
	mut reopened := open_change_journal_memory_from_bytes(raw, cfg) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		reopened.destroy()
	}
	assert reopened.compacted_through_seq() == 3

	expired_cur := ChangeCursor{
		journal_id:     reopened.id()
		seq:            2
		schema_version: 1
	}
	if mut d_exp := reopened.since(&ctx, expired_cur, 2) {
		d_exp.destroy()
		assert false
	} else {
		assert errors.code_of(err) == err_cursor_expired
		errors.destroy_error(err)
	}
	valid_cur := reopened.cursor_at_start()
	mut d_ok := reopened.since(&ctx, valid_cur, 10) or {
		errors.destroy_error(err)
		assert false
		return
	}
	defer {
		d_ok.destroy()
	}
	assert d_ok.len() == 2
}
