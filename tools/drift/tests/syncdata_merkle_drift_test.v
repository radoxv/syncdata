module main

import base.context as bctx
import base.errors
import drift_v
import storage.journal
import syncdata.merkle
import x.json2

fn cat_name(c errors.Code) string {
	return errors.code_name(c)
}

fn mk_drift_tree_cfg(schema u32, domain string, max_ent int) merkle.MerkleTreeConfig {
	return merkle.MerkleTreeConfig{
		schema_version:  schema
		domain_tag:      domain
		max_entries:     max_ent
		max_key_bytes:   128
		max_value_bytes: 256
	}
}

fn mk_drift_cj_cfg(schema u32, max_delta int) merkle.ChangeJournalConfig {
	return merkle.ChangeJournalConfig{
		schema_version:    schema
		max_key_bytes:     128
		max_value_bytes:   256
		max_delta_records: max_delta
		journal:           journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  65536
		}
	}
}

fn str_to_u8(s string) []u8 {
	mut out := []u8{len: s.len, cap: s.len}
	for i in 0 .. s.len {
		out[i] = s[i]
	}
	return out
}

fn bytes_eq(a []u8, b []u8) bool {
	if a.len != b.len {
		return false
	}
	for i in 0 .. a.len {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

fn free_kv_map(mut m map[string]string) {
	for _, v in m {
		unsafe { v.free() }
	}
	unsafe { m.free() }
}

fn kv_maps_equal(a map[string]string, b map[string]string) bool {
	if a.len != b.len {
		return false
	}
	for k, v in a {
		if k !in b || b[k] != v {
			return false
		}
	}
	return true
}

fn run_merkle_case(mut ctx drift_v.DriftContext, case_id string) ! {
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
		'merkle_order_independent_root' {
			n := int(ctx.when_int(case_id, 'int_input')!)
			cfg := mk_drift_tree_cfg(1, 'drift.order.v1', 32)
			mut ta := merkle.new_merkle_tree(cfg)!
			mut tb := merkle.new_merkle_tree(cfg)!
			defer {
				ta.destroy()
				tb.destroy()
			}
			for i in 0 .. n {
				k := [u8(`k`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				v := [u8(`v`), u8(`0` + (i % 10))]
				ta.put(k, v)!
				unsafe {
					k.free()
					v.free()
				}
			}
			for i := n - 1; i >= 0; i-- {
				k := [u8(`k`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				v := [u8(`v`), u8(`0` + (i % 10))]
				tb.put(k, v)!
				unsafe {
					k.free()
					v.free()
				}
			}
			ra := ta.root()!
			rb := tb.root()!
			int_out = i64(ta.len())
			bool_out = ra.equal(rb)

			k0 := [u8(`k`), `0`, `0`]
			v0_mod := [u8(`m`), `0`]
			defer {
				unsafe {
					k0.free()
					v0_mod.free()
				}
			}
			tb.put(k0, v0_mod)!
			rb_mod := tb.root()!
			bool_sec = !ra.equal(rb_mod)
		}
		'merkle_domain_schema_separation' {
			dom_a := ctx.when_str(case_id, 'text_arg')!
			dom_b := ctx.when_str(case_id, 'text_extra')!
			mut t1a := merkle.new_merkle_tree(mk_drift_tree_cfg(1, dom_a, 16))!
			mut t2a := merkle.new_merkle_tree(mk_drift_tree_cfg(2, dom_a, 16))!
			mut t1b := merkle.new_merkle_tree(mk_drift_tree_cfg(1, dom_b, 16))!
			defer {
				t1a.destroy()
				t2a.destroy()
				t1b.destroy()
			}
			k := [u8(`s`), `k`]
			v := [u8(`s`), `v`]
			defer {
				unsafe {
					k.free()
					v.free()
				}
			}
			t1a.put(k, v)!
			t2a.put(k, v)!
			t1b.put(k, v)!

			r1a := t1a.root()!
			r2a := t2a.root()!
			r1b := t1b.root()!
			bool_out = !r1a.equal(r2a)
			bool_sec = !r1a.equal(r1b)

			if mut d_dom := t1a.diff(&t1b) {
				d_dom.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if mut d_sch := t1a.diff(&t2a) {
				d_sch.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'merkle_subtree_diff_pruning' {
			n := int(ctx.when_int(case_id, 'int_input')!)
			cfg := mk_drift_tree_cfg(1, 'drift.diff.v1', 128)
			mut ta := merkle.new_merkle_tree(cfg)!
			mut tb := merkle.new_merkle_tree(cfg)!
			defer {
				ta.destroy()
				tb.destroy()
			}
			for i in 0 .. n {
				k := [u8(`d`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				va := [u8(`a`), u8(`0` + (i % 10))]
				ta.put(k, va)!
				if i == 5 {
					vb := [u8(`b`), `5`]
					tb.put(k, vb)!
					unsafe { vb.free() }
				} else if i != 12 {
					tb.put(k, va)!
				}
				unsafe {
					k.free()
					va.free()
				}
			}
			k_new := [u8(`d`), `9`, `9`]
			v_new := [u8(`z`)]
			defer {
				unsafe {
					k_new.free()
					v_new.free()
				}
			}
			tb.put(k_new, v_new)!

			mut rep := ta.diff(&tb)!
			defer {
				rep.destroy()
			}
			int_out = i64(rep.modified_count())
			int_sec = i64(rep.only_in_left_count())
			int_tert = i64(rep.only_in_right_count())
			bool_out = rep.subtrees_skipped() > 0

			k_mod := [u8(`d`), `0`, `5`]
			k_left := [u8(`d`), `1`, `2`]
			defer {
				unsafe {
					k_mod.free()
					k_left.free()
				}
			}
			mod0 := rep.modified_at(0)!
			left0 := rep.only_in_left_at(0)!
			right0 := rep.only_in_right_at(0)!
			bool_sec = bytes_eq(mod0, k_mod) && bytes_eq(left0, k_left) && bytes_eq(right0, k_new)
		}
		'merkle_proof_verify_and_roundtrip' {
			target_s := ctx.when_str(case_id, 'text_arg')!
			missing_s := ctx.when_str(case_id, 'text_extra')!
			mut t := merkle.new_merkle_tree(mk_drift_tree_cfg(1, 'drift.proof.v1', 16))!
			defer {
				t.destroy()
			}
			kt := str_to_u8(target_s)
			vt := [u8(`v`), `t`]
			k2 := [u8(`o`), `t`, `h`, `e`, `r`]
			v2 := [u8(`v`), `2`]
			km := str_to_u8(missing_s)
			defer {
				unsafe {
					kt.free()
					vt.free()
					k2.free()
					v2.free()
					km.free()
				}
			}
			t.put(kt, vt)!
			t.put(k2, v2)!

			mut pr := t.prove(kt)!
			defer {
				pr.destroy()
			}
			root := t.root()!
			merkle.verify_inclusion_proof(root, 1, 'drift.proof.v1', kt, vt, &pr)!
			bool_out = true

			sz := pr.encoded_size()
			mut buf := []u8{len: sz, cap: sz}
			defer {
				unsafe { buf.free() }
			}
			_ = pr.encode_into(mut buf)!
			mut dec := merkle.decode_inclusion_proof(buf, 256, merkle.max_domain_tag_bytes)!
			defer {
				dec.destroy()
			}
			merkle.verify_inclusion_proof(root, 1, 'drift.proof.v1', kt, vt, &dec)!
			bool_sec = true

			if mut bad_pr := t.prove(km) {
				bad_pr.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'merkle_proof_tamper_rejected' {
			arg_s := ctx.when_str(case_id, 'text_arg')!
			mut t := merkle.new_merkle_tree(mk_drift_tree_cfg(1, 'drift.tamper.v1', 16))!
			defer {
				t.destroy()
			}
			k1 := str_to_u8(arg_s)
			v1 := [u8(`v`), `1`]
			k2 := [u8(`b`), `e`, `t`, `a`]
			v2 := [u8(`v`), `2`]
			v_bad := [u8(`v`), `X`]
			defer {
				unsafe {
					k1.free()
					v1.free()
					k2.free()
					v2.free()
					v_bad.free()
				}
			}
			t.put(k1, v1)!
			t.put(k2, v2)!
			mut pr := t.prove(k1)!
			defer {
				pr.destroy()
			}
			root := t.root()!

			if _ := merkle.verify_inclusion_proof(root, 1, 'drift.tamper.v1', k1, v_bad,
				&pr)
			{
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			sz := pr.encoded_size()
			mut buf := []u8{len: sz, cap: sz}
			defer {
				unsafe { buf.free() }
			}
			_ = pr.encode_into(mut buf)!
			buf[sz - 1] ^= 0x01
			mut tam := merkle.decode_inclusion_proof(buf, 256, merkle.max_domain_tag_bytes)!
			defer {
				tam.destroy()
			}
			if _ := merkle.verify_inclusion_proof(root, 1, 'drift.tamper.v1', k1, v1, &tam) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if _ := merkle.verify_inclusion_proof(root, 1, 'drift.other.v1', k1, v1, &pr) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			if _ := merkle.verify_inclusion_proof(root, 2, 'drift.tamper.v1', k1, v1, &pr) {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
		}
		'journal_incremental_delta_sync' {
			total_n := int(ctx.when_int(case_id, 'int_input')!)
			page_lim := int(ctx.when_int(case_id, 'int_limit')!)
			mut cj := merkle.open_change_journal_memory(mk_drift_cj_cfg(1, page_lim))!
			defer {
				cj.destroy()
			}
			mut expected_kv := map[string]string{}
			mut reconstructed_kv := map[string]string{}
			defer {
				free_kv_map(mut expected_kv)
				free_kv_map(mut reconstructed_kv)
			}
			mut cur := cj.cursor_at_start()
			for i in 0 .. total_n {
				k := [u8(`k`), u8(`0` + i)]
				v := [u8(`v`), u8(`0` + i)]
				_ = cj.append_put(k, v)!
				ks := k.bytestr()
				vs := v.bytestr()
				if ks in expected_kv {
					unsafe { expected_kv[ks].free() }
				}
				expected_kv[ks] = vs
				unsafe {
					ks.free()
					k.free()
					v.free()
				}
			}
			bg := bctx.background()
			mut page_idx := 0
			mut first_more := false
			mut last_more := false
			mut total_replayed := 0
			mut expected_seq := u64(1)
			mut kv_ok := true
			for {
				mut page := cj.since(&bg, cur, page_lim)!
				if page_idx == 0 {
					first_more = page.has_more()
				}
				last_more = page.has_more()
				cur = page.next_cursor()
				total_replayed += page.len()
				for j in 0 .. page.len() {
					rv := page.at(j)!
					idx := int(expected_seq - 1)
					exp_k := [u8(`k`), u8(`0` + idx)]
					exp_v := [u8(`v`), u8(`0` + idx)]
					if rv.seq != expected_seq || rv.op != .put || !bytes_eq(rv.key, exp_k)
						|| !bytes_eq(rv.value, exp_v) {
						kv_ok = false
					}
					unsafe {
						exp_k.free()
						exp_v.free()
					}
					rks := rv.key.bytestr()
					if rv.op == .put {
						rvs := rv.value.bytestr()
						if rks in reconstructed_kv {
							unsafe { reconstructed_kv[rks].free() }
						}
						reconstructed_kv[rks] = rvs
					} else if rv.op == .delete {
						if rks in reconstructed_kv {
							unsafe { reconstructed_kv[rks].free() }
							reconstructed_kv.delete(rks)
						}
					}
					unsafe { rks.free() }
					expected_seq++
				}
				page.destroy()
				page_idx++
				if !last_more {
					break
				}
			}
			if !kv_maps_equal(reconstructed_kv, expected_kv) {
				kv_ok = false
			}

			// Also verify paginated replay of put + delete leaves deleted keys absent.
			mut cj_del := merkle.open_change_journal_memory(mk_drift_cj_cfg(1, 2))!
			defer {
				cj_del.destroy()
			}
			dk0 := [u8(`d`), `0`]
			dv0 := [u8(`v`), `0`]
			dk1 := [u8(`d`), `1`]
			dv1 := [u8(`v`), `1`]
			_ = cj_del.append_put(dk0, dv0)!
			_ = cj_del.append_put(dk1, dv1)!
			_ = cj_del.append_delete(dk0)!
			mut exp_del_kv := map[string]string{}
			mut rec_del_kv := map[string]string{}
			defer {
				free_kv_map(mut exp_del_kv)
				free_kv_map(mut rec_del_kv)
			}
			dk1_s := dk1.bytestr()
			exp_del_kv[dk1_s] = dv1.bytestr()
			unsafe { dk1_s.free() }
			mut dcur := cj_del.cursor_at_start()
			mut dseq := u64(1)
			for {
				mut dp := cj_del.since(&bg, dcur, 2)!
				dmore := dp.has_more()
				dcur = dp.next_cursor()
				for j in 0 .. dp.len() {
					rv := dp.at(j)!
					if rv.seq != dseq {
						kv_ok = false
					}
					if dseq == 1 {
						if rv.op != .put || !bytes_eq(rv.key, dk0) || !bytes_eq(rv.value, dv0) {
							kv_ok = false
						}
					} else if dseq == 2 {
						if rv.op != .put || !bytes_eq(rv.key, dk1) || !bytes_eq(rv.value, dv1) {
							kv_ok = false
						}
					} else if dseq == 3 {
						if rv.op != .delete || !bytes_eq(rv.key, dk0) || rv.value.len != 0 {
							kv_ok = false
						}
					} else {
						kv_ok = false
					}
					rks := rv.key.bytestr()
					if rv.op == .put {
						rvs := rv.value.bytestr()
						if rks in rec_del_kv {
							unsafe { rec_del_kv[rks].free() }
						}
						rec_del_kv[rks] = rvs
					} else if rv.op == .delete {
						if rks in rec_del_kv {
							unsafe { rec_del_kv[rks].free() }
							rec_del_kv.delete(rks)
						}
					}
					unsafe { rks.free() }
					dseq++
				}
				dp.destroy()
				if !dmore {
					break
				}
			}
			dk0_s := dk0.bytestr()
			if dk0_s in rec_del_kv || !kv_maps_equal(rec_del_kv, exp_del_kv) {
				kv_ok = false
			}
			unsafe {
				dk0_s.free()
				dk0.free()
				dv0.free()
				dk1.free()
				dv1.free()
			}

			int_out = i64(total_replayed)
			int_sec = i64(cj.last_seq())
			bool_out = first_more && !last_more
			bool_sec = kv_ok
		}
		'journal_compaction_expired_cursor' {
			total_n := int(ctx.when_int(case_id, 'int_input')!)
			comp_seq := u64(ctx.when_int(case_id, 'int_arg')!)
			cfg := mk_drift_cj_cfg(1, 8)
			mut cj := merkle.open_change_journal_memory(cfg)!
			defer {
				cj.destroy()
			}
			for i in 0 .. total_n {
				k := [u8(`c`), u8(`0` + i)]
				v := [u8(`v`), u8(`0` + i)]
				_ = cj.append_put(k, v)!
				unsafe {
					k.free()
					v.free()
				}
			}
			mut mt := merkle.new_merkle_tree(mk_drift_tree_cfg(1, 'drift.cj.v1', 16))!
			defer {
				mt.destroy()
			}
			snap_root := mt.root()!
			cj.compact_through(comp_seq, snap_root)!

			raw_sz := int(cj.size_bytes())
			mut raw := []u8{len: raw_sz, cap: raw_sz}
			defer {
				unsafe { raw.free() }
			}
			_ = cj.copy_raw_bytes_into(mut raw)!
			mut reopened := merkle.open_change_journal_memory_from_bytes(raw, cfg)!
			defer {
				reopened.destroy()
			}
			bool_out = reopened.compacted_through_seq() == comp_seq

			bg := bctx.background()
			mut valid_d := reopened.since(&bg, reopened.cursor_at_start(), 10)!
			int_out = i64(valid_d.len())
			valid_d.destroy()

			exp_cur := merkle.ChangeCursor{
				journal_id:     reopened.id()
				seq:            comp_seq - 1
				schema_version: 1
			}
			if mut d_exp := reopened.since(&bg, exp_cur, 10) {
				d_exp.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'journal_cursor_validation_and_cancel' {
			mut cj := merkle.open_change_journal_memory(mk_drift_cj_cfg(1, 8))!
			defer {
				cj.destroy()
			}
			k := [u8(`a`)]
			v := [u8(`1`)]
			defer {
				unsafe {
					k.free()
					v.free()
				}
			}
			_ = cj.append_put(k, v)!
			bg := bctx.background()

			fut_cur := merkle.ChangeCursor{
				journal_id:     cj.id()
				seq:            99
				schema_version: 1
			}
			if mut d1 := cj.since(&bg, fut_cur, 4) {
				d1.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			sch_cur := merkle.ChangeCursor{
				journal_id:     cj.id()
				seq:            0
				schema_version: 2
			}
			if mut d2 := cj.since(&bg, sch_cur, 4) {
				d2.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut bg2 := bctx.background()
			mut cctx, mut cancel_fn := bctx.with_cancel_bounded(mut bg2, 4, 4)!
			defer {
				cancel_fn.close()
				cctx.destroy()
				bg2.destroy()
			}
			cancel_fn.cancel()
			if mut d3 := cj.since(&cctx, cj.cursor_at_start(), 4) {
				d3.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'merkle_zero_and_unset' {
			max_ent := int(ctx.when_int(case_id, 'int_limit')!)
			if mut bad_t := merkle.new_merkle_tree(merkle.MerkleTreeConfig{}) {
				bad_t.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut zt := merkle.MerkleTree{}
			if _ := zt.root() {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}

			mut t := merkle.new_merkle_tree(mk_drift_tree_cfg(1, 'drift.cap.v1', max_ent))!
			defer {
				t.destroy()
			}
			for i in 0 .. max_ent {
				k := [u8(`m`), u8(`0` + i)]
				v := [u8(`v`), u8(`0` + i)]
				t.put(k, v)!
				unsafe {
					k.free()
					v.free()
				}
			}
			r_before := t.root()!
			k_over := [u8(`m`), `x`]
			v_over := [u8(`v`), `x`]
			defer {
				unsafe {
					k_over.free()
					v_over.free()
				}
			}
			if _ := t.put(k_over, v_over) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			r_after := t.root()!
			bool_out = t.len() == max_ent && r_before.equal(r_after)
		}
		'merkle_batch_dirty_ancestors_and_atomicity' {
			n := int(ctx.when_int(case_id, 'int_input')!)
			cap_lim := int(ctx.when_int(case_id, 'int_limit')!)
			cfg := mk_drift_tree_cfg(1, 'drift.batch.v1', n + 16)
			mut t_batch := merkle.new_merkle_tree(cfg)!
			mut t_oracle := merkle.new_merkle_tree(cfg)!
			defer {
				t_batch.destroy()
				t_oracle.destroy()
			}
			mut keys := [][]u8{len: n, cap: n}
			mut vals := [][]u8{len: n, cap: n}
			mut items := []merkle.BatchPutItem{len: n, cap: n}
			for i in 0 .. n {
				k := [u8(`b`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				v := [u8(`v`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				keys[i] = k
				vals[i] = v
				items[i] = merkle.BatchPutItem{
					key:   keys[i]
					value: vals[i]
				}
				t_oracle.put(keys[i], vals[i])!
			}
			defer {
				for i in 0 .. n {
					unsafe {
						keys[i].free()
						vals[i].free()
					}
				}
				keys.clear()
				vals.clear()
				unsafe {
					keys.free()
					vals.free()
					items.free()
				}
			}
			rep := t_batch.put_batch(items)!
			rb := t_batch.root()!
			ro := t_oracle.root()!
			mut pr := t_batch.prove(keys[0])!
			defer {
				pr.destroy()
			}
			merkle.verify_inclusion_proof(ro, 1, 'drift.batch.v1', keys[0], vals[0], &pr)!
			bool_out = rb.equal(ro) && t_batch.len() == n
			// Single-pass bottom-up hashes exact n leaves + (n - 1) internal nodes.
			bool_sec = rep.nodes_rehashed == n * 2 - 1

			// Strict error atomicity on transitory max_entries overflow + unset op.
			mut t_cap := merkle.new_merkle_tree(mk_drift_tree_cfg(1, 'drift.batch.cap.v1',
				cap_lim))!
			defer {
				t_cap.destroy()
			}
			for i in 0 .. cap_lim - 1 {
				t_cap.put(keys[i], vals[i])!
			}
			r_before := t_cap.root()!
			mut bad_unset := []merkle.MerkleBatchOp{len: 2, cap: 2}
			bad_unset[0] = merkle.MerkleBatchOp{
				kind:  .put
				key:   keys[cap_lim]
				value: vals[cap_lim]
			}
			bad_unset[1] = merkle.MerkleBatchOp{
				kind:  .unset
				key:   keys[0]
				value: vals[0]
			}
			defer {
				unsafe { bad_unset.free() }
			}
			if _ := t_cap.apply_batch(bad_unset) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// Transitory overflow: put(k_a) -> cap_lim, put(k_b) -> cap_lim + 1 (FAIL), remove(k_0) -> cap_lim.
			mut trans_ops := []merkle.MerkleBatchOp{len: 3, cap: 3}
			trans_ops[0] = merkle.MerkleBatchOp{
				kind:  .put
				key:   keys[cap_lim]
				value: vals[cap_lim]
			}
			trans_ops[1] = merkle.MerkleBatchOp{
				kind:  .put
				key:   keys[cap_lim + 1]
				value: vals[cap_lim + 1]
			}
			trans_ops[2] = merkle.MerkleBatchOp{
				kind: .remove
				key:  keys[0]
			}
			defer {
				unsafe { trans_ops.free() }
			}
			if _ := t_cap.apply_batch(trans_ops) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
			r_after := t_cap.root()!
			bool_tert = t_cap.len() == cap_lim - 1 && r_before.equal(r_after)
		}
		'merkle_subtree_wire_sync_and_tamper' {
			n := int(ctx.when_int(case_id, 'int_input')!)
			depth := int(ctx.when_int(case_id, 'int_limit')!)
			cfg := mk_drift_tree_cfg(1, 'drift.subtree.v1', n + 16)
			mut ta := merkle.new_merkle_tree(cfg)!
			mut tb := merkle.new_merkle_tree(cfg)!
			mut t_sch := merkle.new_merkle_tree(mk_drift_tree_cfg(2, 'drift.subtree.v1',
				n + 16))!
			defer {
				ta.destroy()
				tb.destroy()
				t_sch.destroy()
			}
			for i in 0 .. n {
				k := [u8(`s`), u8(`0` + (i / 10)), u8(`0` + (i % 10))]
				va := [u8(`a`), u8(`0` + (i % 10))]
				ta.put(k, va)!
				if i == 5 {
					vb := [u8(`b`), `5`]
					tb.put(k, vb)!
					unsafe { vb.free() }
				} else if i != 12 {
					tb.put(k, va)!
				}
				unsafe {
					k.free()
					va.free()
				}
			}
			kr := [u8(`z`), `9`, `9`]
			vr := [u8(`r`), `9`]
			defer {
				unsafe {
					kr.free()
					vr.free()
				}
			}
			tb.put(kr, vr)!

			lim := merkle.SubtreeLimits{
				max_depth:       depth
				max_nodes:       16
				max_key_bytes:   128
				max_total_bytes: 65536
			}
			mut q := []merkle.SubtreePrefix{cap: 64}
			mut q_dig := []merkle.MerkleDigest{cap: 64}
			q << merkle.root_subtree_prefix()
			q_dig << merkle.MerkleDigest{}
			defer {
				unsafe {
					q.free()
					q_dig.free()
				}
			}
			mut head := 0
			mut skipped := 0
			mut cnt_l := 0
			mut cnt_r := 0
			mut cnt_m := 0
			mut pinned_root := merkle.MerkleDigest{}
			mut strict_progress := true
			for head < q.len {
				pfx := q[head]
				exp_dig := q_dig[head]
				head++
				mut snap := tb.export_subtree(pfx, lim)!
				sz := snap.encoded_size()
				mut raw := []u8{len: sz, cap: sz}
				_ = snap.encode_into(mut raw)!
				snap.destroy()
				mut dec := merkle.decode_subtree_snapshot(raw, lim)!
				unsafe { raw.free() }
				mut sd := if head == 1 {
					ta.diff_subtree(&dec)!
				} else {
					ta.diff_subtree_checked(&dec, pinned_root, pfx, exp_dig)!
				}
				if head == 1 {
					pinned_root = sd.remote_tree_root()
				}
				dec.destroy()
				skipped += sd.subtrees_skipped()
				cnt_l += sd.only_in_local_count()
				cnt_r += sd.only_in_remote_count()
				cnt_m += sd.modified_count()
				for i in 0 .. sd.divergent_prefix_count() {
					npfx := sd.divergent_prefix_at(i)!
					if npfx.prefix_len <= pfx.prefix_len {
						strict_progress = false
					}
					q << npfx
					q_dig << sd.divergent_digest_at(i)!
				}
				sd.destroy()
			}
			mut oracle := ta.diff(&tb)!
			defer {
				oracle.destroy()
			}
			int_out = i64(cnt_m)
			int_sec = i64(cnt_l)
			int_tert = i64(cnt_r)
			bool_out = strict_progress && cnt_m == oracle.modified_count()
				&& cnt_l == oracle.only_in_left_count() && cnt_r == oracle.only_in_right_count()
			bool_sec = skipped > 0

			// Schema mismatch rejected + tampered serialized subtree rejected.
			mut root_snap := tb.export_subtree(merkle.root_subtree_prefix(), lim)!
			defer {
				root_snap.destroy()
			}
			if mut bad_sd := t_sch.diff_subtree(&root_snap) {
				bad_sd.destroy()
			} else {
				bool_tert = errors.code_of(err) == merkle.err_schema_mismatch
				errors.destroy_error(err)
			}
			rsz := root_snap.encoded_size()
			mut rraw := []u8{len: rsz, cap: rsz}
			defer {
				unsafe { rraw.free() }
			}
			_ = root_snap.encode_into(mut rraw)!
			rraw[116 + 'drift.subtree.v1'.len + 80 + 16] ^= 0x01
			if mut bad_dec := merkle.decode_subtree_snapshot(rraw, lim) {
				bad_dec.destroy()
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
			if text_out != '' {
				text_out.free()
			}
		}
	}
	ctx.check_projection(case_id, obs)!
	if !ctx.in_mutation {
		payload := json2.decode[json2.Any](obs)!
		ctx.record_observation_with_writes(case_id, payload, []string{})
	}
}

fn test_syncdata_merkle_contract() ! {
	cases := [
		'merkle-order-independent-root',
		'merkle-domain-and-schema-separation',
		'merkle-subtree-diff-pruning',
		'merkle-proof-verify-and-roundtrip',
		'merkle-proof-tamper-rejected',
		'merkle-journal-incremental-delta-sync',
		'merkle-journal-compaction-expired-cursor',
		'merkle-journal-cursor-validation-and-cancel',
		'merkle-zero-and-unset-rejected',
		'merkle-batch-dirty-ancestors-and-atomicity',
		'merkle-subtree-wire-sync-and-tamper',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'syncdata-merkle'
		test:     'tools.drift.tests.syncdata_merkle_drift_test#test_syncdata_merkle_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_merkle_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
