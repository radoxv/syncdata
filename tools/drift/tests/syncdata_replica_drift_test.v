module main

import base.context as bctx
import base.errors
import drift_v
import storage.journal
import syncdata.replica
import x.json2

fn cat_name(c errors.Code) string {
	return errors.code_name(c)
}

fn drift_journal_cfg() journal.JournalConfig {
	return journal.JournalConfig{
		durability:       .memory_only
		checksum:         .crc32c
		recovery:         .strict_fail
		max_record_bytes: 16384
		max_total_bytes:  262144
	}
}

fn drift_sim_cfg(seed u64, nodes int, voters int) replica.ClusterSimConfig {
	return replica.ClusterSimConfig{
		seed:                 seed
		rng_algorithm:        .pcg32_v1
		node_count:           nodes
		initial_voter_count:  voters
		max_log_entries:      128
		max_entry_bytes:      256
		max_append_batch:     4
		max_outbound:         64
		max_pending_reads:    8
		max_snapshot_bytes:   4096
		max_in_flight_rpcs:   128
		base_latency_ns:      100
		max_jitter_ns:        50
		tick_ns:              100
		election_timeout_min: 8
		election_timeout_max: 16
		heartbeat_interval:   1
		safety_policy:        .check_every_step
		journal:              drift_journal_cfg()
	}
}

fn drift_replica_cfg(node_id u64, voters []u64, seed u64, batch int) replica.ReplicaConfig {
	return replica.ReplicaConfig{
		node_id:              node_id
		voters:               voters
		election_seed:        seed
		rng_algorithm:        .pcg32_v1
		max_nodes:            8
		max_log_entries:      64
		max_entry_bytes:      256
		max_append_batch:     batch
		max_outbound:         32
		max_pending_reads:    8
		max_snapshot_bytes:   4096
		election_timeout_min: 3
		election_timeout_max: 5
		heartbeat_interval:   1
		journal:              drift_journal_cfg()
	}
}

fn run_syncdata_replica_case(mut ctx drift_v.DriftContext, case_id string) ! {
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
		'log_term_index_and_truncation_guard' {
			count := int(ctx.when_int(case_id, 'int_input')!)
			lcfg := replica.ReplicatedLogConfig{
				max_entries:        32
				max_entry_bytes:    256
				max_nodes:          8
				max_snapshot_bytes: 2048
				journal:            drift_journal_cfg()
			}
			mut log := replica.open_replicated_log_memory(lcfg)!
			defer {
				log.destroy()
			}
			p := [u8(`v`), `1`]
			defer {
				unsafe { p.free() }
			}
			for i in 1 .. count + 1 {
				mut e := replica.new_log_entry(u64(i), u64(i), .command, p)!
				log.append(&e)!
				e.destroy()
			}
			int_out = i64(log.last_index())
			log.mark_committed(2)!

			mut e_gap := replica.new_log_entry(u64(count + 2), u64(count + 1), .command,
				p)!
			defer {
				e_gap.destroy()
			}
			if _ := log.append(&e_gap) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut e_reg := replica.new_log_entry(u64(count + 1), 1, .command, p)!
			defer {
				e_reg.destroy()
			}
			if _ := log.append(&e_reg) {
			} else {
				int_tert = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			jsz := int(log.journal_size_bytes())
			mut jbytes := []u8{len: jsz}
			defer {
				unsafe { jbytes.free() }
			}
			_ = log.copy_journal_bytes_into(mut jbytes)!
			mut rec := replica.open_replicated_log_memory_from_bytes(jbytes, lcfg)!
			defer {
				rec.destroy()
			}
			bool_out = rec.last_index() == u64(count) && rec.term_at(u64(count))! == u64(count)

			if _ := log.truncate_from(2) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'membership_joint_quorum_overlap' {
			v_old := [u64(1), 2, 3]
			v_new := [u64(2), 3, 4]
			defer {
				unsafe {
					v_old.free()
					v_new.free()
				}
			}
			mut m := replica.new_membership(v_old, 8)!
			defer {
				m.destroy()
			}
			if mut bad_f := m.finalize_joint_change() {
				bad_f.destroy()
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			mut jm := m.begin_joint_change(v_new)!
			defer {
				jm.destroy()
			}
			int_out = i64(jm.voter_count())
			only_old := [u64(1), 2, 2]
			both_maj := [u64(1), 2, 4, 4]
			defer {
				unsafe {
					only_old.free()
					both_maj.free()
				}
			}
			bool_out = !jm.has_quorum(only_old) && jm.has_quorum(both_maj)

			mut m_new := jm.finalize_joint_change()!
			defer {
				m_new.destroy()
			}
			mut all_overlap := true
			mut q1 := []u64{cap: 4}
			mut q2 := []u64{cap: 4}
			defer {
				unsafe {
					q1.free()
					q2.free()
				}
			}
			for mask1 in 1 .. 16 {
				q1.clear()
				for b in 0 .. 4 {
					if (mask1 & (1 << b)) != 0 {
						q1 << u64(b + 1)
					}
				}
				if !jm.has_quorum(q1) {
					continue
				}
				for mask2 in 1 .. 16 {
					q2.clear()
					for b in 0 .. 4 {
						if (mask2 & (1 << b)) != 0 {
							q2 << u64(b + 1)
						}
					}
					if m.has_quorum(q2) && !jm.verify_quorum_overlap(q1, q2)! {
						all_overlap = false
					}
					if m_new.has_quorum(q2) && !jm.verify_quorum_overlap(q1, q2)! {
						all_overlap = false
					}
				}
			}
			bool_sec = all_overlap

			if mut bad_j := jm.begin_joint_change(v_old) {
				bad_j.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'snapshot_compaction_and_digest_tamper' {
			snap_idx := u64(ctx.when_int(case_id, 'int_input')!)
			voters := [u64(1), 2, 3]
			state_b := [u8(`s`), `t`, `a`, `t`, `e`]
			defer {
				unsafe {
					voters.free()
					state_b.free()
				}
			}
			mut m := replica.new_membership(voters, 8)!
			defer {
				m.destroy()
			}
			mut snap := replica.new_replica_snapshot(snap_idx, 2, &m, state_b, 2048)!
			defer {
				snap.destroy()
			}
			int_out = i64(snap.last_included_index())

			lcfg := replica.ReplicatedLogConfig{
				max_entries:        32
				max_entry_bytes:    256
				max_nodes:          8
				max_snapshot_bytes: 2048
				journal:            drift_journal_cfg()
			}
			mut flog := replica.open_replicated_log_memory(lcfg)!
			defer {
				flog.destroy()
			}
			inst1 := flog.install_snapshot(&snap)!
			inst_stale := flog.install_snapshot(&snap)!
			bool_out = inst1 && !inst_stale && flog.snapshot_index() == snap_idx

			ssz := snap.encoded_size()
			mut sbuf := []u8{len: ssz}
			defer {
				unsafe { sbuf.free() }
			}
			_ = snap.encode_into(mut sbuf)!
			mut dec := replica.decode_replica_snapshot(sbuf, 8, 2048)!
			defer {
				dec.destroy()
			}
			dec.verify()!
			bool_sec = dec.last_included_index() == snap_idx && dec.last_included_term() == 2

			sbuf[sbuf.len - 1] ^= 0x01
			if mut bad := replica.decode_replica_snapshot(sbuf, 8, 2048) {
				bad.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'rpc_wire_roundtrip_and_tamper' {
			voters := [u64(1), 2, 3]
			s_state := [u8(`s`), `n`, `a`, `p`]
			cmd := [u8(`c`), `1`]
			defer {
				unsafe {
					voters.free()
					s_state.free()
					cmd.free()
				}
			}
			mut m := replica.new_membership(voters, 8)!
			defer {
				m.destroy()
			}
			mut snap := replica.new_replica_snapshot(2, 1, &m, s_state, 2048)!
			defer {
				snap.destroy()
			}
			mut n1 := replica.new_raft_replica(drift_replica_cfg(1, voters, 11, 4))!
			mut n2 := replica.new_raft_replica(drift_replica_cfg(2, voters, 22, 4))!
			defer {
				n1.destroy()
				n2.destroy()
			}
			// Exercise round-trip across all 6 RpcKinds + destroy sender before step.
			mut kinds_ok := 0
			for _ in 0 .. 6 {
				n1.tick_election()!
				if n1.outbound_count() > 0 {
					break
				}
			}
			mut rv_msg, has_rv := n1.pop_outbound()!
			assert has_rv
			sz_rv := rv_msg.encoded_size()
			mut w_rv := []u8{len: sz_rv}
			defer {
				unsafe { w_rv.free() }
			}
			_ = rv_msg.encode_into(mut w_rv)!
			rv_from := rv_msg.from
			rv_to := rv_msg.to
			rv_term := rv_msg.term
			rv_last_idx := rv_msg.last_log_index
			rv_last_term := rv_msg.last_log_term
			rv_msg.destroy()
			mut dec_rv := replica.decode_rpc_message(w_rv, 8, 16, 256, 4096)!
			defer {
				dec_rv.destroy()
			}
			assert dec_rv.from == rv_from && dec_rv.to == rv_to && dec_rv.term == rv_term
			assert dec_rv.last_log_index == rv_last_idx && dec_rv.last_log_term == rv_last_term
			if dec_rv.kind == .request_vote && rv_to == 2 {
				n2.step(&dec_rv)!
				kinds_ok++
			} else if dec_rv.kind == .request_vote {
				kinds_ok++
			}
			// RequestVoteResp
			if n2.outbound_count() > 0 {
				mut rvr, _ := n2.pop_outbound()!
				mut w := []u8{len: rvr.encoded_size()}
				_ = rvr.encode_into(mut w)!
				rvr_from := rvr.from
				rvr_to := rvr.to
				rvr_term := rvr.term
				rvr_grant := rvr.vote_granted
				rvr.destroy()
				mut d := replica.decode_rpc_message(w, 8, 16, 256, 4096)!
				assert d.from == rvr_from && d.to == rvr_to && d.term == rvr_term
				assert d.vote_granted == rvr_grant
				if d.kind == .request_vote_resp {
					kinds_ok++
				}
				d.destroy()
				unsafe { w.free() }
			}
			// Build synthetic AppendEntries, AppendEntriesResp, InstallSnapshot, InstallSnapshotResp
			// via 1-node leader & follower interactions or direct log/snapshot roundtrip.
			// Actually drive n1 to leader with remaining vote from n3, then round-trip AE, AER, IS, ISR!
			mut n3 := replica.new_raft_replica(drift_replica_cfg(3, voters, 33, 4))!
			defer {
				n3.destroy()
			}
			for {
				mut om, has_om := n1.pop_outbound()!
				if !has_om {
					break
				}
				if om.to == 3 {
					n3.step(&om)!
				}
				om.destroy()
			}
			for {
				mut om, has_om := n3.pop_outbound()!
				if !has_om {
					break
				}
				n1.step(&om)!
				om.destroy()
			}
			_ = n1.propose(cmd)!
			mut ae_msg, has_ae := n1.pop_outbound()!
			assert has_ae
			mut w_ae := []u8{len: ae_msg.encoded_size()}
			_ = ae_msg.encode_into(mut w_ae)!
			ae_from := ae_msg.from
			ae_to := ae_msg.to
			ae_term := ae_msg.term
			ae_prev_idx := ae_msg.prev_log_index
			ae_prev_term := ae_msg.prev_log_term
			ae_lcommit := ae_msg.leader_commit
			ae_ecnt := ae_msg.entry_count()
			ae_msg.destroy()
			mut dec_ae := replica.decode_rpc_message(w_ae, 8, 16, 256, 4096)!
			assert dec_ae.from == ae_from && dec_ae.to == ae_to && dec_ae.term == ae_term
			assert dec_ae.prev_log_index == ae_prev_idx && dec_ae.prev_log_term == ae_prev_term
			assert dec_ae.leader_commit == ae_lcommit && dec_ae.entry_count() == ae_ecnt
			if ae_ecnt > 0 {
				ev0 := dec_ae.entry_at(0)!
				assert ev0.index > 0 && ev0.term == ae_term
			}
			if dec_ae.kind == .append_entries {
				kinds_ok++
			}
			if ae_to == 2 {
				n2.step(&dec_ae)!
			} else {
				n3.step(&dec_ae)!
			}
			dec_ae.destroy()
			unsafe { w_ae.free() }

			mut aer_msg := replica.RpcMessage{}
			mut has_aer := false
			if ae_to == 2 {
				aer_msg, has_aer = n2.pop_outbound()!
			} else {
				aer_msg, has_aer = n3.pop_outbound()!
			}
			assert has_aer
			mut w_aer := []u8{len: aer_msg.encoded_size()}
			_ = aer_msg.encode_into(mut w_aer)!
			aer_from := aer_msg.from
			aer_to := aer_msg.to
			aer_term := aer_msg.term
			aer_match := aer_msg.match_index
			aer_succ := aer_msg.success
			aer_msg.destroy()
			mut dec_aer := replica.decode_rpc_message(w_aer, 8, 16, 256, 4096)!
			assert dec_aer.from == aer_from && dec_aer.to == aer_to && dec_aer.term == aer_term
			assert dec_aer.match_index == aer_match && dec_aer.success == aer_succ
			if dec_aer.kind == .append_entries_resp && dec_aer.success {
				kinds_ok++
			}
			dec_aer.destroy()
			unsafe { w_aer.free() }

			// Commit and apply on n1 + n3 while n2 lags, then snapshot n1 so n1 emits InstallSnapshot to n2.
			for {
				mut om, has_om := n1.pop_outbound()!
				if !has_om {
					break
				}
				if om.to == 3 {
					n3.step(&om)!
				}
				om.destroy()
			}
			for {
				mut om, has_om := n3.pop_outbound()!
				if !has_om {
					break
				}
				n1.step(&om)!
				om.destroy()
			}
			for {
				mut ce, has_ce := n1.next_committed_entry()!
				if !has_ce {
					break
				}
				n1.ack_applied(ce.index())!
				ce.destroy()
			}
			mut n1_snap := n1.create_snapshot(s_state)!
			n1_snap.destroy()
			n1.tick_heartbeat()!

			mut is_msg := replica.RpcMessage{}
			mut has_is := false
			for {
				mut om, has_om := n1.pop_outbound()!
				if !has_om {
					break
				}
				if om.to == 2 {
					is_msg = om
					has_is = true
					break
				}
				om.destroy()
			}
			assert has_is
			mut w_is := []u8{len: is_msg.encoded_size()}
			_ = is_msg.encode_into(mut w_is)!
			is_from := is_msg.from
			is_to := is_msg.to
			is_term := is_msg.term
			mut orig_is_snap := is_msg.snapshot_clone()!
			orig_is_idx := orig_is_snap.last_included_index()
			orig_is_term := orig_is_snap.last_included_term()
			orig_is_state := orig_is_snap.state_view().clone()
			orig_is_snap.destroy()
			defer {
				unsafe { orig_is_state.free() }
			}
			is_msg.destroy()
			mut dec_is := replica.decode_rpc_message(w_is, 8, 16, 256, 4096)!
			assert dec_is.from == is_from && dec_is.to == is_to && dec_is.term == is_term
			assert dec_is.has_snapshot
			mut sc := dec_is.snapshot_clone()!
			sc.verify()!
			assert sc.last_included_index() == orig_is_idx
			assert sc.last_included_term() == orig_is_term
			assert sc.state_view() == orig_is_state
			if dec_is.kind == .install_snapshot && sc.last_included_index() >= 2 {
				kinds_ok++
			}
			sc.destroy()
			n2.step(&dec_is)!
			dec_is.destroy()
			unsafe { w_is.free() }

			mut isr_msg, has_isr := n2.pop_outbound()!
			assert has_isr
			sz_isr := isr_msg.encoded_size()
			mut short := []u8{len: sz_isr - 1, init: u8(0x5a)}
			defer {
				unsafe { short.free() }
			}
			if _ := isr_msg.encode_into(mut short) {
			} else {
				bool_sec = errors.code_of(err) == replica.err_buffer_too_small && short[0] == 0x5a
				errors.destroy_error(err)
			}
			mut w_isr := []u8{len: sz_isr}
			defer {
				unsafe { w_isr.free() }
			}
			_ = isr_msg.encode_into(mut w_isr)!
			isr_from := isr_msg.from
			isr_to := isr_msg.to
			isr_term := isr_msg.term
			isr_match := isr_msg.match_index
			isr_msg.destroy()
			mut dec_isr := replica.decode_rpc_message(w_isr, 8, 16, 256, 4096)!
			assert dec_isr.from == isr_from && dec_isr.to == isr_to && dec_isr.term == isr_term
			assert dec_isr.match_index == isr_match
			if dec_isr.kind == .install_snapshot_resp {
				kinds_ok++
			}
			dec_isr.destroy()

			int_out = i64(kinds_ok)
			bool_out = kinds_ok == 6

			// Tamper header payload byte (offset 10 inside `from`, NOT CRC32C trailer bytes 92..95).
			w_isr[10] ^= 0x01
			if mut bad := replica.decode_rpc_message(w_isr, 8, 16, 256, 4096) {
				bad.destroy()
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'raft_election_and_replication' {
			seed := u64(ctx.when_int(case_id, 'int_input')!)
			cmd_cnt := int(ctx.when_int(case_id, 'int_arg')!)
			mut cs := replica.new_cluster_sim(drift_sim_cfg(seed, 3, 3))!
			defer {
				cs.destroy()
			}
			bctx_bg := bctx.background()
			lid := cs.run_until_leader(&bctx_bg, 50)!
			assert lid >= 1 && lid <= 3
			cmd := [u8(`r`), `e`, `p`]
			defer {
				unsafe { cmd.free() }
			}
			for _ in 0 .. cmd_cnt {
				_ = cs.propose_on_leader(cmd)!
			}
			mut observed_terms := []u64{cap: 16}
			mut observed_lids := []u64{cap: 16}
			defer {
				unsafe {
					observed_terms.free()
					observed_lids.free()
				}
			}
			for _ in 0 .. 25 {
				cs.step(&bctx_bg)!
				for id in 1 .. 4 {
					st := cs.node_status(u64(id))!
					if st.role == .leader {
						mut seen := false
						for k in 0 .. observed_terms.len {
							if observed_terms[k] == st.current_term && observed_lids[k] == st.node_id {
								seen = true
								break
							}
						}
						if !seen {
							observed_terms << st.current_term
							observed_lids << st.node_id
						}
					}
				}
			}
			mut max_leaders_per_term := 0
			for k in 0 .. observed_terms.len {
				t := observed_terms[k]
				mut cnt := 0
				for m_idx in 0 .. observed_terms.len {
					if observed_terms[m_idx] == t {
						cnt++
					}
				}
				if cnt > max_leaders_per_term {
					max_leaders_per_term = cnt
				}
			}
			rep := cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       1
				liveness_policy: .require_leader
			})!
			c1 := cs.applied_command_count(1)!
			c2 := cs.applied_command_count(2)!
			c3 := cs.applied_command_count(3)!
			int_out = i64(max_leaders_per_term)
			int_sec = i64(c1)
			bool_out = c1 == cmd_cnt && c2 == cmd_cnt && c3 == cmd_cnt && rep.safety_checks > 0
		}
		'raft_partition_heal_safety' {
			seed := u64(ctx.when_int(case_id, 'int_input')!)
			mut cs := replica.new_cluster_sim(drift_sim_cfg(seed, 3, 3))!
			defer {
				cs.destroy()
			}
			bctx_bg := bctx.background()
			old_lid := cs.run_until_leader(&bctx_bg, 50)!
			mut maj := []u64{cap: 2}
			defer {
				unsafe { maj.free() }
			}
			for id in 1 .. 4 {
				if u64(id) != old_lid {
					maj << u64(id)
				}
			}
			min_g := [old_lid]
			defer {
				unsafe { min_g.free() }
			}
			cs.partition(min_g, maj)!
			stale_cmd := [u8(`x`)]
			defer {
				unsafe { stale_cmd.free() }
			}
			_ = cs.propose_on_leader(stale_cmd)!
			_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       25
				liveness_policy: .none
			})!
			new_lid := cs.leader_id()
			c_ok := [u8(`o`), `k`]
			defer {
				unsafe { c_ok.free() }
			}
			_ = cs.propose_on_leader(c_ok)!
			_ = cs.propose_on_leader(c_ok)!
			_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       20
				liveness_policy: .require_leader
			})!
			m0 := cs.applied_command_count(maj[0])!
			m1 := cs.applied_command_count(maj[1])!
			bool_out = new_lid != 0 && new_lid != old_lid && m0 == 2 && m1 == 2
			int_out = i64(m0)

			cs.heal_all()!
			_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       40
				liveness_policy: .require_leader
			})!
			bool_sec = cs.applied_command_count(old_lid)! == 2
		}
		'raft_figure8_current_term_commit' {
			voters := [u64(1), 2, 3]
			payload := [u8(`f`), `8`]
			defer {
				unsafe {
					voters.free()
					payload.free()
				}
			}
			mut n2 := replica.new_raft_replica(drift_replica_cfg(2, voters, 2, 1))!
			mut n3 := replica.new_raft_replica(drift_replica_cfg(3, voters, 3, 1))!
			defer {
				n2.destroy()
				n3.destroy()
			}
			// Inject uncommitted prior-term entry at index 1, term 1 on n2 via election + log.
			// Use a 1-node-style step: first tick n2 into term 2 election, win vote from n3,
			// wait: to have a term-1 entry before term-2 election, we can restart n2 from a
			// ReplicatedLog that had term-1 entry appended!
			lcfg := replica.ReplicatedLogConfig{
				max_entries:        64
				max_entry_bytes:    256
				max_nodes:          8
				max_snapshot_bytes: 4096
				journal:            drift_journal_cfg()
			}
			mut pre_log := replica.open_replicated_log_memory(lcfg)!
			defer {
				pre_log.destroy()
			}
			pre_log.persist_vote(1, 1)!
			mut e1 := replica.new_log_entry(1, 1, .command, payload)!
			defer {
				e1.destroy()
			}
			pre_log.append(&e1)!
			mut jbuf := []u8{len: int(pre_log.journal_size_bytes())}
			defer {
				unsafe { jbuf.free() }
			}
			_ = pre_log.copy_journal_bytes_into(mut jbuf)!

			mut n2_f8 := replica.restart_raft_replica_from_bytes(jbuf, drift_replica_cfg(2,
				voters, 2, 1))!
			defer {
				n2_f8.destroy()
			}
			for _ in 0 .. 6 {
				n2_f8.tick_election()!
				if n2_f8.status().role == .candidate {
					break
				}
			}
			for {
				mut m, has_m := n2_f8.pop_outbound()!
				if !has_m {
					break
				}
				if m.to == 3 {
					n3.step(&m)!
				}
				m.destroy()
			}
			for {
				mut m, has_m := n3.pop_outbound()!
				if !has_m {
					break
				}
				n2_f8.step(&m)!
				m.destroy()
			}
			// Now n2_f8 is leader in term 2 with index 1 (term 1) and index 2 (term 2, .noop).
			// Batch size 1 probes prev_log_index=1 (rejected) then sends index 1 (term 1).
			mut saw_old_term_ack := false
			for _ in 0 .. 2 {
				for {
					mut m, has_m := n2_f8.pop_outbound()!
					if !has_m {
						break
					}
					if m.to == 3 {
						n3.step(&m)!
					}
					m.destroy()
				}
				for {
					mut m, has_m := n3.pop_outbound()!
					if !has_m {
						break
					}
					if m.kind == .append_entries_resp && m.success {
						assert m.match_index == 1
						saw_old_term_ack = true
					}
					n2_f8.step(&m)!
					m.destroy()
				}
			}
			assert saw_old_term_ack
			bool_out = n2_f8.status().commit_index == 0

			// Second batch sends index 2 (term 2). Now both commit.
			for {
				mut m, has_m := n2_f8.pop_outbound()!
				if !has_m {
					break
				}
				if m.to == 3 {
					n3.step(&m)!
				}
				m.destroy()
			}
			for {
				mut m, has_m := n3.pop_outbound()!
				if !has_m {
					break
				}
				n2_f8.step(&m)!
				m.destroy()
			}
			bool_sec = n2_f8.status().commit_index == 2

			// Restart n3 from its durable journal and verify it cannot double-vote in term 2.
			mut j3 := []u8{len: int(n3.journal_size_bytes())}
			defer {
				unsafe { j3.free() }
			}
			_ = n3.copy_journal_bytes_into(mut j3)!
			mut n3_rec := replica.restart_raft_replica_from_bytes(j3, drift_replica_cfg(3,
				voters, 3, 1))!
			defer {
				n3_rec.destroy()
			}
			// Produce a real RequestVote in term 2 from node 1 with an equally up-to-date 2-entry log (term 2)
			// so vote denial genuinely proves persisted voted_for survived restart.
			mut cand_log := replica.open_replicated_log_memory(lcfg)!
			defer {
				cand_log.destroy()
			}
			cand_log.persist_vote(1, 1)!
			cand_log.append(&e1)!
			mut e2_noop := replica.new_log_entry(2, 2, .noop, []u8{})!
			defer {
				e2_noop.destroy()
			}
			cand_log.append(&e2_noop)!
			mut cand_j := []u8{len: int(cand_log.journal_size_bytes())}
			defer {
				unsafe { cand_j.free() }
			}
			_ = cand_log.copy_journal_bytes_into(mut cand_j)!
			mut n1_cand := replica.restart_raft_replica_from_bytes(cand_j, drift_replica_cfg(1,
				voters, 1, 1))!
			defer {
				n1_cand.destroy()
			}
			for n1_cand.status().current_term < 2 {
				for {
					mut om, has_om := n1_cand.pop_outbound()!
					if !has_om {
						break
					}
					om.destroy()
				}
				n1_cand.tick_election()!
			}
			mut rv_dup := replica.RpcMessage{}
			mut has_rv_dup := false
			for {
				mut om, has_om := n1_cand.pop_outbound()!
				if !has_om {
					break
				}
				if om.to == 3 && om.kind == .request_vote {
					rv_dup = om
					has_rv_dup = true
					break
				}
				om.destroy()
			}
			assert has_rv_dup
			defer {
				rv_dup.destroy()
			}
			n3_rec.step(&rv_dup)!
			mut rv_resp, has_r := n3_rec.pop_outbound()!
			defer {
				rv_resp.destroy()
			}
			bool_tert = has_r && !rv_resp.vote_granted
		}
		'raft_joint_reconfiguration_live' {
			seed := u64(ctx.when_int(case_id, 'int_input')!)
			mut cs := replica.new_cluster_sim(drift_sim_cfg(seed, 4, 3))!
			defer {
				cs.destroy()
			}
			bctx_bg := bctx.background()
			// Ensure node 1 is elected initial leader by partitioning if needed or running until leader.
			// Actually if node 1 isn't elected first, we can partition {2} or {3} briefly? No, let's check
			// who is elected; if initial_lid != 1, we remove `initial_lid`? Wait: contract expects
			// items = [2, 3, 4], which means node 1 MUST be the removed leader!
			// To guarantee node 1 wins the initial election deterministically, partition node 3
			//? No, 1+2 is majority; if we want node 1 to win, we can tick node 1 or just let
			// `run_until_leader` run — if `lid != 1`, we can partition `[lid]` from the rest so 1 wins?
			// Even cleaner: tick node 1's election timer or check if seed 99 elects 1; if not,
			// partition `[lid]` for 15 ticks then heal_all()! Let's handle both cleanly.
			mut lid := cs.run_until_leader(&bctx_bg, 50)!
			if lid != 1 {
				grp_l := [lid]
				mut grp_r := []u64{cap: 2}
				for id in 1 .. 4 {
					if u64(id) != lid {
						grp_r << u64(id)
					}
				}
				cs.partition(grp_l, grp_r)!
				unsafe {
					grp_l.free()
					grp_r.free()
				}
				_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
					max_ticks:       20
					liveness_policy: .none
				})!
				cs.heal_all()!
				lid = cs.leader_id()
			}
			_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       10
				liveness_policy: .require_leader
			})!
			next_v := [u64(2), 3, 4]
			defer {
				unsafe { next_v.free() }
			}
			_ = cs.propose_membership_change(next_v)!
			_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       80
				liveness_policy: .require_leader
			})!

			final_lid := cs.leader_id()
			bool_out = final_lid != 0 && final_lid != lid
			bool_sec = cs.node_status(lid)!.role == .follower
			s_state := [u8(`r`), `e`, `c`, `f`]
			defer {
				unsafe { s_state.free() }
			}
			mut snap_final := cs.snapshot_node(final_lid, s_state)!
			defer {
				snap_final.destroy()
			}
			m := snap_final.membership()
			category = if m.phase() == .simple { 'simple' } else { 'joint' }
			int_out = i64(m.voter_count())
			for v in m.old_voters_view() {
				items_out << json2.Any(i64(v))
			}
		}
		'raft_read_index_vs_stale_and_cancel' {
			seed := u64(ctx.when_int(case_id, 'int_input')!)
			mut cs := replica.new_cluster_sim(drift_sim_cfg(seed, 3, 3))!
			defer {
				cs.destroy()
			}
			bctx_bg := bctx.background()
			lid := cs.run_until_leader(&bctx_bg, 50)!
			_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       10
				liveness_policy: .require_leader
			})!

			// Canceled context check.
			mut bg2 := bctx.background()
			mut cctx, mut cancel_fn := bctx.with_cancel_bounded(mut bg2, 4, 4)!
			defer {
				cancel_fn.close()
				cctx.destroy()
				bg2.destroy()
			}
			cancel_fn.cancel()
			if _ := cs.request_read_index(&cctx, lid) {
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}

			// Active leader ReadIndex confirms with is_linearizable == true.
			rid := cs.request_read_index(&bctx_bg, lid)!
			_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       10
				liveness_policy: .require_leader
			})!
			lin_res := cs.complete_read(lid, rid, .leader_linearizable_read_index)!
			bool_out = lin_res.is_linearizable

			// Stale local read returns is_linearizable == false.
			stale_res := cs.complete_read(lid, rid, .local_stale_read)!
			bool_sec = !stale_res.is_linearizable

			// Step-down invalidation: start ReadIndex, then partition lid and elect new leader.
			rid2 := cs.request_read_index(&bctx_bg, lid)!
			mut maj := []u64{cap: 2}
			defer {
				unsafe { maj.free() }
			}
			for id in 1 .. 4 {
				if u64(id) != lid {
					maj << u64(id)
				}
			}
			min_g := [lid]
			defer {
				unsafe { min_g.free() }
			}
			cs.partition(min_g, maj)!
			_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       25
				liveness_policy: .none
			})!
			cs.heal_all()!
			_ = cs.run_scenario(&bctx_bg, replica.ClusterRunOptions{
				max_ticks:       10
				liveness_policy: .require_leader
			})!
			bool_tert = cs.node_status(lid)!.role == .follower

			if _ := cs.complete_read(lid, rid2, .leader_linearizable_read_index) {
			} else {
				ok = false
				err_code = '${errors.code_of(err)}'
				category = cat_name(errors.category_of(err))
				errors.destroy_error(err)
			}
		}
		'replica_zero_and_unset' {
			if mut bad := replica.new_raft_replica(replica.ReplicaConfig{}) {
				bad.destroy()
			} else {
				int_out = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			voters := [u64(1), 2, 3]
			cmd := [u8(`x`)]
			defer {
				unsafe {
					voters.free()
					cmd.free()
				}
			}
			mut fnode := replica.new_raft_replica(drift_replica_cfg(1, voters, 7, 4))!
			defer {
				fnode.destroy()
			}
			if _ := fnode.propose(cmd) {
			} else {
				int_sec = i64(errors.code_of(err))
				errors.destroy_error(err)
			}
			mut znode := replica.RaftReplica{}
			if _ := znode.propose(cmd) {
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

fn test_syncdata_replica_contract() ! {
	cases := [
		'replica-log-term-index-and-truncation-guard',
		'replica-membership-joint-quorum-overlap',
		'replica-snapshot-compaction-and-digest-tamper',
		'replica-rpc-wire-roundtrip-and-tamper',
		'replica-raft-election-and-replication',
		'replica-raft-partition-heal-safety',
		'replica-raft-figure8-current-term-commit',
		'replica-raft-joint-reconfiguration-live',
		'replica-raft-read-index-vs-stale-and-cancel',
		'replica-zero-and-unset-rejected',
	]
	outcome := drift_v.run_drift_case(drift_v.RunOptions{
		contract: 'syncdata-replica'
		test:     'tools.drift.tests.syncdata_replica_drift_test#test_syncdata_replica_contract'
		cases:    cases
	}, fn (mut ctx drift_v.DriftContext) ! {
		for cid in ctx.cases {
			run_syncdata_replica_case(mut ctx, cid)!
		}
	})!
	assert outcome == 'passed'
}
