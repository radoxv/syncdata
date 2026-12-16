module clock

import base.errors

fn assert_err_code(err IError, expected int) {
	code := errors.code_of(err)
	errors.destroy_error(err)
	assert code == expected
}

fn test_replica_id_and_dot_validation() ! {
	if _ := new_replica_id(0) {
		assert false
	} else {
		assert_err_code(err, err_invalid_replica_id)
	}

	z_rep := ReplicaId{}
	assert !z_rep.is_valid()
	assert z_rep.value() == 0

	r1 := new_replica_id(1)!
	r2 := new_replica_id(2)!
	assert r1.is_valid()
	assert r1.value() == 1
	assert r1.equal(r1)
	assert !r1.equal(r2)
	assert !z_rep.equal(z_rep)
	assert r1.compare(r2) == -1
	assert r2.compare(r1) == 1
	assert r1.compare(r1) == 0

	if _ := new_dot(z_rep, 1) {
		assert false
	} else {
		assert_err_code(err, err_invalid_dot)
	}
	if _ := new_dot(r1, 0) {
		assert false
	} else {
		assert_err_code(err, err_invalid_dot)
	}

	d1 := new_dot(r1, 1)!
	d2 := new_dot(r1, 2)!
	d3 := new_dot(r2, 1)!
	assert d1.is_valid()
	assert d1.replica_id().equal(r1)
	assert d1.counter() == 1
	assert d1.equal(d1)
	assert !d1.equal(d2)
	assert d1.compare(d2) == -1
	assert d2.compare(d1) == 1
	assert d1.compare(d3) == -1
}

fn test_lamport_clock_causal_and_overflow_atomicity() ! {
	r1 := new_replica_id(1)!
	r2 := new_replica_id(2)!

	if _ := new_lamport_clock(LamportClockConfig{}) {
		assert false
	} else {
		assert_err_code(err, err_invalid_replica_id)
	}
	if _ := new_lamport_clock(LamportClockConfig{
		replica_id:  r1
		max_counter: 0
	}) {
		assert false
	} else {
		assert_err_code(err, err_invalid_config)
	}

	mut zc := LamportClock{}
	assert !zc.is_initialized()
	if _ := zc.tick() {
		assert false
	} else {
		assert_err_code(err, err_uninitialized)
	}

	mut c1 := new_lamport_clock(LamportClockConfig{
		replica_id:  r1
		max_counter: 4
	})!
	defer {
		c1.destroy()
	}
	assert c1.is_initialized()
	assert c1.replica_id().equal(r1)
	assert c1.value() == 0

	t1 := c1.tick()!
	assert t1.counter() == 1
	remote := new_lamport_timestamp(3, r2)!
	t2 := c1.receive(remote)!
	assert t2.counter() == 4
	assert t1.compare_total(t2)! == -1

	// Overflow on tick leaves state unchanged
	if _ := c1.tick() {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert c1.value() == 4

	// Overflow on receive leaves state unchanged
	if _ := c1.receive(remote) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert c1.value() == 4

	// Invalid remote leaves state unchanged
	if _ := c1.receive(LamportTimestamp{}) {
		assert false
	} else {
		assert_err_code(err, err_invalid_timestamp)
	}
	assert c1.value() == 4

	c1.destroy()
	c1.destroy()
	assert !c1.is_initialized()
}

fn test_vector_clock_ops_bounds_and_roundtrip() ! {
	r1 := new_replica_id(1)!
	r2 := new_replica_id(2)!
	r3 := new_replica_id(3)!

	cfg := VectorClockConfig{
		max_replicas: 2
		max_counter:  5
	}
	mut a := new_vector_clock(cfg)!
	mut b := new_vector_clock(cfg)!
	defer {
		a.destroy()
		b.destroy()
	}

	_ = a.increment(r2)!
	_ = a.increment(r1)!
	assert a.len() == 2
	assert a.get(r1) == 1
	assert a.get(r2) == 1
	assert a.get(r3) == 0

	// max_replicas cap atomicity on increment and observe
	if _ := a.increment(r3) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert a.len() == 2

	d_r3 := new_dot(r3, 1)!
	if _ := a.observe(d_r3) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert a.len() == 2

	// max_counter cap atomicity on observe and increment
	d_over := new_dot(r1, 6)!
	if _ := a.observe(d_over) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert a.get(r1) == 1

	// merge cap atomicity
	_ = b.increment(r3)!
	if _ := a.merge(&b) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert a.len() == 2 && a.get(r3) == 0

	// Canonical binary round-trip
	sz := a.encoded_size()
	assert sz == 12 + 2 * 16
	mut short := []u8{len: sz - 1, init: u8(0xAA)}
	defer {
		unsafe { short.free() }
	}
	if _ := a.encode_into(mut short) {
		assert false
	} else {
		assert_err_code(err, err_buffer_too_small)
	}
	assert short[0] == 0xAA

	mut buf := []u8{len: sz}
	defer {
		unsafe { buf.free() }
	}
	written := a.encode_into(mut buf)!
	assert written == sz

	mut dec := decode_vector_clock(buf, cfg)!
	defer {
		dec.destroy()
	}
	assert dec.compare(&a)! == .equal

	// Tamper checks
	mut bad_magic := buf.clone()
	defer {
		unsafe { bad_magic.free() }
	}
	bad_magic[0] = u8(`X`)
	if mut d_bad := decode_vector_clock(bad_magic, cfg) {
		d_bad.destroy()
		assert false
	} else {
		assert_err_code(err, err_corrupt_encoding)
	}

	mut bad_flags := buf.clone()
	defer {
		unsafe { bad_flags.free() }
	}
	bad_flags[8] = 1
	if mut d_bad := decode_vector_clock(bad_flags, cfg) {
		d_bad.destroy()
		assert false
	} else {
		assert_err_code(err, err_corrupt_encoding)
	}

	mut trailing := []u8{len: sz + 1}
	defer {
		unsafe { trailing.free() }
	}
	for i in 0 .. sz {
		trailing[i] = buf[i]
	}
	if mut d_bad := decode_vector_clock(trailing, cfg) {
		d_bad.destroy()
		assert false
	} else {
		assert_err_code(err, err_corrupt_encoding)
	}

	// Non-increasing replica order in binary
	mut unsorted := buf.clone()
	defer {
		unsafe { unsorted.free() }
	}
	// Swap replica_id of entry 0 (1) and entry 1 (2)
	unsorted[12] = 2
	unsorted[28] = 1
	if mut d_bad := decode_vector_clock(unsorted, cfg) {
		d_bad.destroy()
		assert false
	} else {
		assert_err_code(err, err_corrupt_encoding)
	}
}

fn test_hlc_monotonic_skew_and_unix() ! {
	r1 := new_replica_id(1)!
	r2 := new_replica_id(2)!

	// physical_ns_from_unix bounds
	ns := physical_ns_from_unix(1_700_000_000, 123_456_789)!
	assert ns == u64(1_700_000_000) * 1_000_000_000 + 123_456_789
	if _ := physical_ns_from_unix(-1, 0) {
		assert false
	} else {
		assert_err_code(err, err_invalid_timestamp)
	}
	if _ := physical_ns_from_unix(0, 1_000_000_000) {
		assert false
	} else {
		assert_err_code(err, err_invalid_timestamp)
	}
	if _ := physical_ns_from_unix(max_i64, 0) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}
	max_ns := physical_ns_from_unix(18_446_744_073, 709_551_615)!
	assert max_ns == max_u64
	if _ := physical_ns_from_unix(18_446_744_073, 709_551_616) {
		assert false
	} else {
		assert_err_code(err, err_overflow)
	}

	mut hlc := new_hybrid_clock(HybridClockConfig{
		replica_id:  r1
		max_skew_ns: 1000
		max_logical: 2
		skew_policy: .strict_reject
	}, 1_000_000)!
	defer {
		hlc.destroy()
	}

	t1 := hlc.tick(1_000_000)!
	assert t1.physical_ns() == 1_000_000 && t1.logical() == 1
	// Backward physical reading within skew holds l_ns and increments logical
	t2 := hlc.tick(999_500)!
	assert t2.physical_ns() == 1_000_000 && t2.logical() == 2
	assert t1.compare(t2)! == -1

	// Logical overflow fails atomically
	if _ := hlc.tick(1_000_000) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert hlc.last().equal(t2)

	// Local drift beyond max_skew_ns rejected under strict_reject
	if _ := hlc.tick(998_000) {
		assert false
	} else {
		assert_err_code(err, err_clock_skew_exceeded)
	}
	assert hlc.last().equal(t2)

	// Remote future skew rejected
	far_remote := new_hybrid_timestamp(1_005_000, 0, r2)!
	if _ := hlc.receive(far_remote, 1_000_000) {
		assert false
	} else {
		assert_err_code(err, err_clock_skew_exceeded)
	}
	assert hlc.last().equal(t2)

	// Timestamp canonical 20-byte round-trip
	mut ts_buf := []u8{len: hybrid_timestamp_bytes}
	defer {
		unsafe { ts_buf.free() }
	}
	n := t2.encode_into(mut ts_buf)!
	assert n == hybrid_timestamp_bytes
	dec_t := decode_hybrid_timestamp(ts_buf)!
	assert dec_t.equal(t2)

	// Zero replica in encoded timestamp rejected
	ts_buf[12] = 0
	if _ := decode_hybrid_timestamp(ts_buf) {
		assert false
	} else {
		assert_err_code(err, err_corrupt_encoding)
	}
}

fn hlc_worker(hlc_in HybridClock, worker_id u64, iters int) int {
	mut hlc := hlc_in
	mut prev := hlc.last()
	remote_rep := new_replica_id(100 + worker_id) or {
		errors.destroy_error(err)
		return 0
	}
	for i in 0 .. iters {
		pt := u64(1_000_000) + u64(i * 10)
		t := hlc.tick(pt) or {
			errors.destroy_error(err)
			return 0
		}
		if (t.compare(prev) or {
			errors.destroy_error(err)
			return 0
		}) <= 0 {
			return 0
		}
		prev = t
		rem := new_hybrid_timestamp(pt + 5, 0, remote_rep) or {
			errors.destroy_error(err)
			return 0
		}
		t2 := hlc.receive(rem, pt + 5) or {
			errors.destroy_error(err)
			return 0
		}
		if (t2.compare(prev) or {
			errors.destroy_error(err)
			return 0
		}) <= 0 {
			return 0
		}
		prev = t2
		_ = hlc.last()
	}
	return 1
}

fn test_hlc_concurrent_threads_tsan() ! {
	r1 := new_replica_id(1)!
	mut hlc := new_hybrid_clock(HybridClockConfig{
		replica_id:  r1
		max_skew_ns: 1_000_000
		max_logical: 10_000
		skew_policy: .reject_remote_only
	}, 1_000_000)!
	defer {
		hlc.destroy()
	}

	num_workers := 4
	mut threads := []thread int{cap: num_workers}
	defer {
		unsafe { threads.free() }
	}
	for w in 0 .. num_workers {
		threads << spawn hlc_worker(hlc, u64(w), 100)
	}
	mut ok_count := 0
	for t in threads {
		ok_count += t.wait()
	}
	assert ok_count == num_workers
}

fn test_dvv_compaction_bounds_and_decode_tamper() ! {
	r1 := new_replica_id(1)!
	r2 := new_replica_id(2)!
	cfg := DotContextConfig{
		max_replicas:     2
		max_pending_dots: 2
		max_counter:      10
	}
	mut dvv := new_dotted_version_vector(cfg)!
	defer {
		dvv.destroy()
	}

	d1_2 := new_dot(r1, 2)!
	d1_3 := new_dot(r1, 3)!
	d1_5 := new_dot(r1, 5)!
	dvv.observe(d1_2)!
	dvv.observe(d1_3)!
	assert dvv.pending_dot_count() == 2

	// max_pending_dots cap atomicity
	if _ := dvv.observe(d1_5) {
		assert false
	} else {
		assert_err_code(err, err_limit_exceeded)
	}
	assert dvv.pending_dot_count() == 2

	// Fill gap (1, 1) -> compacts 1..3 into base
	d1_1 := new_dot(r1, 1)!
	dvv.observe(d1_1)!
	assert dvv.pending_dot_count() == 0
	assert dvv.contiguous_counter(r1) == 3

	// Out-of-order pending on r2 + canonical encode/decode
	d2_3 := new_dot(r2, 3)!
	dvv.observe(d2_3)!
	assert dvv.pending_dot_count() == 1
	sz := dvv.encoded_size()
	mut buf := []u8{len: sz}
	defer {
		unsafe { buf.free() }
	}
	_ = dvv.encode_into(mut buf)!
	mut dec := decode_dotted_version_vector(buf, cfg)!
	defer {
		dec.destroy()
	}
	assert dec.compare(&dvv)! == .equal

	// Tamper pending dot counter from 3 to 1 (immediately compactable with base[r2]==0)
	// Offset: 16 header + 16*1 base + 8 replica = 40
	mut compactable := buf.clone()
	defer {
		unsafe { compactable.free() }
	}
	compactable[40] = 1
	if mut bad := decode_dotted_version_vector(compactable, cfg) {
		bad.destroy()
		assert false
	} else {
		assert_err_code(err, err_corrupt_encoding)
	}
}

struct ClockFuzzRng {
mut:
	state u64
}

fn (mut r ClockFuzzRng) next() u64 {
	mut x := r.state
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	r.state = x
	return x
}

fn test_clock_wire_u64_limits_and_untrusted_property() ! {
	r1 := new_replica_id(1)!
	r2 := new_replica_id(2)!

	// Regression: limits > max_u32 (and near max_int) must NOT truncate via u32(limit) == 0
	// or overflow signed int in clock_codec_limits!
	wide_limit := if sizeof(int) > 4 { max_int } else { max_i32 }
	vc_big_cfg := VectorClockConfig{
		max_replicas: wide_limit
		max_counter:  1000
	}
	mut vc := new_vector_clock(vc_big_cfg)!
	defer {
		vc.destroy()
	}
	_ = vc.increment(r1)!
	_ = vc.increment(r2)!
	vc_sz := vc.encoded_size()
	mut vc_raw := []u8{len: vc_sz, cap: vc_sz}
	defer {
		unsafe { vc_raw.free() }
	}
	_ = vc.encode_into(mut vc_raw)!
	mut vc_dec := decode_vector_clock(vc_raw, vc_big_cfg)!
	defer {
		vc_dec.destroy()
	}
	assert vc_dec.compare(&vc)! == .equal

	dvv_big_cfg := DotContextConfig{
		max_replicas:     wide_limit
		max_pending_dots: wide_limit
		max_counter:      1000
	}
	mut dvv := new_dotted_version_vector(dvv_big_cfg)!
	defer {
		dvv.destroy()
	}
	dvv.observe(new_dot(r1, 1)!)!
	dvv.observe(new_dot(r2, 3)!)!
	dvv_sz := dvv.encoded_size()
	mut dvv_raw := []u8{len: dvv_sz, cap: dvv_sz}
	defer {
		unsafe { dvv_raw.free() }
	}
	_ = dvv.encode_into(mut dvv_raw)!
	mut dvv_dec := decode_dotted_version_vector(dvv_raw, dvv_big_cfg)!
	defer {
		dvv_dec.destroy()
	}
	assert dvv_dec.compare(&dvv)! == .equal

	// Exhaustive truncation + randomized bit-flip fuzzing on SVC1 & SDV1 frames (0 panics, 0 leaks).
	vc_lim := VectorClockConfig{
		max_replicas: 16
		max_counter:  1000
	}
	dvv_lim := DotContextConfig{
		max_replicas:     16
		max_pending_dots: 16
		max_counter:      1000
	}
	for trunc_len in 0 .. vc_sz {
		if mut d := decode_vector_clock(vc_raw[..trunc_len], vc_lim) {
			d.destroy()
			assert false
		} else {
			errors.destroy_error(err)
		}
	}
	for trunc_len in 0 .. dvv_sz {
		if mut d := decode_dotted_version_vector(dvv_raw[..trunc_len], dvv_lim) {
			d.destroy()
			assert false
		} else {
			errors.destroy_error(err)
		}
	}

	mut rng := ClockFuzzRng{
		state: 0x51a9c3e701234567
	}
	mut scratch_vc := []u8{len: vc_sz, cap: vc_sz}
	mut scratch_dvv := []u8{len: dvv_sz, cap: dvv_sz}
	defer {
		unsafe {
			scratch_vc.free()
			scratch_dvv.free()
		}
	}
	for _ in 0 .. 120 {
		for j in 0 .. vc_sz {
			scratch_vc[j] = vc_raw[j]
		}
		flips := int(rng.next() % 3) + 1
		for _ in 0 .. flips {
			idx := int(rng.next() % u64(vc_sz))
			mask := u8(1 << (rng.next() & 7))
			scratch_vc[idx] ^= mask
		}
		if mut d := decode_vector_clock(scratch_vc, vc_lim) {
			assert d.len() <= vc_lim.max_replicas
			d.destroy()
		} else {
			errors.destroy_error(err)
		}

		for j in 0 .. dvv_sz {
			scratch_dvv[j] = dvv_raw[j]
		}
		dflips := int(rng.next() % 3) + 1
		for _ in 0 .. dflips {
			idx := int(rng.next() % u64(dvv_sz))
			mask := u8(1 << (rng.next() & 7))
			scratch_dvv[idx] ^= mask
		}
		if mut d := decode_dotted_version_vector(scratch_dvv, dvv_lim) {
			assert d.replica_count() <= dvv_lim.max_replicas
			assert d.pending_dot_count() <= dvv_lim.max_pending_dots
			d.destroy()
		} else {
			errors.destroy_error(err)
		}
	}
}
