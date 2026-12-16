// Bounded per-peer delta-interval tracking and indexed ChangeSet export for
// LocalReplica and SharedReplica, with coalescing recency slab, zero-tombstone
// backward-shift open-addressed hash index, per-peer incarnation fencing,
// causal acknowledgment frontiers, sibling-reduction tracking, and fail-closed
// GC / causal-removal / compaction guards.
//
// Complexity: candidate discovery is O(d) (vs O(N) full-replica scan) for d
// distinct changed keys when 16*d < N (with O(1) entry_hint fast-hit and
// O(log N) fallback per stale hint), crossing over adaptively to a sequential
// inline mut_seq scan when 16*d >= N. When a historical plain ACK lacks an exact
// causal frontier, export_changeset_for_peer_since falls back to an O(N) full
// peer_vv scan for causal completeness. End-to-end export also clones r.dvv
// (O(|dvv|)) and any causal base frontier (O(|vv|)), orders candidates
// (O(d log d)), filters siblings, and copies payload bytes.
module syncdata

import base.errors
import memory
import syncdata.clock

const max_delta_intervals_cap = max_i32 / 4

// DeltaOverflowPolicy governs DeltaIntervalBuffer behavior when max_intervals distinct
// keys are retained and a new distinct key mutation arrives.
// Zero value .unset fails closed with err_invalid_config.
// Note: under .reject_when_full with zero registered peers, compact_acknowledged()
// returns 0 without discarding history; register and acknowledge at least one peer
// before compacting to reclaim capacity.
pub enum DeltaOverflowPolicy {
	unset
	evict_oldest
	reject_when_full
}

// DeltaIntervalConfig configures explicit bounds and overflow policy for DeltaIntervalBuffer
// and per-peer delta-interval tracking on LocalReplica / SharedReplica (zero hidden defaults).
pub struct DeltaIntervalConfig {
pub:
	max_peers       int
	max_intervals   int
	max_key_bytes   int
	overflow_policy DeltaOverflowPolicy
}

// validate verifies strictly positive limits, overflow-safe capacities, and non-unset policy.
pub fn (c DeltaIntervalConfig) validate() ! {
	if c.max_peers <= 0 || c.max_peers > max_i32 || c.max_intervals <= 0
		|| c.max_intervals > max_delta_intervals_cap || c.max_key_bytes <= 0
		|| c.max_key_bytes > max_i32 || c.overflow_policy == .unset {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid delta interval config')
	}
}

// PeerDeltaWatermark reports the current acknowledgment watermark, incarnation fencing token,
// and plain-export sync status for one peer.
// needs_resync reflects the plain export_changeset_for_peer path (including gc_barrier_seq);
// export_changeset_for_peer_since may still succeed past gc_barrier_seq when peer_vv dominates
// gc_horizon and ack_seq >= max(compacted_through_seq, removal_barrier_seq).
// pending_keys reports the retained key count in (ack_seq, head_seq] when needs_resync is false,
// or 0 when needs_resync is true.
pub struct PeerDeltaWatermark {
pub:
	peer_id      clock.ReplicaId
	ack_seq      u64
	incarnation  u64
	pending_keys int
	needs_resync bool
}

// DeltaIntervalStats reports bounded utilization, watermark positions, and heap RAM of a
// DeltaIntervalBuffer.
pub struct DeltaIntervalStats {
pub:
	head_seq              u64
	compacted_through_seq u64
	gc_barrier_seq        u64
	removal_barrier_seq   u64
	retained_keys         int
	max_intervals         int
	peer_count            int
	max_peers             int
	evicted_count         u64
	approx_ram_bytes      u64
}

struct DeltaKeyRef {
	key        []u8
	is_reduced bool
}

struct DeltaKeyBuf {
mut:
	data []u8
}

// DeltaKeyInterval is an owned canonical sorted list of distinct keys mutated in the
// interval (from_seq, exported_seq] exported from a standalone DeltaIntervalBuffer.
// Single owner; call destroy() idempotently under -gc none.
pub struct DeltaKeyInterval {
	from_seq_val     u64
	exported_seq_val u64
	initialized      bool
mut:
	keys []DeltaKeyBuf
}

// is_valid reports whether ki is initialized and not destroyed.
pub fn (ki &DeltaKeyInterval) is_valid() bool {
	return ki.initialized
}

// from_seq returns the exclusive starting watermark sequence of ki.
pub fn (ki &DeltaKeyInterval) from_seq() u64 {
	return ki.from_seq_val
}

// exported_seq returns the inclusive ending sequence watermark to acknowledge after apply.
pub fn (ki &DeltaKeyInterval) exported_seq() u64 {
	return ki.exported_seq_val
}

// len returns the number of distinct mutated keys carried by ki.
pub fn (ki &DeltaKeyInterval) len() int {
	return ki.keys.len
}

// key_at returns a borrowed view of the i-th key in canonical ascending byte order.
pub fn (ki &DeltaKeyInterval) key_at(i int) ![]u8 {
	if !ki.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta key interval')
	}
	if i < 0 || i >= ki.keys.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'delta key interval index out of bounds')
	}
	return ki.keys[i].data
}

// destroy frees ki's owned key buffers idempotently under -gc none.
pub fn (mut ki DeltaKeyInterval) destroy() {
	if !ki.initialized {
		return
	}
	for i in 0 .. ki.keys.len {
		if ki.keys[i].data.cap > 0 {
			unsafe { ki.keys[i].data.free() }
		}
	}
	if ki.keys.cap > 0 {
		unsafe { ki.keys.free() }
	}
	ki = DeltaKeyInterval{}
}

// PeerDeltaExport pairs an indexed delta ChangeSet with the exact sequence interval
// (from_seq, exported_seq], peer incarnation fencing token, and optional causal base
// frontier enforced by apply_peer_delta.
// Single owner; call destroy() idempotently under -gc none.
pub struct PeerDeltaExport {
	from_seq_val          u64
	exported_seq_val      u64
	peer_incarnation_val  u64
	has_base_frontier_val bool
	initialized           bool
mut:
	base_frontier clock.VectorClock
	cs            ChangeSet
}

// is_valid reports whether pe holds an initialized export and valid ChangeSet.
pub fn (pe &PeerDeltaExport) is_valid() bool {
	return pe.initialized && pe.cs.is_valid()
}

// from_seq returns the exclusive peer watermark sequence at export time.
pub fn (pe &PeerDeltaExport) from_seq() u64 {
	return pe.from_seq_val
}

// exported_seq returns the inclusive sequence watermark the peer should acknowledge after applying changeset().
pub fn (pe &PeerDeltaExport) exported_seq() u64 {
	return pe.exported_seq_val
}

// peer_incarnation returns the peer's monotonic fencing incarnation at export time.
pub fn (pe &PeerDeltaExport) peer_incarnation() u64 {
	return pe.peer_incarnation_val
}

// has_base_frontier reports whether pe carries an exact causal base frontier prerequisite.
pub fn (pe &PeerDeltaExport) has_base_frontier() bool {
	return pe.initialized && pe.has_base_frontier_val
}

// len returns the number of delta entries in changeset().
pub fn (pe &PeerDeltaExport) len() int {
	return pe.cs.len()
}

// changeset returns a zero-allocation borrowed reference to the exported ChangeSet.
// Note: raw SCS1 ChangeSet wire encoding does not carry from_seq or base_frontier;
// transports crossing peer restarts must fence incarnations via peer_incarnation() /
// ack_delta_peer_with_vv() or apply via LocalReplica.apply_peer_delta().
pub fn (pe &PeerDeltaExport) changeset() &ChangeSet {
	return &pe.cs
}

// apply_to applies pe to target via target.apply_peer_delta, enforcing causal base_frontier
// before merging pe's ChangeSet context.
pub fn (pe &PeerDeltaExport) apply_to(mut target LocalReplica) !ApplyReport {
	return target.apply_peer_delta(pe)
}

// destroy frees pe's owned ChangeSet and base frontier idempotently under -gc none.
pub fn (mut pe PeerDeltaExport) destroy() {
	if !pe.initialized {
		return
	}
	if pe.has_base_frontier_val {
		pe.base_frontier.destroy()
	}
	pe.cs.destroy()
	pe = PeerDeltaExport{}
}

struct DeltaNode {
mut:
	seq           u64
	reduction_seq u64
	hash          u64
	key           []u8
	entry_hint    i32
	prev          i32
	next          i32
	next_free     i32
	used          bool
}

struct DeltaPeerSlot {
mut:
	peer_id            clock.ReplicaId
	ack_seq            u64
	incarnation        u64
	has_frontier       bool
	ack_frontier_exact bool
	ack_frontier       clock.VectorClock
}

// DeltaIntervalBuffer is a bounded, coalescing recency-ordered delta-interval index
// with per-peer acknowledgment watermarks, monotonic incarnation fencing, and causal
// frontier tracking. Hot keys coalesce in O(1) without duplicate slots; exporting for
// a peer at watermark w visits only the d keys with seq > w.
// Single owner; call destroy() idempotently under -gc none.
pub struct DeltaIntervalBuffer {
	cfg         DeltaIntervalConfig
	hash_seed   u64
	initialized bool
mut:
	head_seq_val          u64
	next_incarnation_val  u64
	compacted_through_val u64
	gc_barrier_val        u64
	removal_barrier_val   u64
	evicted_count_val     u64
	key_bytes_total       u64
	has_head_vv           bool
	head_vv               clock.VectorClock
	len_val               int
	head_idx              i32
	tail_idx              i32
	free_head             i32
	nodes                 []DeltaNode
	buckets               []i32
	peers                 []DeltaPeerSlot
}

fn delta_mix_u64(v u64) u64 {
	mut h := v
	if h == 0 {
		h = u64(0x9e3779b97f4a7c15)
	}
	h ^= h >> 30
	h ^= h << 27
	h ^= h >> 31
	h ^= h << 13
	h ^= h >> 7
	h ^= h << 17
	if h == 0 {
		h = u64(0x9e3779b97f4a7c15)
	}
	return h
}

fn delta_config_seed(cfg DeltaIntervalConfig) u64 {
	s0 := u64(0x9e3779b97f4a7c15) ^ (u64(cfg.max_intervals) << 21) ^ (u64(cfg.max_peers) << 7) ^ u64(cfg.max_key_bytes) ^ (u64(cfg.overflow_policy) << 53)
	return delta_mix_u64(s0)
}

fn delta_hash_key_seeded(key []u8, seed u64) u64 {
	mut h := seed ^ u64(key.len)
	for i, b in key {
		h ^= u64(b) ^ (u64(i & 0xff) << 8)
		h ^= h << 13
		h ^= h >> 7
		h ^= h << 17
		if h == 0 {
			h = seed
		}
	}
	return delta_mix_u64(h)
}

fn delta_find_peer(peers []DeltaPeerSlot, peer clock.ReplicaId) (int, bool) {
	pv := peer.value()
	mut lo := 0
	mut hi := peers.len
	for lo < hi {
		mid := lo + (hi - lo) / 2
		v := peers[mid].peer_id.value()
		if v == pv {
			return mid, true
		}
		if v < pv {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, false
}

fn sort_int_prefix(mut a []int, n int) {
	if n <= 1 {
		return
	}
	for start := (n / 2) - 1; start >= 0; start-- {
		mut root := start
		for {
			left := root * 2 + 1
			if left >= n {
				break
			}
			mut swap := root
			if a[swap] < a[left] {
				swap = left
			}
			right := left + 1
			if right < n && a[swap] < a[right] {
				swap = right
			}
			if swap == root {
				break
			}
			tmp := a[root]
			a[root] = a[swap]
			a[swap] = tmp
			root = swap
		}
	}
	for end := n - 1; end > 0; end-- {
		tmp := a[end]
		a[end] = a[0]
		a[0] = tmp
		mut root := 0
		for {
			left := root * 2 + 1
			if left >= end {
				break
			}
			mut swap := root
			if a[swap] < a[left] {
				swap = left
			}
			right := left + 1
			if right < end && a[swap] < a[right] {
				swap = right
			}
			if swap == root {
				break
			}
			t := a[root]
			a[root] = a[swap]
			a[swap] = t
			root = swap
		}
	}
}

fn sort_key_bufs(mut keys []DeltaKeyBuf) {
	n := keys.len
	if n <= 1 {
		return
	}
	for start := (n / 2) - 1; start >= 0; start-- {
		mut root := start
		for {
			left := root * 2 + 1
			if left >= n {
				break
			}
			mut swap := root
			if cmp_bytes(keys[swap].data, keys[left].data) < 0 {
				swap = left
			}
			right := left + 1
			if right < n && cmp_bytes(keys[swap].data, keys[right].data) < 0 {
				swap = right
			}
			if swap == root {
				break
			}
			tmp := keys[root]
			keys[root] = keys[swap]
			keys[swap] = tmp
			root = swap
		}
	}
	for end := n - 1; end > 0; end-- {
		tmp := keys[end]
		keys[end] = keys[0]
		keys[0] = tmp
		mut root := 0
		for {
			left := root * 2 + 1
			if left >= end {
				break
			}
			mut swap := root
			if cmp_bytes(keys[swap].data, keys[left].data) < 0 {
				swap = left
			}
			right := left + 1
			if right < end && cmp_bytes(keys[swap].data, keys[right].data) < 0 {
				swap = right
			}
			if swap == root {
				break
			}
			t := keys[root]
			keys[root] = keys[swap]
			keys[swap] = t
			root = swap
		}
	}
}

// new_delta_interval_buffer constructs an empty validated DeltaIntervalBuffer.
pub fn new_delta_interval_buffer(cfg DeltaIntervalConfig) !DeltaIntervalBuffer {
	cfg.validate()!
	return DeltaIntervalBuffer{
		cfg:                  cfg
		hash_seed:            delta_config_seed(cfg)
		initialized:          true
		next_incarnation_val: 1
		head_idx:             -1
		tail_idx:             -1
		free_head:            -1
		nodes:                []DeltaNode{}
		buckets:              []i32{}
		peers:                []DeltaPeerSlot{}
	}
}

// is_initialized reports whether b was constructed validly and not destroyed.
pub fn (b &DeltaIntervalBuffer) is_initialized() bool {
	return b.initialized
}

// head_seq returns the latest monotonic delta sequence recorded in b (0 if empty/uninitialized).
pub fn (b &DeltaIntervalBuffer) head_seq() u64 {
	if !b.initialized {
		return 0
	}
	return b.head_seq_val
}

// compacted_through_seq returns the highest sequence no longer retained due to compaction or eviction.
pub fn (b &DeltaIntervalBuffer) compacted_through_seq() u64 {
	if !b.initialized {
		return 0
	}
	return b.compacted_through_val
}

// gc_barrier_seq returns the latest sequence at which a tombstone GC barrier was recorded (0 if none).
pub fn (b &DeltaIntervalBuffer) gc_barrier_seq() u64 {
	if !b.initialized {
		return 0
	}
	return b.gc_barrier_val
}

// removal_barrier_seq returns the latest sequence at which an unrepresented causal key removal
// (kept.len == 0) occurred (0 if none).
pub fn (b &DeltaIntervalBuffer) removal_barrier_seq() u64 {
	if !b.initialized {
		return 0
	}
	return b.removal_barrier_val
}

// retained_key_count returns the number of distinct keys currently retained in b.
pub fn (b &DeltaIntervalBuffer) retained_key_count() int {
	if !b.initialized {
		return 0
	}
	return b.len_val
}

// peer_count returns the number of currently registered peers in b.
pub fn (b &DeltaIntervalBuffer) peer_count() int {
	if !b.initialized {
		return 0
	}
	return b.peers.len
}

fn delta_checked_add(a u64, b u64) u64 {
	return memory.checked_add_u64(a, b) or {
		errors.destroy_error(err)
		max_u64
	}
}

fn delta_checked_mul(a u64, b u64) u64 {
	return memory.checked_mul_u64(a, b) or {
		errors.destroy_error(err)
		max_u64
	}
}

// stats returns bounded utilization, watermark, and approximate heap RAM metrics for b.
pub fn (b &DeltaIntervalBuffer) stats() DeltaIntervalStats {
	if !b.initialized {
		return DeltaIntervalStats{}
	}
	node_bytes := delta_checked_mul(u64(b.nodes.cap), u64(sizeof(DeltaNode)))
	bucket_bytes := delta_checked_mul(u64(b.buckets.cap), u64(sizeof(i32)))
	peer_bytes := delta_checked_mul(u64(b.peers.cap), u64(sizeof(DeltaPeerSlot)))
	mut total := delta_checked_add(node_bytes, bucket_bytes)
	total = delta_checked_add(total, peer_bytes)
	total = delta_checked_add(total, b.key_bytes_total)
	return DeltaIntervalStats{
		head_seq:              b.head_seq_val
		compacted_through_seq: b.compacted_through_val
		gc_barrier_seq:        b.gc_barrier_val
		removal_barrier_seq:   b.removal_barrier_val
		retained_keys:         b.len_val
		max_intervals:         b.cfg.max_intervals
		peer_count:            b.peers.len
		max_peers:             b.cfg.max_peers
		evicted_count:         b.evicted_count_val
		approx_ram_bytes:      total
	}
}

fn (b &DeltaIntervalBuffer) find_slot(key []u8, h u64) i32 {
	if b.buckets.len == 0 {
		return -1
	}
	mask := u64(b.buckets.len - 1)
	mut pos := int(h & mask)
	for {
		slot := b.buckets[pos]
		if slot < 0 {
			return -1
		}
		if b.nodes[slot].hash == h && bytes_equal(b.nodes[slot].key, key) {
			return slot
		}
		pos = int((u64(pos) + 1) & mask)
	}
	return -1
}

fn (mut b DeltaIntervalBuffer) hash_insert(slot i32) {
	mask := u64(b.buckets.len - 1)
	mut pos := int(b.nodes[slot].hash & mask)
	for b.buckets[pos] >= 0 {
		pos = int((u64(pos) + 1) & mask)
	}
	b.buckets[pos] = slot
}

fn (mut b DeltaIntervalBuffer) hash_remove(slot i32) {
	blen := b.buckets.len
	if blen == 0 {
		return
	}
	mask := u64(blen - 1)
	mut pos := int(b.nodes[slot].hash & mask)
	for {
		cur := b.buckets[pos]
		if cur < 0 {
			return
		}
		if cur == slot {
			break
		}
		pos = int((u64(pos) + 1) & mask)
	}
	// Knuth Algorithm R backward-shift deletion: zero tombstones, constant probe length.
	mut hole := pos
	mut scan := int((u64(hole) + 1) & mask)
	for {
		cand := b.buckets[scan]
		if cand < 0 {
			b.buckets[hole] = -1
			return
		}
		home := int(b.nodes[cand].hash & mask)
		dist_hole := if hole >= home { hole - home } else { hole + blen - home }
		dist_scan := if scan >= home { scan - home } else { scan + blen - home }
		if dist_hole < dist_scan {
			b.buckets[hole] = cand
			hole = scan
		}
		scan = int((u64(scan) + 1) & mask)
	}
}

fn (mut b DeltaIntervalBuffer) ensure_bucket_cap(target_len int) {
	if b.buckets.len > 0 && target_len * 2 <= b.buckets.len {
		return
	}
	mut new_cap := if b.buckets.len == 0 { 32 } else { b.buckets.len * 2 }
	for new_cap < target_len * 2 {
		new_cap *= 2
	}
	mut next := []i32{len: new_cap, cap: new_cap, init: i32(-1)}
	mask := u64(new_cap - 1)
	mut cur := b.head_idx
	for cur >= 0 {
		mut pos := int(b.nodes[cur].hash & mask)
		for next[pos] >= 0 {
			pos = int((u64(pos) + 1) & mask)
		}
		next[pos] = cur
		cur = b.nodes[cur].next
	}
	if b.buckets.cap > 0 {
		unsafe { b.buckets.free() }
	}
	b.buckets = next
}

fn (mut b DeltaIntervalBuffer) acquire_slot() i32 {
	if b.free_head >= 0 {
		slot := b.free_head
		b.free_head = b.nodes[slot].next_free
		b.nodes[slot].next_free = -1
		return slot
	}
	old_len := b.nodes.len
	mut next_len := if old_len == 0 { 16 } else { old_len * 2 }
	if next_len > b.cfg.max_intervals {
		next_len = b.cfg.max_intervals
	}
	mut next := []DeltaNode{len: next_len, cap: next_len}
	for i in 0 .. old_len {
		next[i] = b.nodes[i]
	}
	for i in old_len .. next_len {
		next[i] = DeltaNode{
			entry_hint: -1
			prev:       -1
			next:       -1
			next_free:  if i + 1 < next_len { i32(i + 1) } else { i32(-1) }
			used:       false
		}
	}
	if b.nodes.cap > 0 {
		unsafe { b.nodes.free() }
	}
	b.nodes = next
	slot := i32(old_len)
	b.free_head = b.nodes[slot].next_free
	b.nodes[slot].next_free = -1
	return slot
}

fn (mut b DeltaIntervalBuffer) unlink_node(slot i32) {
	p := b.nodes[slot].prev
	n := b.nodes[slot].next
	if p >= 0 {
		b.nodes[p].next = n
	} else {
		b.head_idx = n
	}
	if n >= 0 {
		b.nodes[n].prev = p
	} else {
		b.tail_idx = p
	}
	b.nodes[slot].prev = -1
	b.nodes[slot].next = -1
}

fn (mut b DeltaIntervalBuffer) link_tail(slot i32) {
	b.nodes[slot].prev = b.tail_idx
	b.nodes[slot].next = -1
	if b.tail_idx >= 0 {
		b.nodes[b.tail_idx].next = slot
	} else {
		b.head_idx = slot
	}
	b.tail_idx = slot
}

fn (mut b DeltaIntervalBuffer) release_slot(slot i32) {
	b.hash_remove(slot)
	b.unlink_node(slot)
	b.key_bytes_total -= u64(b.nodes[slot].key.len)
	if b.nodes[slot].key.cap > 0 {
		unsafe { b.nodes[slot].key.free() }
	}
	b.nodes[slot].key = []u8{}
	b.nodes[slot].seq = 0
	b.nodes[slot].reduction_seq = 0
	b.nodes[slot].hash = 0
	b.nodes[slot].entry_hint = -1
	b.nodes[slot].used = false
	b.nodes[slot].next_free = b.free_head
	b.free_head = slot
	b.len_val--
}

fn (mut b DeltaIntervalBuffer) remove_key_if_present(key []u8) {
	if !b.initialized || key.len == 0 || b.len_val == 0 {
		return
	}
	h := delta_hash_key_seeded(key, b.hash_seed)
	slot := b.find_slot(key, h)
	if slot >= 0 {
		b.release_slot(slot)
	}
}

fn (mut b DeltaIntervalBuffer) touch_key_at_seq(key []u8, seq u64, hint i32, is_reduced bool) {
	h := delta_hash_key_seeded(key, b.hash_seed)
	existing := b.find_slot(key, h)
	if existing >= 0 {
		b.nodes[existing].seq = seq
		if is_reduced && seq > b.nodes[existing].reduction_seq {
			b.nodes[existing].reduction_seq = seq
		}
		if hint >= 0 {
			b.nodes[existing].entry_hint = hint
		}
		if existing != b.tail_idx {
			b.unlink_node(existing)
			b.link_tail(existing)
		}
		return
	}
	if b.len_val >= b.cfg.max_intervals {
		if b.cfg.overflow_policy == .reject_when_full {
			return
		}
		old := b.head_idx
		old_seq := b.nodes[old].seq
		b.release_slot(old)
		if old_seq > b.compacted_through_val {
			b.compacted_through_val = old_seq
		}
		b.evicted_count_val++
	}
	b.ensure_bucket_cap(b.len_val + 1)
	slot := b.acquire_slot()
	b.nodes[slot].seq = seq
	b.nodes[slot].reduction_seq = if is_reduced { seq } else { u64(0) }
	b.nodes[slot].hash = h
	b.nodes[slot].key = clone_bytes(key)
	b.nodes[slot].entry_hint = hint
	b.nodes[slot].used = true
	b.key_bytes_total += u64(key.len)
	b.len_val++
	b.hash_insert(slot)
	b.link_tail(slot)
}

fn (mut b DeltaIntervalBuffer) replace_head_vv(vv clock.VectorClock) {
	if b.has_head_vv {
		b.head_vv.destroy()
	}
	b.head_vv = vv
	b.has_head_vv = true
}

fn (b &DeltaIntervalBuffer) can_accept_single_key(key []u8) ! {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'delta key must be non-empty')
	}
	if key.len > b.cfg.max_key_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'delta key exceeds max_key_bytes')
	}
	if b.head_seq_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'delta interval sequence counter exhausted')
	}
	if b.cfg.overflow_policy == .reject_when_full && b.len_val >= b.cfg.max_intervals {
		h := delta_hash_key_seeded(key, b.hash_seed)
		if b.find_slot(key, h) < 0 {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'delta interval buffer is full')
		}
	}
}

fn (b &DeltaIntervalBuffer) can_accept_batch(changed []DeltaKeyRef, changed_len int, removed []DeltaKeyRef, removed_len int) ! {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if b.head_seq_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'delta interval sequence counter exhausted')
	}
	for i in 0 .. changed_len {
		k := changed[i].key
		if k.len == 0 {
			return errors.new_literal(err_invalid_input, .invalid_input, 'delta key must be non-empty')
		}
		if k.len > b.cfg.max_key_bytes {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'delta key exceeds max_key_bytes')
		}
		if i > 0 && cmp_bytes(changed[i - 1].key, k) >= 0 {
			return errors.new_literal(err_invalid_input, .invalid_input, 'delta batch changed keys must be strictly sorted and distinct')
		}
	}
	for i in 0 .. removed_len {
		k := removed[i].key
		if k.len == 0 {
			return errors.new_literal(err_invalid_input, .invalid_input, 'delta removed key must be non-empty')
		}
		if i > 0 && cmp_bytes(removed[i - 1].key, k) >= 0 {
			return errors.new_literal(err_invalid_input, .invalid_input, 'delta batch removed keys must be strictly sorted and distinct')
		}
	}
	mut ci := 0
	mut ri := 0
	for ci < changed_len && ri < removed_len {
		cmp := cmp_bytes(changed[ci].key, removed[ri].key)
		if cmp == 0 {
			return errors.new_literal(err_invalid_input, .invalid_input, 'delta batch changed and removed keys overlap')
		}
		if cmp < 0 {
			ci++
		} else {
			ri++
		}
	}
	if b.cfg.overflow_policy == .reject_when_full {
		mut rem_present := 0
		for i in 0 .. removed_len {
			k := removed[i].key
			if b.find_slot(k, delta_hash_key_seeded(k, b.hash_seed)) >= 0 {
				rem_present++
			}
		}
		mut new_needed := 0
		for i in 0 .. changed_len {
			k := changed[i].key
			if b.find_slot(k, delta_hash_key_seeded(k, b.hash_seed)) < 0 {
				new_needed++
			}
		}
		if b.len_val - rem_present + new_needed > b.cfg.max_intervals {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'delta interval buffer is full')
		}
	}
}

fn (mut b DeltaIntervalBuffer) commit_single_key(key []u8, hint i32, has_vv bool, vv_snap clock.VectorClock) u64 {
	b.head_seq_val++
	if has_vv {
		b.replace_head_vv(vv_snap)
	}
	b.touch_key_at_seq(key, b.head_seq_val, hint, false)
	return b.head_seq_val
}

fn (mut b DeltaIntervalBuffer) commit_batch(changed []DeltaKeyRef, changed_len int, removed []DeltaKeyRef, removed_len int, advance_gc_barrier bool, advance_removal_barrier bool, has_vv bool, vv_snap clock.VectorClock) {
	for i in 0 .. removed_len {
		b.remove_key_if_present(removed[i].key)
	}
	if changed_len == 0 && !advance_gc_barrier && !advance_removal_barrier {
		if has_vv {
			mut unused := vv_snap
			unused.destroy()
		}
		return
	}
	b.head_seq_val++
	if has_vv {
		b.replace_head_vv(vv_snap)
	}
	if advance_gc_barrier {
		b.gc_barrier_val = b.head_seq_val
	}
	if advance_removal_barrier {
		b.removal_barrier_val = b.head_seq_val
	}
	for i in 0 .. changed_len {
		b.touch_key_at_seq(changed[i].key, b.head_seq_val, -1, changed[i].is_reduced)
	}
}

// record_key records a mutation to key in b, coalescing any existing slot for key in O(1),
// and returns the new monotonic delta sequence number.
// Fails atomically with err_limit_exceeded under .reject_when_full without mutating b.
pub fn (mut b DeltaIntervalBuffer) record_key(key []u8) !u64 {
	b.can_accept_single_key(key)!
	return b.commit_single_key(key, -1, false, clock.VectorClock{})
}

// record_gc_barrier advances b's delta sequence and records a tombstone GC stability barrier,
// forcing peers with ack_seq < gc_barrier_seq to fail closed with err_unsafe_gc_horizon.
pub fn (mut b DeltaIntervalBuffer) record_gc_barrier() !u64 {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if b.head_seq_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'delta interval sequence counter exhausted')
	}
	b.head_seq_val++
	b.gc_barrier_val = b.head_seq_val
	return b.head_seq_val
}

fn (mut b DeltaIntervalBuffer) register_peer_internal(peer clock.ReplicaId, initial_ack_seq u64, has_explicit_vv bool, explicit_vv &clock.VectorClock) ! {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if !peer.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid peer replica id')
	}
	if has_explicit_vv && !explicit_vv.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized peer version vector')
	}
	if initial_ack_seq > b.head_seq_val {
		return errors.new_literal(err_invalid_input, .invalid_input, 'initial peer ack_seq exceeds head_seq')
	}
	idx, found := delta_find_peer(b.peers, peer)
	if found {
		return errors.new_literal(err_invalid_input, .invalid_input, 'peer already registered in delta interval buffer')
	}
	if b.peers.len >= b.cfg.max_peers {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'delta interval max_peers reached')
	}
	if b.next_incarnation_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'peer incarnation counter exhausted')
	}
	mut has_f := false
	mut f_exact := false
	mut f_vv := clock.VectorClock{}
	if initial_ack_seq == 0 {
		has_f = false
		f_exact = true
	} else if has_explicit_vv {
		if initial_ack_seq == b.head_seq_val && b.has_head_vv {
			h_dom := explicit_vv.dominates(&b.head_vv) or { return map_clock_err(err) }
			if !h_dom {
				return errors.new_literal(err_interval_expired, .conflict, 'peer version vector does not dominate head frontier for initial ack_seq')
			}
		}
		f_vv = explicit_vv.clone() or { return map_clock_err(err) }
		has_f = true
		f_exact = true
	} else if initial_ack_seq == b.head_seq_val && b.has_head_vv {
		f_vv = b.head_vv.clone() or { return map_clock_err(err) }
		has_f = true
		f_exact = true
	} else {
		has_f = false
		f_exact = false
	}
	inc := b.next_incarnation_val
	b.next_incarnation_val++
	mut next := []DeltaPeerSlot{len: b.peers.len + 1, cap: b.peers.len + 1}
	for i in 0 .. idx {
		next[i] = b.peers[i]
	}
	next[idx] = DeltaPeerSlot{
		peer_id:            peer
		ack_seq:            initial_ack_seq
		incarnation:        inc
		has_frontier:       has_f
		ack_frontier_exact: f_exact
		ack_frontier:       f_vv
	}
	for i in idx .. b.peers.len {
		next[i + 1] = b.peers[i]
	}
	if b.peers.cap > 0 {
		unsafe { b.peers.free() }
	}
	b.peers = next
}

// register_peer adds a tracked peer initialized at initial_ack_seq (<= head_seq) with incarnation 1.
pub fn (mut b DeltaIntervalBuffer) register_peer(peer clock.ReplicaId, initial_ack_seq u64) ! {
	return b.register_peer_internal(peer, initial_ack_seq, false, unsafe { &clock.VectorClock(nil) })
}

// unregister_peer removes a previously registered peer from b.
pub fn (mut b DeltaIntervalBuffer) unregister_peer(peer clock.ReplicaId) ! {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if !peer.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid peer replica id')
	}
	idx, found := delta_find_peer(b.peers, peer)
	if !found {
		return errors.new_literal(err_peer_not_found, .not_found, 'peer not registered in delta interval buffer')
	}
	if b.peers[idx].has_frontier {
		b.peers[idx].ack_frontier.destroy()
	}
	if b.peers.len == 1 {
		unsafe { b.peers.free() }
		b.peers = []DeltaPeerSlot{}
		return
	}
	mut next := []DeltaPeerSlot{len: b.peers.len - 1, cap: b.peers.len - 1}
	for i in 0 .. idx {
		next[i] = b.peers[i]
	}
	for i in idx + 1 .. b.peers.len {
		next[i - 1] = b.peers[i]
	}
	if b.peers.cap > 0 {
		unsafe { b.peers.free() }
	}
	b.peers = next
}

fn (mut b DeltaIntervalBuffer) ack_peer_internal(peer clock.ReplicaId, seq u64, check_inc bool, expected_inc u64, has_explicit_vv bool, explicit_vv &clock.VectorClock) ! {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if !peer.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid peer replica id')
	}
	if check_inc && expected_inc == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'expected peer incarnation must be non-zero')
	}
	if has_explicit_vv && !explicit_vv.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized peer version vector')
	}
	if seq > b.head_seq_val {
		return errors.new_literal(err_invalid_input, .invalid_input, 'peer ack_seq exceeds head_seq')
	}
	idx, found := delta_find_peer(b.peers, peer)
	if !found {
		return errors.new_literal(err_peer_not_found, .not_found, 'peer not registered in delta interval buffer')
	}
	if check_inc && b.peers[idx].incarnation != expected_inc {
		return errors.new_literal(err_generation_mismatch, .conflict, 'stale peer incarnation on delta acknowledgment')
	}
	// Preserve empty-frontier invariant at seq == 0 and ignore stale ACKs (seq < current ack_seq)
	// so an older delayed explicit ACK can never mark a higher inexact watermark exact.
	if seq == 0 || seq < b.peers[idx].ack_seq {
		return
	}
	mut new_f := clock.VectorClock{}
	mut update_f := false
	mut new_exact := b.peers[idx].ack_frontier_exact
	if has_explicit_vv {
		if b.peers[idx].has_frontier {
			f_dom := explicit_vv.dominates(&b.peers[idx].ack_frontier) or {
				return map_clock_err(err)
			}
			if !f_dom {
				if seq == b.peers[idx].ack_seq && b.peers[idx].ack_frontier_exact {
					rev_dom := b.peers[idx].ack_frontier.dominates(explicit_vv) or {
						return map_clock_err(err)
					}
					if rev_dom {
						return
					}
				}
				return errors.new_literal(err_interval_expired, .conflict, 'peer version vector regressed below acknowledged causal frontier; resync required')
			}
		}
		if seq == b.head_seq_val && b.has_head_vv {
			h_dom := explicit_vv.dominates(&b.head_vv) or { return map_clock_err(err) }
			if !h_dom {
				return errors.new_literal(err_interval_expired, .conflict, 'peer version vector does not dominate head frontier for acknowledged seq')
			}
		}
		new_f = explicit_vv.clone() or { return map_clock_err(err) }
		update_f = true
		new_exact = true
	} else if seq > b.peers[idx].ack_seq {
		if seq == b.head_seq_val && b.has_head_vv {
			new_f = b.head_vv.clone() or { return map_clock_err(err) }
			if b.peers[idx].has_frontier {
				new_f.merge(&b.peers[idx].ack_frontier) or {
					new_f.destroy()
					return map_clock_err(err)
				}
			}
			update_f = true
			new_exact = true
		} else {
			new_exact = false
		}
	} else if seq == b.head_seq_val && b.has_head_vv && !b.peers[idx].ack_frontier_exact {
		new_f = b.head_vv.clone() or { return map_clock_err(err) }
		if b.peers[idx].has_frontier {
			new_f.merge(&b.peers[idx].ack_frontier) or {
				new_f.destroy()
				return map_clock_err(err)
			}
		}
		update_f = true
		new_exact = true
	}
	if seq > b.peers[idx].ack_seq {
		b.peers[idx].ack_seq = seq
	}
	if update_f {
		if b.peers[idx].has_frontier {
			b.peers[idx].ack_frontier.destroy()
		}
		b.peers[idx].ack_frontier = new_f
		b.peers[idx].has_frontier = true
	}
	b.peers[idx].ack_frontier_exact = new_exact
}

// ack_peer monotonically advances peer's acknowledged watermark to seq (<= head_seq).
// Duplicate or older acknowledgments (seq <= current ack_seq) are idempotent no-ops.
pub fn (mut b DeltaIntervalBuffer) ack_peer(peer clock.ReplicaId, seq u64) ! {
	return b.ack_peer_internal(peer, seq, false, 0, false, unsafe { &clock.VectorClock(nil) })
}

// ack_peer_for_incarnation validates expected_incarnation against peer's current fencing
// incarnation (rejecting delayed pre-reset ACKs with err_generation_mismatch) before advancing ack_seq.
pub fn (mut b DeltaIntervalBuffer) ack_peer_for_incarnation(peer clock.ReplicaId, seq u64, expected_incarnation u64) ! {
	return b.ack_peer_internal(peer, seq, true, expected_incarnation, false, unsafe { &clock.VectorClock(nil) })
}

fn (mut b DeltaIntervalBuffer) reset_peer_internal(peer clock.ReplicaId, new_ack_seq u64, has_explicit_vv bool, explicit_vv &clock.VectorClock) ! {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if !peer.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid peer replica id')
	}
	if has_explicit_vv && !explicit_vv.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized peer version vector')
	}
	if new_ack_seq > b.head_seq_val {
		return errors.new_literal(err_invalid_input, .invalid_input, 'reset peer ack_seq exceeds head_seq')
	}
	idx, found := delta_find_peer(b.peers, peer)
	if !found {
		return errors.new_literal(err_peer_not_found, .not_found, 'peer not registered in delta interval buffer')
	}
	if b.next_incarnation_val == max_u64 {
		return errors.new_literal(err_overflow, .invalid_input, 'peer incarnation counter exhausted')
	}
	mut has_f := false
	mut f_exact := false
	mut f_vv := clock.VectorClock{}
	if new_ack_seq == 0 {
		has_f = false
		f_exact = true
	} else if has_explicit_vv {
		if new_ack_seq == b.head_seq_val && b.has_head_vv {
			h_dom := explicit_vv.dominates(&b.head_vv) or { return map_clock_err(err) }
			if !h_dom {
				return errors.new_literal(err_interval_expired, .conflict, 'peer version vector does not dominate head frontier for reset ack_seq')
			}
		}
		f_vv = explicit_vv.clone() or { return map_clock_err(err) }
		has_f = true
		f_exact = true
	} else if new_ack_seq == b.head_seq_val && b.has_head_vv {
		f_vv = b.head_vv.clone() or { return map_clock_err(err) }
		has_f = true
		f_exact = true
	} else {
		has_f = false
		f_exact = false
	}
	if b.peers[idx].has_frontier {
		b.peers[idx].ack_frontier.destroy()
	}
	b.peers[idx].ack_seq = new_ack_seq
	b.peers[idx].incarnation = b.next_incarnation_val
	b.next_incarnation_val++
	b.peers[idx].has_frontier = has_f
	b.peers[idx].ack_frontier_exact = f_exact
	b.peers[idx].ack_frontier = f_vv
}

// reset_peer explicitly resets a peer's watermark to new_ack_seq (<= head_seq) and increments
// peer's fencing incarnation to invalidate delayed pre-reset acknowledgments.
pub fn (mut b DeltaIntervalBuffer) reset_peer(peer clock.ReplicaId, new_ack_seq u64) ! {
	return b.reset_peer_internal(peer, new_ack_seq, false, unsafe { &clock.VectorClock(nil) })
}

fn (b &DeltaIntervalBuffer) count_keys_after(from_seq u64) int {
	mut cnt := 0
	mut cur := b.tail_idx
	for cur >= 0 && b.nodes[cur].seq > from_seq {
		cnt++
		cur = b.nodes[cur].prev
	}
	return cnt
}

// peer_watermark returns the current PeerDeltaWatermark for a registered peer.
pub fn (b &DeltaIntervalBuffer) peer_watermark(peer clock.ReplicaId) !PeerDeltaWatermark {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if !peer.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid peer replica id')
	}
	idx, found := delta_find_peer(b.peers, peer)
	if !found {
		return errors.new_literal(err_peer_not_found, .not_found, 'peer not registered in delta interval buffer')
	}
	ack := b.peers[idx].ack_seq
	needs_resync := ack < b.compacted_through_val
		|| (b.gc_barrier_val > 0 && ack < b.gc_barrier_val)
		|| (b.removal_barrier_val > 0 && ack < b.removal_barrier_val)
	pending := if needs_resync { 0 } else { b.count_keys_after(ack) }
	return PeerDeltaWatermark{
		peer_id:      peer
		ack_seq:      ack
		incarnation:  b.peers[idx].incarnation
		pending_keys: pending
		needs_resync: needs_resync
	}
}

// compact_acknowledged reclaims all retained delta slots with seq <= min_ack across all
// registered peers, advancing compacted_through_seq to min_ack and returning the number
// of reclaimed slots. When zero peers are registered, returns 0 without discarding history.
pub fn (mut b DeltaIntervalBuffer) compact_acknowledged() !int {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if b.peers.len == 0 {
		return 0
	}
	mut min_ack := b.peers[0].ack_seq
	for i in 1 .. b.peers.len {
		if b.peers[i].ack_seq < min_ack {
			min_ack = b.peers[i].ack_seq
		}
	}
	mut reclaimed := 0
	for b.head_idx >= 0 && b.nodes[b.head_idx].seq <= min_ack {
		b.release_slot(b.head_idx)
		reclaimed++
	}
	if min_ack > b.compacted_through_val {
		b.compacted_through_val = min_ack
	}
	if b.len_val == 0 {
		if b.nodes.cap > 0 {
			unsafe { b.nodes.free() }
			b.nodes = []DeltaNode{}
		}
		if b.buckets.cap > 0 {
			unsafe { b.buckets.free() }
			b.buckets = []i32{}
		}
		b.head_idx = -1
		b.tail_idx = -1
		b.free_head = -1
	}
	return reclaimed
}

// export_peer_keys exports the canonical sorted distinct keys mutated in (peer.ack_seq, head_seq]
// from b in O(d log d) time. Fails closed with err_unsafe_gc_horizon if peer predates
// gc_barrier_seq, or err_interval_expired if peer predates compacted_through_seq.
pub fn (b &DeltaIntervalBuffer) export_peer_keys(peer clock.ReplicaId) !DeltaKeyInterval {
	if !b.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized delta interval buffer')
	}
	if !peer.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid peer replica id')
	}
	idx, found := delta_find_peer(b.peers, peer)
	if !found {
		return errors.new_literal(err_peer_not_found, .not_found, 'peer not registered in delta interval buffer')
	}
	ack := b.peers[idx].ack_seq
	if b.gc_barrier_val > 0 && ack < b.gc_barrier_val {
		return errors.new_literal(err_unsafe_gc_horizon, .conflict, 'peer predates delta gc barrier; full resync required')
	}
	if b.removal_barrier_val > 0 && ack < b.removal_barrier_val {
		return errors.new_literal(err_interval_expired, .conflict, 'peer predates causal removal barrier; full resync required')
	}
	if ack < b.compacted_through_val {
		return errors.new_literal(err_interval_expired, .conflict, 'peer delta interval expired; full resync required')
	}
	cnt := b.count_keys_after(ack)
	if cnt == 0 {
		return DeltaKeyInterval{
			from_seq_val:     ack
			exported_seq_val: b.head_seq_val
			initialized:      true
			keys:             []DeltaKeyBuf{}
		}
	}
	mut keys := []DeltaKeyBuf{len: cnt, cap: cnt}
	mut k := 0
	mut cur := b.tail_idx
	for cur >= 0 && b.nodes[cur].seq > ack {
		keys[k] = DeltaKeyBuf{
			data: clone_bytes(b.nodes[cur].key)
		}
		k++
		cur = b.nodes[cur].prev
	}
	sort_key_bufs(mut keys)
	return DeltaKeyInterval{
		from_seq_val:     ack
		exported_seq_val: b.head_seq_val
		initialized:      true
		keys:             keys
	}
}

// destroy frees b's owned nodes, keys, hash buckets, peer frontiers, head_vv, and peer table
// idempotently under -gc none.
pub fn (mut b DeltaIntervalBuffer) destroy() {
	if !b.initialized {
		return
	}
	for i in 0 .. b.nodes.len {
		if b.nodes[i].used && b.nodes[i].key.cap > 0 {
			unsafe { b.nodes[i].key.free() }
		}
	}
	if b.nodes.cap > 0 {
		unsafe { b.nodes.free() }
	}
	if b.buckets.cap > 0 {
		unsafe { b.buckets.free() }
	}
	for i in 0 .. b.peers.len {
		if b.peers[i].has_frontier {
			b.peers[i].ack_frontier.destroy()
		}
	}
	if b.peers.cap > 0 {
		unsafe { b.peers.free() }
	}
	if b.has_head_vv {
		b.head_vv.destroy()
	}
	b = DeltaIntervalBuffer{}
}

// --- LocalReplica per-peer delta-interval tracking & indexed export ---

// enable_delta_intervals activates bounded per-peer delta-interval tracking on r.
// Fails closed if already enabled, if cfg is invalid, or if cfg.max_key_bytes < r's max_key_bytes.
// If r already holds keys without GC and within max_intervals, seeds them at seq=1; otherwise
// advances compacted_through_seq to 1 (and gc_barrier_seq if r.has_gc) so lagging peers resync safely.
pub fn (mut r LocalReplica) enable_delta_intervals(cfg DeltaIntervalConfig) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if r.has_delta_buf {
		return errors.new_literal(err_invalid_input, .invalid_input, 'delta interval tracking already enabled')
	}
	cfg.validate()!
	if cfg.max_key_bytes < r.max_key_bytes_val {
		return errors.new_literal(err_invalid_config, .invalid_input, 'delta max_key_bytes must be >= replica max_key_bytes')
	}
	if r.entries.len > cfg.max_intervals && cfg.overflow_policy == .reject_when_full {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'existing replica keys exceed delta max_intervals')
	}
	mut buf := new_delta_interval_buffer(cfg)!
	mut ok := false
	defer {
		if !ok {
			buf.destroy()
		}
	}
	vv_snap := r.vv.clone() or { return map_clock_err(err) }
	buf.replace_head_vv(vv_snap)
	if r.entries.len > 0 || r.has_gc {
		buf.head_seq_val = 1
		if r.has_gc || r.entries.len > cfg.max_intervals {
			buf.compacted_through_val = 1
			if r.has_gc {
				buf.gc_barrier_val = 1
				buf.removal_barrier_val = 1
			}
			for i in 0 .. r.entries.len {
				r.entries[i].mut_seq = 1
			}
		} else {
			for i in 0 .. r.entries.len {
				r.entries[i].mut_seq = 1
				buf.touch_key_at_seq(r.entries[i].key, 1, i32(i), false)
			}
		}
	}
	ok = true
	r.delta_buf = buf
	r.has_delta_buf = true
}

// has_delta_intervals reports whether per-peer delta-interval tracking is enabled on r.
pub fn (r &LocalReplica) has_delta_intervals() bool {
	return r.initialized && r.has_delta_buf && r.delta_buf.is_initialized()
}

// delta_interval_stats returns utilization and watermark metrics for r's delta-interval buffer.
pub fn (r &LocalReplica) delta_interval_stats() !DeltaIntervalStats {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	return r.delta_buf.stats()
}

// register_delta_peer registers a remote peer at initial_ack_seq (<= current head_seq).
pub fn (mut r LocalReplica) register_delta_peer(peer clock.ReplicaId, initial_ack_seq u64) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	if peer.equal(r.id_val) {
		return errors.new_literal(err_replica_mismatch, .conflict, 'cannot register local replica as its own delta peer')
	}
	return r.delta_buf.register_peer_internal(peer, initial_ack_seq, false, unsafe { &clock.VectorClock(nil) })
}

// register_delta_peer_with_vv registers a remote peer at initial_ack_seq with an explicit
// causal frontier peer_vv proving peer's observed state at initial_ack_seq.
pub fn (mut r LocalReplica) register_delta_peer_with_vv(peer clock.ReplicaId, initial_ack_seq u64, peer_vv &clock.VectorClock) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	if peer.equal(r.id_val) {
		return errors.new_literal(err_replica_mismatch, .conflict, 'cannot register local replica as its own delta peer')
	}
	return r.delta_buf.register_peer_internal(peer, initial_ack_seq, true, peer_vv)
}

// unregister_delta_peer removes peer from r's delta-interval tracker.
pub fn (mut r LocalReplica) unregister_delta_peer(peer clock.ReplicaId) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	return r.delta_buf.unregister_peer(peer)
}

// ack_delta_peer monotonically advances peer's acknowledged delta watermark to seq.
// When seq == head_seq, records r's exact causal frontier at head_seq covering all local and
// relayed origins; for historical seq < head_seq without peer_vv, prefer ack_delta_peer_with_vv.
pub fn (mut r LocalReplica) ack_delta_peer(peer clock.ReplicaId, seq u64) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	return r.delta_buf.ack_peer_internal(peer, seq, false, 0, false, unsafe { &clock.VectorClock(nil) })
}

// ack_delta_peer_with_vv verifies expected_incarnation (rejecting delayed pre-reset ACKs with
// err_generation_mismatch), validates monotonic causal frontier dominance (rejecting regressed
// or non-dominating peer_vv with err_interval_expired while treating older reordered duplicates
// at the same seq as idempotent no-ops), monotonically advances peer's ack_seq to seq, and
// records peer_vv as an exact causal acknowledgment frontier covering all local and relayed origins.
pub fn (mut r LocalReplica) ack_delta_peer_with_vv(peer clock.ReplicaId, seq u64, expected_incarnation u64, peer_vv &clock.VectorClock) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	return r.delta_buf.ack_peer_internal(peer, seq, true, expected_incarnation, true, peer_vv)
}

// reset_delta_peer explicitly resets peer's watermark to new_ack_seq (e.g. 0 on restart
// or snap.delta_seq() after full-state PinnedSnapshot recovery) and increments peer's
// fencing incarnation.
pub fn (mut r LocalReplica) reset_delta_peer(peer clock.ReplicaId, new_ack_seq u64) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	return r.delta_buf.reset_peer_internal(peer, new_ack_seq, false, unsafe { &clock.VectorClock(nil) })
}

// reset_delta_peer_with_vv resets peer's watermark to new_ack_seq with an explicit causal
// frontier peer_vv (such as snap.version_vector() after PinnedSnapshot recovery) and increments
// peer's fencing incarnation.
pub fn (mut r LocalReplica) reset_delta_peer_with_vv(peer clock.ReplicaId, new_ack_seq u64, peer_vv &clock.VectorClock) ! {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	return r.delta_buf.reset_peer_internal(peer, new_ack_seq, true, peer_vv)
}

// delta_peer_watermark returns peer's current acknowledgment watermark, incarnation, and pending delta count.
pub fn (r &LocalReplica) delta_peer_watermark(peer clock.ReplicaId) !PeerDeltaWatermark {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	return r.delta_buf.peer_watermark(peer)
}

// compact_delta_intervals reclaims all retained delta slots acknowledged by every registered peer.
pub fn (mut r LocalReplica) compact_delta_intervals() !int {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	return r.delta_buf.compact_acknowledged()
}

fn (r &LocalReplica) build_full_vv_peer_export(slot &DeltaPeerSlot, peer_vv &clock.VectorClock) !PeerDeltaExport {
	head := r.delta_buf.head_seq_val
	mut ctx := r.dvv.clone() or { return map_clock_err(err) }
	mut ok := false
	defer {
		if !ok {
			ctx.destroy()
		}
	}
	mut base_f := peer_vv.clone() or { return map_clock_err(err) }
	defer {
		if !ok {
			base_f.destroy()
		}
	}
	mut sib_total := 0
	for i in 0 .. r.entries.len {
		e := &r.entries[i]
		mut include := e.reduction_seq > 0
		if !include {
			for s in e.mv.siblings {
				if s.dot.counter() > peer_vv.get(s.dot.replica_id()) {
					include = true
					break
				}
			}
		}
		if include {
			sib_total += e.mv.siblings.len
		}
	}
	mut entries := if sib_total > 0 {
		[]DeltaEntry{len: sib_total, cap: sib_total}
	} else {
		[]DeltaEntry{}
	}
	mut k := 0
	for i in 0 .. r.entries.len {
		e := &r.entries[i]
		mut include := e.reduction_seq > 0
		if !include {
			for s in e.mv.siblings {
				if s.dot.counter() > peer_vv.get(s.dot.replica_id()) {
					include = true
					break
				}
			}
		}
		if include {
			for s in e.mv.siblings {
				entries[k] = DeltaEntry{
					key:          clone_bytes(e.key)
					origin:       s.origin
					dot:          s.dot
					hlc:          s.hlc
					is_tombstone: s.is_tombstone
					value:        if s.is_tombstone { []u8{} } else { clone_bytes(s.value) }
				}
				k++
			}
		}
	}
	ok = true
	return PeerDeltaExport{
		from_seq_val:          0
		exported_seq_val:      head
		peer_incarnation_val:  slot.incarnation
		has_base_frontier_val: true
		initialized:           true
		base_frontier:         base_f
		cs:                    ChangeSet{
			origin_val:        r.id_val
			schema_val:        r.schema_val
			conflict_mode_val: r.conflict_mode_val
			initialized:       true
			domain:            clone_string(r.domain_owned)
			context:           ctx
			entries:           entries
		}
	}
}

fn (r &LocalReplica) build_indexed_peer_export(slot &DeltaPeerSlot, filter_vv bool, peer_vv &clock.VectorClock) !PeerDeltaExport {
	from_seq := slot.ack_seq
	head := r.delta_buf.head_seq_val
	mut has_bf := false
	mut base_f := clock.VectorClock{}
	if filter_vv {
		// Bind the actual filtering peer_vv (joined with slot.ack_frontier if present)
		// as the receiver prerequisite even at from_seq == 0 so a delayed filtered export
		// can never corrupt an empty restarted peer.
		base_f = peer_vv.clone() or { return map_clock_err(err) }
		if from_seq > 0 && slot.has_frontier {
			base_f.merge(&slot.ack_frontier) or {
				base_f.destroy()
				return map_clock_err(err)
			}
		}
		has_bf = true
	} else if from_seq > 0 && slot.ack_frontier_exact && slot.has_frontier {
		base_f = slot.ack_frontier.clone() or { return map_clock_err(err) }
		has_bf = true
	}
	mut ok := false
	defer {
		if !ok && has_bf {
			base_f.destroy()
		}
	}
	mut ctx := r.dvv.clone() or { return map_clock_err(err) }
	defer {
		if !ok {
			ctx.destroy()
		}
	}
	cand_cnt := r.delta_buf.count_keys_after(from_seq)
	if cand_cnt == 0 {
		ok = true
		return PeerDeltaExport{
			from_seq_val:          from_seq
			exported_seq_val:      head
			peer_incarnation_val:  slot.incarnation
			has_base_frontier_val: has_bf
			initialized:           true
			base_frontier:         base_f
			cs:                    ChangeSet{
				origin_val:        r.id_val
				schema_val:        r.schema_val
				conflict_mode_val: r.conflict_mode_val
				initialized:       true
				domain:            clone_string(r.domain_owned)
				context:           ctx
				entries:           []DeltaEntry{}
			}
		}
	}
	// Adaptive crossover: when |delta|/|state| >= 1/16, a single sequential scan
	// over r.entries checking inline mut_seq > from_seq avoids random cache misses
	// and sorting while remaining strictly cache-friendly and canonically ordered.
	if cand_cnt * 16 >= r.entries.len {
		mut sib_total := 0
		for i in 0 .. r.entries.len {
			if r.entries[i].mut_seq <= from_seq {
				continue
			}
			e := &r.entries[i]
			if filter_vv && e.reduction_seq <= from_seq {
				mut key_has_delta := false
				for s in e.mv.siblings {
					if s.dot.counter() > peer_vv.get(s.dot.replica_id()) {
						key_has_delta = true
						break
					}
				}
				if key_has_delta {
					sib_total += e.mv.siblings.len
				}
			} else {
				sib_total += e.mv.siblings.len
			}
		}
		mut entries := if sib_total > 0 {
			[]DeltaEntry{len: sib_total, cap: sib_total}
		} else {
			[]DeltaEntry{}
		}
		mut k := 0
		for i in 0 .. r.entries.len {
			if r.entries[i].mut_seq <= from_seq {
				continue
			}
			e := &r.entries[i]
			if filter_vv && e.reduction_seq <= from_seq {
				mut key_has_delta := false
				for s in e.mv.siblings {
					if s.dot.counter() > peer_vv.get(s.dot.replica_id()) {
						key_has_delta = true
						break
					}
				}
				if !key_has_delta {
					continue
				}
			}
			for s in e.mv.siblings {
				entries[k] = DeltaEntry{
					key:          clone_bytes(e.key)
					origin:       s.origin
					dot:          s.dot
					hlc:          s.hlc
					is_tombstone: s.is_tombstone
					value:        if s.is_tombstone { []u8{} } else { clone_bytes(s.value) }
				}
				k++
			}
		}
		ok = true
		return PeerDeltaExport{
			from_seq_val:          from_seq
			exported_seq_val:      head
			peer_incarnation_val:  slot.incarnation
			has_base_frontier_val: has_bf
			initialized:           true
			base_frontier:         base_f
			cs:                    ChangeSet{
				origin_val:        r.id_val
				schema_val:        r.schema_val
				conflict_mode_val: r.conflict_mode_val
				initialized:       true
				domain:            clone_string(r.domain_owned)
				context:           ctx
				entries:           entries
			}
		}
	}
	mut idxs := []int{len: cand_cnt, cap: cand_cnt}
	defer {
		if idxs.cap > 0 {
			unsafe { idxs.free() }
		}
	}
	mut m := 0
	mut cur := r.delta_buf.tail_idx
	for cur >= 0 && r.delta_buf.nodes[cur].seq > from_seq {
		node := &r.delta_buf.nodes[cur]
		mut e_idx := -1
		mut found := false
		hint := int(node.entry_hint)
		if hint >= 0 && hint < r.entries.len && bytes_equal(r.entries[hint].key, node.key) {
			e_idx = hint
			found = true
		} else {
			e_idx, found = lr_find_entry(r.entries, node.key)
		}
		if found {
			e := &r.entries[e_idx]
			if filter_vv && e.reduction_seq <= from_seq && node.reduction_seq <= from_seq {
				mut key_has_delta := false
				for s in e.mv.siblings {
					if s.dot.counter() > peer_vv.get(s.dot.replica_id()) {
						key_has_delta = true
						break
					}
				}
				if key_has_delta {
					idxs[m] = e_idx
					m++
				}
			} else {
				idxs[m] = e_idx
				m++
			}
		}
		cur = node.prev
	}
	sort_int_prefix(mut idxs, m)
	mut sib_total := 0
	for i in 0 .. m {
		sib_total += r.entries[idxs[i]].mv.siblings.len
	}
	mut entries := if sib_total > 0 {
		[]DeltaEntry{len: sib_total, cap: sib_total}
	} else {
		[]DeltaEntry{}
	}
	mut k := 0
	for i in 0 .. m {
		e := &r.entries[idxs[i]]
		for s in e.mv.siblings {
			entries[k] = DeltaEntry{
				key:          clone_bytes(e.key)
				origin:       s.origin
				dot:          s.dot
				hlc:          s.hlc
				is_tombstone: s.is_tombstone
				value:        if s.is_tombstone { []u8{} } else { clone_bytes(s.value) }
			}
			k++
		}
	}
	ok = true
	return PeerDeltaExport{
		from_seq_val:          from_seq
		exported_seq_val:      head
		peer_incarnation_val:  slot.incarnation
		has_base_frontier_val: has_bf
		initialized:           true
		base_frontier:         base_f
		cs:                    ChangeSet{
			origin_val:        r.id_val
			schema_val:        r.schema_val
			conflict_mode_val: r.conflict_mode_val
			initialized:       true
			domain:            clone_string(r.domain_owned)
			context:           ctx
			entries:           entries
		}
	}
}

// export_changeset_for_peer exports an indexed delta ChangeSet for registered peer covering
// (peer.ack_seq, head_seq] without scanning all replica keys when 16*d < N.
// Does NOT advance peer's ack_seq; call ack_delta_peer / ack_delta_peer_with_vv after apply.
// Fails closed with err_unsafe_gc_horizon if r has reclaimed tombstones after peer's watermark,
// or err_interval_expired if peer predates removal_barrier_seq or compacted_through_seq.
pub fn (r &LocalReplica) export_changeset_for_peer(peer clock.ReplicaId) !PeerDeltaExport {
	if !r.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized local replica')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	if !peer.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid peer replica id')
	}
	p_idx, found := delta_find_peer(r.delta_buf.peers, peer)
	if !found {
		return errors.new_literal(err_peer_not_found, .not_found, 'peer not registered in delta interval buffer')
	}
	slot := &r.delta_buf.peers[p_idx]
	ack := slot.ack_seq
	if r.has_gc && ack < r.delta_buf.gc_barrier_val {
		return errors.new_literal(err_unsafe_gc_horizon, .conflict, 'peer predates local tombstone gc; full merge or snapshot resync required')
	}
	if r.delta_buf.removal_barrier_val > 0 && ack < r.delta_buf.removal_barrier_val {
		return errors.new_literal(err_interval_expired, .conflict, 'peer predates causal removal barrier; full resync required')
	}
	if ack < r.delta_buf.compacted_through_val {
		return errors.new_literal(err_interval_expired, .conflict, 'peer delta interval expired; full merge or snapshot resync required')
	}
	return r.build_indexed_peer_export(slot, false, &r.vv)
}

// export_changeset_for_peer_since exports an indexed delta ChangeSet for registered peer
// covering (peer.ack_seq, head_seq] filtered against peer_vv.
// Enforces exact gc_horizon dominance (err_unsafe_gc_horizon), unrepresented removal_barrier_seq
// (err_interval_expired), compaction floor (err_interval_expired), and full causal acknowledgment
// frontier dominance across all local and relayed origins (err_interval_expired on silent restart
// or rollback). Emits reduced-sibling keys unconditionally so causal sibling shrinkage is never
// suppressed. When a historical ACK lacked an exact causal frontier, falls back to a complete
// peer_vv scan so no pre-ACK keys can ever be omitted.
pub fn (r &LocalReplica) export_changeset_for_peer_since(peer clock.ReplicaId, peer_vv &clock.VectorClock) !PeerDeltaExport {
	if !r.initialized || !peer_vv.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica or peer version vector')
	}
	if !r.has_delta_buf {
		return errors.new_literal(err_delta_tracking_disabled, .conflict, 'delta interval tracking is not enabled')
	}
	if !peer.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid peer replica id')
	}
	p_idx, found := delta_find_peer(r.delta_buf.peers, peer)
	if !found {
		return errors.new_literal(err_peer_not_found, .not_found, 'peer not registered in delta interval buffer')
	}
	if r.has_gc {
		dom := peer_vv.dominates(&r.gc_horizon_val) or { return map_clock_err(err) }
		if !dom {
			return errors.new_literal(err_unsafe_gc_horizon, .conflict, 'peer predates local tombstone gc; full merge or snapshot resync required')
		}
	}
	slot := &r.delta_buf.peers[p_idx]
	ack := slot.ack_seq
	if r.delta_buf.removal_barrier_val > 0 && ack < r.delta_buf.removal_barrier_val {
		return errors.new_literal(err_interval_expired, .conflict, 'peer predates causal removal barrier; full resync required')
	}
	if ack < r.delta_buf.compacted_through_val {
		return errors.new_literal(err_interval_expired, .conflict, 'peer delta interval expired; full merge or snapshot resync required')
	}
	if slot.has_frontier {
		f_dom := peer_vv.dominates(&slot.ack_frontier) or { return map_clock_err(err) }
		if !f_dom {
			return errors.new_literal(err_interval_expired, .conflict, 'peer version vector regressed below acknowledged causal frontier; resync required')
		}
	}
	if ack > 0 && !slot.ack_frontier_exact {
		return r.build_full_vv_peer_export(slot, peer_vv)
	}
	return r.build_indexed_peer_export(slot, true, peer_vv)
}

// apply_peer_delta validates pe's causal base_frontier against r's current VersionVector before
// applying pe.changeset() atomically. Rejects delayed pre-restart partial intervals with
// err_interval_expired without mutating r's DVV or entries.
pub fn (mut r LocalReplica) apply_peer_delta(pe &PeerDeltaExport) !ApplyReport {
	if !r.initialized || !pe.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized replica or peer delta export')
	}
	if pe.from_seq_val > 0 {
		if !pe.has_base_frontier_val {
			return errors.new_literal(err_interval_expired, .conflict, 'peer delta lacks exact base causal frontier; resync required')
		}
		dom := r.vv.dominates(&pe.base_frontier) or { return map_clock_err(err) }
		if !dom {
			return errors.new_literal(err_interval_expired, .conflict, 'local replica does not dominate peer delta base frontier; delayed pre-restart delta rejected')
		}
	} else if pe.has_base_frontier_val {
		dom := r.vv.dominates(&pe.base_frontier) or { return map_clock_err(err) }
		if !dom {
			return errors.new_literal(err_interval_expired, .conflict, 'local replica does not dominate peer delta base frontier; resync required')
		}
	}
	return r.apply_changeset(&pe.cs)
}

// --- SharedReplica thread-safe per-peer delta-interval wrappers ---

// enable_delta_intervals activates bounded per-peer delta-interval tracking under lock.
pub fn (mut sr SharedReplica) enable_delta_intervals(cfg DeltaIntervalConfig) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.enable_delta_intervals(cfg)
}

// has_delta_intervals reports under lock whether delta-interval tracking is enabled on sr.
pub fn (sr &SharedReplica) has_delta_intervals() bool {
	if !sr.is_initialized() {
		return false
	}
	sr.st.mtx.lock()
	res := sr.st.inner.has_delta_intervals()
	sr.st.mtx.unlock()
	return res
}

// delta_interval_stats returns utilization and watermark metrics under lock.
pub fn (sr &SharedReplica) delta_interval_stats() !DeltaIntervalStats {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.delta_interval_stats()
}

// register_delta_peer registers a remote peer at initial_ack_seq under lock.
pub fn (mut sr SharedReplica) register_delta_peer(peer clock.ReplicaId, initial_ack_seq u64) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.register_delta_peer(peer, initial_ack_seq)
}

// register_delta_peer_with_vv registers a remote peer at initial_ack_seq with peer_vv under lock.
pub fn (mut sr SharedReplica) register_delta_peer_with_vv(peer clock.ReplicaId, initial_ack_seq u64, peer_vv &clock.VectorClock) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.register_delta_peer_with_vv(peer, initial_ack_seq, peer_vv)
}

// unregister_delta_peer removes peer from sr's delta tracker under lock.
pub fn (mut sr SharedReplica) unregister_delta_peer(peer clock.ReplicaId) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.unregister_delta_peer(peer)
}

// ack_delta_peer monotonically advances peer's watermark to seq under lock.
pub fn (mut sr SharedReplica) ack_delta_peer(peer clock.ReplicaId, seq u64) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.ack_delta_peer(peer, seq)
}

// ack_delta_peer_with_vv verifies expected_incarnation, advances ack_seq, and records peer_vv under lock.
pub fn (mut sr SharedReplica) ack_delta_peer_with_vv(peer clock.ReplicaId, seq u64, expected_incarnation u64, peer_vv &clock.VectorClock) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.ack_delta_peer_with_vv(peer, seq, expected_incarnation, peer_vv)
}

// reset_delta_peer resets peer's watermark to new_ack_seq and increments incarnation under lock.
pub fn (mut sr SharedReplica) reset_delta_peer(peer clock.ReplicaId, new_ack_seq u64) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.reset_delta_peer(peer, new_ack_seq)
}

// reset_delta_peer_with_vv resets peer's watermark with peer_vv and increments incarnation under lock.
pub fn (mut sr SharedReplica) reset_delta_peer_with_vv(peer clock.ReplicaId, new_ack_seq u64, peer_vv &clock.VectorClock) ! {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.reset_delta_peer_with_vv(peer, new_ack_seq, peer_vv)
}

// delta_peer_watermark returns peer's current watermark snapshot under lock.
pub fn (sr &SharedReplica) delta_peer_watermark(peer clock.ReplicaId) !PeerDeltaWatermark {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.delta_peer_watermark(peer)
}

// compact_delta_intervals reclaims acknowledged delta slots under lock.
pub fn (mut sr SharedReplica) compact_delta_intervals() !int {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.compact_delta_intervals()
}

// export_changeset_for_peer builds an indexed peer delta export under lock.
pub fn (sr &SharedReplica) export_changeset_for_peer(peer clock.ReplicaId) !PeerDeltaExport {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.export_changeset_for_peer(peer)
}

// export_changeset_for_peer_since builds a peer_vv-filtered indexed delta export under lock.
pub fn (sr &SharedReplica) export_changeset_for_peer_since(peer clock.ReplicaId, peer_vv &clock.VectorClock) !PeerDeltaExport {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.export_changeset_for_peer_since(peer, peer_vv)
}

// apply_peer_delta validates pe's causal base_frontier and applies pe under lock.
pub fn (mut sr SharedReplica) apply_peer_delta(pe &PeerDeltaExport) !ApplyReport {
	if !sr.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized shared replica')
	}
	sr.st.mtx.lock()
	defer {
		sr.st.mtx.unlock()
	}
	return sr.st.inner.apply_peer_delta(pe)
}
