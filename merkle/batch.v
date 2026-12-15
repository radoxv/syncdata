// Incremental dirty-ancestor batch updates for MerkleTree (AD-55).
// Performs complete pre-validation and exact sequence simulation before mutating
// any tree state (strict error atomicity), snapshots borrowed inputs upfront,
// applies structural mutations without per-leaf ancestor hashing, and recomputes
// every dirty internal ancestor exactly once in a single bottom-up pass.
module merkle

import base.errors
import inspect
import security.primitives

// BatchOpKind selects whether a MerkleBatchOp inserts/updates or removes a key.
// Zero value .unset fails closed with err_invalid_input.
pub enum BatchOpKind {
	unset
	put
	remove
}

// MerkleBatchOp describes one borrowed key/(value) mutation in a MerkleTree batch.
pub struct MerkleBatchOp {
pub:
	kind  BatchOpKind
	key   []u8
	value []u8
}

// BatchPutItem describes one borrowed (key, value) pair for MerkleTree.put_batch.
pub struct BatchPutItem {
pub:
	key   []u8
	value []u8
}

// BatchReport summarizes an atomic MerkleTree batch mutation.
pub struct BatchReport {
pub:
	ops_applied     int
	leaves_inserted int
	leaves_updated  int
	leaves_removed  int
	nodes_rehashed  int
}

struct StagedGroupMutation {
mut:
	key    []u8
	val    []u8
	kh     inspect.Digest
	is_put bool
}

fn cmp_digest(a inspect.Digest, b inspect.Digest) int {
	ba := a.bytes()
	bb := b.bytes()
	for i in 0 .. 32 {
		if ba[i] < bb[i] {
			return -1
		}
		if ba[i] > bb[i] {
			return 1
		}
	}
	return 0
}

fn cmp_batch_op_idx(a int, b int, ops []MerkleBatchOp, hashes []inspect.Digest) int {
	c := cmp_digest(hashes[a], hashes[b])
	if c != 0 {
		return c
	}
	kc := cmp_bytes(ops[a].key, ops[b].key)
	if kc != 0 {
		return kc
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

fn sift_down_batch_order(mut order []int, start int, end int, ops []MerkleBatchOp, hashes []inspect.Digest) {
	mut root := start
	for root * 2 + 1 < end {
		mut child := root * 2 + 1
		if child + 1 < end && cmp_batch_op_idx(order[child], order[child + 1], ops, hashes) < 0 {
			child++
		}
		if cmp_batch_op_idx(order[root], order[child], ops, hashes) < 0 {
			tmp := order[root]
			order[root] = order[child]
			order[child] = tmp
			root = child
		} else {
			return
		}
	}
}

fn heapsort_batch_order(mut order []int, ops []MerkleBatchOp, hashes []inspect.Digest) {
	n := order.len
	if n < 2 {
		return
	}
	mut start := n / 2 - 1
	for start >= 0 {
		sift_down_batch_order(mut order, start, n, ops, hashes)
		start--
	}
	mut end := n - 1
	for end > 0 {
		tmp := order[0]
		order[0] = order[end]
		order[end] = tmp
		sift_down_batch_order(mut order, 0, end, ops, hashes)
		end--
	}
}

fn (t &MerkleTree) probe_leaf_with_hash(key []u8, kh inspect.Digest) (int, bool) {
	if t.root_idx == -1 {
		return -1, false
	}
	mut cur := t.root_idx
	for !t.nodes[cur].is_leaf {
		bit := digest_bit(kh, t.nodes[cur].bit_pos)
		cur = if bit == 0 { t.nodes[cur].left } else { t.nodes[cur].right }
	}
	if bytes_equal(t.nodes[cur].key, key) {
		return cur, false
	}
	if first_diff_bit(kh, t.nodes[cur].key_hash) < 0 {
		return -1, true
	}
	return -1, false
}

fn (mut t MerkleTree) remove_no_rehash(key []u8, kh inspect.Digest) {
	if t.root_idx == -1 {
		return
	}
	mut grandparent := -1
	mut parent := -1
	mut parent_was_left := false
	mut cur_was_left := false
	mut cur := t.root_idx
	for !t.nodes[cur].is_leaf {
		grandparent = parent
		parent = cur
		parent_was_left = cur_was_left
		bit := digest_bit(kh, t.nodes[cur].bit_pos)
		cur_was_left = bit == 0
		cur = if cur_was_left { t.nodes[cur].left } else { t.nodes[cur].right }
	}
	if !bytes_equal(t.nodes[cur].key, key) {
		return
	}
	t.free_node(cur)
	t.leaf_count--
	if parent == -1 {
		t.root_idx = -1
		return
	}
	sibling := if cur_was_left { t.nodes[parent].right } else { t.nodes[parent].left }
	t.free_node(parent)
	if grandparent == -1 {
		t.root_idx = sibling
		return
	}
	if parent_was_left {
		t.nodes[grandparent].left = sibling
	} else {
		t.nodes[grandparent].right = sibling
	}
}

// put_owned_no_rehash inserts or replaces an already-owned (key, value) pair without
// recomputing ancestor digests. Takes ownership of key and value.
fn (mut t MerkleTree) put_owned_no_rehash(owned_key []u8, owned_val []u8, kh inspect.Digest) {
	ld := leaf_digest(t.schema_val, t.domain, owned_key, owned_val)
	if t.root_idx == -1 {
		idx := t.alloc_node(MerkleNode{
			is_leaf:  true
			key_hash: kh
			digest:   ld
			key:      owned_key
			val:      owned_val
		})
		t.root_idx = idx
		t.leaf_count = 1
		return
	}
	mut cur := t.root_idx
	for !t.nodes[cur].is_leaf {
		bit := digest_bit(kh, t.nodes[cur].bit_pos)
		cur = if bit == 0 { t.nodes[cur].left } else { t.nodes[cur].right }
	}
	if bytes_equal(t.nodes[cur].key, owned_key) {
		if owned_key.cap > 0 {
			unsafe { owned_key.free() }
		}
		if t.nodes[cur].val.cap > 0 {
			unsafe { t.nodes[cur].val.free() }
		}
		t.nodes[cur].val = owned_val
		t.nodes[cur].digest = ld
		return
	}
	diff_bit := first_diff_bit(kh, t.nodes[cur].key_hash)
	mut parent := -1
	mut went_left := false
	mut ins := t.root_idx
	for !t.nodes[ins].is_leaf && int(t.nodes[ins].bit_pos) < diff_bit {
		parent = ins
		bit := digest_bit(kh, t.nodes[ins].bit_pos)
		went_left = bit == 0
		ins = if went_left { t.nodes[ins].left } else { t.nodes[ins].right }
	}
	new_leaf := t.alloc_node(MerkleNode{
		is_leaf:  true
		key_hash: kh
		digest:   ld
		key:      owned_key
		val:      owned_val
	})
	new_bit := u16(diff_bit)
	bit_at_diff := digest_bit(kh, new_bit)
	left_c := if bit_at_diff == 0 { new_leaf } else { ins }
	right_c := if bit_at_diff == 0 { ins } else { new_leaf }
	rep_kh := t.nodes[ins].key_hash
	new_int := t.alloc_node(MerkleNode{
		is_leaf:  false
		bit_pos:  new_bit
		left:     left_c
		right:    right_c
		key_hash: rep_kh
		digest:   MerkleDigest{}
	})
	if parent == -1 {
		t.root_idx = new_int
	} else if went_left {
		t.nodes[parent].left = new_int
	} else {
		t.nodes[parent].right = new_int
	}
	t.leaf_count++
}

fn init_internal_digest_scratch(schema u32, domain string) []u8 {
	total := 11 + domain.len + 64
	mut buf := []u8{len: total, cap: total}
	buf[0] = 0x02
	write_u32_le(mut buf, 1, schema)
	write_u32_le(mut buf, 5, u32(domain.len))
	for i in 0 .. domain.len {
		buf[9 + i] = domain[i]
	}
	return buf
}

fn internal_digest_with_scratch(mut scratch []u8, domain_len int, bit_pos u16, left MerkleDigest, right MerkleDigest) MerkleDigest {
	mut pos := 9 + domain_len
	write_u16_le(mut scratch, pos, bit_pos)
	pos += 2
	lb := left.bytes()
	rb := right.bytes()
	for i in 0 .. 32 {
		scratch[pos + i] = lb[i]
		scratch[pos + 32 + i] = rb[i]
	}
	return MerkleDigest{
		inner: primitives.sha256(scratch)
	}
}

fn (mut t MerkleTree) rehash_dirty_bottom_up(idx int, dirty []bool, mut scratch []u8) int {
	if idx == -1 || !dirty[idx] || t.nodes[idx].is_leaf {
		return 0
	}
	mut rehashed := t.rehash_dirty_bottom_up(t.nodes[idx].left, dirty, mut scratch)
	rehashed += t.rehash_dirty_bottom_up(t.nodes[idx].right, dirty, mut scratch)
	l_dig := t.nodes[t.nodes[idx].left].digest
	r_dig := t.nodes[t.nodes[idx].right].digest
	t.nodes[idx].digest = internal_digest_with_scratch(mut scratch, t.domain.len, t.nodes[idx].bit_pos,
		l_dig, r_dig)
	return rehashed + 1
}

fn build_staged_mutations(ops []MerkleBatchOp, hashes []inspect.Digest, group_rep []int, init_live []bool, sim_live []bool, last_put_op []int, num_groups int) []StagedGroupMutation {
	mut net_count := 0
	for g in 0 .. num_groups {
		if init_live[g] || sim_live[g] {
			net_count++
		}
	}
	if net_count == 0 {
		return []StagedGroupMutation{}
	}
	mut staged := []StagedGroupMutation{len: net_count, cap: net_count}
	mut out_i := 0
	for g in 0 .. num_groups {
		if !init_live[g] && !sim_live[g] {
			continue
		}
		if sim_live[g] {
			op_idx := last_put_op[g]
			staged[out_i] = StagedGroupMutation{
				key:    clone_u8_slice(ops[op_idx].key)
				val:    clone_u8_slice(ops[op_idx].value)
				kh:     hashes[op_idx]
				is_put: true
			}
		} else {
			rep := group_rep[g]
			staged[out_i] = StagedGroupMutation{
				key:    clone_u8_slice(ops[rep].key)
				val:    []u8{}
				kh:     hashes[rep]
				is_put: false
			}
		}
		out_i++
	}
	return staged
}

// apply_batch applies a sequence of put and remove mutations atomically, recomputing
// each dirty internal ancestor at most once in a single bottom-up pass.
// Complete pre-validation and sequence simulation run before any tree mutation: if any
// operation fails (including transitory max_entries overflow, invalid op kind, oversized
// payload, or routing key_hash collision), t and its root digest remain completely intact.
pub fn (mut t MerkleTree) apply_batch(ops []MerkleBatchOp) !BatchReport {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if ops.len == 0 {
		return BatchReport{}
	}
	n := ops.len
	mut hashes := []inspect.Digest{len: n, cap: n}
	defer {
		if hashes.cap > 0 {
			unsafe { hashes.free() }
		}
	}
	for i in 0 .. n {
		op := ops[i]
		if op.kind == .unset {
			return errors.new_literal(err_invalid_input, .invalid_input, 'unset merkle batch op kind')
		}
		if op.key.len == 0 {
			return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key must be non-empty')
		}
		if op.kind == .put {
			if op.key.len > t.max_key_b || op.value.len > t.max_val_b {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merkle key or value exceeds configured limit')
			}
		} else if op.kind == .remove {
			if op.value.len != 0 {
				return errors.new_literal(err_invalid_input, .invalid_input, 'merkle remove op must have empty value')
			}
		} else {
			return errors.new_literal(err_invalid_input, .invalid_input, 'invalid merkle batch op kind')
		}
		hashes[i] = routing_key_hash(op.key)
	}

	mut order := []int{len: n, cap: n}
	for i in 0 .. n {
		order[i] = i
	}
	defer {
		if order.cap > 0 {
			unsafe { order.free() }
		}
	}
	heapsort_batch_order(mut order, ops, hashes)

	mut group_of := []int{len: n, cap: n}
	mut group_rep := []int{len: n, cap: n}
	defer {
		if group_of.cap > 0 {
			unsafe { group_of.free() }
		}
		if group_rep.cap > 0 {
			unsafe { group_rep.free() }
		}
	}
	mut num_groups := 0
	for k in 0 .. n {
		cur_i := order[k]
		if k == 0 {
			group_rep[0] = cur_i
			group_of[cur_i] = 0
			num_groups = 1
		} else {
			prev_i := order[k - 1]
			if cmp_digest(hashes[prev_i], hashes[cur_i]) == 0 {
				if bytes_equal(ops[prev_i].key, ops[cur_i].key) {
					group_of[cur_i] = num_groups - 1
				} else {
					return errors.new_literal(err_corrupt_record, .corrupt, 'merkle routing key_hash collision')
				}
			} else {
				group_rep[num_groups] = cur_i
				group_of[cur_i] = num_groups
				num_groups++
			}
		}
	}

	mut init_live := []bool{len: num_groups, cap: num_groups}
	mut sim_live := []bool{len: num_groups, cap: num_groups}
	mut last_put_op := []int{len: num_groups, cap: num_groups, init: -1}
	defer {
		if init_live.cap > 0 {
			unsafe { init_live.free() }
		}
		if sim_live.cap > 0 {
			unsafe { sim_live.free() }
		}
		if last_put_op.cap > 0 {
			unsafe { last_put_op.free() }
		}
	}
	for g in 0 .. num_groups {
		rep := group_rep[g]
		leaf_idx, collision := t.probe_leaf_with_hash(ops[rep].key, hashes[rep])
		if collision {
			return errors.new_literal(err_corrupt_record, .corrupt, 'merkle routing key_hash collision')
		}
		live := leaf_idx != -1
		init_live[g] = live
		sim_live[g] = live
	}

	mut sim_count := t.leaf_count
	mut inserted := 0
	mut updated := 0
	mut removed := 0
	for i in 0 .. n {
		g := group_of[i]
		if ops[i].kind == .put {
			if !sim_live[g] {
				if sim_count >= t.max_ent {
					return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merkle tree max_entries exceeded')
				}
				sim_live[g] = true
				sim_count++
				inserted++
			} else {
				updated++
			}
			last_put_op[g] = i
		} else {
			if sim_live[g] {
				sim_live[g] = false
				sim_count--
				removed++
			}
		}
	}

	// Preflight complete: snapshot all borrowed keys/values before mutating t so
	// inputs borrowed from t.get_view() or t.key_at() remain safe even when replaced.
	mut staged := build_staged_mutations(ops, hashes, group_rep, init_live, sim_live,
		last_put_op, num_groups)
	defer {
		if staged.cap > 0 {
			unsafe { staged.free() }
		}
	}

	// Phase 1: structural removals without ancestor rehashing.
	for i in 0 .. staged.len {
		if !staged[i].is_put {
			t.remove_no_rehash(staged[i].key, staged[i].kh)
			if staged[i].key.cap > 0 {
				unsafe { staged[i].key.free() }
				staged[i].key = []u8{}
			}
		}
	}

	// Phase 2: structural puts/updates without ancestor rehashing.
	mut leaf_rehashes := 0
	for i in 0 .. staged.len {
		if staged[i].is_put {
			k_owned := staged[i].key
			v_owned := staged[i].val
			staged[i].key = []u8{}
			staged[i].val = []u8{}
			t.put_owned_no_rehash(k_owned, v_owned, staged[i].kh)
			leaf_rehashes++
		}
	}

	// Phase 3: mark dirty ancestors on the final stable node array (zero stale-index risk)
	// and rehash each dirty internal node once bottom-up.
	mut internal_rehashes := 0
	if t.root_idx != -1 && staged.len > 0 {
		mut dirty := []bool{len: t.nodes.len, cap: t.nodes.len}
		mut scratch := init_internal_digest_scratch(t.schema_val, t.domain)
		for i in 0 .. staged.len {
			kh := staged[i].kh
			mut cur := t.root_idx
			for !t.nodes[cur].is_leaf {
				dirty[cur] = true
				bit := digest_bit(kh, t.nodes[cur].bit_pos)
				cur = if bit == 0 { t.nodes[cur].left } else { t.nodes[cur].right }
			}
		}
		internal_rehashes = t.rehash_dirty_bottom_up(t.root_idx, dirty, mut scratch)
		if dirty.cap > 0 {
			unsafe { dirty.free() }
		}
		if scratch.cap > 0 {
			unsafe { scratch.free() }
		}
	}

	return BatchReport{
		ops_applied:     n
		leaves_inserted: inserted
		leaves_updated:  updated
		leaves_removed:  removed
		nodes_rehashed:  leaf_rehashes + internal_rehashes
	}
}

// put_batch atomically inserts or updates all (key, value) pairs in items with
// single-pass dirty-ancestor SHA-256 recomputation.
pub fn (mut t MerkleTree) put_batch(items []BatchPutItem) !BatchReport {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if items.len == 0 {
		return BatchReport{}
	}
	mut ops := []MerkleBatchOp{len: items.len, cap: items.len}
	defer {
		if ops.cap > 0 {
			unsafe { ops.free() }
		}
	}
	for i in 0 .. items.len {
		ops[i] = MerkleBatchOp{
			kind:  .put
			key:   items[i].key
			value: items[i].value
		}
	}
	return t.apply_batch(ops)
}
