// Serializable Merkle subtree export and remote comparison (RM-13) so peers can
// locate and resolve state divergences over the wire without passing in-memory
// MerkleTree instances.
module merkle

import base.errors
import inspect
import memory

const subtree_header_bytes = 116
const subtree_node_fixed_bytes = 80

// SubtreePrefix addresses a canonical subtree in a crit-bit MerkleTree by the
// leading prefix_len bits (0..256) of its routing key_hash.
// prefix_len == 0 addresses the full tree root.
pub struct SubtreePrefix {
pub:
	key_hash   inspect.Digest
	prefix_len u16
}

// root_subtree_prefix returns the SubtreePrefix selecting the full MerkleTree root.
pub fn root_subtree_prefix() SubtreePrefix {
	return SubtreePrefix{
		prefix_len: 0
	}
}

// is_valid reports whether p has a valid prefix_len (0..256) and initialized key_hash when > 0.
pub fn (p SubtreePrefix) is_valid() bool {
	return p.prefix_len <= 256 && (p.prefix_len == 0 || p.key_hash.is_valid())
}

// equal reports exact equality of two valid SubtreePrefix values (false if either is invalid).
pub fn (p SubtreePrefix) equal(other SubtreePrefix) bool {
	if !p.is_valid() || !other.is_valid() {
		return false
	}
	if p.prefix_len != other.prefix_len {
		return false
	}
	if p.prefix_len == 0 {
		return true
	}
	return prefix_bits_equal(p.key_hash, other.key_hash, p.prefix_len)
}

// encoded_size returns the canonical 34-byte binary wire size of p (0 if invalid).
pub fn (p SubtreePrefix) encoded_size() int {
	if !p.is_valid() {
		return 0
	}
	return 34
}

// encode_into serializes p into dst (34 bytes: u16_le prefix_len || 32-byte key_hash).
// Leaves dst untouched on error.
pub fn (p SubtreePrefix) encode_into(mut dst []u8) !int {
	if !p.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid merkle subtree prefix')
	}
	if dst.len < 34 {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for subtree prefix')
	}
	write_u16_le(mut dst, 0, p.prefix_len)
	if p.prefix_len > 0 {
		kb := p.key_hash.bytes()
		for i in 0 .. 32 {
			dst[2 + i] = kb[i]
		}
	} else {
		for i in 0 .. 32 {
			dst[2 + i] = 0
		}
	}
	return 34
}

// decode_subtree_prefix decodes and validates a 34-byte canonical binary SubtreePrefix.
pub fn decode_subtree_prefix(raw []u8) !SubtreePrefix {
	if raw.len != 34 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid subtree prefix length')
	}
	plen := read_u16_le(raw, 0)
	if plen > 256 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid subtree prefix_len')
	}
	if plen == 0 {
		if !is_all_zero_32(raw, 2) {
			return errors.new_literal(err_corrupt_record, .corrupt, 'non-zero key_hash for root subtree prefix')
		}
		return root_subtree_prefix()
	}
	d := digest_from_raw32(raw, 2)!
	return SubtreePrefix{
		key_hash:   d
		prefix_len: plen
	}
}

fn prefix_bits_equal(a inspect.Digest, b inspect.Digest, prefix_len u16) bool {
	if prefix_len == 0 {
		return true
	}
	ba := a.bytes()
	bb := b.bytes()
	full_bytes := int(prefix_len >> 3)
	for i in 0 .. full_bytes {
		if ba[i] != bb[i] {
			return false
		}
	}
	rem := int(prefix_len & 7)
	if rem > 0 {
		mask := u8(0xff << u8(8 - rem))
		if (ba[full_bytes] & mask) != (bb[full_bytes] & mask) {
			return false
		}
	}
	return true
}

// SubtreeLimits configures strict bounds for exporting and decoding SubtreeSnapshots
// (zero hidden defaults; max_depth >= 1 and max_nodes >= 3 guarantee drilldown progress).
pub struct SubtreeLimits {
pub:
	max_depth       int
	max_nodes       int
	max_key_bytes   int
	max_total_bytes int
}

// validate verifies strictly valid SubtreeLimits ceilings representable on the wire.
pub fn (l SubtreeLimits) validate() ! {
	if l.max_depth < 1 || l.max_depth > 256 || l.max_nodes < 3 || l.max_nodes > max_i32
		|| l.max_key_bytes <= 0 || l.max_key_bytes > max_i32
		|| l.max_total_bytes < subtree_header_bytes || l.max_total_bytes > max_i32 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid merkle subtree limits')
	}
}

// SubtreeNodeKind distinguishes expanded internal nodes, unexpanded frontier nodes, and leaves.
pub enum SubtreeNodeKind {
	unset
	internal_expanded
	internal_frontier
	leaf
}

// SubtreeNodeView is a zero-allocation borrowed view of one node in a SubtreeSnapshot.
pub struct SubtreeNodeView {
pub:
	kind      SubtreeNodeKind
	bit_pos   u16
	left_idx  int
	right_idx int
	digest    MerkleDigest
	key_hash  inspect.Digest
	key       []u8
}

struct SubtreeNode {
mut:
	kind      SubtreeNodeKind
	bit_pos   u16
	left_idx  int = -1
	right_idx int = -1
	digest    MerkleDigest
	key_hash  inspect.Digest
	key       []u8
}

// SubtreeSnapshot is an owned, self-verifying, wire-serializable slice of a MerkleTree
// rooted at prefix. All expanded internal node SHA-256 digests are verified on decode.
// Single owner; call destroy() idempotently under -gc none.
pub struct SubtreeSnapshot {
	schema_val    u32
	tree_root_val MerkleDigest
	prefix_val    SubtreePrefix
	sub_dig_val   MerkleDigest
	empty_val     bool
	initialized   bool
mut:
	domain string
	nodes  []SubtreeNode
}

// is_valid reports whether s is initialized.
pub fn (s &SubtreeSnapshot) is_valid() bool {
	return s.initialized && s.tree_root_val.is_valid()
}

// schema_version returns the schema version bound to s.
pub fn (s &SubtreeSnapshot) schema_version() u32 {
	return s.schema_val
}

// domain_tag returns a borrowed view of s's domain separation tag.
pub fn (s &SubtreeSnapshot) domain_tag() string {
	return s.domain
}

// tree_root returns the full originating MerkleTree root digest at export time.
pub fn (s &SubtreeSnapshot) tree_root() MerkleDigest {
	return s.tree_root_val
}

// prefix returns the SubtreePrefix addressed by s.
pub fn (s &SubtreeSnapshot) prefix() SubtreePrefix {
	return s.prefix_val
}

// subtree_digest returns the digest of the exported subtree root (or empty root for root prefix).
pub fn (s &SubtreeSnapshot) subtree_digest() MerkleDigest {
	return s.sub_dig_val
}

// is_empty reports whether no keys exist under s's prefix.
pub fn (s &SubtreeSnapshot) is_empty() bool {
	return s.empty_val
}

// node_count returns the number of serialized nodes contained in s.
pub fn (s &SubtreeSnapshot) node_count() int {
	return s.nodes.len
}

// node_at returns a borrowed SubtreeNodeView for node index i.
pub fn (s &SubtreeSnapshot) node_at(i int) !SubtreeNodeView {
	if !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized subtree snapshot')
	}
	if i < 0 || i >= s.nodes.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'subtree node index out of bounds')
	}
	n := &s.nodes[i]
	return SubtreeNodeView{
		kind:      n.kind
		bit_pos:   n.bit_pos
		left_idx:  n.left_idx
		right_idx: n.right_idx
		digest:    n.digest
		key_hash:  n.key_hash
		key:       n.key
	}
}

// encoded_size returns the canonical binary wire size of s in bytes (0 if uninitialized or overflow).
pub fn (s &SubtreeSnapshot) encoded_size() int {
	if !s.is_valid() {
		return 0
	}
	mut total := memory.checked_add_u64(u64(subtree_header_bytes), u64(s.domain.len)) or {
		errors.destroy_error(err)
		return 0
	}
	for i in 0 .. s.nodes.len {
		node_sz := u64(subtree_node_fixed_bytes) + u64(s.nodes[i].key.len)
		total = memory.checked_add_u64(total, node_sz) or {
			errors.destroy_error(err)
			return 0
		}
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes s into dst in canonical binary format without mutating dst on error.
pub fn (s &SubtreeSnapshot) encode_into(mut dst []u8) !int {
	if !s.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized subtree snapshot')
	}
	total := s.encoded_size()
	if total <= 0 || dst.len < total {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for subtree snapshot')
	}
	dst[0] = `S`
	dst[1] = `M`
	dst[2] = `S`
	dst[3] = `1`
	write_u32_le(mut dst, 4, s.schema_val)
	write_u16_le(mut dst, 8, u16(s.domain.len))
	write_u16_le(mut dst, 10, s.prefix_val.prefix_len)
	write_u32_le(mut dst, 12, u32(s.nodes.len))
	write_u32_le(mut dst, 16, if s.empty_val { u32(1) } else { u32(0) })
	trb := s.tree_root_val.bytes()
	for i in 0 .. 32 {
		dst[20 + i] = trb[i]
	}
	if s.prefix_val.prefix_len > 0 {
		pb := s.prefix_val.key_hash.bytes()
		for i in 0 .. 32 {
			dst[52 + i] = pb[i]
		}
	} else {
		for i in 0 .. 32 {
			dst[52 + i] = 0
		}
	}
	if s.sub_dig_val.is_valid() {
		sb := s.sub_dig_val.bytes()
		for i in 0 .. 32 {
			dst[84 + i] = sb[i]
		}
	} else {
		for i in 0 .. 32 {
			dst[84 + i] = 0
		}
	}
	mut pos := subtree_header_bytes
	for i in 0 .. s.domain.len {
		dst[pos + i] = s.domain[i]
	}
	pos += s.domain.len
	for i in 0 .. s.nodes.len {
		n := &s.nodes[i]
		dst[pos] = u8(n.kind)
		dst[pos + 1] = 0
		write_u16_le(mut dst, pos + 2, n.bit_pos)
		l_u32 := if n.kind == .internal_expanded { u32(n.left_idx) } else { u32(0) }
		r_u32 := if n.kind == .internal_expanded { u32(n.right_idx) } else { u32(0) }
		write_u32_le(mut dst, pos + 4, l_u32)
		write_u32_le(mut dst, pos + 8, r_u32)
		write_u32_le(mut dst, pos + 12, u32(n.key.len))
		db := n.digest.bytes()
		khb := n.key_hash.bytes()
		for j in 0 .. 32 {
			dst[pos + 16 + j] = db[j]
			dst[pos + 48 + j] = khb[j]
		}
		pos += subtree_node_fixed_bytes
		for j in 0 .. n.key.len {
			dst[pos + j] = n.key[j]
		}
		pos += n.key.len
	}
	return total
}

// destroy frees s's owned domain and node key slices idempotently under -gc none.
pub fn (mut s SubtreeSnapshot) destroy() {
	if !s.initialized {
		return
	}
	for i in 0 .. s.nodes.len {
		if s.nodes[i].key.cap > 0 {
			unsafe { s.nodes[i].key.free() }
		}
	}
	if s.nodes.cap > 0 {
		unsafe { s.nodes.free() }
	}
	unsafe { s.domain.free() }
	s = SubtreeSnapshot{}
}

struct SubtreeCounter {
mut:
	count int
}

fn verify_decoded_subtree_node(nodes []SubtreeNode, idx int, depth int, max_depth int, min_bit int, prefix SubtreePrefix, schema u32, domain string, mut visited []bool, mut counter SubtreeCounter) ! {
	if idx < 0 || idx >= nodes.len || visited[idx] {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid or cyclic subtree snapshot node index')
	}
	if depth > max_depth {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'subtree snapshot exceeds max_depth')
	}
	if idx != counter.count {
		return errors.new_literal(err_corrupt_record, .corrupt, 'subtree snapshot nodes not in canonical pre-order')
	}
	visited[idx] = true
	counter.count++
	n := &nodes[idx]
	if prefix.prefix_len > 0 && !prefix_bits_equal(n.key_hash, prefix.key_hash, prefix.prefix_len) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'subtree snapshot node outside declared prefix')
	}
	if n.kind == .leaf {
		if n.bit_pos != 0 || n.key.len == 0 {
			return errors.new_literal(err_corrupt_record, .corrupt, 'invalid leaf in subtree snapshot')
		}
		if !routing_key_hash(n.key).equal(n.key_hash) {
			return errors.new_literal(err_corrupt_record, .corrupt, 'subtree snapshot leaf key_hash mismatch')
		}
		return
	}
	if int(n.bit_pos) < min_bit || n.bit_pos >= 256 || n.key.len != 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid internal node in subtree snapshot')
	}
	if n.kind == .internal_frontier {
		// Reject an unexpanded frontier at node 0 so follow-up drilldown strictly advances prefix_len.
		if idx == 0 {
			return errors.new_literal(err_corrupt_record, .corrupt, 'subtree snapshot root must not be unexpanded frontier')
		}
		return
	}
	if depth >= max_depth {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'expanded subtree node exceeds max_depth')
	}
	if n.left_idx <= idx || n.left_idx >= nodes.len || n.right_idx <= n.left_idx
		|| n.right_idx >= nodes.len {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid internal child indices in subtree snapshot')
	}
	verify_decoded_subtree_node(nodes, n.left_idx, depth + 1, max_depth, int(n.bit_pos) + 1,
		prefix, schema, domain, mut visited, mut counter)!
	verify_decoded_subtree_node(nodes, n.right_idx, depth + 1, max_depth, int(n.bit_pos) + 1,
		prefix, schema, domain, mut visited, mut counter)!
	ln := &nodes[n.left_idx]
	rn := &nodes[n.right_idx]
	if !prefix_bits_equal(ln.key_hash, n.key_hash, n.bit_pos)
		|| !prefix_bits_equal(rn.key_hash, n.key_hash, n.bit_pos) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'subtree child prefix disagrees with parent')
	}
	if digest_bit(ln.key_hash, n.bit_pos) != 0 || digest_bit(rn.key_hash, n.bit_pos) != 1 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'subtree child routing bit mismatch')
	}
	expected := internal_digest(schema, domain, n.bit_pos, ln.digest, rn.digest)
	if !expected.equal(n.digest) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'subtree internal node sha256 mismatch')
	}
}

fn is_all_zero_32(raw []u8, off int) bool {
	for i in 0 .. 32 {
		if raw[off + i] != 0 {
			return false
		}
	}
	return true
}

// decode_subtree_snapshot validates and decodes a canonical binary SubtreeSnapshot,
// verifying structural canonical pre-order, routing bits, leaf key_hashes, and every
// expanded internal node's SHA-256 digest fail-closed.
pub fn decode_subtree_snapshot(raw []u8, limits SubtreeLimits) !SubtreeSnapshot {
	limits.validate()!
	if raw.len > limits.max_total_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'subtree snapshot exceeds max_total_bytes')
	}
	if raw.len < subtree_header_bytes {
		return errors.new_literal(err_corrupt_record, .corrupt, 'truncated subtree snapshot')
	}
	if raw[0] != `S` || raw[1] != `M` || raw[2] != `S` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid subtree snapshot magic')
	}
	schema := read_u32_le(raw, 4)
	domain_len := int(read_u16_le(raw, 8))
	prefix_len := read_u16_le(raw, 10)
	node_count_u32 := read_u32_le(raw, 12)
	flags := read_u32_le(raw, 16)
	if schema == 0 || domain_len == 0 || domain_len > max_domain_tag_bytes || prefix_len > 256
		|| (flags & ~u32(1)) != 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid subtree snapshot header')
	}
	is_empty := (flags & u32(1)) != 0
	if u64(node_count_u32) > u64(limits.max_nodes) {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'subtree snapshot exceeds max_nodes')
	}
	node_count := int(node_count_u32)
	if is_empty && node_count != 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'empty subtree snapshot must have zero nodes')
	}
	if !is_empty && node_count == 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'non-empty subtree snapshot has zero nodes')
	}
	if subtree_header_bytes + domain_len > raw.len {
		return errors.new_literal(err_corrupt_record, .corrupt, 'truncated subtree snapshot domain')
	}
	payload_bytes := raw.len - (subtree_header_bytes + domain_len)
	if node_count > payload_bytes / subtree_node_fixed_bytes {
		return errors.new_literal(err_corrupt_record, .corrupt, 'subtree node count exceeds remaining bytes')
	}
	tree_root_d := digest_from_raw32(raw, 20)!
	mut prefix_d := inspect.Digest{}
	if prefix_len > 0 {
		prefix_d = digest_from_raw32(raw, 52)!
	} else if !is_all_zero_32(raw, 52) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'non-zero prefix hash for root prefix')
	}
	mut sub_dig := MerkleDigest{}
	if !is_empty || prefix_len == 0 {
		sd := digest_from_raw32(raw, 84)!
		sub_dig = MerkleDigest{
			inner: sd
		}
	} else if !is_all_zero_32(raw, 84) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'non-zero digest for empty non-root subtree')
	}
	mut dom_buf := []u8{len: domain_len, cap: domain_len}
	for i in 0 .. domain_len {
		dom_buf[i] = raw[subtree_header_bytes + i]
	}
	domain := dom_buf.bytestr()
	unsafe { dom_buf.free() }
	mut ok := false
	defer {
		if !ok {
			unsafe { domain.free() }
		}
	}
	mut nodes := if node_count > 0 {
		[]SubtreeNode{len: node_count, cap: node_count}
	} else {
		[]SubtreeNode{}
	}
	mut built := 0
	defer {
		if !ok {
			for i in 0 .. built {
				if nodes[i].key.cap > 0 {
					unsafe { nodes[i].key.free() }
				}
			}
			if nodes.cap > 0 {
				unsafe { nodes.free() }
			}
		}
	}
	mut pos := subtree_header_bytes + domain_len
	for i in 0 .. node_count {
		remaining := raw.len - pos
		if remaining < subtree_node_fixed_bytes {
			return errors.new_literal(err_corrupt_record, .corrupt, 'truncated subtree snapshot node')
		}
		kind_b := raw[pos]
		if raw[pos + 1] != 0 {
			return errors.new_literal(err_corrupt_record, .corrupt, 'non-zero reserved byte in subtree node')
		}
		kind := match kind_b {
			1 { SubtreeNodeKind.internal_expanded }
			2 { SubtreeNodeKind.internal_frontier }
			3 { SubtreeNodeKind.leaf }
			else {
				return errors.new_literal(err_corrupt_record, .corrupt, 'invalid subtree node kind')
			}
		}
		bp := read_u16_le(raw, pos + 2)
		l_u32 := read_u32_le(raw, pos + 4)
		r_u32 := read_u32_le(raw, pos + 8)
		klen_u32 := read_u32_le(raw, pos + 12)
		if kind != .internal_expanded && (l_u32 != 0 || r_u32 != 0) {
			return errors.new_literal(err_corrupt_record, .corrupt, 'non-zero child indices on non-expanded node')
		}
		if u64(klen_u32) > u64(limits.max_key_bytes) {
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'subtree node key exceeds max_key_bytes')
		}
		klen := int(klen_u32)
		if remaining - subtree_node_fixed_bytes < klen {
			return errors.new_literal(err_corrupt_record, .corrupt, 'truncated subtree node key')
		}
		nd := digest_from_raw32(raw, pos + 16)!
		kh := digest_from_raw32(raw, pos + 48)!
		pos += subtree_node_fixed_bytes
		key := if klen > 0 { clone_u8_slice(raw[pos..pos + klen]) } else { []u8{} }
		pos += klen
		nodes[i] = SubtreeNode{
			kind:      kind
			bit_pos:   bp
			left_idx:  if kind == .internal_expanded { int(l_u32) } else { -1 }
			right_idx: if kind == .internal_expanded { int(r_u32) } else { -1 }
			digest:    MerkleDigest{
				inner: nd
			}
			key_hash:  kh
			key:       key
		}
		built++
	}
	if pos != raw.len {
		return errors.new_literal(err_corrupt_record, .corrupt, 'trailing bytes in subtree snapshot')
	}

	prefix := SubtreePrefix{
		key_hash:   prefix_d
		prefix_len: prefix_len
	}
	tree_root := MerkleDigest{
		inner: tree_root_d
	}
	if is_empty {
		if prefix_len == 0 {
			emp := empty_root_digest(schema, domain)
			if !tree_root.equal(emp) || !sub_dig.equal(emp) {
				return errors.new_literal(err_corrupt_record, .corrupt, 'empty root digest mismatch in subtree snapshot')
			}
		}
	} else {
		mut visited := []bool{len: node_count, cap: node_count}
		mut counter := SubtreeCounter{}
		verify_decoded_subtree_node(nodes, 0, 0, limits.max_depth, int(prefix_len), prefix,
			schema, domain, mut visited, mut counter) or {
			if visited.cap > 0 {
				unsafe { visited.free() }
			}
			return err
		}
		if visited.cap > 0 {
			unsafe { visited.free() }
		}
		if counter.count != node_count {
			return errors.new_literal(err_corrupt_record, .corrupt, 'unreachable nodes in subtree snapshot')
		}
		if !nodes[0].digest.equal(sub_dig) {
			return errors.new_literal(err_corrupt_record, .corrupt, 'subtree root digest mismatch')
		}
		if prefix_len == 0 && !sub_dig.equal(tree_root) {
			return errors.new_literal(err_corrupt_record, .corrupt, 'root subtree digest differs from tree_root')
		}
	}

	ok = true
	return SubtreeSnapshot{
		schema_val:    schema
		tree_root_val: tree_root
		prefix_val:    prefix
		sub_dig_val:   sub_dig
		empty_val:     is_empty
		initialized:   true
		domain:        domain
		nodes:         nodes
	}
}

fn (t &MerkleTree) find_subtree_root(prefix SubtreePrefix) int {
	if t.root_idx == -1 {
		return -1
	}
	if prefix.prefix_len == 0 {
		return t.root_idx
	}
	mut cur := t.root_idx
	for !t.nodes[cur].is_leaf && t.nodes[cur].bit_pos < prefix.prefix_len {
		bit := digest_bit(prefix.key_hash, t.nodes[cur].bit_pos)
		cur = if bit == 0 { t.nodes[cur].left } else { t.nodes[cur].right }
	}
	if !prefix_bits_equal(t.nodes[cur].key_hash, prefix.key_hash, prefix.prefix_len) {
		return -1
	}
	return cur
}

struct BfsExportSlot {
	tree_idx int
	depth    int
mut:
	expanded bool
}

fn emit_subtree_preorder(t &MerkleTree, tree_idx int, expanded_map []bool, mut out []SubtreeNode, mut counter SubtreeCounter) int {
	my_idx := counter.count
	counter.count = my_idx + 1
	n := &t.nodes[tree_idx]
	if n.is_leaf {
		out[my_idx] = SubtreeNode{
			kind:     .leaf
			bit_pos:  0
			digest:   n.digest
			key_hash: n.key_hash
			key:      clone_u8_slice(n.key)
		}
		return my_idx
	}
	if !expanded_map[tree_idx] {
		out[my_idx] = SubtreeNode{
			kind:     .internal_frontier
			bit_pos:  n.bit_pos
			digest:   n.digest
			key_hash: n.key_hash
			key:      []u8{}
		}
		return my_idx
	}
	out[my_idx] = SubtreeNode{
		kind:     .internal_expanded
		bit_pos:  n.bit_pos
		digest:   n.digest
		key_hash: n.key_hash
		key:      []u8{}
	}
	l_idx := emit_subtree_preorder(t, n.left, expanded_map, mut out, mut counter)
	r_idx := emit_subtree_preorder(t, n.right, expanded_map, mut out, mut counter)
	out[my_idx].left_idx = l_idx
	out[my_idx].right_idx = r_idx
	return my_idx
}

// export_subtree exports a canonical, bounded, wire-serializable SubtreeSnapshot
// rooted at prefix using balanced BFS expansion within limits.
pub fn (t &MerkleTree) export_subtree(prefix SubtreePrefix, limits SubtreeLimits) !SubtreeSnapshot {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if !prefix.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid merkle subtree prefix')
	}
	limits.validate()!
	base_bytes := subtree_header_bytes + t.domain.len
	if base_bytes > limits.max_total_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'subtree header exceeds max_total_bytes')
	}
	tr := t.root()!
	sub_idx := t.find_subtree_root(prefix)
	if sub_idx == -1 {
		return SubtreeSnapshot{
			schema_val:    t.schema_val
			tree_root_val: tr
			prefix_val:    prefix
			sub_dig_val:   if prefix.prefix_len == 0 { tr } else { MerkleDigest{} }
			empty_val:     true
			initialized:   true
			domain:        t.domain.clone()
			nodes:         []SubtreeNode{}
		}
	}

	root_node := &t.nodes[sub_idx]
	if root_node.is_leaf && root_node.key.len > limits.max_key_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'subtree leaf key exceeds max_key_bytes')
	}
	mut used_bytes := base_bytes + subtree_node_fixed_bytes +
		if root_node.is_leaf { root_node.key.len } else { 0 }
	if used_bytes > limits.max_total_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'subtree root exceeds max_total_bytes')
	}

	mut queue := []BfsExportSlot{len: limits.max_nodes, cap: limits.max_nodes}
	mut expanded_map := []bool{len: t.nodes.len, cap: t.nodes.len}
	defer {
		if queue.cap > 0 {
			unsafe { queue.free() }
		}
		if expanded_map.cap > 0 {
			unsafe { expanded_map.free() }
		}
	}
	queue[0] = BfsExportSlot{
		tree_idx: sub_idx
		depth:    0
	}
	mut q_len := 1
	mut head := 0
	for head < q_len {
		slot := queue[head]
		head++
		tn := &t.nodes[slot.tree_idx]
		if tn.is_leaf || slot.depth >= limits.max_depth {
			continue
		}
		ln := &t.nodes[tn.left]
		rn := &t.nodes[tn.right]
		if (ln.is_leaf && ln.key.len > limits.max_key_bytes)
			|| (rn.is_leaf && rn.key.len > limits.max_key_bytes) {
			if slot.depth == 0 {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'subtree child key exceeds max_key_bytes')
			}
			continue
		}
		add_bytes := subtree_node_fixed_bytes * 2 +
			if ln.is_leaf { ln.key.len } else { 0 } + if rn.is_leaf { rn.key.len } else { 0 }
		if q_len + 2 > limits.max_nodes || used_bytes + add_bytes > limits.max_total_bytes {
			if slot.depth == 0 {
				return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'subtree root children exceed limits')
			}
			continue
		}
		expanded_map[slot.tree_idx] = true
		used_bytes += add_bytes
		queue[q_len] = BfsExportSlot{
			tree_idx: tn.left
			depth:    slot.depth + 1
		}
		queue[q_len + 1] = BfsExportSlot{
			tree_idx: tn.right
			depth:    slot.depth + 1
		}
		q_len += 2
	}

	mut out := []SubtreeNode{len: q_len, cap: q_len}
	mut counter := SubtreeCounter{}
	_ = emit_subtree_preorder(t, sub_idx, expanded_map, mut out, mut counter)
	return SubtreeSnapshot{
		schema_val:    t.schema_val
		tree_root_val: tr
		prefix_val:    prefix
		sub_dig_val:   t.nodes[sub_idx].digest
		empty_val:     false
		initialized:   true
		domain:        t.domain.clone()
		nodes:         out
	}
}

// SubtreeDiff holds the resolved key differences plus any remaining divergent frontier
// SubtreePrefixes and expected frontier digests requiring follow-up remote queries.
// Single owner; call destroy() idempotently under -gc none.
pub struct SubtreeDiff {
	remote_root  MerkleDigest
	compared_cnt int
	skipped_cnt  int
	initialized  bool
mut:
	only_local        [][]u8
	only_remote       [][]u8
	mod_keys          [][]u8
	divergent         []SubtreePrefix
	divergent_digests []MerkleDigest
}

// remote_tree_root returns the full remote tree_root digest carried by the compared snapshot.
pub fn (d &SubtreeDiff) remote_tree_root() MerkleDigest {
	return d.remote_root
}

// is_complete reports whether no unexpanded divergent frontier subtrees remain.
pub fn (d &SubtreeDiff) is_complete() bool {
	return d.initialized && d.divergent.len == 0
}

// is_equal reports whether the compared subtrees matched completely with zero differences.
pub fn (d &SubtreeDiff) is_equal() bool {
	return d.is_complete() && d.only_local.len == 0 && d.only_remote.len == 0
		&& d.mod_keys.len == 0
}

// only_in_local_count returns the count of resolved keys present only in the local tree.
pub fn (d &SubtreeDiff) only_in_local_count() int {
	return d.only_local.len
}

// only_in_remote_count returns the count of resolved keys present only in the remote snapshot.
pub fn (d &SubtreeDiff) only_in_remote_count() int {
	return d.only_remote.len
}

// modified_count returns the count of resolved keys present in both with differing digests.
pub fn (d &SubtreeDiff) modified_count() int {
	return d.mod_keys.len
}

// divergent_prefix_count returns the count of unexpanded remote frontier subtrees needing drilldown.
pub fn (d &SubtreeDiff) divergent_prefix_count() int {
	return d.divergent.len
}

// nodes_compared returns the number of nodes inspected during diff_subtree.
pub fn (d &SubtreeDiff) nodes_compared() int {
	return d.compared_cnt
}

// subtrees_skipped returns the number of identical subtrees pruned in O(1).
pub fn (d &SubtreeDiff) subtrees_skipped() int {
	return d.skipped_cnt
}

// only_in_local_at returns a borrowed view of the i-th local-only key.
pub fn (d &SubtreeDiff) only_in_local_at(i int) ![]u8 {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized subtree diff')
	}
	if i < 0 || i >= d.only_local.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'subtree diff index out of bounds')
	}
	return d.only_local[i]
}

// only_in_remote_at returns a borrowed view of the i-th remote-only key.
pub fn (d &SubtreeDiff) only_in_remote_at(i int) ![]u8 {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized subtree diff')
	}
	if i < 0 || i >= d.only_remote.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'subtree diff index out of bounds')
	}
	return d.only_remote[i]
}

// modified_at returns a borrowed view of the i-th modified key.
pub fn (d &SubtreeDiff) modified_at(i int) ![]u8 {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized subtree diff')
	}
	if i < 0 || i >= d.mod_keys.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'subtree diff index out of bounds')
	}
	return d.mod_keys[i]
}

// divergent_prefix_at returns the i-th divergent frontier SubtreePrefix for follow-up export_subtree.
pub fn (d &SubtreeDiff) divergent_prefix_at(i int) !SubtreePrefix {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized subtree diff')
	}
	if i < 0 || i >= d.divergent.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'subtree diff prefix index out of bounds')
	}
	return d.divergent[i]
}

// divergent_digest_at returns the expected frontier MerkleDigest for the i-th divergent prefix,
// enabling cross-round verification via diff_subtree_checked.
pub fn (d &SubtreeDiff) divergent_digest_at(i int) !MerkleDigest {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized subtree diff')
	}
	if i < 0 || i >= d.divergent_digests.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'subtree diff digest index out of bounds')
	}
	return d.divergent_digests[i]
}

// destroy frees every owned slice in d idempotently under -gc none.
pub fn (mut d SubtreeDiff) destroy() {
	if !d.initialized {
		return
	}
	for i in 0 .. d.only_local.len {
		if d.only_local[i].cap > 0 {
			unsafe { d.only_local[i].free() }
		}
	}
	if d.only_local.cap > 0 {
		unsafe { d.only_local.free() }
	}
	for i in 0 .. d.only_remote.len {
		if d.only_remote[i].cap > 0 {
			unsafe { d.only_remote[i].free() }
		}
	}
	if d.only_remote.cap > 0 {
		unsafe { d.only_remote.free() }
	}
	for i in 0 .. d.mod_keys.len {
		if d.mod_keys[i].cap > 0 {
			unsafe { d.mod_keys[i].free() }
		}
	}
	if d.mod_keys.cap > 0 {
		unsafe { d.mod_keys.free() }
	}
	if d.divergent.cap > 0 {
		unsafe { d.divergent.free() }
	}
	if d.divergent_digests.cap > 0 {
		unsafe { d.divergent_digests.free() }
	}
	d = SubtreeDiff{}
}

fn push_prefix(mut arr []SubtreePrefix, item SubtreePrefix) {
	if arr.len < arr.cap {
		arr << item
		return
	}
	new_cap := if arr.cap == 0 { 8 } else { arr.cap * 2 }
	mut next := []SubtreePrefix{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = item
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	arr = unsafe { next }
}

fn push_digest(mut arr []MerkleDigest, item MerkleDigest) {
	if arr.len < arr.cap {
		arr << item
		return
	}
	new_cap := if arr.cap == 0 { 8 } else { arr.cap * 2 }
	mut next := []MerkleDigest{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = item
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	arr = unsafe { next }
}

fn push_divergent(mut rep SubtreeDiff, pfx SubtreePrefix, dig MerkleDigest) {
	push_prefix(mut rep.divergent, pfx)
	push_digest(mut rep.divergent_digests, dig)
}

fn collect_remote_subtree(remote &SubtreeSnapshot, nb_idx int, mut rep SubtreeDiff) {
	if nb_idx == -1 {
		return
	}
	nb := &remote.nodes[nb_idx]
	if nb.kind == .leaf {
		push_owned_bytes(mut rep.only_remote, clone_u8_slice(nb.key))
		return
	}
	if nb.kind == .internal_frontier {
		push_divergent(mut rep, SubtreePrefix{
			key_hash:   nb.key_hash
			prefix_len: nb.bit_pos
		}, nb.digest)
		return
	}
	collect_remote_subtree(remote, nb.left_idx, mut rep)
	collect_remote_subtree(remote, nb.right_idx, mut rep)
}

fn diff_subtree_nodes(a &MerkleTree, na_idx int, remote &SubtreeSnapshot, nb_idx int, mut cnt DiffCounters, mut rep SubtreeDiff) {
	if na_idx == -1 && nb_idx == -1 {
		return
	}
	if na_idx == -1 {
		collect_remote_subtree(remote, nb_idx, mut rep)
		return
	}
	if nb_idx == -1 {
		collect_subtree_keys(a, na_idx, mut rep.only_local)
		return
	}
	cnt.compared++
	na := &a.nodes[na_idx]
	nb := &remote.nodes[nb_idx]
	if na.digest.equal(nb.digest) {
		cnt.skipped++
		return
	}
	if na.is_leaf && nb.kind == .leaf {
		if bytes_equal(na.key, nb.key) {
			push_owned_bytes(mut rep.mod_keys, clone_u8_slice(na.key))
		} else {
			push_owned_bytes(mut rep.only_local, clone_u8_slice(na.key))
			push_owned_bytes(mut rep.only_remote, clone_u8_slice(nb.key))
		}
		return
	}
	if !na.is_leaf && nb.kind == .leaf {
		if !prefix_bits_equal(na.key_hash, nb.key_hash, na.bit_pos) {
			collect_subtree_keys(a, na_idx, mut rep.only_local)
			push_owned_bytes(mut rep.only_remote, clone_u8_slice(nb.key))
			return
		}
		bit := digest_bit(nb.key_hash, na.bit_pos)
		if bit == 0 {
			collect_subtree_keys(a, na.right, mut rep.only_local)
			diff_subtree_nodes(a, na.left, remote, nb_idx, mut cnt, mut rep)
		} else {
			collect_subtree_keys(a, na.left, mut rep.only_local)
			diff_subtree_nodes(a, na.right, remote, nb_idx, mut cnt, mut rep)
		}
		return
	}
	if nb.kind == .internal_frontier {
		if !na.is_leaf && na.bit_pos < nb.bit_pos {
			if !prefix_bits_equal(na.key_hash, nb.key_hash, na.bit_pos) {
				collect_subtree_keys(a, na_idx, mut rep.only_local)
				push_divergent(mut rep, SubtreePrefix{
					key_hash:   nb.key_hash
					prefix_len: nb.bit_pos
				}, nb.digest)
				return
			}
			bit := digest_bit(nb.key_hash, na.bit_pos)
			if bit == 0 {
				collect_subtree_keys(a, na.right, mut rep.only_local)
				diff_subtree_nodes(a, na.left, remote, nb_idx, mut cnt, mut rep)
			} else {
				collect_subtree_keys(a, na.left, mut rep.only_local)
				diff_subtree_nodes(a, na.right, remote, nb_idx, mut cnt, mut rep)
			}
			return
		}
		// Check whether na's subtree actually shares nb's prefix bits before deferring.
		if !prefix_bits_equal(na.key_hash, nb.key_hash, nb.bit_pos) {
			collect_subtree_keys(a, na_idx, mut rep.only_local)
		}
		push_divergent(mut rep, SubtreePrefix{
			key_hash:   nb.key_hash
			prefix_len: nb.bit_pos
		}, nb.digest)
		return
	}
	// nb.kind == .internal_expanded
	if na.is_leaf {
		if !prefix_bits_equal(na.key_hash, nb.key_hash, nb.bit_pos) {
			push_owned_bytes(mut rep.only_local, clone_u8_slice(na.key))
			collect_remote_subtree(remote, nb_idx, mut rep)
			return
		}
		bit := digest_bit(na.key_hash, nb.bit_pos)
		if bit == 0 {
			collect_remote_subtree(remote, nb.right_idx, mut rep)
			diff_subtree_nodes(a, na_idx, remote, nb.left_idx, mut cnt, mut rep)
		} else {
			collect_remote_subtree(remote, nb.left_idx, mut rep)
			diff_subtree_nodes(a, na_idx, remote, nb.right_idx, mut cnt, mut rep)
		}
		return
	}
	if na.bit_pos == nb.bit_pos {
		if !prefix_bits_equal(na.key_hash, nb.key_hash, nb.bit_pos) {
			collect_subtree_keys(a, na_idx, mut rep.only_local)
			collect_remote_subtree(remote, nb_idx, mut rep)
			return
		}
		diff_subtree_nodes(a, na.left, remote, nb.left_idx, mut cnt, mut rep)
		diff_subtree_nodes(a, na.right, remote, nb.right_idx, mut cnt, mut rep)
		return
	}
	if na.bit_pos < nb.bit_pos {
		if !prefix_bits_equal(na.key_hash, nb.key_hash, na.bit_pos) {
			collect_subtree_keys(a, na_idx, mut rep.only_local)
			collect_remote_subtree(remote, nb_idx, mut rep)
			return
		}
		bit := digest_bit(nb.key_hash, na.bit_pos)
		if bit == 0 {
			collect_subtree_keys(a, na.right, mut rep.only_local)
			diff_subtree_nodes(a, na.left, remote, nb_idx, mut cnt, mut rep)
		} else {
			collect_subtree_keys(a, na.left, mut rep.only_local)
			diff_subtree_nodes(a, na.right, remote, nb_idx, mut cnt, mut rep)
		}
		return
	}
	if !prefix_bits_equal(na.key_hash, nb.key_hash, nb.bit_pos) {
		collect_subtree_keys(a, na_idx, mut rep.only_local)
		collect_remote_subtree(remote, nb_idx, mut rep)
		return
	}
	bit := digest_bit(na.key_hash, nb.bit_pos)
	if bit == 0 {
		collect_remote_subtree(remote, nb.right_idx, mut rep)
		diff_subtree_nodes(a, na_idx, remote, nb.left_idx, mut cnt, mut rep)
	} else {
		collect_remote_subtree(remote, nb.left_idx, mut rep)
		diff_subtree_nodes(a, na_idx, remote, nb.right_idx, mut cnt, mut rep)
	}
}

// diff_subtree compares t's matching subtree against a wire-decoded remote SubtreeSnapshot,
// pruning identical subtrees in O(1) and reporting both resolved key differences and any
// remaining divergent frontier prefixes for follow-up round-trips.
pub fn (t &MerkleTree) diff_subtree(remote &SubtreeSnapshot) !SubtreeDiff {
	if !t.initialized || !remote.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree or subtree snapshot')
	}
	if t.schema_val != remote.schema_val {
		return errors.new_literal(err_schema_mismatch, .conflict, 'merkle subtree diff schema version mismatch')
	}
	if t.domain != remote.domain {
		return errors.new_literal(err_domain_mismatch, .conflict, 'merkle subtree diff domain tag mismatch')
	}
	mut rep := SubtreeDiff{
		remote_root:       remote.tree_root_val
		initialized:       true
		only_local:        [][]u8{cap: 4}
		only_remote:       [][]u8{cap: 4}
		mod_keys:          [][]u8{cap: 4}
		divergent:         []SubtreePrefix{cap: 4}
		divergent_digests: []MerkleDigest{cap: 4}
	}
	mut cnt := DiffCounters{}
	local_sub := t.find_subtree_root(remote.prefix_val)
	remote_sub := if remote.empty_val { -1 } else { 0 }
	diff_subtree_nodes(t, local_sub, remote, remote_sub, mut cnt, mut rep)
	sort_owned_bytes(mut rep.only_local)
	sort_owned_bytes(mut rep.only_remote)
	sort_owned_bytes(mut rep.mod_keys)
	return SubtreeDiff{
		remote_root:       remote.tree_root_val
		compared_cnt:      cnt.compared
		skipped_cnt:       cnt.skipped
		initialized:       true
		only_local:        rep.only_local
		only_remote:       rep.only_remote
		mod_keys:          rep.mod_keys
		divergent:         rep.divergent
		divergent_digests: rep.divergent_digests
	}
}

// diff_subtree_checked verifies cross-round consistency before running diff_subtree:
// remote.tree_root() must match expected_tree_root (detecting concurrent remote mutation
// between rounds), remote.prefix() must equal expected_prefix, and remote.subtree_digest()
// must match expected_subtree_digest from the prior round's frontier.
pub fn (t &MerkleTree) diff_subtree_checked(remote &SubtreeSnapshot, expected_tree_root MerkleDigest, expected_prefix SubtreePrefix, expected_subtree_digest MerkleDigest) !SubtreeDiff {
	if !t.initialized || !remote.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree or subtree snapshot')
	}
	if !expected_tree_root.is_valid() || !expected_prefix.is_valid()
		|| !expected_subtree_digest.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid expected subtree round binding')
	}
	if !remote.tree_root_val.equal(expected_tree_root) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'remote merkle tree_root changed across drilldown rounds')
	}
	if !remote.prefix_val.equal(expected_prefix) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'remote subtree prefix does not match requested prefix')
	}
	if remote.empty_val || !remote.sub_dig_val.equal(expected_subtree_digest) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'remote subtree digest does not match prior frontier digest')
	}
	return t.diff_subtree(remote)
}
