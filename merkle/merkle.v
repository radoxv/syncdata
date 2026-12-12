// Module merkle provides a canonical domain- and schema-separated crit-bit binary
// SHA-256 MerkleTree with O(k log N) subtree-skipping diff, standalone verifiable
// InclusionProofs, and a thread-safe journal-backed ChangeJournal with explicit
// expired-cursor semantics.
// Layer 0: zero internal syncdata imports.
module merkle

import base.errors
import inspect
import security.primitives

// Local stable error codes for module syncdata.merkle (251000..251999).
pub const err_invalid_config = 251001
pub const err_uninitialized = 251002
pub const err_invalid_input = 251003
pub const err_limit_exceeded = 251004
pub const err_schema_mismatch = 251005
pub const err_domain_mismatch = 251006
pub const err_not_found = 251007
pub const err_proof_invalid = 251008
pub const err_cursor_expired = 251009
pub const err_cursor_invalid = 251010
pub const err_corrupt_record = 251011
pub const err_buffer_too_small = 251012
pub const err_closed = 251013
pub const err_canceled = 251014
pub const err_deadline_exceeded = 251015
pub const err_invalid_context = 251016
pub const err_io_failed = 251017

const hex_digits = '0123456789abcdef'

fn clone_u8_slice(src []u8) []u8 {
	if src.len == 0 {
		return []u8{}
	}
	mut out := []u8{len: src.len, cap: src.len}
	for i in 0 .. src.len {
		out[i] = src[i]
	}
	return out
}

fn bytes_equal(a []u8, b []u8) bool {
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

fn cmp_bytes(a []u8, b []u8) int {
	n := if a.len < b.len { a.len } else { b.len }
	for i in 0 .. n {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	if a.len < b.len {
		return -1
	}
	if a.len > b.len {
		return 1
	}
	return 0
}

fn write_u16_le(mut dst []u8, off int, v u16) {
	dst[off] = u8(v & u16(0xff))
	dst[off + 1] = u8((v >> 8) & u16(0xff))
}

fn write_u32_le(mut dst []u8, off int, v u32) {
	dst[off] = u8(v & u32(0xff))
	dst[off + 1] = u8((v >> 8) & u32(0xff))
	dst[off + 2] = u8((v >> 16) & u32(0xff))
	dst[off + 3] = u8((v >> 24) & u32(0xff))
}

fn write_u64_le(mut dst []u8, off int, v u64) {
	for i in 0 .. 8 {
		dst[off + i] = u8((v >> u64(i * 8)) & u64(0xff))
	}
}

fn read_u16_le(src []u8, off int) u16 {
	return u16(src[off]) | (u16(src[off + 1]) << 8)
}

fn read_u32_le(src []u8, off int) u32 {
	return u32(src[off]) | (u32(src[off + 1]) << 8) | (u32(src[off + 2]) << 16) | (u32(src[off + 3]) << 24)
}

fn read_u64_le(src []u8, off int) u64 {
	mut v := u64(0)
	for i in 0 .. 8 {
		v |= u64(src[off + i]) << u64(i * 8)
	}
	return v
}

fn digest_from_raw32(src []u8, off int) !inspect.Digest {
	mut hex_buf := []u8{len: 64, cap: 64}
	for i in 0 .. 32 {
		b := src[off + i]
		hex_buf[i * 2] = hex_digits[b >> 4]
		hex_buf[i * 2 + 1] = hex_digits[b & 0x0f]
	}
	hex_str := hex_buf.bytestr()
	unsafe { hex_buf.free() }
	d := inspect.digest_from_hex(hex_str) or {
		unsafe { hex_str.free() }
		errors.destroy_error(err)
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid digest bytes')
	}
	unsafe { hex_str.free() }
	return d
}

fn routing_key_hash(key []u8) inspect.Digest {
	mut buf := []u8{len: 5 + key.len, cap: 5 + key.len}
	buf[0] = 0x03
	write_u32_le(mut buf, 1, u32(key.len))
	for i in 0 .. key.len {
		buf[5 + i] = key[i]
	}
	d := primitives.sha256(buf)
	unsafe { buf.free() }
	return d
}

fn empty_root_digest(schema u32, domain string) MerkleDigest {
	mut buf := []u8{len: 9 + domain.len, cap: 9 + domain.len}
	buf[0] = 0x00
	write_u32_le(mut buf, 1, schema)
	write_u32_le(mut buf, 5, u32(domain.len))
	for i in 0 .. domain.len {
		buf[9 + i] = domain[i]
	}
	d := primitives.sha256(buf)
	unsafe { buf.free() }
	return MerkleDigest{
		inner: d
	}
}

fn leaf_digest(schema u32, domain string, key []u8, val []u8) MerkleDigest {
	total := 17 + domain.len + key.len + val.len
	mut buf := []u8{len: total, cap: total}
	buf[0] = 0x01
	write_u32_le(mut buf, 1, schema)
	write_u32_le(mut buf, 5, u32(domain.len))
	mut pos := 9
	for i in 0 .. domain.len {
		buf[pos + i] = domain[i]
	}
	pos += domain.len
	write_u32_le(mut buf, pos, u32(key.len))
	pos += 4
	for i in 0 .. key.len {
		buf[pos + i] = key[i]
	}
	pos += key.len
	write_u32_le(mut buf, pos, u32(val.len))
	pos += 4
	for i in 0 .. val.len {
		buf[pos + i] = val[i]
	}
	d := primitives.sha256(buf)
	unsafe { buf.free() }
	return MerkleDigest{
		inner: d
	}
}

fn internal_digest(schema u32, domain string, bit_pos u16, left MerkleDigest, right MerkleDigest) MerkleDigest {
	total := 11 + domain.len + 64
	mut buf := []u8{len: total, cap: total}
	buf[0] = 0x02
	write_u32_le(mut buf, 1, schema)
	write_u32_le(mut buf, 5, u32(domain.len))
	mut pos := 9
	for i in 0 .. domain.len {
		buf[pos + i] = domain[i]
	}
	pos += domain.len
	write_u16_le(mut buf, pos, bit_pos)
	pos += 2
	lb := left.bytes()
	rb := right.bytes()
	for i in 0 .. 32 {
		buf[pos + i] = lb[i]
		buf[pos + 32 + i] = rb[i]
	}
	d := primitives.sha256(buf)
	unsafe { buf.free() }
	return MerkleDigest{
		inner: d
	}
}

@[inline]
fn digest_bit(d inspect.Digest, bit_pos u16) u8 {
	b := d.bytes()
	byte_idx := int(bit_pos >> 3)
	mask := u8(0x80 >> (bit_pos & 7))
	return if (b[byte_idx] & mask) != 0 { u8(1) } else { u8(0) }
}

fn first_diff_bit(a inspect.Digest, b inspect.Digest) int {
	ba := a.bytes()
	bb := b.bytes()
	for i in 0 .. 32 {
		if ba[i] != bb[i] {
			diff := ba[i] ^ bb[i]
			for k in 0 .. 8 {
				if (diff & u8(0x80 >> k)) != 0 {
					return i * 8 + k
				}
			}
		}
	}
	return -1
}

// max_domain_tag_bytes is the ceiling for Merkle domain separation tags.
pub const max_domain_tag_bytes = 128

// MerkleDigest wraps a zero-allocation FIPS 180-4 SHA-256 inspect.Digest.
// Zero value fails closed (is_valid() == false).
pub struct MerkleDigest {
	inner inspect.Digest
}

// digest_from_inspect wraps an initialized inspect.Digest into a MerkleDigest.
pub fn digest_from_inspect(d inspect.Digest) !MerkleDigest {
	if !d.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'uninitialized sha256 digest')
	}
	return MerkleDigest{
		inner: d
	}
}

// is_valid reports whether d holds a valid SHA-256 digest.
pub fn (d MerkleDigest) is_valid() bool {
	return d.inner.is_valid()
}

// as_inspect_digest returns the underlying inspect.Digest value.
pub fn (d MerkleDigest) as_inspect_digest() inspect.Digest {
	return d.inner
}

// bytes returns the raw 32-byte digest array.
pub fn (d MerkleDigest) bytes() [32]u8 {
	return d.inner.bytes()
}

// equal reports exact equality of two valid MerkleDigests.
pub fn (d MerkleDigest) equal(other MerkleDigest) bool {
	return d.inner.equal(other.inner)
}

// hex_into writes the 64 lowercase ASCII hex characters of d into dst.
// Leaves dst untouched on error.
pub fn (d MerkleDigest) hex_into(mut dst []u8) !int {
	if !d.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle digest')
	}
	if dst.len < 64 {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer smaller than 64 bytes')
	}
	return d.inner.format_hex_into(mut dst) or {
		errors.destroy_error(err)
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer smaller than 64 bytes')
	}
}

// SnapshotDigest binds a root MerkleDigest to its schema_version, domain_tag, and entry_count.
// Single owner; call destroy() idempotently under -gc none.
pub struct SnapshotDigest {
	root_val    MerkleDigest
	schema_val  u32
	count_val   int
	initialized bool
mut:
	domain string
}

// is_valid reports whether s is initialized.
pub fn (s &SnapshotDigest) is_valid() bool {
	return s.initialized && s.root_val.is_valid()
}

// root returns the root MerkleDigest of s.
pub fn (s &SnapshotDigest) root() MerkleDigest {
	return s.root_val
}

// schema_version returns the schema version bound to s.
pub fn (s &SnapshotDigest) schema_version() u32 {
	return s.schema_val
}

// domain_tag returns a borrowed view of s's domain tag.
pub fn (s &SnapshotDigest) domain_tag() string {
	return s.domain
}

// entry_count returns the number of entries summarized by s.
pub fn (s &SnapshotDigest) entry_count() int {
	return s.count_val
}

// matches checks whether s and other have identical root digest after verifying
// identical schema_version and domain_tag fail-closed.
pub fn (s &SnapshotDigest) matches(other &SnapshotDigest) !bool {
	if !s.is_valid() || !other.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized snapshot digest')
	}
	if s.schema_val != other.schema_val {
		return errors.new_literal(err_schema_mismatch, .conflict, 'snapshot digest schema mismatch')
	}
	if s.domain != other.domain {
		return errors.new_literal(err_domain_mismatch, .conflict, 'snapshot digest domain mismatch')
	}
	return s.root_val.equal(other.root_val) && s.count_val == other.count_val
}

// destroy releases s's owned domain_tag string idempotently under -gc none.
pub fn (mut s SnapshotDigest) destroy() {
	if !s.initialized {
		return
	}
	unsafe { s.domain.free() }
	s = SnapshotDigest{}
}

// ProofStep records one crit-bit internal node sibling along an InclusionProof path.
pub struct ProofStep {
pub:
	bit_pos          u16
	sibling          MerkleDigest
	sibling_is_right bool
}

// InclusionProof is a standalone verifiable membership proof binding a key/value
// to a root MerkleDigest under an explicit schema_version and domain_tag.
// Single owner; call destroy() idempotently under -gc none.
pub struct InclusionProof {
	root_val    MerkleDigest
	schema_val  u32
	initialized bool
mut:
	domain string
	steps  []ProofStep
}

// is_valid reports whether p is initialized.
pub fn (p &InclusionProof) is_valid() bool {
	return p.initialized && p.root_val.is_valid()
}

// root returns the expected root MerkleDigest bound to p.
pub fn (p &InclusionProof) root() MerkleDigest {
	return p.root_val
}

// schema_version returns the schema version bound to p.
pub fn (p &InclusionProof) schema_version() u32 {
	return p.schema_val
}

// domain_tag returns a borrowed view of the domain tag bound to p.
pub fn (p &InclusionProof) domain_tag() string {
	return p.domain
}

// step_count returns the number of sibling steps from leaf to root.
pub fn (p &InclusionProof) step_count() int {
	return p.steps.len
}

// step_at returns the ProofStep at index i (0 = closest to leaf).
pub fn (p &InclusionProof) step_at(i int) !ProofStep {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized inclusion proof')
	}
	if i < 0 || i >= p.steps.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'proof step index out of bounds')
	}
	return p.steps[i]
}

// encoded_size returns the canonical binary byte length of p (0 if uninitialized).
pub fn (p &InclusionProof) encoded_size() int {
	if !p.initialized {
		return 0
	}
	return 48 + p.domain.len + p.steps.len * 35
}

// encode_into serializes p into dst in canonical binary format without mutating dst on error.
pub fn (p &InclusionProof) encode_into(mut dst []u8) !int {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized inclusion proof')
	}
	total := p.encoded_size()
	if dst.len < total {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for inclusion proof')
	}
	dst[0] = `S`
	dst[1] = `M`
	dst[2] = `P`
	dst[3] = `1`
	write_u32_le(mut dst, 4, p.schema_val)
	write_u16_le(mut dst, 8, u16(p.domain.len))
	write_u16_le(mut dst, 10, u16(p.steps.len))
	rb := p.root_val.bytes()
	for i in 0 .. 32 {
		dst[12 + i] = rb[i]
	}
	write_u32_le(mut dst, 44, u32(0))
	mut pos := 48
	for i in 0 .. p.domain.len {
		dst[pos + i] = p.domain[i]
	}
	pos += p.domain.len
	for i in 0 .. p.steps.len {
		st := p.steps[i]
		write_u16_le(mut dst, pos, st.bit_pos)
		dst[pos + 2] = if st.sibling_is_right { u8(1) } else { u8(0) }
		sb := st.sibling.bytes()
		for j in 0 .. 32 {
			dst[pos + 3 + j] = sb[j]
		}
		pos += 35
	}
	return total
}

// decode_inclusion_proof decodes and validates a canonical binary InclusionProof.
pub fn decode_inclusion_proof(raw []u8, max_steps int, max_domain_bytes int) !InclusionProof {
	if max_steps <= 0 || max_steps > 256 || max_domain_bytes <= 0
		|| max_domain_bytes > max_domain_tag_bytes {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid proof decode limits')
	}
	if raw.len < 48 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'truncated inclusion proof')
	}
	if raw[0] != `S` || raw[1] != `M` || raw[2] != `P` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid inclusion proof magic')
	}
	schema := read_u32_le(raw, 4)
	domain_len := int(read_u16_le(raw, 8))
	step_count := int(read_u16_le(raw, 10))
	flags := read_u32_le(raw, 44)
	if schema == 0 || domain_len == 0 || domain_len > max_domain_bytes || step_count > max_steps
		|| flags != 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid inclusion proof header fields')
	}
	expected_len := 48 + domain_len + step_count * 35
	if raw.len != expected_len {
		return errors.new_literal(err_corrupt_record, .corrupt, 'inclusion proof length mismatch')
	}
	root_d := digest_from_raw32(raw, 12)!
	mut dom_buf := []u8{len: domain_len, cap: domain_len}
	for i in 0 .. domain_len {
		dom_buf[i] = raw[48 + i]
	}
	domain := dom_buf.bytestr()
	unsafe { dom_buf.free() }
	mut ok := false
	mut steps := if step_count > 0 {
		[]ProofStep{len: step_count, cap: step_count}
	} else {
		[]ProofStep{}
	}
	defer {
		if !ok {
			if steps.cap > 0 {
				unsafe { steps.free() }
			}
			unsafe { domain.free() }
		}
	}
	mut pos := 48 + domain_len
	mut prev_bit := 256
	for i in 0 .. step_count {
		bp := read_u16_le(raw, pos)
		side := raw[pos + 2]
		if bp >= 256 || int(bp) >= prev_bit || (side != 0 && side != 1) {
			return errors.new_literal(err_corrupt_record, .corrupt, 'invalid inclusion proof step')
		}
		prev_bit = int(bp)
		sib_d := digest_from_raw32(raw, pos + 3)!
		steps[i] = ProofStep{
			bit_pos:          bp
			sibling:          MerkleDigest{
				inner: sib_d
			}
			sibling_is_right: side == 1
		}
		pos += 35
	}
	ok = true
	return InclusionProof{
		root_val:    MerkleDigest{
			inner: root_d
		}
		schema_val:  schema
		initialized: true
		domain:      domain
		steps:       steps
	}
}

// destroy frees p's owned steps and domain string idempotently under -gc none.
pub fn (mut p InclusionProof) destroy() {
	if !p.initialized {
		return
	}
	if p.steps.cap > 0 {
		unsafe { p.steps.free() }
	}
	unsafe { p.domain.free() }
	p = InclusionProof{}
}

// DiffReport holds the exact key differences and subtree-pruning telemetry produced
// by MerkleTree.diff. Single owner; call destroy() idempotently under -gc none.
pub struct DiffReport {
	compared_cnt int
	skipped_cnt  int
	initialized  bool
mut:
	only_left  [][]u8
	only_right [][]u8
	mod_keys   [][]u8
}

// is_equal reports whether both trees had identical key-value sets.
pub fn (d &DiffReport) is_equal() bool {
	return d.initialized && d.only_left.len == 0 && d.only_right.len == 0 && d.mod_keys.len == 0
}

// only_in_left_count returns the count of keys present only in the left tree.
pub fn (d &DiffReport) only_in_left_count() int {
	return d.only_left.len
}

// only_in_right_count returns the count of keys present only in the right tree.
pub fn (d &DiffReport) only_in_right_count() int {
	return d.only_right.len
}

// modified_count returns the count of keys present in both trees with differing values.
pub fn (d &DiffReport) modified_count() int {
	return d.mod_keys.len
}

// nodes_compared returns the number of tree nodes inspected during diff.
pub fn (d &DiffReport) nodes_compared() int {
	return d.compared_cnt
}

// subtrees_skipped returns the number of identical subtrees pruned in O(1) during diff.
pub fn (d &DiffReport) subtrees_skipped() int {
	return d.skipped_cnt
}

// only_in_left_at returns a borrowed view of the i-th key present only in the left tree.
pub fn (d &DiffReport) only_in_left_at(i int) ![]u8 {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized diff report')
	}
	if i < 0 || i >= d.only_left.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'diff index out of bounds')
	}
	return d.only_left[i]
}

// only_in_right_at returns a borrowed view of the i-th key present only in the right tree.
pub fn (d &DiffReport) only_in_right_at(i int) ![]u8 {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized diff report')
	}
	if i < 0 || i >= d.only_right.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'diff index out of bounds')
	}
	return d.only_right[i]
}

// modified_at returns a borrowed view of the i-th modified key.
pub fn (d &DiffReport) modified_at(i int) ![]u8 {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized diff report')
	}
	if i < 0 || i >= d.mod_keys.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'diff index out of bounds')
	}
	return d.mod_keys[i]
}

// destroy frees every owned key slice in d idempotently under -gc none.
pub fn (mut d DiffReport) destroy() {
	if !d.initialized {
		return
	}
	for i in 0 .. d.only_left.len {
		if d.only_left[i].cap > 0 {
			unsafe { d.only_left[i].free() }
		}
	}
	if d.only_left.cap > 0 {
		unsafe { d.only_left.free() }
	}
	for i in 0 .. d.only_right.len {
		if d.only_right[i].cap > 0 {
			unsafe { d.only_right[i].free() }
		}
	}
	if d.only_right.cap > 0 {
		unsafe { d.only_right.free() }
	}
	for i in 0 .. d.mod_keys.len {
		if d.mod_keys[i].cap > 0 {
			unsafe { d.mod_keys[i].free() }
		}
	}
	if d.mod_keys.cap > 0 {
		unsafe { d.mod_keys.free() }
	}
	d = DiffReport{}
}

// MerkleTreeConfig configures schema version, domain separation tag, and entry/payload ceilings.
pub struct MerkleTreeConfig {
pub:
	schema_version  u32
	domain_tag      string
	max_entries     int
	max_key_bytes   int
	max_value_bytes int
}

// validate verifies non-zero schema_version, bounded non-empty domain_tag, and positive limits.
pub fn (c MerkleTreeConfig) validate() ! {
	if c.schema_version == 0 || c.domain_tag == '' || c.domain_tag.len > max_domain_tag_bytes
		|| c.max_entries <= 0 || c.max_key_bytes <= 0 || c.max_value_bytes <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid merkle tree config')
	}
}

struct MerkleNode {
mut:
	is_leaf  bool
	bit_pos  u16
	left     int = -1
	right    int = -1
	key_hash inspect.Digest
	digest   MerkleDigest
	key      []u8
	val      []u8
}

// MerkleTree is a bounded canonical crit-bit binary SHA-256 Merkle tree with
// order-independent roots, O(k log N) subtree diff, and standalone inclusion proofs.
// Single owner; call destroy() idempotently under -gc none.
pub struct MerkleTree {
	schema_val  u32
	max_ent     int
	max_key_b   int
	max_val_b   int
	initialized bool
mut:
	domain     string
	root_idx   int = -1
	free_head  int = -1
	leaf_count int
	nodes      []MerkleNode
}

// new_merkle_tree constructs an empty bounded MerkleTree.
pub fn new_merkle_tree(cfg MerkleTreeConfig) !MerkleTree {
	cfg.validate()!
	init_cap := if cfg.max_entries < 64 { cfg.max_entries * 2 } else { 64 }
	return MerkleTree{
		schema_val:  cfg.schema_version
		max_ent:     cfg.max_entries
		max_key_b:   cfg.max_key_bytes
		max_val_b:   cfg.max_value_bytes
		initialized: true
		domain:      cfg.domain_tag.clone()
		root_idx:    -1
		free_head:   -1
		leaf_count:  0
		nodes:       []MerkleNode{cap: init_cap}
	}
}

// is_initialized reports whether t was constructed validly and not destroyed.
pub fn (t &MerkleTree) is_initialized() bool {
	return t.initialized
}

// len returns the number of live key-value entries in t.
pub fn (t &MerkleTree) len() int {
	return t.leaf_count
}

// schema_version returns the schema version configured on t.
pub fn (t &MerkleTree) schema_version() u32 {
	return t.schema_val
}

// domain_tag returns a borrowed view of t's domain separation tag.
pub fn (t &MerkleTree) domain_tag() string {
	return t.domain
}

fn (mut t MerkleTree) alloc_node(node MerkleNode) int {
	if t.free_head != -1 {
		idx := t.free_head
		t.free_head = t.nodes[idx].left
		t.nodes[idx] = node
		return idx
	}
	if t.nodes.len == t.nodes.cap {
		new_cap := if t.nodes.cap == 0 { 16 } else { t.nodes.cap * 2 }
		mut next := []MerkleNode{len: t.nodes.len + 1, cap: new_cap}
		for i in 0 .. t.nodes.len {
			next[i] = t.nodes[i]
		}
		next[t.nodes.len] = node
		if t.nodes.cap > 0 {
			unsafe { t.nodes.free() }
		}
		t.nodes = unsafe { next }
		return t.nodes.len - 1
	}
	idx := t.nodes.len
	t.nodes << node
	return idx
}

fn (mut t MerkleTree) free_node(idx int) {
	if t.nodes[idx].key.cap > 0 {
		unsafe { t.nodes[idx].key.free() }
	}
	if t.nodes[idx].val.cap > 0 {
		unsafe { t.nodes[idx].val.free() }
	}
	t.nodes[idx] = MerkleNode{
		left: t.free_head
	}
	t.free_head = idx
}

fn (t &MerkleTree) find_leaf_idx(key []u8) int {
	if t.root_idx == -1 {
		return -1
	}
	kh := routing_key_hash(key)
	mut cur := t.root_idx
	for !t.nodes[cur].is_leaf {
		bit := digest_bit(kh, t.nodes[cur].bit_pos)
		cur = if bit == 0 { t.nodes[cur].left } else { t.nodes[cur].right }
	}
	if bytes_equal(t.nodes[cur].key, key) {
		return cur
	}
	return -1
}

fn (mut t MerkleTree) recompute_path(idx int, kh inspect.Digest) {
	if idx == -1 || t.nodes[idx].is_leaf {
		return
	}
	bit := digest_bit(kh, t.nodes[idx].bit_pos)
	next_idx := if bit == 0 { t.nodes[idx].left } else { t.nodes[idx].right }
	t.recompute_path(next_idx, kh)
	l_dig := t.nodes[t.nodes[idx].left].digest
	r_dig := t.nodes[t.nodes[idx].right].digest
	t.nodes[idx].digest = internal_digest(t.schema_val, t.domain, t.nodes[idx].bit_pos,
		l_dig, r_dig)
}

fn (mut t MerkleTree) put_with_hash(key []u8, value []u8, kh inspect.Digest) ! {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key must be non-empty')
	}
	if key.len > t.max_key_b || value.len > t.max_val_b {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merkle key or value exceeds configured limit')
	}
	if t.root_idx == -1 {
		ld := leaf_digest(t.schema_val, t.domain, key, value)
		k_buf := clone_u8_slice(key)
		v_buf := clone_u8_slice(value)
		idx := t.alloc_node(MerkleNode{
			is_leaf:  true
			key_hash: kh
			digest:   ld
			key:      k_buf
			val:      v_buf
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

	if bytes_equal(t.nodes[cur].key, key) {
		new_ld := leaf_digest(t.schema_val, t.domain, key, value)
		v_buf := clone_u8_slice(value)
		if t.nodes[cur].val.cap > 0 {
			unsafe { t.nodes[cur].val.free() }
		}
		t.nodes[cur].val = v_buf
		t.nodes[cur].digest = new_ld
		t.recompute_path(t.root_idx, kh)
		return
	}

	if t.leaf_count >= t.max_ent {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merkle tree max_entries exceeded')
	}
	diff_bit := first_diff_bit(kh, t.nodes[cur].key_hash)
	if diff_bit < 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'merkle routing key_hash collision')
	}

	// Find insertion point where bit_pos > diff_bit (or leaf).
	mut parent := -1
	mut went_left := false
	mut ins := t.root_idx
	for !t.nodes[ins].is_leaf && int(t.nodes[ins].bit_pos) < diff_bit {
		parent = ins
		bit := digest_bit(kh, t.nodes[ins].bit_pos)
		went_left = bit == 0
		ins = if went_left { t.nodes[ins].left } else { t.nodes[ins].right }
	}

	ld := leaf_digest(t.schema_val, t.domain, key, value)
	k_buf := clone_u8_slice(key)
	v_buf := clone_u8_slice(value)
	new_leaf := t.alloc_node(MerkleNode{
		is_leaf:  true
		key_hash: kh
		digest:   ld
		key:      k_buf
		val:      v_buf
	})

	new_bit := u16(diff_bit)
	bit_at_diff := digest_bit(kh, new_bit)
	left_c := if bit_at_diff == 0 { new_leaf } else { ins }
	right_c := if bit_at_diff == 0 { ins } else { new_leaf }
	int_dig := internal_digest(t.schema_val, t.domain, new_bit, t.nodes[left_c].digest,
		t.nodes[right_c].digest)
	rep_kh := t.nodes[ins].key_hash
	new_int := t.alloc_node(MerkleNode{
		is_leaf:  false
		bit_pos:  new_bit
		left:     left_c
		right:    right_c
		key_hash: rep_kh
		digest:   int_dig
	})

	if parent == -1 {
		t.root_idx = new_int
	} else if went_left {
		t.nodes[parent].left = new_int
	} else {
		t.nodes[parent].right = new_int
	}
	t.leaf_count++
	t.recompute_path(t.root_idx, kh)
}

// put inserts or replaces (key, value) and updates canonical Merkle digests along the path.
// Rejects empty key, oversized key/value, or max_entries overflow atomically.
pub fn (mut t MerkleTree) put(key []u8, value []u8) ! {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key must be non-empty')
	}
	if key.len > t.max_key_b || value.len > t.max_val_b {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'merkle key or value exceeds configured limit')
	}
	kh := routing_key_hash(key)
	t.put_with_hash(key, value, kh)!
}

// remove deletes key if present and returns true, or false if key was absent.
pub fn (mut t MerkleTree) remove(key []u8) !bool {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key must be non-empty')
	}
	if t.root_idx == -1 {
		return false
	}
	kh := routing_key_hash(key)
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
		return false
	}
	t.free_node(cur)
	t.leaf_count--
	if parent == -1 {
		t.root_idx = -1
		return true
	}
	sibling := if cur_was_left { t.nodes[parent].right } else { t.nodes[parent].left }
	t.free_node(parent)
	if grandparent == -1 {
		t.root_idx = sibling
		return true
	}
	if parent_was_left {
		t.nodes[grandparent].left = sibling
	} else {
		t.nodes[grandparent].right = sibling
	}
	sib_kh := t.nodes[sibling].key_hash
	t.recompute_path(t.root_idx, sib_kh)
	return true
}

// contains reports whether key is currently stored in t.
pub fn (t &MerkleTree) contains(key []u8) bool {
	if !t.initialized || key.len == 0 {
		return false
	}
	return t.find_leaf_idx(key) != -1
}

// get_view returns a zero-allocation borrowed view of key's value, or none if absent.
pub fn (t &MerkleTree) get_view(key []u8) ?[]u8 {
	if !t.initialized || key.len == 0 {
		return none
	}
	idx := t.find_leaf_idx(key)
	if idx == -1 {
		return none
	}
	return t.nodes[idx].val
}

fn (t &MerkleTree) collect_leaf_indices(idx int, mut out []int) {
	if idx == -1 {
		return
	}
	if t.nodes[idx].is_leaf {
		out << idx
		return
	}
	t.collect_leaf_indices(t.nodes[idx].left, mut out)
	t.collect_leaf_indices(t.nodes[idx].right, mut out)
}

// key_at returns a borrowed view of the i-th live key in canonical unsigned lexicographical order.
pub fn (t &MerkleTree) key_at(i int) ![]u8 {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if i < 0 || i >= t.leaf_count {
		return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key index out of bounds')
	}
	mut indices := []int{cap: t.leaf_count}
	defer {
		if indices.cap > 0 {
			unsafe { indices.free() }
		}
	}
	t.collect_leaf_indices(t.root_idx, mut indices)
	for a in 1 .. indices.len {
		key_a := indices[a]
		mut b := a - 1
		for b >= 0 && cmp_bytes(t.nodes[indices[b]].key, t.nodes[key_a].key) > 0 {
			indices[b + 1] = indices[b]
			b--
		}
		indices[b + 1] = key_a
	}
	return t.nodes[indices[i]].key
}

// get_copy_into copies key's value into dst, returning (bytes_written, true) or (0, false) if absent.
// Fails atomically with err_buffer_too_small if key exists and dst.len < value.len.
pub fn (t &MerkleTree) get_copy_into(key []u8, mut dst []u8) !(int, bool) {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key must be non-empty')
	}
	idx := t.find_leaf_idx(key)
	if idx == -1 {
		return 0, false
	}
	v := t.nodes[idx].val
	if dst.len < v.len {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for merkle value')
	}
	for i in 0 .. v.len {
		dst[i] = v[i]
	}
	return v.len, true
}

// root returns the canonical SHA-256 MerkleDigest of t (including the domain-separated empty root).
pub fn (t &MerkleTree) root() !MerkleDigest {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if t.root_idx == -1 {
		return empty_root_digest(t.schema_val, t.domain)
	}
	return t.nodes[t.root_idx].digest
}

// snapshot_digest returns an owned SnapshotDigest binding t's root, schema, domain, and count.
pub fn (t &MerkleTree) snapshot_digest() !SnapshotDigest {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	r := t.root()!
	return SnapshotDigest{
		root_val:    r
		schema_val:  t.schema_val
		count_val:   t.leaf_count
		initialized: true
		domain:      t.domain.clone()
	}
}

fn push_owned_bytes(mut arr [][]u8, item []u8) {
	if arr.len < arr.cap {
		arr << item
		return
	}
	new_cap := if arr.cap == 0 { 8 } else { arr.cap * 2 }
	mut next := [][]u8{len: arr.len + 1, cap: new_cap}
	for i in 0 .. arr.len {
		next[i] = arr[i]
	}
	next[arr.len] = item
	if arr.cap > 0 {
		unsafe { arr.free() }
	}
	arr = unsafe { next }
}

fn sort_owned_bytes(mut arr [][]u8) {
	for a in 1 .. arr.len {
		item := arr[a]
		mut b := a - 1
		for b >= 0 && cmp_bytes(arr[b], item) > 0 {
			arr[b + 1] = arr[b]
			b--
		}
		arr[b + 1] = item
	}
}

fn collect_subtree_keys(t &MerkleTree, idx int, mut out [][]u8) {
	if idx == -1 {
		return
	}
	if t.nodes[idx].is_leaf {
		push_owned_bytes(mut out, clone_u8_slice(t.nodes[idx].key))
		return
	}
	collect_subtree_keys(t, t.nodes[idx].left, mut out)
	collect_subtree_keys(t, t.nodes[idx].right, mut out)
}

struct DiffCounters {
mut:
	compared int
	skipped  int
}

fn diff_nodes(a &MerkleTree, na_idx int, b &MerkleTree, nb_idx int, mut cnt DiffCounters, mut rep DiffReport) {
	if na_idx == -1 && nb_idx == -1 {
		return
	}
	if na_idx == -1 {
		collect_subtree_keys(b, nb_idx, mut rep.only_right)
		return
	}
	if nb_idx == -1 {
		collect_subtree_keys(a, na_idx, mut rep.only_left)
		return
	}
	cnt.compared++
	if a.nodes[na_idx].digest.equal(b.nodes[nb_idx].digest) {
		cnt.skipped++
		return
	}
	na := &a.nodes[na_idx]
	nb := &b.nodes[nb_idx]
	if na.is_leaf && nb.is_leaf {
		if bytes_equal(na.key, nb.key) {
			if !bytes_equal(na.val, nb.val) {
				push_owned_bytes(mut rep.mod_keys, clone_u8_slice(na.key))
			}
		} else {
			push_owned_bytes(mut rep.only_left, clone_u8_slice(na.key))
			push_owned_bytes(mut rep.only_right, clone_u8_slice(nb.key))
		}
		return
	}
	if !na.is_leaf && nb.is_leaf {
		bit := digest_bit(nb.key_hash, na.bit_pos)
		if bit == 0 {
			collect_subtree_keys(a, na.right, mut rep.only_left)
			diff_nodes(a, na.left, b, nb_idx, mut cnt, mut rep)
		} else {
			collect_subtree_keys(a, na.left, mut rep.only_left)
			diff_nodes(a, na.right, b, nb_idx, mut cnt, mut rep)
		}
		return
	}
	if na.is_leaf && !nb.is_leaf {
		bit := digest_bit(na.key_hash, nb.bit_pos)
		if bit == 0 {
			collect_subtree_keys(b, nb.right, mut rep.only_right)
			diff_nodes(a, na_idx, b, nb.left, mut cnt, mut rep)
		} else {
			collect_subtree_keys(b, nb.left, mut rep.only_right)
			diff_nodes(a, na_idx, b, nb.right, mut cnt, mut rep)
		}
		return
	}
	if na.bit_pos == nb.bit_pos {
		diff_nodes(a, na.left, b, nb.left, mut cnt, mut rep)
		diff_nodes(a, na.right, b, nb.right, mut cnt, mut rep)
		return
	}
	if na.bit_pos < nb.bit_pos {
		bit := digest_bit(nb.key_hash, na.bit_pos)
		if bit == 0 {
			collect_subtree_keys(a, na.right, mut rep.only_left)
			diff_nodes(a, na.left, b, nb_idx, mut cnt, mut rep)
		} else {
			collect_subtree_keys(a, na.left, mut rep.only_left)
			diff_nodes(a, na.right, b, nb_idx, mut cnt, mut rep)
		}
		return
	}
	bit := digest_bit(na.key_hash, nb.bit_pos)
	if bit == 0 {
		collect_subtree_keys(b, nb.right, mut rep.only_right)
		diff_nodes(a, na_idx, b, nb.left, mut cnt, mut rep)
	} else {
		collect_subtree_keys(b, nb.left, mut rep.only_right)
		diff_nodes(a, na_idx, b, nb.right, mut cnt, mut rep)
	}
}

// diff compares t against other by pruning identical subtrees in O(1).
// Fails closed with err_schema_mismatch or err_domain_mismatch on context mismatch.
pub fn (t &MerkleTree) diff(other &MerkleTree) !DiffReport {
	if !t.initialized || !other.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if t.schema_val != other.schema_val {
		return errors.new_literal(err_schema_mismatch, .conflict, 'merkle diff schema version mismatch')
	}
	if t.domain != other.domain {
		return errors.new_literal(err_domain_mismatch, .conflict, 'merkle diff domain tag mismatch')
	}
	mut rep := DiffReport{
		initialized: true
		only_left:   [][]u8{cap: 4}
		only_right:  [][]u8{cap: 4}
		mod_keys:    [][]u8{cap: 4}
	}
	mut cnt := DiffCounters{}
	diff_nodes(t, t.root_idx, other, other.root_idx, mut cnt, mut rep)
	sort_owned_bytes(mut rep.only_left)
	sort_owned_bytes(mut rep.only_right)
	sort_owned_bytes(mut rep.mod_keys)
	return DiffReport{
		compared_cnt: cnt.compared
		skipped_cnt:  cnt.skipped
		initialized:  true
		only_left:    rep.only_left
		only_right:   rep.only_right
		mod_keys:     rep.mod_keys
	}
}

// prove builds a standalone InclusionProof for key, failing with err_not_found if absent.
pub fn (t &MerkleTree) prove(key []u8) !InclusionProof {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key must be non-empty')
	}
	if t.root_idx == -1 {
		return errors.new_literal(err_not_found, .not_found, 'key not found in merkle tree')
	}
	kh := routing_key_hash(key)
	mut top_down := []ProofStep{cap: 256}
	defer {
		if top_down.cap > 0 {
			unsafe { top_down.free() }
		}
	}
	mut cur := t.root_idx
	for !t.nodes[cur].is_leaf {
		bit := digest_bit(kh, t.nodes[cur].bit_pos)
		sib_is_right := bit == 0
		sib_idx := if sib_is_right { t.nodes[cur].right } else { t.nodes[cur].left }
		top_down << ProofStep{
			bit_pos:          t.nodes[cur].bit_pos
			sibling:          t.nodes[sib_idx].digest
			sibling_is_right: sib_is_right
		}
		cur = if sib_is_right { t.nodes[cur].left } else { t.nodes[cur].right }
	}
	if !bytes_equal(t.nodes[cur].key, key) {
		return errors.new_literal(err_not_found, .not_found, 'key not found in merkle tree')
	}
	n := top_down.len
	mut steps := if n > 0 { []ProofStep{len: n, cap: n} } else { []ProofStep{} }
	for i in 0 .. n {
		steps[i] = top_down[n - 1 - i]
	}
	r := t.root()!
	return InclusionProof{
		root_val:    r
		schema_val:  t.schema_val
		initialized: true
		domain:      t.domain.clone()
		steps:       steps
	}
}

// verify_proof verifies proof against t's current root, schema_version, and domain_tag.
pub fn (t &MerkleTree) verify_proof(key []u8, value []u8, proof &InclusionProof) ! {
	r := t.root()!
	return verify_inclusion_proof(r, t.schema_val, t.domain, key, value, proof)
}

// verify_inclusion_proof verifies a standalone InclusionProof against expected root,
// schema_version, and domain_tag without requiring access to the originating tree.
pub fn verify_inclusion_proof(root MerkleDigest, schema_version u32, domain_tag string, key []u8, value []u8, proof &InclusionProof) ! {
	if !root.is_valid() || !proof.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized root or inclusion proof')
	}
	if schema_version == 0 || domain_tag == '' || key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid verification parameters')
	}
	if proof.schema_val != schema_version {
		return errors.new_literal(err_schema_mismatch, .conflict, 'inclusion proof schema version mismatch')
	}
	if proof.domain != domain_tag {
		return errors.new_literal(err_domain_mismatch, .conflict, 'inclusion proof domain tag mismatch')
	}
	if proof.steps.len > 256 {
		return errors.new_literal(err_proof_invalid, .conflict, 'inclusion proof exceeds max depth')
	}
	if !proof.root_val.equal(root) {
		return errors.new_literal(err_proof_invalid, .conflict, 'inclusion proof root mismatch')
	}
	kh := routing_key_hash(key)
	mut cur := leaf_digest(schema_version, domain_tag, key, value)
	mut prev_bit := 256
	for i in 0 .. proof.steps.len {
		st := proof.steps[i]
		if !st.sibling.is_valid() || int(st.bit_pos) >= prev_bit {
			return errors.new_literal(err_proof_invalid, .conflict, 'invalid inclusion proof step order')
		}
		prev_bit = int(st.bit_pos)
		bit := digest_bit(kh, st.bit_pos)
		if (bit == 0) != st.sibling_is_right {
			return errors.new_literal(err_proof_invalid, .conflict, 'inclusion proof routing bit mismatch')
		}
		if st.sibling_is_right {
			cur = internal_digest(schema_version, domain_tag, st.bit_pos, cur, st.sibling)
		} else {
			cur = internal_digest(schema_version, domain_tag, st.bit_pos, st.sibling, cur)
		}
	}
	if !cur.equal(root) {
		return errors.new_literal(err_proof_invalid, .conflict, 'inclusion proof digest verification failed')
	}
}

// destroy frees every node key/value buffer and domain string idempotently under -gc none.
pub fn (mut t MerkleTree) destroy() {
	if !t.initialized {
		return
	}
	for i in 0 .. t.nodes.len {
		if t.nodes[i].key.cap > 0 {
			unsafe { t.nodes[i].key.free() }
		}
		if t.nodes[i].val.cap > 0 {
			unsafe { t.nodes[i].val.free() }
		}
	}
	if t.nodes.cap > 0 {
		unsafe { t.nodes.free() }
	}
	unsafe { t.domain.free() }
	t = MerkleTree{}
}
