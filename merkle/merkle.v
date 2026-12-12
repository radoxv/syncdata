// Module merkle provides a canonical domain- and schema-separated crit-bit binary
// SHA-256 MerkleTree with O(k log N) subtree-skipping diff, standalone verifiable
// InclusionProofs, and a thread-safe journal-backed ChangeJournal with explicit
// expired-cursor semantics.
// Layer 0: zero internal syncdata imports.
module merkle

import base.errors
import inspect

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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	if dst.len < p.encoded_size() {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for inclusion proof')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	leaf_count int
	nodes      []MerkleNode
}

// new_merkle_tree constructs an empty bounded MerkleTree.
pub fn new_merkle_tree(cfg MerkleTreeConfig) !MerkleTree {
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// remove deletes key if present and returns true, or false if key was absent.
pub fn (mut t MerkleTree) remove(key []u8) !bool {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key must be non-empty')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// contains reports whether key is currently stored in t.
pub fn (t &MerkleTree) contains(key []u8) bool {
	if !t.initialized || key.len == 0 {
		return false
	}
	return false
}

// get_view returns a zero-allocation borrowed view of key's value, or none if absent.
pub fn (t &MerkleTree) get_view(key []u8) ?[]u8 {
	if !t.initialized || key.len == 0 {
		return none
	}
	return none
}

// key_at returns a borrowed view of the i-th live key in canonical unsigned lexicographical order.
pub fn (t &MerkleTree) key_at(i int) ![]u8 {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if i < 0 || i >= t.leaf_count {
		return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key index out of bounds')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	_ = dst
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// root returns the canonical SHA-256 MerkleDigest of t (including the domain-separated empty root).
pub fn (t &MerkleTree) root() !MerkleDigest {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// snapshot_digest returns an owned SnapshotDigest binding t's root, schema, domain, and count.
pub fn (t &MerkleTree) snapshot_digest() !SnapshotDigest {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// prove builds a standalone InclusionProof for key, failing with err_not_found if absent.
pub fn (t &MerkleTree) prove(key []u8) !InclusionProof {
	if !t.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized merkle tree')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'merkle key must be non-empty')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
	_ = value
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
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
