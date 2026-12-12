// Explicit multi-value Conflict inspection and resolution preserving complete
// ConflictProvenance (all superseded origins, causal dots, HLC timestamps,
// resolver identity, strategy, and reason).
module syncdata

import base.errors
import syncdata.clock

// max_resolution_reason_bytes bounds the human-readable resolution reason stored in provenance.
pub const max_resolution_reason_bytes = 256

// ResolutionStrategy selects how a Conflict is resolved.
// Zero value .unset fails closed with err_invalid_resolution.
pub enum ResolutionStrategy {
	unset
	choose_branch
	custom_value
	keep_tombstone
}

// ConflictBranchView is a zero-allocation borrowed view of one competing version in a Conflict.
pub struct ConflictBranchView {
pub:
	origin       clock.ReplicaId
	dot          clock.Dot
	hlc          clock.HybridTimestamp
	is_tombstone bool
	value        []u8
}

// BranchProvenance records immutable provenance metadata for one superseded conflict branch.
pub struct BranchProvenance {
pub:
	origin       clock.ReplicaId
	dot          clock.Dot
	hlc          clock.HybridTimestamp
	is_tombstone bool
}

struct ConflictBranch {
mut:
	origin       clock.ReplicaId
	dot          clock.Dot
	hlc          clock.HybridTimestamp
	is_tombstone bool
	value        []u8
}

// ResolutionChoice supplies the explicit policy decision passed to Conflict.resolve.
pub struct ResolutionChoice {
pub:
	strategy     ResolutionStrategy
	branch_index int
	custom_value []u8
	resolver     clock.ReplicaId
	resolved_at  clock.HybridTimestamp
	reason       string
}

// validate verifies strategy != .unset, valid resolver and resolved_at, and bounded non-empty reason.
pub fn (c ResolutionChoice) validate() ! {
	if c.strategy == .unset || !c.resolver.is_valid() || !c.resolved_at.is_valid()
		|| c.reason == '' || c.reason.len > max_resolution_reason_bytes {
		return errors.new_literal(err_invalid_resolution, .invalid_input, 'invalid conflict resolution choice')
	}
	if c.strategy == .choose_branch && c.branch_index < 0 {
		return errors.new_literal(err_invalid_resolution, .invalid_input, 'negative branch_index in resolution choice')
	}
}

// ConflictProvenance retains the complete audit trail of a resolved multi-value conflict,
// binding schema_version, domain_tag, key, and every superseded branch alongside resolver metadata.
// Single owner; call destroy() idempotently under -gc none.
pub struct ConflictProvenance {
	schema_val   u32
	strategy_val ResolutionStrategy
	chosen_idx   int
	resolver_val clock.ReplicaId
	resolved_ts  clock.HybridTimestamp
	initialized  bool
mut:
	domain     string
	key_buf    []u8
	reason_str string
	superseded []BranchProvenance
}

// is_valid reports whether p is initialized.
pub fn (p &ConflictProvenance) is_valid() bool {
	return p.initialized && p.schema_val != 0 && p.domain != ''
}

// schema_version returns the schema version at resolution time.
pub fn (p &ConflictProvenance) schema_version() u32 {
	return p.schema_val
}

// domain_tag returns a borrowed view of the domain tag bound to p.
pub fn (p &ConflictProvenance) domain_tag() string {
	return p.domain
}

// strategy returns the ResolutionStrategy applied.
pub fn (p &ConflictProvenance) strategy() ResolutionStrategy {
	return p.strategy_val
}

// chosen_branch_index returns the selected branch index (-1 when strategy != .choose_branch).
pub fn (p &ConflictProvenance) chosen_branch_index() int {
	return p.chosen_idx
}

// resolver returns the ReplicaId that executed the resolution.
pub fn (p &ConflictProvenance) resolver() clock.ReplicaId {
	return p.resolver_val
}

// resolved_at returns the HybridTimestamp of the resolution decision.
pub fn (p &ConflictProvenance) resolved_at() clock.HybridTimestamp {
	return p.resolved_ts
}

// reason returns a borrowed view of the recorded resolution reason.
pub fn (p &ConflictProvenance) reason() string {
	return p.reason_str
}

// key_view returns a borrowed view of the conflicted key bytes.
pub fn (p &ConflictProvenance) key_view() []u8 {
	return p.key_buf
}

// superseded_count returns the number of competing branches recorded in provenance.
pub fn (p &ConflictProvenance) superseded_count() int {
	return p.superseded.len
}

// superseded_at returns the BranchProvenance metadata for the i-th superseded branch.
pub fn (p &ConflictProvenance) superseded_at(i int) !BranchProvenance {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized conflict provenance')
	}
	if i < 0 || i >= p.superseded.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'provenance branch index out of bounds')
	}
	return p.superseded[i]
}

// clone returns an independent owned copy of p.
pub fn (p &ConflictProvenance) clone() !ConflictProvenance {
	if !p.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized conflict provenance')
	}
	mut sup := if p.superseded.len > 0 {
		[]BranchProvenance{len: p.superseded.len, cap: p.superseded.len}
	} else {
		[]BranchProvenance{}
	}
	for i in 0 .. p.superseded.len {
		sup[i] = p.superseded[i]
	}
	return ConflictProvenance{
		schema_val:   p.schema_val
		strategy_val: p.strategy_val
		chosen_idx:   p.chosen_idx
		resolver_val: p.resolver_val
		resolved_ts:  p.resolved_ts
		initialized:  true
		domain:       clone_string(p.domain)
		key_buf:      clone_bytes(p.key_buf)
		reason_str:   clone_string(p.reason_str)
		superseded:   sup
	}
}

// destroy frees p's owned buffers idempotently under -gc none.
pub fn (mut p ConflictProvenance) destroy() {
	if !p.initialized {
		return
	}
	if p.key_buf.cap > 0 {
		unsafe { p.key_buf.free() }
	}
	if p.superseded.cap > 0 {
		unsafe { p.superseded.free() }
	}
	unsafe { p.domain.free() }
	unsafe { p.reason_str.free() }
	p = ConflictProvenance{}
}

// ResolvedConflict bundles the chosen value/tombstone with its mandatory ConflictProvenance
// for atomic application via LocalReplica.apply_resolution.
// Single owner; call destroy() idempotently under -gc none.
pub struct ResolvedConflict {
	tombstone_val bool
	initialized   bool
mut:
	value_buf []u8
	prov      ConflictProvenance
}

// is_valid reports whether rc holds an initialized resolution and valid provenance.
pub fn (rc &ResolvedConflict) is_valid() bool {
	return rc.initialized && rc.prov.is_valid()
}

// is_tombstone reports whether the resolution chose deletion.
pub fn (rc &ResolvedConflict) is_tombstone() bool {
	return rc.initialized && rc.tombstone_val
}

// value_view returns a borrowed view of the chosen value bytes (empty when tombstone).
pub fn (rc &ResolvedConflict) value_view() []u8 {
	return rc.value_buf
}

// provenance returns a borrowed reference to rc's ConflictProvenance.
pub fn (rc &ResolvedConflict) provenance() &ConflictProvenance {
	return &rc.prov
}

// destroy frees rc's owned value and provenance idempotently under -gc none.
pub fn (mut rc ResolvedConflict) destroy() {
	if !rc.initialized {
		return
	}
	if rc.value_buf.cap > 0 {
		unsafe { rc.value_buf.free() }
	}
	rc.prov.destroy()
	rc = ResolvedConflict{}
}

// Conflict is an immutable snapshot of >= 2 causally concurrent versions of a key.
// Single owner; call destroy() idempotently under -gc none.
pub struct Conflict {
	schema_val  u32
	initialized bool
mut:
	domain   string
	key_buf  []u8
	branches []ConflictBranch
}

// is_valid reports whether c holds an initialized conflict with >= 2 competing branches.
pub fn (c &Conflict) is_valid() bool {
	return c.initialized && c.schema_val != 0 && c.domain != '' && c.branches.len >= 2
}

// schema_version returns the schema version of the conflicted key.
pub fn (c &Conflict) schema_version() u32 {
	return c.schema_val
}

// domain_tag returns a borrowed view of the domain tag bound to c.
pub fn (c &Conflict) domain_tag() string {
	return c.domain
}

// key_view returns a borrowed view of the conflicted key bytes.
pub fn (c &Conflict) key_view() []u8 {
	return c.key_buf
}

// branch_count returns the number of competing concurrent branches (>= 2 when valid).
pub fn (c &Conflict) branch_count() int {
	return c.branches.len
}

// branch_at returns a borrowed ConflictBranchView for the i-th competing branch.
pub fn (c &Conflict) branch_at(i int) !ConflictBranchView {
	if !c.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized conflict')
	}
	if i < 0 || i >= c.branches.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'conflict branch index out of bounds')
	}
	b := &c.branches[i]
	return ConflictBranchView{
		origin:       b.origin
		dot:          b.dot
		hlc:          b.hlc
		is_tombstone: b.is_tombstone
		value:        b.value
	}
}

// resolve validates choice and produces an owned ResolvedConflict preserving complete
// ConflictProvenance of every superseded branch (including schema and domain). Does not mutate c.
pub fn (c &Conflict) resolve(choice ResolutionChoice) !ResolvedConflict {
	if !c.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized conflict')
	}
	choice.validate()!
	if choice.strategy == .choose_branch && choice.branch_index >= c.branches.len {
		return errors.new_literal(err_invalid_resolution, .invalid_input, 'branch_index out of bounds for conflict')
	}
	mut is_tomb := false
	mut val_buf := []u8{}
	mut chosen_idx := -1
	match choice.strategy {
		.unset {
			return errors.new_literal(err_invalid_resolution, .invalid_input, 'unset resolution strategy')
		}
		.choose_branch {
			chosen_idx = choice.branch_index
			b := &c.branches[choice.branch_index]
			is_tomb = b.is_tombstone
			if !b.is_tombstone {
				val_buf = clone_bytes(b.value)
			}
		}
		.custom_value {
			is_tomb = false
			val_buf = clone_bytes(choice.custom_value)
		}
		.keep_tombstone {
			is_tomb = true
		}
	}
	mut sup := []BranchProvenance{len: c.branches.len, cap: c.branches.len}
	for i in 0 .. c.branches.len {
		b := &c.branches[i]
		sup[i] = BranchProvenance{
			origin:       b.origin
			dot:          b.dot
			hlc:          b.hlc
			is_tombstone: b.is_tombstone
		}
	}
	prov := ConflictProvenance{
		schema_val:   c.schema_val
		strategy_val: choice.strategy
		chosen_idx:   chosen_idx
		resolver_val: choice.resolver
		resolved_ts:  choice.resolved_at
		initialized:  true
		domain:       clone_string(c.domain)
		key_buf:      clone_bytes(c.key_buf)
		reason_str:   clone_string(choice.reason)
		superseded:   sup
	}
	return ResolvedConflict{
		tombstone_val: is_tomb
		initialized:   true
		value_buf:     val_buf
		prov:          prov
	}
}

// destroy frees c's owned domain, key, and branch buffers idempotently under -gc none.
pub fn (mut c Conflict) destroy() {
	if !c.initialized {
		return
	}
	if c.key_buf.cap > 0 {
		unsafe { c.key_buf.free() }
	}
	for i in 0 .. c.branches.len {
		if c.branches[i].value.cap > 0 {
			unsafe { c.branches[i].value.free() }
		}
	}
	if c.branches.cap > 0 {
		unsafe { c.branches.free() }
	}
	unsafe { c.domain.free() }
	c = Conflict{}
}
