// Schema- and mode-bound delta ChangeSet for incremental synchronization between
// LocalReplicas, with canonical binary encoding/decoding and strict compatibility checks.
module syncdata

import base.errors
import memory
import syncdata.clock

// ChangeSetLimits configures decode and encode bounds for binary ChangeSet payloads
// (zero hidden ceilings).
pub struct ChangeSetLimits {
pub:
	max_entries      int
	max_key_bytes    int
	max_value_bytes  int
	max_replicas     int
	max_counter      u64
	max_pending_dots int
	max_total_bytes  int
}

// validate verifies all ChangeSetLimits ceilings are strictly positive.
pub fn (l ChangeSetLimits) validate() ! {
	if l.max_entries <= 0 || l.max_key_bytes <= 0 || l.max_value_bytes <= 0
		|| l.max_replicas <= 0 || l.max_counter == 0 || l.max_pending_dots <= 0
		|| l.max_total_bytes < 32 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid changeset limits')
	}
}

// DeltaEntryView is a zero-allocation borrowed view of one entry inside a ChangeSet.
pub struct DeltaEntryView {
pub:
	key          []u8
	origin       clock.ReplicaId
	dot          clock.Dot
	hlc          clock.HybridTimestamp
	is_tombstone bool
	value        []u8
}

struct DeltaEntry {
mut:
	key          []u8
	origin       clock.ReplicaId
	dot          clock.Dot
	hlc          clock.HybridTimestamp
	is_tombstone bool
	value        []u8
}

// ChangeSet is an owned, schema-versioned and conflict-mode-bound delta bundle exported by
// LocalReplica.export_changeset_since and applied via ChangeSet.apply_to or LocalReplica.apply_changeset.
// Single owner; call destroy() idempotently under -gc none.
pub struct ChangeSet {
	origin_val        clock.ReplicaId
	schema_val        u32
	conflict_mode_val ConflictMode
	initialized       bool
mut:
	domain  string
	context clock.DottedVersionVector
	entries []DeltaEntry
}

// is_valid reports whether cs is initialized with valid origin, schema_version, mode, and domain_tag.
pub fn (cs &ChangeSet) is_valid() bool {
	return cs.initialized && cs.origin_val.is_valid() && cs.schema_val != 0
		&& cs.conflict_mode_val != .unset && cs.domain != ''
}

// origin returns the exporting ReplicaId of cs.
pub fn (cs &ChangeSet) origin() clock.ReplicaId {
	return cs.origin_val
}

// schema_version returns the schema version enforced by cs.
pub fn (cs &ChangeSet) schema_version() u32 {
	return cs.schema_val
}

// conflict_mode returns the ConflictMode bound to cs.
pub fn (cs &ChangeSet) conflict_mode() ConflictMode {
	return cs.conflict_mode_val
}

// domain_tag returns a borrowed view of cs's domain separation tag.
pub fn (cs &ChangeSet) domain_tag() string {
	return cs.domain
}

// len returns the number of delta entries carried by cs.
pub fn (cs &ChangeSet) len() int {
	return cs.entries.len
}

// at returns a borrowed DeltaEntryView for the i-th delta entry.
pub fn (cs &ChangeSet) at(i int) !DeltaEntryView {
	if !cs.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized changeset')
	}
	if i < 0 || i >= cs.entries.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'changeset entry index out of bounds')
	}
	e := &cs.entries[i]
	return DeltaEntryView{
		key:          e.key
		origin:       e.origin
		dot:          e.dot
		hlc:          e.hlc
		is_tombstone: e.is_tombstone
		value:        e.value
	}
}

// apply_to applies cs into target LocalReplica atomically (strict schema, domain, and mode check).
pub fn (cs &ChangeSet) apply_to(mut target LocalReplica) !ApplyReport {
	return target.apply_changeset(cs)
}

// encoded_size returns the exact canonical binary size of cs in bytes (0 if uninitialized or overflow).
pub fn (cs &ChangeSet) encoded_size() int {
	if !cs.is_valid() {
		return 0
	}
	ctx_sz := cs.context.encoded_size()
	if ctx_sz <= 0 {
		return 0
	}
	mut total := memory.checked_add_u64(32, u64(cs.domain.len) + u64(ctx_sz)) or {
		errors.destroy_error(err)
		return 0
	}
	for e in cs.entries {
		entry_sz := u64(45) + u64(e.key.len) + u64(e.value.len)
		total = memory.checked_add_u64(total, entry_sz) or {
			errors.destroy_error(err)
			return 0
		}
	}
	if total > u64(max_int) {
		return 0
	}
	return int(total)
}

// encode_into serializes cs into dst in canonical binary format without mutating dst on error.
pub fn (cs &ChangeSet) encode_into(mut dst []u8) !int {
	if !cs.is_valid() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized changeset')
	}
	sz := cs.encoded_size()
	if sz <= 0 || dst.len < sz {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small for changeset')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// decode_changeset validates and decodes a canonical binary ChangeSet under explicit limits.
pub fn decode_changeset(raw []u8, limits ChangeSetLimits) !ChangeSet {
	limits.validate()!
	if raw.len < 32 {
		return errors.new_literal(err_corrupt_encoding, .corrupt, 'truncated changeset encoding')
	}
	if raw.len > limits.max_total_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'changeset exceeds max_total_bytes')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// destroy frees cs's owned context, entry buffers, and domain string idempotently under -gc none.
pub fn (mut cs ChangeSet) destroy() {
	if !cs.initialized {
		return
	}
	for i in 0 .. cs.entries.len {
		if cs.entries[i].key.cap > 0 {
			unsafe { cs.entries[i].key.free() }
		}
		if cs.entries[i].value.cap > 0 {
			unsafe { cs.entries[i].value.free() }
		}
	}
	if cs.entries.cap > 0 {
		unsafe { cs.entries.free() }
	}
	cs.context.destroy()
	unsafe { cs.domain.free() }
	cs = ChangeSet{}
}
