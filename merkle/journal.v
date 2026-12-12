// Thread-safe incremental ChangeJournal backed by storage.journal.Journal (CRC32C),
// providing paginated since(cursor) delta queries and explicit err_cursor_expired
// rejection after snapshot-aligned log compaction.
module merkle

import base.context as bctx
import base.errors
import storage.journal
import sync

// ChangeOp classifies an incremental mutation recorded in ChangeJournal.
// Zero value .unset fails closed.
pub enum ChangeOp {
	unset
	put
	delete
}

// ChangeCursor identifies an exact journal position (journal_id, seq, schema_version).
// seq == 0 addresses the start of an uncompacted journal.
pub struct ChangeCursor {
pub:
	journal_id     u64
	seq            u64
	schema_version u32
}

// is_valid reports whether c carries non-zero journal_id and schema_version.
pub fn (c ChangeCursor) is_valid() bool {
	return c.journal_id != 0 && c.schema_version != 0
}

// ChangeRecordView is a zero-allocation borrowed view of one entry inside ChangeDelta.
pub struct ChangeRecordView {
pub:
	seq            u64
	op             ChangeOp
	schema_version u32
	key            []u8
	value          []u8
}

// ChangeRecord is an owned decoded incremental change entry.
// Single owner; call destroy() idempotently under -gc none.
pub struct ChangeRecord {
	seq_val     u64
	op_val      ChangeOp
	schema_val  u32
	initialized bool
mut:
	key_buf []u8
	val_buf []u8
}

// seq returns the monotonic 1-based journal sequence number of r.
pub fn (r &ChangeRecord) seq() u64 {
	return r.seq_val
}

// op returns the ChangeOp of r.
pub fn (r &ChangeRecord) op() ChangeOp {
	return r.op_val
}

// schema_version returns the schema version recorded with r.
pub fn (r &ChangeRecord) schema_version() u32 {
	return r.schema_val
}

// key_view returns a borrowed view of r's key bytes.
pub fn (r &ChangeRecord) key_view() []u8 {
	return r.key_buf
}

// value_view returns a borrowed view of r's value bytes (empty for .delete).
pub fn (r &ChangeRecord) value_view() []u8 {
	return r.val_buf
}

// destroy frees r's owned buffers idempotently under -gc none.
pub fn (mut r ChangeRecord) destroy() {
	if !r.initialized {
		return
	}
	if r.key_buf.cap > 0 {
		unsafe { r.key_buf.free() }
	}
	if r.val_buf.cap > 0 {
		unsafe { r.val_buf.free() }
	}
	r = ChangeRecord{}
}

// ChangeDelta holds a bounded contiguous batch of ChangeRecords returned by ChangeJournal.since.
// Single owner; call destroy() idempotently under -gc none.
pub struct ChangeDelta {
	from_seq_val u64
	next_cur     ChangeCursor
	more_val     bool
	initialized  bool
mut:
	records []ChangeRecord
}

// len returns the number of change records in d.
pub fn (d &ChangeDelta) len() int {
	return d.records.len
}

// from_seq returns the starting cursor sequence requested when building d.
pub fn (d &ChangeDelta) from_seq() u64 {
	return d.from_seq_val
}

// next_cursor returns the cursor to supply on the next ChangeJournal.since call.
pub fn (d &ChangeDelta) next_cursor() ChangeCursor {
	return d.next_cur
}

// has_more reports whether additional records remain beyond next_cursor() in the journal.
pub fn (d &ChangeDelta) has_more() bool {
	return d.more_val
}

// at returns a borrowed ChangeRecordView for the i-th record in d.
pub fn (d &ChangeDelta) at(i int) !ChangeRecordView {
	if !d.initialized {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change delta')
	}
	if i < 0 || i >= d.records.len {
		return errors.new_literal(err_invalid_input, .invalid_input, 'change delta index out of bounds')
	}
	rec := &d.records[i]
	return ChangeRecordView{
		seq:            rec.seq_val
		op:             rec.op_val
		schema_version: rec.schema_val
		key:            rec.key_buf
		value:          rec.val_buf
	}
}

// destroy frees every ChangeRecord in d idempotently under -gc none.
pub fn (mut d ChangeDelta) destroy() {
	if !d.initialized {
		return
	}
	for i in 0 .. d.records.len {
		d.records[i].destroy()
	}
	if d.records.cap > 0 {
		unsafe { d.records.free() }
	}
	d = ChangeDelta{}
}

// ChangeJournalConfig configures schema version, payload ceilings, batch ceiling, and
// backing storage.journal.JournalConfig.
pub struct ChangeJournalConfig {
pub:
	schema_version    u32
	max_key_bytes     int
	max_value_bytes   int
	max_delta_records int
	journal           journal.JournalConfig
}

// validate checks positive schema/payload/delta limits and delegates to journal.validate().
pub fn (c ChangeJournalConfig) validate() ! {
	if c.schema_version == 0 || c.max_key_bytes <= 0 || c.max_value_bytes <= 0
		|| c.max_delta_records <= 0 {
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid change journal config')
	}
	c.journal.validate() or {
		errors.destroy_error(err)
		return errors.new_literal(err_invalid_config, .invalid_input, 'invalid backing journal config')
	}
}

@[heap]
struct ChangeJournalState {
mut:
	mtx           &sync.Mutex = unsafe { nil }
	cfg           ChangeJournalConfig
	inner         journal.Journal
	compacted_seq u64
	has_snap_root bool
	snap_root     MerkleDigest
	closed        bool
}

// ChangeJournal is a thread-safe incremental change log backed by storage.journal.Journal.
// Single lifecycle owner (never copy a live handle); join concurrent callers before
// calling close()/destroy() idempotently under -gc none.
pub struct ChangeJournal {
	initialized bool
mut:
	st &ChangeJournalState = unsafe { nil }
}

// open_change_journal_memory opens an in-memory ChangeJournal after validating cfg.
pub fn open_change_journal_memory(cfg ChangeJournalConfig) !ChangeJournal {
	cfg.validate()!
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// open_change_journal_file opens or creates a file-backed ChangeJournal at path.
pub fn open_change_journal_file(path string, cfg ChangeJournalConfig) !ChangeJournal {
	cfg.validate()!
	if path == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'change journal path must be non-empty')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// open_change_journal_memory_from_bytes reopens a ChangeJournal from persisted journal bytes,
// restoring compacted_through_seq from the persisted compaction metadata (distinct from snapshot head seq).
pub fn open_change_journal_memory_from_bytes(raw []u8, cfg ChangeJournalConfig) !ChangeJournal {
	cfg.validate()!
	if raw.len == 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'empty raw change journal bytes')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// is_initialized reports whether cj is open and initialized.
pub fn (cj &ChangeJournal) is_initialized() bool {
	return cj.initialized && cj.st != unsafe { nil } && cj.st.mtx != unsafe { nil }
}

// id returns the persistent backing journal identifier (0 if uninitialized).
pub fn (cj &ChangeJournal) id() u64 {
	if !cj.is_initialized() {
		return 0
	}
	cj.st.mtx.lock()
	v := cj.st.inner.id()
	cj.st.mtx.unlock()
	return v
}

// schema_version returns the configured schema version of cj.
pub fn (cj &ChangeJournal) schema_version() u32 {
	if !cj.is_initialized() {
		return 0
	}
	return cj.st.cfg.schema_version
}

// last_seq returns the highest appended sequence number (0 when empty).
pub fn (cj &ChangeJournal) last_seq() u64 {
	if !cj.is_initialized() {
		return 0
	}
	cj.st.mtx.lock()
	v := cj.st.inner.last_seq()
	cj.st.mtx.unlock()
	return v
}

// compacted_through_seq returns the highest sequence number pruned by compaction (0 if none).
pub fn (cj &ChangeJournal) compacted_through_seq() u64 {
	if !cj.is_initialized() {
		return 0
	}
	cj.st.mtx.lock()
	v := cj.st.compacted_seq
	cj.st.mtx.unlock()
	return v
}

// cursor_at_start returns the earliest valid ChangeCursor (at compacted_through_seq).
pub fn (cj &ChangeJournal) cursor_at_start() ChangeCursor {
	if !cj.is_initialized() {
		return ChangeCursor{}
	}
	cj.st.mtx.lock()
	cur := ChangeCursor{
		journal_id:     cj.st.inner.id()
		seq:            cj.st.compacted_seq
		schema_version: cj.st.cfg.schema_version
	}
	cj.st.mtx.unlock()
	return cur
}

// cursor_at_head returns the ChangeCursor positioned at last_seq().
pub fn (cj &ChangeJournal) cursor_at_head() ChangeCursor {
	if !cj.is_initialized() {
		return ChangeCursor{}
	}
	cj.st.mtx.lock()
	cur := ChangeCursor{
		journal_id:     cj.st.inner.id()
		seq:            cj.st.inner.last_seq()
		schema_version: cj.st.cfg.schema_version
	}
	cj.st.mtx.unlock()
	return cur
}

// append_put appends a canonical put mutation and returns the updated head ChangeCursor.
pub fn (mut cj ChangeJournal) append_put(key []u8, value []u8) !ChangeCursor {
	if !cj.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change journal')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'change journal key must be non-empty')
	}
	_ = value
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// append_delete appends a canonical delete mutation and returns the updated head ChangeCursor.
pub fn (mut cj ChangeJournal) append_delete(key []u8) !ChangeCursor {
	if !cj.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change journal')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'change journal key must be non-empty')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// since returns up to max_records changes strictly after cursor.seq.
// Fails closed with err_invalid_input on max_records <= 0, err_cursor_expired if
// cursor.seq < compacted_through_seq(), err_schema_mismatch on schema mismatch,
// err_cursor_invalid on journal/future seq mismatch, and err_canceled /
// err_deadline_exceeded on context termination.
pub fn (mut cj ChangeJournal) since(ctx &bctx.Context, cursor ChangeCursor, max_records int) !ChangeDelta {
	if !cj.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change journal')
	}
	if !ctx.is_initialized() {
		return errors.new_literal(err_invalid_context, .invalid_input, 'uninitialized context')
	}
	if max_records <= 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'max_records must be positive')
	}
	if !cursor.is_valid() {
		return errors.new_literal(err_cursor_invalid, .invalid_input, 'invalid change cursor')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// compact_through persists an aligned snapshot payload encoding (schema_version, up_to_seq,
// snapshot_root) and compacts the backing storage.journal.Journal before up_to_seq + 1,
// advancing compacted_through_seq so older cursors deterministically fail with err_cursor_expired.
pub fn (mut cj ChangeJournal) compact_through(up_to_seq u64, snapshot_root MerkleDigest) ! {
	if !cj.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change journal')
	}
	if up_to_seq == 0 || !snapshot_root.is_valid() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'invalid compaction sequence or snapshot root')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// sync flushes the backing storage.journal.Journal according to its DurabilityMode.
pub fn (mut cj ChangeJournal) sync() ! {
	if !cj.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change journal')
	}
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// size_bytes returns the current valid byte size of the backing journal.
pub fn (cj &ChangeJournal) size_bytes() u64 {
	if !cj.is_initialized() {
		return 0
	}
	cj.st.mtx.lock()
	v := cj.st.inner.size_bytes()
	cj.st.mtx.unlock()
	return v
}

// copy_raw_bytes_into copies the raw framed journal bytes into dst without mutating dst on error.
pub fn (cj &ChangeJournal) copy_raw_bytes_into(mut dst []u8) !int {
	if !cj.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change journal')
	}
	_ = dst
	return errors.new_literal(err_uninitialized, .unsupported, 'not implemented')
}

// close closes the backing journal idempotently.
pub fn (mut cj ChangeJournal) close() ! {
	if !cj.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change journal')
	}
	cj.st.mtx.lock()
	if cj.st.closed {
		cj.st.mtx.unlock()
		return
	}
	cj.st.closed = true
	cj.st.inner.close() or {
		cj.st.mtx.unlock()
		errors.destroy_error(err)
		return errors.new_literal(err_io_failed, .unavailable, 'failed to close backing journal')
	}
	cj.st.mtx.unlock()
}

// destroy releases cj's backing journal, mutex, and heap-pinned state idempotently under -gc none.
pub fn (mut cj ChangeJournal) destroy() {
	if !cj.initialized || cj.st == unsafe { nil } {
		cj = ChangeJournal{}
		return
	}
	cj.st.inner.destroy()
	if cj.st.mtx != unsafe { nil } {
		cj.st.mtx.destroy()
		unsafe { free(cj.st.mtx) }
		cj.st.mtx = unsafe { nil }
	}
	unsafe {
		free(cj.st)
	}
	cj = ChangeJournal{}
}
