// Thread-safe incremental ChangeJournal backed by storage.journal.Journal (CRC32C),
// providing paginated since(cursor) delta queries and explicit err_cursor_expired
// rejection after snapshot-aligned log compaction.
module merkle

import base.context as bctx
import base.errors
import memory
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

fn map_journal_err(err IError) IError {
	code := errors.code_of(err)
	errors.destroy_error(err)
	if code == journal.err_limit_exceeded {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'change journal limit exceeded')
	}
	if code == journal.err_closed {
		return errors.new_literal(err_closed, .closed, 'change journal is closed')
	}
	if code == journal.err_corrupt_record {
		return errors.new_literal(err_corrupt_record, .corrupt, 'corrupt change journal record')
	}
	if code == journal.err_canceled {
		return errors.new_literal(err_canceled, .canceled, 'change journal operation canceled')
	}
	if code == journal.err_deadline_exceeded {
		return errors.new_literal(err_deadline_exceeded, .timeout, 'change journal deadline exceeded')
	}
	if code == journal.err_buffer_too_small {
		return errors.new_literal(err_buffer_too_small, .invalid_input, 'destination buffer too small')
	}
	if code == journal.err_invalid_context {
		return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
	}
	return errors.new_literal(err_io_failed, .unavailable, 'backing journal I/O failed')
}

fn encode_journal_record_payload(schema u32, op ChangeOp, key []u8, value []u8) []u8 {
	total := 17 + key.len + value.len
	mut buf := []u8{len: total, cap: total}
	buf[0] = `S`
	buf[1] = `C`
	buf[2] = `J`
	buf[3] = `1`
	write_u32_le(mut buf, 4, schema)
	buf[8] = if op == .put { u8(1) } else { u8(2) }
	write_u32_le(mut buf, 9, u32(key.len))
	write_u32_le(mut buf, 13, u32(value.len))
	mut pos := 17
	for i in 0 .. key.len {
		buf[pos + i] = key[i]
	}
	pos += key.len
	for i in 0 .. value.len {
		buf[pos + i] = value[i]
	}
	return buf
}

fn decode_journal_record_payload(seq u64, raw []u8, cfg ChangeJournalConfig) !ChangeRecord {
	if raw.len < 17 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'truncated change journal record')
	}
	if raw[0] != `S` || raw[1] != `C` || raw[2] != `J` || raw[3] != `1` {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid change journal record magic')
	}
	schema := read_u32_le(raw, 4)
	if schema != cfg.schema_version {
		return errors.new_literal(err_schema_mismatch, .conflict, 'change journal record schema mismatch')
	}
	op_b := raw[8]
	op := if op_b == 1 {
		ChangeOp.put
	} else if op_b == 2 {
		ChangeOp.delete
	} else {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid change journal record op')
	}
	klen_u32 := read_u32_le(raw, 9)
	vlen_u32 := read_u32_le(raw, 13)
	if klen_u32 == 0 || u64(klen_u32) > u64(cfg.max_key_bytes)
		|| u64(vlen_u32) > u64(cfg.max_value_bytes) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'invalid change journal record lengths')
	}
	if op == .delete && vlen_u32 != 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'delete change record must have empty value')
	}
	if u64(raw.len) != u64(17) + u64(klen_u32) + u64(vlen_u32) {
		return errors.new_literal(err_corrupt_record, .corrupt, 'change journal record length mismatch')
	}
	klen := int(klen_u32)
	vlen := int(vlen_u32)
	key_buf := clone_u8_slice(raw[17..17 + klen])
	val_buf := if vlen > 0 { clone_u8_slice(raw[17 + klen..]) } else { []u8{} }
	return ChangeRecord{
		seq_val:     seq
		op_val:      op
		schema_val:  schema
		initialized: true
		key_buf:     key_buf
		val_buf:     val_buf
	}
}

fn encode_compaction_meta(schema u32, up_to_seq u64, root MerkleDigest) []u8 {
	mut buf := []u8{len: 48, cap: 48}
	buf[0] = `S`
	buf[1] = `C`
	buf[2] = `S`
	buf[3] = `1`
	write_u32_le(mut buf, 4, schema)
	write_u64_le(mut buf, 8, up_to_seq)
	rb := root.bytes()
	for i in 0 .. 32 {
		buf[16 + i] = rb[i]
	}
	return buf
}

fn parse_compaction_snapshot_payload(raw []u8, last_seq u64, first_seq u64, cfg ChangeJournalConfig) (u64, bool, MerkleDigest, int) {
	if raw.len != 48 || raw[0] != `S` || raw[1] != `C` || raw[2] != `S` || raw[3] != `1` {
		return 0, false, MerkleDigest{}, err_corrupt_record
	}
	meta_schema := read_u32_le(raw, 4)
	if meta_schema != cfg.schema_version {
		return 0, false, MerkleDigest{}, err_schema_mismatch
	}
	meta_seq := read_u64_le(raw, 8)
	if meta_seq == 0 || meta_seq > last_seq {
		return 0, false, MerkleDigest{}, err_corrupt_record
	}
	if first_seq > 0 && first_seq - 1 > meta_seq {
		return 0, false, MerkleDigest{}, err_corrupt_record
	}
	d := digest_from_raw32(raw, 16) or {
		errors.destroy_error(err)
		return 0, false, MerkleDigest{}, err_corrupt_record
	}
	return meta_seq, true, MerkleDigest{
		inner: d
	}, 0
}

@[heap]
struct SnapBox {
mut:
	snap journal.Snapshot
}

fn restore_compaction_state(mut inner journal.Journal, cfg ChangeJournalConfig) !(u64, bool, MerkleDigest) {
	snap := inner.latest_snapshot() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == journal.err_out_of_bounds {
			return u64(0), false, MerkleDigest{}
		}
		return errors.new_literal(err_corrupt_record, .corrupt, 'failed to load latest journal snapshot')
	}
	mut box := &SnapBox{
		snap: snap
	}
	res_seq, res_has, res_root, err_code := parse_compaction_snapshot_payload(box.snap.payload_view(),
		inner.last_seq(), inner.first_seq(), cfg)
	box.snap.destroy()
	unsafe { free(box) }
	if err_code == err_schema_mismatch {
		return errors.new_literal(err_schema_mismatch, .conflict, 'compaction snapshot schema mismatch')
	}
	if err_code != 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'corrupt compaction snapshot metadata')
	}
	first_seq := inner.first_seq()
	if res_has && first_seq > 0 && first_seq <= res_seq {
		// Complete an interrupted compaction where snapshot metadata persisted before compact_before finished.
		seq_floor := memory.checked_add_u64(res_seq, 1) or {
			errors.destroy_error(err)
			return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'compaction sequence overflow')
		}
		_ = inner.compact_before(seq_floor) or { return map_journal_err(err) }
	}
	return res_seq, res_has, res_root
}

fn build_change_journal_from_inner(mut inner journal.Journal, cfg ChangeJournalConfig, compacted_seq u64, has_snap bool, snap_root MerkleDigest) ChangeJournal {
	st := &ChangeJournalState{
		mtx:           sync.new_mutex()
		cfg:           cfg
		inner:         inner
		compacted_seq: compacted_seq
		has_snap_root: has_snap
		snap_root:     snap_root
		closed:        false
	}
	return ChangeJournal{
		initialized: true
		st:          st
	}
}

// open_change_journal_memory opens an in-memory ChangeJournal after validating cfg.
pub fn open_change_journal_memory(cfg ChangeJournalConfig) !ChangeJournal {
	cfg.validate()!
	mut inner := journal.open_memory(cfg.journal) or { return map_journal_err(err) }
	return build_change_journal_from_inner(mut inner, cfg, 0, false, MerkleDigest{})
}

// open_change_journal_file opens or creates a file-backed ChangeJournal at path.
pub fn open_change_journal_file(path string, cfg ChangeJournalConfig) !ChangeJournal {
	cfg.validate()!
	if path == '' {
		return errors.new_literal(err_invalid_config, .invalid_input, 'change journal path must be non-empty')
	}
	mut inner := journal.open_file(path, cfg.journal) or { return map_journal_err(err) }
	mut st := &ChangeJournalState{
		mtx:   sync.new_mutex()
		cfg:   cfg
		inner: inner
	}
	comp_seq, has_snap, snap_root := restore_compaction_state(mut st.inner, cfg) or {
		st.inner.destroy()
		st.mtx.destroy()
		unsafe {
			free(st.mtx)
			free(st)
		}
		return err
	}
	st.compacted_seq = comp_seq
	st.has_snap_root = has_snap
	st.snap_root = snap_root
	return ChangeJournal{
		initialized: true
		st:          st
	}
}

// open_change_journal_memory_from_bytes reopens a ChangeJournal from persisted journal bytes,
// restoring compacted_through_seq from the persisted compaction metadata (distinct from snapshot head seq).
pub fn open_change_journal_memory_from_bytes(raw []u8, cfg ChangeJournalConfig) !ChangeJournal {
	cfg.validate()!
	if raw.len == 0 {
		return errors.new_literal(err_corrupt_record, .corrupt, 'empty raw change journal bytes')
	}
	mut inner := journal.open_memory_from_bytes(raw, cfg.journal) or {
		return map_journal_err(err)
	}
	mut st := &ChangeJournalState{
		mtx:   sync.new_mutex()
		cfg:   cfg
		inner: inner
	}
	comp_seq, has_snap, snap_root := restore_compaction_state(mut st.inner, cfg) or {
		st.inner.destroy()
		st.mtx.destroy()
		unsafe {
			free(st.mtx)
			free(st)
		}
		return err
	}
	st.compacted_seq = comp_seq
	st.has_snap_root = has_snap
	st.snap_root = snap_root
	return ChangeJournal{
		initialized: true
		st:          st
	}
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
	cj.st.mtx.lock()
	defer {
		cj.st.mtx.unlock()
	}
	if cj.st.closed {
		return errors.new_literal(err_closed, .closed, 'change journal is closed')
	}
	if key.len > cj.st.cfg.max_key_bytes || value.len > cj.st.cfg.max_value_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'change journal key or value exceeds configured limit')
	}
	mut payload := encode_journal_record_payload(cj.st.cfg.schema_version, .put, key, value)
	defer {
		unsafe { payload.free() }
	}
	meta := cj.st.inner.append(payload) or { return map_journal_err(err) }
	return ChangeCursor{
		journal_id:     cj.st.inner.id()
		seq:            meta.seq
		schema_version: cj.st.cfg.schema_version
	}
}

// append_delete appends a canonical delete mutation and returns the updated head ChangeCursor.
pub fn (mut cj ChangeJournal) append_delete(key []u8) !ChangeCursor {
	if !cj.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change journal')
	}
	if key.len == 0 {
		return errors.new_literal(err_invalid_input, .invalid_input, 'change journal key must be non-empty')
	}
	cj.st.mtx.lock()
	defer {
		cj.st.mtx.unlock()
	}
	if cj.st.closed {
		return errors.new_literal(err_closed, .closed, 'change journal is closed')
	}
	if key.len > cj.st.cfg.max_key_bytes {
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'change journal key exceeds configured limit')
	}
	empty_val := []u8{}
	mut payload := encode_journal_record_payload(cj.st.cfg.schema_version, .delete, key,
		empty_val)
	defer {
		unsafe { payload.free() }
	}
	meta := cj.st.inner.append(payload) or { return map_journal_err(err) }
	return ChangeCursor{
		journal_id:     cj.st.inner.id()
		seq:            meta.seq
		schema_version: cj.st.cfg.schema_version
	}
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
	ctx.check() or {
		code := errors.code_of(err)
		errors.destroy_error(err)
		if code == bctx.err_canceled {
			return errors.new_literal(err_canceled, .canceled, 'change journal since canceled')
		}
		if code == bctx.err_deadline_exceeded {
			return errors.new_literal(err_deadline_exceeded, .timeout, 'change journal since deadline exceeded')
		}
		return errors.new_literal(err_invalid_context, .invalid_input, 'invalid context')
	}

	cj.st.mtx.lock()
	defer {
		cj.st.mtx.unlock()
	}
	if cj.st.closed {
		return errors.new_literal(err_closed, .closed, 'change journal is closed')
	}
	if cursor.schema_version != cj.st.cfg.schema_version {
		return errors.new_literal(err_schema_mismatch, .conflict, 'change cursor schema version mismatch')
	}
	jid := cj.st.inner.id()
	last_seq := cj.st.inner.last_seq()
	if cursor.journal_id != jid || cursor.seq > last_seq {
		return errors.new_literal(err_cursor_invalid, .invalid_input, 'change cursor journal_id or seq invalid')
	}
	if cursor.seq < cj.st.compacted_seq {
		return errors.new_literal(err_cursor_expired, .conflict, 'change cursor precedes compacted_through_seq')
	}
	if cursor.seq == last_seq {
		return ChangeDelta{
			from_seq_val: cursor.seq
			next_cur:     cursor
			more_val:     false
			initialized:  true
			records:      []ChangeRecord{}
		}
	}

	limit := if max_records < cj.st.cfg.max_delta_records {
		max_records
	} else {
		cj.st.cfg.max_delta_records
	}
	mut records := []ChangeRecord{cap: limit}
	mut ok := false
	defer {
		if !ok {
			for i in 0 .. records.len {
				records[i].destroy()
			}
			if records.cap > 0 {
				unsafe { records.free() }
			}
		}
	}

	start_seq := cursor.seq + 1
	mut rc := cj.st.inner.replay_from(start_seq) or { return map_journal_err(err) }
	defer {
		rc.destroy()
	}
	mut last_read_seq := cursor.seq
	for records.len < limit {
		mut jrec, has_next := rc.next(ctx, mut cj.st.inner) or { return map_journal_err(err) }
		if !has_next {
			break
		}
		if jrec.kind() != .event || jrec.seq() <= cursor.seq {
			jrec.destroy()
			continue
		}
		rec_seq := jrec.seq()
		decoded := decode_journal_record_payload(rec_seq, jrec.payload_view(), cj.st.cfg) or {
			jrec.destroy()
			return err
		}
		jrec.destroy()
		records << decoded
		last_read_seq = rec_seq
	}
	ok = true
	next_cur := ChangeCursor{
		journal_id:     jid
		seq:            last_read_seq
		schema_version: cj.st.cfg.schema_version
	}
	has_more := last_read_seq < last_seq
	return ChangeDelta{
		from_seq_val: cursor.seq
		next_cur:     next_cur
		more_val:     has_more
		initialized:  true
		records:      records
	}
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
	cj.st.mtx.lock()
	defer {
		cj.st.mtx.unlock()
	}
	if cj.st.closed {
		return errors.new_literal(err_closed, .closed, 'change journal is closed')
	}
	if up_to_seq <= cj.st.compacted_seq || up_to_seq > cj.st.inner.last_seq() {
		return errors.new_literal(err_invalid_input, .invalid_input, 'compaction sequence out of valid range')
	}
	seq_floor := memory.checked_add_u64(up_to_seq, 1) or {
		errors.destroy_error(err)
		return errors.new_literal(err_limit_exceeded, .limit_exceeded, 'compaction sequence overflow')
	}
	mut meta := encode_compaction_meta(cj.st.cfg.schema_version, up_to_seq, snapshot_root)
	defer {
		unsafe { meta.free() }
	}
	mut snap := cj.st.inner.snapshot(meta) or { return map_journal_err(err) }
	snap.destroy()
	_ = cj.st.inner.compact_before(seq_floor) or { return map_journal_err(err) }
	cj.st.compacted_seq = up_to_seq
	cj.st.has_snap_root = true
	cj.st.snap_root = snapshot_root
}

// sync flushes the backing storage.journal.Journal according to its DurabilityMode.
pub fn (mut cj ChangeJournal) sync() ! {
	if !cj.is_initialized() {
		return errors.new_literal(err_uninitialized, .invalid_input, 'uninitialized change journal')
	}
	cj.st.mtx.lock()
	defer {
		cj.st.mtx.unlock()
	}
	if cj.st.closed {
		return errors.new_literal(err_closed, .closed, 'change journal is closed')
	}
	cj.st.inner.sync() or { return map_journal_err(err) }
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
	cj.st.mtx.lock()
	defer {
		cj.st.mtx.unlock()
	}
	if cj.st.closed {
		return errors.new_literal(err_closed, .closed, 'change journal is closed')
	}
	n := cj.st.inner.copy_raw_bytes_into(mut dst) or { return map_journal_err(err) }
	return n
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
