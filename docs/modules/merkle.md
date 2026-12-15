# Module Specification: `syncdata.merkle`

- **Import:** `import syncdata.merkle`
- **V6 Surface:** `syncdata.merkle` (P2 Nuovo)
- **DAG Layer:** Layer 0 (zero internal `syncdata` imports)
- **Error Code Range:** `251000..251999`

## Responsibility

Canonical snapshot digests, $O(k \log N)$ subtree comparison, verifiable
inclusion proofs, and incremental compaction-aware change journals:

- `MerkleDigest` — zero-allocation FIPS 180-4 SHA-256 digest value wrapping
  `inspect.Digest` (computed via `security.primitives.sha256`).
- `MerkleTree` — bounded canonical crit-bit binary Merkle tree keyed by
  `key_hash = SHA-256(0x03 || u32_le(key.len) || key)` (MSB-first bit order:
  `bit_pos` in `0..255`, byte `bit_pos / 8`, mask `0x80 >> (bit_pos & 7)`) with
  explicit little-endian length-prefixed domain- and schema-separated hashing:
  - **Empty root (`0` leaves):** `SHA-256(0x00 || u32_le(schema_version) || u32_le(domain.len) || domain)`
  - **Leaf node:** `SHA-256(0x01 || u32_le(schema_version) || u32_le(domain.len) || domain || u32_le(key.len) || key || u32_le(val.len) || val)`
  - **Internal node:** `SHA-256(0x02 || u32_le(schema_version) || u32_le(domain.len) || domain || u16_le(bit_pos) || left_32bytes || right_32bytes)`
  - Order-independent `root() !MerkleDigest` and `snapshot_digest() !SnapshotDigest`.
  - `put(key, value) !`, `remove(key) !bool`, `apply_batch(ops) !BatchReport`,
    `put_batch(items) !BatchReport`, `contains(key) bool`,
    `get_view(key) ?[]u8`, `get_copy_into(key, mut dst) !(int, bool)`,
    `key_at(i) ![]u8`.
  - **Incremental Dirty-Ancestor Batch Updates:** `apply_batch` and `put_batch`
    perform complete pre-validation and exact sequence simulation (including
    transitory `max_entries` overflow and upfront cloning of caller-borrowed
    views) before mutating any state, then recompute every dirty internal
    ancestor at most once in a single bottom-up pass with roots and proofs
    bit-identical to sequential operations and full rebuilds.
  - `diff(other &MerkleTree) !DiffReport` — skips identical subtrees in $O(1)$
    and reports `only_in_left`, `only_in_right`, `modified`, `nodes_compared`,
    and `subtrees_skipped`. Rejects schema/domain mismatch fail-closed.
  - **Serializable Subtree Wire Sync:** `SubtreePrefix` (with 34-byte
    `encode_into` / `decode_subtree_prefix`),
    `export_subtree(prefix, limits) !SubtreeSnapshot`,
    `SubtreeSnapshot.encode_into` / `decode_subtree_snapshot` (`SMS1`, verifying
    canonical pre-order, `max_depth`, expanded root node, routing bits, leaf key
    routing hashes, and every expanded internal node's SHA-256 integrity digest
    on decode; opaque leaf values and unexpanded frontier digests require proofs
    or follow-up expansion), and
    `diff_subtree(remote &SubtreeSnapshot) !SubtreeDiff` /
    `diff_subtree_checked(remote, expected_tree_root, expected_prefix, expected_subtree_digest)`
    returning resolved key differences plus strictly deeper divergent frontier
    `SubtreePrefix`es and expected frontier digests for bounded cross-round
    wire anti-entropy.
  - `prove(key) !InclusionProof` and standalone
    `verify_inclusion_proof(root, schema_version, domain_tag, key, value, proof) !`
    (plus `tree.verify_proof(key, value, proof) !`) and binary
    `encode_into` / `decode_inclusion_proof`.
- `ChangeJournal` — thread-safe (`@[heap]` `sync.Mutex`) incremental change log
  backed by `storage.journal.Journal` (CRC32C framed, honest `DurabilityMode`
  and `RecoveryMode`, `bctx.Context` cancellation/deadlines):
  - `open_change_journal_memory`, `open_change_journal_file`,
    `open_change_journal_memory_from_bytes`.
  - `append_put(key, value) !ChangeCursor`, `append_delete(key) !ChangeCursor`.
  - `since(ctx &bctx.Context, cursor ChangeCursor, max_records int) !ChangeDelta`
    — fails closed with `err_invalid_input` on `max_records <= 0`,
    `err_cursor_expired` whenever `cursor.seq < compacted_through_seq`, forcing
    explicit snapshot resync.
  - `compact_through(up_to_seq u64, snapshot_root MerkleDigest) !` — persists
    canonical compaction metadata `(schema_version, up_to_seq, snapshot_root)`
    in `storage.journal.Journal.snapshot()` and compacts before `up_to_seq + 1`
    via `compact_before`, preserving exact `compacted_through_seq` across
    reopen (distinct from snapshot head seq).

## Error Codes (`251000..251999`)

| Constant | Code | Category | Meaning |
| --- | --- | --- | --- |
| `err_invalid_config` | `251001` | `.invalid_input` | Invalid bounds, empty `domain_tag`, zero `schema_version`, or `.unset` policy |
| `err_uninitialized` | `251002` | `.invalid_input` | Zero-value or destroyed tree/proof/journal/report |
| `err_invalid_input` | `251003` | `.invalid_input` | Empty key, invalid op, or non-positive `max_records` |
| `err_limit_exceeded` | `251004` | `.limit_exceeded` | `max_entries`, `max_key_bytes`, `max_value_bytes`, or journal cap exceeded |
| `err_schema_mismatch` | `251005` | `.conflict` | Schema version mismatch in `diff`, proof verification, or `since` cursor |
| `err_domain_mismatch` | `251006` | `.conflict` | Domain tag mismatch in `diff` or proof verification |
| `err_not_found` | `251007` | `.not_found` | Key absent in `prove` |
| `err_proof_invalid` | `251008` | `.conflict` | Inclusion proof root, bit order, key path, or value digest mismatch |
| `err_cursor_expired` | `251009` | `.conflict` | Requested cursor precedes `compacted_through_seq`; snapshot resync required |
| `err_cursor_invalid` | `251010` | `.invalid_input` | Cursor journal ID mismatch, unset fields, or `seq > last_seq` |
| `err_corrupt_record` | `251011` | `.corrupt` | Corrupt binary proof or journal record |
| `err_buffer_too_small` | `251012` | `.invalid_input` | Caller `dst` smaller than required byte count |
| `err_closed` | `251013` | `.closed` | Operation on closed `ChangeJournal` |
| `err_canceled` | `251014` | `.canceled` | Context canceled during `since` |
| `err_deadline_exceeded` | `251015` | `.timeout` | Context deadline expired during `since` |
| `err_invalid_context` | `251016` | `.invalid_input` | Uninitialized `bctx.Context` |
| `err_io_failed` | `251017` | `.unavailable` | Backing `storage.journal` I/O or sync failure |

## Boundaries & Guarantees

- **Integrity vs authentication:** SHA-256 digests and inclusion proofs prove
  membership against a trusted root digest; they do not authenticate the root
  issuer without external cryptographic signatures.
- **Durability honesty:** `ChangeJournal` inherits `storage.journal`'s
  explicit `DurabilityMode`; `.buffered_write` never implies `fsync`.
