# Module Specification: `syncdata.clock`

- **Import:** `import syncdata.clock`
- **V6 Surface:** `syncdata.clock` (P2 Nuovo)
- **DAG Layer:** Layer 0 (zero internal `syncdata` imports)
- **Error Code Range:** `250000..250999`

## Responsibility

Pure causal and hybrid logical clocks for explicit ordering and concurrency
detection without hidden OS wall-clock reads:

- `ReplicaId` — opaque non-zero `u64` replica identity (`new_replica_id`,
  `value`, `is_valid`, `equal`, `compare`).
- `CausalOrder` — partial-order relation (`.unset`, `.equal`,
  `.happens_before`, `.happens_after`, `.concurrent`).
- `Dot` — causal event identifier `(replica_id, counter)` with `counter > 0`.
- `LamportClock` & `LamportTimestamp` — bounded monotonic Lamport counter
  (`tick`, `receive`, `compare_total`). Enforces $a \to b \implies L(a) < L(b)$;
  explicitly documents that the converse does not detect concurrency.
- `VectorClock` — bounded sorted causal vector (`increment`, `observe`,
  `merge`, `compare`, `dominates`, `clone`, `entries_copy_into`,
  `encode_into`, `decode_vector_clock`). Single owner; idempotent `destroy()`.
- `HybridClock` & `HybridTimestamp` — thread-safe (`@[heap]` mutex) Kulkarni
  Hybrid Logical Clock operating on explicit `physical_ns u64` readings with
  explicit `SkewPolicy` (`.strict_reject`, `.reject_remote_only`), bounded
  `max_skew_ns` and `max_logical`, `tick(physical_ns)`,
  `receive(remote, physical_ns)`, `last()`, `physical_ns_from_unix(sec, nsec)`,
  and canonical 20-byte encoding (`encode_into`, `decode_hybrid_timestamp`).
- `DottedVersionVector` — compact causal context (`base VectorClock` +
  auto-compacting sorted `pending_dots`) supporting out-of-order `observe(dot)`,
  `next_dot(replica)`, `contains(dot)`, `merge`, `compare`, `clone`, and
  canonical binary round-trip (`encode_into`, `decode_dotted_version_vector`).

## Error Codes (`250000..250999`)

| Constant | Code | Category | Meaning |
| --- | --- | --- | --- |
| `err_invalid_config` | `250001` | `.invalid_input` | Invalid bounds or `.unset` policy in `*Config` |
| `err_uninitialized` | `250002` | `.invalid_input` | Zero-value or destroyed clock/context used |
| `err_invalid_replica_id` | `250003` | `.invalid_input` | Zero or invalid `ReplicaId` |
| `err_invalid_dot` | `250004` | `.invalid_input` | Invalid replica or zero counter in `Dot` |
| `err_overflow` | `250005` | `.invalid_input` | Counter or physical timestamp arithmetic overflow |
| `err_limit_exceeded` | `250006` | `.limit_exceeded` | `max_replicas`, `max_pending_dots`, `max_counter`, or `max_logical` reached |
| `err_clock_skew_exceeded` | `250007` | `.conflict` | Remote or drifted HLC physical time exceeded `max_skew_ns` |
| `err_invalid_timestamp` | `250008` | `.invalid_input` | Zero/uninitialized timestamp or negative/invalid Unix `(sec, nsec)` |
| `err_corrupt_encoding` | `250009` | `.corrupt` | Invalid magic, version, non-canonical order, or trailing bytes in decode |
| `err_buffer_too_small` | `250010` | `.invalid_input` | Caller `dst` buffer smaller than `encoded_size()` / entry count |
| `err_replica_mismatch` | `250011` | `.conflict` | Operation requires matching replica identity |

## Boundaries & Guarantees

- **Zero hidden wall-clock reads:** callers pass physical readings explicitly
  (e.g. from `base.clock.Timestamp` via `physical_ns_from_unix` or from
  `simulation.VirtualClock.now_ns()`).
- **Concurrency:** `HybridClock` is thread-safe (`make tsan` verified);
  `LamportClock`, `VectorClock`, and `DottedVersionVector` are single-owner.
- **Error atomicity:** every rejected `tick`, `receive`, `increment`,
  `observe`, `merge`, or `encode_into` leaves state and `dst` untouched.
