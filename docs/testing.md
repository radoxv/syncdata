# Verification Strategy — `radoxv/syncdata`

Verification follows a layered, fail-closed pipeline with zero skipped checks
and zero fabricated evidence.

## Verification Layers

| Layer | Command | What it proves |
| --- | --- | --- |
| Import DAG & allow-list | `make check-imports` | Strictly acyclic Phase-07 DAG, qualified submodule imports, zero forbidden/dev imports in production |
| Docs & Quick Start | `make check-docs` | Version parity, module spec coverage, internal Markdown link integrity, DRIFT count parity, and `-W -gc none -check` compilation of `README.md` Quick Start |
| External consumer probe | `make ext-probe` | External `VMODULES` consumer imports all 4 modules and executes cleanly under default GC, `-no-skip-unused`, and `-gc none` + ASan/LSan/UBSan |
| Format & static vet | `make fmt`, `make vet` | Canonical V formatting and 0 `v vet` diagnostics across all `.v` files including `*_test.v` and `tools/drift/tests/*_test.v` |
| Unit, negative & law tests | `make test` | All 8 native test suites (`clock`, `merkle`, root `syncdata`, `replica` unit + law/model suites with pinned seeds) and `examples/basic` under default GC |
| Manual memory safety | `make lsan` | Every native test binary and example compiled directly with `-gc none` + GCC ASan/LSan/UBSan (`0` leaks, `0` UB) |
| Thread safety | `make tsan` | Concurrent test suites (`HybridClock`, `ChangeJournal`, `SharedReplica`, multi-thread Raft simulation) under `-gc none` + GCC ThreadSanitizer (`0` data races) |
| Static policy lint | `make lint` | `vlint` schema v2 (`gc_none = true`, `v_version = "0.5.3"`, 72 rules, `0` warnings/errors) |
| Windows cross-check | `v -os windows -check` + CI `windows-latest` | Cross-platform compilation and native Windows test execution |
| DRIFT contracts & mutants | `make bridge-provenance`, `make drift-check`, `make drift-gate` | Vendored `drift_v` bridge SHA-256 integrity, contract schema validity, fresh `-gc none` bridge observations, and contract-mutant kill sensitivity |

## Domain Oracles & Seeded Model Tests

- **`clock/clock_laws_test.v`:** randomized multi-replica causal DAGs compared
  against an independent map/set-inclusion partial-order oracle, HLC
  monotonicity across backward/skewed physical readings, and DVV out-of-order
  compaction equivalence against an explicit dot-set union oracle.
- **`merkle/merkle_laws_test.v`:** permutation-invariant root checks,
  `MerkleTree.diff` compared against a brute-force reference oracle with
  positive `subtrees_skipped` checks, inclusion-proof tamper matrix, and
  `ChangeJournal` batch replay + post-compaction `err_cursor_expired` tests.
- **`syncdata_laws_test.v`:** exhaustive ACI semilattice checks across
  `GCounter`, `PNCounter`, `LwwRegister`, `OrSet`, `MvRegister`, `Replica[T]`,
  and `LocalReplica`; add-wins OR-Set reference model; delta `ChangeSet` vs
  full `merge` equivalence; conflict provenance retention; and safe vs unsafe
  tombstone GC horizon non-resurrection checks.
- **`replica/replica_laws_test.v`:** deterministic `ClusterSim` campaigns with
  pinned seeds exercising leader elections, network partitions + heals, packet
  drops/duplicates/delays, node crash + journal restart, Raft Figure-8
  current-term commit protection, two-phase joint-consensus reconfiguration,
  snapshot installation, and ReadIndex linearizability vs deposed leaders —
  asserting all 4 Raft safety invariants at every step.

## Opt-In Countergreen Replay

`make countergreen` runs an opt-in Countergreen test-adequacy replay using
external `COUNTERGREEN_DIR` and `COUNTERGREEN_CONFIG` outside the repository
checkout. It is never a blocking push gate and is separate from `make check`.
