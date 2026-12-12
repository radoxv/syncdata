# AGENTS.md — radoxv/syncdata

Explicit-lifetime V 0.5.3 synchronization, CRDT, Merkle, and Raft replication
library (pin: `tools/v-commit`). Support default GC and `-gc none`. Root files
(`syncdata.v`, `crdt.v`, `changeset.v`, `conflict.v`) form the root module
(`import syncdata`); `clock/` is the logical/hybrid clock submodule
(`import syncdata.clock`); `merkle/` is the canonical Merkle tree and
incremental change-journal submodule (`import syncdata.merkle`); `replica/` is
the Raft consensus, joint-membership, snapshot, and deterministic cluster
simulator submodule (`import syncdata.replica`).

## Read only what the change needs

1. Start with `README.md`, the target module, and its nearby tests. When DRIFT
   is active, query `drift recall query` to locate the relevant seam. Do not
   bulk-read `docs/` or all contracts.
2. Public API → `docs/api-design.md` and `docs/modules/<module>.md`
   (`clock.md`, `merkle.md`, `syncdata.md`, or `replica.md`).
3. Manual memory (`-gc none`), concurrency (`TSan`), lifetimes, and error
   atomicity → `docs/ownership-lifetime.md`.
4. Covered behaviour → only the affected `.drift/contracts/syncdata-*.toml`
   (`syncdata-clock.toml`, `syncdata-merkle.toml`, `syncdata-crdt.toml`,
   `syncdata-replica.toml`) and `docs/contract.md`.
5. V compiler or `vlib` bugs → follow the
   [upstream V guide](https://github.com/radoxv/.github/blob/main/docs/upstream-v.md).

## Hard invariants

- Keep imports strictly acyclic and within the Phase-07 allow-list:
  Layer 0 (`syncdata.clock`, `syncdata.merkle`, `syncdata.replica` — zero
  internal `syncdata` imports) -> Layer 1 (`syncdata` root importing
  `syncdata.clock` and `syncdata.merkle`), with zero cross-import between
  `syncdata` and `syncdata.replica`. Allowed external runtime dependencies are
  exclusively the pinned Phase-01..07 runtime stack declared in `v.mod`
  (`base`, `memory`, `kernels`, `codec`, `collections`, `storage`, `state`,
  `inspect`, `security`, `simulation`, plus V `vlib` `sync`/`time`; CI `v_deps`
  in `.github/workflows/ci.yml` also stages transitive/CI packages).
  Dev/downstream/peer modules (`drift_v`, `check`, `bench`, `flow`, `query`,
  `wire`, `search`, `ai`, `ui`, `app`, `iot`, `embedded`, `geometry`, `linalg`,
  `observations`, `quantum`, `science`, `energy`, `tensor`, `compute`,
  `robotics`, `spec`, `agents`, `inference`) are forbidden in production.
  Always use qualified imports (`import syncdata.clock`,
  `import syncdata.merkle`, `import syncdata.replica`,
  `import base.context as bctx`). Run `make check-imports`.
- Fail closed on `.unset` policies, zero values, zero replica/node IDs,
  excessive HLC skew or overflow, expired incremental cursors, schema/domain
  mismatches, forged Merkle proofs, premature tombstone GC horizons,
  non-leader Raft writes/reads, committed-log truncation, overlapping joint
  membership changes, corrupt snapshots/encodings, and out-of-bounds limits;
  never partially mutate observable state on rejection.
- Keep claims honest: CRDT convergence never implies global invariants
  (`LocalReplica.guarantees_global_invariants() == false`); SHA-256/CRC32C
  provide integrity, not cryptographic peer authentication; Raft linearizable
  reads require quorum heartbeat confirmation (`.leader_linearizable_read_index`)
  rather than unverified clock leases.
- Keep unsafe code confined and document lifetimes. Under `-gc none`, make
  `destroy()` strictly idempotent on all owning types, release caught `IError`
  with `errors.destroy_error(err)`, store `sync.Mutex` inside `@[heap]` state
  structs on thread-safe types (`HybridClock`, `ChangeJournal`,
  `SharedReplica`), isolate narrow-scalar Result unwraps from functions owning
  stack structs, never box owning structs into V interfaces, and never use
  `vlib/log`, `os.stat`, `os.mmap_open`, or duplicate Win32 `fn C.*`
  prototypes. Set `V_C_ERROR_BUG_REPORT_DISABLED=1` for V checks.
- Never weaken checks or oracles. Preserve negative, corruption, ACI law,
  add-wins, provenance, Raft Figure-8, joint-consensus overlap, partition/crash
  simulation, and failing-seed tests; report missing or blocked evidence.
  Never fabricate observations, edit trust roots/workflows without explicit
  owner approval, or run `drift approve` on the owner's behalf.
- Update `CHANGELOG.md` under `## [Unreleased]` or use the `skip-changelog`
  label. On green code PRs, consider a
  [Countergreen](https://github.com/rad-ox/countergreen) test-adequacy review
  before merge and an [Assertide](https://github.com/rad-ox/assertide)
  evidence-bound check on completion/release handoffs.

## Verify

- Targeted: `make check-imports`, `make check-docs`, `make ext-probe`,
  `make fmt`, `make vet`, `make test`, `make lsan`, `make tsan`, `make lint`.
- Full: `make check` runs all checks plus `bridge-provenance`, `drift-check`,
  and `drift-gate`. Report exactly what passed, failed, or was not run.
