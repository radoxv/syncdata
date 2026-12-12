# syncdata

[![CI](https://github.com/radoxv/syncdata/actions/workflows/ci.yml/badge.svg)](https://github.com/radoxv/syncdata/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![GitHub Sponsors](https://img.shields.io/badge/Sponsor-rad--ox-ea4aaa?logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Explicit-lifetime causal logical and hybrid clocks, canonical SHA-256 Merkle
trees and compaction-aware incremental change journals, local-first CRDTs with
provenance-preserving conflict resolution, and Raft consensus replication with
joint membership and deterministic cluster simulation for **V**.

- **Logical & hybrid causality (`import syncdata.clock`):** opaque `ReplicaId`,
  `Dot`, monotonic `LamportClock`, bounded partial-order `VectorClock`,
  thread-safe Kulkarni `HybridClock` with explicit `SkewPolicy` and overflow
  bounds, and auto-compacting `DottedVersionVector` with canonical binary
  encoding.
- **Snapshot diff & incremental sync (`import syncdata.merkle`):** canonical
  domain- and schema-separated crit-bit binary `MerkleTree` (`security.primitives.sha256`
  -> `inspect.Digest`) with $O(k \log N)$ subtree-skipping `diff()`, standalone
  verifiable `InclusionProof`, and thread-safe `storage.journal`-backed
  `ChangeJournal` with explicit `err_cursor_expired` after compaction.
- **Local-first CRDTs & delta sync (`import syncdata`):** associative,
  commutative, idempotent `GCounter`, `PNCounter`, `LwwRegister`,
  add-wins `OrSet`, conflict-preserving `MvRegister`, generic value semilattice
  `Replica[T]`, `LocalReplica`, thread-safe `SharedReplica`, schema-checked
  delta `ChangeSet`, explicit `Conflict.resolve(choice)` preserving
  `ConflictProvenance`, causal-stability tombstone GC, and Merkle anti-entropy.
- **Raft consensus & cluster simulator (`import syncdata.replica`):** standard
  Raft (Ongaro & Ousterhout, 2014 — no invented consensus protocol) with
  journal-backed `ReplicatedLog`, Raft §6 two-phase joint-consensus
  `Membership` ($C_{\text{old}} \to C_{\text{old,new}} \to C_{\text{new}}$),
  SHA-256 verified `ReplicaSnapshot` log compaction, explicit `ConsistencyMode`
  (`.leader_linearizable_read_index` vs `.local_stale_read`), and the mandatory
  deterministic `ClusterSim` built on `radoxv/simulation`.
- **Mechanism separated from policy:** zero values and `.unset` enums fail
  closed across every configuration, policy, horizon, and protocol boundary.
  Rejected calls never partially mutate observable state.
- **Dual memory mode (GC default & `-gc none`) & thread safety:** engineered
  for **0 leaks** under Linux GCC ASan/LSan/UBSan (`make lsan`), **0 data
  races** under ThreadSanitizer (`make tsan`), and **0 diagnostics** under
  `vlint` (`make lint`).
- **Strictly acyclic Phase-07 DAG:** depends exclusively on the allow-listed
  upstream stack pinned in [`.github/workflows/ci.yml`](.github/workflows/ci.yml),
  audited by `python3 tools/check_imports.py`.

## Installation

Add `syncdata` and its runtime dependencies (exact pinned tags in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml), which also pre-loads
transitive/dev stack packages for CI) to your `v.mod`:

```v
Module {
	name: 'my_app'
	version: '0.1.0'
	dependencies: [
		'https://github.com/radoxv/syncdata',
		'https://github.com/radoxv/simulation',
		'https://github.com/radoxv/security',
		'https://github.com/radoxv/inspect',
		'https://github.com/radoxv/state',
		'https://github.com/radoxv/storage',
		'https://github.com/radoxv/collections',
		'https://github.com/radoxv/codec',
		'https://github.com/radoxv/kernels',
		'https://github.com/radoxv/memory',
		'https://github.com/radoxv/base',
	]
}
```

## Quick Start

Advance causal clocks, merge concurrent `LocalReplica` writes, resolve the
resulting `Conflict` while preserving `ConflictProvenance`, prove snapshot
membership with `MerkleTree`, and inspect Raft consensus `ReplicaStatus` under
`-gc none`.

```v
module main

import base.errors
import storage.journal
import syncdata
import syncdata.clock
import syncdata.merkle
import syncdata.replica

fn run() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!

	mut hlc1 := clock.new_hybrid_clock(clock.HybridClockConfig{
		replica_id:  r1
		max_skew_ns: 5_000_000_000
		max_logical: 65535
		skew_policy: .strict_reject
	}, 1_000_000)!
	defer {
		hlc1.destroy()
	}
	mut hlc2 := clock.new_hybrid_clock(clock.HybridClockConfig{
		replica_id:  r2
		max_skew_ns: 5_000_000_000
		max_logical: 65535
		skew_policy: .strict_reject
	}, 1_000_000)!
	defer {
		hlc2.destroy()
	}

	rep_cfg := syncdata.LocalReplicaConfig{
		schema_version:      1
		domain_tag:          'docs.v1'
		conflict_mode:       .multi_value_explicit
		tombstone_gc:        .gc_after_causal_stability
		provenance_overflow: .reject_when_full
		max_keys:            64
		max_replicas:        8
		max_counter:         100_000
		max_pending_dots:    64
		max_siblings:        8
		max_key_bytes:       64
		max_value_bytes:     256
		max_provenance:      16
	}
	mut loc_a := syncdata.new_local_replica(r1, rep_cfg)!
	defer {
		loc_a.destroy()
	}
	mut loc_b := syncdata.new_local_replica(r2, rep_cfg)!
	defer {
		loc_b.destroy()
	}

	key := [u8(`t`), `i`, `t`, `l`, `e`]
	defer {
		unsafe { key.free() }
	}
	va := [u8(`A`)]
	defer {
		unsafe { va.free() }
	}
	vb := [u8(`B`)]
	defer {
		unsafe { vb.free() }
	}

	ts1 := hlc1.tick(1_000_100)!
	ts2 := hlc2.tick(1_000_100)!
	_ = loc_a.put(key, va, ts1)!
	_ = loc_b.put(key, vb, ts2)!

	_ = loc_a.merge(&loc_b)!
	mut cf := loc_a.conflict(key)!
	defer {
		cf.destroy()
	}
	assert cf.branch_count() == 2

	ts_res := hlc1.tick(1_000_200)!
	mut resolved := cf.resolve(syncdata.ResolutionChoice{
		strategy:     .choose_branch
		branch_index: 0
		resolver:     r1
		resolved_at:  ts_res
		reason:       'manual editor selection'
	})!
	defer {
		resolved.destroy()
	}
	loc_a.apply_resolution(&resolved)!
	assert loc_a.provenance_count() == 1
	assert !loc_a.guarantees_global_invariants()

	mut tree := loc_a.build_merkle_tree()!
	defer {
		tree.destroy()
	}
	root := tree.root()!
	mut proof := tree.prove(key)!
	defer {
		proof.destroy()
	}
	val_view := tree.get_view(key) or { return error('expected key') }
	merkle.verify_inclusion_proof(root, 1, 'docs.v1', key, val_view, &proof)!

	voters := [u64(1), 2, 3]
	defer {
		unsafe { voters.free() }
	}
	mut raft := replica.new_raft_replica(replica.ReplicaConfig{
		node_id:              1
		voters:               voters
		election_seed:        42
		rng_algorithm:        .pcg32_v1
		max_nodes:            8
		max_log_entries:      64
		max_entry_bytes:      256
		max_append_batch:     8
		max_outbound:         32
		max_pending_reads:    8
		max_snapshot_bytes:   4096
		election_timeout_min: 3
		election_timeout_max: 6
		heartbeat_interval:   1
		journal:              journal.JournalConfig{
			durability:       .memory_only
			checksum:         .crc32c
			recovery:         .strict_fail
			max_record_bytes: 4096
			max_total_bytes:  65536
		}
	})!
	defer {
		raft.destroy()
	}
	st := raft.status()
	assert st.node_id == 1 && st.role == .follower
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('syncdata quick start failed')
		exit(1)
	}
}
```

See the [runnable example](examples/basic/main.v) exercising all four surfaces
(`syncdata.clock`, `syncdata.merkle`, `syncdata`, and `syncdata.replica`
including `ClusterSim` partition/heal and joint-consensus membership changes).

## Modules

| Module | Import | V6 Surface | Error Range | Specification |
| --- | --- | --- | --- | --- |
| Clock | `import syncdata.clock` | `syncdata.clock` (P2) | `250000..250999` | [`docs/modules/clock.md`](docs/modules/clock.md) |
| Merkle | `import syncdata.merkle` | `syncdata.merkle` (P2) | `251000..251999` | [`docs/modules/merkle.md`](docs/modules/merkle.md) |
| Syncdata (root) | `import syncdata` | `syncdata` (P2) | `252000..252999` | [`docs/modules/syncdata.md`](docs/modules/syncdata.md) |
| Replica | `import syncdata.replica` | `replica` (P2) | `253000..253999` | [`docs/modules/replica.md`](docs/modules/replica.md) |

## Honest Guarantees & Claim Boundaries

- **Convergence is not global invariants:** CRDT merges in `syncdata` guarantee
  Strong Eventual Consistency (associative, commutative, idempotent joins);
  `LocalReplica.guarantees_global_invariants()` always returns `false`. Global
  invariants and linearizable transitions require coordination via
  `syncdata.replica` (Raft quorum + `.leader_linearizable_read_index`).
- **Integrity is not cryptographic authentication:** SHA-256 Merkle roots,
  inclusion proofs, snapshot digests, and CRC32C journal frames detect
  accidental corruption and divergence; they do not authenticate untrusted
  peers without external signatures or authenticated transport.
- **No hidden wall-clock assumptions:** `syncdata.clock.HybridClock` takes
  physical timestamps explicitly and fails closed on skew/overflow;
  `syncdata.replica` never serves linearizable reads from unverified clock
  leases (stale local reads require explicit `.local_stale_read`).
- **Simulation is mandatory but not sufficient alone:** `replica.ClusterSim`
  verifies Raft safety invariants under deterministic partitions, drops,
  duplicates, delays, and crashes, complementing — not replacing — real
  network/storage integration testing.

## Documentation

- [Architecture and acyclic DAG](docs/architecture.md) · [API design](docs/api-design.md)
- [Ownership, lifetime (`-gc none`), concurrency, and error atomicity](docs/ownership-lifetime.md) · [Mathematical laws](docs/laws.md)
- [DRIFT contracts](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md)
- [Release checklist](docs/release.md)

## Verification & Development

Pinned toolchain baselines live in machine-readable files: compiler version in
[`.v-version`](.v-version) and [`tools/v-commit`](tools/v-commit), static
analysis policy in [`vlint.toml`](vlint.toml), pinned CI dependency stack in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml) (includes transitive
and CI-only packages; runtime imports are enforced strictly by
`tools/check_imports.py`), and DRIFT pins in
[`tools/drift/cli-version`](tools/drift/cli-version) and
[`tools/drift/revision`](tools/drift/revision) (4 contracts / 37 cases).

Install the pinned runtime dependencies into `~/.vmodules/` or check them out
as sibling directories.

```sh
export V_C_ERROR_BUG_REPORT_DISABLED=1
make check   # imports, docs and Quick Start, external probe, fmt, vet, tests,
             # ASan/LSan/UBSan, TSan, lint, bridge provenance, DRIFT with mutants
make package # reproducible source archive and SHA256SUMS in .build/dist
```

[Organization CI](https://github.com/radoxv/.github) runs documentation checks,
native Linux and Windows tests, and Linux sanitizer, TSan, external-probe, and
`vlint` checks under a single `ci-gate`. The local DRIFT gate is separate from
ordinary CI; see [docs/governance.md](docs/governance.md) and
[docs/evidence.md](docs/evidence.md).

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

## License

MIT License ([`LICENSE`](LICENSE)).
