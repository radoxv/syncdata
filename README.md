# syncdata

[![CI](https://img.shields.io/github/actions/workflow/status/radoxv/syncdata/ci.yml?branch=main&label=CI&style=flat-square)](https://github.com/radoxv/syncdata/actions/workflows/ci.yml)
![V 0.5.3](https://img.shields.io/badge/V-0.5.3-5D87BF?style=flat-square)
[![License: MIT](https://img.shields.io/badge/license-MIT-455A64?style=flat-square)](LICENSE)
[![Sponsor](https://img.shields.io/badge/sponsor-rad--ox-EA4AAA?style=flat-square&logo=githubsponsors)](https://github.com/sponsors/rad-ox)

Logical and hybrid clocks, SHA-256 Merkle sync trees, state/delta-state CRDTs
with conflict provenance, and Raft consensus replication for V.

- **Causal sync without hidden clocks:** `LamportClock`, `VectorClock`, Kulkarni `HybridClock`, and `DottedVersionVector` take explicit physical timestamps and skew limits.
- **CRDT convergence and Raft quorum kept distinct:** local-first replicas (`syncdata`) merge state/delta-state CRDTs with inspectable conflict branches; linearizable transitions use Raft consensus (`syncdata.replica`) with joint membership and deterministic `ClusterSim`.
- **GC and `-gc none`:** Linux CI verifies 0 leaks under ASan/LSan/UBSan and 0 data races under ThreadSanitizer.

## Installation

Install into `VMODULES` (`v install https://github.com/radoxv/syncdata`), or
declare direct dependencies in `v.mod` (exact tested refs including transitive
deps live in [`.github/workflows/ci.yml`](.github/workflows/ci.yml)):

<details>
<summary><code>v.mod</code> dependencies (11 entries)</summary>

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

</details>

For verified multi-module installation from pinned release tarballs, see the
[organization distribution guide](https://github.com/radoxv/.github/blob/main/README.md#ecosystem-bill-of-materials-bom-and-clean-room-smoke-test)
([`ecosystem/versions.json`](https://github.com/radoxv/.github/blob/main/ecosystem/versions.json)
and [`tools/bootstrap_vmodules.py`](https://github.com/radoxv/.github/blob/main/tools/bootstrap_vmodules.py)).

## Quick Start

Merge concurrent writes across two local replicas using hybrid logical clocks
and resolve the resulting multi-value conflict while recording provenance:

```v
module main

import base.errors
import syncdata
import syncdata.clock

fn run() ! {
	r1 := clock.new_replica_id(1)!
	r2 := clock.new_replica_id(2)!
	mut hlc1 := clock.new_hybrid_clock(clock.HybridClockConfig{
		replica_id: r1, max_skew_ns: 5_000_000_000, max_logical: 65535, skew_policy: .strict_reject
	}, 1_000_000)!
	defer {
		hlc1.destroy()
	}
	mut hlc2 := clock.new_hybrid_clock(clock.HybridClockConfig{
		replica_id: r2, max_skew_ns: 5_000_000_000, max_logical: 65535, skew_policy: .strict_reject
	}, 1_000_000)!
	defer {
		hlc2.destroy()
	}

	cfg := syncdata.LocalReplicaConfig{
		schema_version: 1, domain_tag: 'docs.v1', conflict_mode: .multi_value_explicit
		tombstone_gc: .gc_after_causal_stability, provenance_overflow: .reject_when_full
		max_keys: 64, max_replicas: 8, max_counter: 100_000, max_pending_dots: 64
		max_siblings: 8, max_key_bytes: 64, max_value_bytes: 256, max_provenance: 16
	}
	mut loc_a := syncdata.new_local_replica(r1, cfg)!
	defer {
		loc_a.destroy()
	}
	mut loc_b := syncdata.new_local_replica(r2, cfg)!
	defer {
		loc_b.destroy()
	}

	key := 'title'.bytes()
	_ = loc_a.put(key, 'A'.bytes(), hlc1.tick(1_000_100)!)!
	_ = loc_b.put(key, 'B'.bytes(), hlc2.tick(1_000_100)!)!
	_ = loc_a.merge(&loc_b)!

	mut cf := loc_a.conflict(key)!
	defer {
		cf.destroy()
	}
	assert cf.branch_count() == 2
	mut resolved := cf.resolve(syncdata.ResolutionChoice{
		strategy: .choose_branch, branch_index: 0, resolver: r1
		resolved_at: hlc1.tick(1_000_200)!, reason: 'editor selection'
	})!
	defer {
		resolved.destroy()
	}
	loc_a.apply_resolution(&resolved)!
	assert loc_a.provenance_count() == 1
}

fn main() {
	run() or {
		errors.destroy_error(err)
		eprintln('syncdata quick start failed')
		exit(1)
	}
}
```

See [`examples/basic/main.v`](examples/basic/main.v) for Merkle inclusion proofs
and Raft `ClusterSim` partitions and membership changes (verified leak-free
with `make lsan`).

## Modules

| Module | Import | Summary |
| :--- | :--- | :--- |
| [Clock](docs/modules/clock.md) | `import syncdata.clock` | `ReplicaId`, `Dot`, `LamportClock`, `VectorClock`, `HybridClock`, `DottedVersionVector` |
| [Merkle](docs/modules/merkle.md) | `import syncdata.merkle` | Canonical SHA-256 `MerkleTree`, subtree-skipping `diff()`, `InclusionProof`, `ChangeJournal` |
| [Syncdata](docs/modules/syncdata.md) | `import syncdata` | State/delta-state CRDTs (`GCounter`, `PNCounter`, `LwwRegister`, `OrSet`, `MvRegister`), `LocalReplica`, `SharedReplica`, `DeltaIntervalBuffer`, `Conflict` |
| [Replica](docs/modules/replica.md) | `import syncdata.replica` | Standard Raft `ReplicatedLog`, joint-consensus `Membership`, `ReplicaSnapshot`, `ClusterSim` |

## Scope & Limits

- **CRDT convergence is not global invariants:** CRDT joins guarantee Strong Eventual Consistency (`LocalReplica.guarantees_global_invariants() == false`); global invariants need Raft quorum coordination via `syncdata.replica`.
- **Hashes are not peer authentication:** Merkle roots, inclusion proofs, and CRC32C frames detect corruption/divergence, not unauthenticated peers.
- **No clock-lease linearizability:** Raft linearizable reads require quorum confirmation (`.leader_linearizable_read_index`); local reads must opt into `.local_stale_read`.

## Documentation

- [Architecture & Import DAG](docs/architecture.md) · [API Design](docs/api-design.md)
- [Ownership, Lifetime & Concurrency](docs/ownership-lifetime.md) · [Mathematical Laws](docs/laws.md)
- [Behaviour Contracts (DRIFT)](docs/contract.md) · [Testing](docs/testing.md) · [Governance](docs/governance.md) · [Evidence](docs/evidence.md) · [Release Checklist](docs/release.md)

## Verification & Development

Pins live in [`.v-version`](.v-version), [`tools/v-commit`](tools/v-commit),
[`vlint.toml`](vlint.toml), [`tools/drift/cli-version`](tools/drift/cli-version),
and [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (4 contracts / 43
cases).

```sh
V_C_ERROR_BUG_REPORT_DISABLED=1 make check   # full local verification gate (includes lsan + tsan)
make package                                  # reproducible source archive and SHA256SUMS in .build/dist
```

<details>
<summary>Individual verification targets</summary>

`make check-imports`, `make check-docs`, `make ext-probe`, `make fmt`, `make vet`, `make test`, `make lsan`, `make tsan`, `make lint`, `make bridge-provenance`, `make drift-check`, and `make drift-gate`.

</details>

Shared CI in [`radoxv/.github`](https://github.com/radoxv/.github) runs docs
checks, native Linux/Windows tests, Linux ASan/LSan/UBSan and TSan checks,
`vlint`, and DRIFT schema validation. The mutation-backed DRIFT gate runs
locally and on protected releases.

## Community & Support

- [Contributing](https://github.com/radoxv/.github/blob/main/CONTRIBUTING.md) · [Code of Conduct](https://github.com/radoxv/.github/blob/main/CODE_OF_CONDUCT.md)
- [Support](https://github.com/radoxv/.github/blob/main/SUPPORT.md) · [Security reporting](.github/SECURITY.md) · [Changelog](CHANGELOG.md)
- Sponsor development on GitHub Sponsors: [rad-ox](https://github.com/sponsors/rad-ox)

## License

MIT — see [`LICENSE`](LICENSE).
