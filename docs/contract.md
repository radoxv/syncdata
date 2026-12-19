# Behaviour Contracts — `radoxv/syncdata`

DRIFT schema `0.3` is the sole authoritative behaviour contract for
`radoxv/syncdata`. Contracts live under `.drift/contracts/` using the local
profile `.drift/profiles/syncdata-api@1.toml`. README and module docs explain
the API; they never override approved contracts.

## Contract Inventory (4 contracts / 43 cases)

| Contract | Scope surface | Bound code | Indirect dependencies | Cases |
| --- | --- | --- | --- | --- |
| `.drift/contracts/syncdata-clock.toml` | `syncdata.clock` | `clock/clock.v`, `clock/hlc.v`, `clock/dvv.v` | `"none"` | 9 |
| `.drift/contracts/syncdata-merkle.toml` | `syncdata.merkle` | `merkle/merkle.v`, `merkle/batch.v`, `merkle/subtree.v`, `merkle/journal.v` | `"none"` | 11 |
| `.drift/contracts/syncdata-crdt.toml` | `syncdata` | `syncdata.v`, `crdt.v`, `changeset.v`, `conflict.v`, `snapshot.v`, `delta_interval.v` | `clock/clock.v`, `clock/hlc.v`, `clock/dvv.v`, `merkle/merkle.v` | 13 |
| `.drift/contracts/syncdata-replica.toml` | `syncdata.replica` | `replica/membership.v`, `replica/log.v`, `replica/raft.v`, `replica/sim.v` | `"none"` | 10 |

## Assurance Rules

- Every contract declares explicit `scope.indirect` (`"none"` or explicit file
  array, never `"unknown"`) and binds its complete owning production source
  files (verified by `drift sweep .drift/contracts --root . --json`).
- Error cases record `writes = []` and assert decimal error codes
  (`250000..254999`) plus canonical `base.errors.Code` category names.
- Agents NEVER run `drift approve` on the owner's behalf; only the repository
  owner seals `.drift/config.toml` and `.drift/contracts/syncdata-*.toml`.
- `verified` means every case expectation passed against fresh bridge
  observations; `killed` measures sensitivity to DRIFT contract mutants, not an
  implementation mutation score.

## Case Definitions

Individual case scenarios, inputs, and expected observations live exclusively in
`.drift/contracts/*.toml` and are verified via `make drift-check` and
`make drift-gate`. They are intentionally not duplicated in Markdown to avoid drift.
