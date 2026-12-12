# DRIFT Governance — Owner Activation (`radoxv/syncdata`)

Pinned upstream source revision: see `tools/drift/revision`. Schema `0.3`;
verify CLI release compatibility against `tools/drift/cli-version`. Bridge and
verifier are MIT; CLI binary license is distinct. The mutation gate requires
the `mutation_attest` capability. The local gate uses the vendored bridge in
`tools/drift/bridges/drift_v/`, integrity-checked via
`tools/drift/bridges/drift_v/PROVENANCE.sha256`.

1. Review `.drift/config.toml` and all 4 draft contracts in
   `.drift/contracts/syncdata-*.toml`, then obtain explicit owner approval via
   `drift approve`. Never run `drift approve` on the owner's behalf.
2. Run `make drift-check` and `make drift-gate`; verify `verified` cases and
   `killed` contract mutants against fresh observations.
3. Read upstream `docs/ci-governance.md` and inspect upstream MIT governance
   templates before activating protected workflows. Keep acceptance evidence
   outside the PR write perimeter.
4. Configure `core@1` and `require_signed_approval = true`, create
   `tools/drift/allowed_signers` from real owner public keys outside `.drift/`,
   owner-seal config and owner-sign contracts (`drift approve ... --ssh-sign
   ... --sig-out .drift/signatures`). Never store private keys in the
   repository.
5. Enforce required checks, independent review, signed changes where
   applicable, no stale approvals, and no self-merge. Never run PR code under
   `pull_request_target` with secrets.
6. Run adversarial regressions: deleted test, weakened assertion, unapproved
   contract modification, missing/forged evidence, and attempted policy
   downgrade. Green is not proof of no defects.

Protect `tools/drift/cli.sha256`, `tools/drift/cli-version`,
`tools/drift/revision`, `tools/v-commit`, `tools/verify_drift.py`,
`tools/test.py`, and all evidence generators in the owner-controlled workflow.
