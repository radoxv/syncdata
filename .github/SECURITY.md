# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Do not disclose vulnerabilities in public issues, discussions, or pull requests.
Use one of these private channels:

1. [GitHub Private Vulnerability Reporting](https://github.com/radoxv/syncdata/security/advisories/new).
2. Email `275622300+rad-ox@users.noreply.github.com` with `[SECURITY] syncdata` in the subject.

Include the affected version, OS and architecture, V version (`v version`),
a minimal reproduction, and the impact and conditions needed to trigger it.
Sanitize logs, snapshots, traces, and payloads before sharing.

## Security Model and Verification

- **Minimal acyclic dependencies.** `syncdata`, `syncdata.clock`,
  `syncdata.merkle`, and `syncdata.replica` import exclusively allow-listed
  Phase-07 upstream modules (`base`, `memory`, `kernels`, `codec`,
  `collections`, `storage`, `state`, `inspect`, `security`, `simulation`) and
  perform zero hidden network I/O or background threads in production, enforced
  by `python3 tools/check_imports.py`.
- **Fail-closed policies and bounded inputs.** Zero values (`Struct{}`,
  `.unset`), zero replica/node IDs, excessive clock skew, expired incremental
  cursors, schema/domain mismatches, corrupt binary encodings, forged Merkle
  proofs, committed-log truncation attempts, overlapping joint membership
  changes, and oversized inputs fail closed without partial state mutation.
- **Integrity vs cryptographic authentication.** SHA-256 Merkle digests,
  snapshot digests, and CRC32C journal frames detect accidental corruption,
  divergence, and proof tampering; they are **not** keyed MACs or digital
  signatures and do not authenticate untrusted peers without external
  transport/signature authentication.
- **Convergence vs global invariants.** CRDT state/delta merge in `syncdata`
  guarantees eventual convergence (SEC) only; global invariants and
  linearizability require explicit coordination through `syncdata.replica`
  (Raft quorum + ReadIndex).
- **Manual-memory and concurrency safety.** `make lsan` runs all test suites
  and examples under `-gc none` with ASan, LSan, and UBSan (`0` leaks);
  `make tsan` runs concurrent test suites under ThreadSanitizer (`0` races);
  `vlint` enforces [`vlint.toml`](../vlint.toml).
- **Offline verification.** The Makefile exports
  `V_C_ERROR_BUG_REPORT_DISABLED=1` so V compiler checks never upload compile
  snippets. `make bridge-provenance` verifies the vendored DRIFT V bridge
  against `tools/drift/bridges/drift_v/PROVENANCE.sha256`.

See the [release checklist](../docs/release.md) and
[governance guide](../docs/governance.md) for repository controls.
