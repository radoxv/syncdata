# Release Checklist — `radoxv/syncdata`

1. Verify pinned compiler baseline (`.v-version`, `tools/v-commit`), pinned
   runtime dependencies in `.github/workflows/ci.yml` (`v_deps`), and DRIFT
   pins (`tools/drift/cli-version`, `tools/drift/revision`). Run
   `V_C_ERROR_BUG_REPORT_DISABLED=1 make check` and confirm native CI passes on
   both Linux and Windows (`ci / ci-gate`).
2. Confirm explicit owner approval on `.drift/config.toml` and all 4 contracts
   in `.drift/contracts/syncdata-*.toml` (`drift status .drift`), then verify
   `make drift-gate` (and `bash tools/drift/run-drift.sh release` where
   authenticated CLI digest `tools/drift/cli.sha256` is provisioned).
3. Review API compatibility, `v.mod` / `syncdata.v` `pub const version`
   parity, and `CHANGELOG.md`. Confirm documentation honestly states CRDT
   convergence vs global-invariant boundaries, integrity vs cryptographic
   authentication, and Raft ReadIndex vs stale-read semantics.
4. Apply repository hardening (`tools/harden-github-repo.sh --repo
   radoxv/syncdata --ci-check "ci / ci-gate" --topics
   "vlang,library,gc-none,syncdata,crdt,merkle,hlc,replication"
   --discussions`).
5. Run `make package` and verify the archive with `sha256sum -c SHA256SUMS`
   from `.build/dist`, create and push the owner-authorized annotated release
   tag (`vX.Y.Z`), verify the automatic GitHub Release and SLSA provenance
   attestation, and run the [Assertide](https://github.com/rad-ox/assertide)
   closeout verifier (`release-closeout.py`).
