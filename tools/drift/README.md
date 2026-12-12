# DRIFT Bridge & Runner Notes (`radoxv/syncdata`)

- Contracts live under `.drift/contracts/syncdata-*.toml` using profile `.drift/profiles/syncdata-api@1.toml`.
- Vendored V test bridge lives under `tools/drift/bridges/drift_v/` and is verified by `make bridge-provenance` (`sha256sum -c --quiet tools/drift/bridges/drift_v/PROVENANCE.sha256`).
- Pinned DRIFT CLI version lives in `tools/drift/cli-version`; reference source revision lives in `tools/drift/revision`.
- Bridge tests live under `tools/drift/tests/` and execute under `-W -gc none` against fresh resolved contract views and contract mutants.
- Never self-approve contracts or fabricate evidence. Only the repository owner seals `.drift/config.toml` and `.drift/contracts/syncdata-*.toml` via `drift approve`.
