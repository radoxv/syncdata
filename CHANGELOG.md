# Changelog

All notable changes to `radoxv/syncdata` are documented in this file.

## [Unreleased]

- Initial `0.1.0` architecture, specifications, public interfaces, and
  owner-approved DRIFT 0.3 behaviour contracts (4 contracts / 37 cases) across
  `syncdata.clock` (`250000..250999`), `syncdata.merkle` (`251000..251999`),
  root `syncdata` (`252000..252999`), and `syncdata.replica`
  (`253000..253999`).

## 0.1.0

- Planned initial release covering causal/hybrid clocks (`syncdata.clock`),
  canonical Merkle trees and incremental change journals (`syncdata.merkle`),
  local-first CRDTs, delta `ChangeSet`s, and provenance-preserving conflict
  resolution (`syncdata`), and Raft consensus with joint membership, snapshots,
  and deterministic `ClusterSim` (`syncdata.replica`).
