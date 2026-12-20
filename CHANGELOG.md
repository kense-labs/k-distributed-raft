# Changelog

All notable changes to `k-distributed-raft` follow [SemVer 2.0.0](https://semver.org/) and the K ecosystem versioning policy.

## [0.2.0] - 2026-12-20

### Changed
- Upgraded package toolchain baseline to pure K `>=0.8.5` (`edition = "2026"`).
- Added declarative `tasks` (`fmt`, `check`, `test`, `verify`, `build`, `ci`) in `k.kcl`.
- Re-verified E2E tests, finite-domain oracle, dual-bound TLC 1.7.4 proofs, source mutation counterexample, and consumer `k add` installation.
- Tagged historical `v0.1.0` (`dd3c9ed9f3f1`) and release `v0.2.0` for SemVer version evolution.

## [0.1.0] - 2026-12-12

### Added
- Initial verified pure-K implementation (`dd3c9ed9f3f1`) with E2E test and bounded TLC contract verification.
