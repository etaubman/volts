# ADR 0002: Project license (unresolved)

**Status:** Proposed — awaiting owner decision  
**Date:** 2026-12-20

## Context

`README.md` and Section 2 of `docs/REQUIREMENTS.md` propose **Apache-2.0** for original code. The owner has not ratified a license. No `LICENSE` file is present in the repository.

## Decision (pending)

Engineering proceeds without publishing packages or granting a license on the owner's behalf. Dependency licenses are inventoried in CI (see `volts-xtask licenses`).

## Owner action required

- Choose project license (Apache-2.0 proposed).
- Add `LICENSE` and update `Cargo.toml` `license` fields when decided.

## Consequences

Until decided, crates declare `license = "UNLICENSED"` in the workspace manifest.