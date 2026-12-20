# ADR 0001: Project naming — Volts

**Status:** Accepted (engineering default)  
**Date:** 2026-12-20

## Context

The requirements specification (`docs/REQUIREMENTS.md`, Draft 1.1) was authored under the working product name **Flux**, including `flux-*` crate names, `flux.json.v1` subprotocol strings, and `flux-xtask` commands.

The repository owner named the product **Volts**.

## Decision

- Use **Volts** as the public product name.
- Use `volts`, `volts-*` crate names, and `volts-xtask` for workspace tooling in this repository.
- Preserve the requirements document verbatim; treat every occurrence of "Flux" / `flux-*` in that document as referring to **Volts** until a separate documentation revision is ratified.
- Wire subprotocol and external compatibility strings remain documented as `flux.json.v1` in `spec/v1/` where they mirror the frozen requirements text; new native identifiers use `volts` prefixes.

## Consequences

- CI and developer commands use `cargo run -p volts-xtask` rather than `flux-xtask`.
- Parity and schema paths use `volts` branding in generated reports while linking to unchanged reference broker reference material.

## Alternatives

- Rename all requirement prose to Volts immediately — deferred to avoid diverging from the committed handoff spec.

## Rollback

Revert crate renames and restore `flux-*` paths if the owner reverses the naming decision.

## Tests

F0 workspace builds and `cargo test --workspace` pass with `volts-*` crate names.