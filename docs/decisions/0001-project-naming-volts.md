# ADR 0001: Project naming — Volts

**Status:** Accepted (engineering default)  
**Date:** 2026-12-20

## Context

The requirements specification (`docs/REQUIREMENTS.md`, Draft 1.1) was authored under the working product name **Flux**, including `flux-*` crate names, `flux.json.v1` subprotocol strings, and `flux-xtask` commands.

The repository owner named the product **Volts**.

## Decision

- Use **Volts** as the public product name.
- Use `volts`, `volts-*` crate names, and `volts-xtask` for workspace tooling in this repository.
- Retain the draft’s working name. Treat “Flux” and `flux-*` in the requirements as references to **Volts**. See [ADR 0006](0006-standalone-tree.md) for the standalone revision.
- Wire subprotocol and external compatibility strings remain documented as `flux.json.v1` in `spec/v1/` where they mirror the frozen requirements text; new native identifiers use `volts` prefixes.

## Consequences

- CI and developer commands use `cargo run -p volts-xtask` rather than `flux-xtask`.
- Generated reports use `volts` identifiers for the project and refer to any comparison target as the reference broker.

## Alternatives

- Rename all requirement prose to Volts immediately — deferred to avoid diverging from the committed handoff spec.

## Rollback

Revert crate renames and restore `flux-*` paths if the owner reverses the naming decision.

## Tests

F0 workspace builds and `cargo test --workspace` pass with `volts-*` crate names.