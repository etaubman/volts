# ADR 0003: Requirements document retains "Flux" working name

**Status:** Accepted  
**Date:** 2026-12-20

## Context

`docs/REQUIREMENTS.md` is committed verbatim from Draft 1.1 and uses Flux / `flux-*` identifiers throughout.

## Decision

Do not edit the requirements prose in F0. Implement the repository using **Volts** naming (ADR 0001) and map specification references at integration boundaries (`AGENTS.md`, `spec/v1/ops.json` subprotocol field).

## Conflicts

| Spec reference | Repository implementation |
|---|---|
| `flux-types`, `flux-model`, … | `volts-types`, `volts-model`, … |
| `cargo run -p flux-xtask` | `cargo run -p volts-xtask` |
| Product name Flux | Product name Volts |