# ADR 0006 — Standalone Volts checkout

## Source

The base of the standalone update is an earlier internal Volts tree. The import preserves the existing Volts repository history.

## Standalone changes

- Treat this directory as the workspace root. The broker seeds its own demo data. External desktop and agent services are optional integrations.
- Keep the [agent state test vectors](../../fixtures/agent-sow-v2) beside the other fixtures. The seven valid examples and one invalid schema case come from the same earlier internal revision.
- Use `volts-broker` as the default executable for the broker package and retain the `voltsd` alias. The CLI uses ports 9000 and 9100 even with `--demo`. Specify different addresses explicitly.
- Keep the [protocol reference](../protocol.md) and [wire examples](../wire-examples.md) in files with distinct names so case-insensitive filesystems can check out both.
- Build clients from the checkout. The [SDK checks](../../scripts/test-sdks.sh) exercise live sessions separately from the release fixture checks. See [ADR 0002](0002-mit-license.md) for the project license and distribution requirements.

## Reference terminology

The standalone edition of [Draft 1.1](../REQUIREMENTS.md) uses a generic reference broker for comparative qualification. This updates the F0 verbatim handoff recorded in [ADR 0003](0003-requirements-flux-alias.md). The release gates, measurement rules, and working name Flux remain in place. The [coverage matrix](../COVERAGE-MATRIX.md) distinguishes results from the native oracle and from an independent broker.
