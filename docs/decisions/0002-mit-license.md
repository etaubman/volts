# ADR 0002 — MIT License

Accepted on 24 December 2026.

## Decision

The owner chose the [MIT License](../../LICENSE) for Volts, including its SDKs, examples and documentation. This resolves the open question from 20 December and replaces the draft proposal to use Apache-2.0.

## Distribution

- Include the copyright and permission notice with copies or substantial portions of the software.
- Keep the [font notices](../brand/README.md) with the typefaces. Third-party dependencies retain their own licenses.
- Keep package publication and repository visibility as separate release decisions.

## Verification

Run `cargo run --locked -p volts-xtask -- licenses` from the repository root. It checks the workspace declaration and compares the notices shipped with the TypeScript client, Python client and static guide to the root file. The V01 check and release bundle run the same verification. Dependency license review remains a separate task.
