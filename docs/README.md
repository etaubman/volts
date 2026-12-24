<a href="../README.md">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="../apps/console/public/brand/volts-horizontal-on-dark.svg">
    <img src="../apps/console/public/brand/volts-horizontal-on-light.svg" width="172" alt="Volts home">
  </picture>
</a>

# Documentation

Start with [your first order](../README.md#run-your-first-order). The example runs a broker on your machine, publishes an order and verifies that the subscriber receives it.

## Build a client

- [Choose an SDK](../README.md#choose-a-client) and [run a complete example](../examples/README.md).
- [Follow a subscription](wire-examples.md) from the initial snapshot through live updates and filter exits.
- [Read the wire protocol](protocol.md) and [check what a publish receipt guarantees](RECEIPT_LEVELS.md).

## Run a broker

- [Explore the Volts Operations Console](console.md) or [start a seeded demo](OPERATOR_RUNBOOK.md).
- [Configure a broker](CONFIG_REFERENCE.md), [secure its listeners](SECURITY_AND_AUTH.md) and [deploy it](operations/deployment.md).
- [Monitor a running instance](operations/metrics.md) and use the [operator runbooks](operations/runbooks.md) to diagnose problems.

## Work on Volts

- [Explore the architecture](architecture/README.md) and [run the qualification checks](operations/qualification.md).
- [Review the standalone layout](decisions/0006-standalone-tree.md) and [find the logos and artwork](brand/README.md).

The [online user guide](https://volts.ethantaubman.com/) includes an interactive message lab. For commands and file paths in this checkout, use the local guides above.
