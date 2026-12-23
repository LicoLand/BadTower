# BadTower Documentation

Updated: 2026-09-25

BadTower is the Service Layer: one pure protocol-neutral communication
Station. The Station Core directly implements the Native Station Contract and
runs without a protocol plugin. External protocol adapters are separate
processes that use the same native contract as direct clients.

## Formal documents

- [Product overview](../PRODUCT.md): capabilities and boundaries.
- [Domain language](../CONTEXT.md) — canonical Station, native-contract, and
  external-plugin vocabulary.
- [Current status](STATUS.md) — intent, implementation, verification, release,
  support, and operation.
- [Architecture](architecture/ARCHITECTURE.md): native Station model,
  extension firewall, current components, and migration.
- [Runbook](RUNBOOK.md) — current verification and service-local operation.
- [Compatibility](COMPATIBILITY.md) — native contract, configuration, and store
  compatibility surface.
- [Entity configuration layout](ENTITY-CONFIG-LAYOUT.md) — complete
  `badtower.station.config.v1` configuration surface.
- [Standard node package](functionality/NODE-PACKAGE.md) — deterministic
  packaging, detached signature, bounded verification, and receipt behavior.
- [External Extension Contract](functionality/EXTERNAL-EXTENSION-CONTRACT.md) —
  closed descriptor, scoped native access, budgets, and process firewall.
- [External plugin package](functionality/EXTERNAL-PLUGIN-PACKAGE.md) —
  deterministic descriptor/binary archive and detached verification.
- [Examples](examples/README.md) — synthetic native HTTP station and `badtowerctl`
  walkthrough.
- [Architecture decision records](adrs/README.md) — ADR index and rules.
