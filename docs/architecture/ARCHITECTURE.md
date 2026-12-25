# BadTower Architecture

## Station and plugin processes

BadTower is a pure protocol-neutral communication Station. Native clients use
the native contract directly. Protocol compatibility runs in a separate
process and never enters the Core process.

```mermaid
flowchart LR
    N["Direct native client"]
    P1["Optional external protocol plugin"]
    C["BadTower Station Core<br/>Native Station Contract"]
    S["Bounded opaque state<br/>scheduling · pressure · recovery"]

    N --> C
    P1 --> C
    C --> S
```

The plugin arrow denotes native HTTP requests, not a Core import.
The `cordinary.mailbox.v1` adapter is a separately packaged candidate,
not admitted for production. Native communication requires no plugin.

## Domain model

| Boundary | Responsibility | Isolation rule |
| --- | --- | --- |
| Station Core | Native contract, opaque transport, state, admission, scheduling, pressure, health, package, recovery, and deployment semantics | Contains no external protocol type, registry, loader, supervisor, or plugin lifecycle |
| Native Station Contract | Reserve, Submit, Claim, Settle, health, capacity, and graceful shutdown | Directly usable; fixed protocol-neutral fields only |
| Station Instance | One independently operable Core node | Runs without a plugin |
| External Extension Contract | Descriptor, scoped native access, harnesses, and minimal SDK | Separately packaged; reuses but does not widen the native contract |
| Protocol Compatibility Plugin | External process implementing one exact external protocol contract | Own listener, code, state, limits, artifact, lifecycle, support, and operation; absent by default |

## Native communication flow

```text
Reserve a mailbox for an opaque subject
        ↓
Submit an opaque packet using a handle
        ↓
Claim a bounded batch in sequence order
        ↓
Settle by sequence number
```

The first successful Reserve binds the mailbox permanently. The bind
deadline does not expire an existing binding. Claim replays unsettled
packets without a lease or TTL. Settle deletes the specified packets;
repeating a sequence frees storage only once. Revoke removes
the mailbox contents and leaves a durable tombstone.

The native contract deliberately does not model agents, tasks, tools,
resources, prompts, sessions, federation members, external protocol versions,
endpoint identities, cryptographic state, or business acknowledgements.

## Station Instance boundary

One process opens the Pebble store under an exclusive lock. It checks the
store identity before opening the database and refuses unrecognized state.
The native HTTP listener serves the mailbox contract and liveness checks.

Submit rejects a revoked sender or an unavailable destination. If a packet
would exceed the mailbox capacity, the store refuses it without removing
older packets. Claim reads the oldest unsettled packets first, skipping
sequences the caller excludes. See [Compatibility](../COMPATIBILITY.md)
for the storage fault and restart behavior.

Core APIs and stored packets carry fixed fields, not arbitrary protocol
metadata. Operational evidence must exclude payloads, credentials,
endpoint identifiers, machine identity, and raw runtime state.

## External extension boundary

External processes access the Station through the native contract.

The Core never:

- scans for or loads plugin code;
- hosts an in-process extension API;
- registers external protocol names or lifecycle;
- supervises plugin processes;
- stores plugin-specific state;
- inspects plugin descriptors at runtime to change behavior; or
- changes release or support state because a plugin changes.

A deployment supervisor starts and observes each plugin. The plugin connects
as an ordinary scoped native caller. Killing, disabling, saturating, upgrading,
rolling back, or retiring it leaves direct native service and other plugins
unchanged.

## Protocol plugin boundary

The `cordinary.mailbox.v1` plugin owns its listener, WebSocket sessions,
deterministic-CBOR frame grammar, Ed25519 hello binding, and send window.
It verifies the upgrade credential with the station key and forwards the
caller's own credential on native requests. Core does not implement the
external protocol or interpret the packet body.

If a protocol feature cannot map safely to the fixed native contract, the
plugin owns the missing behavior or rejects support. It cannot make Core
protocol-aware.

## Current source components

| Component | Current responsibility |
| --- | --- |
| `cmd/badtower` | Loads strict `badtower.station.config.v1` configuration, opens the mailbox store, serves the native HTTP contract and `/healthz`, and shuts down |
| `cmd/badtowerctl` | Configuration validation, station key and credential minting, and native HTTP harness commands |
| `internal/mailbox` | Pebble mailbox store and native HTTP contract: `btm1` admission, `btr1` revocation, reserve/submit/claim/settle/capacity/version |
| `internal/nodepackage` and `cmd/badtower-package` | Deterministic package, strict manifest, detached signature, bounded verification, and privacy-safe receipt |
| `contracts/extension/v1`, `pkg/extension/v1`, and `tools/extension-harness` | External-only closed descriptor, minimal scoped client conventions, resource budgets, and synthetic isolation harness |
| `internal/pluginpackage` and `cmd/badtower-plugin-package` | External package descriptor generation, deterministic archive, detached signature, bounded verification, and privacy-safe receipt |
| `plugins/cordinary-mailbox` | Separate `cordinary.mailbox.v1` process: WebSocket listener, deterministic-CBOR frames, Ed25519 hello binding, and tests; absent from the Core dependency graph |

## Native migration

The native mailbox contract replaced the integrated path:

- introduced the canonical native entities and contract;
- moved no protocol semantics into them;
- initialized fresh current-name state;
- removed the integrated validator, profile selection, protocol fields,
  routes, registry, state names, configuration, fixtures, tests, and docs from
  Core; and
- retained no alias, compatibility facade, dual route, dual schema, dual read or
  write, old-state discovery, or fallback.

## Current failure model

The native candidate fails closed on invalid configuration, missing station
key material, unknown store identity, credential verification failure,
malformed admission bodies, unbound or revoked mailboxes, per-mailbox
capacity exhaustion, and transport misuse. Submit failures map to the closed
outcome and reason vocabulary defined by the native contract.

Current implementation, verification, release, support, and operation remain
authoritative only in [`../STATUS.md`](../STATUS.md).
