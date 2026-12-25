# BadTower Product

Within LicoLand's product architecture, BadTower is the **Service Layer**: one
pure, protocol-neutral communication station. Its native communication
capability is the product.

The Station Core contains no external protocol implementation, registry,
loader, or plugin supervisor. It runs without any plugin.

Every endpoint or client treats Station Signals according to its own trust
model. BadTower provides bounded transport behavior without becoming an
endpoint, identity, cryptographic, protocol, topology, governance, execution,
or final-delivery authority.

Current implementation, verification, release, support, and operation facts
are recorded only in [`docs/STATUS.md`](docs/STATUS.md). Repository vocabulary
is defined in [`CONTEXT.md`](CONTEXT.md).

## Native communication

BadTower exposes one versioned **Native Station Contract** with four capability
families:

- reserve a mailbox by binding it to one opaque subject;
- submit an opaque packet using a handle;
- claim a bounded batch of unsettled packets in sequence order; and
- settle packets by sequence number.

The contract also owns bounded health, capacity, and graceful-shutdown
behavior. It carries no external protocol semantics.

Packets have no TTL or lease. Claim can return the same packet until
settlement or revocation. Revocation deletes a mailbox's contents and
permanently prevents reuse.

## Station Core ownership

The Station Core owns only:

- its process lifecycle, explicit configuration, liveness, readiness, graceful
  shutdown, and deterministic package;
- the Native Station Contract and direct native client behavior;
- opaque mailbox identifiers, subject bindings, packet handles, stored
  packets, sequence numbers, and revocation tombstones;
- admission, per-mailbox capacity, packet size, and claim limits; and
- durable storage and service-local failure reporting.

The Core's public and persistent schemas contain no agent, task, tool,
resource, prompt, session, federation, external wire, protocol lifecycle,
endpoint identity, or product-specific field.

## External extension ownership

The external extension surface provides:

- a versioned External Extension Contract that reuses but does not widen the
  Native Station Contract;
- a closed plugin descriptor, scoped native credentials, synthetic harnesses,
  and a minimal SDK;
- deterministic plugin packaging, detached signatures, and bounded
  verification.

It does not add runtime discovery, code loading, protocol registration,
plugin supervision, or arbitrary extension state to the Core.

Each Protocol Compatibility Plugin is an external process with its own
listener, protocol implementation, configuration, optional bounded local
state, resource budget, metrics, tests, artifact, version, release, support,
and operation facts. It maps one exact external protocol contract onto the
fixed Native Station Contract.

The `cordinary.mailbox.v1` plugin maps WebSocket frames to native mailbox
operations. It is a separate candidate process, not part of Core.

## External protocol ownership

BadTower is not any external protocol's authority. Protocol owners retain
their schemas, wire meaning, lifecycle, conformance material, artifacts,
topology, and governance.

A plugin implements its own parser, validator, mapping, and compatibility
tests. Protocol compatibility does not confer authority over that protocol.

## Product boundaries

BadTower does not own:

- endpoint keys, encryption, decryption, plaintext, identity proof, approval,
  replay decisions, local effects, or final endpoint evidence;
- agent identity, task execution, tool execution, resources, prompts,
  sessions, discovery, protocol authorization, or protocol lifecycle inside
  the Station Core;
- endpoint-product-specific routes, fields, accounts, SDKs, or security
  workflows;
- external protocol schemas, policy, publication, topology, or governance;
- cross-plugin translation or shared protocol state;
- multi-station desired state, fleet reconciliation, rollout, rollback, or
  hosted-network operation; or
- application identities, permissions, plugins, services, and effect policy.

## Trust boundary

A Station Signal can guide service-local retry or operation, but cannot prove
peer identity, authenticity, integrity, freshness, replay rejection, user
approval, endpoint receipt, task completion, tool effect, or business
acknowledgement.

The Station Core treats payloads as opaque bytes. A plugin may parse the
minimum external protocol surface it owns but cannot transfer that meaning,
trust, or protected content into Core. Optional external black-box
compatibility verification drives only one public plugin boundary with
synthetic inputs and never becomes a Core, protocol-owner, or sibling-plugin
dependency.

## Deployment boundary

A Station Instance is one independently operated native Core node. It
does not define external protocol topology.

Every deployment remains untrusted from an endpoint's perspective. External
fleet management neither changes nor overrides Station-local semantics.

## Privacy and migration invariants

Observation is bounded, low-cardinality, and privacy-minimal. It must not
expose payloads, ciphertext, endpoint identifiers, protocol content, keys,
credentials, private addresses, machine identity, or raw runtime state.

Migration to the native Station model is complete and one-way. It removes the
current integrated protocol-shaped routes, fields, registry, schemas,
configuration, tests, state discovery, names, and documentation in the same
closure. The current-name state initializes fresh. No compatibility facade,
dual read or write, automatic old-state migration, in-process plugin path, or
alternate native implementation remains.

## License

Repository source uses AGPL-3.0-or-later. See [`LICENSE`](LICENSE).
