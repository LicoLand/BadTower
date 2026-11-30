# BadTower Status

This document is the authority for current BadTower status. English is
normative. Product goals and boundaries are defined in
[`PRODUCT.md`](../PRODUCT.md); vocabulary is defined in
[`CONTEXT.md`](../CONTEXT.md).

Intent, implementation, verification, release, support, and operation are
reported independently.

## Intent

| Scope | Status | Meaning |
| --- | --- | --- |
| Product shape | approved goal | BadTower is one pure protocol-neutral communication Station whose native capability is the product |
| Maintenance | periodic updates | `BadTower.js` is the actively maintained BadTower implementation; this Go implementation follows it through periodic updates and is not the maintenance mainline |
| Native Station Contract | approved goal | Direct Reserve, Submit, Claim, Settle, health, capacity, and shutdown behavior works with no protocol plugin |
| Station Instance | mandatory first deployment | Complete one independently startable, durable, recoverable, packaged, observable, and performant native single-node Station |
| Station Cluster | approved second deployment | Extend the accepted native contract to multiple replaceable members only after complete standalone closure |
| Native excellence gate | mandatory prerequisite | Station Core, Station Instance, and Station Cluster correctness, performance, recovery, and complete migration precede extension implementation |
| External Extension Contract | approved third stage | Separately packaged descriptor, scoped native access, harnesses, and minimal SDK; no in-process loader, registry, or supervisor |
| Protocol compatibility | approved optional stage | Each explicitly selected line is an independent external process, absent by default and never a Core feature |
| Endpoint trust | out of scope | BadTower owns no endpoint identity, key, plaintext, approval, replay, authenticity, final receipt, or effect decision |
| Hosted network | out of scope | Operation of a named public service or network is separate from this source repository |

## Implementation

| Capability | Status | Current source boundary |
| --- | --- | --- |
| Native single-node service | implemented in source (candidate) | `cmd/badtower` serves the mailbox native contract (`internal/mailbox` HTTP surface: reserve/submit/claim/settle/capacity/version, /v1/revoke, /healthz) over TCP+TLS or unix from strict `badtower.station.config.v1` config only |
| Station Core | implemented in source (candidate) | `internal/mailbox` owns the Pebble-backed per-mailbox store: permanent subject binding, handle-routed submit, sequence-ordered claim replay, settle, durable revocation tombstones, and per-mailbox capacity; no TTL and no lease |
| Native API surface | implemented in source (candidate) | `internal/mailbox` maps the native HTTP contract, `btm1` admission credentials, `btr1` revocation bodies, and health |
| Native control CLI | implemented in source (candidate) | `cmd/badtowerctl` provides check-config, station-key generation, `btm1` credential/`btr1` revocation minting, and native HTTP harness commands |
| Signed standard node package | implemented in source | `internal/nodepackage` binds `badtower.station-mailbox.store.v1` and verifies deterministic archives |
| Integrated HTTP relay path | removed | No `internal/httpapi`, `internal/profile`, or `internal/station` packages remain |
| Station Instance acceptance | implemented in source (candidate) | The shared 16-case native-contract conformance suite lives under `internal/conformance` consuming `test/conformance/*.json` synced from BadTower.js; broader lifecycle evidence remains a separate verification fact |
| Station Cluster | roadmap | The queue-lease-era cluster realization was removed with the superseded gRPC contract; a mailbox-semantics rebuild is decided on the Kanban board and remains unimplemented behind the complete Instance gate |
| Native Excellence Gate | not accepted | Repository regression passes, but the required Station Instance `-race` capacity profile and the formal Instance load and soak evidence are not closed; the Cluster stage has no current realization |
| External Extension Contract | implemented as quarantined candidate source | Closed descriptor schema, minimal native client surface, bounded synthetic harnesses, independent deterministic package, detached signature, and digest-bound descriptor generation exist outside Core; production admission waits for Native Excellence |
| LicoArc mailbox plugin | implemented as quarantined candidate source | `plugins/licoarc-mailbox` is a separate process serving `licoarc.mailbox.v1`: a WebSocket listener carrying closed deterministic-CBOR frames (challenge/hello/ready, send/result, deliver/ack/drained) with Ed25519 hello binding, one active ready socket per mailbox, a bounded send window, and dedicated revoked/mismatch/supersession close behavior; it is not production-admitted while Native Excellence remains open |
| A2A plugin | deferred; not implemented | No A2A listener, mapping, state, artifact, process, test, or support path exists |
| ACP plugin | deferred; not implemented | No independently admitted ACP listener, mapping, state, artifact, process, test, or support path exists |
| MCP plugin | deferred; not implemented | No MCP listener, mapping, state, artifact, process, test, or support path exists |
| Endpoint-product adapter | rejected | No endpoint-specific account, identity, key, security, or product route belongs in BadTower |
| Cross-protocol translation | rejected | No implicit translation or shared protocol state belongs in Core or between plugins |

Implementation in source does not establish verification, release, support, or
operation.

## Verification

- The shared 16-case native-contract conformance suite under
  `internal/conformance` consumes `test/conformance/*.json` synced from
  BadTower.js and passes.
- Focused tests verify the mailbox store's binding, routing, replay,
  settlement, revocation, and capacity behavior; the `cmd/badtower` listener
  serves the full native contract end to end; and the architecture import
  firewall asserts the retired package set stays absent.
- Focused extension tests verify closed descriptors, request/concurrency queue
  budgets, direct-native non-interference, deterministic package creation,
  detached Ed25519 verification, and tamper rejection.
- Focused LicoArc mailbox plugin tests verify the `licoarc.mailbox.v1`
  upgrade gate, the deterministic-CBOR frame grammar and its rejections, the
  Ed25519 hello binding, the outcome/failure-class mapping, the bounded send
  window, redelivery, and the close-code vocabulary.
- The repository build, ordinary race suite, and vet suite pass. The exact
  Station Instance load gate and the formal Instance load and soak runs are
  not recorded as accepted. Consequently Native Excellence and downstream
  production admission remain open.
- These tests are BadTower implementation evidence only. They do not verify,
  publish, support, or operate LicoArc itself.

## Release

| Channel | Status |
| --- | --- |
| Source tag | not claimed |
| Binary or package publication | not claimed |
| Container publication | not claimed |
| Hosted deployment | not claimed |

The signed standard node package is an implemented and locally verified
candidate for the planned `0.2.0` line. No public package, source tag, release
signature, or governed channel publication is claimed.

## Support

- The mailbox native contract over HTTP (`/v1/native/*`) is implemented in
  source as a candidate only. It has no current publication, compatibility, or
  hosted support claim.
- The integrated HTTP relay path and its wire identifiers are removed and
  unsupported.
- Station Core, completed Station Instance, Station Cluster, External
  Extension Contract, and every protocol plugin have no current support claim.
- A protocol release elsewhere never promotes BadTower support automatically.

## Operation

No named hosted BadTower Station, Station Cluster, extension service, protocol
plugin, or official network is claimed operating. Source, DNS, static-site
content, or a successful local process start does not establish hosted
operation.
