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
| Product shape | single node | BadTower provides opaque mailbox transport without a protocol plugin |
| Native Station Contract | protocol-neutral | Direct Reserve, Submit, Claim, Settle, health, capacity, and shutdown behavior |
| Protocol compatibility | external only | The separately packaged plugin uses the native contract and does not run inside Core |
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
| Station Instance acceptance | partial | The native HTTP conformance suite covers the mailbox contract, not capacity or recovery under load |
| Station Cluster | removed | The service supports single-node operation only |
| External Extension Contract | candidate, not production-admitted | Closed descriptor schema, minimal native client surface, bounded synthetic harnesses, independent deterministic package, detached signature, and digest-bound descriptor generation exist outside Core |
| Cordinary mailbox plugin | candidate, not production-admitted | `plugins/licoarc-mailbox` serves `licoarc.mailbox.v1` in a separate process: a WebSocket listener carrying closed deterministic-CBOR frames (challenge/hello/ready, send/result, deliver/ack/drained) with Ed25519 hello binding, one active ready socket per mailbox, a bounded send window, and dedicated revoked/mismatch/supersession close behavior |
| Endpoint-product adapter | rejected | No endpoint-specific account, identity, key, security, or product route belongs in BadTower |
| Cross-protocol translation | rejected | No implicit translation or shared protocol state belongs in Core or between plugins |

Implementation in source does not establish verification, release, support, or
operation.

## Verification

- `internal/conformance` runs 16 native HTTP contract cases from
  `test/conformance/*.json` against the mailbox service.
- Focused tests verify the mailbox store's binding, routing, replay,
  settlement, revocation, and capacity behavior; the `cmd/badtower` listener
  serves the full native contract end to end; and the architecture import
  firewall asserts the retired package set stays absent.
- Focused extension tests verify closed descriptors, request/concurrency queue
  budgets, direct-native non-interference, deterministic package creation,
  detached Ed25519 verification, and tamper rejection.
- Focused Cordinary (formerly LicoArc) mailbox plugin tests verify the `licoarc.mailbox.v1`
  upgrade gate, the deterministic-CBOR frame grammar and its rejections, the
  Ed25519 hello binding, the outcome/failure-class mapping, the bounded send
  window, redelivery, and the close-code vocabulary.
- The repository build, ordinary race suite, and vet suite pass. These
  checks do not establish capacity, recovery under load, or soak performance.
- Plugin tests verify the adapter, not the external protocol itself.

## Release

| Channel | Status |
| --- | --- |
| Source tag | not claimed |
| Binary or package publication | not claimed |
| Container publication | not claimed |
| Hosted deployment | not claimed |

The signed standard node package is implemented and locally verified.
No public package, source tag, release signature, or governed channel
publication is claimed.

## Support

- The mailbox native contract over HTTP (`/v1/native/*`) is implemented in
  source as a candidate only. It has no current publication, compatibility, or
  hosted support claim.
- The integrated HTTP relay path and its wire identifiers are removed and
  unsupported.
- No support is claimed for the Station, the External Extension Contract,
  or the mailbox plugin.

## Operation

No named hosted BadTower Station, Station Cluster, extension service, protocol
plugin, or official network is claimed operating. Source, DNS, static-site
content, or a successful local process start does not establish hosted
operation.
