# Compatibility

This document describes the current native compatibility surface.
Lifecycle and publication status are authoritative in
[`STATUS.md`](STATUS.md).

## Current implementation

- Go 1.26 or newer is the current source implementation boundary.
- The implemented executable entry is `badtower --config <path>` or a binary
  built from `cmd/badtower`.
- The Native Station Contract is the service compatibility surface:
  the mailbox native contract over HTTP (`/v1/native/*`, `btm1` credentials).
  Internal Go packages are not a client SDK contract; use `pkg/extension/v1`
  or `badtowerctl`.

## Native Station Contract

- Routes: `POST /v1/native/reserve`, `POST /v1/native/submit`,
  `POST /v1/native/claim`, `POST /v1/native/settle`,
  `GET /v1/native/capacity`, `GET /v1/native/version`, `POST /v1/revoke`,
  and `GET /healthz`.
- Admission: `Authorization: Bearer btm1.<…>` credentials on every
  `/v1/native/*` call; `/v1/revoke` accepts a `btr1` HMAC body;
  `/healthz` is unauthenticated liveness.
- Request and response bodies are fixed opaque binary fields
  (`application/octet-stream`); there is no text surface and no content
  negotiation.
- Transport: TLS on TCP, or Unix socket mode; a cleartext TCP listener
  requires explicit `allowPlaintext` configuration. Stale-socket cleanup and
  bind are serialized on a `<socketPath>.lock` sibling lock file so racing
  startups cannot unlink each other's live listener.
- Unknown routes or malformed bodies are refused at the HTTP surface.
- `403` is a stable refusal of the mailbox itself — unbound, revoked, or a
  closed bind window. `503` reports transient storage failure, is safe to
  retry, and decides nothing durable.
- `GET /v1/native/version` reports the contract compatibility identifier;
  additive compatible behavior advances revision, semantic change requires a
  new major.
- The contract carries only fixed protocol-neutral transport fields. Arbitrary
  protocol metadata cannot enter Core APIs or persistent state.

## Configuration

- Process configuration schema: `badtower.station.config.v1`.
- Configuration contains `dataRoot` (default `data/mailbox-v1`), the required
  `stationKeyFile`, the optional `mailboxCapacityBytes` ceiling, and one
  `transport` block (`tcp` with `listen` plus TLS material or explicit
  `allowPlaintext`, or `unix` with `socketPath`).
- Retired paths and store identities (`data/badtower.db`,
  `badtower.station-store.v1`) are rejected; BadTower initializes only current
  native state.

## Storage

- Store identity: `badtower.station-mailbox.store.v1`, recorded in the root's
  `IDENTITY` marker file before Pebble opens. First-time initialization is
  serialized on a `<dataRoot>/.init-lock` file inside the root — a mounted
  data root needs no writable parent — and publishes the marker atomically
  (write–fsync–rename on the target filesystem, then a directory fsync), so
  a racing or interrupted startup never leaves a partial marker that
  strands the root; leftover init artifacts are reclaimed on the next open.
- Engine: Pebble v2.1.5 at the configured data root with one exclusive lock.
- A storage fault Pebble declares fatal — a WAL or manifest write/sync
  failure — is latched: the faulting request and every later operation
  report transient storage failure until a supervised restart reopens the
  store. The client always receives a retryable answer; nothing durable is
  decided by it.
- Unknown store version fails closed; BadTower does not guess, import, rename,
  or convert retired state.

## Standard node package

- `badtower.node-package.v1` is the closed package-manifest identifier.
- The package target is one explicit lowercase `GOOS-GOARCH` value. Its
  presence in a manifest does not declare a supported platform matrix.
- The deterministic `tar+gzip` archive contains only `bin/badtower` and
  `LICENSE`; their paths, modes, byte counts, and SHA-256 digests are bound by
  the signed canonical manifest.
- `stationStoreFormat` records `badtower.station-mailbox.store.v1`. It is not a
  downgrade, cross-version migration, or rollback guarantee.
- Signatures use detached Ed25519 verification with an explicit public-key
  identifier. Private key handling and publication authorization remain
  outside the package format.
- A locally verified package is not a source tag, package publication,
  support declaration, or hosted deployment.

## External Extension Contract candidate

- Descriptor schema: `badtower.extension-descriptor.v1`.
- Contract range: exactly `1.0.0` for this candidate.
- Package schema: `badtower.external-plugin-package.v1`.
- The descriptor, SDK conventions, harness, package, and every plugin remain
  external to Core and are not part of the mailbox native contract
  compatibility.

## LicoArc mailbox plugin candidate

The separately built `badtower-licoarc-mailbox` process serves exactly
`licoarc.mailbox.v1`: a WebSocket listener requiring the `licoarc.mailbox.v1`
subprotocol and a verified `btm1` upgrade credential, carrying closed
deterministic-CBOR frames (challenge/hello/ready, send/result,
deliver/ack/drained) with Ed25519 hello binding. It forwards the caller's own
credential on every native contract call and holds only the station key for
credential verification. It accepts no alternate line, translation, or
downgrade. This implemented source boundary is not production-admitted,
published, supported, or operated while Native Excellence remains open.

A2A, ACP, and MCP remain unimplemented optional plans.

## Versioning

The package follows semantic versioning; see
[CHANGELOG.md](../CHANGELOG.md). Version metadata does not prove a source tag,
package publication, container publication, or hosted operation.
