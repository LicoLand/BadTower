# Changelog

All notable changes to BadTower are documented in this file. The format is
based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Native mailbox Station Core (`internal/mailbox`): a Pebble-backed
  per-mailbox store with identity `badtower.station-mailbox.store.v1`,
  permanent subject binding, handle-routed submit, sequence-ordered claim
  replay, settle, durable revocation tombstones, and per-mailbox capacity;
  packets carry no TTL and no lease.
- Mailbox native contract over HTTP as the node's only listener:
  `POST /v1/native/reserve`, `POST /v1/native/submit`, `POST /v1/native/claim`,
  `POST /v1/native/settle`, `GET /v1/native/capacity`,
  `GET /v1/native/version`, `POST /v1/revoke`, and `GET /healthz`.
- `btm1` bearer admission on every `/v1/native/*` call, `btr1` HMAC
  revocation bodies, and fixed opaque `application/octet-stream` request and
  response fields with no text surface or content negotiation.
- Strict process configuration `badtower.station.config.v1` with `dataRoot`
  (default `data/mailbox-v1`), required `stationKeyFile`, optional
  `mailboxCapacityBytes`, and one `transport` block: TCP `listen` with TLS
  material or explicit `allowPlaintext`, or Unix `socketPath`.
- `badtowerctl` for configuration validation, station-key generation, `btm1`
  credential and `btr1` revocation minting, and native contract harness
  commands (`native <version|reserve|submit|claim|settle|capacity>` and
  `revoke`).
- Shared 16-case native-contract conformance suite under
  `internal/conformance` consuming `test/conformance/*.json` synced from the
  BadTower.js mainline.
- Deterministic `badtower.node-package.v1` archives binding
  `badtower.station-mailbox.store.v1`, canonical manifests, detached Ed25519
  signing, and bounded independent verification.
- External Extension Contract v1 with a closed descriptor, minimal scoped
  native client conventions, bounded synthetic harnesses, and a deterministic
  independently signed plugin package.
- Separately built `badtower-licoarc-mailbox` plugin serving exactly
  `licoarc.mailbox.v1`: a WebSocket listener carrying closed
  deterministic-CBOR frames (challenge/hello/ready, send/result,
  deliver/ack/drained) with Ed25519 hello binding and `btm1` upgrade
  admission.
- Go-native branch-flow policy verification and continuous integration,
  including an architecture import firewall that asserts the retired gRPC
  package set stays absent.

### Changed

- Replace the integrated HTTP relay path with the native mailbox contract as
  the sole production communication surface.
- Rebase the native Station implementation onto the mainline mailbox
  contract: `cmd/badtower` listener wiring, `badtower.station.config.v1`,
  `badtowerctl` verbs, and all documentation now target the mailbox HTTP
  surface.
- Complete the production migration to Go and remove the superseded runtime,
  package metadata, tests, verification tools, and integrated compatibility
  surface.

### Fixed

- `OpenStore` validates the `IDENTITY` store marker before Pebble opens:
  retired or unrecognized roots are refused unmodified instead of gaining an
  empty database alongside existing state.
- `Settle` counts each deleted packet row once even when a sequence repeats
  and updates the cached capacity figure only after the batch commits.
- `badtowerctl station-key` without a subcommand returns a usage error
  instead of panicking.
- Unix transport startup refuses non-socket paths and live sockets and
  removes only a verified stale socket; stale-socket cleanup and bind are
  serialized per socket path so concurrent startups cannot unlink each
  other's live listener.
- Store-root initialization is serialized on a lock file inside the root
  and the `IDENTITY` marker is published atomically and durably on the
  target filesystem before Pebble opens, so an interrupted or racing
  startup cannot strand the root and a mounted data root needs no writable
  parent.
- Native storage failures return retryable `503` (mapped to
  `extension.ErrUnavailable`) instead of the stable `403` refusal, so the
  plugin never caches a transient fault as revocation and unsettled
  packets are redelivered after recovery.
- A storage fault Pebble declares fatal — a WAL or manifest write/sync
  failure — is latched instead of terminating the process through
  Pebble's default logger: the faulting request and every later store
  operation report transient storage failure until a supervised restart
  reopens the store.
- The `licoarc.mailbox.v1` WebSocket close path interrupts a write blocked
  on a stalled peer — revocation and supersession always tear the socket
  down — rejects queued writes once closure begins, and drops the
  transport outright when an in-flight frame could not finish cleanly.
  Revocation detection runs on its own station poll, so a delivery write
  blocked on a peer that stopped reading can never hide a revoke.
- The plugin CLI accepts `--station-socket` for unix-mode station
  listeners and rejects unsupported `--station-endpoint` forms before the
  listener opens — query or fragment URLs, and `https` endpoints paired
  with a cleartext unix socket. TCP endpoints keep the default transport,
  preserving proxy support.
- The WebSocket frame parser enforces minimal extended-length encodings
  and validates close payloads — reserved status 1015 and non-UTF-8 close
  reasons included — so malformed frames reach the existing protocol-error
  path.
- The `licoarc.mailbox.v1` plugin reassembles fragmented WebSocket messages,
  answers ping and absorbs pong, and serializes every data and control write;
  it detects revocation while the delivery window is full, caches only
  confirmed revocations, closes on unconfirmed settlement so the packet is
  redelivered, and requires an explicit `--station-endpoint`.

### Removed

- Integrated HTTP relay routes, compile-time transport adapter registry, and
  bbolt store identity `badtower.station-store.v1`.
- Retired data path `data/badtower.db` and all integrated LicoArc-shaped
  configuration, validation, and documentation.
- Superseded queue-lease gRPC native contract `badtower.station.v1` and its
  protobuf surface (`api/`, `gen/`, `internal/stationcore`,
  `internal/nativeapi`), the CI protobuf generation step, and store identity
  `badtower.station-core.store.v2`.
- Candidate Station Cluster realization (`internal/stationcluster`,
  `internal/clusterapi`, `internal/acceptance`), including bounded etcd/raft,
  ReadIndex routing, mTLS peers, and the capacity profile fixtures; a
  mailbox-semantics cluster route is tracked separately.
- Station overview web surface (`web/station-overview`) bound to the removed
  cluster and operator API.
- Exact LicoArc Candidate adapter over HTTP/2/TLS 1.3 with the
  `licoarc.https-transport.v1` carrier, superseded by the
  `licoarc.mailbox.v1` external plugin.
- Bearer-token namespace authentication and separate health and metrics
  listeners; `btm1` scoped credentials now admit `/v1/native/*` calls and
  `/healthz` is served on the contract listener.

### Security

- Reject retired store paths and unknown store identities at configuration
  and open time; unknown store versions fail closed with no import, rename,
  or conversion.
- Enforce `btm1` scoped admission credentials on every `/v1/native/*` call
  and `btr1` HMAC revocation bodies; refuse unknown routes, malformed bodies,
  and cleartext TCP listeners without explicit `allowPlaintext`.
- Require TLS 1.2 or newer on the TCP transport and mode-`0600` on minted
  station key, credential, and revocation files.
- Keep extension and protocol code outside the Core import graph; the
  architecture firewall asserts the retired gRPC and cluster packages stay
  absent.
- Reject non-canonical manifests and signatures, mismatched keys or
  platforms, unsafe or duplicate archive entries, links, special files, size
  violations, content tampering, concatenated streams, and trailing data in
  node packages.

## [0.1.0] - 2026-07-24

Historical pre-native release. Its integrated HTTP relay surface, bbolt store,
and compile-time adapter registry were superseded by the native mailbox
migration recorded under `[Unreleased]`. Do not treat 0.1.0 behavior as
current support or compatibility guidance.
