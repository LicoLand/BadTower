# BadTower Runbook

BadTower ships as a Go native Station service with a local Pebble store.
This runbook covers routine verification and service-local operation.

## Prerequisites

- Go 1.26 or newer, as declared in `go.mod`.
- A clean checkout of the repository.
- One strict `badtower.station.config.v1` file with a station key file and one
  transport listener.

## Routine verification

Run the final repository closure after targeted package tests:

```sh
go test -race ./...
go vet ./...
go build ./...
```

Format checks must also produce no paths:

```sh
test -z "$(gofmt -l .)"
```

## Configuration validation

Validate configuration before starting the service:

```sh
badtowerctl check-config --config /path/to/badtower.station.config.v1.json
```

Configuration is explicit, bounded, and fail closed. Unknown fields, retired
data roots, missing station key material, and invalid transport shapes stop
startup instead of being coerced.

Generate the station key (mode `0600` output of 64 lowercase hex):

```sh
badtowerctl station-key generate --output /path/to/station-key.hex
```

Point `stationKeyFile` at it in the configuration file, then mint caller
credentials for each mailbox id:

```sh
badtowerctl credential mint \
  --key-file /path/to/station-key.hex \
  --mailbox-id <32 lowercase hex> \
  --not-after <unix seconds> \
  --output /path/to/credential.txt
```

Credentials are never accepted from argv or environment variables.

## Starting the service

```sh
badtower --config /path/to/badtower.station.config.v1.json
```

For Unix transport on Linux or macOS, run the Station and CLI as the same
account. Create a private directory with `install -d -m 0700 "$HOME/.badtower/run"`.
Set `transport.socketPath` to the absolute path of `badtower.sock` inside that
directory (the JSON configuration does not expand shell variables). The CLI
checks the connected peer's OS identity before sending credentials or revocation
material. Use TLS transport when the Station runs under a different account.

The default configuration uses loopback listeners and Unix socket transport to
prevent accidental public exposure. Production operators must provide their
own TLS certificates, access controls, process supervision, backups, and
resource isolation. The data root holds service-local opaque transport state,
not end-to-end delivery evidence.

## Native client operations

Use `badtowerctl native` against the configured native HTTP transport with a
mode-`0600` credential file:

```sh
badtowerctl native reserve \
  --endpoint http://localhost --socket "$HOME/.badtower/run/badtower.sock" \
  --credential-file /path/to/credential.txt \
  --subject <64 lowercase hex>

badtowerctl native submit \
  --endpoint http://localhost --socket "$HOME/.badtower/run/badtower.sock" \
  --credential-file /path/to/credential.txt \
  --handle <64 lowercase hex: mailbox id ‖ tag> \
  --packet-file /path/to/packet.bin

badtowerctl native claim \
  --endpoint http://localhost --socket "$HOME/.badtower/run/badtower.sock" \
  --credential-file /path/to/credential.txt \
  --limit 16 --sequences 1,2

badtowerctl native settle \
  --endpoint http://localhost --socket "$HOME/.badtower/run/badtower.sock" \
  --credential-file /path/to/credential.txt \
  --sequences 3,4

badtowerctl native capacity \
  --endpoint http://localhost --socket "$HOME/.badtower/run/badtower.sock" \
  --credential-file /path/to/credential.txt

badtowerctl native version \
  --endpoint http://localhost --socket "$HOME/.badtower/run/badtower.sock" \
  --credential-file /path/to/credential.txt
```

Use `--ca-file` instead of `--socket` for a TCP listener with a private CA.
Revoke a mailbox through the operator surface:

```sh
badtowerctl revoke \
  --endpoint http://localhost --socket "$HOME/.badtower/run/badtower.sock" \
  --key-file /path/to/station-key.hex \
  --mailbox-id <32 lowercase hex>
```

All subject, handle, and mailbox identifiers must match the fixed hex shapes
enforced by the contract.

## Standard node package verification

The package command has three separate operations:

```sh
go run ./cmd/badtower-package create --help
go run ./cmd/badtower-package sign --help
go run ./cmd/badtower-package verify --help
```

Creation requires an already built BadTower binary, the repository license,
an explicit SemVer, and one explicit `GOOS-GOARCH` target. Signing accepts
only an unencrypted PKCS#8 Ed25519 private key. Verification accepts only the
matching PKIX public key and checks the signature before inspecting the
archive.

Never commit a signing key or include one in an archive, manifest, receipt,
log, fixture, or support report. A successful local verification receipt is
limited to public digest and verification metadata and does not establish
publication.

## Health and shutdown

`/healthz` probes the configured native listener. `SIGINT` and `SIGTERM`
trigger a bounded graceful shutdown: the HTTP surface stops accepting and the
mailbox store closes durably. A latched fatal storage fault stops the process
the same way with a non-zero status: the in-flight request finishes, the
process exits, and an exit-based supervisor restarts it onto a reopened
store.

## External extension candidate verification

External tooling is never required to start or use `badtower`:

```sh
go test -race ./pkg/extension/v1 ./internal/pluginpackage ./tools/extension-harness/...
go run ./cmd/badtower-plugin-package descriptor --help
go run ./cmd/badtower-plugin-package create --help
go run ./cmd/badtower-plugin-package sign --help
go run ./cmd/badtower-plugin-package verify --help
```

Build an exact plugin binary first, then generate its descriptor from that
binary so the SHA-256 field cannot become stale. Keep config, credentials,
signing keys, state roots, runtime data, and protocol corpora outside the
descriptor and archive. A successful local receipt is not publication.

## Cordinary mailbox plugin

The Cordinary (formerly LicoArc) mailbox plugin runs in a separate process and is not admitted for production.
Focused verification is:

```sh
go test -race ./plugins/licoarc-mailbox/...
go build -trimpath ./plugins/licoarc-mailbox/cmd/badtower-licoarc-mailbox
```

It runs with four flags: `--station-endpoint` (required; an absolute
`http://` or `https://` native contract base URL matching the station's
configured listener — there is no default, and a query or fragment is
refused because the native route is appended to the URL), `--station-socket`
(optional; the unix socket path of a `unix`-mode station listener — pair it
with an `http://localhost`-style endpoint; the unix listener speaks
cleartext HTTP only, so `https` endpoints are refused with it),
`--station-key-file` (the same mode-`0600` station key the station
verifies), and `--listen` (the WebSocket listen address). Unsupported
endpoint forms are rejected before the listener opens. TCP endpoints keep
the default transport, so `HTTP_PROXY`/`HTTPS_PROXY` deployments still
reach the station. The listener requires the
`licoarc.mailbox.v1` subprotocol and a verified `btm1` bearer credential;
the plugin forwards that caller credential on every native contract call.
It holds no durable state of its own. Never place the
station key, a credential, or private key material in the plugin package or a
verification receipt.
