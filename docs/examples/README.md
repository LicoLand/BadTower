# Examples

All examples use synthetic values maintained in this repository.
The walkthrough exercises the mailbox native HTTP contract through
`badtowerctl`. It is not an endpoint-product integration contract or a
protocol-publication claim.

## Example configuration

Create a strict `badtower.station.config.v1` file. This synthetic example uses
Unix socket transport:

```json
{
  "schema": "badtower.station.config.v1",
  "dataRoot": "data/mailbox-v1",
  "stationKeyFile": "/path/to/station-key.hex",
  "transport": {
    "mode": "unix",
    "socketPath": "/tmp/badtower-example.sock"
  }
}
```

Generate the 32-byte station key (mode `0600` output of 64 lowercase hex):

```sh
badtowerctl station-key generate --output /path/to/station-key.hex
```

Validate the configuration:

```sh
badtowerctl check-config --config /path/to/badtower.station.config.v1.json
```

Mint a `btm1` caller credential for one mailbox id (32 lowercase hex):

```sh
badtowerctl credential mint \
  --key-file /path/to/station-key.hex \
  --mailbox-id 00112233445566778899aabbccddeeff \
  --not-after 1893456000 \
  --output /path/to/credential.txt
```

## Start a local station

```sh
badtower --config /path/to/badtower.station.config.v1.json
```

## Native walkthrough

Bind a subject permanently to the mailbox:

```sh
badtowerctl native reserve \
  --endpoint http://localhost \
  --socket /tmp/badtower-example.sock \
  --credential-file /path/to/credential.txt \
  --subject 000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f
```

Submit an opaque packet addressed to the bound mailbox by handle — the
handle is 64 lowercase hex: the 32-hex mailbox id followed by a 32-hex tag:

```sh
badtowerctl native submit \
  --endpoint http://localhost \
  --socket /tmp/badtower-example.sock \
  --credential-file /path/to/credential.txt \
  --handle 00112233445566778899aabbccddeefff1e2d3c4b5a69788796a5b4c3d2e1f00 \
  --packet-file /path/to/synthetic-packet.bin
```

Claim a bounded batch of the caller's own packets (the caller is the target
mailbox for its own queue):

```sh
badtowerctl native claim \
  --endpoint http://localhost \
  --socket /tmp/badtower-example.sock \
  --credential-file /path/to/credential.txt \
  --limit 16
```

`--sequences` lists already-claimed-but-unacked sequence numbers to exclude
from redelivery on a repeat claim.

Settle acknowledged packets:

```sh
badtowerctl native settle \
  --endpoint http://localhost \
  --socket /tmp/badtower-example.sock \
  --credential-file /path/to/credential.txt \
  --sequences 1,2,3
```

Inspect capacity:

```sh
badtowerctl native capacity \
  --endpoint http://localhost \
  --socket /tmp/badtower-example.sock \
  --credential-file /path/to/credential.txt
```

Report the contract version:

```sh
badtowerctl native version \
  --endpoint http://localhost \
  --socket /tmp/badtower-example.sock \
  --credential-file /path/to/credential.txt
```

Revoke a mailbox with the station key (`btr1` body minted internally):

```sh
badtowerctl revoke \
  --endpoint http://localhost \
  --socket /tmp/badtower-example.sock \
  --key-file /path/to/station-key.hex \
  --mailbox-id 00112233445566778899aabbccddeeff
```

## Verification

- `go test ./...` — package tests.
- `go test -race ./...` — final concurrency regression.
- `go vet ./...` — static checks.
- `go build ./...` — command and package compilation.
