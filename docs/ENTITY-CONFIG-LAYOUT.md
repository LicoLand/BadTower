# Entity Configuration Layout

BadTower has no entity configuration directory, vendored protocol artifact,
or implicit sibling-repository input. This document fixes the complete
configuration surface so operators can audit it in one place.

## Configuration schema

Process configuration uses strict JSON schema `badtower.station.config.v1`.
The service accepts exactly one file through `--config`; there are no flags or
environment variables for individual fields.

## Configuration inputs

| Field | Required | Notes |
| --- | --- | --- |
| `schema` | yes | Exactly `badtower.station.config.v1`. |
| `dataRoot` | no | Defaults in code to `data/mailbox-v1`; retired paths such as `data/badtower.db` are rejected. |
| `stationKeyFile` | yes | Path of a mode-`0600` file holding the 32-byte station key as 64 lowercase hex. The key mints and verifies `btm1` credentials and `btr1` revocation bodies and never appears in the document itself. |
| `mailboxCapacityBytes` | no | Per-mailbox storage ceiling; absent means 1 GiB. |
| `transport` | yes | `mode` is `tcp` or `unix`. TCP takes `listen` plus `tlsCertificateFile`/`tlsPrivateKeyFile`, or explicit `allowPlaintext`. Unix requires `socketPath` and carries no listen, TLS, or plaintext fields. |

## Station key and credentials

Generate the station key with `badtowerctl station-key generate`. Mint caller
credentials with `badtowerctl credential mint` and revocation bodies with
`badtowerctl revocation mint`. Neither secret material nor minted tokens enter
the configuration file; only the `stationKeyFile` path does.

## Rules

- Configuration is explicit, bounded, and fail closed. Unknown or changed
  inputs stop the node instead of being coerced.
- No compatibility aliases, environment discovery, sibling checkout lookup,
  remote artifact fetch, plugin loading, or retired-name state roots exist or
  may be added.
- Credentials and key material never appear in argv, environment variables, or
  committed configuration. TLS private keys are file references only.
- Retired store paths and identities are rejected at load time.
