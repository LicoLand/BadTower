# BadTower

BadTower defines the language of a pure, independently operated,
protocol-neutral communication station.

## Repository language

**Service Layer**:
The organizational layer owned by BadTower. It provides native, bounded
communication-station behavior and infrastructure. External protocol meaning
and endpoint trust remain outside it.
_Avoid_: Protocol Layer, endpoint backend, protocol runtime

**Station Core**:
The single BadTower runtime that directly implements the Native Station
Contract, durable opaque transport, scheduling, pressure control, health,
packaging, and single-node operation. It has no external protocol
implementation, registry, loader, or supervisor.
_Avoid_: plugin host, Cordinary runtime, agent server

**Native Station Contract**:
The versioned, protocol-neutral BadTower service contract for Reserve, Submit,
Claim, Settle, health, capacity, and graceful shutdown. It is directly usable
without a protocol plugin.
_Avoid_: external protocol, plugin API, endpoint SDK

**Station**:
One independently operated BadTower Service Layer boundary.
_Avoid_: trusted relay, federation, fleet

**Station Instance**:
One independently startable Station Core node with durable mailbox storage
and no required protocol plugin.
_Avoid_: cluster, protocol service composition

**Mailbox**:
A destination identified by a 16-byte opaque identifier. The first
successful Reserve fixes its subject binding. Revocation is permanent.
_Avoid_: peer identity, user account, proof of ownership

**Transport Unit**:
An opaque packet routed by a handle. The Station assigns a sequence number
and stores the packet without a TTL. Core does not interpret the bytes.
_Avoid_: protocol message, task, tool call, plaintext envelope

**Delivery Claim**:
A bounded read of unsettled packets in sequence order, excluding any
sequences supplied by the caller. A claim does not create a lease.
_Avoid_: endpoint lock, delivery proof, task lease

**Settlement**:
An idempotent instruction to delete stored packets by sequence number.
_Avoid_: endpoint receipt, business acknowledgement, protocol transition

**Station Signal**:
Any reservation result, admission result, claim, time, capacity state,
settlement, health, or delivery statement produced by a Station. Its trust
meaning belongs to the caller's protocol and endpoint model.
_Avoid_: authenticity proof, final receipt, effect evidence

**Capacity Profile**:
A closed set of workload assumptions, hard limits, durability rules, failure
model, latency, throughput, fairness, memory, storage, and recovery targets for
one deployment shape.
_Avoid_: universal benchmark, marketing tier

**Implementation Ceiling**:
A hard upper bound enforced by the Station Core or an external plugin. Runtime
configuration may lower but never raise it.
_Avoid_: operator preference, advisory limit

**External Extension Contract**:
A separately packaged developer boundary consisting of a closed
descriptor, scoped native access, synthetic harnesses, and minimal SDK
conventions. It reuses but does not widen the Native Station Contract.
_Avoid_: in-process API, code loader, marketplace, protocol registry

**Protocol Compatibility Plugin**:
An optional external process that implements one exact external protocol
contract and maps it to the Native Station Contract. It owns its listener,
protocol code, configuration, optional bounded local state, resources,
metrics, tests, artifact, version, release, support, and operation.
_Avoid_: Core module, built-in protocol, shared adapter

**Plugin Descriptor**:
A closed external manifest binding one plugin artifact to its ID, external
protocol identity, extension-contract range, listener ownership,
configuration version, optional local-state version, and resource request.
Core does not discover or load it.
_Avoid_: runtime registry entry, dynamic code manifest

**Plugin-local State**:
Protocol-specific state stored outside Station state, absent by default and
bounded, versioned, backed up, restored, and retired by exactly one plugin.
_Avoid_: Core state extension, shared protocol database

**Cordinary Compatibility Plugin**:
The external process for Cordinary (formerly LicoArc) that serves `licoarc.mailbox.v1` and maps its
WebSocket frames to the native mailbox contract.
_Avoid_: Station Core, protocol authority

**Direct Native Client**:
A client or test harness using only the Native Station Contract. It is the
canonical proof that BadTower communicates without a protocol plugin.
_Avoid_: compatibility plugin, endpoint product

**Black-box Compatibility Verification**:
Optional downstream verification that drives one public plugin boundary with
synthetic inputs and exact immutable identities. It is not Core verification,
protocol publication, release, support, or operation.
_Avoid_: source integration test, protocol-owner prerequisite

**Compatibility Receipt**:
A privacy-safe optional result binding only the immutable identities and
bounded outcome classes needed to reproduce one Black-box Compatibility
Verification.
_Avoid_: endpoint evidence, lifecycle promotion, runtime dependency

**Liveness**:
A service-local signal that the Station process can answer its liveness
contract.
_Avoid_: readiness, network availability

**Readiness**:
A service-local signal that the Station can admit native work within current
dependencies and ceilings.
_Avoid_: endpoint reachability, protocol support

**Graceful Shutdown**:
A bounded transition that stops new admission, handles accepted native work
under the closed contract, persists required state, and terminates.
_Avoid_: fleet rollout, delivery guarantee

**Station Observation**:
Privacy-minimal bounded statuses, counters, timings, saturation, fairness,
cleanup, topology, and recovery reason classes.
_Avoid_: payload log, endpoint evidence, raw runtime data

## Invariants

1. The Station Core is directly usable and verifiable with no plugin source,
   artifact, process, descriptor, or protocol identifier.
2. The Native Station Contract contains only fixed protocol-neutral transport
   fields; arbitrary protocol metadata cannot enter as generic expansion.
3. A plugin is always an external process. Core never discovers, loads,
   links, embeds, starts, stops, upgrades, rolls back, or interprets it.
4. Every plugin owns disjoint listeners, configuration, state, native
   namespace, budgets, metrics, tests, artifact, version, release, support,
   and operation.
5. A plugin's absence, crash, overload, upgrade, rollback, or retirement
   cannot alter native Station behavior or another plugin.
6. A plugin requirement cannot widen Core unless the capability independently
   serves native clients, remains protocol-neutral, and passes Core acceptance.
7. Station Signals never become endpoint, protocol, task, tool, or effect
   evidence.
8. Migration initializes fresh current state and removes old implementations,
   names, schemas, aliases, dual paths, and discovery in one closure.
