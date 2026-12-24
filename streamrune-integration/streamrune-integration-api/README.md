# StreamRune Integration API

Shared integration implementations used by all framework integrations: the Micrometer-backed `StreamRuneMetrics`, the `SseAuthorizer` SPI, `AuthenticatedUserResolver`/`RequestIdentityPolicy`/`RequestEdgeAuthority` for request-edge identity (`RequestIdentityPolicy` is the one rule — authenticated principal, trusted gateway or anonymous — by which an integration derives a request's user), `AuthorizationExceptionMapping` (the fixed HTTP answer to an `AuthorizationException` the application does not handle, and its switch), the `RelaxedBoolean` parser for `streamrune.*` boolean knobs, and the startup validators the auto-configurations share (`SagaRetentionValidator`). The parser, the validators and the other wiring helpers the three integrations share are marked `@Internal`: they are not part of the public API (see [API stability](../../README.md#api-stability)).

## Overview

This module has no framework-specific dependencies (it depends on `streamrune-core` and `micrometer-core`). Each framework integration (Spring, Quarkus, Micronaut) defines its own native configuration properties and adapts health reporting to its own health API; this module only holds the pieces that are genuinely shared.

## Installation

```groovy
// build.gradle
implementation("org.streamrune:streamrune-integration-api:1.0.0")
```

```kotlin
// build.gradle.kts
implementation("org.streamrune:streamrune-integration-api:1.0.0")
```

> A release resolves from `mavenCentral()`; the [Status](../../README.md#status) of the README says
> whether it is published yet. The unsigned preview of the next release has a version of its
> own and needs the Maven Central snapshot repository: see
> [Preview builds](../../README.md#preview-builds). The [CHANGELOG](../../CHANGELOG.md) says what
> each release contains.

## Key Components

### MicrometerStreamRuneMetrics

Micrometer-backed metrics implementation, built with
`MicrometerStreamRuneMetrics.builder().registry(meterRegistry).prefix("streamrune").build()` (the
prefix defaults to `streamrune`). It registers every meter eagerly at construction, so each is
discoverable before its first sample. Every meter name is derived from a constant in
`org.streamrune.core.metrics.MetricNames` (rebased onto the configured prefix), so the documented
contract and the emitted series cannot drift. The core meters:

| Meter | Type | Description |
|---|---|---|
| `streamrune.commands.dispatched` | Counter | Total commands dispatched |
| `streamrune.commands.succeeded` | Counter | Commands that completed successfully (including no-op results and idempotent replays) |
| `streamrune.commands.failed` | Counter | Commands that failed |
| `streamrune.commands.duration` | Timer | Command execution time |
| `streamrune.events.appended` | Counter | Events appended to store |
| `streamrune.events.replayed` | Counter | Events folded into aggregate state on load (the events after the snapshot, or the whole stream without one) |
| `streamrune.events.duration` | Timer | Event-store append latency |
| `streamrune.events.append.permit.wait` | Timer | Time an append waited for a permit of its PostgreSQL event store; one sample per flight |
| `streamrune.events.append.retries` | Counter | Flights of a PostgreSQL append refused because another transaction held its key's or its saga's lock (`reason`) |
| `streamrune.events.append.batch.size` | DistributionSummary | Appends sent in one batch of a PostgreSQL event store in group-commit mode; one sample per batch that committed |
| `streamrune.events.append.batch.deferred` | Counter | Appends a group-commit batch left for the next batch because their stream or key is already in it |
| `streamrune.events.append.batch.redecided` | Counter | Group-commit batches decided again after another writer overtook them |
| `streamrune.events.append.batch.split` | Counter | Group-commit batches the database refused, sent again in halves |
| `streamrune.events.append.outcome.unknown` | Counter | Appends of a group-commit batch that lost its connection around the commit, so they may be stored |
| `streamrune.projections.processed` | Counter | Events processed by projections |
| `streamrune.projections.failed` | Counter | Projection failures |
| `streamrune.projections.duration` | Timer | Projection processing time |
| `streamrune.subscriptions.events.received` | Counter | Events received by subscriptions |
| `streamrune.subscriptions.delivery.latency` | Timer | Event delivery latency |

`MetricNames` is the complete list — it also defines the command retry/short-circuit, DLQ, lock,
snapshot, crypto, GDPR, query, saga, inbox and outbox meters. Each component records its meters once
a `StreamRuneMetrics` is passed to its builder's `metrics(...)`:

- `VirtualThreadCommandBus` records the command meters and `events.appended`, `events.replayed` and
  `events.duration`.
- `PostgresEventStore` records `events.append.permit.wait` and `events.append.retries`, and in
  group-commit mode `events.append.batch.*` and `events.append.outcome.unknown`.
- `ContinuousProjectionRunner`, `PollingProjectionRunner` and `ScheduledProjectionRunner` record
  `projections.*`.
- `PollingEventSubscription` and `StreamEventSubscription` record `subscriptions.events.received`
  and `subscriptions.delivery.latency`.
- `FileSystemCryptoEngine`, `PostgresCryptoEngine` and `AwsKmsCryptoEngine` record
  `crypto.encrypt_self_check_failed` and `crypto.decrypt_retried`.

The Spring, Quarkus and Micronaut integrations pass their `StreamRuneMetrics` bean to the command bus,
the event store, the projection runners and the crypto engines they build.

## Requirements

- Java 25
- Micrometer (`micrometer-core`, a runtime dependency of this module; pass the application's `MeterRegistry` to `MicrometerStreamRuneMetrics`)

## Best Practices

- **Use `StreamRuneMetrics.NOOP` when you do not collect metrics** — a component built without `metrics(...)` records nothing.

## Known Limitations

- **One tag-key set per meter name** — an entry point that has no dimension value (for example `recordCommandDispatched()` without a command type) reports the tag as `unknown` rather than emitting an untagged series, because a Prometheus registry keeps only the first label set it sees for a metric family.
