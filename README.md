# StreamRune

StreamRune is a CQRS and event sourcing framework for Java 25. Events are stored in your PostgreSQL
database or in one SQLite file, so there is no separate event store to run. Business rules are plain
Java classes that you register in code. It runs on Spring Boot, Quarkus and Micronaut, or in plain
Java, and includes projections, sagas, a transactional outbox for Kafka and RabbitMQ and GDPR erasure
by crypto-shredding.

[Website](https://streamrune.com) ·
[Quick start](https://streamrune.com/docs/quick-start/) ·
[Concepts](https://streamrune.com/docs/concepts/) ·
[Guides](https://streamrune.com/guides/) ·
[Demo application](https://github.com/StreamRune/streamrune-ecommerce-demo)

## Status

`1.1.1` is the latest release of StreamRune; the coordinates under [Installation](#installation)
name it. Releases are signed, with every module under the `org.streamrune` group at the release's
version: `1.1.0` and later are published to StreamRune's own Maven repository,
`https://maven.streamrune.com`, and `1.0.0` is on Maven Central. The
[releases page](https://github.com/StreamRune/streamrune/releases) and the
[CHANGELOG](CHANGELOG.md) say what each release contains. The unsigned preview of the next release
is published from `main` (see [Preview builds](#preview-builds)).

## Installation

StreamRune resolves from `https://maven.streamrune.com`, and the libraries it needs from Maven
Central. [Add StreamRune](docs/guide/getting-started.md#add-streamrune) says more, also for a build
behind a repository proxy.

Gradle (Kotlin DSL):

```kotlin
repositories {
    mavenCentral()
    maven("https://maven.streamrune.com") {
        content { includeGroup("org.streamrune") }
    }
}

dependencies {
    implementation("org.streamrune:streamrune-core:1.1.1")
    implementation("org.streamrune:streamrune-runtime:1.1.1")
    implementation("org.streamrune:streamrune-postgres:1.1.1")
}
```

Maven:

```xml
<repositories>
  <repository>
    <id>central</id>
    <url>https://repo.maven.apache.org/maven2</url>
    <snapshots><enabled>false</enabled></snapshots>
  </repository>
  <repository>
    <id>streamrune</id>
    <url>https://maven.streamrune.com</url>
    <releases><enabled>true</enabled></releases>
    <snapshots><enabled>false</enabled></snapshots>
  </repository>
</repositories>

<dependencies>
  <dependency>
    <groupId>org.streamrune</groupId>
    <artifactId>streamrune-core</artifactId>
    <version>1.1.1</version>
  </dependency>
</dependencies>
```

The other modules in the [Modules](#modules) table use the same group and version.

## Preview builds

`1.2.0-SNAPSHOT` is the unsigned preview of the next release, rebuilt from `main` each time
the Build workflow passes on it. It is published only to the Maven Central snapshot repository, not
to Maven Central itself or to `https://maven.streamrune.com`, its artifacts are not signed, and it
can change or break at any time. It is licensed under the Business Source License 1.1, like every
StreamRune version (see [License](#license)).

Each module of the preview is published on its own. A Publish Snapshot run that stops part-way
leaves the modules it did not reach on an earlier commit until a later run completes, so while the
newest [Publish Snapshot run](https://github.com/StreamRune/streamrune/actions/workflows/publish-snapshot.yml)
on `main` is red, the preview may mix modules of different commits.

The preview version moves with every release, in the commit that is released, to one that sorts
above that release, and this section names the current one. Depend on every StreamRune module at the
preview version: Maven and Gradle resolve a module that a build also reaches at a release version
(through a starter, a BOM or a platform) to the higher of the two versions, which is the release
whenever the preview version sorts below it.

To try it, add the snapshot repository and depend on `org.streamrune:*:1.2.0-SNAPSHOT`.

Gradle (Kotlin DSL):

```kotlin
repositories {
    mavenCentral()
    maven("https://central.sonatype.com/repository/maven-snapshots/") {
        mavenContent { snapshotsOnly() }
        content { includeGroup("org.streamrune") }
    }
}

dependencies {
    implementation("org.streamrune:streamrune-core:1.2.0-SNAPSHOT")
    implementation("org.streamrune:streamrune-runtime:1.2.0-SNAPSHOT")
    implementation("org.streamrune:streamrune-postgres:1.2.0-SNAPSHOT")
}
```

Maven:

```xml
<repositories>
  <repository>
    <id>central-snapshots</id>
    <url>https://central.sonatype.com/repository/maven-snapshots/</url>
    <releases><enabled>false</enabled></releases>
    <snapshots><enabled>true</enabled></snapshots>
  </repository>
</repositories>

<dependencies>
  <dependency>
    <groupId>org.streamrune</groupId>
    <artifactId>streamrune-core</artifactId>
    <version>1.2.0-SNAPSHOT</version>
  </dependency>
</dependencies>
```

The other modules in the [Modules](#modules) table use the same group and version.

## Requirements

- **Java 25**, update 25.0.3 or later: on an earlier update a virtual thread can wake late from a
  timed wait, and StreamRune logs a warning. The Graal JIT (GraalVM's default compiler) is not
  supported on JDK 25: run GraalVM with
  `-XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler` — see
  [Supported JVMs](docs/guide/production.md#supported-jvms).
- **PostgreSQL 17 or newer**, when you use `streamrune-postgres` (the in-memory `streamrune-test`
  store needs no database). Every PostgreSQL-backed suite of `postgresTest` runs on 17 and on 18 in
  CI (the broker end-to-end suite on 18 only), nothing older is tested, and the runtime refuses an
  older server at startup — see
  [Production Deployment](docs/guide/production.md#postgresql-setup).
- **Or one SQLite file**, when you use `streamrune-sqlite` (`streamrune.backend=sqlite`): a small
  service that runs as one instance, with no database server. The driver bundles SQLite, and the
  runtime refuses a library older than 3.45.0 — see [SQLite backend](docs/guide/sqlite.md).

## Quick Start

[Step-by-step guide →](docs/QUICKSTART.md)

Looking for a full working example? The
[StreamRune e-commerce demo](https://github.com/StreamRune/streamrune-ecommerce-demo) — a separate
repository, licensed under the Apache License 2.0 — wires all three frameworks (Spring Boot,
Quarkus, Micronaut) end to end.

Read models can live in more than one store: each projection checkpoints beside the read model it
writes, in the default store (PostgreSQL, or SQLite) or in a store you add (a second database, for
instance), and startup routes every projection to its store. See the
[read-model stores guide](docs/guide/read-model-stores.md).

Coming from Axon Framework? See
[Migrating from Axon Framework](docs/guide/migrating-from-axon.md).

## Modules

Each row is a published artifact, `org.streamrune:<module>`.

| Module | Description |
|---|---|
| [streamrune-core](streamrune-core/README.md) | Core API: EventStore contracts, aggregate types, upcasting |
| [streamrune-runtime](streamrune-runtime/README.md) | Runtime: command bus, projections, locker |
| [streamrune-postgres](streamrune-postgres/README.md) | PostgreSQL-backed EventStore and read-model store |
| [streamrune-sqlite](streamrune-sqlite/README.md) | SQLite-backed EventStore, every other store and the read-model store, on one file for one instance |
| [streamrune-test](streamrune-test/README.md) | Test support: in-memory store, fixtures |
| [streamrune-spring](streamrune-integration/streamrune-spring/README.md) | Spring Boot auto-configuration |
| [streamrune-spring-boot-starter](streamrune-integration/streamrune-spring-boot-starter/README.md) | Single-dependency setup for Spring Boot: auto-configuration, PostgreSQL store and runtime |
| [streamrune-quarkus](streamrune-integration/streamrune-quarkus/README.md) | Quarkus integration |
| [streamrune-micronaut](streamrune-integration/streamrune-micronaut/README.md) | Micronaut integration |
| [streamrune-integration-api](streamrune-integration/streamrune-integration-api/README.md) | Pieces shared by the three integrations: metrics, request identity, startup validators |
| [streamrune-crypto-api](streamrune-crypto/streamrune-crypto-api/README.md) | Encryption at rest for `@Encrypted` components in events, snapshots, saga state, read models and dead-lettered commands: the crypto-shredding Jackson module and the caching engine |
| [streamrune-filesystem-crypto](streamrune-crypto/streamrune-filesystem-crypto/README.md) | Crypto engine with keys in a directory |
| [streamrune-postgres-crypto](streamrune-crypto/streamrune-postgres-crypto/README.md) | Crypto engine with keys in PostgreSQL |
| [streamrune-sqlite-crypto](streamrune-crypto/streamrune-sqlite-crypto/README.md) | Crypto engine with keys in the SQLite file, and the SQLite forgotten-subject store |
| [streamrune-vault-crypto](streamrune-crypto/streamrune-vault-crypto/README.md) | Crypto engine on the HashiCorp Vault transit engine |
| [streamrune-aws-kms-crypto](streamrune-crypto/streamrune-aws-kms-crypto/README.md) | Crypto engine on an AWS KMS key |
| [streamrune-kafka-outbox](streamrune-outbox/README.md) | Transactional outbox publisher for Kafka |
| [streamrune-rabbitmq-outbox](streamrune-outbox/README.md) | Transactional outbox publisher for RabbitMQ |

The crypto modules have a shared [overview](streamrune-crypto/README.md).

## API stability

From `1.0.0` on, StreamRune follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html):
a minor or patch release does not break code written against the public API, and a breaking
change waits for the next major version. The public API is:

- the public types and members of the published modules, except those marked `@Internal`;
- the configuration keys and their units, the metric names, the health component names and the
  database schema the migrations create.

A type or member annotated `@Internal` (from `streamrune-core`) is public only because another
StreamRune module uses it: the runtime, the PostgreSQL store or one of the integrations. It is not
covered by this policy and may change or disappear in any release. The generated API documentation
leaves it out. Application code does not call, implement or bind it.

The build records the public types and members of each published module in a checked-in file
(`api/<module>.api`), and `check` fails when the compiled module differs from it or when a public
signature names an `@Internal` type, so every change to them is deliberate and visible in review.
The files also list the integrations' `@Bean`, producer and factory methods and the constructors of
their properties types, which are wiring, not API (see below): a change there is reviewed, and does
not wait for a major version.

`check` also holds every published module to two rules. Every decorator a module ships (a class
that implements a StreamRune interface and holds an instance of it) declares every method of that
interface, the `default` ones included, so a default added in a minor release never answers in
place of the decorated instance; the few defaults a decorator keeps on purpose are listed in the
build, each with its reason. And every type a public signature names is the JDK's, StreamRune's
own, or comes from a dependency the published POM lists at `compile` scope or from one of the
optional dependencies the module accepts (the CHANGELOG lists them), so an application compiles
every documented call with the module alone.

The `@Bean`, producer and factory methods of the Spring, Quarkus and Micronaut integrations are
wiring that the container calls, not API: an application replaces a bean with one of its own, and
does not call these methods. Their properties types (Spring's `StreamRuneProperties`,
`StreamRuneMicronautProperties` with its `withDefaults()`, Quarkus' `StreamRuneQuarkusProperties`)
are read-only for applications: the configuration keys are API, the types' constructors are not.

Interfaces that applications implement (an `EventStore`, a `CommandBus` decorator, a
`CommandInterceptor`, a `SagaStore` and the other ports) may gain new `default` methods in a minor
release. A class that implements such an interface keeps compiling; a decorator forwards a new
method once it wants the delegate's answer instead of the default. A `CommandBus` decorator that
extends `ForwardingCommandBus` (`streamrune-core`) gets every method forwarded, new ones included.

Some interfaces are provided by StreamRune only: applications call them and do not implement them,
and they may gain abstract methods in a minor release. They are `StreamRuneBackend`,
`BackendStores`, `CryptoBackend`, `StreamSubscription`, `RetentionSweeper` and `ListenDataSource`;
the javadoc of each says so.

A type or method marked `@Deprecated` keeps working in 1.x. Its javadoc names what to use instead.

Within 1.x, these changes are compatible as well:

- A record of the API may gain components. The constructors it has stay, as overloads, and its
  accessors only get added. Read a record through its accessors: a record pattern
  (`case EventEnvelope(var a, ...)`) and code that depends on the number or order of components are
  not covered. A component added to a record that an application's own store returns has a defined
  value when the store builds the record with a constructor that predates the component: the value
  that keeps the behaviour from before the component.
- A public enum may gain constants, so a `switch` over one needs a `default` branch. The exception
  is an enum listed here as closed, which never gains one: `CommandBus.ShortCircuitReason`,
  `SortDirection` and `SpanKind`.
- A sealed hierarchy of the API (`SnapshotPolicy`, `SagaDeadLetterStore.HoldResult`) may gain
  permitted subtypes, so a `switch` over one needs a `default` branch too.

## License

StreamRune is dual-licensed:

- **Business Source License 1.1** — free for an organization whose total
  annual gross revenue, combined with that of its affiliates, does not
  exceed USD 5,000,000. Converts to Apache 2.0 four years after each
  version's publication date. See `LICENSE`.
- **Commercial License** — required for organizations above the
  revenue threshold. See `LICENSE-COMMERCIAL.md` or contact
  licensing@streamrune.com.

The e-commerce demo is a separate repository under its own license, the Apache License 2.0. Its
code and the tutorial listings may be copied under that license; it does not change the terms of
StreamRune itself above.

## Contributing

Bug reports, reproducers, questions and feature ideas are welcome: please open an issue. Code
contributions (pull requests with code) are not accepted yet. StreamRune is dual-licensed, and
they open once a Contributor License Agreement is in place. See `CONTRIBUTING.md`.
