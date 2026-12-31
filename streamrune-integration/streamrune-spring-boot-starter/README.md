# StreamRune Spring Boot Starter

Single-dependency setup for Spring Boot applications. Bundles auto-configuration, the PostgreSQL event store, and the runtime so you only need one `implementation` line.

## Bundled Modules

| Module | Purpose |
|---|---|
| `streamrune-spring` | Spring Boot auto-configuration and SSE support |
| `streamrune-postgres` | PostgreSQL `EventStore` implementation |
| `streamrune-runtime` | Command bus, aggregate lifecycle, subscriptions |

## Usage

```kotlin
// build.gradle.kts
implementation("org.streamrune:streamrune-spring-boot-starter:1.1.0")
```

```groovy
// build.gradle
implementation 'org.streamrune:streamrune-spring-boot-starter:1.1.0'
```

> A release resolves from `https://maven.streamrune.com`: see
> [Add StreamRune](../../docs/guide/getting-started.md#add-streamrune). The unsigned preview of the next release has a version of its
> own and needs the Maven Central snapshot repository: see
> [Preview builds](../../README.md#preview-builds). The [CHANGELOG](../../CHANGELOG.md) says what
> each release contains.

The application declares its deciders as `DeciderRegistration` beans and, with them, one
`EventTypeRegistry` bean that names every event the deciders return and every snapshot state; an
application with a `DeciderRegistration` bean and no `EventTypeRegistry` bean does not start.
Commands are stored under their simple class names unless a `CommandNames` (or an explicit
`CommandTypeRegistry`) bean names them otherwise. See the
[Spring integration](../streamrune-spring/README.md#overview) for all three.

## Requirements

- Java 25+
- Spring Boot 4
- PostgreSQL 17 or newer (tested on 17 and 18; an older server is refused at startup)
