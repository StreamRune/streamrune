# Spring Boot, Quarkus and Micronaut

The [quick start](../QUICKSTART.md) builds an order service in plain Java (sections 3 to 7) and then
runs it on Spring Boot (section 8). This page runs the same service on Quarkus and on Micronaut:
the build file, the configuration, the beans the application supplies, a read model, a query and
the health check. The domain code of the quick start (`OrderEvent`, `OrderCommand`, `OrderState`,
`OrderDecider`) is used unchanged; every class below is in the package `com.example`, one public
type per file.

The build files name the release, `1.1.0`, and the repository it is in,
`https://maven.streamrune.com` (see [Add StreamRune](getting-started.md#add-streamrune)). To
build against the preview of the next release, add the snapshot repository and use the version that
[Preview builds](https://github.com/StreamRune/streamrune/blob/main/README.md#preview-builds) names. Each build file goes with a
`settings.gradle.kts` of one line, `rootProject.name = "orders"`.

## Supported versions

| Framework | Integration module | Built and tested against |
|---|---|---|
| Spring Boot | `streamrune-spring` | Spring Boot 4.2.0 |
| Quarkus | `streamrune-quarkus` | Quarkus 3.40.2.1; tested on Quarkus 4.0.2.1 as well |
| Micronaut | `streamrune-micronaut` | Micronaut 5.2 (compiled against micronaut-core 5.2.27; a later 5.2 patch works, and the 5.2.10 platform of the build file below resolves 5.2.30); tested on micronaut-core 5.3.3 as well |

Use the same minor line in your application. On Micronaut 5.3, take every `io.micronaut:micronaut-*`
core module at one version by importing `io.micronaut:micronaut-core-bom`; the tests run there with
Micronaut Security 5.4.0, Validation 5.2.1 and Serde 3.2.6. `1.0.0` is tested on Micronaut 5.2 only,
and on 5.3 its SSE keepalive reaches a client as an empty message (see the
[changelog](../../CHANGELOG.md)). Each module brings the rest of the framework with it
(core, runtime, the PostgreSQL event store and the crypto engines), so it is the only StreamRune
dependency the application declares besides `streamrune-test`.

**Quarkus.** Import the Quarkus BOM with `enforcedPlatform`, as the build file below does; Maven's
`dependencyManagement` has the same effect. The application then runs every Quarkus module at the
version of its BOM. With a plain `platform` of a version before 3.40.2.1, Gradle raises
`quarkus-core`, `quarkus-arc` and what they bring to the 3.40.2.1 that `streamrune-quarkus` asks for
and leaves the other Quarkus modules behind.

**Micronaut.** Use a platform that brings micronaut-core 5.2.27 or later. With a plain Gradle
`platform` of an older one, Gradle raises the modules `streamrune-micronaut` asks for to 5.2.27 and
leaves the others, such as `micronaut-http-client`, behind. `enforcedPlatform` keeps every module at
the version of the BOM.

**Quarkus 4.** Use 4.0.2.1 or later, as the version of the Gradle plugin and of the BOM in the build
file below. 4.0.2.1 is a
[security release](https://github.com/quarkusio/quarkus/releases/tag/4.0.2.1), and an application on
4.0.1 with the Micrometer extension does not end the Server-Sent Events stream of an HTTP/2 client
that has gone away. The JSON mapper Quarkus 4 configures is Jackson 3:
inject `tools.jackson.databind.ObjectMapper`. Building a native image takes GraalVM or Mandrel 25.0.4
or later, the minimum
[Quarkus 4.0.2.1 sets](https://github.com/quarkusio/quarkus/blob/4.0.2.1/core/runtime/src/main/java/io/quarkus/runtime/graal/GraalVM.java).
The tests of `streamrune-quarkus` on Quarkus 4 run on the JVM; no native image is among them. `1.0.0`
is built and tested on Quarkus 3.40.1 only.

All three integrations work the same way: the application supplies a `DataSource`, an
`EventTypeRegistry` bean and one `DeciderRegistration` bean per aggregate, and the integration
builds the event store, the command bus, the projections and the health check from them. At startup
the store applies the StreamRune schema to the database (`streamrune.event-store.schema.auto-initialize`).
Inject `org.streamrune.core.CommandBus` to send commands; there is no injectable `StreamRune` bean.

**On GraalVM** run every JVM with `-XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler` (the
Graal JIT is not supported and StreamRune refuses to start on it; see
[Supported JVMs](production.md#supported-jvms)). The Quarkus build file below sets them for the
test JVMs and for `quarkusDev`, the Micronaut one for the test JVMs and for every `JavaExec` task
(`run`); add them to `java -jar` yourself.

**A database.** The configurations below expect PostgreSQL 17 or newer on `localhost:5432` with a
database and a user named `orders`, and read the password from `DB_PASSWORD`. For a local try:

```bash
docker run -d --name orders-db -p 5432:5432 \
  -e POSTGRES_DB=orders -e POSTGRES_USER=orders -e POSTGRES_PASSWORD=orders postgres:17
export DB_PASSWORD=orders
```

## Spring Boot

Section 8 of the quick start is the complete Spring Boot path:
[Run with Spring Boot](../QUICKSTART.md#8-run-with-spring-boot).

## Quarkus

### Build file

```kotlin
// build.gradle.kts
plugins {
    java
    id("io.quarkus") version "3.40.2.1"
}

java {
    toolchain { languageVersion = JavaLanguageVersion.of(25) }
}

repositories {
    mavenCentral()
    maven("https://maven.streamrune.com") {
        content { includeGroup("org.streamrune") }
    }
}

dependencies {
    implementation(enforcedPlatform("io.quarkus.platform:quarkus-bom:3.40.2.1"))
    implementation("org.streamrune:streamrune-quarkus:1.1.0")
    implementation("io.quarkus:quarkus-rest")             // JAX-RS resources
    implementation("io.quarkus:quarkus-rest-jackson")     // JSON bodies
    implementation("io.quarkus:quarkus-agroal")           // the DataSource
    implementation("io.quarkus:quarkus-jdbc-postgresql")  // its PostgreSQL driver
    implementation("io.quarkus:quarkus-smallrye-health")  // /q/health
    testImplementation("org.streamrune:streamrune-test:1.1.0")
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// GraalVM only: the Graal JIT is not supported.
tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    jvmArgs("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler")
}
tasks.named<io.quarkus.gradle.tasks.QuarkusDev>("quarkusDev") {
    jvmArguments.addAll("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler")
}
```

### Configuration

```properties
# src/main/resources/application.properties
quarkus.datasource.db-kind=postgresql
# socketTimeout (seconds) must be above the event store's statement timeout (30s) plus one second.
quarkus.datasource.jdbc.url=jdbc:postgresql://localhost:5432/orders?socketTimeout=32
quarkus.datasource.username=orders
quarkus.datasource.password=${DB_PASSWORD}
```

**Command validation.** With `quarkus-hibernate-validator`, the Bean Validation interceptor
validates with Quarkus' `Validator`, which knows the constraints of the classes in Quarkus' index
only: the application's own classes, and those of a dependency that ships a Jandex index or a
`META-INF/beans.xml`. Commands compiled in a module of their own (a `domain` jar) are outside the
index until the application indexes that module, and so are the constraints a command inherits
from a supertype compiled in an unindexed module:

```properties
quarkus.index-dependency.domain.group-id=com.example
quarkus.index-dependency.domain.artifact-id=domain
```

A registered command that declares constraints the validator of the command validation
interceptor does not know of refuses the start, naming the command and these remedies: index the
module that compiles it and that of each supertype that declares its constraints. The check reads
the validator of the interceptor that runs, the framework's or a `BeanValidationInterceptor` bean
of the application.

### The beans the application supplies

A CDI producer class supplies the registry and the decider registration, exactly as the Spring
`@Configuration` class of the quick start does:

```java
package com.example;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.runtime.DeciderRegistration;

@ApplicationScoped
public class OrderConfiguration {

    static final AggregateType ORDER = AggregateType.of("order");

    @Produces
    @Singleton
    EventTypeRegistry eventTypeRegistry() {
        return SimpleEventTypeRegistry.builder()
            .registerEvent("OrderPlaced", OrderPlaced.class)
            .registerEvent("OrderConfirmed", OrderConfirmed.class)
            .registerEvent("OrderCancelled", OrderCancelled.class)
            .registerState("OrderState", OrderState.class)
            .build();
    }

    @Produces
    @Singleton
    DeciderRegistration<OrderCommand, OrderState, OrderEvent> orderRegistration() {
        return new DeciderRegistration<>(
            ORDER, OrderCommand.class, cmd -> AggregateId.of(cmd.orderId()), new OrderDecider());
    }
}
```

### A read model

The integration creates the default read-model store on the `DataSource` and exposes its
`ProjectionRepository` as a bean. A projection bean annotated `@ProjectionConfig` is found and
started by the integration; extending `BaseProjection` over that repository with
`TRANSACTIONAL_LOCAL` commits every row it writes in one transaction with its checkpoint:

```java
package com.example;

import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.util.List;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRepository;

@Singleton
@ProjectionConfig(name = OrderSummaryProjection.NAME,
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
public class OrderSummaryProjection extends BaseProjection {

    public static final String NAME = "order_summary";

    @Inject
    public OrderSummaryProjection(ProjectionRepository repository) {
        super(repository, NAME);
    }

    @Override
    public void process(List<EventEnvelope> batch) {
        for (EventEnvelope envelope : batch) {
            switch (envelope.event()) {
                case OrderPlaced e -> save(e.orderId(),
                    new OrderSummary(e.orderId(), e.productId(), e.quantity(), "PLACED"));
                case OrderConfirmed e -> changeStatus(e.orderId(), "CONFIRMED");
                case OrderCancelled e -> changeStatus(e.orderId(), "CANCELLED");
                default -> { }   // events of other aggregates
            }
        }
    }

    private void changeStatus(String orderId, String status) {
        findById(orderId, OrderSummary.class).ifPresent(s ->
            save(orderId, new OrderSummary(s.orderId(), s.productId(), s.quantity(), status)));
    }
}
```

`OrderSummary` is the record of the quick start:
`public record OrderSummary(String orderId, String productId, int quantity, String status) {}`.

If a `@Cacheable` query reads this projection's rows, add `invalidatesQueryCache = true` to its
`@ProjectionConfig`: the integration then evicts the cached answers after each committed batch,
on the application instance that processed it; other instances answer from their cache until the TTL
([Query cache](advanced/query-cache.md#several-instances)). It works the same with Spring Boot and
Micronaut.

**Declare a projection that extends `BaseProjection` `@Singleton`, not `@ApplicationScoped`.** A
normal-scoped bean (`@ApplicationScoped`) is reached through a client proxy, and Quarkus can only
proxy a class with a no-argument constructor; `BaseProjection` has none, so the build fails with
"It's not possible to automatically add a synthetic no-args constructor to an unproxyable bean
class".

### The resource

```java
package com.example;

import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.core.Response;
import org.streamrune.core.CommandBus;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;

@Path("/orders")
public class OrderResource {

    @Inject
    CommandBus commandBus;

    @Inject
    ProjectionRepository readModels;

    @POST
    public String placeOrder(PlaceOrder command) {
        return commandBus.execute(command).streamId().toString();
    }

    @GET
    @Path("/{id}")
    public Response summary(@PathParam("id") String id) {
        return readModels
            .findById(ProjectionName.of(OrderSummaryProjection.NAME), id, OrderSummary.class)
            .map(summary -> Response.ok(summary).build())
            .orElse(Response.status(Response.Status.NOT_FOUND).build());
    }
}
```

The projection runs after the command commits, so a `GET` sent right after the `POST` can answer
`404` for a moment (see [Reading your own write](../QUICKSTART.md#reading-your-own-write)).

A command the decider rejects throws `DomainException` out of `execute`; without a mapping it is a
`500`. Map it to `409 Conflict` with a JAX-RS exception mapper:

```java
package com.example;

import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import org.streamrune.core.DomainException;

@Provider
public class DomainExceptionMapper implements ExceptionMapper<DomainException> {

    @Override
    public Response toResponse(DomainException exception) {
        return Response.status(Response.Status.CONFLICT)
            .type(MediaType.TEXT_PLAIN)
            .entity(exception.getMessage())
            .build();
    }
}
```

### Run it

```bash
./gradlew quarkusDev
# or
./gradlew build
java -XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler -jar build/quarkus-app/quarkus-run.jar
```

(The two flags only on GraalVM.) `GET /q/health/ready` (and `/q/health`) lists the `streamrune`
check, with the state and lag of each projection, beside the datasource check; without
`quarkus-smallrye-health` there is no health endpoint (see [Health checks](production.md#health-checks)).

## Micronaut

### Build file

```kotlin
// build.gradle.kts
plugins {
    id("io.micronaut.application") version "5.1.0"
}

java {
    toolchain { languageVersion = JavaLanguageVersion.of(25) }
}

repositories {
    mavenCentral()
    maven("https://maven.streamrune.com") {
        content { includeGroup("org.streamrune") }
    }
}

micronaut {
    version("5.2.10")   // the Micronaut platform; it manages micronaut-core 5.2.30
    runtime("netty")
    testRuntime("junit5")   // JUnit Jupiter for the tests
    processing {
        incremental(true)
        annotations("com.example.*")
    }
}

dependencies {
    // Writes what Micronaut's validator needs to check constraints on type arguments of commands
    // (List<@NotBlank String>); see Command validation below.
    annotationProcessor("io.micronaut.validation:micronaut-validation-processor")
    implementation("org.streamrune:streamrune-micronaut:1.1.0")
    implementation("io.micronaut:micronaut-http-server-netty")
    implementation("io.micronaut.serde:micronaut-serde-jackson")   // JSON bodies
    implementation("io.micronaut.sql:micronaut-jdbc-hikari")       // the DataSource
    implementation("io.micronaut:micronaut-management")            // /health
    runtimeOnly("org.postgresql:postgresql")
    runtimeOnly("ch.qos.logback:logback-classic")
    testImplementation("org.streamrune:streamrune-test:1.1.0")
}

application {
    mainClass = "com.example.Application"
}

// GraalVM only: the Graal JIT is not supported.
tasks.withType<JavaExec>().configureEach {
    jvmArgs("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler")
}
tasks.withType<Test>().configureEach {
    jvmArgs("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler")
}
```

```java
package com.example;

import io.micronaut.runtime.Micronaut;

public class Application {
    public static void main(String[] args) {
        Micronaut.run(Application.class, args);
    }
}
```

Logback logs at `DEBUG` without a configuration of its own; give it one:

```xml
<!-- src/main/resources/logback.xml -->
<configuration>
  <appender name="STDOUT" class="ch.qos.logback.core.ConsoleAppender">
    <encoder>
      <pattern>%d{HH:mm:ss.SSS} %-5level %logger{36} - %msg%n</pattern>
    </encoder>
  </appender>
  <root level="INFO">
    <appender-ref ref="STDOUT"/>
  </root>
</configuration>
```

### Configuration

```yaml
# src/main/resources/application.yml
datasources:
  default:
    # socketTimeout (seconds) must be above the event store's statement timeout (30s) plus one second.
    url: jdbc:postgresql://localhost:5432/orders?socketTimeout=32
    username: orders
    password: ${DB_PASSWORD}
    driver-class-name: org.postgresql.Driver

endpoints:
  health:
    details-visible: ANONYMOUS   # show the streamrune check's details on /health
```

### The beans the application supplies

```java
package com.example;

import io.micronaut.context.annotation.Factory;
import jakarta.inject.Singleton;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.runtime.DeciderRegistration;

@Factory
public class OrderFactory {

    static final AggregateType ORDER = AggregateType.of("order");

    @Singleton
    EventTypeRegistry eventTypeRegistry() {
        return SimpleEventTypeRegistry.builder()
            .registerEvent("OrderPlaced", OrderPlaced.class)
            .registerEvent("OrderConfirmed", OrderConfirmed.class)
            .registerEvent("OrderCancelled", OrderCancelled.class)
            .registerState("OrderState", OrderState.class)
            .build();
    }

    @Singleton
    DeciderRegistration<OrderCommand, OrderState, OrderEvent> orderRegistration() {
        return new DeciderRegistration<>(
            ORDER, OrderCommand.class, cmd -> AggregateId.of(cmd.orderId()), new OrderDecider());
    }
}
```

### A read model

The projection is the Quarkus one above without `@Inject` on its constructor (Micronaut injects a
single public constructor). Micronaut serializes HTTP bodies with
Micronaut Serialization, which needs each type it reads or writes to be `@Serdeable`; the controller
below imports the two domain records it uses with `@SerdeImport`, so the domain classes stay free of
Micronaut annotations. A record nested in one of them (a value object, the element type of a list)
needs a `@SerdeImport` of its own.

```java
package com.example;

import io.micronaut.http.HttpResponse;
import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Body;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.PathVariable;
import io.micronaut.http.annotation.Post;
import io.micronaut.serde.annotation.SerdeImport;
import org.streamrune.core.CommandBus;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;

@Controller("/orders")
@SerdeImport(PlaceOrder.class)
@SerdeImport(OrderSummary.class)
public class OrderController {

    private final CommandBus commandBus;
    private final ProjectionRepository readModels;

    public OrderController(CommandBus commandBus, ProjectionRepository readModels) {
        this.commandBus = commandBus;
        this.readModels = readModels;
    }

    @Post(produces = MediaType.TEXT_PLAIN)
    public String placeOrder(@Body PlaceOrder command) {
        return commandBus.execute(command).streamId().toString();
    }

    @Get("/{id}")
    public HttpResponse<OrderSummary> summary(@PathVariable String id) {
        return readModels
            .findById(ProjectionName.of(OrderSummaryProjection.NAME), id, OrderSummary.class)
            .<HttpResponse<OrderSummary>>map(HttpResponse::ok)
            .orElse(HttpResponse.notFound());
    }
}
```

A command the decider rejects throws `DomainException` out of `execute`; without a handler it is a
`500`. Map it to `409 Conflict`:

```java
package com.example;

import io.micronaut.http.HttpRequest;
import io.micronaut.http.HttpResponse;
import io.micronaut.http.HttpStatus;
import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Produces;
import io.micronaut.http.server.exceptions.ExceptionHandler;
import jakarta.inject.Singleton;
import org.streamrune.core.DomainException;

@Produces(MediaType.TEXT_PLAIN)
@Singleton
public class DomainExceptionHandler
        implements ExceptionHandler<DomainException, HttpResponse<String>> {

    @Override
    public HttpResponse<String> handle(HttpRequest request, DomainException exception) {
        return HttpResponse.<String>status(HttpStatus.CONFLICT).body(exception.getMessage());
    }
}
```

**Command validation.** On Micronaut the Bean Validation interceptor validates a command only if
its class has a bean introspection (`@Introspected`, or `@Serdeable`, which implies it), and checks
the properties that introspection exposes. A command without one and without Jakarta constraints
has nothing to check: it runs, and nothing is logged. A registered command that declares
constraints and has no introspection refuses the start, naming the command: annotate it, declare a
`BeanValidationInterceptor` bean of your own over a validator that reads classes by reflection
(Hibernate Validator), or set `streamrune.validation-enabled=false`. Micronaut's validator checks a
constraint on a type argument (`List<@NotBlank String>`, `Map<String, @Min(1) Integer>`) and a
cascade through one (`List<@Valid Line>`), and a constraint a command inherits from an interface,
only when `micronaut-validation-processor` compiled the command, as the build file above declares
it; an introspected command with such a constraint compiled without the processor refuses the
start, naming the processor. The Micronaut Gradle plugin
also adds the processor by itself when the build declares a dependency of the group
`io.micronaut.validation`. A constraint on a field the introspection exposes as no property (a
field without a getter, in a class that is not a record) refuses the start too. A command the
startup check cannot see, a subtype of a registered command type that is not sealed, is logged at
`WARN` once per type instead when its constraints are skipped.

### Run it

```bash
./gradlew run
```

`GET /health` lists the `streamrune` indicator, with the state and lag of each projection; without
`micronaut-management` there is no health endpoint (see [Health checks](production.md#health-checks)).

## Encryption at rest

In an integration, encryption is three things and no code beyond them: the `@Encrypted`
annotation on the personal data, the properties that switch an engine on, and a `SnapshotPurger`
bean. An event that carries encrypted data is registered in the `EventTypeRegistry` bean like any
other event. The plain-Java builder of the quick start's
[Encryption-at-Rest](../QUICKSTART.md#9-encryption-at-rest-crypto-engine) section does not apply;
the engines and their options are listed there and in the [configuration reference](configuration.md).

Annotate the field on the event and on every command that carries it (a failed command is stored
in the dead-letter queue, and only its own `@Encrypted` components are encrypted there).
`subjectId` names the component that holds the subject the key belongs to:

```java
package com.example;

import org.streamrune.core.Command;
import org.streamrune.core.crypto.Encrypted;

public record RegisterCustomer(
    String customerId,
    @Encrypted(subjectId = "customerId") String email
) implements Command {}
```

```java
package com.example;

import org.streamrune.core.DomainEvent;
import org.streamrune.core.crypto.Encrypted;

public record CustomerRegistered(
    String customerId,
    @Encrypted(subjectId = "customerId") String email
) implements DomainEvent {}
```

Switch the file-system engine on, on Quarkus:

```properties
streamrune.crypto.filesystem.enabled=true
# A directory the application may write to; ./keys is resolved against the working directory.
streamrune.crypto.filesystem.key-directory=./keys
```

and on Micronaut:

```yaml
streamrune:
  crypto:
    filesystem:
      enabled: true
      key-directory: ./keys   # a directory the application may write to
```

The engine creates the directory when it writes the first key. In production keep the keys in a
directory of their own, outside the working directory; the default is `/var/lib/streamrune/keys`.

With an engine on, the application also declares a `SnapshotPurger` bean, or it does not start:

```java
// Quarkus: in OrderConfiguration above
@Produces
@Singleton
SnapshotPurger snapshotPurger(BackendStores stores) {
    return stores.snapshotPurger(subjectId -> List.of());   // OrderState holds no personal data
}

// Micronaut: in OrderFactory above
@Singleton
SnapshotPurger snapshotPurger(BackendStores stores) {
    return stores.snapshotPurger(subjectId -> List.of());
}
```

(`java.util.List`, `org.streamrune.core.backend.BackendStores`,
`org.streamrune.core.gdpr.SnapshotPurger`.) What the mapping returns when a state does hold personal
data is in the quick start's [Auto-Configuration](../QUICKSTART.md#auto-configuration).

## What every integration application also needs

- **A `SnapshotPurger` bean once a crypto engine is on.** With a crypto engine enabled, the
  integration builds a `ForgetSubjectService`, and the application does not start until it declares
  a `SnapshotPurger` bean (see *Encryption at rest* above) or sets
  `streamrune.gdpr.snapshot-purge=none`, which is only for an application that has never stored a
  snapshot.
- **A Bean Validation provider, or `streamrune.validation-enabled=false`, once a command declares
  constraints.** The integrations register a command-validation interceptor by default. On Spring
  Boot and Quarkus without a provider on the classpath (`spring-boot-starter-validation`,
  `quarkus-hibernate-validator`), a registered command type that declares a constraint, or
  `@Valid`, refuses the start: the refusal names the command types (the first three, and how many
  more) and why the provider could not be bootstrapped. Add a provider, or set the property to
  `false` to run those commands without their constraints checked. The check inspects each
  registered command type and the permitted subtypes of a sealed one; the subtypes of an interface
  or abstract class that is not sealed cannot be listed, so a start that registers one logs a `WARN`
  naming it: seal it, or add a provider. Otherwise an application whose commands declare no
  constraint starts and logs one `INFO` line that command validation has nothing to check. In a
  native image the check reads only what the image registers for reflection: a command type whose
  fields are not registered is treated as declaring no constraint, so keep a provider there
  (`quarkus-hibernate-validator` registers what it reads), or register the command types for
  reflection. With a provider, the check holds each command that declares constraints against the
  `Validator` the interceptor uses: on Quarkus, a command outside Quarkus' index is unknown to it and
  refuses the start (see *Command validation* in the Quarkus section). On Micronaut see *Command
  validation* above.
- **Reads that may trail writes.** Projections apply events after the command has committed; see
  [Reading your own write](../QUICKSTART.md#reading-your-own-write).

## Where the three differ

| | Spring Boot | Quarkus | Micronaut |
|---|---|---|---|
| Switches read when the application is built | none | `streamrune.query-cache.enabled`, `streamrune.sse.enabled` and `streamrune.crypto.<engine>.enabled`: set them in `application.properties`, not in the environment of the running application | none |
| Several beans of one type | `@Primary` picks one | `@Alternative` with a `@Priority` picks one | `@Primary` picks one |
| `@RequirePermission` with the default resolver | authorities without the prefix `ROLE_` are the permissions | denied: the resolver knows roles only | denied: the resolver knows roles only |
| Health check | needs a `DataSource` bean; not part of the readiness group until you add it | part of readiness; works without a `DataSource` | needs a `DataSource` bean; part of readiness |
| Details in the health answer | nested | flat keys such as `subscription.orders.lag` | nested |
| Runners started by the application itself | no switch | no switch | a property, see [Lifecycle](../../streamrune-integration/streamrune-micronaut/README.md#lifecycle) |

On all three, call StreamRune outside a transaction of the framework
([why](production.md#postgresql-setup)).

The [configuration reference](configuration.md) lists every `streamrune.*` property, and the
[ecommerce demo](https://github.com/StreamRune/streamrune-ecommerce-demo) (a separate repository)
runs one application on all three frameworks.
