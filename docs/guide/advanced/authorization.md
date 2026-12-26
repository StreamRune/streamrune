# Authorization

## When to use

Use `CommandAuthorizationPolicy` when you need to enforce who can execute which commands.

Use it for coarse-grained authorization based on command type and user identity. For fine-grained resource-level checks, load aggregate state first and validate in the decider.

Do **not** use it for authentication — StreamRune assumes the HTTP layer has already authenticated the user and populated `StreamRuneContext.CURRENT` with a `UserId`.

Do **not** use `CommandAuthorizationPolicy.allowAll()` in production — it is a test utility.

## How it works

`CommandAuthorizationPolicy` is a `@FunctionalInterface` with `void authorize(UserId userId, Command command)`.

`AuthorizationCommandInterceptor` is a `CommandInterceptor` that calls the policy in `before(ctx)` before every command reaches the decider.

The `UserId` is read from `StreamRuneContext.CURRENT` (a `ScopedValue<RequestContext>`). If unbound (anonymous request), `userId` is `null`. On Micronaut a route can run on a thread outside the request filter's binding (a body that arrives after the request head, an `@ExecuteOn` controller); the module's command bus binds the request's context there before the interceptors run — see the [Micronaut README](../../../streamrune-integration/streamrune-micronaut/README.md#context-propagation).

### Where the identity comes from (security)

`RequestContext.userId` is the identity every authorization check trusts — `CommandAuthorizationPolicy`, `@RequireRole`/`@RequirePermission` and `Authorization.requireOwner(...)` — and the user id the command audit records. The HTTP integrations derive it from each request with one rule, `RequestIdentityPolicy`, which **fails closed**: the client-supplied `X-User-Id` header is an identity only when you say so explicitly. The mode is fixed at startup by two inputs — whether an `AuthenticatedUserResolver` is available, and `streamrune.security.trust-user-id-header`:

| Mode | When | `RequestContext.userId` | `X-User-Id` header | `X-User-Role` header |
|---|---|---|---|---|
| **Authenticated principal** | an `AuthenticatedUserResolver` is available (Spring Security on the classpath, the Quarkus/Micronaut security integration, or your own bean) and the flag is `false` | the authenticated principal; `null` for an unauthenticated request | ignored; a header naming a different user is logged (sanitized) | ignored; no baggage `role` |
| **Trusted gateway** | `streamrune.security.trust-user-id-header=true` (with or without a resolver) | the header value; `null` when the request carries `X-User-Id` more than once | **the identity** | **baggage `role`**; none when the request carries it more than once |
| **Anonymous** | neither | always `null` | ignored, nothing logged per request | ignored; no baggage `role` |

The integration logs the mode once at startup. More than one `AuthenticatedUserResolver` bean (without a primary one) fails startup on every integration rather than leaving the mode to chance.

**Trusted-gateway mode** is for a service that sits behind a gateway which authenticates the caller and forwards the user. Turn the flag on only when **all** of these hold, because the framework cannot check them:

- the gateway authenticates every request it forwards;
- the gateway **overwrites** `X-User-Id` with the authenticated id, and **strips** any `X-User-Id` a client sent (including on unauthenticated routes);
- the gateway does the same for `X-User-Role`: it forwards the caller's role or strips the header, never a client's value (the header becomes baggage `role`, see below);
- the service is reachable only through the gateway (no direct port, no second ingress).

If any of them fails, any client can act as any user.

**The contract covers the identity and the role, and no other header.** `X-Correlation-Id`, `X-Trace-Id` and the allow-listed W3C `baggage` entries are caller-supplied in every mode, this one included: a gateway forwards its caller's values or its own, and the framework treats them as tracing data. Never address, authorize or deduplicate anything by them. A correlation id is stored exactly as received (of a repeated `X-Correlation-Id` or `X-Trace-Id` header the first value is the header, on the three integrations alike), with one exception: a value that starts with `streamrune:` is the form of the correlation ids the framework binds for a saga's commands (`streamrune:saga:<sagaType>:<sagaId>`), and the request filters answer `400 Bad Request` — the same plain-text answer on Spring, Quarkus and Micronaut, written by the filter with no error dispatch — to a request that carries one — as they do to a correlation id, trace id or user id that is longer than 255 characters or holds a control character. A gateway or an upstream service that forwards the correlation id of a saga-caused event it consumed is refused as well; it sends an id of its own. [What a client controls in event metadata](../production.md#what-a-client-controls-in-event-metadata) lists every metadata field and who can set it.

**A repeated `X-User-Id` is anonymous.** Every entry point — the request filter and the SSE endpoint, on all three integrations — hands the policy every `X-User-Id` value the request carried, as received (one value that contains a comma stays one value). In trusted-gateway mode a request with more than one value resolves to `null`, so a gateway that appends its value after the client's instead of replacing it fails closed instead of letting whichever value an API happens to return first become the identity. In authenticated-principal mode the principal still decides, and each disagreeing value is logged.

**The flag overrides an authenticated principal.** With the flag on, an `AuthenticatedUserResolver` is never consulted, even when one is configured: an authenticated user who can reach the service directly can act as whoever the header names. The startup line names the resolver the header overrides, so this combination is visible in the log.

**`X-User-Role` is read only behind a trusted gateway.** Baggage `role` is written into the plaintext, append-only metadata of every event a request produces, so one rule sets it — `RequestIdentityPolicy.applyRole`, identical in the three request filters. In trusted-gateway mode it is the `X-User-Role` header, which the gateway owns exactly as it owns `X-User-Id`; a header sent more than once is no role. In the authenticated-principal and anonymous modes the header is ignored and the request has no `role` — not even the principal's roles from your `UserRoleResolver`: verified authorities are the request context's captured `authority` (see [Commands that execute off the request thread](#commands-that-execute-off-the-request-thread)), which is never persisted. A W3C `baggage: role=` entry never reaches the key in any mode (`role` is not a default allow-listed baggage key, and listing it in `streamrune.metadata.baggage-allowlist` changes nothing). The framework never authorizes on baggage `role`; derive authorities from the authenticated identity through a `UserRoleResolver`. A resolver that reads baggage `role` trusts the gateway, which holds only in trusted-gateway mode.

**Anonymous mode is safe but cannot authorize.** Every request runs without a user, so `Authorization.requireOwner(...)` and a policy that checks `userId == null` deny. To catch the misconfiguration early, **startup is refused** when a command bus carries an identity-consuming authorization interceptor — `AuthorizationCommandInterceptor` (registered for a `CommandAuthorizationPolicy` bean) or `AnnotationAuthorizationInterceptor` (registered for a `UserRoleResolver` bean) — and the mode is anonymous. The check reads the interceptor chain of every `VirtualThreadCommandBus` bean, the one the integration builds or one you build yourself, so an interceptor you hand to your own bus counts and an interceptor bean your bus leaves out does not. The error names the interceptors and both remedies: add the security module (or an `AuthenticatedUserResolver` bean), or set the trusted-gateway flag. The rule applies only where the integration derives identities from HTTP requests (a servlet application for Spring, a Quarkus REST application for Quarkus); a headless worker is not checked. Micronaut checks wherever its `StreamRuneContextFilter` is a bean, and because `streamrune-micronaut` brings the Netty HTTP server that is every Micronaut application that has not replaced the filter. The SSE endpoint is not a startup signal: its `SseAuthorizer` receives a request context with no user id for an anonymous caller (`caller.userId() == null`; the context itself is never `null`), which an ownership check that tests the user id first denies.

Every place that derives a user from a request resolves through the same policy: the request filter that binds `RequestContext`, and the SSE endpoint, whose `SseAuthorizer` receives the request context a command from that request would run under — the same `userId()` and the same captured `authority()`. The endpoint resolves the caller through the policy itself and hands the request context over only when the two agree; otherwise it answers `403` without asking the authorizer. The rule is identical in the Spring, Quarkus and Micronaut integrations. On Micronaut, Micronaut Security with `micronaut.security.enabled=false` counts as absent — its beans are not created, so there is no principal to resolve.

If authorization fails, the policy throws `AuthorizationException`. The command never executes.

**Auto-registration:** in Spring, Quarkus, and Micronaut, registering a `CommandAuthorizationPolicy` bean causes `AuthorizationCommandInterceptor` to be auto-registered. No additional wiring needed.

## Quick example

```java
// Role-based: only ADMIN role can cancel orders
@Bean
public CommandAuthorizationPolicy authorizationPolicy(RoleRepository roles) {
    return (userId, command) -> {
        if (command instanceof CancelOrder) {
            if (userId == null) throw new AuthorizationException("Authentication required");
            if (!roles.hasRole(userId.value(), "ADMIN")) {
                throw new AuthorizationException("Only admins can cancel orders");
            }
        }
    };
}
```

## Full example

```java
// Users can only update their own profile
@Bean
public CommandAuthorizationPolicy authorizationPolicy() {
    return (userId, command) -> {
        if (userId == null) {
            throw new AuthorizationException("Authentication required to execute: "
                + command.getClass().getSimpleName());
        }
        if (command instanceof UpdateUserProfile update) {
            if (!update.userId().equals(userId.value())) {
                throw new AuthorizationException(
                    "User " + userId.value() + " cannot update profile of " + update.userId());
            }
        }
    };
}

// Binding the UserId yourself — only needed at an ingress the shipped request filters do not
// cover (they bind the context for every HTTP request already). Use fromRequest(...), never the
// RequestContext constructor, for values that just arrived from outside: it is the only factory
// that enforces the id bound (at most 255 characters, no control characters) on the trace,
// user and correlation ids and refuses a correlation id with the reserved "streamrune:" prefix,
// and it rejects a violating value with IllegalArgumentException before any command runs. Answer
// that exception with 400, as the shipped filters do. The constructor skips those checks on
// purpose — it is the reconstruction path for ids already at rest (DLQ replay, saga dispatch).
StreamRuneContext.RequestContext context = StreamRuneContext.RequestContext.fromRequest(
    null,                                            // traceId (from OTel), nullable
    UserId.of(principal.getName()),                  // userId — the authenticated principal
    CorrelationId.of(UUID.randomUUID().toString()),  // correlationId (required)
    Instant.now(),                                   // timestamp (required)
    Map.of());                                       // baggage
ScopedValue.where(StreamRuneContext.CURRENT, context)
    .run(() -> commandBus.execute(new UpdateUserProfile(userId, newName)));
```

A context bound this way carries no captured authority, so `executeAsync` of an authz-gated command
fails closed — see [Commands that execute off the request thread](#commands-that-execute-off-the-request-thread).

A context built with the plain constructor from request values is not checked at all. It must not
carry a correlation id with the reserved `streamrune:` prefix: the command and query buses refuse a
dispatch bound to one that is not a bound saga origin's, with `ReservedCorrelationIdException`,
before any interceptor, authorizer or audit store is reached — the request then fails at its first
command or query instead of at the edge.

Test utilities:

```java
CommandAuthorizationPolicy.allowAll()
CommandAuthorizationPolicy.denyAll("Not allowed in tests")
```

## Configuration

Authorization itself is code-based; the properties set where the request identity comes from and how an unhandled denial is answered over HTTP. Defaults are written as the [configuration reference](../configuration.md#how-defaults-are-written) describes.

| Property | Default | Meaning |
|---|---|---|
| `streamrune.security.trust-user-id-header` | `false` | `true` selects the trusted-gateway mode: `X-User-Id` is the identity. See [Where the identity comes from (security)](#where-the-identity-comes-from-security). |
| `streamrune.web.authorization-exception-mapping.enabled` | `true` | `false` leaves an unhandled denial to the web framework, which answers `500`. See [HTTP status of a denial](#http-status-of-a-denial). |

| Framework | Trigger | What happens |
|---|---|---|
| Spring | `@Bean CommandAuthorizationPolicy` defined | `AuthorizationCommandInterceptor` auto-registered by `StreamRuneAutoConfiguration` |
| Quarkus | `@ApplicationScoped CommandAuthorizationPolicy` bean | `StreamRuneProducers` conditionally produces `AuthorizationCommandInterceptor` |
| Micronaut | `@Singleton CommandAuthorizationPolicy` bean | `StreamRuneMicronautModule` registers the interceptor automatically |

## Annotation-based authorization

For the common case — "this command type requires role X" or "permission Y" — you don't need to write a policy at all. Declare the requirement with an annotation on the command type.

### The annotations

Both live in `org.streamrune.core`, target `TYPE` (`@Target(ElementType.TYPE)`), and are retained at runtime:

- `@RequireRole(String... value)` — the caller must have **at least one** of the listed roles (OR logic).
- `@RequirePermission(String... value)` — the caller must have **at least one** of the listed permissions (OR logic).

When **both** are present on a command, **both** must be satisfied (AND across the two annotations; OR within each).

```java
// Single role
@RequireRole("ADMIN")
public record CancelOrder(String orderId, String reason) implements OrderCommand {}

// Either role suffices (OR)
@RequireRole({"ADMIN", "MANAGER"})
public record RefundOrder(String orderId) implements OrderCommand {}

// Permission-based
@RequirePermission("orders:cancel")
public record ForceCancelOrder(String orderId) implements OrderCommand {}

// Both required (AND): caller needs the ADMIN role *and* the orders:purge permission
@RequireRole("ADMIN")
@RequirePermission("orders:purge")
public record PurgeOrder(String orderId) implements OrderCommand {}
```

The annotation may sit on the command record **or on any interface or superclass in its hierarchy** — so a `@RequireRole("ADMIN")` on a shared sealed command interface applies to every permitted record. Lookup is performed via `AuthorizationAnnotations`; the declaration nearest to the command class wins. Two different declarations of one annotation at the same distance, such as two interfaces the command implements, have no nearest one: with the enforcing interceptor in the chain, `build()` refuses the command and names both. Declare the annotation on the command itself.

```java
@RequireRole("ADMIN")
public sealed interface AdminCommand extends Command
    permits CloseAccount, PurgeData {}
```

### How it works

`AnnotationAuthorizationInterceptor` (a `CommandInterceptor`) enforces the annotations in `before(ctx)`, before the command reaches the decider:

1. If the command type carries no annotations, the interceptor is a no-op.
2. Otherwise it reads the caller's `UserId` from the request context. If no user is authenticated, it throws `AuthorizationException("Authentication required")`.
3. It resolves the caller's authorities via a `UserRoleResolver` and checks them against the required roles/permissions. On a mismatch it throws `AuthorizationException`.

**An annotation nothing enforces is refused.** Without the interceptor the annotations would be ignored and the command would run unguarded, so `VirtualThreadCommandBus.Builder.build()` refuses a bus whose registered command types declare `@RequireRole`/`@RequirePermission` — on the type, on a supertype, or on a permitted subtype of a sealed registered type — while no `AnnotationAuthorizationInterceptor` is among its interceptors. The check reads what that builder was given, so a bus you build by hand is held to it exactly like the one an integration assembles. Each integration also resolves every command bus at startup, so the refusal stops the application from starting instead of failing its first command. An annotated subtype of a registered type that is not sealed refuses the start too: the bus knows it by its [command name](type-names.md). Your own `CommandTypeRegistry` can name a class that its `registeredTypes()` does not list. The start cannot see such a command, so its dispatch throws the same `IllegalStateException`, before an interceptor or the decider runs, and nothing is stored. An application that checks the roles in another layer registers an `AnnotationAuthorizationInterceptor` with a `UserRoleResolver` that reads them from there, or removes the annotations. The interceptor is recognised as a member of the chain only — hand it to `interceptors(...)` itself, not wrapped in `CommandInterceptor.compose(...)` or a decorator of your own.

`UserRoleResolver` (`org.streamrune.core`) is a `@FunctionalInterface`:

```java
@FunctionalInterface
public interface UserRoleResolver {
    UserAuthority resolve(UserId userId);   // userId is never null
}
```

`UserAuthority` (`org.streamrune.core`) is an immutable record of the caller's roles and permissions:

```java
public record UserAuthority(Set<String> roles, Set<String> permissions) { ... }
```

### Per-framework wiring

Each integration **auto-produces** a native `*SecurityUserRoleResolver` (reading its framework's security context) and the `AnnotationAuthorizationInterceptor` that consumes it — no wiring needed once the framework's security module is on the classpath.

| Framework | Default resolver | Interceptor |
|---|---|---|
| Spring | `SpringSecurityUserRoleResolver` (reads `SecurityContextHolder`) | `AnnotationAuthorizationInterceptor` auto-registered when a `UserRoleResolver` bean is present |
| Quarkus | `QuarkusSecurityUserRoleResolver` (reads `SecurityIdentity`) | produced when a `UserRoleResolver` is available |
| Micronaut | `MicronautSecurityUserRoleResolver` (reads `SecurityService`) | produced when a `UserRoleResolver` bean is available |

**The default resolvers do not know permissions alike.** Spring's takes an authority `ROLE_x` as the
role `x` and every other authority as a permission. Quarkus' and Micronaut's read roles only and
return no permission, so every `@RequirePermission` command is denied until you supply a resolver
that returns permissions.

**To override**, supply your own `UserRoleResolver` bean — a database lookup, an external authorization service, whatever fits. The native resolvers are registered `@ConditionalOnMissingBean` (Spring) / `@DefaultBean` (Quarkus) / `@Requires(missingBeans = ...)` (Micronaut), so your bean takes precedence and the interceptor uses it instead.

```java
// Spring: override the default resolver with a database-backed one
@Bean
public UserRoleResolver userRoleResolver(RoleRepository roles) {
    return userId -> new UserAuthority(
        roles.rolesFor(userId.value()),
        roles.permissionsFor(userId.value()));
}
```

### Annotations vs. `CommandAuthorizationPolicy`

Reach for the annotations when the rule is "who may run this command type." Reach for a programmatic `CommandAuthorizationPolicy` when the check depends on the command's *payload* (e.g. "users may only update their own profile") — the annotations only see the command type, not its field values. The two layers are complementary and can both be active at once.

## Ownership checks in `Decider.guard`

The interceptors run before any state is loaded, so they cannot answer "does this caller own this aggregate". `Decider.guard(command, state)` can: it runs after the state is loaded and before `decide`, and an `AuthorizationException` it throws rejects the command. `Authorization` (in `streamrune-core`) provides the checks:

```java
@Override
public void guard(OrderCommand command, OrderState state) {
    if (command instanceof CreateOrder) {
        return; // aggregate does not exist yet, nobody owns it
    }
    Authorization.requireOwnerOrSaga(state.ownerId()); // the owner, or a saga
}
```

| Check | Passes when | Use it for |
|---|---|---|
| `Authorization.requireOwner(ownerId)` | the bound user equals `ownerId` | a command no saga may ever issue |
| `Authorization.requireOwnerOrSaga(ownerId)` | a saga dispatched the command, or the bound user equals `ownerId` | every command a saga may send to the aggregate, forward or compensation |

Both deny an unauthenticated caller and a `null` owner outside a saga, so branch on the creation command: `guard` also runs for it, on `initialState()`, where no owner is set yet.

**A saga-dispatched command carries no user** (next section), so `requireOwner` denies it, with a message naming that cause. That denial is a permanent rejection: a forward command's rejection compensates the saga's flow, and a rejected compensation leaves the saga `FAILED` with its undo never run. `StreamRuneContext.isSagaDispatch()` reports whether a saga dispatched the current command, for a guard that needs its own branch.

## HTTP status of a denial

An `AuthorizationException` that leaves a controller or a resource method and that your application
does not handle is answered by the Spring, Quarkus and Micronaut integrations, the same on the three:

```
HTTP/1.1 403 Forbidden
Content-Type: text/plain;charset=UTF-8

Forbidden
```

The message of the exception can name the role or the permission the caller lacks, so it is never
part of the response. It is logged once, at `DEBUG`.

**Your handler answers first.** An exception handler of your application that matches the exception
answers instead: one for `AuthorizationException`, one for a supertype (`DomainException`,
`RuntimeException`, `Exception`, `Throwable`) or one local to the controller.

| Framework | Your handler |
|---|---|
| Spring | an `@ExceptionHandler` method of the controller or of a `@ControllerAdvice`, or a `HandlerExceptionResolver` bean |
| Quarkus | an `ExceptionMapper` provider or a `@ServerExceptionMapper` method, whatever its priority |
| Micronaut | an `ExceptionHandler` bean or an `@Error` method |

So if you map `DomainException`, to `422` for example, a denial gets that status too, because
`AuthorizationException` is a `DomainException`. Map `AuthorizationException` as well to tell the two
apart:

```java
@RestControllerAdvice
class ApiErrors {

    @ExceptionHandler(DomainException.class)
    ResponseEntity<String> rejected(DomainException e) {
        return ResponseEntity.unprocessableEntity().body(e.getMessage());
    }

    @ExceptionHandler(AuthorizationException.class)
    ResponseEntity<String> denied(AuthorizationException e) {
        return ResponseEntity.status(HttpStatus.FORBIDDEN).body("Forbidden");
    }
}
```

**Where it applies.** The answer is part of Spring MVC, Quarkus REST and the Micronaut HTTP server:

- A Spring WebFlux application and a Quarkus application on RESTEasy Classic (`quarkus-resteasy`)
  get no `403` from the integration. There an unhandled denial ends in the `500` of the web framework
  unless you map it.
- A denial thrown outside a controller or a resource method, in a servlet filter for example, is not
  mapped.
- Only the handlers in the table count as yours. Code that shapes an error response after them does
  not see the denial, because the integration has answered it: a servlet filter that catches the
  exception, Spring Boot's error page with its `ErrorController` and `ErrorAttributes`, Micronaut's
  `ErrorResponseProcessor` and its `@Error(status = ...)` methods, a Vert.x failure handler. If you
  shape a denial in one of these places, map the exception or turn the answer off.
- The body is plain text, also when your application answers every other error as JSON. Map the
  exception to give a denial the format of your other errors.

**A caller without an identity gets `403` too.** "Authentication required" and "the role is missing"
are the same exception type, so the integration cannot answer the first with `401`. Let your security
layer refuse an unauthenticated request before it reaches the controller, or map the exception
yourself.

**Futures.** A returned `CompletableFuture` or `CompletionStage` that completes with a denial is
answered like a thrown one. A method that waits for the result itself throws a wrapper around the
denial: a `CompletionException` from `join()`, an `ExecutionException` from `get()`. Spring looks for
the denial inside nested wrappers, Micronaut inside one. Quarkus REST does not look inside, so the
answer there is `500`: return the stage instead of waiting for it.

**Turning it off.** `streamrune.web.authorization-exception-mapping.enabled=false` leaves an unhandled
denial to the web framework, which answers `500`. It is read when the application runs; an
application processed by Spring's ahead-of-time engine, as every Spring native image is, takes the
value of the build.

## Saga-dispatched commands run as the system principal

**A command a [saga](saga.md) dispatches — forward or compensation — runs with no bound user.** Sagas dispatch from a subscription poll thread, a `SagaTimeoutRunner` thread, or the `SagaCompensationRetrySweeper` thread; none of these bind a `StreamRuneContext` user, because no logged-in user drives a timeout or a crash-resume. A saga acts as the **system**, not an end user.

So **both** authorization interceptors treat commands dispatched under `StreamRuneContext.SAGA_OWNED` (bound by `SagaCommandDispatch` around every saga-issued command) as the **trusted saga-system principal**: `AnnotationAuthorizationInterceptor` bypasses the per-user `@RequireRole`/`@RequirePermission` check, and `AuthorizationCommandInterceptor` does not consult the `CommandAuthorizationPolicy` at all. This is the default, and it is what stops a `@RequirePermission("payments:refund")` gate — or a policy written in the documented `if (userId == null) throw new AuthorizationException(...)` shape — from rejecting a saga's `RefundPayment` compensation and silently abandoning the undo (no DLQ entry, looking like a legitimate rejection).

> Do not special-case anonymous callers in a `CommandAuthorizationPolicy` to let saga commands through: the marker-scoped bypass already covers them, and an anonymous-caller exception would admit *every* unauthenticated command. Both interceptors share one implementation of the marker test and the skip record.

- **Opt-out:** `new AnnotationAuthorizationInterceptor(resolver, /* honorSagaSystemPrincipal= */ false)` and `new AuthorizationCommandInterceptor(policy, /* honorSagaSystemPrincipal= */ false)` enforce per-user authz even for saga-dispatched commands. If you opt out, **saga commands must not carry `@RequireRole`/`@RequirePermission`** and your policy must permit `userId == null`, or their compensation fails closed. See [saga.md → Authorization and saga-dispatched commands](saga.md#authorization-and-saga-dispatched-commands).
- The bypass is scoped strictly to the saga's own command; an ordinary `bus.execute(...)` on an unauthenticated thread still fails closed.
- **One rule for both system principals: the exemption belongs to the command while its dispatch runs.** The saga principal belongs to the saga's own command, and the `dlq-replay` principal (below) to the replayed command: to the dispatch of that command, the instance or a copy of its class under its key, for as long as that dispatch runs, and again to a later dispatch of it after one returned — a decorator in front of the bus that retries it after a transient failure dispatches it as the saga's (or the replay's) again. Nothing dispatched while such a dispatch runs gets the exemption: a command an interceptor, an inline projection or a listener dispatches on the same thread, through `executeAsync`, or on another bus, whatever it equals and whatever key it carries, runs with `StreamRuneContext.isSagaDispatch()` `false` and is authorized as the bound user. A decorator's own command of another class is not the principal's command either, even under its key. The rule is `VirtualThreadCommandBus`'s: it keeps or clears the markers per dispatch, and a command bus of another kind, or code that reads `StreamRuneContext.isSagaDispatch()` outside a dispatch, sees the marker as the saga dispatch bound it.
- **A command dispatched while a saga's command runs.** On a saga's background thread (a subscription poll, the timeout runner, the compensation sweeper, an operator's `SagaDeadLetterReplayer` call on a thread with nothing bound) no user is bound, so a command that needs a role or a permission is refused (`Authentication required`). When an operator drives the step from a request — `SagaDeadLetterReplayer.replayAll`, `replay`, `resumeFaulted` or `compensateFaulted` called by an admin endpoint — the saga dispatch binds the operator's user and captured authority, and such a command is authorized as the operator: it runs when the operator holds the role. It keeps the saga's dispatch cause: its events carry the saga's origin at the saga's own hop, so they reach the saga as replies to its own commands, and its failure is not dead-lettered — it fails to its caller.
- **What this costs.** A refusal not caught in an interceptor's `before()` fails the saga's command itself: a forward command is then a business rejection and the flow compensates; a compensation command leaves the saga `FAILED` with its undo not run. In an inline projection the refusal is logged and swallowed, and the follow-up is not run. A follow-up that needs the saga's authority is a command the saga's `handle` returns, not one an interceptor or a projection dispatches.
- **Every skip is recorded.** The interceptor logs the command id, the command type and the system principal it ran under (`saga`), attributed to whichever interceptor skipped — WARN the first time a given command type executes unchecked in a process, DEBUG afterwards, so a saga-heavy deployment gets an inventory rather than a flood. If there is no such record, the per-user check ran.
- **The ownership check in `Decider.guard` is yours to choose.** The interceptors' bypass does not reach `guard`: use `Authorization.requireOwnerOrSaga(...)` for the commands a saga sends, as shown in [Ownership checks in `Decider.guard`](#ownership-checks-in-deciderguard). A saga acts with the system's authority, so authorize the user command that starts its flow — a saga that takes its target from an event payload acts on whichever aggregate the payload names.

## Commands that execute off the request thread

Two supported paths execute a command on a thread other than the one that submitted it, and both interact with authorization:

| Path | Thread | How authorization is decided |
|---|---|---|
| `bus.executeAsync(command)` | a fresh virtual thread per call | the authorities **captured at the request edge** and carried in `RequestContext` |
| `DeadLetterRetryRunner` replay | the runner's poll thread, or for `retry(CommandId)` a fresh virtual thread it waits for — never the caller's | the resolver, if it can answer there; otherwise the recorded **DLQ-replay system principal** |

**Why this needs machinery at all.** Each shipped `*SecurityUserRoleResolver` reads its framework's request-scoped security state — Spring's `SecurityContextHolder` (a `ThreadLocal`), Quarkus's request-scoped `SecurityIdentity`, Micronaut's `SecurityService`. None of that follows a command onto another thread, and Quarkus's request scope cannot be revived off-request at all. Calling such a resolver there returns `UserAuthority.EMPTY`, which is indistinguishable from an honest "this user has no roles": treating it as a denial rejects a caller who was authorized a millisecond earlier and, worse, makes a dead-lettered command fail every retry until it ages out — a legitimate business operation lost, with the logs blaming authorization. Treating it as permission would be an authorization bypass.

**`UserRoleResolver.requiresRequestContext()`** is how a resolver says which of the two it is. It defaults to `false` — a resolver that is a pure function of the `userId` (a database lookup, a static map, a claims decoder) already works on any thread and keeps its exact behaviour, including denying a DLQ replay for a user whose roles were revoked while the entry sat in the queue. The three shipped resolvers override it to `true`, which turns on two things:

1. **Request-edge capture.** Each integration's request filter calls the resolver once per authenticated request and stores the answer on `RequestContext.authority()`. `executeAsync` already re-binds the whole request context onto its virtual thread, so the decision travels with it and async authorizes exactly as synchronous execution does. A resolver returning `false` is never called at the request edge, so an expensive custom resolver pays nothing.
2. **DLQ-replay system principal.** On a replay the resolver provably cannot answer, so the replayed command executes under a recorded system principal instead of being denied. This is safe because a command can only reach the command dead letter queue *after* passing this interceptor — `before()` throwing never reaches the code that publishes, and `AuthorizationException` is a `DomainException`, which the default DLQ-eligibility predicate excludes anyway. The replay completes work that was already authorized; it never admits new work — while a stored command name stays with the class it was stored for. The entry carries a name, and the class a replay runs is the one the registry gives that name when the replay runs: a name handed to another class of the same aggregate (a pin on the wrong class, or a removed command's name reused) replays its entries as that class, under this principal, without that class's check (see [Same simple name twice](type-names.md#same-simple-name-twice)).

   **Only the replayed command.** A dispatch that is the replayed command — the instance the runner hands the bus, an equal copy of the same class, or a copy of its class presented under the replay's key — claims the replay for its run; a later dispatch of it, after that one returned, claims it again (a decorator's retry). A command dispatched while that command runs (from an interceptor, an inline projection or process manager, a listener on the same thread, `executeAsync`, or another bus), whatever it equals and whatever key it carries, is a dispatch like any other: it is authorized as the user the replay binds, the one its dead-letter entry recorded, and with a request-scoped resolver, which cannot answer on the replay thread, it is denied at once with an `AuthorizationException` that says so, without the resolver being asked; it never runs as the system principal. Its failure is dead-lettered as an entry of its own, as any command's is. An entry that recorded no user replays with none, and such a command is refused (`Authentication required`).

   **What this costs, and the ways out.** Under the three shipped resolvers a replay cannot complete an authorization-gated follow-up that its command dispatches on its own thread. Dispatched from an interceptor's `before()` and not caught, the denial fails the replayed command on every attempt; dispatched from an inline projection, it is logged and swallowed, the replay is `REPLAYED` and the follow-up is not run. Dispatch such a follow-up from a saga, which runs it as the saga principal; use a resolver that is a pure function of the user id, which answers on the replay thread; or enforce the rule in the decider's `guard` instead of an annotation.

   **A decorator between the runner and the bus.** The replay is recognised only through what reaches the bus: the instance, an equal copy, or a copy of its class under the replay's key. A decorator dispatches under the key nothing but the command it was handed: its own command of another class under the key, on this bus or another, is refused like any command dispatched while the replay runs. A decorator that hands the bus another command, unequal and without the key (a runner over it replays unkeyed unless the decorator reports `supportsIdempotentExecution()`), makes an ordinary dispatch of it: authorized as the entry's user, denied under a request-scoped resolver, dead-lettered as a new entry when it fails, and not checked against the entry's stream. Forward the command instance or the key.

The captured authority is **process-local and never persisted**. The dead letter queue stores the user, correlation and trace ids — not a role set — so a grant can never outlive the process that resolved it, be replayed from a database row after the user's roles changed, or be forged by anything that can write the table.

- **Opt-out:** `new AnnotationAuthorizationInterceptor(resolver, honorSagaSystemPrincipal, /* honorDlqReplaySystemPrincipal= */ false)` consults the resolver on the replay thread regardless. With a request-scoped resolver that means every authz-gated dead-lettered command is rejected on every attempt and lost when its ladder runs out. Choose it only if dead-letter rows can be written by something other than the command bus and that risk outweighs losing legitimate commands.
- **Every skip is recorded**, WARN on every occurrence: the replay's command id, the command type and the resolver that could not answer. The replay runs as the user its dead-letter entry recorded, and that command id joins the record to the events and the audit row (when command auditing is on) that carry the user. The dead-letter entry is no join target: it carries the original execution's command id, and a successful replay removes it.
- **A replay with no persisted user is still denied** (`Authentication required`). The system principal is scoped to "the resolver cannot answer for *this user*", never to "no user is needed".
- **A denial by a request-scoped resolver that returned nothing** carries a diagnostic naming that cause, so "the resolver could not see a request" is distinguishable from "this user has no roles".
- If you write your own filter or bind `StreamRuneContext.CURRENT` by hand, no authority is captured and `executeAsync` of an authz-gated command fails closed. Use the shipped filter, or make your resolver a pure function of the `userId`.

## Caveats

- `UserId` is `null` for unauthenticated requests. Always null-check before accessing `userId.value()`.
- `AuthorizationException` is not retried — it propagates immediately, bypassing the `RetryPolicy`.
- The `ScopedValueFilter` (Spring) and `StreamRuneContextFilter` (Micronaut) bind `RequestContext.userId`, and `StreamRuneRequestFilter` (Quarkus) stores it in the request-scoped `StreamRuneRequestContextHolder`, from which the command bus and the query bus take it for a dispatch from a resource method (a JAX-RS filter cannot wrap the method, so nothing is bound there). On Spring the command bus and the query bus take it from the request too (`RequestAttributeContextSource`) for a `Callable` a controller returns, which runs off the servlet thread. The user is the **authenticated principal** when a resolver is available; `X-User-Id` is the identity only with `streamrune.security.trust-user-id-header=true` (trusted gateway), and without either every request is anonymous — see [Where the identity comes from (security)](#where-the-identity-comes-from-security) above for the startup rule.
- `CommandAuthorizationPolicy` receives the command typed as the `Command` marker interface — use `instanceof` pattern matching for type-safe checks.
- Authorization runs before the decider loads aggregate state. For decisions that require current state, perform the check inside the decider.
- **Saga-dispatched commands bypass per-user authz by default** in both interceptors (they run as the system principal — see above). Gate them with `Decider.guard`/domain checks, not `@RequireRole` or a `CommandAuthorizationPolicy`, or opt out explicitly. In `guard`, `Authorization.requireOwner(...)` denies every saga-dispatched command; use `Authorization.requireOwnerOrSaga(...)` for the commands a saga sends. The bypass belongs to the saga's own dispatch and does not extend to a continuation: a command a listener dispatches inside `StreamRuneContext.continuing(event)` keeps the saga's origin and its reserved correlation id and none of its authority — it runs with no user, `StreamRuneContext.isSagaDispatch()` is `false`, and both interceptors treat it like any other command without a user. A saga origin and a reserved correlation id state who caused a command; they grant nothing.
- **A custom `UserRoleResolver` that reads ambient per-request state must override `requiresRequestContext()` to return `true`**, or `executeAsync` and DLQ replay will be denied for legitimately authorized callers — see [Commands that execute off the request thread](#commands-that-execute-off-the-request-thread).

## Related guides

| Guide | What it covers |
|---|---|
| [audit.md](audit.md) | Recording who did what, when — the audit trail behind authorized commands |
| [gdpr-erasure.md](gdpr-erasure.md) | Crypto-shredding and subject erasure for GDPR Article 17 |
| [retry-and-resilience.md](retry-and-resilience.md) | `RetryPolicy`, circuit breaker, and the command dead-letter queue |
