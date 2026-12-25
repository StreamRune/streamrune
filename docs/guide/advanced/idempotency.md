# Command idempotency

## When to use

Use command idempotency when a command may be delivered more than once and you need it to *apply* at most once. Command delivery is at-least-once in practice:

- **HTTP clients retry.** A browser, mobile app, or upstream service that times out on a slow `POST` will re-send the same request — often the same logical "place order" twice.
- **Message-driven flows redeliver.** A command triggered off a broker or an event subscription (a saga dispatching commands, an integration consuming a queue) inherits the broker's at-least-once semantics.
- **The dead-letter retry runner re-dispatches.** `DeadLetterRetryRunner` re-runs a failed command. With a key the replay and the caller's own retry under that key meet at one inbox row, so the command applies once (see [A dead-lettered keyed command is pending](#a-dead-lettered-keyed-command-is-pending)); without one nothing pairs them, and a replay after a successful retry by the caller applies the command a second time — which is why the runner replays unkeyed entries only when an operator asks, by default (see [Retry and resilience](retry-and-resilience.md#which-entries-are-replayed-automatically)).

Idempotency makes those redeliveries safe: the first execution runs the decider and appends events; every later execution under the **same** `IdempotencyKey` returns the recorded result of the first, without re-running the handler or re-persisting events. This is *effectively-once* execution on top of at-least-once delivery.

Do **not** reach for idempotency keys to make a *non-deterministic* command safe — the key only deduplicates identical logical operations. Two genuinely different commands must use two different keys.

Do **not** use it as a substitute for optimistic concurrency (`expectedVersion` on the event store) — idempotency dedupes *redeliveries of one command*; the version check protects against *concurrent conflicting commands*.

## How it works

The keyed overload lives on the framework-agnostic command bus:

```java
default <C extends Command> CommandResult execute(C command, IdempotencyKey key);
```

`CommandBus.execute(command, key)` records the key atomically with the appended events, inside the same event-store transaction (`EventStore.appendWithKey`). The read and prune sides of that record live behind the `CommandInbox` SPI; the write happens in the append transaction, so a key is only ever committed together with the events it produced — there is no window in which a key is recorded but its events are not, or vice versa. On PostgreSQL an append whose key another append is claiming at that moment pauses without holding a connection and is sent again; once the other commits it is answered with the recorded result, and at most one statement timeout later it gives up with an `EventStoreException` (see [Write capacity](../production.md#write-capacity-one-global-write-lane)).

On a **cache miss** (key never seen), the bus loads state, runs `Decider.decide`, and commits the inbox row plus the events together. On a **cache hit** (key already recorded), the bus skips the handler entirely and reconstructs the prior `CommandResult` from the inbox row. A replayed result reports `idempotentReplay() == true`, so callers can distinguish a fresh execution from a deduplicated redelivery:

```java
CommandBus.CommandResult r = bus.execute(new CreateOrder("o-1", "c-1"),
                                         IdempotencyKey.of("order-create-o-1"));
if (r.idempotentReplay()) {
    // redelivery: no new events were appended; r carries the original outcome
}
StreamId stream = r.streamId();            // order:o-1
Version   v     = r.finalVersion();
```

> **An idempotent replay is a success, not a rejection.** `shortCircuited()` is `true` for *two unrelated* outcomes — an interceptor **veto** (`vetoed()`, a rejection: nothing ran) and an **idempotent replay** (`idempotentReplay()`, a success: the events were persisted by the prior execution). Branch on `CommandResult.reason()` (or the `vetoed()` / `idempotentReplay()` predicates), **not** on `shortCircuited()` alone: mapping every short-circuit onto an error would misreport an at-least-once redelivery as a `403`/`409`. Only `vetoed()` is a rejection.

**A key is bound to its command *and* its typed stream.** A recorded key may only be re-presented by the same command type targeting the same aggregate — the same aggregate type *and* the same aggregate id. A key derived from an id value shared by two aggregate types is one key: a second command presenting it for the other type is refused as a reuse. Any other combination throws `IllegalArgumentException` instead of returning the stored result, so a reused key can never hand back another command's — or another aggregate's — `streamId`, `finalVersion` and offsets. Both discriminators are checked identically on **every** path that can observe a recorded key — the three bus lookups described next and `EventStore.appendWithKey`'s claim-loser branch. The claim-loser branch is not redundant: two *concurrent* executions of one key can miss every lookup (neither inbox row is committed yet), so it is the last place their collision can be caught, and it must reach the same verdict a sequential collision does. Reuse a key only for a genuine redelivery of the same logical command.

**The command type a key is bound to is the command's registered name**, the one the bus stores in the inbox row: its simple class name unless `CommandNames` or an explicit `CommandTypeRegistry` names it otherwise (see [Event, command and saga names](type-names.md)). The bus compares a recorded name through its registry (`CommandTypeRegistry#answersTo`), so a re-send after a class rename still replays when the stored name is kept as the class's name or as an alias, and a move to another package changes nothing. The refusal is an `IdempotencyKeyConflictException`, an `IllegalArgumentException` that carries the recorded and presented names and streams. A bus stamps it with what the recorded name is to its registry: `KNOWN` (the name of a registered class — another command, or this one on another stream) or `UNKNOWN` (a name no class of this release answers to: a renamed command whose stored name was not kept). A request sees the same refusal either way; a saga's forward command quarantines the saga on an `UNKNOWN` conflict on its own stream, because it is a naming mistake a deployment fixes, and compensates on any other.

**A duplicate that overlaps its original is answered from the inbox too.** The pre-execution lookup is only the fast path for a redelivery whose original has already committed; it runs outside the aggregate lock, so two dispatches of one key that overlap both miss it. The bus therefore looks the key up again **under the aggregate lock**, before loading state, on every attempt of its retry loop: a duplicate serialized behind the original's lock — a second replica behind `PgAdvisoryLocker`, a second thread in one JVM — returns the recorded outcome the moment it acquires the lock, without running the decider. If the lock serializes nothing across processes (`LocalStripedLocker` on two replicas) and a keyed `Decider.guard`/`decide` throws anyway, the bus consults the inbox before the failure propagates: a recorded key means the decider rejected the duplicate *because the original already applied it*, and the caller receives the original's `IDEMPOTENT_REPLAY`; an unrecorded key lets the rejection propagate as the business error it is; a lookup that itself fails propagates *that* failure, with the rejection attached as a suppressed exception, because the outcome is unknown — and it is never dead-lettered, since a replay could only repeat the recorded outcome or re-run the rejected decision. A keyed duplicate is therefore never answered by re-running the decider against state its original already changed — which is what allows a saga to classify a forward command's business rejection as permanent (see [saga.md — Concurrency](saga.md#concurrency)).

> **The key namespace is caller-owned and trusted — scope it yourself.** For one command type on one stream, an idempotency key behaves as a **bearer token for the recorded result**: whoever presents it receives that execution's outcome, and their own command is deduplicated away rather than executed. That is the whole point on a redelivery — and a hazard if your keys come from untrusted input. The framework deliberately does **not** bind the inbox row to an ambient caller identity: it never sees your tenant model, and the same logical command legitimately reaches the bus under different (or absent) request contexts — the saga timeout runner and the correlated-event path share one compensation key by design, across threads that do not share a principal, so identity-scoping would either re-execute a compensation twice or reject it forever. **If your keys are derived from client input, put the authenticated principal or tenant in the key** with `IdempotencyKey.scopedTo(principal, clientKey)`. Note that authorization is unaffected either way: interceptors run on every call including a replay (see above), so a replay is authorized exactly like a first execution.

### The keyed overload is opt-in — probe before you call

On a bus with no inbox configured, the keyed `execute(command, key)` throws instead of executing: the shipped `VirtualThreadCommandBus` — the bus every integration produces — throws `IllegalStateException`, and the interface's default implementation (inherited by a custom `CommandBus` that does not override it) throws `UnsupportedOperationException`. Before choosing the keyed path, check the capability probe:

```java
boolean supportsIdempotentExecution();
```

It returns `true` only once a `CommandInbox` has been wired into the bus (see [Auto-wiring](#auto-wiring)). Callers that need to choose between keyed and unkeyed execution (as `DeadLetterRetryRunner` does when replaying a dead-lettered command) **must** check this up front rather than attempting the keyed call and catching an exception — the "no inbox" failure mode is implementation-specific, and catching by exception type risks mistaking an unrelated failure (e.g. a decider that itself throws `UnsupportedOperationException`) for "keyed execution is unsupported."

```java
if (bus.supportsIdempotentExecution()) {
    bus.execute(cmd, key);
} else {
    bus.execute(cmd);        // no inbox: fall back to at-least-once
}
```

## The IdempotencyKey

`IdempotencyKey` is a value type wrapping a non-blank String of at most **512 characters**; construct it with the static factory:

```java
IdempotencyKey key = IdempotencyKey.of("order-create-o-1");
```

`IdempotencyKey.of(...)` throws `IllegalArgumentException` for a blank string, one longer than 512 characters, one containing a control character — C0 (`U+0000`–`U+001F`, which includes CR, LF and TAB), DEL (`U+007F`) or C1 (`U+0080`–`U+009F`) — or half of a surrogate pair, which UTF-8 cannot write, or one that starts with a prefix of the keys the framework derives itself, `saga:` (a saga's forward and compensation keys) or `dlq-replay:` (a dead-letter replay's key), listed in `IdempotencyKey.RESERVED_PREFIXES`. A saga's key is a function of its name, a business id, an offset and an index, so a caller could otherwise record it for a command of its own, and the saga's command would then meet a key conflict. The message does not echo the rejected value. `of` and `scopedTo` are the *ingress* factories: call them with a value you just read from a request. The record's canonical constructor keeps only the blank and 512-character rules and the refusal of half a surrogate pair, because it is the *decode* path. Jackson rebuilds a key through it, the dead-letter queue rebuilds a stored key through it, and the framework derives saga and replay keys through it from ids it reads back from storage, so a charset rule there would make stored data unreadable. Don't call the constructor with client input, and don't declare `IdempotencyKey` itself as a request-body or header-bound field: Jackson, and a Jakarta REST `@HeaderParam`, bind it through the same lenient constructor, so the control-character and reserved-prefix rules are skipped. Bind the client token as a `String` and build the key with `of` or `scopedTo`. The key is entirely caller-derived — the framework never generates one for you on the keyed path. Derive it deterministically from whatever *identifies the logical operation* so that a redelivery produces the *same* key. Good sources:

- A client-supplied request id (an `Idempotency-Key` HTTP header, a mobile-generated UUID per user action).
- A business identifier that is unique per intended effect (`"order-create-" + orderId`).

### Scoping a key to its caller

When the key comes from client input, derive it inside a namespace you control so two callers cannot collide:

```java
IdempotencyKey key = IdempotencyKey.scopedTo(tenantId, "order-create-" + requestId);
```

`scopedTo` prefixes the scope unambiguously: the scope must not itself contain the `|` separator (`IllegalArgumentException` if it does), so exactly one parse of `scope|key` exists and no client key can be crafted to impersonate another scope. Both parts are refused when they contain a control character, as `of` refuses one. The check covers the scope as well as the key, because an authenticated principal name is not guaranteed to be charset-safe. It is deterministic — same scope, same key, same result — so redeliveries still dedupe. Use the authenticated principal, the tenant, or whatever isolation boundary your application enforces; use plain `IdempotencyKey.of(...)` when the key is already server-derived and unique to the operation. A scope that starts with `saga:` or `dlq-replay:` is refused as `of` refuses such a key. Keys the framework derives from ids it reads back from storage (saga and DLQ-replay keys) are built with the constructor instead, because they come through the decode door.

Sagas derive their keys from the triggering event's global offset plus the command's position in the dispatch list, so saga command dispatch is effectively-once for free — see [Saga › Effectively-once dispatch](saga.md#effectively-once-dispatch).

## HTTP controller example

Deriving the key from a client request id makes a `POST` safe to retry. Inject the framework-agnostic `org.streamrune.core.CommandBus` (no integration produces an injectable facade — you inject the bus itself). The header is untrusted, so scope it to the authenticated caller:

```java
@RestController
@RequestMapping("/orders")
class OrderController {

    private final org.streamrune.core.CommandBus bus;

    OrderController(org.streamrune.core.CommandBus bus) {
        this.bus = bus;
    }

    @PostMapping
    ResponseEntity<String> place(@RequestHeader("Idempotency-Key") String requestId,
                                 Principal caller,
                                 @RequestBody CreateOrder cmd) {
        // scopedTo, not of(...): the header is client-supplied, so two callers must not
        // share one key namespace — see "Scoping a key to its caller" above.
        var key = IdempotencyKey.scopedTo(caller.getName(), "order-create-" + requestId);
        var result = bus.execute(cmd, key);
        var status = result.idempotentReplay() ? HttpStatus.OK       // replayed redelivery (success)
                                               : HttpStatus.CREATED;  // first execution
        return ResponseEntity.status(status).body(result.streamId().toString());   // "order:<id>"
    }
}
```

The client sends the same `Idempotency-Key` on every retry of one logical action. The first request creates the order and appends its events; every retry returns the recorded result with `idempotentReplay() == true` and appends nothing. The controller maps that distinction onto `201 Created` vs `200 OK`, but the important guarantee is that no duplicate order is ever created.

### A dead-lettered keyed command is pending

A keyed command that fails on infrastructure is recorded in the dead letter queue with its key, and `VirtualThreadCommandBus` throws `CommandDeadLetteredException`: the failure is its cause, `commandId()` names the entry, `idempotencyKey()` is the key and `pendingOutcome()` says what happens to the entry. That is not a negative answer. A replay of the entry — the retry runner's schedule, or an operator — runs under the same key, so the command may still be applied, and the guarantee above holds only while the client keeps that key:

- **A failure on a keyed command whose dead-letter entry exists is pending.** Re-send with the same key — the inbox executes the command once, whichever of the re-send and the replay comes first, and answers the other with the recorded outcome — or, better, wait for the replay. A re-send that fails again stores no second entry: the bus answers it with the entry already stored for the key and that entry's outcome — also when two sends fail at the same moment on two replicas, which store one entry and are both answered with it.
- **A new key is a new operation**, and it is applied beside the replay: the effect twice.
- **Mint the key when the user intends the operation, and keep it until a `2xx` or a `4xx`.** A key minted per request, or per instance of a form that is closed and reopened, is a new key for the same intent.
- **Under `discardAfterMaxRetries` a wait can end in nothing.** A retry runner built with `DeadLetterRetryPolicy.discardAfterMaxRetries` discards an entry whose replays exhaust their attempts, and a client that waits for the replay is not told that its command was dropped. Where clients are answered `QUEUED_FOR_REPLAY`, keep the default — the integrations' policy — under which an exhausted entry is kept for an operator, or tell the client through a channel of your own.

The endpoint tells the client which case it is in:

```java
    @ExceptionHandler(CommandDeadLetteredException.class)
    ResponseEntity<Map<String, String>> deadLettered(CommandDeadLetteredException e) {
        // Never 202: a 2xx tells the client the operation is done, while the replay can fail,
        // exhaust its attempts and wait for an operator.
        if (e.pendingOutcome() == CommandDeadLetteredException.PendingOutcome.QUEUED_FOR_REPLAY) {
            // Queued for replay under the client's key: a re-send under the same key is safe.
            // Retry-After is at least the retry runner's interval
            // (streamrune.dead-letter.retry-interval, 1m): a sooner re-send meets the same outage.
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .header(HttpHeaders.RETRY_AFTER, "60")
                    .body(Map.of("reason", "QUEUED_FOR_REPLAY", "commandId", e.commandId().value()));
        }
        // Awaiting an operator: the retry schedule does not replay the entry, and for an unkeyed
        // command a re-send is a second operation, so the answer invites none — no Retry-After.
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("reason", "AWAITING_OPERATOR", "commandId", e.commandId().value()));
    }
```

`QUEUED_FOR_REPLAY` (`503` with `Retry-After`) tells the client to re-send under the same key or wait. `AWAITING_OPERATOR` (`500`, no `Retry-After`) tells it that the retry schedule will not replay its entry — the command ran without a key, or its entry's replays exhausted their attempts or its command was first received longer ago than the inbox window — so an operator decides: do not re-send until then; for an unkeyed command a re-send is a second operation, applied beside an operator's replay. A client that retries `5xx` answers on its own may retry a keyed request under its key, and must not retry an `AWAITING_OPERATOR` answer. [Retry and resilience](retry-and-resilience.md#a-dead-lettered-commands-caller-is-told-so) lists when the bus throws the failure itself instead.

The same pattern applies on Quarkus and Micronaut — inject `org.streamrune.core.CommandBus` and read the client's request id from the framework's header abstraction. Their exception mappers are chosen by the thrown type, so map `CommandDeadLetteredException` with one of its own.

## Idempotency at the ingress: a recipe for public command endpoints

The framework owns no HTTP command endpoint, so making idempotency an invariant of your public API is the application's job. The recipe below uses only the API described on this page.

1. **Derive a server-owned composite key.** Build it from the authenticated tenant, the authenticated principal, the command route (or command type) and the client's retry token — never from the client token alone. `IdempotencyKey.scopedTo(scope, key)` refuses a scope containing `|`, so nesting it yields a composite that parses exactly one way (`tenant|principal|route|token`):

   ```java
   static IdempotencyKey ingressKey(String tenantId, String principalId,
                                    String route, String clientToken) {
       // Every scope must be non-blank and free of '|'; every scope and the token must be free of
       // control characters. scopedTo throws IllegalArgumentException otherwise, and when the
       // combined value exceeds 512 characters.
       String byRoute = IdempotencyKey.scopedTo(route, clientToken).value();
       String byPrincipal = IdempotencyKey.scopedTo(principalId, byRoute).value();
       return IdempotencyKey.scopedTo(tenantId, byPrincipal);
   }
   ```

   Take the tenant and the principal from the authenticated identity, not from request headers, and the route from your own routing (`"POST /orders"`) or the command class name. Scoping by route keeps one client token reused on two endpoints from colliding.

2. **Validate the client retry token.** Accept only a bounded, well-formed value (for example a UUID) and answer anything else with a client error before building the key. The factories check only that the value is non-blank, at most 512 characters and free of control characters. That check is a minimum, not a format: map its `IllegalArgumentException` to a `400` like any other malformed token.

3. **Reject a missing token on mutating endpoints**, unless the endpoint is explicitly fire-and-forget. Without a key, a client retry executes the command a second time.

4. **Retain completed keys for the whole redelivery window.** `streamrune.inbox.retention-max-age` (see [Retention](#retention)) must be longer than the maximum client retry horizon plus queue or broker redelivery plus any operator replay — `DeadLetterRetryRunner` re-executes a dead-lettered command under its original key, which only deduplicates while that key is still in the inbox. The integrations refuse to start with a `streamrune.dead-letter.retention-max-age` longer than the inbox window, and the runner refuses to replay a keyed entry older than it (`STALE_REPLAY_BLOCKED`) unless an operator forces it.

5. **Record only a hash of the key in your own audit data and logs.** A key is a bearer token for its recorded result (see above). Know where the framework keeps the raw value: it is the primary key of `command_inbox`, and it is stored with a dead-lettered command in `dead_letter_queue.idempotency_key`. A key-reuse rejection's `IllegalArgumentException` message also names it, and the audit interceptor records that message in `audit_log.error_message` for a failed command. The message renders the key through `LogSanitizer.sanitizeForLog`, so control characters are stripped and only the first 64 characters appear. The audit interceptor stores the message through `LogSanitizer.sanitizeFreeText`, as the framework does for every error text it persists. That still leaves up to 64 characters of the key in the row.

## The CommandInbox SPI

The read and prune sides of the inbox are the `org.streamrune.core.CommandInbox` interface:

```java
public interface CommandInbox {
    Optional<InboxResult> find(IdempotencyKey key);
    int deleteProcessedBefore(Instant cutoff, StopSignal stop);

    record InboxResult(
        IdempotencyKey key,
        String commandType,
        StreamId streamId,
        Version finalVersion,
        List<GlobalOffset> globalOffsets,
        Instant processedAt) { /* ... */ }
}
```

- `find` is the pre-execution lookup — a present `InboxResult` means the key was already processed and the recorded outcome should be returned instead of running the handler.
- `deleteProcessedBefore` is the prune side, called by the retention sweeper (below). It deletes in batches, each committed on its own, and consults the `StopSignal` before every batch: once the signal asks to stop, no further batch starts and the call returns the rows the committed batches deleted, so a stopped purge leaves whole batches deleted and the next call continues with the rest. The sweeper passes a signal that turns `true` when it is closed; a caller that never stops passes `StopSignal.NEVER`.
- `InboxResult` carries exactly enough to reconstruct the prior `CommandResult`: the command type, as the registered name (which enforces the key-to-command binding), the resulting `StreamId`, the `finalVersion`, and the `GlobalOffset`s of the appended events.

The write side is deliberately *not* on this interface: a new inbox row is committed inside `EventStore.appendWithKey`, atomically with the events, so the `CommandInbox` never exposes an un-transactional write.

The production implementation is **`PostgresCommandInbox`**, backed by the `command_inbox` table (part of the Flyway baseline schema shipped in `streamrune-postgres`, `V001__streamrune_baseline.sql`). Its rows store no offsets: a row names the stream, the final version and the number of events, and `find` reads the offsets of those versions from `event_stream`. It throws `EventStoreException` when the events are missing, as after a restore of the two tables to different points (see the [production guide](../production.md)). An in-memory implementation, `InMemoryCommandInbox`, ships in `streamrune-test` for unit tests.

> **Least-privilege note:** the retention sweeper issues `DELETE FROM command_inbox`, so a least-privilege database role for StreamRune must include `DELETE` on that table (see the [production guide](../production.md) grant list).

## Auto-wiring

Spring, Quarkus, and Micronaut all auto-configure the backend's command inbox (`BackendStores.commandInbox()`, a `PostgresCommandInbox` on PostgreSQL, declared as a `CommandInbox` bean) and wire it into the command bus **when a `DataSource` bean is available** — no explicit setup is required. Once the inbox is wired, `supportsIdempotentExecution()` on the produced bus returns `true`, and the keyed `execute(command, key)` overload runs the effectively-once path.

If no `DataSource` is present, the bus has no inbox: `supportsIdempotentExecution()` stays `false` and the keyed overload throws `IllegalStateException`. Always gate keyed calls on the probe when your deployment might run without a database.

### Supplying your own `CommandInbox`

The command bus and the framework's event store take the **same** `CommandInbox` bean. The authoritative claim happens inside `EventStore.appendWithKey`, in the same transaction as the append, so the event store needs a store of its own backend. The bus's inbox is more than a fast path: the bus consults it before taking the aggregate lock, again under the lock, and once more after the decider rejects a keyed command, and those lookups carry the [overlapping-duplicate guarantee](#how-it-works) above. It must therefore read the very rows `appendWithKey` claims, which sharing one bean guarantees.

A `CommandInbox` bean of another type cannot be written in the append transaction, so with the framework's event store factory all three integrations **fail startup** on it (`IllegalArgumentException`: `command inbox store of backend '…' cannot share the 'postgres' event store's transaction; build it from this backend's BackendStores`) rather than booting green and breaking every keyed execution — including the saga executor's command dispatch — at runtime.

Two supported shapes:

- **Use the backend's inbox.** The default needs nothing; a bean of your own that returns `stores.commandInbox()` from the `BackendStores` bean, or any `PostgresCommandInbox`, is shared by both sides whatever type its bean method declares.
- **Own the whole path.** Supply your own `CommandInbox` *and* your own `EventStoreFactory`/`EventStore` whose `appendWithKey` claims the idempotency key in the same transaction as the append. The framework's factory then steps aside entirely and the check does not run — the atomicity contract above becomes yours to keep.

## Retention

Inbox rows are pruned by a background `InboxRetentionSweeper` (a virtual-thread loop) so the table does not grow without bound. Retention is auto-configured across all three frameworks. Defaults are written as the [configuration reference](../configuration.md#how-defaults-are-written) describes.

| Framework | Property | Default |
|---|---|---|
| Spring | `streamrune.inbox.retention-max-age` | `7d` |
| Quarkus | `streamrune.inbox.retention-max-age` (via `StreamRuneQuarkusProperties.inbox().retentionMaxAge()`) | `7d` |
| Micronaut | `streamrune.inbox.retention-max-age` | `7d` |

The default window is **7 days**, chosen to comfortably exceed realistic broker-redelivery and subscription-replay horizons. **Do not shrink this below your actual redelivery window** — a pruned key cannot prevent a genuine duplicate, so a redelivery arriving after its key was swept would re-execute the command. A zero or negative value disables pruning entirely (`InboxRetentionSweeper.start()` becomes a no-op).

Unlike a GDPR storage-limitation retention window, the inbox window is a **correctness** setting: it must outlast the longest interval over which the same command could be redelivered.

## Caveats

- **Keys are caller-supplied and must be deterministic.** A random key per attempt defeats deduplication — the redelivery would produce a different key and re-execute. Derive the key from the identifier of the logical operation.
- **A key is bound to its command type and its stream.** Re-presenting a key with a different command, or against a different aggregate, throws `IdempotencyKeyConflictException` (an `IllegalArgumentException`); it does not return the stored result. The command type is the registered name, so a renamed command keeps its keys when its stored name is kept as a pin or an alias. This is a leakage guard, not a convenience, and it holds for concurrent collisions as well as sequential ones.
- **The key namespace is yours to isolate.** A key is a bearer token for the result recorded under it. Keys derived from client input must be scoped to the authenticated principal or tenant with `IdempotencyKey.scopedTo(...)`; the framework does not bind inbox rows to a caller identity, deliberately (see above).
- **The keyed overload is opt-in.** Without a `CommandInbox` (no `DataSource`), `execute(command, key)` throws — `IllegalStateException` on the shipped `VirtualThreadCommandBus`. Probe `supportsIdempotentExecution()` before calling.
- **Idempotency is not concurrency control.** The inbox dedupes redeliveries of *one* command; the event store's `expectedVersion` check handles *concurrent conflicting* commands. Use both.
- **Retention is a correctness knob, not just cleanup.** Keep `streamrune.inbox.retention-max-age` longer than your maximum redelivery horizon.

## Related guides

| Guide | Description |
|---|---|
| [saga.md](saga.md) | Sagas dispatch commands with deterministic idempotency keys for effectively-once delivery |
| [retry-and-resilience.md](retry-and-resilience.md) | Retry policy, circuit breaker, and the command dead-letter queue that re-dispatches keyed |
| [outbox.md](outbox.md) | Transactional outbox — the same atomic-with-append pattern on the publish side |
