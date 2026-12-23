# Audit Logging

## When to use

Use audit logging for compliance requirements (SOC 2, GDPR, HIPAA) where you must record who did what and when.

Use it for operational observability: audit logs show which commands succeeded and failed, how many events they produced, and error messages for failures.

Do **not** use the audit log as a substitute for your event store — the audit log records commands, not domain events.

Do **not** use `AuditStore` for application logging — use SLF4J / Logback for application logs.

## How it works

`AuditCommandInterceptor` is a `CommandInterceptor` that writes an `AuditEntry` after every command — both successful and failed.

In `before(ctx)`: captures the `UserId` and the `CorrelationId` from `StreamRuneContext.CURRENT` onto a per-thread stack (a `ThreadLocal`), so a nested command executed on the same thread — e.g. from an inline projection's `after()` — cannot overwrite the outer command's capture.

In `after(ctx)`: writes `AuditEntry` with `AuditOutcome.SUCCESS` and `eventCount = ctx.result().events().size()` — **unless the command was vetoed** (a later interceptor's `before()` returned `false`), in which case it writes `AuditOutcome.VETOED` with `errorMessage = "vetoed by <interceptor>"` and `eventCount = 0`. A veto is a rejection — the command never executed and produced no events — so auditing it as `SUCCESS` would be a false record. An idempotent replay is still audited `SUCCESS` (its events were persisted by the original keyed execution).

In `onError(ctx, error)`: writes `AuditEntry` with `AuditOutcome.FAILURE`, `errorMessage = LogSanitizer.sanitizeFreeText(error.getMessage())`, and `eventCount = 0`. The veto text is sanitized the same way (see the notes below).

`AuditEntry` fields: `commandId` (`CommandId`, nullable — `null` for query-origin entries), `commandType` (the command's registered name, see below), `aggregateType` (`AggregateType`, nullable — `null` for query-origin entries and for the GDPR services' subject entries), `aggregateId` (`AggregateId`, nullable — `null` for query-origin entries; on a GDPR subject entry it holds the SHA-256 hash of the subject id, never the raw id), `userId` (`UserId`, nullable), `occurredAt` (`Instant`), `outcome` (`AuditOutcome`), `errorMessage` (nullable), `eventCount` (int), `correlationId` (`CorrelationId`, nullable — ties the row to the originating request flow).

`commandType` is the name the command is stored under everywhere, as in the command inbox and the dead-letter queue: its simple class name unless the application names the command otherwise (see [Event, command and saga names](type-names.md)). The rows of the GDPR services carry `GDPR_<action>`. The row of an `@Auditable` query carries the query's simple class name, under none of the command rules: a renamed query class splits its history, a query class may start with `GDPR_` (so `LIKE 'GDPR\_%'` does not tell the GDPR rows apart from such a query's; `command_id IS NULL` marks a query's row), and `CommandAuditQuery#findByCommandType` returns a command and a query of one name together.

**Which correlation id a row carries.** The one the dispatch ran under, which is the one the command bus writes into the events of the same command: the bound request context's, or — whenever a saga origin is bound — that origin's reserved one, `streamrune:saga:<sagaType>:<sagaId>`, whatever context the application bound around a nested command. A command dispatched with neither bound — a startup task, a scheduler, a listener's plain `commandBus.execute` — has the correlation id `VirtualThreadCommandBus` generates for it before its interceptors run: its row and its events carry that id, and a command executed inside it with nothing bound gets an id of its own. A command row and the events of its command, in `event_stream` and in `event_audit_log`, therefore never name different correlation ids: the correlation id of an event, as `EventAuditQuery.findByCorrelationId` takes it, is the `correlation_id` of the `audit_log` row of the command that stored it. The row of an `@Auditable` query dispatched with neither bound names none: a query stores no event.

**What a row with the `streamrune:` prefix means.** A shipped bus wrote it for a dispatch that ran with that saga's origin bound: a command the saga dispatched; a command a listener dispatched inside `StreamRuneContext.continuing(event)` for a saga-caused event; a command, or an `@Auditable` query, executed inside either (from a decider, an interceptor, an inline projection). Nothing else produces one. The request filters answer `400` to a client that sends the prefix, and the command and query buses refuse a dispatch bound to a reserved correlation id that is not the bound saga origin's — also from an ingress of your own that builds its request context with the plain constructor — before any audit row is written. The prefix does not say that the saga itself issued the command: a continuation and a nested command are a listener's or an interceptor's work on the saga's behalf, and `EventMetadata.sagaOrigin.hop` of the events tells a continuation from the saga's own dispatch. A row inserted into `audit_log` by other means than a shipped bus carries whatever its writer chose. The reserved form is the saga type and the saga id behind a 16-character prefix — up to 372 characters — and both correlation columns are `TEXT`. Every other correlation id is the caller's own tracing value: see [What a client controls in event metadata](../production.md#what-a-client-controls-in-event-metadata).

`AuditStore` is append-only (`void save(AuditEntry entry)`).

**What `causationId` states, and who sets it.** `EventMetadata.causationId` names the direct predecessor of an event: the event the command behind it reacted to. The command bus alone writes it, in exactly two situations — under a saga's dispatch, where it is the event that triggered the forward command (for a compensation command, the event that opened the compensation episode, or none when a timeout or an operator opened it), and inside `StreamRuneContext.continuing(event)`, where it is the event your listener reacts to. Every other event is a causation root with a `null` `causationId`: the events of a command a request, a background job or a dead-letter replay dispatched. No request header and no baggage entry sets it, so a chain you read back through `EventAuditQuery.findByCausationId` or `traceFullCausationChain` is the framework's own statement: start event, the saga's reply events, the events of the listeners that continued them.

**Auto-registration:** in all three frameworks, if a `DataSource` bean is present, the backend's `AuditStore` (`PostgresAuditStore`, or `SqliteAuditStore` on SQLite) is auto-registered, together with the backend's `CommandAuditQuery` and `ComplianceReportQuery` for reading `audit_log`. If an `AuditStore` bean is present, `AuditCommandInterceptor` is auto-registered and the framework's primary `QueryBus` is wrapped in `AuditingQueryBus`, which writes a row for every dispatch of a query annotated with `@Auditable` (`org.streamrune.core.audit.Auditable`); other queries pass through unaudited. Each of these beans backs off when the application declares its own bean of the same type.

The event audit trail (`event_audit_log`, read through `EventAuditQuery`) is separate and off by default: with `streamrune.event-audit-enabled=true` and a `DataSource`, the backend's `EventAuditStore` and `EventAuditQuery` are registered, and the event store writes one row per appended event in the transaction of the append.

## Quick example

```java
// Custom in-memory AuditStore for tests:
public class InMemoryAuditStore implements AuditStore {
    private final List<AuditEntry> entries = new CopyOnWriteArrayList<>();

    @Override
    public void save(AuditEntry entry) {
        entries.add(entry);
    }

    public List<AuditEntry> all() { return List.copyOf(entries); }
}
```

Query the `audit_log` table directly for reads (AuditStore is write-only):

```sql
SELECT * FROM audit_log WHERE aggregate_type = ? AND aggregate_id = ? ORDER BY occurred_at DESC
```

The query is served by `idx_audit_aggregate`. `AuditEntry.aggregateType()` is `null` for query-origin and subject entries, which have no registered aggregate type.

## Full example

```java
AuditStore auditStore = new PostgresAuditStore(dataSource);
AuditCommandInterceptor auditInterceptor = new AuditCommandInterceptor(auditStore);

VirtualThreadCommandBus commandBus = VirtualThreadCommandBus.builder()
    .eventStore(eventStore)
    .eventTypeRegistry(typeRegistry)
    .locker(locker)
    .interceptors(auditInterceptor)
    .build();
```

After a command runs, the audit log contains:

```
AuditEntry(
  commandType="PlaceOrder",
  aggregateType="order",
  aggregateId="order-123",
  userId="user-456",
  occurredAt=Instant,
  outcome=AuditOutcome.SUCCESS,
  eventCount=2
)
```

For failures:

```
AuditEntry(
  outcome=AuditOutcome.FAILURE,
  errorMessage="Insufficient stock",
  eventCount=0
)
```

For a vetoed (rejected) command:

```
AuditEntry(
  outcome=AuditOutcome.VETOED,
  errorMessage="vetoed by MaintenanceModeInterceptor",
  eventCount=0
)
```

Query patterns:

```sql
-- All commands by user
SELECT * FROM audit_log WHERE user_id = 'user-456';

-- Failed commands in last hour
SELECT * FROM audit_log
WHERE outcome = 'FAILURE' AND occurred_at > NOW() - INTERVAL '1 hour';

-- Event production rate by command type
SELECT command_type, SUM(event_count) FROM audit_log GROUP BY command_type;

-- The rows of the GDPR services. The underscore is escaped: in a LIKE pattern an unescaped _
-- matches any character, so 'GDPR_%' would also match a name such as GDPRConsent.
SELECT * FROM audit_log WHERE command_type LIKE 'GDPR\_%' ESCAPE '\';
```

`command_type` holds the name of its time. A command renamed with an alias keeps its old rows under
the old name: `CommandAuditQuery.findByCommandType` and the compliance report read the column as
stored, so a history across a name change is read under both names.

## Configuration

The command and query audit (`audit_log`) has no configuration property: it is on whenever an `AuditStore` bean is present.

| Property | Default | Effect |
|---|---|---|
| `streamrune.event-audit-enabled` | `false` | Creates the event audit store and its query (with a `DataSource`), so every appended event gets an `event_audit_log` row. |

| Framework | DataSource present? | AuditStore created | AuditCommandInterceptor registered |
|---|---|---|---|
| Spring | Yes | the backend's (auto) | Yes |
| Spring | No | None | No |
| Quarkus | Yes | the backend's (auto) | Yes |
| Micronaut | Yes | the backend's (auto) | Yes |

To disable while keeping `DataSource`:

```java
@Bean
public AuditStore noOpAuditStore() {
    return entry -> {}; // discard
}
```

Flyway: `audit_log` is part of the baseline schema shipped in `streamrune-postgres` (`V001__streamrune_baseline.sql`).

## Caveats

- `AuditCommandInterceptor` uses a `ThreadLocal` stack for the `userId`/`correlationId` capture. Requires that `before()`, `after()`/`onError()` are called on the same thread — `VirtualThreadCommandBus` guarantees this.
- `AuditStore` is append-only by interface contract — do not add `delete()`. For GDPR right to erasure, implement deletion outside `AuditStore` directly on the underlying table.
- `AuditEntry.eventCount` is always 0 for `FAILURE` and `VETOED` outcomes (the record's constructor rejects anything else).
- `userId` in `AuditEntry` is a `UserId`, nullable. `null` means anonymous command.
- `aggregateType` and `aggregateId` are stored in two columns, `aggregate_type` and `aggregate_id`; no column holds a composed id. `aggregateId` is stored verbatim: it is the command's target, not free text. A client-supplied id that carries a control character or is longer than 255 characters is refused before the audit interceptor runs, when your id extractor builds it with `AggregateId.of` (see [Getting started](../getting-started.md)). An id an application builds with the `AggregateId` constructor skips that check and is stored as given.
- An audit write failure never changes the command's outcome: `VirtualThreadCommandBus` logs an exception thrown from an interceptor's `after()`/`onError()` at ERROR and swallows it — so a failed `AuditStore.save()` loses that audit row, with only the ERROR log as evidence. If a complete audit trail is a compliance requirement, make `AuditStore.save()` robust and alert on that log.
- `errorMessage` is the failure's `getMessage()`, stored after `LogSanitizer.sanitizeFreeText` has processed it. Each run of control characters (C0, DEL, C1) and Unicode line or paragraph separators becomes one space. Invisible format characters and unpaired surrogates are removed. Text longer than 2048 characters is cut there and ends with `...`. An exception message can carry caller-supplied text, such as an idempotency key that a key-reuse rejection names. Stored as thrown, a CR/LF in it forges a line for every reader of `audit_log`, and a NUL makes the PostgreSQL INSERT fail, so the FAILURE row is lost. `AuditingQueryBus` and the GDPR services store their messages the same way. So does every other error-text column the framework writes: `dead_letter_queue.error_message`, `saga_dead_letters.error_message`, `projection_dead_letters.error_message` and `outbox_events.last_error`. Only the stored copy changes; the exception the caller receives does not. Do not put personal data or secrets in exception messages of commands you audit.
