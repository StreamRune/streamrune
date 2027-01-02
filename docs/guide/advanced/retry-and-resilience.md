# Retry and Resilience

## When to use

The retry policy handles transient `OptimisticLockException` conflicts that arise when two concurrent commands target the same aggregate. Configure it based on your expected concurrency level.

The circuit breaker (`CircuitBreakerCommandInterceptor`) protects downstream systems from cascading failures: if commands repeatedly fail, it stops accepting new commands temporarily.

Do **not** use retry for business logic failures (`DomainException`, `ValidationException`) — these are not transient and should propagate immediately.

Do **not** lower `failureThreshold` too aggressively in low-traffic services — a single flaky test can open the circuit unnecessarily.

## How it works

### RetryPolicy

Applied by `VirtualThreadCommandBus` to transient concurrency failures only: `OptimisticLockException` and `LockException` (a timed-out aggregate-lock acquisition; `LocalStripedLocker`'s `LockAcquisitionException` is a subtype). Other exceptions are not retried.

`RetryPolicy` is a record with `maxAttempts`, `initialDelay`, `backoffMultiplier`, and `jitterEnabled`.

Default: `RetryPolicy.DEFAULT` = 3 attempts, 50ms initial delay, 2.0x multiplier, jitter enabled.

`RetryPolicy.delayForAttempt(int attempt)` computes the actual delay for attempt N (1-based) using exponential backoff (`initialDelay * backoffMultiplier^(N-1)`) with optional "equal" jitter — the base delay multiplied by a random factor in `[0.5, 1.5)`. The delay has no explicit cap; bound it through `maxAttempts` and `backoffMultiplier`.

After all attempts are exhausted, the command is published to the `DeadLetterQueue` (if configured) **only if the failure is DLQ-eligible** — see [Dead-letter queue](#dead-letter-queue) below — and the exception propagates either way.

### CircuitBreakerCommandInterceptor

Implements `CommandInterceptor` and is auto-registered in Spring/Quarkus/Micronaut.

State machine: `CLOSED` → `OPEN` (after `failureThreshold` consecutive failures) → `HALF_OPEN` (after `cooldown` elapses) → `CLOSED` (probe success) or `OPEN` (probe failure).

Only failures matching the breaker's failure predicate count toward `failureThreshold`. The
default, `CircuitBreakerCommandInterceptor.INFRASTRUCTURE_FAILURES`, excludes permanent rejections
(`DomainException`, `IllegalArgumentException`, a `SubjectForgottenException` in the cause chain)
and deterministic per-aggregate stored-data failures, so neither a burst of rejected requests nor
one aggregate with a corrupt stored event can open the circuit for the whole bus. The 4-argument
constructor takes a custom predicate and a probe timeout.

In `OPEN` state, `before(ctx)` throws `CircuitBreakerOpenException` immediately. In `HALF_OPEN`
exactly one probe is admitted and every other command is rejected the same way; a probe that has
not reported back within the probe timeout (default 30 s, `DEFAULT_PROBE_TIMEOUT`) is superseded
by a new one.

Thread-safe: uses `AtomicReference.compareAndSet` for state transitions.

`circuitState()` returns the current state name string ("CLOSED", "OPEN", "HALF_OPEN").

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN : failureThreshold consecutive failures
    OPEN --> HALF_OPEN : cooldown elapsed
    HALF_OPEN --> CLOSED : probe command succeeds
    HALF_OPEN --> OPEN : probe command fails
```

### How long each part retries

The same failure reaches several parts of the framework, and each has a limit of its own. The values
are the defaults:

| Part | Retries a passing failure | Then |
|---|---|---|
| Command bus | a conflict or a lock timeout: 3 attempts, about 150 ms; anything else: not at all | dead-letters the command and throws |
| Circuit breaker | 5 commands in a row that fail on the infrastructure | refuses every command for 30 s, then lets one try |
| Dead-letter replay | keyed commands: 5 replays that fail for the command's own sake; an outage does not count | keeps the entry for an operator |
| Projection, `HALT` | 50 failures in a row, about 45 minutes; an outage counts | stops until a restart, health `DOWN` |
| Projection, `SKIP` or `DLQ` | 50 failures in a row, about 45 minutes; an outage does not count | skips or dead-letters the batch |
| Read of the event stream | without a limit | (an event nobody can read stops a projection) |
| Event listener of a subscription | without a limit | the subscription stays where it is |
| Forward command of a saga | without a limit, until the saga's `timeout()` | compensates |
| Compensation of a saga | 1 hour | the saga is `FAULTED` and waits for an operator |
| Outbox, broker unavailable | without a limit | (the entries wait) |
| Outbox, entry refused | 10 attempts | the entry is `FAILED` and waits for an operator |

An outage of the database longer than 45 minutes therefore stops the `HALT` projections, the default:
restart the application afterwards. See [Delivery modes](../concepts.md#delivery-modes--what-a-projection-promises),
[Sagas](saga.md#forward-command-dispatch-failures-are-classified-before-anything-is-undone) and
[Outbox](outbox.md#retry-transport-outages-vs-per-entry-rejections) for what counts as which failure.

### Dead-letter queue

`VirtualThreadCommandBus` publishes a command to the `DeadLetterQueue` (if one is configured)
after retries are exhausted — but **only for infrastructure/transient failures**. Business
rejections are never dead-lettered: a `DomainException` (and its `ValidationException` /
`AuthorizationException` subtypes), an `IllegalArgumentException` (including
`UnstorableValueException`, the event store's refusal of a value no backend can store: see
[Getting started](../getting-started.md#text-and-numbers-the-event-store-refuses)), or a failure with a
`SubjectForgottenException` anywhere in its cause chain (a command against a crypto-shredded
subject) propagates to the caller without ever reaching the DLQ. Replaying a correctly-rejected
command later would blindly re-append it — this classification exists specifically to prevent
that. The same holds for a keyed command whose decider rejected it while the inbox lookup that
would show whether its key was already recorded failed: the bus propagates the lookup failure with
the rejection attached as a suppressed exception (see
[idempotency](idempotency.md#how-it-works)) and never dead-letters it, whatever `dlqEligible` says,
because a replay could only repeat the recorded outcome or re-run the rejected decision.

This is controlled by a `Predicate<Throwable> dlqEligible` on the bus and is overridable via
`Builder.dlqEligible(...)` if your application defines custom exception types that need different
treatment. The default, `VirtualThreadCommandBus.DEFAULT_DLQ_ELIGIBLE`, is
`CommandFailureClassification.DLQ_ELIGIBLE`: it shares its permanent-rejection definition with the
circuit breaker's `INFRASTRUCTURE_FAILURES`, with one deliberate difference — a deterministic
per-aggregate stored-data failure (`EventDeserializationException` or `UnknownEventTypeException`
in the cause chain) **is** dead-lettered (the entry's `errorType` marks it), but does **not** count
toward the breaker's threshold. An `UnregisteredEventClassException` in the cause chain is treated
the same way: the decider returned an event whose class the `EventTypeRegistry` has no name for,
so the command failed before the append and nothing was written. The command itself is valid:
register the class (`registerEvent` or `registerSealed` on `SimpleEventTypeRegistry.Builder`) and
deploy. An entry the schedule still replays then succeeds on its own; one that spent its attempts,
and every unkeyed one, waits for an operator as described under
[Which entries are replayed automatically](#which-entries-are-replayed-automatically). A reader behind the stored schema (`EventSchemaAheadException` in
the cause chain: this replica's upcaster chain does not reach the `schema_version` a newer release
stored) is treated the same way, for a different reason: it is dead-lettered because a replay on an
upgraded replica succeeds, and it does not count toward the breaker because the store answered —
counting it would open the circuit of every replica still on the previous release for the whole
rollout. For the same reason a replay that fails with it counts no attempt (`READER_BEHIND`, below),
and a saga's forward command that fails with it, which is never dead-lettered, leaves its saga as it
is and is delivered again rather than compensated. Bumping an event's schema version for every
change to its payload's shape is what makes a rolling deployment meet this retry-later case rather
than read poison. See
[rolling out an event-schema change](../production.md#rolling-out-an-event-schema-change).

A configured `deadLetterQueue` requires an `objectMapper` on the builder — `build()` throws
`IllegalArgumentException` otherwise, rather than deferring to a later NPE on the publish path
that would mask the original command failure. Pass
`DeadLetterRetryRunner.createObjectMapper(cryptoEngine)`, as the auto-configurations do: an
application `ObjectMapper` without the crypto-shredding module would store `@Encrypted` command
fields as plaintext. If payload serialization itself fails (for example the
crypto module's fail-fast `CryptoOperationException`), the bus records a metadata-only entry — a
JSON `null` payload plus the command type and error metadata — instead of losing the failure; it
never falls back to `command.toString()`, which would re-emit `@Encrypted` PII. The bus records the
same metadata-only entry, and logs a WARN naming the rule, when the serialized command holds a value
the queue's store cannot hold or the mapper cannot read back (a U+0000 in a text field the decider
did not copy into an event, half of a surrogate pair that the mapper writes as an escape, a number
PostgreSQL's `numeric` refuses): the `jsonb` column of the
PostgreSQL queue would refuse the insert, and the entry would be lost; every queue holds the same
entry. The entry's error message starts with why it holds no payload (`[no payload recorded: the
command could not be serialized (…)]` or `[no payload recorded: the command's JSON cannot be
stored: …]`, naming the rule and where in the JSON, never the value). Such an entry has no
command to replay: the retry runner logs a WARN naming it metadata-only, never hands it to the bus,
and records a failed attempt so it ages toward discard. Its
caller is answered `AWAITING_OPERATOR`, also for a keyed command (below).

**A command type must round-trip through that `ObjectMapper`.** This is the one place the framework
serializes a command: the bus writes the failed command as JSON, and the retry runner rebuilds it
with `readValue(payload, commandClass)` on every replay. A `record` command round-trips by default.
A plain class needs a default constructor, or a constructor or factory method annotated
`@JsonCreator`, together with readable properties; a component Jackson does not write comes back
`null` or zero. Nothing checks this when the command is registered, and the two ways it goes wrong
look different. A command the mapper cannot **write** is recorded metadata-only, as above. A command
it can write but cannot **rebuild** is stored normally, and then every replay cycle fails to read it:
nothing is executed, the runner records a failed attempt, and the entry spends its retries until it
is exhausted. Give the runner a mapper configured like the bus's;
`DeadLetterRetryRunner.createObjectMapper(cryptoEngine)` builds one that both sides can share.

#### A dead-lettered command's caller is told so

Once the entry is stored, `execute(command)` and `execute(command, key)` throw
`CommandDeadLetteredException` instead of the failure, which is its cause. It names the entry —
`commandId()` is the id `retry(commandId)` and `discard(commandId)` take — with `streamId()`,
`idempotencyKey()` (`null` for an unkeyed command) and `pendingOutcome()`, which says what happens
to the entry (`QUEUED_FOR_REPLAY` or `AWAITING_OPERATOR`), and its message and `toString()` carry
neither the command's payload nor the key. The outcome it reports is **pending**, not final: the command
has not been applied, and a replay of the entry can still apply it. The failure itself propagates
wherever no entry is stored — a failure `dlqEligible` refuses (a business rejection, by default), a
bus without a queue, a failed publish (its exception attached as suppressed), the replay of an
entry, a command a saga or a `continuing` listener dispatches — and it is what the interceptors'
`onError` and an `executeAsync` future see, also when the entry is stored.

What a caller does with it, and how an HTTP endpoint answers it:

- **A keyed command is queued for replay under its key** (`QUEUED_FOR_REPLAY`). Send it again only
  under the same key, or wait for the replay: the command inbox executes it once, whichever comes
  first, and answers the other with the recorded outcome. A new key is a new operation and is
  applied beside the replay. An endpoint answers `503 Service Unavailable` with `Retry-After` and a
  reason that says the change is queued for replay (for example
  `{"reason": "QUEUED_FOR_REPLAY", "commandId": "…"}`), and a client keeps the key it sent until it
  receives a `2xx` or a `4xx`. Prefer waiting: a `Retry-After` of at least the retry runner's
  interval (`streamrune.dead-letter.retry-interval`, 1m, on the integrations) keeps a client
  from re-sending into the same outage. A re-send under the same key that fails again stores no
  second entry: the queue holds one of the command — its type and its stream — under the key
  (`DeadLetterQueue.findByIdempotencyKey`), and the bus answers with that entry and its outcome.
  Two sends that fail at the same moment on two replicas store one entry as well: the queue keeps
  one entry per command under a key (`PostgresDeadLetterQueue` through a unique index), and both
  callers are answered with the entry that is stored.
- **A keyed command whose entry the schedule does not replay awaits an operator**
  (`AWAITING_OPERATOR`). An entry that holds no payload (metadata-only, above) is never replayed,
  so its keyed caller is answered `AWAITING_OPERATOR` from the start. When the entry's replays have
  exhausted their attempts, or its command was
  first received longer ago than the command-inbox window ([Stale keyed entries](#stale-keyed-entries)),
  a re-send that fails again is answered with that entry's id and `AWAITING_OPERATOR`, and the
  endpoint answers it as below. The bus reads both rules from the retry runner's policy and inbox
  window, which the integrations hand to it from the same keys; a bus you build yourself takes them
  through `VirtualThreadCommandBus.Builder.deadLetterRetryPolicy(…)` and `inboxRetentionMaxAge(…)`,
  set to what its runner takes. A `DeadLetterRetryRunner` built over a bus with a command inbox
  whose `maxRetries` or inbox window differs from its own logs one WARN naming both. A runner that
  is given no window takes the one of its bus.
- **An unkeyed command waits for an operator** under the default policy (below), and is always
  answered `AWAITING_OPERATOR`: nothing pairs its replay with a send of the caller's own, so a
  caller that sends it again has it applied twice if an operator replays the entry as well. Each
  failed send of an unkeyed command stores an entry of its own. The endpoint answers `500 Internal Server Error` with no
  `Retry-After` and a reason of its own (for example
  `{"reason": "AWAITING_OPERATOR", "commandId": "…"}`): do not re-send until the operator has
  decided, because a re-send is a second operation, applied beside an operator's replay. A client
  that retries `5xx` answers on its own must not retry this one.
- **Not `202 Accepted`.** A client treats a `2xx` as done and never sends the request again, while
  the replay can itself fail, exhaust its attempts and be kept for an operator.
- **Under `discardAfterMaxRetries` a wait can end in nothing.** A runner built with
  `DeadLetterRetryPolicy.discardAfterMaxRetries` discards an entry whose replays exhaust their
  attempts, and a client that waits for the replay is not told that its command was dropped. Where
  callers are answered `QUEUED_FOR_REPLAY`, keep the default — the integrations' policy — under
  which an exhausted entry is kept for an operator, or tell the caller through a channel of your
  own.

An exception mapper chosen by the thrown type — a JAX-RS `ExceptionMapper`, a Micronaut
`ExceptionHandler` — receives `CommandDeadLetteredException`, not the `LockException` or
`OptimisticLockException` an application maps to `503`: the bus dead-letters both once its retries
are spent. Map `CommandDeadLetteredException` too, or map by its cause.

#### Which entries are replayed automatically

**An automatic replay of a command that ran without an idempotency key is a second execution.**
When `execute(command)` fails on infrastructure, the bus dead-letters the command *and* throws
`CommandDeadLetteredException` to the caller. A caller that takes it for a final failure sends the
command again: a user re-sends the form, a client library retries, a load balancer retries the
request. If that retry succeeds, the command's
effect is already there — and a later replay of the dead-letter entry executes it again. Nothing
links the two: the replay runs under the synthetic key `dlq-replay:<commandId>`, which only
collapses duplicate replays of the same entry and means nothing to the caller's retry. For a
command whose decision depends on the current state — "adjust stock by +50", "add a line", "capture
the payment" — the effect is applied twice, and the second application logs at INFO as a successful
retry.

So the retry runner decides per entry:

| Entry | Automatic replay (`DeadLetterRetryPolicy.DEFAULT`) | Why |
|---|---|---|
| Ran under an `IdempotencyKey`, bus has a `CommandInbox` | Yes | The replay runs under the caller's own key; the caller's retry and the replay meet at the same `command_inbox` row, and whichever comes second is a no-op. |
| Ran unkeyed, or the bus has no inbox | **No** — it waits for an operator | Nothing can pair the replay with a retry the caller already made. |

The choice is `DeadLetterRetryPolicy.unkeyedReplay()`: `OPERATOR_ONLY` (the default) or
`AUTOMATIC`. The integrations expose it as `streamrune.dead-letter.unkeyed-replay` (`operator-only`
or `automatic`; any other value fails startup). Choose `automatic` only when every command that can
be dead-lettered is idempotent by construction — re-running it after a successful retry by its caller
changes nothing: an absolute "set stock to 150", or a create whose aggregate id the caller chose
(the decider rejects the second create). The store filters entries the runner will not replay out
of its read (`DeadLetterQueue.readRetryable(maxRetries, limit, includeUnkeyed, keyedFirstAttemptAtOrAfter)`), so a backlog of
unkeyed entries never starves the keyed ones behind it.

**Give commands an idempotency key.** A command that can fail on infrastructure and that a caller
may retry should be dispatched with `execute(command, key)`, the key derived from the caller's
request (an `Idempotency-Key` header, a client-generated operation id) — see
[Idempotency](idempotency.md). Then the caller's retry is deduplicated, a dead-letter entry is
replayed automatically and safely, and nobody has to decide anything by hand — as long as the
caller keeps the key. **A failure of a keyed command whose dead-letter entry exists is a pending
outcome, not a final one** (`CommandDeadLetteredException`, see
[A dead-lettered command's caller is told so](#a-dead-lettered-commands-caller-is-told-so)):
the caller re-sends with the same key, which executes the command once whichever of the re-send
and the replay comes first, or waits for the replay. A new key is a new operation, applied beside
the replay — the same effect twice.

**An entry waiting for an operator.** An unkeyed entry, and a keyed entry past the inbox window
(below), is never replayed on the schedule and never counted as exhausted. The runner samples them
each cycle as the gauge `streamrune.dlq.awaiting_operator` (`DeadLetterQueue.countAwaitingOperator`;
a store without it leaves the gauge at zero, like `dlq.pending`) — **alert on it above zero**.
`dlq.pending` is no substitute: it also counts exhausted entries, which the default policy keeps for
the whole retention window. For each waiting entry, check whether the command's effect is present —
the caller may have retried — and then call `discard(commandId)` on the queue if it is, or
`retry(commandId, true)` on the runner if it is not. An entry nobody decides is pruned by the
retention sweeper after `streamrune.dead-letter.retention-max-age`. The gauge is not folded into the
relay health: the backlog is the same on every replica and is work for a person, not a fault of the
process, and a health signal that took every replica out of readiness for it would turn a queue into
an outage.

#### Stale keyed entries

A keyed replay is deduplicated only while the inbox still holds the key's row, and the
`InboxRetentionSweeper` deletes rows older than `streamrune.inbox.retention-max-age` (7 days by
default). A keyed entry retained for inspection after its automatic retries, and retried by an
operator ten days later, would miss the inbox and execute the command again although the caller's
retry completed it on day 0.

The runner therefore refuses to replay a keyed entry whose command was first received
(`firstAttemptAt`) longer ago than the inbox window it is given
(`Builder.inboxRetentionMaxAge(Duration)`; the integrations pass `streamrune.inbox.retention-max-age`).
A runner you build yourself without one takes the window its bus was given. When the bus has none
either, the runner refuses nothing: an entry whose replays an outage or a veto keeps ending can then
be replayed after the inbox pruned its key, beside a re-send that ran in the meantime. The runner
logs one WARN at its start in that case. Set the window, or `Duration.ZERO` when nothing prunes the
inbox.
Nothing is executed and the entry is left unchanged. The scheduled retry does not read such an
entry: the store leaves keyed entries with `firstAttemptAt` before `now - window` out of the page
(the `keyedFirstAttemptAtOrAfter` cutoff of `readRetryable`), so however many there are, they take
no slot and fresh keyed entries behind them are replayed; `streamrune.dlq.awaiting_operator` counts
them. (One a store returns anyway is skipped like an entry whose backoff has not elapsed, with one
summary WARN per cycle.)
`retry(commandId)` refuses it with `STALE_REPLAY_BLOCKED`, a WARN naming the entry and the window,
and `streamrune.dlq.stale_replay_blocked`. The remedy is a decision by an operator: if the
command's effect is present, discard the entry; if it is not, `retry(commandId, true)` replays it
anyway — `force` acknowledges that the inbox cannot deduplicate it, and the forced replay is
logged at WARN. The age is measured from `firstAttemptAt` because no row the dead-lettered attempt
or a later retry by its caller wrote can be older.

The age is checked twice: before the replay goes to the bus, and again under the stream's lock when
the inbox has no row under the key. A replay can wait in between, for an interceptor or for the lock,
and the sweeper can prune the row meanwhile. Such a replay executes nothing and is refused in the
same way, on the schedule too. A replay with `force` is not checked.

Two limits of the measurement. **Clocks:** `firstAttemptAt` comes from the clock of the replica
that dispatched the command, `processed_at` from the database's, and the sweeper and the runner use
their own replicas' clocks; there is no allowance for skew between them, so keep them synchronized
(NTP) — a skew of δ leaves a sliver of δ at the window's edge. **An overlapping duplicate:** a
command whose key had already been recorded when it ran is answered from the inbox, and one whose
inbox lookup fails is not dead-lettered at all, so an entry for an already-succeeded key arises only
when the dead-lettered attempt overlapped the successful one (its lookup missed, then its own claim
failed on infrastructure). Such an entry's dedup row is up to one command's duration (lock wait plus
the caller's timeout) older than its `firstAttemptAt`, and that is the uncovered width — not the
caller's retry horizon.

The integrations also refuse to start when `streamrune.dead-letter.retention-max-age` is longer than
`streamrune.inbox.retention-max-age` and both a `CommandInbox` and a `DeadLetterQueue` are
configured (zero or negative dead-letter retention counts as unbounded; zero or negative inbox
retention never prunes, so it is always valid). The defaults are equal — 7 days — so a stale entry
exists only briefly before the dead-letter sweeper removes it. To keep entries longer for
investigation, lengthen both.

#### The automatic retry runner

The auto-configured `DeadLetterRetryRunner` (Spring/Quarkus/Micronaut) periodically retries
DLQ entries:

- It reads each entry's stored command type with the registry the command bus names commands
  with (`VirtualThreadCommandBus#commandTypes`), so the names it reads are the names the bus
  wrote — the application's `CommandNames` or `CommandTypeRegistry` bean included. A decider
  registered by its sealed command root (`OrderCommand.class`) covers every command of the
  hierarchy; the implementations of a non-sealed root are named with `CommandNames.name`. An entry
  whose stored name no command of the release answers to counts no attempt (see
  [Unknown command names](#unknown-command-names) below).
- Under the default policy it replays keyed entries only (see
  [Which entries are replayed automatically](#which-entries-are-replayed-automatically)).
- Each poll cycle retries up to `batchSize` due entries per batch, one after the other, and queries
  the next batch at once while batches come back full and replay at least one entry, for at most 10
  poll intervals per cycle; `streamrune.dlq.pending` is sampled once per cycle, at its start.
- Replay is idempotent whenever the bus reports `supportsIdempotentExecution()` (true when a
  `CommandInbox` is configured): the entry re-executes via `CommandBus.execute(command, key)` under
  the command's **original** `IdempotencyKey` when it ran keyed (persisted on the entry, column
  `dead_letter_queue.idempotency_key`), and under the deterministic synthetic key
  `new IdempotencyKey("dlq-replay:" + commandId)` only when it originally ran unkeyed (an operator's
  retry, or `unkeyedReplay = AUTOMATIC`; a command id that would make the key longer than 512
  characters is shortened in it, with its SHA-256) — the
  constructor, not `of`, because the command id is read back from storage and so goes through the
  decode door (see [Idempotency › The IdempotencyKey](idempotency.md#the-idempotencykey)). Preferring the
  original key is what lets a cross-instance duplicate replay **and** the client's own at-least-once
  redelivery of the same command collapse onto the same `command_inbox` row, so the events are
  produced exactly once — a replay under a synthetic key would let the client's redelivery miss the
  inbox and re-execute the handler. This matters because the DLQ's `FOR UPDATE SKIP LOCKED` claim is
  released before the command re-executes, so another instance could in principle claim and replay
  the same entry concurrently. Buses without an inbox fall back to the unkeyed `execute(command)`,
  logging one WARN; under the default policy such a bus has nothing replayed automatically at all
  (the runner logs that once) and every entry waits for an operator.
- With a `SubscriptionLeadership` configured (`Builder.leadership(...)`; the Spring, Quarkus and
  Micronaut integrations pass in the single-active-consumer leadership bean when one exists), only
  the leader replica polls, under the consumer name `dead-letter-retry`. `build()` rejects real
  leadership paired with a bus that has no inbox (`IllegalArgumentException`): the leadership gate
  makes one replica poll, but it does not fence a stale leader out of a batch it already fetched, so
  only the inbox key prevents a double execution. The on-demand `retry(CommandId)` path below is not
  leadership-gated.
- The backing `dead_letter_queue` table is part of the Flyway baseline schema shipped in
  `streamrune-postgres` (`V001__streamrune_baseline.sql`); Flyway is its only provisioner.
- `@Encrypted` command fields are encrypted before the payload is stored in `dead_letter_queue`
  (only the command record's own `@Encrypted` components: a command that carries personal data
  without the annotation is stored as plaintext — see
  [GDPR erasure](gdpr-erasure.md#dead-lettered-commands-are-encrypted-only-when-the-command-carries-encrypted)),
  and an entry for a since-forgotten subject is never re-executed with redacted data: the runner
  detects the `[REDACTED]` marker (the scan recurses into nested `@Encrypted` records), logs a WARN
  and records a failed attempt, so the entry ages toward discard under the retry policy. A command
  component on a path to an `@Encrypted` field that the runner cannot read (its accessor throws, or
  the runtime may not reflect on it) fails closed the same way: a WARN that the entry "cannot be
  checked for crypto-shredded PII", a failed attempt, never a replay. On the module path, open the
  command package to the StreamRune runtime as well as to Jackson. The
  `streamrune.dead-letter.retention-max-age` property (default 7 days, and not longer than
  `streamrune.inbox.retention-max-age`) auto-configures a `DeadLetterRetentionSweeper` for any
  `DeadLetterQueue` bean that prunes entries older than the window — see "Retention and GDPR" in
  `docs/guide/production.md`.
- `streamrune.dead-letter.enabled=false` turns off only this automatic runner. The bus still
  dead-letters into the queue bean, `retry(CommandId)` still works, and the retention sweeper still
  prunes: the sweeper is switched off by a zero or negative `retention-max-age`, never by this
  property.

A replay runs as the request that issued the command: the runner rebinds the user, correlation id
and trace id recorded on the entry, so the replayed events keep the original correlation and an
authorization check sees the original user. An entry for a command that ran with no context bound
(a startup task, a background job) replays with no context bound.

The replay is the replayed command's alone, while its dispatch runs: a dispatch of the replayed
command (the instance, an equal copy, or a copy of its class under the replay's key) claims it for
its run, and a decorator's retry of it after that dispatch returned claims it again. A command
dispatched while it runs — whatever it equals and whatever key it carries — is dead-lettered when it
fails and authorized like any other, as the entry's user (see
[Commands that execute off the request thread](authorization.md#commands-that-execute-off-the-request-thread)).

A replay restores those three values and nothing else. An entry has no place for a saga origin or
for a causing event, and the runner binds neither, so the events of a replayed command carry no
`sagaOrigin` and no `causationId`. Two rules follow:

- **A command dispatched with a dispatch cause bound is not dead-lettered.** That is every command
  a saga dispatches, and every command a listener dispatches inside
  `StreamRuneContext.continuing(event)`, whether or not a saga caused that event. A replay would
  run under the idempotency key of the caller's own retry and store the command's events without
  the causing event and without the saga origin; whichever of the two reached the command inbox
  first would decide what the event says, and without a key the replay would execute the command
  once more. The caller retries instead: the saga subsystem for its own commands, the subscription
  for a listener. However many deliveries of the event fail, the queue holds nothing for them, and
  the delivery that succeeds stores the command's events once.
- **A listener that wants a failed command parked dispatches it outside `continuing`.** Under a
  request context of its own the command is an ordinary one: the bus dead-letters it, the listener
  catches the failure and its subscription moves on, and the replay stores the command's events as
  causation roots (`causationId` is `null`) with no saga origin.

No entry the command bus writes holds a correlation id in the reserved `streamrune:` form — the form
saga dispatch binds, `streamrune:saga:<sagaType>:<sagaId>`. A command bound to one carries a saga origin, which
is a bound dispatch cause, so the first rule keeps it out of the queue. An entry
written by other means that holds one is replayed under that id with no saga origin bound, and the
command bus refuses such a command (`ReservedCorrelationIdException`) before anything is stored: the
entry fails every attempt and ends as the retry policy ends an exhausted entry.

**What a listener does with a failed continuation.** For a command dispatched inside `continuing`
the subscription is the only retry, so the listener decides the command's fate — and the
subscription is where a continuation that keeps failing shows: the poll loop's `ERROR` line for
every attempt
(`Poll loop 'subscription '<name>'' failed (N consecutive failure(s)); retrying in M ms`),
`PollingEventSubscription.consecutiveFailures()`, and the `subscription.<name>` health detail of a
subscription registered with `SubscriptionHealthContributor` (see
[Subscription Lifecycle › Failure handling](subscription-lifecycle.md#failure-handling)). No
dead-letter entry exists for it.

- A failure a later attempt can cure (an unreachable store, a lock timeout) leaves the listener.
  The subscription keeps its checkpoint and delivers the event again. A listener that catches such
  a failure and returns loses the command.
- A failure no later attempt cures is the command's answer: a `DomainException` (with its
  `ValidationException` and `AuthorizationException` subtypes) or an `IllegalArgumentException`.
  The bus dead-letters a rejection under no rule, and a plain `EventListener` on a subscription
  has no skip or dead-letter handling for the event: a listener that lets a rejection propagate is
  handed the same event again, and its subscription makes no progress until someone intervenes.
  Decide it in the listener — catch the rejection and return, which gives the command up on
  purpose, or dispatch the command that records the refusal. Skipping or dead-lettering the
  *event* exists one level up, for a projection run by a projection runner
  (`ProjectionErrorStrategy.SKIP` and `DLQ`).
- Under `executeAsync`, or in a task handed to another thread through `StreamRuneContext.wrap`,
  the failure reaches only the returned future, or only that thread. A listener that relies on
  redelivery waits for the outcome before it returns; a failure it does not see is a failure it
  swallowed.

For an on-demand single retry (e.g. an operator clicking "Retry" in an admin UI), call
`retry(CommandId)` — it re-dispatches that one entry immediately, bypassing the per-entry backoff
window, and returns a `RetryOutcome`: `REPLAYED` (the bus accepted the command and the entry was
discarded), `FAILED` (it failed again or could not be replayed; the attempt is recorded),
`NOT_COUNTED` (a cause outside the command ended the replay, see
[What counts as an attempt](#what-counts-as-an-attempt); no attempt is counted),
`ADMISSION_REFUSED` (the bus is closing or saturated; the entry is unchanged), `READER_BEHIND`
(this replica is behind the stored schema: the command's aggregate holds an event stored at a
`schema_version` its upcaster chain does not reach, the `EventSchemaAheadException` of a rolling
deployment; no attempt is counted, the entry records the replay's time,
`streamrune.dlq.reader_behind` counts the replay, and a replay on a replica that reads that version
succeeds), `UNKNOWN_COMMAND_TYPE` (no command class of the release answers to the stored name; see
[Unknown command names](#unknown-command-names)), `NOT_ROUTED` (the runner's bus names the command
and does not route it; see [Commands another bus routes](#commands-another-bus-routes)),
`STALE_REPLAY_BLOCKED` (see [Stale keyed entries](#stale-keyed-entries)), `NOT_DEDUPLICATED` or
`NOT_FOUND`. A replay that ends `ADMISSION_REFUSED`, `NOT_COUNTED`, `READER_BEHIND`,
`UNKNOWN_COMMAND_TYPE` or `NOT_ROUTED` counts no attempt, on the schedule or by an operator. An admission refusal leaves the entry
unchanged, and it is replayed again on the next poll; a `READER_BEHIND` replay records its time,
which moves the entry behind the entries queued after it, and it is replayed again once the
backoff of its next attempt has passed. A `READER_BEHIND` replay also takes no slot of the poll's
batch, so the entries behind it in the page the poll read are replayed in the same poll.
Without `force` it refuses exactly the entries the schedule leaves to an operator.
Under `unkeyedReplay = OPERATOR_ONLY`, `NOT_DEDUPLICATED` refuses an entry whose replay nothing can
pair with a retry its caller may already have made — it ran without an idempotency key, or the bus
has no command inbox: the operator cannot see from the entry whether that retry happened, so
replaying on a click would bring back the double execution the schedule avoids. Under `AUTOMATIC`
the application has accepted that hazard, the schedule replays such an entry, and so does
`retry(commandId)`. A stale keyed entry is refused under either policy. Both refusals leave the
entry unchanged and are lifted by `retry(commandId, true)` after the operator has checked that the
command's effect is absent; the forced replay's WARN names the user bound to the calling thread
(`unknown` when none). An admin endpoint maps the refusals to a conflict the operator resolves
(asking for confirmation before it forces), not to an error, and **audits the force** — who forced
which entry, and why — since `force` is the one decision that accepts a possible second
execution. The replay runs on a fresh virtual thread
that `retry` waits for, so it carries exactly what a scheduled replay carries. Nothing the calling
thread has bound reaches it — not the admin request's user, correlation id, baggage or captured
authorities, not a saga-dispatch marker or a dispatch cause, not an inheritable thread-local — so
the replayed events and the audit row never name the operator as the actor of a command they did
not issue. A failure to
record the outcome on the entry is rethrown to the caller. Retrying an entry that already exhausted
its retries and failing again logs a WARN; `streamrune.dlq.exhausted` and the terminal ERROR fire
only once, when the entry first runs out of retries. The background loop is controlled with
`start()` / `close()` (`close()` is restartable; `isRunning()` reports whether the poll thread is
alive):

```java
DeadLetterRetryRunner runner = DeadLetterRetryRunner.builder()
    .deadLetterQueue(deadLetterQueue)
    .commandBus(commandBus)            // reads the bus's command names
    .objectMapper(objectMapper)
    .inboxRetentionMaxAge(Duration.ofDays(7))  // the InboxRetentionSweeper's window
    .build();
runner.start();                       // background virtual-thread poll loop
RetryOutcome outcome = runner.retry(CommandId.of("cmd-123"));  // on-demand single retry
runner.close();                       // stop the loop
```

The bus stores each entry under the command's registered name — its simple class name unless
`CommandNames` or an explicit `CommandTypeRegistry` names it otherwise (see
[Event, command and saga names](type-names.md)) — and the runner resolves the name through the
registry of the bus it replays on when that bus is a `VirtualThreadCommandBus` or a `StreamRune`
facade. A runner on another `CommandBus` (a decorator, best built on `ForwardingCommandBus`, which
forwards every method of the bus) needs `commandTypeRegistry(...)` with the registry the bus names
commands with. Beside a bus it can read, the runner always reads with the
bus's registry: a registry given as well is only compared with it, and `build()` refuses one whose
canonical names resolve differently in either. `runner.commandTypes()` returns the registry it
reads with. A replay runs only on the stream the entry was stored for: a command the
release routes to another stream (a name reused for another class) is refused before the
interceptors and the decider, and the refusal counts as a failed attempt. The check reaches the
replayed command when the bus is handed it, an equal copy or the replay's key; a decorator that
hands the bus another command without the key makes an ordinary dispatch of it.

#### What counts as an attempt

A replay counts when the command itself failed: the decider threw (anything but one of the failures
below), the database refuses its statement, the payload cannot be read, the entry holds no payload.
It ends `NOT_COUNTED` when the cause lies outside the command:

- the circuit breaker is open;
- an interceptor vetoed the command (`before()` returned `false`: a maintenance mode, a kill
  switch, a rate limiter);
- the database was not available for a reason that passes on its own: an `SQLException` in the cause
  chain with an SQLSTATE of class `08` (connection), `28` (a refused login), `40` (rollback,
  deadlock), `53` (resources), `57` (operator intervention, a cancelled statement) or `58` (system
  error), or `25006` (a primary that became a replica) or `55P03` (a lock not granted); a timeout of
  the driver or the connection pool; on SQLite busy, locked, full, out of memory, a file that cannot
  be opened or an I/O error.
  A syntax error, a missing table, a limit of the program and a trigger's `RAISE` count;
- the key store was not available: a `CryptoOperationException` that is not a
  `CryptoMappingException`;
- the stored payload has a field or a type id this release does not know: a newer release stored it,
  during a rolling deployment or before a rollback, or this release dropped it. A field the command
  class itself writes and does not read back (`isBulk()` on a record) counts: no release reads it. Two such fields are not recognised and count
  nothing: one a `@JsonAnyGetter` writes, and one of a class that is read through a builder.

An outage therefore exhausts no entry, and under `discardAfterMaxRetries` it discards none. The
first replay that the command itself fails counts, however many uncounted ones precede it, so a
command that can never succeed is exhausted after `maxRetries` such replays.

An uncounted replay records its time. The entry moves behind the entries that wait and is due again
after the backoff of its next attempt, so it holds none of them back for good. A replay that met an
outage takes a slot of the poll's batch, because it can last as long as a connection timeout; the
others take none. `streamrune.dlq.not_counted` counts these replays by `command.type` and `reason`
(`circuit_open`, `vetoed`, `outage`, `payload`), and each poll that meets such entries logs one
`WARN` with the causes, the command types and the last failure.

**What ends the replays of an entry that never counts one.** `streamrune.dlq.exhausted` does not
report it: **alert on a rate of `streamrune.dlq.not_counted` that stays above zero**. A cause that
does not end by itself (a kill switch left on, a disabled key, a field this release dropped) needs
an operator. Two failures of the database look like an outage and can be such a cause: a command that
writes through a read-only connection of its own (`25006`), and one whose own database refuses the
login (`28`). When the `WARN` of the polls names one of them while other commands succeed, correct the
connection or the credentials, and the next replay succeeds; or discard the entry. The replays go on
until one of these:

- the cause is over, and the replay succeeds or counts;
- a keyed entry is older than the inbox window ([Stale keyed entries](#stale-keyed-entries)): it is
  replayed no more and `streamrune.dlq.awaiting_operator` counts it;
- the retention sweeper deletes the entry (`streamrune.dead-letter.retention-max-age`, 7 days by
  default);
- an operator discards it.

With both windows disabled, only the first and the last remain. When the database of the queue
itself is down, a poll fails as a whole: it changes no entry, is retried with backoff, and the
relay health reports it.

A replay that `close()` cuts short changes nothing on its entry. The next run replays it under the
same key. A command that ignores the interrupt holds `close()` for up to the stop timeout, counted from the
first `close()`: 30 seconds, unless `DeadLetterRetryRunner.Builder.stopTimeout`, or
`streamrune.background.stop-timeout` with an integration, says otherwise. Then `close()` logs a `WARN` and returns, and the runner cannot be started again
until a later `close()` finds the command ended. The runner keeps its lease until the command returns,
so no other instance replays the entry beside it. Do not start a second runner object on the same
`SubscriptionLeadership` meanwhile: the two share the lease, and the first one gives it back when its
command returns. Closing the `SubscriptionLeadership` gives every lease back at once.

An interrupt that does not come from `close()`, such as one a replayed command leaves on the thread,
ends the runner as well. A `WARN` says so, another instance takes over, and the health entry reads
`DOWN` until the runner is closed and started again.

#### Unknown command names

An entry whose stored name no command class of the release answers to (a command renamed without a
pin or an alias, a removed command, an entry a newer release stored while an older replica holds
the runner's lease) executes nothing and counts **no** attempt (`RetryOutcome.UNKNOWN_COMMAND_TYPE`):
it keeps its attempt count, records the replay's time and is met again after its backoff, so it is
never exhausted, nor discarded under `discardAfterMaxRetries`, for a failure that is not the
command's. Each poll that meets such entries logs one `WARN` naming the unknown names, and
`streamrune.dlq.unknown_command_type` counts them by stored name. When it starts, the runner reads
the distinct stored names once (`DeadLetterQueue#storedCommandTypes`) and logs at `ERROR` those no
registered command answers to; a queue that cannot list them is skipped with an `INFO`. Pin the
stored name in the release that renames the class, or, once a release has stored the new name,
keep it and add the stored one as an alias; the entry then replays under its key.

#### Commands another bus routes

An application with two command buses over one dead-letter queue (two command roots) has entries of
both buses in the queue. The integrations build one runner, on the application's default bus. An
entry whose name that bus resolves and whose command it does not route — it names the commands of
every bus when the buses share one `CommandTypeRegistry` — executes nothing and counts **no**
attempt (`RetryOutcome.NOT_ROUTED`): it is never exhausted, nor discarded under
`discardAfterMaxRetries`, on the schedule and on an operator's `retry`, and a poll that meets such
entries logs one `WARN` naming them. On a `VirtualThreadCommandBus` or a `StreamRune` the runner
reads the bus's deciders and answers before the dispatch, so the bus counts no failed command for
it; over a decorator bus the dispatch's refusal answers, and the bus counts it as a failed command on
each such replay. With a `CommandNames` per bus, the other bus's name is unknown to this runner and
the entry answers `UNKNOWN_COMMAND_TYPE` instead. Either way it is replayed by a runner on the bus
that routes it: an application whose second bus dead-letters builds a `DeadLetterRetryRunner` for
that bus. Build it with the application's `SubscriptionLeadership` — the same instance the
integration's runner uses (the bean) — because every runner leads the one lease name
`dead-letter-retry`: two leadership instances would compete for that lease, and the runner that
loses it would replay nothing, its bus's entries waiting, never counted, until the dead-letter
retention deletes them. Two runners over one queue also read each other's due entries: each records
its replay time on the other's, which moves them behind their backoff, so a runner's entries are
replayed later than its policy alone says, never lost.

`NOT_ROUTED` has two more causes, with no second bus: a command whose decider this release does not
register while an explicit `CommandTypeRegistry` still names it (a removed command, or one a later
release adds), and, over a decorator bus, a registry given to the runner that names a class the bus
behind it does not. The entry waits, counted as nothing, until a release registers the decider or
the retention deletes it.

In a GraalVM native image the command bus walks every sealed command root when it is built, which
works only for a sealed type registered for reflection: the image reports any other sealed type as
sealed with no permitted subclasses, and the bus build refuses it with an `IllegalStateException`
instead of naming the root alone. Register the sealed root and each nested sealed level — see
[Quickstart §10, GraalVM Native Image](../../QUICKSTART.md#10-graalvm-native-image).

### Projection dead-letter replay

When a projection batch fails, the runner writes the offset range to a projection DLQ rather than
blocking the read model. `ProjectionDeadLetterReplayer` is the recovery half: once the underlying
cause is fixed, an operator re-reads each dead-lettered range from the event store and re-runs it
through the projection. There is no background loop — replay is explicit and operator-driven,
because a batch that failed deterministically would only re-fail on a schedule. Entries are not
deleted by age either: they stay in `projection_dead_letters` until a replay or `discard` removes
them. An entry says that the range was given up, not that it is missing: when the checkpoint could
not be moved past the range, the runner reads it again and may apply it, and the entry stays. A
replay then applies the range once more. An entry never gets shorter: saving a batch from the same
offset again keeps the longer of the two ranges.

Construct it directly (no builder) with the event store, the dead-letter store and **the
checkpoint target of each projection's runner registration**: a
`Function<ProjectionName, CheckpointTarget>`, so each projection replays on the processor of its
own read-model store (see [per-store replay](#per-store-replay) below; a runner whose projections
all commit through one pair can pass that one `AtomicBatchProcessor` instead). Call
`replay(ProjectionName, Projection, ProjectionDeliveryMode, int maxEntries)` with the delivery mode
the projection is registered with. It replays up to `maxEntries` entries oldest-range-first and
returns a `ReplayResult(int replayed, int failed, int fenced)`. A range none of whose events is left
in the event store is discarded without processing (crypto-shredding does not empty a range — the
erased subject's events replay with `[REDACTED]` fields). The projection's offset checkpoint is
never moved — replay fills the hole behind it.

**Replay is serialized with the live runner.** Each range runs through
`AtomicBatchProcessor.executeReplay`, which takes the lock a live batch takes: on
`JdbcProjectionRepository`, the projection's `readmodel_checkpoint` row, `FOR UPDATE` (on the
subscription checkpoint processor of an at-least-once projection, its `subscription_checkpoint` row). A replay and a
live batch of one projection therefore never run at the same time, in one process or across
replicas, and a replay is safe while the runner is live. That holds for the dead-letter stores of the
framework. A store of your own, or a decorator, that inherits `discard(entry)` can remove an entry
that has just grown: stop the runner before you replay from it. The lock is what protects a
read-modify-write projection (`findById` → change a field → `save`): without it both sides can read
a row before either saves it, and one of the two writes is lost. **Idempotency does not prevent
that** — neither side applies anything twice; one side's read is stale.

Inside the lock the projection is handed what a live batch of its registration is handed
([delivery mode](../concepts.md#delivery-modes--what-a-projection-promises)):

| registration | what the replay hands the projection | a failure part-way |
|---|---|---|
| `TRANSACTIONAL_LOCAL`, `EXTERNAL_EFFECT` | the replay transaction's repository; a `BaseProjection` writes through it | rolls the whole range back |
| `AT_LEAST_ONCE_IDEMPOTENT` | `null`; the projection writes through its own repository while the replay holds the lock | leaves the writes made so far |

**A processor without that lock is refused.** `AtomicBatchProcessor.nonAtomicAtLeastOnce()` holds no
per-projection lock, so `replay` throws an `IllegalStateException` for it before it reads an entry —
the fail-safe choice, because beside a live batch the unlocked replay is exactly the lost update
above. For such a registration stop the projection's runner and call
`replayWithRunnerStopped(ProjectionName, Projection, int maxEntries)`: it feeds each range with no
lock and no transaction, and the method name is your statement that nothing else is processing the
projection, in this process or any other. Nothing verifies it. `replayWithRunnerStopped` is in turn
refused on a processor that serializes replays: `replay` works there with the runner stopped too, and
with the runner live if the dead-letter store removes an entry with one conditional delete. Under `nonAtomicAtLeastOnce()` a dead-letter entry can only come from a
projection failure, never from a checkpoint-save failure.

**`process` must still be idempotent, under every delivery mode.** That covers what the lock does
not — re-application and order:

- Replay is at-least-once. For each entry it commits the range first and discards the entry second:
  - a crash **before the replay commits** leaves the entry queued; a transactional registration's
    range rolled back, an at-least-once registration's writes so far stand, and the next replay
    applies the whole range;
  - a crash **after the replay commits and before the entry is discarded** (or a failed discard)
    leaves the range applied and the entry queued, so the next replay applies the range a second
    time and then discards the entry;
  - a crash **after the discard** leaves nothing to do.

  The checkpoint is written at none of these points, so a rerun converges on the range applied and
  no entry.
- Replay is out of order: the runner already applied later events when it moved past the range, so
  the projection sees an older event after a newer one.

Each range is fed through `Projection#processDeadLetterReplay(List, ProjectionRepository)`, which
reports whether the projection is done with the range: it applied the events, or left out on purpose
those that fail their validation. Only then is the entry discarded:

- `replayed` — the feed succeeded (or the range's events are not in the event store). The entry was
  discarded, unless it grew to a longer range during the replay: it then stays for the next one. So
  does an entry that the default `discard(entry)` of a store of your own did not find, and an `INFO`
  line says so;
- `failed` — the feed threw, or a statement on the replay transaction's repository failed and the
  projection caught its exception; the entry is kept for a later replay, and the remaining entries
  are still attempted;
- `fenced` — the feed returned normally but applied **nothing**, because a self-fencing projection
  (the deprecated `WindowedProjection`, which dedups on the highest offset it has accumulated) had already moved
  its fence past the range, or past a hole at its start. The entry is kept, not discarded, with a WARN naming the remedy: replay
  it from a fresh process (the fence is per-JVM) before the live runner advances again, or discard
  it deliberately.

**Let the exception of a failed write propagate from `process`.** A failed statement ends the whole
transaction, on PostgreSQL and on SQLite, so the projection cannot skip one row by catching the
exception: the batch or the replay fails and is rolled back anyway. A read model the mapper cannot
write is different: no statement is sent, so catching that exception leaves the row out and commits
the others. To skip an event, decide it before the write. Catching does not change what `SKIP` and
`DLQ` do either: the batch is classified by the failure the projection caught, so a row the database
refuses is given up at the first failure and a deadlock is retried, as if the exception had
propagated. An `AT_LEAST_ONCE_IDEMPOTENT` projection writes outside the replay's transaction: an
exception it catches is not seen by the replayer, and the entry is discarded.

The default `processDeadLetterReplay` calls `process(batch, repository)` and reports `true`. **A
projection wrapper or decorator must override it and forward to its delegate's
`processDeadLetterReplay`** (the shipped `TracingProjectionDecorator`,
`ValidatingProjectionDecorator` and `CacheAwareProjection` do) — a wrapper that inherits the default
reaches only the delegate's `process`, reports "applied" for a wholly fenced range, and the replayer
discards the range's only record.

<a id="per-store-replay"></a>Each projection replays on the processor of its own checkpoint target — the same
`CheckpointTarget` its runner registration reads and commits through — so one replayer serves
projections of several read-model stores and a replay never runs on another store's processor:

```java
// The read-model store a projection is routed to, or the event store's subscription checkpoint
// for an at-least-once projection routed to no store.
Map<ProjectionName, CheckpointTarget> targets =
    Map.of(
        ProjectionName.of("order_summary"), readModelStore.checkpointTarget(),
        ProjectionName.of("audit_feed"), offsetStore.subscriptionCheckpoint()); // writes elsewhere
ProjectionDeadLetterReplayer replayer =
    new ProjectionDeadLetterReplayer(eventStore, projectionDeadLetterStore, targets::get);

ProjectionDeadLetterReplayer.ReplayResult result =
    replayer.replay(
        ProjectionName.of("order_summary"),
        orderSummaryProjection,
        ProjectionDeliveryMode.TRANSACTIONAL_LOCAL, // as registered
        100);
// result.replayed(), result.failed(), result.fenced()
```

A projection the function returns `null` for is refused before any entry is read. For a runner
whose projections all commit through one default pair, `new ProjectionDeadLetterReplayer(eventStore,
projectionDeadLetterStore, atomicProcessor)` takes that one processor.

**Build the map from the routes, not from the mode — a wrong map fails silently.** Nothing checks
the function against the runner's routing (an integration keeps the routed targets to itself), so
read each projection's target from the runner's startup INFO line (`… (checkpoint target
'<target>') …`) or its `store` health detail. The trap is an `AT_LEAST_ONCE_IDEMPOTENT`
`BaseProjection` over the injected `ProjectionRepository`: that repository is the `postgres`
store's, so routing sends the projection to the `postgres` store by its `writeTarget()` (rule 2 of
[How a projection finds its store](../read-model-stores.md#how-a-projection-finds-its-store)), and it checkpoints in
`readmodel_checkpoint`, not on the subscription checkpoint. Mapped to
`offsetStore.subscriptionCheckpoint()`, its replay locks the `subscription_checkpoint` row (seeding
a stray one) while its live batches lock `readmodel_checkpoint`: replay and live batches do not
exclude each other, and a read-modify-write update can be lost — exactly what the replayer's lock
exists to prevent. Only an at-least-once projection that writes outside every store belongs on the
subscription checkpoint. A transactional projection mapped to the wrong store has its range written
into that store's database instead of its own.

### Saga dead-letter replay

Saga poison events are quarantined by the `SagaRunner` (the saga is FAULTED) rather than failing the
subscription. `SagaDeadLetterReplayer` replays quarantined events once a fix has shipped. It decides
only from what the stores recorded and never un-faults a saga row itself: it re-feeds the event
through the runner, a FAULTED row is cleared only by that feed's own successful state write, and an
entry is discarded only on `REPLAYED` (the feed succeeded, or the event was moot because the saga
row is already terminal). A feed that faults again re-records the fault and keeps the entry
(`STILL_POISON`). Like the projection replayer it is manual and
operator-triggered, with no polling loop.

- `replayAll(SagaId)` drains every entry of the saga in offset order — its own entries plus any
  null-saga entries already resolved to it — and returns one `ReplayOutcome` per drain step, in the
  order attempted (a deferred entry that is retried after a start entry lands appears twice). A
  correlated entry that is ahead of the saga's genesis (no saga row yet, or the start event not
  applied) is deferred (`SAGA_ROW_PENDING` — metered as `streamrune.saga.replay_deferred`, never as
  `streamrune.saga.replayed`) and fed once a start entry is replayed in the same drain; any other
  outcome than `REPLAYED` stops the drain, so nothing is ever fed ahead of a blocker. If deferred
  entries are left at the end — the start event is still poison or was discarded, its live
  redelivery has not completed, or the saga row was deleted — the drain logs a WARN and keeps them:
  re-run `replayAll` once the genesis lands, or discard them. An entry over a deliberately deleted
  saga row stays quarantined until you discard it.
- `replay(SagaId, GlobalOffset)` replays one entry and is refused with `OLDER_ENTRY_PENDING` while an
  older entry of the same saga is still pending. Pass a `null` `SagaId` for a null-saga
  (routing-poison) entry — one whose saga could not be identified when it was quarantined. The
  replayer resolves its target through the runner's routers and answers `TARGET_PENDING` when that
  target is FAULTED, genesis-pending or has an older entry pending; drain the target with
  `replayAll`, and the entry is applied at its offset position.
- The `force` overloads, `replay(SagaId, GlobalOffset, true)` and `replayAll(SagaId, true)`, bypass
  only the two key-age refusals (`STALE_REDRIVE_BLOCKED`, `STALE_COMPENSATION_BLOCKED`), after you
  have reconciled; they never bypass ordering (`OLDER_ENTRY_PENDING`, `SAGA_ROW_PENDING`). Both
  refusals are active only when the builder's `inboxRetentionMaxAge` is set to your
  `streamrune.inbox.retention-max-age`; unset (or zero/negative) they are inert. `force` is your
  at-least-once acknowledgement for the saga and also reaches the step executor, whose own key-age
  guard then resumes a stale compensation episode instead of refusing it — a compensation whose
  inbox key was already pruned executes again (see the saga guide).
- `discard(SagaId, GlobalOffset)` removes an entry explicitly and, once the saga has no entry left,
  clears its dead-letter shield. It is the remedy for `EVENT_NOT_FOUND` (the event store cannot
  read the entry's offset); `EVENT_NOT_FOUND`, `ENTRY_NOT_FOUND` and the `STALE_*` refusals
  leave the saga row unchanged.
- A `FAULTED` saga with no entry left has nothing to drain, and no automatic driver selects a
  `FAULTED` row. `resumeFaulted(SagaId)` resumes a compensation episode the compensation-retry
  sweeper or the timeout runner gave up on; `compensateFaulted(SagaId)` compensates a saga a forward
  step faulted once its poison entry was discarded — the claim its timeout would have made. A
  `discard` that leaves such a row logs a WARN naming the remedy (see the saga guide).

The complete outcome set is `REPLAYED`, `STILL_POISON`, `ENTRY_NOT_FOUND`, `EVENT_NOT_FOUND`,
`STALE_REDRIVE_BLOCKED`, `STALE_COMPENSATION_BLOCKED`, `TARGET_PENDING`, `SAGA_ROW_PENDING` and
`OLDER_ENTRY_PENDING`; see the [saga guide's replay-outcome table](saga.md) for each outcome's entry
disposition and remedy.

```java
SagaDeadLetterReplayer replayer = SagaDeadLetterReplayer.builder()
    .sagaDeadLetterStore(sagaDeadLetterStore)
    .sagaStore(sagaStore)         // the store object the SagaRunner was built with
    .eventStore(eventStore)
    .sagaRunner(sagaRunner)
    .inboxRetentionMaxAge(Duration.ofDays(7))  // = streamrune.inbox.retention-max-age
    .build();

SagaDeadLetterReplayer.ReplayOutcome outcome =
    replayer.replay(SagaId.of("order-fulfillment-42"), GlobalOffset.of(9876));

List<SagaDeadLetterReplayer.ReplayOutcome> outcomes =
    replayer.replayAll(SagaId.of("order-fulfillment-42"));
```

For how sagas quarantine poison events and the `FAULTED` state machine that produces these entries,
see the [Saga guide](saga.md).

## Quick example

```java
// Custom RetryPolicy: 5 attempts, 100ms initial, 1.5x backoff, no jitter
RetryPolicy policy = new RetryPolicy(5, Duration.ofMillis(100), 1.5, false);

// Compute delay for attempt 3: 100ms * 1.5^2 = 225ms
Duration delay = policy.delayForAttempt(3);

// Circuit breaker: open after 3 failures, recover after 10 seconds
CircuitBreakerCommandInterceptor cb =
    new CircuitBreakerCommandInterceptor(3, Duration.ofSeconds(10));

String state = cb.circuitState(); // "CLOSED" | "OPEN" | "HALF_OPEN"
```

## Full example

```java
RetryPolicy retryPolicy = new RetryPolicy(
    5,                        // maxAttempts
    Duration.ofMillis(100),   // initialDelay
    2.0,                      // backoffMultiplier
    true                      // jitterEnabled
);

CircuitBreakerCommandInterceptor circuitBreaker =
    new CircuitBreakerCommandInterceptor(
        5,                        // failureThreshold
        Duration.ofSeconds(30)    // cooldown
    );

VirtualThreadCommandBus commandBus = VirtualThreadCommandBus.builder()
    .eventStore(eventStore)
    .eventTypeRegistry(typeRegistry)
    .locker(locker)
    .retryPolicy(retryPolicy)
    .snapshotPolicy(SnapshotPolicy.everyNEvents(100))
    .interceptors(circuitBreaker)
    .build();

try {
    commandBus.execute(new PlaceOrder(orderId, items));
} catch (CircuitBreakerOpenException e) {
    throw new ServiceUnavailableException("Command bus temporarily unavailable");
}
```

## Configuration

Defaults are written as the [configuration reference](../configuration.md#how-defaults-are-written) describes.

| Property | Spring | Quarkus | Micronaut | Default |
|---|---|---|---|---|
| Max retry attempts | `streamrune.retry-max-attempts` | `streamrune.retry-max-attempts` | `streamrune.retry-max-attempts` | 3 |
| Initial delay (`Duration`) | `streamrune.retry-initial-delay` | `streamrune.retry-initial-delay` | `streamrune.retry-initial-delay` | 50ms |
| Backoff multiplier | `streamrune.retry-backoff-multiplier` | `streamrune.retry-backoff-multiplier` | `streamrune.retry-backoff-multiplier` | 2.0 |
| CB failure threshold | `streamrune.circuit-breaker-failure-threshold` | `streamrune.circuit-breaker-failure-threshold` | `streamrune.circuit-breaker-failure-threshold` | 5 |
| CB cooldown (`Duration`) | `streamrune.circuit-breaker-cooldown` | `streamrune.circuit-breaker-cooldown` | `streamrune.circuit-breaker-cooldown` | 30s |

All three integrations bind the same keys (Spring `StreamRuneProperties`, Quarkus
`StreamRuneQuarkusProperties`, Micronaut `StreamRuneMicronautProperties`). The auto-configured bus
always enables jitter; `jitterEnabled` has no property.

Spring example:

```properties
streamrune.retry-max-attempts=5
streamrune.retry-initial-delay=100ms
streamrune.retry-backoff-multiplier=1.5
streamrune.circuit-breaker-failure-threshold=3
streamrune.circuit-breaker-cooldown=10s
```

## Caveats

- Retry only applies to `OptimisticLockException` and `LockException`. Domain exceptions propagate immediately.
- Business rejections (`DomainException`, `ValidationException`, `AuthorizationException`,
  `IllegalArgumentException`) are never dead-lettered, even with a `deadLetterQueue` configured —
  see [Dead-letter queue](#dead-letter-queue) above.
- `jitterEnabled=true` (default) applies equal jitter (a random factor in `[0.5, 1.5)` around the base delay). Disable jitter only in tests where deterministic timing matters.
- `CircuitBreakerCommandInterceptor` is stateful and singleton — do not instantiate multiple instances accidentally.
- A `cooldown` of `Duration.ZERO` is valid (immediately allows a probe after opening) — useful for testing but risky in production.
- Circuit breaker state is in-memory — it resets on application restart.
- `circuitState()` is string-based — parse carefully if building dashboards.
