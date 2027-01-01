package org.streamrune.test;

import static org.streamrune.runtime.jdbc.StoreArguments.requireArgument;
import static org.streamrune.runtime.jdbc.StoreArguments.requirePositiveLimit;

import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StopSignal;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.LogSanitizer;
import org.streamrune.runtime.jdbc.RetentionBatches;
import org.streamrune.runtime.jdbc.StorableJson;

/**
 * In-memory {@link DeadLetterQueue} for unit tests.
 *
 * <p>Thread-safe: the entries live in a {@link CopyOnWriteArrayList}, so reads see a consistent
 * snapshot, and every method that changes the entries is {@code synchronized}, so finding an entry
 * and adding, replacing or removing it are one step: an attempt counted while another thread
 * discards an entry loses none. Not suitable for production use.
 *
 * <p>{@code publishedAt} (the sort key of {@link #read} and {@link #readRetryable}) is stamped from
 * the injected {@link Clock} — pass a {@link MutableClock} for deterministic ordering. The no-arg
 * constructor uses {@link Clock#systemUTC()}.
 *
 * <p><b>Concurrency divergence from PostgresDeadLetterQueue (documented, not modeled).</b> The
 * production {@code PostgresDeadLetterQueue#readRetryable} selects rows with {@code FOR UPDATE SKIP
 * LOCKED} so that two retry schedulers polling at the <em>same instant</em> never pick up the same
 * rows. That row lock is held only for the duration of the read transaction and is released the
 * moment the connection is returned; it is <em>not</em> a persistent claim. Consequently — in both
 * production and this double — a <em>sequential</em> second {@link #readRetryable} call returns the
 * same entry again: nothing has been claimed, only locked-then-released. An entry stops being
 * returned solely because {@link #updateAttempts} pushed its {@code dlqAttempts} to or above {@code
 * maxRetries}, or it was {@link #discard discarded} — exactly how {@code DeadLetterRetryRunner}
 * drives the queue. This double therefore reproduces the production sequential behavior faithfully.
 *
 * <p>The single behavior an in-memory double cannot reproduce is the true <em>concurrent</em>
 * row-lock: two threads calling {@link #readRetryable} at the same instant here both observe every
 * eligible entry (no SKIP LOCKED), so a test must not rely on this double to deduplicate concurrent
 * pollers. Modeling a persistent claimed-set was deliberately rejected: production releases the
 * lock on commit, so a non-releasing claim would itself diverge (a second sequential poll would
 * wrongly see nothing). The faithful, lighter choice is to match the sequential contract and
 * document the concurrent gap here. See {@link InMemoryOutboxStore} for a store whose production
 * counterpart <em>does</em> persist claims and which therefore models them.
 *
 * <p><b>One entry per command name under a key</b>, as {@link DeadLetterQueue#publish} requires of
 * a queue that looks entries up by key: a keyed request for a command — its stored name and its
 * stream — this queue already holds under the key stores nothing. Two names of one command (a
 * rename window) are two entries; both replay under the key and the inbox deduplicates them.
 * Publishing is serialized, so two concurrent such requests store one entry, as the production
 * unique index does.
 *
 * <p><b>The payload.</b> JSON that the PostgreSQL and SQLite queues cannot store (U+0000, a number
 * {@code numeric} cannot hold, half of a surrogate pair written as an escape) is refused with
 * {@link UnstorableValueException}, and nothing is stored. Those queues also refuse text that is
 * not JSON; this one stores it, so a test can publish a placeholder.
 *
 * <p>Use {@link #all()} in assertions to inspect all stored entries directly.
 */
public final class InMemoryDeadLetterQueue implements DeadLetterQueue {

  private final CopyOnWriteArrayList<DeadLetterEntry> entries = new CopyOnWriteArrayList<>();
  private final Clock clock;

  /** Creates a queue reading time from {@link Clock#systemUTC()}. */
  public InMemoryDeadLetterQueue() {
    this(Clock.systemUTC());
  }

  /**
   * Creates a queue reading time from the given clock (e.g. a {@link MutableClock}).
   *
   * @param clock the clock to read the time from
   */
  public InMemoryDeadLetterQueue(Clock clock) {
    this.clock = Objects.requireNonNull(clock, "clock is required");
  }

  @Override
  public synchronized void publish(DeadLetterPublishRequest request) {
    requireArgument(request, "request");
    String payload = request.commandPayload();
    String refusal = StorableJson.isJson(payload) ? StorableJson.jsonbRefusal(payload) : null;
    if (refusal != null) {
      throw new UnstorableValueException(
          "Failed to publish to dead letter queue: "
              + LogSanitizer.sanitizeForLog(request.commandId().value())
              + ": "
              + refusal);
    }
    if (request.idempotencyKey() != null
        && entries.stream()
            .anyMatch(
                e ->
                    request.idempotencyKey().equals(e.idempotencyKey())
                        && request.commandType().equals(e.commandType())
                        && Objects.equals(request.streamId(), e.streamId()))) {
      return;
    }
    if (entries.stream().anyMatch(e -> e.commandId().equals(request.commandId()))) {
      throw new EventStoreException(
          "Failed to publish to dead letter queue: command "
              + request.commandId().value()
              + " is already queued");
    }
    entries.add(
        new DeadLetterEntry(
            request.commandId(),
            request.commandType(),
            request.commandPayload(),
            request.streamId(),
            request.errorType(),
            request.errorMessage(),
            request.attempts(),
            request.timestamp(),
            clock.instant(),
            0,
            null,
            request.correlationId(),
            request.userId(),
            request.traceId(),
            request.idempotencyKey()));
  }

  @Override
  public List<DeadLetterEntry> read(int limit) {
    requirePositiveLimit(limit);
    return entries.stream()
        .sorted(Comparator.comparing(DeadLetterEntry::publishedAt).reversed())
        .limit(limit)
        .toList();
  }

  @Override
  public List<DeadLetterEntry> findByIdempotencyKey(IdempotencyKey key) {
    requireArgument(key, "key");
    return entries.stream()
        .filter(e -> key.equals(e.idempotencyKey()))
        .sorted(Comparator.comparing(DeadLetterEntry::publishedAt))
        .toList();
  }

  @Override
  public long countPending() {
    return entries.size();
  }

  @Override
  public Set<String> storedCommandTypes() {
    return entries.stream()
        .map(DeadLetterEntry::commandType)
        .collect(Collectors.toUnmodifiableSet());
  }

  @Override
  public long countAwaitingOperator(
      int maxRetries, boolean countUnkeyed, Instant keyedFirstAttemptBefore) {
    return entries.stream()
        .filter(e -> e.dlqAttempts() < maxRetries)
        .filter(
            e ->
                e.idempotencyKey() == null
                    ? countUnkeyed
                    : keyedFirstAttemptBefore != null
                        && e.firstAttemptAt().isBefore(keyedFirstAttemptBefore))
        .count();
  }

  @Override
  public synchronized void discard(CommandId commandId) {
    requireArgument(commandId, "commandId");
    entries.removeIf(e -> e.commandId().equals(commandId));
  }

  @Override
  public synchronized void updateAttempts(
      CommandId commandId, int dlqAttempts, Instant lastAttemptAt) {
    requireArgument(commandId, "commandId");
    requireArgument(lastAttemptAt, "lastAttemptAt");
    for (int i = 0; i < entries.size(); i++) {
      DeadLetterEntry e = entries.get(i);
      if (e.commandId().equals(commandId)) {
        entries.set(
            i,
            new DeadLetterEntry(
                e.commandId(),
                e.commandType(),
                e.commandPayload(),
                e.streamId(),
                e.errorType(),
                e.errorMessage(),
                e.attempts(),
                e.firstAttemptAt(),
                e.publishedAt(),
                dlqAttempts,
                lastAttemptAt,
                e.correlationId(),
                e.userId(),
                e.traceId(),
                e.idempotencyKey()));
        return;
      }
    }
  }

  @Override
  public List<DeadLetterEntry> readRetryable(
      int maxRetries, int limit, boolean includeUnkeyed, Instant keyedFirstAttemptAtOrAfter) {
    requirePositiveLimit(limit);
    // Order by least-recently-active — the most recent of (lastAttemptAt,
    // publishedAt) — ascending, so the entries most likely to be past their backoff sort first and
    // a recently-attempted (still backing-off) entry never sits at the head starving due entries
    // behind it. Mirrors PostgresDeadLetterQueue.SELECT_RETRYABLE's
    // `ORDER BY COALESCE(last_attempt_at, published_at) ASC`.
    return entries.stream()
        .filter(e -> e.dlqAttempts() < maxRetries)
        .filter(e -> includeUnkeyed || e.idempotencyKey() != null)
        .filter(
            e ->
                e.idempotencyKey() == null
                    || keyedFirstAttemptAtOrAfter == null
                    || !e.firstAttemptAt().isBefore(keyedFirstAttemptAtOrAfter))
        .sorted(Comparator.comparing(InMemoryDeadLetterQueue::lastActivity))
        .limit(limit)
        .toList();
  }

  /**
   * The COALESCE(last_attempt_at, published_at) sort key: last attempt if retried, else publish.
   */
  private static Instant lastActivity(DeadLetterEntry entry) {
    return entry.lastAttemptAt() != null ? entry.lastAttemptAt() : entry.publishedAt();
  }

  /**
   * {@inheritDoc}
   *
   * <p>Deletes in batches of up to 1000 entries, as the PostgreSQL and SQLite queues do.
   */
  @Override
  public int deleteOlderThan(Instant cutoff, StopSignal stop) {
    requireArgument(cutoff, "cutoff");
    return RetentionBatches.deleteUntilDrainedOrStopped(stop, () -> deleteBatch(cutoff));
  }

  private synchronized int deleteBatch(Instant cutoff) {
    int[] deleted = {0};
    entries.removeIf(
        e -> {
          if (deleted[0] < InMemoryRetention.DELETE_BATCH_SIZE
              && e.publishedAt().isBefore(cutoff)) {
            deleted[0]++;
            return true;
          }
          return false;
        });
    return deleted[0];
  }

  /**
   * Returns all entries in the order they were published. Use in test assertions.
   *
   * @return all entries, in the order they were published
   */
  public List<DeadLetterEntry> all() {
    return List.copyOf(entries);
  }
}
