package org.streamrune.e2e;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.*;
import org.streamrune.core.outbox.*;
import org.streamrune.core.types.*;
import org.streamrune.integration.tck.SqliteTestDatabases;
import org.streamrune.runtime.*;
import org.streamrune.sqlite.*;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultSchedule;

/**
 * A command is applied, its acknowledgement is lost and it is dead-lettered. Its replay begins
 * while the inbox still has the row, and waits until the sweeper has pruned it: the command is not
 * applied a second time.
 */
class SqliteReplayAcrossRetentionIT {
  public record Increase(String id) implements Command {}

  public record Delta(int n) implements DomainEvent {}

  public record Total(int n) implements AggregateState {}

  static final class Counter implements Decider<Increase, Total, Delta> {
    public Total initialState() {
      return new Total(0);
    }

    public Total evolve(Total s, Delta e) {
      return new Total(s.n() + e.n());
    }

    public List<Delta> decide(Increase c, Total s) {
      return List.of(new Delta(1));
    }
  }

  static final class TestClock extends Clock {
    volatile Instant now;

    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    public Clock withZone(ZoneId zone) {
      return Clock.fixed(now, zone);
    }

    public Instant instant() {
      return now == null ? Instant.now() : now;
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"before", "at", "after", "crossing", "scheduled"})
  void replayDuringSweep(String when, @TempDir Path dir) throws Exception {
    try (var files = new SqliteTestDatabases(dir);
        var pool = files.create();
        var db = SqliteDatabase.open(pool)) {
      exercise(when, db);
    }
  }

  private void exercise(String when, SqliteDatabase db) throws Exception {
    var clock = new TestClock();
    var types = SimpleEventTypeRegistry.builder().registerEvent(Delta.class).build();
    var inbox = new SqliteCommandInbox(db, clock);
    var out = new SqliteOutboxStore(db);
    var queue = new SqliteDeadLetterQueue(db, clock);
    var age = Duration.ofDays(7);
    var cmd = new Increase(UUID.randomUUID().toString());
    var key = IdempotencyKey.of(cmd.id());
    var entered = new CountDownLatch(1);
    var proceed = new CountDownLatch(1);
    boolean scheduled = when.equals("scheduled");
    boolean crossing = scheduled || when.equals("crossing");
    var pause =
        new CommandInterceptor() {
          public boolean before(CommandContext ctx) {
            entered.countDown();
            try {
              return proceed.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
              throw new AssertionError(ex);
            }
          }
        };
    {
      var store =
          new SqliteEventStoreFactory(db, types)
              .clock(clock)
              .commandInbox(inbox)
              .outboxStore(out)
              .outboxEventMapper(
                  e ->
                      List.of(
                          OutboxEntry.pending(
                              OutboxEntryId.of(e.metadata().eventId().value()),
                              "{}",
                              "Delta",
                              e.streamId())))
              .create();
      var fault =
          FaultSchedule.none()
              .crashAfter("appendWithKey")
              .throwing(() -> new EventStoreException("ack lost"));
      try (var original =
          VirtualThreadCommandBus.builder()
              .eventTypeRegistry(types)
              .eventStore(new FaultInjectingEventStore(store, fault))
              .commandInbox(inbox)
              .clock(clock)
              .inboxRetentionMaxAge(age)
              .deadLetterQueue(queue)
              .objectMapper(new ObjectMapper())
              .register(
                  AggregateType.of("counter"),
                  Increase.class,
                  c -> AggregateId.of(c.id()),
                  new Counter())
              .build()) {
        assertThrows(CommandDeadLetteredException.class, () -> original.execute(cmd, key));
      }
      var entry = queue.findByIdempotencyKey(key).getFirst();
      var first = inbox.find(key).orElseThrow();
      assertEquals(1, first.finalVersion().value());
      assertFalse(first.processedAt().isBefore(entry.firstAttemptAt()));
      var boundary = entry.firstAttemptAt().plus(age);
      clock.now =
          when.equals("at")
              ? boundary
              : when.equals("after")
                  ? first.processedAt().plus(age).plusSeconds(1)
                  : boundary.minusMillis(1);
      if (!crossing) {
        proceed.countDown();
        inbox.deleteProcessedBefore(clock.instant().minus(age), StopSignal.NEVER);
      }
      try (var bus =
              VirtualThreadCommandBus.builder()
                  .eventTypeRegistry(types)
                  .eventStore(store)
                  .commandInbox(inbox)
                  .clock(clock)
                  .inboxRetentionMaxAge(age)
                  .interceptors(pause)
                  .deadLetterQueue(queue)
                  .objectMapper(new ObjectMapper())
                  .register(
                      AggregateType.of("counter"),
                      Increase.class,
                      c -> AggregateId.of(c.id()),
                      new Counter())
                  .build();
          var runner =
              DeadLetterRetryRunner.builder()
                  .deadLetterQueue(queue)
                  .commandBus(bus)
                  .clock(clock)
                  .pollInterval(Duration.ofMillis(100))
                  .inboxRetentionMaxAge(age)
                  .objectMapper(new ObjectMapper())
                  .build();
          var executor = Executors.newVirtualThreadPerTaskExecutor()) {
        var answer =
            executor.submit(
                () -> {
                  if (scheduled) {
                    runner.start();
                    return "scheduled";
                  }
                  return runner.retry(entry.commandId()).name();
                });
        if (crossing) {
          try {
            assertTrue(entered.await(12, TimeUnit.SECONDS));
            assertTrue(inbox.find(key).isPresent());
            clock.now = first.processedAt().plus(age).plusSeconds(1);
            inbox.deleteProcessedBefore(clock.instant().minus(age), StopSignal.NEVER);
            assertTrue(inbox.find(key).isEmpty());
          } finally {
            proceed.countDown();
          }
        }
        var result = answer.get(15, TimeUnit.SECONDS);
        if (scheduled) {
          for (int i = 0; i < 100 && !queue.findByIdempotencyKey(key).isEmpty(); i++)
            Thread.sleep(25);
          runner.close();
        }
        int count = store.readGlobalStream(GlobalOffset.initial(), 10).size();
        long pending = out.countByStatus(OutboxStatus.PENDING);
        int left = queue.findByIdempotencyKey(key).size();
        String observed =
            when
                + " outcome="
                + result
                + " events="
                + count
                + " outbox="
                + pending
                + " dlq="
                + left
                + " inbox="
                + inbox.find(key).map(x -> x.finalVersion().value()).orElse(-1L);
        assertEquals(1, count, observed);
        assertEquals(1, pending, observed);
        if (!scheduled)
          assertEquals(
              crossing || when.equals("after") ? "STALE_REPLAY_BLOCKED" : "REPLAYED", result);
        assertEquals(crossing || when.equals("after") ? 1 : 0, left);
      }
    }
  }
}
