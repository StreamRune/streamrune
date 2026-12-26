package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.LockException;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.runtime.CommandDeadLetteredException;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.TestEventTypes;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A command interrupted while it waits to be retried is stored in the {@code dead_letter_queue}
 * table before its failure reaches the caller, and the thread is still interrupted afterwards.
 */
@Testcontainers
@Timeout(120)
class InterruptedCommandDeadLetterIT {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Adjusted.class)
          .registerState("CounterState", CounterState.class)
          .build();

  @Container static final PostgreSQLContainer PG = PostgresTestImage.container();

  private static HikariDataSource pool;

  @BeforeAll
  static void initSchema() throws SQLException {
    pool = pool(3, true);
    new PostgresEventStoreFactory(pool, TYPES).create();
  }

  private static HikariDataSource pool(int size, boolean autoCommit) throws SQLException {
    var created = new HikariDataSource();
    created.setJdbcUrl(PG.getJdbcUrl());
    created.setUsername(PG.getUsername());
    created.setPassword(PG.getPassword());
    created.setMaximumPoolSize(size);
    created.setAutoCommit(autoCommit);
    created.getConnection().close(); // opened here, not on the interrupted thread
    return created;
  }

  @AfterAll
  static void closePool() {
    pool.close();
  }

  @BeforeEach
  void clean() throws Exception {
    try (var connection = pool.getConnection();
        var statement = connection.createStatement()) {
      statement.execute("DELETE FROM dead_letter_queue");
    }
  }

  @Test
  void onAVirtualThread_theCallerIsToldOfTheStoredEntry() throws Exception {
    interruptedInTheBackoff(Thread.ofVirtual(), pool);
  }

  @Test
  void onAVirtualThread_overAPoolInManualCommit() throws Exception {
    try (var manualCommit = pool(2, false)) {
      interruptedInTheBackoff(Thread.ofVirtual(), manualCommit);
    }
  }

  @Test
  void onAVirtualThread_overConnectionsOpenedOnDemand() throws Exception {
    var unpooled = new PGSimpleDataSource();
    unpooled.setUrl(PG.getJdbcUrl());
    unpooled.setUser(PG.getUsername());
    unpooled.setPassword(PG.getPassword());
    interruptedInTheBackoff(Thread.ofVirtual(), unpooled);
  }

  @Test
  void onAPlatformThread() throws Exception {
    interruptedInTheBackoff(Thread.ofPlatform(), pool);
  }

  private void interruptedInTheBackoff(Thread.Builder threads, DataSource deadLetters)
      throws Exception {
    var appended = new CountDownLatch(1);
    var contended =
        FaultSchedule.none()
            .throwing(
                () -> {
                  appended.countDown();
                  return new LockException("the stream is locked");
                })
            .failAlways("append");
    var bus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(TestEventTypes.simpleNames())
            .eventStore(new FaultInjectingEventStore(new InMemoryEventStore(TYPES), contended))
            .deadLetterQueue(new PostgresDeadLetterQueue(deadLetters))
            .objectMapper(new ObjectMapper())
            .retryPolicy(new RetryPolicy(3, Duration.ofSeconds(60), 1.0, false))
            .register(
                AggregateType.of("counter"),
                Adjust.class,
                c -> AggregateId.of(c.id()),
                new CounterDecider())
            .build();
    var failure = new AtomicReference<Throwable>();
    var stillInterrupted = new AtomicBoolean();
    Thread caller =
        threads.start(
            () -> {
              try {
                bus.execute(new Adjust("c-1", 1));
              } catch (Throwable t) {
                failure.set(t);
              }
              stillInterrupted.set(Thread.currentThread().isInterrupted());
            });

    assertThat(appended.await(10, TimeUnit.SECONDS)).isTrue();
    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (caller.getState() != Thread.State.TIMED_WAITING) {
      assertThat(System.nanoTime()).as("state %s", caller.getState()).isLessThan(deadline);
      Thread.sleep(1);
    }
    caller.interrupt();
    assertThat(caller.join(Duration.ofSeconds(20))).isTrue();
    bus.close();

    assertThat(stillInterrupted).isTrue();
    SoftAssertions.assertSoftly(
        softly -> {
          softly
              .assertThat(storedCommands())
              .as("entries stored, after suppressed %s", suppressed(failure))
              .hasSize(1);
          softly.assertThat(failure.get()).isInstanceOf(CommandDeadLetteredException.class);
        });
  }

  private static List<String> suppressed(AtomicReference<Throwable> failure) {
    return java.util.stream.Stream.iterate(
            failure.get(), java.util.Objects::nonNull, Throwable::getCause)
        .flatMap(t -> java.util.Arrays.stream(t.getSuppressed()))
        .map(t -> t + " <- " + t.getCause())
        .toList();
  }

  private static List<String> storedCommands() {
    var ids = new java.util.ArrayList<String>();
    try (var connection = pool.getConnection();
        var statement = connection.createStatement();
        var rows = statement.executeQuery("SELECT command_id FROM dead_letter_queue")) {
      while (rows.next()) {
        ids.add(rows.getString(1));
      }
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
    return ids;
  }

  record Adjust(String id, int delta) implements Command {}

  record Adjusted(String id, int delta) implements DomainEvent {}

  record CounterState(int value) implements AggregateState {}

  static final class CounterDecider implements Decider<Adjust, CounterState, Adjusted> {
    @Override
    public CounterState initialState() {
      return new CounterState(0);
    }

    @Override
    public List<Adjusted> decide(Adjust command, CounterState state) {
      return List.of(new Adjusted(command.id(), command.delta()));
    }

    @Override
    public CounterState evolve(CounterState state, Adjusted event) {
      return new CounterState(state.value() + event.delta());
    }
  }
}
