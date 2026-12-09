package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.subscription.EventListener;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A page that fails is delivered again after the subscription's failure backoff, however many
 * notifications arrive meanwhile: a listener that throws on every page, a polling interval of one
 * second, and a writer that appends an event every 25 ms for six seconds, so that every append
 * notifies. The polling subscription, the hybrid one and the LISTEN/NOTIFY one each try the page
 * about as often as the backoff allows, not once per notification.
 */
@Testcontainers
@Timeout(value = 300, unit = TimeUnit.SECONDS)
class FailingPageNotificationBackoffIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("failing_page_backoff");

  record Mark(String id) implements DomainEvent {}

  private static final AggregateType TYPE = AggregateType.of("mark");
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(Mark.class).build();
  private static final Duration INTERVAL = Duration.ofSeconds(1);
  private static final long RUN_MILLIS = 6_000;

  /**
   * The most deliveries a page that always fails can get in the run, with room for its timing: the
   * first try, then a retry after backoffs of at least 0.5, 1 and 2 seconds (the polling interval
   * doubled per failure, the jitter taking off at most half), so four tries within six seconds.
   */
  private static final int MOST_DELIVERIES = 8;

  private PGSimpleDataSource direct;
  private PostgresEventStore store;
  private int streams;
  private AutoCloseable subscription;

  @BeforeEach
  void schema() throws Exception {
    direct = new PGSimpleDataSource();
    direct.setUrl(PG.getJdbcUrl());
    direct.setUser(PG.getUsername());
    direct.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(direct, TYPES).create().close();
    try (Connection c = direct.getConnection();
        Statement st = c.createStatement()) {
      st.execute("TRUNCATE event_stream, subscription_checkpoint, subscription_leases");
      st.execute("UPDATE global_offset_sequence SET next_value = 0 WHERE id = 1");
    }
    store = PostgresEventStore.builder().dataSource(direct).typeRegistry(TYPES).build();
  }

  @AfterEach
  void close() throws Exception {
    if (subscription != null) {
      subscription.close();
    }
    store.close();
  }

  @Test
  void aPollingSubscriptionTriesAFailingPageOncePerBackoff() throws Exception {
    AtomicInteger deliveries = new AtomicInteger();
    AtomicBoolean stopped = new AtomicBoolean();
    PollingEventSubscription polling =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("backoff-polling"))
            .eventStore(store)
            .offsetStore(new PostgresOffsetStore(direct))
            .listener(failing(deliveries, stopped))
            .config(new SubscriptionConfig(false, INTERVAL, Duration.ZERO))
            .build();
    subscription = polling;
    polling.start();

    int count = deliveriesWhileAppending(deliveries, stopped);

    assertThat(count).isBetween(2, MOST_DELIVERIES);
  }

  @Test
  void aHybridSubscriptionTriesAFailingPageOncePerBackoff_whateverIsNotified() throws Exception {
    AtomicInteger deliveries = new AtomicInteger();
    AtomicBoolean stopped = new AtomicBoolean();
    HybridEventSubscription hybrid =
        HybridEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("backoff-hybrid"))
            .dataSource(direct)
            .eventStore(store)
            .offsetStore(new PostgresOffsetStore(direct))
            .listener(failing(deliveries, stopped))
            .config(new SubscriptionConfig(true, INTERVAL, Duration.ZERO))
            .build();
    subscription = hybrid;
    hybrid.start();
    Thread.sleep(500); // the LISTEN connection is up

    int count = deliveriesWhileAppending(deliveries, stopped);

    assertThat(count)
        .as("deliveries of a page that fails every time, in 6 s at a 1 s polling interval")
        .isBetween(2, MOST_DELIVERIES);
  }

  @Test
  void aNotificationSubscriptionTriesAFailingPageOncePerBackoff_whateverIsNotified()
      throws Exception {
    AtomicInteger deliveries = new AtomicInteger();
    AtomicBoolean stopped = new AtomicBoolean();
    PostgresNotificationSubscription notification =
        PostgresNotificationSubscription.builder(SubscriptionName.of("backoff-notification"))
            .listenDataSource(direct)
            .eventStore(store)
            .offsetStore(new PostgresOffsetStore(direct))
            .listener(failing(deliveries, stopped))
            .config(new SubscriptionConfig(true, INTERVAL, Duration.ZERO))
            .fetchSize(100)
            .build();
    subscription = notification;
    notification.start();
    Thread.sleep(500);

    int count = deliveriesWhileAppending(deliveries, stopped);

    assertThat(count)
        .as("deliveries of a page that fails every time, in 6 s at a 1 s polling interval")
        .isBetween(2, MOST_DELIVERIES);
    assertThat(notification.isRunning()).isTrue();
  }

  /** Appends every 25 ms for the run and returns how often the failing listener was called. */
  private int deliveriesWhileAppending(AtomicInteger deliveries, AtomicBoolean stopped)
      throws Exception {
    append();
    long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(RUN_MILLIS);
    while (System.nanoTime() < end) {
      append();
      Thread.sleep(25);
    }
    stopped.set(true);
    return deliveries.get();
  }

  private void append() {
    StreamId stream = StreamId.of(TYPE, AggregateId.of("m-" + (++streams)));
    store.append(
        stream,
        List.of(
            new EventEnvelope(
                GlobalOffset.initial(),
                stream,
                Version.initial(),
                TYPES.eventTypeOf(Mark.class),
                new Mark("m"),
                new EventMetadata(
                    IdGenerator.generateEventId(),
                    IdGenerator.generateCommandId(),
                    null,
                    CorrelationId.of(IdGenerator.generateCommandId().value()),
                    null,
                    null,
                    Instant.now(),
                    Map.of()))),
        Version.initial());
  }

  private static EventListener failing(AtomicInteger deliveries, AtomicBoolean stopped) {
    return page -> {
      if (!stopped.get()) {
        deliveries.incrementAndGet();
      }
      throw new IllegalStateException("the downstream refuses");
    };
  }
}
