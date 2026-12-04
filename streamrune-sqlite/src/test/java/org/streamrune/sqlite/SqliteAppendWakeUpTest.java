package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.OutboxPoller;
import org.streamrune.runtime.PollingEventSubscription;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.EventStoreContract.ContractEvent;

/**
 * Which appends give the database file's append signal, who shares it, and that a subscription and
 * the outbox relay are woken by it.
 */
class SqliteAppendWakeUpTest {

  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("order"), AggregateId.of("o-1"));
  private static final String COMMAND = "com.example.PlaceOrder";
  private static final Duration HOUR = Duration.ofHours(1);
  private static final long PATIENCE_SECONDS = 20;

  @TempDir Path dir;

  private final List<AutoCloseable> opened = new ArrayList<>();

  @AfterEach
  void closeAll() throws Exception {
    for (AutoCloseable resource : opened.reversed()) {
      resource.close();
    }
  }

  // ── Which appends signal ────────────────────────────────────────────────────────────────────

  @Test
  void anAppendSignalsOnce() {
    SqliteDatabase database = database();
    EventStore store = store(database);

    store.append(STREAM, events(1, 3), Version.initial());

    assertThat(database.appendSignal().current()).isEqualTo(1);
  }

  @Test
  void aKeyedAppendSignalsOnce_itsReplayDoesNot() {
    SqliteDatabase database = database();
    EventStore store = store(database);
    IdempotencyKey key = IdempotencyKey.of("k-1");

    store.appendWithKey(STREAM, events(1, 2), Version.initial(), key, COMMAND);
    assertThat(database.appendSignal().current()).isEqualTo(1);

    var replay = store.appendWithKey(STREAM, events(1, 2), Version.initial(), key, COMMAND);

    assertThat(replay.alreadyApplied()).isTrue();
    assertThat(database.appendSignal().current()).isEqualTo(1);
  }

  @Test
  void aRefusedAppendDoesNotSignal() {
    SqliteDatabase database = database();
    EventStore store = store(database);

    assertThatThrownBy(() -> store.append(STREAM, events(6, 1), new Version(5)))
        .isInstanceOf(OptimisticLockException.class);
    IdempotencyKey key = IdempotencyKey.of("k-1");
    assertThatThrownBy(
            () -> store.appendWithKey(STREAM, events(6, 1), new Version(5), key, COMMAND))
        .isInstanceOf(OptimisticLockException.class);

    assertThat(database.appendSignal().current()).isZero();
  }

  @Test
  void anAppendOfNoEventsDoesNotSignal() {
    SqliteDatabase database = database();
    EventStore store = store(database);

    store.append(STREAM, List.of(), Version.initial());
    store.appendWithKey(STREAM, List.of(), Version.initial(), IdempotencyKey.of("k-1"), COMMAND);

    assertThat(database.appendSignal().current()).isZero();
  }

  /** A trigger leaves a broken deferred foreign key behind each event, so every COMMIT fails. */
  @Test
  void anAppendWhoseCommitFailsDoesNotSignal() throws Exception {
    SqliteDatabase database = database();
    EventStore store = store(database);
    try (Connection connection = database.dataSource().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)");
      statement.execute(
          "CREATE TABLE child (id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED)");
      statement.execute(
          "CREATE TRIGGER orphan AFTER INSERT ON event_stream BEGIN"
              + " INSERT INTO child VALUES (1); END");
    }

    assertThatThrownBy(() -> store.append(STREAM, events(1, 1), Version.initial()))
        .isInstanceOf(RuntimeException.class);
    IdempotencyKey key = IdempotencyKey.of("k-1");
    assertThatThrownBy(
            () -> store.appendWithKey(STREAM, events(1, 1), Version.initial(), key, COMMAND))
        .isInstanceOf(RuntimeException.class);

    assertThat(store.lastGlobalOffset().value()).isZero();
    assertThat(database.appendSignal().current()).isZero();
  }

  /** A signal given before the commit would wake a reader that finds nothing. */
  @Test
  void aReaderWokenByTheSignalFindsTheAppend() throws Exception {
    SqliteDatabase database = database();
    EventStore store = store(database);
    AppendSignal signal = database.appendSignal();
    int rounds = 100;
    AtomicReference<String> missed = new AtomicReference<>();
    BlockingQueue<Integer> ready = new LinkedBlockingQueue<>();
    Thread reader =
        Thread.ofPlatform()
            .start(
                () -> {
                  for (int i = 1; i <= rounds; i++) {
                    ready.add(i);
                    try {
                      signal.awaitChange(i - 1L, Duration.ofSeconds(PATIENCE_SECONDS));
                    } catch (InterruptedException e) {
                      missed.set(e.toString());
                      return;
                    }
                    if (store.readGlobalStream(GlobalOffset.of(i - 1L), 1).isEmpty()) {
                      missed.compareAndSet(null, "woken before append " + i + " was committed");
                    }
                  }
                });
    for (int i = 1; i <= rounds; i++) {
      assertThat(ready.poll(PATIENCE_SECONDS, TimeUnit.SECONDS)).isEqualTo(i);
      store.append(STREAM, events(i, 1), new Version(i - 1L));
    }
    reader.join();

    assertThat(missed.get()).isNull();
  }

  // ── Who shares the signal ───────────────────────────────────────────────────────────────────

  @Test
  void everyHandleOnOneFileSharesTheSignal_andAnotherFileHasItsOwn() {
    SqliteDatabase first = database();
    SqliteDatabase second = database();
    SqliteDatabase otherFile = database("other.db");

    assertThat(second.appendSignal()).isSameAs(first.appendSignal());
    assertThat(otherFile.appendSignal()).isNotSameAs(first.appendSignal());

    store(second).append(STREAM, events(1, 1), Version.initial());
    assertThat(first.appendSignal().current()).isEqualTo(1);
    assertThat(otherFile.appendSignal().current()).isZero();
  }

  @Test
  void theSignalOutlivesOneOfTwoHandles_andAFileOpenedAnewHasANewOne() {
    SqliteDatabase first = database();
    SqliteDatabase second = database();
    AppendSignal signal = first.appendSignal();
    first.close();

    assertThat(database().appendSignal()).isSameAs(signal);

    opened.reversed().forEach(SqliteAppendWakeUpTest::closeQuietly);
    assertThat(second.appendSignal()).isSameAs(signal);
    assertThat(database().appendSignal()).isNotSameAs(signal);
  }

  @Test
  void theBundleHandsOutTheSignalOfItsFile_afterItsCloseToo() {
    SqliteDatabase database = database();
    BackendStores stores =
        new SqliteBackend()
            .open(
                new BackendContext(
                    TestDatabases.dataSource(dir.resolve("app.db")),
                    null,
                    Clock.systemUTC(),
                    StreamRuneMetrics.NOOP,
                    StreamRuneTracing.NOOP,
                    true,
                    true,
                    true));
    opened.add(stores);

    assertThat(stores.appendSignal()).isSameAs(database.appendSignal());
    stores.close();
    assertThat(stores.appendSignal()).isSameAs(database.appendSignal());
  }

  // ── A subscription is woken ─────────────────────────────────────────────────────────────────

  /** The subscription polls once an hour: what arrives arrived through the signal. */
  @Test
  void aSubscriptionDeliversKeyedAndUnkeyedAppendsOfAnyStoreOnTheFile() throws Exception {
    SqliteDatabase database = database();
    SqliteDatabase another = database();
    BlockingQueue<Long> delivered = new LinkedBlockingQueue<>();
    EventStore store = store(database);
    opened.add(subscription(database, store, delivered));

    store.append(STREAM, events(1, 1), Version.initial());
    assertThat(next(delivered)).isEqualTo(1);
    store.appendWithKey(STREAM, events(2, 1), new Version(1), IdempotencyKey.of("k-1"), COMMAND);
    assertThat(next(delivered)).isEqualTo(2);
    store(another).append(STREAM, events(3, 1), new Version(2));
    assertThat(next(delivered)).isEqualTo(3);
  }

  @Test
  void anAppendWhileNoSubscriptionRuns_isReadByTheNextOne() throws Exception {
    SqliteDatabase database = database();
    EventStore store = store(database);
    BlockingQueue<Long> delivered = new LinkedBlockingQueue<>();
    PollingEventSubscription first = subscription(database, store, delivered);
    opened.add(first);
    store.append(STREAM, events(1, 1), Version.initial());
    assertThat(next(delivered)).isEqualTo(1);
    first.close();
    assertThat(database.signalToGive().waiters()).isZero();

    store.append(STREAM, events(2, 1), new Version(1));
    opened.add(subscription(database, store, delivered));

    assertThat(next(delivered)).isEqualTo(2);
  }

  // ── The outbox relay is woken ───────────────────────────────────────────────────────────────

  /** The relay polls once an hour. Each append writes two entries of its stream. */
  @Test
  void theOutboxRelayPublishesWhatEveryAppendWrote_inTheOrderOfTheStream() throws Exception {
    SqliteDatabase database = database();
    SqliteOutboxStore outbox = new SqliteOutboxStore(database);
    EventStore store = outboxStore(database, outbox);
    BlockingQueue<Long> published = new LinkedBlockingQueue<>();
    opened.add(relay(database, outbox, published));

    store.append(STREAM, events(1, 2), Version.initial());
    assertThat(next(published)).isEqualTo(1);
    assertThat(next(published)).isEqualTo(2);
    store.appendWithKey(STREAM, events(3, 2), new Version(2), IdempotencyKey.of("k-1"), COMMAND);
    assertThat(next(published)).isEqualTo(3);
    assertThat(next(published)).isEqualTo(4);
  }

  /** As after a crash between the commit and the publish: nobody was woken, the entry is stored. */
  @Test
  void anEntryWrittenWhileNoRelayRuns_isPublishedByTheNextOne() throws Exception {
    SqliteDatabase database = database();
    SqliteOutboxStore outbox = new SqliteOutboxStore(database);
    EventStore store = outboxStore(database, outbox);
    BlockingQueue<Long> published = new LinkedBlockingQueue<>();
    OutboxPoller first = relay(database, outbox, published);
    opened.add(first);
    store.append(STREAM, events(1, 1), Version.initial());
    assertThat(next(published)).isEqualTo(1);
    first.close();
    assertThat(database.signalToGive().waiters()).isZero();

    store.append(STREAM, events(2, 1), new Version(1));
    opened.add(relay(database, outbox, published));

    assertThat(next(published)).isEqualTo(2);
  }

  // ── Fixtures ────────────────────────────────────────────────────────────────────────────────

  private SqliteDatabase database() {
    return database("app.db");
  }

  private SqliteDatabase database(String file) {
    SqliteDatabase database = SqliteDatabase.open(TestDatabases.dataSource(dir.resolve(file)));
    opened.add(database);
    return database;
  }

  private static EventStore store(SqliteDatabase database) {
    return new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry())
        .commandInbox(new SqliteCommandInbox(database))
        .create();
  }

  /** A store whose appends write one outbox entry per event, named after its version. */
  private static EventStore outboxStore(SqliteDatabase database, SqliteOutboxStore outbox) {
    return new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry())
        .commandInbox(new SqliteCommandInbox(database))
        .outboxStore(outbox)
        .outboxEventMapper(
            event ->
                List.of(
                    OutboxEntry.pending(
                        OutboxEntryId.of(Long.toString(event.version().value())),
                        "{}",
                        "ContractEvent",
                        event.streamId())))
        .create();
  }

  private static OutboxPoller relay(
      SqliteDatabase database, SqliteOutboxStore outbox, BlockingQueue<Long> published) {
    OutboxPoller relay =
        OutboxPoller.builder()
            .outboxStore(outbox)
            .publisher(entry -> published.add(Long.valueOf(entry.id().value())))
            .pollInterval(HOUR)
            .appendSignal(database.appendSignal())
            .build();
    relay.start();
    return relay;
  }

  private static PollingEventSubscription subscription(
      SqliteDatabase database, EventStore store, BlockingQueue<Long> delivered) {
    PollingEventSubscription subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("orders"))
            .eventStore(store)
            .offsetStore(new SqliteOffsetStore(database))
            .listener(page -> page.forEach(e -> delivered.add(e.globalOffset().value())))
            .config(new SubscriptionConfig(false, HOUR, Duration.ZERO))
            .appendSignal(database.appendSignal())
            .build();
    subscription.start();
    return subscription;
  }

  private static Long next(BlockingQueue<Long> delivered) throws InterruptedException {
    return delivered.poll(PATIENCE_SECONDS, TimeUnit.SECONDS);
  }

  private static void closeQuietly(AutoCloseable resource) {
    try {
      resource.close();
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static List<EventEnvelope> events(long from, int count) {
    List<EventEnvelope> events = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      events.add(
          new EventEnvelope(
              GlobalOffset.initial(),
              STREAM,
              new Version(from + i),
              EventStoreContract.EVENT_TYPE,
              new ContractEvent("v" + (from + i)),
              new EventMetadata(
                  IdGenerator.generateEventId(),
                  IdGenerator.generateCommandId(),
                  null,
                  CorrelationId.of(UUID.randomUUID().toString()),
                  null,
                  null,
                  Instant.parse("2026-01-01T00:00:00Z"))));
    }
    return events;
  }
}
