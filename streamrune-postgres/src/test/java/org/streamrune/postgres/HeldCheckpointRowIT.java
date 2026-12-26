package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.core.projection.ProjectionDeliveryMode.TRANSACTIONAL_LOCAL;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.LockMode;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.postgres.CrashItSupport.CountView;
import org.streamrune.postgres.CrashItSupport.CountingProjection;
import org.streamrune.postgres.CrashItSupport.Ping;
import org.streamrune.runtime.ContinuousProjectionRunner;
import org.streamrune.runtime.ProjectionState;
import org.streamrune.runtime.jdbc.CheckpointRowHeldException;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryProjectionDeadLetterStore;
import org.streamrune.test.ScriptedSubscriptionLeadership;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A takeover while the old leader's transaction holds the checkpoint row, on PostgreSQL. The old
 * leader is a batch at epoch 1 that stops inside its updater, as an instance that froze or lost its
 * network does: the server keeps its transaction, and with it the row lock. The projection counts
 * the events it applied, so a batch lost or applied twice shows in the count.
 *
 * <p>Also a write the updater makes outside its batch, which waits for the batch it was called
 * from.
 */
@Testcontainers
class HeldCheckpointRowIT {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(Ping.class).build();

  private static final String OLD_LEADER = "held-row-old-leader";
  private static final ProjectionName NAME = ProjectionName.of("held");
  private static final Duration SHORT = Duration.ofMillis(200);

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_held_row_it");

  static PGSimpleDataSource ds;
  static PGSimpleDataSource oldLeaderDs;

  private final InMemoryEventStore events = new InMemoryEventStore(TYPES);

  @BeforeAll
  static void init() {
    ds = CrashItSupport.dataSource(PG, "held-row-new-leader");
    // Ends a wait that has no bound, so a regression fails instead of hanging.
    ds.setOptions("-c statement_timeout=20s");
    oldLeaderDs = CrashItSupport.dataSource(PG, OLD_LEADER);
    new PostgresEventStoreFactory(ds, TYPES).initializeSchema();
    ReadModelTestSchema.apply(ds);
  }

  @BeforeEach
  void clean() throws SQLException {
    try (var c = ds.getConnection();
        var st = c.createStatement()) {
      st.execute("DELETE FROM readmodel_checkpoint");
      st.execute("DROP TABLE IF EXISTS held_view, held_created_view");
    }
    repository(ds, Duration.ofSeconds(10)).save(NAME, "row", new CountView("row", 0));
  }

  /** What becomes of the old leader's transaction in the end. */
  enum OldLeader {
    /** It thaws with its session alive: its batch commits, and the new leader goes on after it. */
    COMES_BACK,
    /** The server ends its session: the batch is lost to it and read again by the new leader. */
    LOSES_ITS_SESSION
  }

  @ParameterizedTest
  @EnumSource(OldLeader.class)
  void aFrozenLeaderHoldsTheRow_theNewOneWaitsAndTakesOverOnceItIsFree(OldLeader fate)
      throws Exception {
    CrashItSupport.appendPings(events, 5);
    var oldFailure = new AtomicReference<Throwable>();
    var frozen = new CountDownLatch(1);
    var thaw = new CountDownLatch(1);
    var oldRepository = repository(oldLeaderDs, SHORT);
    Thread oldLeader =
        Thread.ofPlatform()
            .start(
                () -> {
                  try {
                    var batch = events.readGlobalStream(GlobalOffset.of(0), 3);
                    oldRepository.executeAtomically(
                        NAME,
                        batch,
                        GlobalOffset.of(3),
                        1L,
                        tx -> {
                          new CountingProjection(tx, NAME.value()).process(batch);
                          frozen.countDown();
                          awaitQuietly(thaw);
                        },
                        new PostgresReadModelCheckpoints(oldLeaderDs));
                  } catch (Throwable t) {
                    oldFailure.set(t);
                  }
                });
    assertThat(frozen.await(30, TimeUnit.SECONDS)).isTrue();

    // Epoch 1 went to the old leader; the new one is handed a higher one.
    var leadership = ScriptedSubscriptionLeadership.granting();
    leadership.tryAcquire(SubscriptionName.of("another-projection"));
    var newRepository = repository(ds, SHORT);
    try (var runner = runner(newRepository, leadership, ProjectionErrorStrategy.HALT)) {
      Thread.ofVirtual()
          .start(
              () ->
                  runner.run(
                      NAME,
                      new CountingProjection(newRepository, NAME.value()),
                      TRANSACTIONAL_LOCAL));
      // Two rounds: its stamp fails and is tried again, and it never reads past the row.
      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> waitingForALock() > 0);
      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> waitingForALock() == 0);
      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> waitingForALock() > 0);
      assertThat(runner.state()).isEqualTo(ProjectionState.CATCHING_UP);
      assertThat(leadership.attempts()).as("it keeps its lease").isEqualTo(2);
      assertThat(new PostgresReadModelCheckpoints(ds).getLastOffset(NAME))
          .isEqualTo(GlobalOffset.initial());

      if (fate == OldLeader.LOSES_ITS_SESSION) {
        CrashItSupport.terminateIdleInTransaction(ds, OLD_LEADER);
      }
      thaw.countDown();
      oldLeader.join(30_000);

      Awaitility.await()
          .atMost(Duration.ofSeconds(30))
          .until(
              () ->
                  new PostgresReadModelCheckpoints(ds)
                      .getLastOffset(NAME)
                      .equals(GlobalOffset.of(5)));
    } finally {
      thaw.countDown();
    }
    if (fate == OldLeader.COMES_BACK) {
      assertThat(oldFailure.get()).isNull();
    } else {
      assertThat(oldFailure.get()).isInstanceOf(EventStoreException.class);
    }
    assertThat(applied()).as("every event is applied exactly once").isEqualTo(5);
    // Whatever the old leader sends now is fenced.
    assertThatThrownBy(
            () ->
                oldRepository.executeAtomically(
                    NAME,
                    List.of(),
                    GlobalOffset.of(9),
                    1L,
                    tx -> {},
                    new PostgresReadModelCheckpoints(oldLeaderDs)))
        .hasMessageContaining("fenced out");
  }

  /** The row is taken between two batches of a leader: no strategy gives a batch up for it. */
  @ParameterizedTest
  @EnumSource(ProjectionErrorStrategy.class)
  void aRowHeldUnderARunningLeaderCostsNoBatch(ProjectionErrorStrategy strategy) throws Exception {
    CrashItSupport.appendPings(events, 5);
    var repository = repository(ds, SHORT);
    var deadLetters = new InMemoryProjectionDeadLetterStore();
    try (var holder = ds.getConnection();
        var runner = runner(repository, deadLetters, SubscriptionLeadership.NOOP, strategy)) {
      new PostgresReadModelCheckpoints(ds).beginAt(NAME, GlobalOffset.initial());
      holder.setAutoCommit(false);
      new PostgresCheckpointFence(CheckpointTable.READ_MODEL).lockForReplay(holder, NAME);
      Thread.ofVirtual()
          .start(
              () ->
                  runner.run(
                      NAME, new CountingProjection(repository, NAME.value()), TRANSACTIONAL_LOCAL));
      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> waitingForALock() > 0);
      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> waitingForALock() == 0);
      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> waitingForALock() > 0);
      holder.rollback();

      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> applied() == 5);
    }
    assertThat(deadLetters.read(NAME, 10)).isEmpty();
  }

  /** The batch owns the row it is about: its length is its own business. */
  @Test
  void aBatchLongerThanTheBoundCommits() {
    var repository = repository(ds, SHORT);

    repository.executeAtomically(
        NAME,
        List.of(),
        GlobalOffset.of(3),
        1L,
        tx -> {
          tx.save(NAME, "row", new CountView("row", 3));
          awaitQuietly(new CountDownLatch(1), SHORT.multipliedBy(5));
        },
        new PostgresReadModelCheckpoints(ds));

    assertThat(applied()).isEqualTo(3);
  }

  @ParameterizedTest
  @ValueSource(strings = {"save", "saveAll", "delete", "deleteAllById", "findById"})
  void aWriteOutsideTheBatchItIsCalledFromFailsInsteadOfWaitingForever(String call) {
    var repository = repository(ds, SHORT);
    Consumer<ProjectionRepository> work =
        switch (call) {
          case "save" -> r -> r.save(NAME, "row", new CountView("row", 9));
          case "saveAll" -> r -> r.saveAll(NAME, Map.of("row", new CountView("row", 9)));
          case "delete" -> r -> r.delete(NAME, "row");
          case "deleteAllById" -> r -> r.deleteAllById(NAME, List.of("row"));
          default -> r -> r.findById(NAME, "row", CountView.class, LockMode.PESSIMISTIC);
        };

    assertThatThrownBy(
            () ->
                repository.executeAtomically(
                    NAME,
                    List.of(),
                    GlobalOffset.of(1),
                    0L,
                    tx -> {
                      tx.save(NAME, "row", new CountView("row", 1));
                      work.accept(repository);
                    },
                    new PostgresReadModelCheckpoints(ds)))
        .isInstanceOf(EventStoreException.class)
        .hasStackTraceContaining("waited 200ms for a lock on a connection of its own")
        .hasStackTraceContaining("the repository the batch hands to the projection");

    assertThat(applied()).as("the batch rolled back").isZero();
    assertThat(new PostgresReadModelCheckpoints(ds).getLastOffset(NAME))
        .isEqualTo(GlobalOffset.initial());
  }

  /** What the batch did first through the repository it was handed, a lock each. */
  @ParameterizedTest
  @ValueSource(
      strings = {"save", "versioned save", "saveAll", "delete", "deleteAllById", "lock", "create"})
  void everyLockOfTheBatchBoundsAWriteOutsideIt(String first) {
    var repository = repository(ds, SHORT);
    var created = ProjectionName.of("held_created");
    Consumer<ProjectionRepository> work =
        switch (first) {
          case "save" -> tx -> tx.save(NAME, "row", new CountView("row", 1));
          case "versioned save" -> tx -> tx.save(NAME, "row", new CountView("row", 1), 0L);
          case "saveAll" -> tx -> tx.saveAll(NAME, Map.of("row", new CountView("row", 1)));
          case "delete" -> tx -> tx.delete(NAME, "row");
          case "deleteAllById" -> tx -> tx.deleteAllById(NAME, List.of("row"));
          case "lock" -> tx -> tx.findById(NAME, "row", CountView.class, LockMode.PESSIMISTIC);
          default -> tx -> tx.findById(created, "row", CountView.class);
        };
    ProjectionName written = first.equals("create") ? created : NAME;

    assertThatThrownBy(
            () ->
                batch(
                    repository,
                    NAME,
                    tx -> {
                      work.accept(tx);
                      repository.save(written, "row", new CountView("row", 9));
                    }))
        .isInstanceOf(EventStoreException.class)
        .hasStackTraceContaining("waited 200ms for a lock on a connection of its own");
  }

  /** The lock belongs to the batch around the one whose updater writes. */
  @Test
  void aWriteFromANestedBatchIsBoundedByTheLocksOfTheOuterOne() {
    var repository = repository(ds, SHORT);

    assertThatThrownBy(
            () ->
                batch(
                    repository,
                    NAME,
                    tx -> {
                      tx.save(NAME, "row", new CountView("row", 1));
                      batch(
                          repository,
                          ProjectionName.of("held_inner"),
                          _ -> repository.save(NAME, "row", new CountView("row", 9)));
                    }))
        .isInstanceOf(EventStoreException.class)
        .hasStackTraceContaining("waited 200ms for a lock on a connection of its own");
  }

  /**
   * An at-least-once projection writes through the store's own repository. Its batch holds no lock
   * of the read model, so a write waits for somebody else's as long as its session lets it.
   */
  @Test
  void aWriteOfAnAtLeastOnceBatchWaitsPastTheBound() throws Exception {
    var repository = repository(ds, SHORT);
    try (var holder = ds.getConnection()) {
      holder.setAutoCommit(false);
      try (var st = holder.createStatement()) {
        st.execute("SELECT 1 FROM held_view WHERE id = 'row' FOR UPDATE");
      }
      var failure = new AtomicReference<Throwable>();
      Thread batch =
          Thread.ofPlatform()
              .start(
                  () -> {
                    try {
                      batch(
                          repository,
                          NAME,
                          _ -> repository.save(NAME, "row", new CountView("row", 7)));
                    } catch (Throwable t) {
                      failure.set(t);
                    }
                  });
      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> waitingForALock() > 0);
      Thread.sleep(SHORT.multipliedBy(4));
      assertThat(batch.isAlive()).isTrue();
      holder.rollback();
      batch.join(30_000);
      assertThat(failure.get()).isNull();
    }
    assertThat(applied()).isEqualTo(7);
  }

  /**
   * An updater that starts a batch of its own projection waits for the row its own batch holds.
   * That is the updater's failure, so it must not look like a batch that never ran.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aHeldRowTheUpdaterRunsIntoIsTheUpdatersFailure(boolean readModel) {
    var impatient = CrashItSupport.dataSource(PG, "held-row-impatient");
    impatient.setOptions("-c lock_timeout=200ms");
    AtomicBatchProcessor processor =
        readModel
            ? new JdbcProjectionRepository(impatient, new ObjectMapper())
            : new PostgresSubscriptionCheckpointProcessor(impatient);

    assertThatThrownBy(() -> batch(processor, NAME, _ -> batch(processor, NAME, _ -> {})))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessageContaining("started a batch of its own")
        .hasCauseInstanceOf(CheckpointRowHeldException.class);
  }

  private static void batch(
      AtomicBatchProcessor processor,
      ProjectionName name,
      AtomicBatchProcessor.ProjectionUpdater updater) {
    processor.executeAtomically(
        name, List.of(), GlobalOffset.of(1), 0L, updater, new PostgresReadModelCheckpoints(ds));
  }

  /** Outside a batch a write waits for a lock as its session says, here without a bound. */
  @Test
  void aWriteOutsideAnyBatchWaitsPastTheBound() throws Exception {
    var repository = repository(ds, SHORT);
    var done = new AtomicBoolean();
    try (var holder = ds.getConnection()) {
      holder.setAutoCommit(false);
      try (var st = holder.createStatement()) {
        st.execute("SELECT 1 FROM held_view WHERE id = 'row' FOR UPDATE");
      }
      Thread writer =
          Thread.ofPlatform()
              .start(
                  () -> {
                    repository.save(NAME, "row", new CountView("row", 7));
                    done.set(true);
                  });
      Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> waitingForALock() > 0);
      Thread.sleep(SHORT.multipliedBy(4));
      assertThat(done).isFalse();
      assertThat(writer.isAlive()).isTrue();
      holder.rollback();
      writer.join(30_000);
    }
    assertThat(applied()).isEqualTo(7);
  }

  private ContinuousProjectionRunner runner(
      JdbcProjectionRepository repository,
      ScriptedSubscriptionLeadership leadership,
      ProjectionErrorStrategy strategy) {
    return runner(repository, new InMemoryProjectionDeadLetterStore(), leadership, strategy);
  }

  private ContinuousProjectionRunner runner(
      JdbcProjectionRepository repository,
      InMemoryProjectionDeadLetterStore deadLetters,
      SubscriptionLeadership leadership,
      ProjectionErrorStrategy strategy) {
    return ContinuousProjectionRunner.builder()
        .eventStore(events)
        .offsetStore(new PostgresReadModelCheckpoints(ds))
        .atomicProcessor(repository)
        .fetchSize(2)
        .batchSize(2)
        .errorStrategy(strategy)
        .deadLetterStore(deadLetters)
        .leadership(leadership)
        .subscriptionConfig(
            new SubscriptionConfig(false, Duration.ofMillis(50), Duration.ofMillis(50)))
        .build();
  }

  private static JdbcProjectionRepository repository(PGSimpleDataSource on, Duration lockWait) {
    return new JdbcProjectionRepository(on, new ObjectMapper(), lockWait);
  }

  private static int applied() {
    return repository(ds, SHORT).findById(NAME, "row", CountView.class).orElseThrow().applied();
  }

  private static int waitingForALock() throws SQLException {
    try (var conn = ds.getConnection();
        var st = conn.createStatement();
        var rs =
            st.executeQuery(
                "SELECT count(*) FROM pg_stat_activity"
                    + " WHERE datname = current_database() AND wait_event_type = 'Lock'")) {
      rs.next();
      return rs.getInt(1);
    }
  }

  private static void awaitQuietly(CountDownLatch latch) {
    awaitQuietly(latch, Duration.ofSeconds(60));
  }

  private static void awaitQuietly(CountDownLatch latch, Duration atMost) {
    try {
      latch.await(atMost.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
