package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;
import static org.streamrune.core.projection.ProjectionDeliveryMode.EXTERNAL_EFFECT;
import static org.streamrune.core.projection.ProjectionDeliveryMode.TRANSACTIONAL_LOCAL;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.PollingProjectionRunner;
import org.streamrune.test.EventStoreFixture;

/**
 * A projection whose read models live in a {@link SqliteReadModelStore} and that begins at the
 * head: the start is recorded in {@code readmodel_checkpoint}, the row its batches move, and never
 * in {@code subscription_checkpoint}.
 */
class SqliteReadModelStartTest {

  record Happened(int number) implements DomainEvent {}

  record View(int seen) {
    @JsonCreator
    View(@JsonProperty("seen") int seen) {
      this.seen = seen;
    }
  }

  private static final ProjectionName NAME = ProjectionName.of("order_summary");
  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(Happened.class).build();
  private static final ProjectionOptions HEAD =
      ProjectionOptions.DEFAULT.startAt(StartPosition.HEAD);

  @TempDir Path dir;

  private SqliteDatabase database;
  private EventStore events;
  private OffsetStore subscriptionCheckpoints;
  private ReadModelStore models;
  private final List<Long> processed = new ArrayList<>();

  @BeforeEach
  void openTheStores() {
    database = SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("start.db")));
    events = new SqliteEventStoreFactory(database, TYPES).create();
    subscriptionCheckpoints = new SqliteOffsetStore(database);
    models =
        SqliteReadModelStore.create(
            "sqlite",
            database,
            SqliteProjectionRepository.createObjectMapper(null, StreamRuneMetrics.NOOP),
            true,
            true);
  }

  @AfterEach
  void closeTheDatabase() {
    database.close();
  }

  @Test
  void theHead_isRecordedInTheReadModelCheckpoint_andTheBatchesMoveTheSameRow() {
    append(3);
    long head = events.lastGlobalOffset().value();

    run(summary(false));
    assertThat(models.checkpoints().startOffset(NAME)).contains(GlobalOffset.of(head));
    assertThat(models.checkpoints().getLastOffset(NAME)).isEqualTo(GlobalOffset.of(head));
    append(2);
    run(summary(false));

    assertThat(processed).containsExactly(head + 1, head + 2);
    assertThat(models.checkpoints().startOffset(NAME)).contains(GlobalOffset.of(head));
    assertThat(models.checkpoints().getLastOffset(NAME)).isEqualTo(GlobalOffset.of(head + 2));
    assertThat(subscriptionCheckpoints.startOffset(NAME)).isEmpty();
    assertThat(subscriptionCheckpoints.getLastOffset(NAME)).isEqualTo(GlobalOffset.initial());
  }

  @Test
  void crash_inTheFirstBatch_leavesTheStart_andNoWrite_andTheBatchIsProcessedAgain() {
    append(3);
    long head = events.lastGlobalOffset().value();
    run(summary(false));
    append(1);

    assertThatThrownBy(() -> run(summary(true))).hasStackTraceContaining("the crash");

    assertThat(models.checkpoints().getLastOffset(NAME)).isEqualTo(GlobalOffset.of(head));
    assertThat(models.repository().findById(NAME, "all", View.class)).isEmpty();
    processed.clear();
    run(summary(false));
    assertThat(processed).containsExactly(head + 1);
    assertThat(models.repository().findById(NAME, "all", View.class)).contains(new View(1));
  }

  @Test
  void reset_replaysTheReadModelFromTheFirstEvent() {
    append(3);
    run(summary(false));

    runner().reset(NAME, models.checkpointTarget());
    run(summary(false));

    assertThat(processed).hasSize(3);
    assertThat(models.checkpoints().startOffset(NAME)).contains(GlobalOffset.initial());
  }

  /**
   * The statement the production guide gives for a projection that began at the head and moves to
   * another checkpoint table.
   */
  @Test
  void aCheckpointCarriedOverInSql_goesOnInTheNewTable_andKeepsItsStart() throws Exception {
    append(3);
    long head = events.lastGlobalOffset().value();
    var onTheEventStore =
        new CheckpointTarget(
            "subscription_checkpoint",
            subscriptionCheckpoints,
            AtomicBatchProcessor.nonAtomicAtLeastOnce());
    Projection idempotent =
        batch -> batch.forEach(event -> processed.add(event.globalOffset().value()));
    runner().run(NAME, idempotent, AT_LEAST_ONCE_IDEMPOTENT, onTheEventStore, HEAD);
    append(1);
    runner().run(NAME, idempotent, AT_LEAST_ONCE_IDEMPOTENT, onTheEventStore, HEAD);
    append(2);

    try (var conn = TestDatabases.dataSource(dir.resolve("start.db")).getConnection();
        var carry =
            conn.prepareStatement(
                """
                INSERT INTO readmodel_checkpoint (projection_name, last_offset, start_offset)
                SELECT projection_name, last_offset, start_offset
                  FROM subscription_checkpoint
                 WHERE projection_name = ?
                ON CONFLICT (projection_name) DO UPDATE
                   SET last_offset = EXCLUDED.last_offset, start_offset = EXCLUDED.start_offset
                """)) {
      carry.setString(1, NAME.value());
      assertThat(carry.executeUpdate()).isEqualTo(1);
    }
    runner()
        .run(
            NAME,
            summary(false),
            EXTERNAL_EFFECT,
            models.checkpointTarget(),
            ProjectionOptions.DEFAULT);

    assertThat(processed).containsExactly(head + 1, head + 2, head + 3);
    assertThat(models.checkpoints().startOffset(NAME)).contains(GlobalOffset.of(head));
    assertThat(models.checkpoints().getLastOffset(NAME)).isEqualTo(GlobalOffset.of(head + 3));
  }

  private void run(Projection projection) {
    runner().run(NAME, projection, TRANSACTIONAL_LOCAL, models.checkpointTarget(), HEAD);
  }

  private PollingProjectionRunner runner() {
    return new PollingProjectionRunner(
        events, subscriptionCheckpoints, 10, 10, AtomicBatchProcessor.nonAtomicAtLeastOnce());
  }

  private Projection summary(boolean crashes) {
    return new Projection() {
      @Override
      public void process(List<EventEnvelope> batch) {
        throw new AssertionError("a transactional projection is handed its repository");
      }

      @Override
      public void process(List<EventEnvelope> batch, ProjectionRepository repository) {
        batch.forEach(event -> processed.add(event.globalOffset().value()));
        repository.save(NAME, "all", new View(batch.size()));
        if (crashes) {
          throw new IllegalStateException("the crash");
        }
      }

      @Override
      public boolean writesThroughRepository() {
        return true;
      }
    };
  }

  private void append(int count) {
    for (int i = 0; i < count; i++) {
      StreamId stream =
          StreamId.of(
              AggregateType.of("order"), AggregateId.of(IdGenerator.generateEventId().value()));
      events.append(
          stream,
          List.of(
              EventStoreFixture.event(
                  stream, new Version(1), TYPES.eventTypeOf(Happened.class), new Happened(i))),
          Version.initial());
    }
  }
}
