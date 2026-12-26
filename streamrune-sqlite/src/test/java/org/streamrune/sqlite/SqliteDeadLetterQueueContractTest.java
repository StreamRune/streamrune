package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.types.CommandId;
import org.streamrune.test.DeadLetterQueueContract;
import org.streamrune.test.DeadLetterQueueValueContract;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.StorageFailure;

/**
 * The shared command dead-letter contract against {@code dead_letter_queue} of a database the event
 * store's factory migrated, a fresh file for each queue.
 */
class SqliteDeadLetterQueueContractTest extends DeadLetterQueueContract {

  /** A small retention batch, so the stop cases run a purge of several batches cheaply. */
  private static final int RETENTION_BATCH = 3;

  @TempDir Path dir;

  private final List<SqliteDatabase> handles = new ArrayList<>();
  private int files;

  @AfterEach
  void closeHandles() {
    handles.forEach(SqliteDatabase::close);
  }

  @Override
  protected DeadLetterQueue newQueue() {
    SqliteDatabase database =
        SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("dlq-" + files++ + ".db")));
    handles.add(database);
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    var queue = new SqliteDeadLetterQueue(database);
    queue.retentionBatchSize(RETENTION_BATCH);
    return queue;
  }

  @Override
  protected int retentionDeleteBatchSize() {
    return RETENTION_BATCH;
  }

  @Override
  protected boolean supportsStorageOutage() {
    return true;
  }

  /** A store on a database file of its own whose data source fails once the store is built. */
  @Override
  protected DeadLetterQueue storeWithFailingStorage(StorageFailure kind) {
    var outage = StorageOutages.eventStoreDatabase(dir.resolve("outage-" + files++ + ".db"));
    var store = new SqliteDeadLetterQueue(outage.database());
    outage.begin(kind);
    return store;
  }

  /** A payload the queue is handed as text, with half of a surrogate pair as an escape. */
  @Test
  void aPayloadWithAnEscapedHalfOfASurrogatePairIsRefusedAndNothingIsStored() {
    DeadLetterQueue queue = newQueue();
    for (String payload : List.of("{\"id\":\"x\\ud83d\"}", "{\"\\ude00\":1}")) {
      assertThatThrownBy(() -> queue.publish(request("c-1", payload)))
          .isInstanceOf(UnstorableValueException.class)
          .hasMessageContaining("half of a surrogate pair written as an escape");
    }
    assertThat(queue.read(10)).isEmpty();

    queue.publish(request("c-1", "{\"id\":\"\\ud83d\\ude00\"}"));
    assertThat(queue.read(10)).hasSize(1);
  }

  /** What PostgreSQL's {@code jsonb} refuses in a payload, a text column does not hold either. */
  @Test
  void aPayloadWithTextOrANumberJsonbRefusesIsRefusedAndNothingIsStored() {
    DeadLetterQueue queue = newQueue();
    for (String payload :
        List.of(
            "{\"id\":\"x\\u0000\"}",
            "{\"\\u0000\":1}",
            "{\"n\":1E+200000}",
            "{\"n\":",
            "",
            "1 2")) {
      assertThatThrownBy(() -> queue.publish(request("c-1", payload)))
          .as(payload)
          .isInstanceOf(UnstorableValueException.class);
    }
    assertThat(queue.read(10)).isEmpty();

    queue.publish(request("c-1", "{\"id\":\"\\\\u0000\",\"n\":1E+131000}"));
    assertThat(queue.read(10)).hasSize(1);
  }

  private static DeadLetterQueue.DeadLetterPublishRequest request(String id, String payload) {
    return new DeadLetterQueue.DeadLetterPublishRequest(
        payload,
        "Note",
        CommandId.of(id),
        null,
        "E",
        "boom",
        1,
        Instant.parse("2026-01-01T00:00:00Z"),
        null,
        null,
        null,
        null);
  }

  /** {@link DeadLetterQueueValueContract} on the same queue. */
  @Nested
  class StoredValues extends DeadLetterQueueValueContract {
    @Override
    protected DeadLetterQueue newQueue() {
      return SqliteDeadLetterQueueContractTest.this.newQueue();
    }
  }
}
