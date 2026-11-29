package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.function.IntConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * The retention batch-size knob of every SQLite store with a retention delete takes positive sizes
 * only.
 */
class SqliteRetentionBatchSizeTest {

  @TempDir Path dir;

  @Test
  void theRetentionBatchSizeMustBePositive() {
    try (SqliteDatabase database =
        SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("knob.db")))) {
      List<IntConsumer> knobs =
          List.of(
              new SqliteCommandInbox(database)::retentionBatchSize,
              new SqliteDeadLetterQueue(database)::retentionBatchSize,
              new SqliteOutboxStore(database, Duration.ofMinutes(4))::retentionBatchSize,
              new SqliteSagaDeadLetterStore(database)::retentionBatchSize);

      for (IntConsumer knob : knobs) {
        assertThat(catchThrowable(() -> knob.accept(0)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessage("rows must be positive");
        knob.accept(1);
      }
    }
  }
}
