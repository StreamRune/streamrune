package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.function.IntConsumer;
import javax.sql.DataSource;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.StopSignal;

/**
 * A retention delete whose batch cannot reach the database fails with the store's {@link
 * EventStoreException}, carrying the driver's {@link SQLException} as its cause; a null {@link
 * StopSignal} is refused before any connection is taken; and the batch-size knob takes positive
 * sizes only.
 */
class PostgresRetentionDeleteFailureTest {

  private static final Instant CUTOFF = Instant.parse("2026-01-01T00:00:00Z");

  private static DataSource unreachable(SQLException failure) throws SQLException {
    DataSource dataSource = mock(DataSource.class);
    when(dataSource.getConnection()).thenThrow(failure);
    return dataSource;
  }

  private static void assertWrapped(SQLException cause, ThrowingCallable call, String message) {
    Throwable thrown = catchThrowable(call);
    assertThat(thrown).isExactlyInstanceOf(EventStoreException.class).hasMessage(message);
    assertThat(thrown.getCause()).isSameAs(cause);
  }

  @Test
  void aFailedBatchIsWrappedWithTheStoresMessage() throws Exception {
    var failure = new SQLException("connection refused");
    DataSource dataSource = unreachable(failure);

    assertWrapped(
        failure,
        () -> new PostgresCommandInbox(dataSource).deleteProcessedBefore(CUTOFF, StopSignal.NEVER),
        "Failed to prune command inbox");
    assertWrapped(
        failure,
        () -> new PostgresDeadLetterQueue(dataSource).deleteOlderThan(CUTOFF, StopSignal.NEVER),
        "Failed to delete old dead letter queue entries");
    assertWrapped(
        failure,
        () -> new PostgresSagaDeadLetterStore(dataSource).deleteOlderThan(CUTOFF, StopSignal.NEVER),
        "Failed to delete old saga dead letters");
  }

  @Test
  void aNullStopIsRefusedBeforeAnyConnectionIsTaken() throws Exception {
    DataSource dataSource = unreachable(new SQLException("must not be reached"));

    assertThat(
            catchThrowable(
                () -> new PostgresCommandInbox(dataSource).deleteProcessedBefore(CUTOFF, null)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("stop is required");
    assertThat(
            catchThrowable(() -> new PostgresOutboxStore(dataSource).deleteDelivered(CUTOFF, null)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("stop is required");
  }

  @Test
  void aNullInboxCutoffIsRefusedBeforeAnyConnectionIsTaken_whateverTheStopAnswers()
      throws Exception {
    DataSource dataSource = unreachable(new SQLException("must not be reached"));

    assertThat(
            catchThrowable(
                () -> new PostgresCommandInbox(dataSource).deleteProcessedBefore(null, () -> true)))
        .isExactlyInstanceOf(NullPointerException.class)
        .hasMessage("cutoff");
  }

  @Test
  void theRetentionBatchSizeMustBePositive() throws Exception {
    DataSource dataSource = unreachable(new SQLException("unused"));
    List<IntConsumer> knobs =
        List.of(
            new PostgresCommandInbox(dataSource)::retentionBatchSize,
            new PostgresDeadLetterQueue(dataSource)::retentionBatchSize,
            new PostgresOutboxStore(dataSource)::retentionBatchSize,
            new PostgresSagaDeadLetterStore(dataSource)::retentionBatchSize);

    for (IntConsumer knob : knobs) {
      assertThat(catchThrowable(() -> knob.accept(0)))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage("rows must be positive");
      knob.accept(1);
    }
  }
}
