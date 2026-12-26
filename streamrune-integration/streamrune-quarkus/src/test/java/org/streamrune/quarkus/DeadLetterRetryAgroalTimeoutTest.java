package org.streamrune.quarkus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.SimpleCommandTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.integration.tck.SqliteTestDatabases;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome;
import org.streamrune.test.InMemoryDeadLetterQueue;

/**
 * Agroal reports an exhausted pool with a plain {@link SQLException} that has no SQLSTATE and no
 * vendor code. The dead-letter runner knows it by its message and counts no attempt, so the message
 * of the real pool is checked here.
 */
@Timeout(60)
class DeadLetterRetryAgroalTimeoutTest {

  record Reserve(String item) implements Command {}

  @TempDir Path dir;

  @Test
  void aReplayThatFindsThePoolExhaustedCountsNoAttempt() throws Exception {
    SQLException exhausted;
    try (AgroalDataSource pool =
            AgroalDataSource.from(
                new AgroalDataSourceConfigurationSupplier()
                    .connectionPoolConfiguration(
                        config ->
                            config
                                .maxSize(1)
                                .acquisitionTimeout(Duration.ofMillis(200))
                                .connectionFactoryConfiguration(
                                    factory ->
                                        factory.jdbcUrl(
                                            SqliteTestDatabases.url(dir.resolve("app.db")))))
                    .get());
        var _ = pool.getConnection()) {
      exhausted = catchThrowableOfType(SQLException.class, pool::getConnection);
    }
    assertThat(exhausted.getClass()).isEqualTo(SQLException.class);
    assertThat(exhausted.getSQLState()).isNull();
    assertThat(exhausted.getErrorCode()).isZero();

    var queue = new InMemoryDeadLetterQueue();
    var id = CommandId.of("cmd-1");
    queue.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{\"item\":\"S\"}",
            "Reserve",
            id,
            StreamId.of(AggregateType.of("stock"), AggregateId.of("S")),
            "java.lang.RuntimeException",
            "failed",
            1,
            Instant.now(),
            null,
            null,
            null,
            IdempotencyKey.of("key-1")));
    CommandBus bus =
        new CommandBus() {
          @Override
          public boolean supportsIdempotentExecution() {
            return true;
          }

          @Override
          public <C extends Command> CommandResult execute(C command) {
            throw new EventStoreException("append failed", exhausted);
          }

          @Override
          public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
            return execute(command);
          }
        };
    var runner =
        DeadLetterRetryRunner.builder()
            .deadLetterQueue(queue)
            .commandBus(bus)
            .objectMapper(new ObjectMapper())
            .policy(DeadLetterRetryPolicy.DEFAULT)
            .commandTypeRegistry(
                SimpleCommandTypeRegistry.builder()
                    .registerCommand("Reserve", Reserve.class)
                    .build())
            .build();

    assertThat(runner.retry(id)).isEqualTo(RetryOutcome.NOT_COUNTED);
    assertThat(queue.find(id).orElseThrow().dlqAttempts()).isZero();
  }
}
