package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.core.projection.ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT;
import static org.streamrune.core.projection.ProjectionErrorStrategy.HALT;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStore;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionBatching;
import org.streamrune.core.projection.ProjectionOptions;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;

/** The one WARN of a runner's builder for a batch size above the fetch size. */
class ProjectionBatchingWarningTest {

  private static final Projection NOTHING = _ -> {};
  private static final String CRON = "0 0 0 1 1 *";

  private final ListAppender<ILoggingEvent> log = new ListAppender<>();
  private final Logger logger = (Logger) LoggerFactory.getLogger("org.streamrune.runtime");
  private final EventStore events =
      new InMemoryEventStore(SimpleEventTypeRegistry.builder().build());

  @BeforeEach
  void capture() {
    log.start();
    logger.addAppender(log);
  }

  @AfterEach
  void release() {
    logger.detachAppender(log);
  }

  @Test
  void theContinuousRunnerWarnsOnce() {
    continuous().batchSize(200).build();

    assertThat(warnings())
        .containsExactly(
            "ContinuousProjectionRunner: the batch size is above the fetch size (batchSize 200,"
                + " fetchSize 100). While a projection catches up, a batch holds at most the fetch"
                + " size: raise fetchSize to the batch size");
  }

  @Test
  void thePollingRunnerWarnsOnce() {
    polling(100, 200);

    assertThat(warnings())
        .singleElement()
        .asString()
        .contains("PollingProjectionRunner", "(batchSize 200, fetchSize 100)");
  }

  @Test
  void aBatchThatFitsThePageWarnsOfNothing() {
    polling(100, 100);
    continuous().build();
    continuous().batchSize(100).build();
    multi().register(name("a"), NOTHING, AT_LEAST_ONCE_IDEMPOTENT).build();
    scheduled().register(name("a"), NOTHING, CRON, AT_LEAST_ONCE_IDEMPOTENT).build();

    assertThat(warnings()).isEmpty();
  }

  @Test
  void theMultiRunnerWarnsOnceForItsProjectionsAndNotAgainWhenItStartsThem() {
    try (var runner =
        multi()
            .batchSize(200)
            .register(name("a"), NOTHING, AT_LEAST_ONCE_IDEMPOTENT)
            .register(
                name("b"),
                NOTHING,
                HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                null,
                ProjectionOptions.DEFAULT.batching(new ProjectionBatching(500, 500)))
            .register(
                name("c"),
                NOTHING,
                HALT,
                AT_LEAST_ONCE_IDEMPOTENT,
                null,
                ProjectionOptions.DEFAULT.batching(new ProjectionBatching(30, 20)))
            .build()) {
      runner.start();
    }

    assertThat(warnings())
        .singleElement()
        .asString()
        .contains(
            "MultiProjectionRunner: the batch size is above the fetch size (projection 'a':"
                + " batchSize 200, fetchSize 100; projection 'c': batchSize 30, fetchSize 20).");
  }

  @Test
  void theScheduledRunnerWarnsOnceForItsProjections() {
    scheduled()
        .batchSize(200)
        .register(name("a"), NOTHING, CRON, AT_LEAST_ONCE_IDEMPOTENT)
        .register(
            name("b"),
            NOTHING,
            CRON,
            HALT,
            AT_LEAST_ONCE_IDEMPOTENT,
            null,
            ProjectionOptions.DEFAULT.batching(new ProjectionBatching(500, 500)))
        .build();

    assertThat(warnings())
        .singleElement()
        .asString()
        .contains("ScheduledProjectionRunner", "(projection 'a': batchSize 200, fetchSize 100)");
  }

  @Test
  void aSizeThatIsNotPositiveIsRefusedAtBuild() {
    var continuous = continuous().batchSize(0);
    var multi = multi().batchSize(0).register(name("a"), NOTHING, AT_LEAST_ONCE_IDEMPOTENT);
    var scheduled =
        scheduled().batchSize(0).register(name("a"), NOTHING, CRON, AT_LEAST_ONCE_IDEMPOTENT);

    assertThatThrownBy(continuous::build).hasMessage("batchSize must be positive");
    assertThatThrownBy(multi::build).hasMessage("batchSize must be positive");
    assertThatThrownBy(scheduled::build).hasMessage("batchSize must be positive");
  }

  private void polling(int fetchSize, int batchSize) {
    new PollingProjectionRunner(
        events,
        new InMemoryOffsetStore(),
        fetchSize,
        batchSize,
        AtomicBatchProcessor.nonAtomicAtLeastOnce());
  }

  private ContinuousProjectionRunner.Builder continuous() {
    return ContinuousProjectionRunner.builder()
        .eventStore(events)
        .offsetStore(new InMemoryOffsetStore())
        .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce());
  }

  private MultiProjectionRunner.Builder multi() {
    return MultiProjectionRunner.builder()
        .eventStore(events)
        .offsetStore(new InMemoryOffsetStore())
        .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce());
  }

  private ScheduledProjectionRunner.Builder scheduled() {
    return ScheduledProjectionRunner.builder()
        .eventStore(events)
        .offsetStore(new InMemoryOffsetStore())
        .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce());
  }

  private static ProjectionName name(String name) {
    return ProjectionName.of(name);
  }

  private List<String> warnings() {
    return List.copyOf(log.list).stream()
        .filter(event -> event.getLevel() == Level.WARN)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }
}
