package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.test.util.ReflectionTestUtils;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.backend.AppendMode;
import org.streamrune.postgres.PostgresEventStoreFactory;

/**
 * {@code streamrune.event-store.append-mode} reaches the auto-configured {@link
 * PostgresEventStoreFactory}. {@link EventStore} is overridden so {@code factory.create()} never
 * touches the mock DataSource.
 */
class EventStoreAppendModePropertyTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withConfiguration(AutoConfigurations.of(StreamRuneAutoConfiguration.class))
          .withBean(
              DataSource.class,
              () -> mock(DataSource.class, org.mockito.Answers.RETURNS_DEEP_STUBS))
          .withBean(EventStore.class, () -> mock(EventStore.class));

  @Test
  void theModeDefaultsToSingleFlight() {
    runner.run(
        ctx -> {
          assertThat(modeOf(ctx.getBean(EventStoreFactory.class)))
              .isEqualTo(AppendMode.SINGLE_FLIGHT);
          assertThat(ctx.getBean(StreamRuneProperties.class).eventStore().appendMode())
              .isEqualTo("single-flight");
        });
  }

  @Test
  void groupCommitReachesTheFactory() {
    runner
        .withPropertyValues("streamrune.event-store.append-mode=group-commit")
        .run(
            ctx ->
                assertThat(modeOf(ctx.getBean(EventStoreFactory.class)))
                    .isEqualTo(AppendMode.GROUP_COMMIT));
  }

  @Test
  void theValueIsReadInAnyCase() {
    runner
        .withPropertyValues("streamrune.event-store.append-mode=GROUP-COMMIT")
        .run(
            ctx ->
                assertThat(modeOf(ctx.getBean(EventStoreFactory.class)))
                    .isEqualTo(AppendMode.GROUP_COMMIT));
  }

  @Test
  void anUnknownValueFailsTheBootNamingThePropertyAndBothValues() {
    runner
        .withPropertyValues("streamrune.event-store.append-mode=batch")
        .run(
            ctx ->
                assertThat(ctx.getStartupFailure())
                    .isNotNull()
                    .hasStackTraceContaining("streamrune.event-store.append-mode")
                    .hasStackTraceContaining("single-flight")
                    .hasStackTraceContaining("group-commit"));
  }

  @Test
  void anUnsetLimitIsNotHandedToAGroupCommitFactoryButASetOneIs() {
    runner
        .withPropertyValues("streamrune.event-store.append-mode=group-commit")
        .run(ctx -> assertThat(limitOf(ctx.getBean(EventStoreFactory.class))).isNull());
    runner
        .withPropertyValues(
            "streamrune.event-store.append-mode=group-commit",
            "streamrune.event-store.max-concurrent-appends=8")
        .run(ctx -> assertThat(limitOf(ctx.getBean(EventStoreFactory.class))).isEqualTo(8));
  }

  private static Object modeOf(EventStoreFactory factory) {
    assertThat(factory).isInstanceOf(PostgresEventStoreFactory.class);
    return ReflectionTestUtils.getField(factory, "appendMode");
  }

  private static Object limitOf(EventStoreFactory factory) {
    return ReflectionTestUtils.getField(factory, "maxConcurrentAppends");
  }
}
