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
import org.streamrune.postgres.PostgresEventStoreFactory;

/**
 * {@code streamrune.event-store.max-concurrent-appends} reaches the auto-configured {@link
 * PostgresEventStoreFactory}. {@link EventStore} is overridden so {@code factory.create()} never
 * touches the mock DataSource.
 */
class EventStoreMaxConcurrentAppendsPropertyTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withConfiguration(AutoConfigurations.of(StreamRuneAutoConfiguration.class))
          .withBean(
              DataSource.class,
              () -> mock(DataSource.class, org.mockito.Answers.RETURNS_DEEP_STUBS))
          .withBean(EventStore.class, () -> mock(EventStore.class));

  @Test
  void theLimitDefaultsToFour() {
    runner.run(
        ctx -> {
          assertThat(limitOf(ctx.getBean(EventStoreFactory.class))).isEqualTo(4);
          assertThat(ctx.getBean(StreamRuneProperties.class).eventStore().maxConcurrentAppends())
              .isEqualTo(4);
        });
  }

  @Test
  void theConfiguredLimitReachesTheFactory() {
    runner
        .withPropertyValues("streamrune.event-store.max-concurrent-appends=8")
        .run(ctx -> assertThat(limitOf(ctx.getBean(EventStoreFactory.class))).isEqualTo(8));
  }

  @Test
  void zeroFailsTheBootNamingTheProperty() {
    runner
        .withPropertyValues("streamrune.event-store.max-concurrent-appends=0")
        .run(
            ctx ->
                assertThat(ctx.getStartupFailure())
                    .isNotNull()
                    .hasStackTraceContaining("streamrune.event-store.max-concurrent-appends"));
  }

  private static Object limitOf(EventStoreFactory factory) {
    assertThat(factory).isInstanceOf(PostgresEventStoreFactory.class);
    return ReflectionTestUtils.getField(factory, "maxConcurrentAppends");
  }
}
