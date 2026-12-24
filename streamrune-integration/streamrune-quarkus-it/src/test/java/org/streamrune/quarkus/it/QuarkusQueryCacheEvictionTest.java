package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus;
import org.streamrune.core.QueryBus;
import org.streamrune.integration.tck.ContractBeans.ContractCommand;
import org.streamrune.integration.tck.ContractBeans.EventsProcessed;
import org.streamrune.integration.tck.ContractBeans.EvictingProjection;

/**
 * An application built with {@code streamrune.query-cache.enabled=true}: the build keeps the
 * integration's {@code CacheInvalidator} bean, which nothing but the projection registration looks
 * up, and a projection that declares {@code invalidatesQueryCache} evicts a cached answer.
 */
@QuarkusTest
@TestProfile(QuarkusQueryCacheEvictionTest.QueryCacheOn.class)
@QuarkusTestResource(PostgresResource.class)
class QuarkusQueryCacheEvictionTest {

  /** The query cache on when the application is built, and runners that poll often. */
  public static class QueryCacheOn implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "streamrune.query-cache.enabled", "true",
          "streamrune.polling-interval", "50ms",
          "streamrune.polling-jitter", "10ms");
    }
  }

  @Inject CommandBus commands;
  @Inject QueryBus queries;
  @Inject EvictingProjection projection;

  @Test
  void aCachedAnswerIsComputedAgainOnceTheProjectionHasProcessedTheEvent() throws Exception {
    AtomicInteger computed = new AtomicInteger();
    queries.register(
        EventsProcessed.class,
        _ -> {
          computed.incrementAndGet();
          return projection.processed();
        });
    assertThat(queries.dispatch(new EventsProcessed())).isZero();
    assertThat(queries.dispatch(new EventsProcessed())).isZero();
    assertThat(computed).as("the second answer is the cached one").hasValue(1);

    commands.execute(new ContractCommand("evict-1"));

    long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (queries.dispatch(new EventsProcessed()) == 0L && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertThat(queries.dispatch(new EventsProcessed())).isEqualTo(1L);
  }
}
