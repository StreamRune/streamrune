package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.spi.BeanManager;
import java.util.List;
import java.util.Map;
import org.eclipse.microprofile.config.Config;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStore;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.projection.Projection;

class StreamRuneStartupLoggerTest {

  @SuppressWarnings("unchecked")
  private <T> Instance<T> resolvable(T value) {
    Instance<T> instance = mock(Instance.class);
    when(instance.isResolvable()).thenReturn(true);
    when(instance.get()).thenReturn(value);
    return instance;
  }

  @SuppressWarnings("unchecked")
  private <T> Instance<T> unresolvable() {
    Instance<T> instance = mock(Instance.class);
    when(instance.isResolvable()).thenReturn(false);
    return instance;
  }

  @SuppressWarnings("unchecked")
  private Instance<Projection> projections(Projection... beans) {
    Instance<Projection> instance = mock(Instance.class);
    when(instance.spliterator()).thenAnswer(call -> List.of(beans).spliterator());
    return instance;
  }

  @Test
  void logsSummaryWithAllComponentsPresent() {
    var logger =
        new StreamRuneStartupLogger(
            TestProperties.defaults(),
            resolvable(mock(EventStore.class)),
            resolvable(mock(CryptoEngine.class)),
            projections(mock(Projection.class), mock(Projection.class)),
            TestProperties.config(Map.of()),
            mock(BeanManager.class, RETURNS_DEEP_STUBS));
    assertDoesNotThrow(() -> logger.onStart(new StartupEvent()));
  }

  @Test
  void logsSummaryWithNothingPresent() {
    var logger =
        new StreamRuneStartupLogger(
            TestProperties.defaults(),
            unresolvable(),
            unresolvable(),
            projections(),
            TestProperties.config(Map.of()),
            mock(BeanManager.class, RETURNS_DEEP_STUBS));
    assertDoesNotThrow(() -> logger.onStart(new StartupEvent()));
  }

  @Test
  void skipsLoggingWhenDisabled() {
    Instance<EventStore> eventStore = unresolvable();
    Instance<CryptoEngine> crypto = unresolvable();
    Instance<Projection> projections = projections();
    Config config = mock(Config.class);
    BeanManager beanManager = mock(BeanManager.class);
    var logger =
        new StreamRuneStartupLogger(
            TestProperties.of(Map.of("streamrune.startup-log", "false")),
            eventStore,
            crypto,
            projections,
            config,
            beanManager);
    logger.onStart(new StartupEvent());
    verifyNoInteractions(eventStore, crypto, projections, config, beanManager);
  }
}
