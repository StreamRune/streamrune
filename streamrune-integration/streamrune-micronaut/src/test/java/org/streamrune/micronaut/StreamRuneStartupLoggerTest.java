package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.context.exceptions.NonUniqueBeanException;
import io.micronaut.inject.qualifiers.Qualifiers;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateLocker;
import org.streamrune.runtime.DeciderRegistration;

class StreamRuneStartupLoggerTest {

  @Test
  void startupLoggerBeanRegisteredByDefault() {
    try (var ctx = ApplicationContext.run()) {
      assertTrue(ctx.containsBean(StreamRuneStartupLogger.class));
    }
  }

  @Test
  void startupLoggerNotRegisteredWhenDisabled() {
    try (var ctx = ApplicationContext.run(Map.of("streamrune.startup-log", "false"))) {
      assertFalse(ctx.containsBean(StreamRuneStartupLogger.class));
    }
  }

  @Test
  void logsSummaryOnAContextWithoutAnEventStoreOrProjections() {
    try (var ctx = ApplicationContext.run()) {
      var logger = ctx.getBean(StreamRuneStartupLogger.class);
      assertDoesNotThrow(() -> logger.onApplicationEvent(new StartupEvent(ctx)));
    }
  }

  /** The line only reports: which locker the bus takes is refused where the bus is built. */
  @Test
  void twoLockersWithNonePrimaryDoNotFailTheLine() {
    try (var ctx = ApplicationContext.run()) {
      ctx.registerSingleton(DeciderRegistration.class, mock(DeciderRegistration.class));
      ctx.registerSingleton(AggregateLocker.class, mock(AggregateLocker.class));
      ctx.registerSingleton(
          AggregateLocker.class, mock(AggregateLocker.class), Qualifiers.byName("second"));
      assertThrows(NonUniqueBeanException.class, () -> ctx.findBean(AggregateLocker.class));

      var logger = new StreamRuneStartupLogger(ctx);
      assertDoesNotThrow(() -> logger.onApplicationEvent(new StartupEvent(ctx)));
    }
  }
}
