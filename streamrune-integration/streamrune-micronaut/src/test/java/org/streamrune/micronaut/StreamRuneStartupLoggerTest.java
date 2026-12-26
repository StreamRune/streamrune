package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.context.exceptions.DependencyInjectionException;
import io.micronaut.context.exceptions.NonUniqueBeanException;
import io.micronaut.inject.qualifiers.Qualifiers;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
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
  void twoLockersWithNonePrimaryAreSaidToBeSeveral() {
    try (var ctx = ApplicationContext.run()) {
      ctx.registerSingleton(DeciderRegistration.class, mock(DeciderRegistration.class));
      ctx.registerSingleton(AggregateLocker.class, mock(AggregateLocker.class));
      ctx.registerSingleton(
          AggregateLocker.class, mock(AggregateLocker.class), Qualifiers.byName("second"));
      assertThrows(NonUniqueBeanException.class, () -> ctx.findBean(AggregateLocker.class));

      var log = (Logger) LoggerFactory.getLogger(StreamRuneStartupLogger.class);
      var lines = new ListAppender<ILoggingEvent>();
      lines.start();
      Level level = log.getLevel();
      log.setLevel(Level.INFO);
      log.addAppender(lines);
      try {
        new StreamRuneStartupLogger(ctx).onApplicationEvent(new StartupEvent(ctx));
      } finally {
        log.detachAppender(lines);
        log.setLevel(level);
      }
      assertEquals(1, lines.list.size());
      String line = lines.list.getFirst().getFormattedMessage();
      assertTrue(line.contains("Locker: several beans, none preferred |"), line);
    }
  }

  /** The check of the sagas' connections takes the locker, with sagas or without. */
  @Test
  void twoLockersWithNonePrimaryRefuseTheStart() {
    var builder =
        ApplicationContext.builder()
            .singletons(mock(AggregateLocker.class), mock(AggregateLocker.class));

    var refused = assertThrows(DependencyInjectionException.class, builder::start);

    assertTrue(refused.getMessage().contains("AggregateLocker"), refused.getMessage());
  }
}
