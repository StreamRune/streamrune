package org.streamrune.runtime;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.List;
import org.slf4j.LoggerFactory;

/** What a class logs while this is open. */
final class CapturedLog implements AutoCloseable {

  private final Logger logger;
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  private final Level levelBefore;

  CapturedLog(Class<?> type) {
    this(type, Level.WARN);
  }

  CapturedLog(Class<?> type, Level level) {
    this(type.getName(), level);
  }

  /** What the logger of that name and every logger below it write, from {@code level} up. */
  CapturedLog(String loggerName, Level level) {
    logger = (Logger) LoggerFactory.getLogger(loggerName);
    levelBefore = logger.getLevel();
    if (level.toInt() < logger.getEffectiveLevel().toInt()) {
      logger.setLevel(level);
    }
    appender.start();
    logger.addAppender(appender);
  }

  List<String> warnings() {
    return messages(Level.WARN);
  }

  /** Every event so far, in the order it was logged. */
  List<ILoggingEvent> events() {
    synchronized (appender) { // the monitor an appender appends under
      return List.copyOf(appender.list);
    }
  }

  List<String> messages(Level level) {
    return events().stream()
        .filter(event -> event.getLevel() == level)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  @Override
  public void close() {
    logger.detachAppender(appender);
    logger.setLevel(levelBefore);
  }
}
