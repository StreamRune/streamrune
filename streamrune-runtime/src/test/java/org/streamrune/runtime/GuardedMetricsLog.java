package org.streamrune.runtime;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.List;
import org.slf4j.LoggerFactory;

/** The WARN lines of {@link GuardedMetrics}, captured while attached. */
public final class GuardedMetricsLog implements AutoCloseable {

  private final Logger logger = (Logger) LoggerFactory.getLogger(GuardedMetrics.class);
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  private GuardedMetricsLog() {
    appender.start();
    logger.addAppender(appender);
  }

  /**
   * Starts capturing.
   *
   * @return the capture; close it to detach
   */
  public static GuardedMetricsLog attach() {
    return new GuardedMetricsLog();
  }

  /**
   * The WARN events captured so far.
   *
   * @return the events
   */
  public List<ILoggingEvent> warns() {
    return appender.list.stream().filter(e -> e.getLevel() == Level.WARN).toList();
  }

  @Override
  public void close() {
    logger.detachAppender(appender);
  }
}
