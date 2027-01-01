package org.streamrune.runtime;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.LoggerFactory;

/** Runs a step once, on the thread that logs, when a line with a given text is logged. */
final class OnLogLine extends AppenderBase<ILoggingEvent> implements AutoCloseable {

  private static final Logger LOGGER =
      (Logger) LoggerFactory.getLogger(OnLogLine.class.getPackageName());

  private final String text;
  private final Runnable step;
  private final AtomicBoolean done = new AtomicBoolean();

  private OnLogLine(String text, Runnable step) {
    this.text = text;
    this.step = step;
  }

  static OnLogLine containing(String text, Runnable step) {
    var appender = new OnLogLine(text, step);
    appender.start();
    LOGGER.addAppender(appender);
    return appender;
  }

  @Override
  protected void append(ILoggingEvent event) {
    if (event.getFormattedMessage().contains(text) && done.compareAndSet(false, true)) {
      step.run();
    }
  }

  @Override
  public void close() {
    LOGGER.detachAppender(this);
  }
}
