package org.streamrune.micronaut;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.Appender;
import ch.qos.logback.core.read.ListAppender;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.slf4j.LoggerFactory;

/**
 * Every log event of every logger at every level, and what is written to {@code System.err}, while
 * open. The root logger's own appenders are detached meanwhile, so that its {@code ALL} level does
 * not flood the output of the build.
 */
final class CapturedLogs implements AutoCloseable {

  private final Logger root = (Logger) LoggerFactory.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME);
  private final Level level = root.getLevel();
  private final List<Appender<ILoggingEvent>> detached = new ArrayList<>();
  private final ListAppender<ILoggingEvent> appender =
      new ListAppender<>() {
        @Override
        protected void append(ILoggingEvent event) {
          // The thread name and the MDC are read lazily: on the logging thread, or not at all.
          event.prepareForDeferredProcessing();
          super.append(event);
        }
      };
  private final PrintStream err = System.err;
  private final ByteArrayOutputStream written = new ByteArrayOutputStream();

  CapturedLogs() {
    root.iteratorForAppenders().forEachRemaining(detached::add);
    detached.forEach(root::detachAppender);
    appender.start();
    root.addAppender(appender);
    root.setLevel(Level.ALL);
    System.setErr(new PrintStream(written, true, StandardCharsets.UTF_8));
  }

  /** What was written to {@code System.err} so far: an uncaught failure of a thread, for one. */
  String standardError() {
    return written.toString(StandardCharsets.UTF_8);
  }

  /** The events so far that pass {@code level}. */
  List<ILoggingEvent> atLeast(Level level) {
    // AppenderBase appends under the appender's monitor, on any thread.
    synchronized (appender) {
      return appender.list.stream().filter(e -> e.getLevel().isGreaterOrEqual(level)).toList();
    }
  }

  /** Every event so far as text: see {@link #text}. */
  List<String> texts() {
    return atLeast(Level.ALL).stream().map(CapturedLogs::text).toList();
  }

  /**
   * All an appender could write of an event: the logger, the thread, the MDC, the rendered message,
   * its arguments, and the exception with its causes and suppressed exceptions.
   */
  static String text(ILoggingEvent event) {
    IThrowableProxy thrown = event.getThrowableProxy();
    return event.getLevel()
        + " "
        + event.getLoggerName()
        + " "
        + event.getThreadName()
        + " "
        + event.getMDCPropertyMap()
        + " "
        + event.getFormattedMessage()
        + " "
        + Arrays.toString(event.getArgumentArray())
        + (thrown == null ? "" : "\n" + ThrowableProxyUtil.asString(thrown));
  }

  @Override
  public void close() {
    System.setErr(err);
    root.setLevel(level);
    root.detachAppender(appender);
    appender.stop();
    detached.forEach(root::addAppender);
  }
}
