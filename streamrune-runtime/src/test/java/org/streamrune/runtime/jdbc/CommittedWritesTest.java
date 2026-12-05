package org.streamrune.runtime.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.sql.SQLException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

class CommittedWritesTest {

  /** The category a store would pass: its own. */
  private static final String STORE_CATEGORY = "org.streamrune.runtime.jdbc.TestStore";

  private Logger logger;
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
  private Level previousLevel;
  private boolean previousAdditivity;

  @BeforeEach
  void attach() {
    logger = (Logger) LoggerFactory.getLogger(STORE_CATEGORY);
    previousLevel = logger.getLevel();
    previousAdditivity = logger.isAdditive();
    appender.start();
    logger.addAppender(appender);
    logger.setLevel(Level.TRACE);
    logger.setAdditive(false);
  }

  @AfterEach
  void detach() {
    logger.setLevel(previousLevel);
    logger.setAdditive(previousAdditivity);
    logger.detachAppender(appender);
    appender.stop();
  }

  @Test
  void aCleanupFailureIsOneWarnOnTheStoresLoggerNamingTheTransactionAndTheCleanup() {
    CommittedWrites.cleanupFailed(
        LoggerFactory.getLogger(STORE_CATEGORY),
        "outbox save",
        CommittedWrites.Cleanup.CLOSE,
        new SQLException("close failed"));
    CommittedWrites.cleanupFailed(
        LoggerFactory.getLogger(STORE_CATEGORY),
        "saga update",
        CommittedWrites.Cleanup.AUTOCOMMIT_RESTORE,
        new IllegalStateException("restore failed"));

    assertThat(appender.list)
        .extracting(ILoggingEvent::getLevel, ILoggingEvent::getFormattedMessage)
        .containsExactly(
            org.assertj.core.groups.Tuple.tuple(
                Level.WARN,
                "The outbox save transaction committed, then closing its connection failed; its"
                    + " result is returned: java.sql.SQLException: close"
                    + " failed"),
            org.assertj.core.groups.Tuple.tuple(
                Level.WARN,
                "The saga update transaction committed, then restoring its connection's autoCommit"
                    + " failed; its result is returned:"
                    + " java.lang.IllegalStateException: restore failed"));
    assertThat(appender.list).allSatisfy(e -> assertThat(e.getThrowableProxy()).isNull());
  }

  @Test
  void aCleanupFailureAfterAFailedWorkIsSuppressedOnTheWorksFailure() {
    var inFlight = new SQLException("commit failed");
    var cleanup = new IllegalStateException("close failed");

    CommittedWrites.cleanupFailedOnFailure(inFlight, cleanup);

    assertThat(inFlight.getSuppressed()).containsExactly(cleanup);
  }

  @Test
  void anErrorFromTheCleanupIsThrownWithTheWorksFailureSuppressed() {
    var inFlight = new SQLException("commit failed");
    var cleanup = new AssertionError("close failed");

    Throwable thrown =
        org.assertj.core.api.Assertions.catchThrowable(
            () -> CommittedWrites.cleanupFailedOnFailure(inFlight, cleanup));

    assertThat(thrown).isSameAs(cleanup);
    assertThat(cleanup.getSuppressed()).containsExactly(inFlight);
    assertThat(inFlight.getSuppressed()).isEmpty();
  }

  @Test
  void anErrorFromTheCleanupUnderAnErrorIsSuppressedOnIt() {
    var inFlight = new OutOfMemoryError("work");
    var cleanup = new AssertionError("close failed");

    CommittedWrites.cleanupFailedOnFailure(inFlight, cleanup);

    assertThat(inFlight.getSuppressed()).containsExactly(cleanup);
  }

  @Test
  void theSameThrowableTwiceStaysItself() {
    var error = new OutOfMemoryError("preallocated");

    CommittedWrites.cleanupFailedOnFailure(error, error);

    assertThat(error.getSuppressed()).isEmpty();
  }

  @Test
  void aCloseFailureAfterARollbackIsOneWarnSayingNothingIsStored() {
    CommittedWrites.closeFailedAfterRollback(
        LoggerFactory.getLogger(STORE_CATEGORY), "keyed append", new SQLException("close failed"));

    assertThat(appender.list)
        .extracting(ILoggingEvent::getLevel, ILoggingEvent::getFormattedMessage)
        .containsExactly(
            org.assertj.core.groups.Tuple.tuple(
                Level.WARN,
                "The keyed append transaction stored nothing and was rolled back, then closing its"
                    + " connection failed; the operation goes on: java.sql.SQLException: close"
                    + " failed"));
  }
}
