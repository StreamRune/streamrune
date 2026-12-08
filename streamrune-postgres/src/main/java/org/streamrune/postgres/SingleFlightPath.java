package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One append, one transaction, one connection: each call waits for a permit, borrows a connection,
 * sends the flight and gives both back.
 */
final class SingleFlightPath implements AppendPath {

  // The append's log records keep the store's log category.
  private static final Logger log = LoggerFactory.getLogger(PostgresEventStore.class);

  private final DataSource dataSource;
  private final StatementTimeout statementTimeout;
  private final AppendPermits permits;

  /** The flights of this instance's appends, one per shape. */
  private final Map<AppendFlight.Shape, AppendFlight> flights = new ConcurrentHashMap<>();

  SingleFlightPath(
      DataSource dataSource, StatementTimeout statementTimeout, AppendPermits permits) {
    this.dataSource = dataSource;
    this.statementTimeout = statementTimeout;
    this.permits = permits;
  }

  /**
   * Sends one append once: waits for a permit, borrows a connection, sends the flight, rolls back
   * when it failed or was refused, gives the connection back and then the permit. Once this
   * returned or threw, the append holds nothing. A pending interrupt is held back from before the
   * borrow until the connection is returned, and one that arrives while the flight is in the
   * database as well ({@link AppendInterrupts}).
   *
   * <p>Once the flight returned the events are durable, and a failure of the post-commit connection
   * cleanup (the autoCommit restore, the close, on a connection that died right after the commit)
   * must NOT be reported as an append failure: the bus would then treat a committed command as
   * failed, dead-letter it, and a DLQ replay of an UNKEYED command (no inbox row to dedup) would
   * re-append duplicate domain events. The restore logs its failure at WARN ({@link
   * PostgresTransactions#restoreAutoCommitAfterCommit}), and so does the close of the connection,
   * which {@link PostgresTransactions#runAndClose} borrows and closes.
   *
   * @param deadline the append's, shared by all its flights
   * @throws SQLException if no connection could be borrowed, or the append failed in a way that is
   *     no conflict and no refusal
   */
  @Override
  public Flown fly(AppendFlight.Input in, AppendDeadline deadline, String shownStream)
      throws SQLException {
    AppendFlight flight =
        flights.computeIfAbsent(in.shape(), shape -> AppendFlight.of(shape, statementTimeout));
    permits.acquire(deadline, shownStream);
    try {
      AppendInterrupts interrupts = new AppendInterrupts();
      try {
        return PostgresTransactions.runAndClose(
            dataSource,
            log,
            transactionOf(in),
            conn -> send(flight, conn, in, shownStream, interrupts),
            Flown::stored);
      } finally {
        interrupts.deliver();
      }
    } finally {
      permits.release();
    }
  }

  /** What the append's transaction is called in a log record. */
  private static String transactionOf(AppendFlight.Input in) {
    return in.claim() == null ? "append" : "keyed append";
  }

  /** The append's transaction on {@code conn}: one flight, and the rollback when it failed. */
  private static Flown send(
      AppendFlight flight,
      Connection conn,
      AppendFlight.Input in,
      String shownStream,
      AppendInterrupts interrupts)
      throws SQLException {
    conn.setAutoCommit(false);
    boolean committed = false;
    try {
      OptionalLong last = flight.send(conn, in, interrupts);
      committed = true;
      return new Flown(last, null);
    } catch (SQLException e) {
      // No rollback here — the finally below is the single rollback point (committed == false).
      // Only an append not known to be committed reaches this catch.
      Refused refused = in.claim() == null ? null : Refused.in(e);
      if (refused != null) {
        return new Flown(OptionalLong.empty(), refused);
      }
      RuntimeException mapped = PostgresAppendFailures.ofAppend(e, in, shownStream);
      if (mapped != null) {
        throw mapped;
      }
      throw e;
    } finally {
      // The SINGLE rollback point for every non-committed exit — a refusal, a SQLException, and any
      // OTHER Throwable (an Error such as OutOfMemoryError, or an unwrapped RuntimeException) that
      // leaves the flight, also while the server is in the middle of it. It must run BEFORE
      // restoring autoCommit: pgjdbc's setAutoCommit(true) COMMITS an open transaction, so without
      // this rollback a partial write could become durable while the caller sees a failure. A
      // FAILED rollback must not be followed by that restore either, and the pool must not be left
      // to commit it on return (Agroal resets autoCommit with no rollback first): the transaction
      // may still be open, so the physical connection is aborted instead and autoCommit is left
      // alone (PostgresTransactions). An Error from the rollback propagates after the abort.
      String transaction = transactionOf(in);
      if (committed) {
        PostgresTransactions.restoreAutoCommitAfterCommit(conn, true, log, transaction);
      } else if (PostgresTransactions.rollbackOrAbort(conn, transaction)) {
        restoreAutoCommitQuietly(conn);
      }
    }
  }

  /**
   * Restores autoCommit before the connection returns to the pool, after a successful rollback. A
   * failure, checked or unchecked, is logged at DEBUG and swallowed: re-throwing would only mask
   * the real in-flight exception. (After a commit the restore goes through {@link
   * PostgresTransactions#restoreAutoCommitAfterCommit}, which logs a failure at WARN: the events
   * are durable, and a throw must not fail a durable append.)
   */
  private static void restoreAutoCommitQuietly(Connection conn) {
    try {
      conn.setAutoCommit(true);
    } catch (SQLException | RuntimeException restoreEx) {
      log.debug(
          "Failed to restore autoCommit before returning connection to pool (benign — pool"
              + " resets on return): {}",
          restoreEx.getMessage());
    }
  }

  @Override
  public void close() {
    // Nothing is held between appends: there is nothing to release.
  }
}
