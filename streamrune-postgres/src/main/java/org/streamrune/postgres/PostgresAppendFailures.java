package org.streamrune.postgres;

import java.sql.SQLException;
import java.util.OptionalLong;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.postgresql.util.PSQLException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.AppendFailureClassifier;
import org.streamrune.runtime.jdbc.Causes;
import org.streamrune.runtime.jdbc.EventAppendSupport;

/**
 * What PostgreSQL knows about a failed append, for {@link EventAppendSupport#appendConflict} and
 * {@link EventAppendSupport#keyedAppendFailure}: the classification stays {@link
 * PostgresEventStore}'s own ({@link PostgresEventStore#isGlobalOffsetCollision}, {@link
 * PostgresEventStore#isRetryableConflict} and its collision message); this class hands it to the
 * shared mapping, and reads what an error says: the constraint a unique violation names, and the
 * refusals {@link AppendFlight} raises. A lock PostgreSQL did not grant is not singled out: it
 * surfaces as the store's plain append failure, so {@link #lockFailure} is always {@code null}. So
 * do a statement, a transaction or a session the server ended and a lost connection: they prove
 * nothing about the append, and are never a conflict.
 */
final class PostgresAppendFailures implements AppendFailureClassifier {

  /** The one instance; it has no state. */
  static final PostgresAppendFailures INSTANCE = new PostgresAppendFailures();

  /** PostgreSQL {@code unique_violation}. */
  static final String UNIQUE_VIOLATION = "23505";

  /** The PRIMARY KEY of {@code event_stream}, on {@code global_offset} (V001). */
  static final String GLOBAL_OFFSET_KEY = "event_stream_pkey";

  /** The UNIQUE key of {@code event_stream} on the stream and its version (V001). */
  static final String STREAM_VERSION_KEY = "event_stream_stream_version_key";

  /** The constraint in the (untranslated) message of a unique violation. */
  private static final Pattern NAMED_CONSTRAINT = Pattern.compile("unique constraint \"([^\"]+)\"");

  /** What {@code REINDEX INDEX CONCURRENTLY} adds to an index's name, or nothing. */
  private static final Pattern REINDEX_SUFFIX = Pattern.compile("(_cc(new|old)\\d*)?");

  private PostgresAppendFailures() {}

  /**
   * The constraint of the unique violation ({@code 23505}) in {@code e}, or in anything reachable
   * from it through {@code getCause()} and {@code getNextException()}; {@code null} when there is
   * none or its constraint cannot be read.
   *
   * <p>The server's own field is read wherever the driver's exception is reachable. Only when a
   * proxy replaced it, the message is: the untranslated text, or the name of the {@code
   * global_offset} key, which PostgreSQL does not translate.
   */
  static String constraintOf(SQLException e) {
    SQLException server =
        find(
            e,
            link ->
                UNIQUE_VIOLATION.equals(link.getSQLState())
                    && link instanceof PSQLException driver
                    && driver.getServerErrorMessage() != null
                    && driver.getServerErrorMessage().getConstraint() != null);
    if (server instanceof PSQLException driver) {
      return driver.getServerErrorMessage().getConstraint();
    }
    SQLException named =
        find(
            e,
            link ->
                UNIQUE_VIOLATION.equals(link.getSQLState())
                    && constraintIn(link.getMessage()) != null);
    return named == null ? null : constraintIn(named.getMessage());
  }

  /**
   * Whether {@code constraint} is the key {@code key}. {@code REINDEX INDEX CONCURRENTLY} builds
   * the new index under the name with {@code _ccnew} and renames the replaced one to {@code
   * _ccold}, with a number when that name is taken; until it is dropped, either refuses rows.
   */
  static boolean names(String constraint, String key) {
    return constraint.startsWith(key)
        && REINDEX_SUFFIX.matcher(constraint.substring(key.length())).matches();
  }

  private static String constraintIn(String message) {
    if (message == null) {
      return null;
    }
    Matcher matcher = NAMED_CONSTRAINT.matcher(message);
    if (matcher.find()) {
      return matcher.group(1);
    }
    return message.contains(GLOBAL_OFFSET_KEY) ? GLOBAL_OFFSET_KEY : null;
  }

  /**
   * The exception of an append that {@code e} ended, or {@code null} for a failure the caller wraps
   * as it is.
   *
   * <p>The shared mapping discriminates BEFORE the retryable mapping: a 23505 naming the
   * global_offset PRIMARY KEY is a row written outside the store's append, not a version conflict —
   * see {@link PostgresEventStore#isGlobalOffsetCollision}. A keyed append reaches the same
   * verdicts as a plain one, so the classification does not depend on whether the caller passed a
   * key. What is left includes the failures whose outcome is unknown (a lost connection, a session
   * the server ended): they are never taken for a conflict. Repeating such an append is refused
   * with a version conflict if it was committed; a keyed one is answered from its inbox row.
   */
  static RuntimeException ofAppend(SQLException e, AppendFlight.Input in, String shownStream) {
    if (in.forwardOf() != null && hasSqlState(e, AppendFlight.SAGA_NOT_FORWARD)) {
      return new SagaForwardFencedException(in.forwardOf());
    }
    RuntimeException refusal = refusal(e, in.stream(), in.expected());
    if (refusal != null) {
      return refusal;
    }
    return in.claim() == null
        ? EventAppendSupport.appendConflict(e, INSTANCE, shownStream, in.expected())
        : EventAppendSupport.keyedAppendFailure(e, INSTANCE, shownStream);
  }

  /**
   * The store's exception for a check of {@link AppendFlight}'s event statement that refused the
   * append; nothing was committed. {@code null} for any other failure, and for a version conflict
   * whose head cannot be read (a proxy replaced the driver's exception), which is still a retryable
   * conflict.
   *
   * <p>A missing row of {@code global_offset_lock} ({@link AppendFlight#LANE_MISSING}) keeps the
   * server's error as its cause. It is an operator's fault that no retry resolves until the row is
   * inserted again, and the cause is what marks it as one of the database: a saga's forward command
   * that meets it is retried later rather than compensated, so the saga goes on once the row is
   * back. A call of {@code streamrune_take_offsets} against its preconditions ({@link
   * AppendFlight#LANE_MISUSED}), which no flight makes, is reported the same way.
   *
   * @param e the failure
   * @param stream the stream appended to
   * @param expected the version the append expected
   */
  static RuntimeException refusal(SQLException e, StreamId stream, Version expected) {
    if (hasSqlState(e, AppendFlight.LANE_MISSING)) {
      return new EventStoreException(
          AppendFlight.LANE_MISSING_MESSAGE
              + " — insert it again: INSERT INTO global_offset_lock (id) VALUES (1)",
          e);
    }
    if (hasSqlState(e, AppendFlight.LANE_MISUSED)) {
      return new EventStoreException(
          "streamrune_take_offsets was called against its preconditions (a count of at least 1,"
              + " READ COMMITTED)",
          e);
    }
    OptionalLong head = headOf(e);
    if (head.isEmpty()) {
      return null;
    }
    return head.getAsLong() == expected.value()
        ? null
        : versionConflict(stream, expected, head.getAsLong());
  }

  /**
   * The version conflict of an append that expected {@code expected} on {@code stream}, whose
   * stored head is {@code head}.
   *
   * @throws IllegalArgumentException if the head is the expected version: that is no conflict
   */
  static OptimisticLockException versionConflict(StreamId stream, Version expected, long head) {
    try {
      EventAppendSupport.requireExpectedHead(stream, expected, head);
    } catch (OptimisticLockException conflict) {
      return conflict;
    }
    throw new IllegalArgumentException("the head is the expected version: no conflict");
  }

  /** The head a version conflict of {@link AppendFlight} reports as its DETAIL. */
  private static OptionalLong headOf(SQLException e) {
    SQLException conflict =
        find(
            e,
            link ->
                AppendFlight.VERSION_CONFLICT.equals(link.getSQLState())
                    && link instanceof PSQLException driver
                    && driver.getServerErrorMessage() != null);
    if (!(conflict instanceof PSQLException driver)) {
      return OptionalLong.empty();
    }
    try {
      return OptionalLong.of(Long.parseLong(driver.getServerErrorMessage().getDetail()));
    } catch (NumberFormatException _) {
      return OptionalLong.empty();
    }
  }

  /** Whether {@code test} accepts {@code e}, or a link of its two chains ({@link #find}). */
  static boolean anyLink(SQLException e, Predicate<SQLException> test) {
    return find(e, test) != null;
  }

  /** Whether {@code e}, or a link of its two chains, carries {@code state}. */
  static boolean hasSqlState(SQLException e, String state) {
    return find(e, link -> state.equals(link.getSQLState())) != null;
  }

  /**
   * The first link of {@code e}'s {@code getCause()} chain, or of the {@code getNextException()}
   * chain of one of them, that {@code test} accepts; {@code null} when none does. Both walks are
   * bounded ({@link Causes#MAX_DEPTH}), so a cyclic chain terminates.
   */
  private static SQLException find(SQLException e, Predicate<SQLException> test) {
    Throwable cause = e;
    for (int depth = 0; cause != null && depth < Causes.MAX_DEPTH; depth++) {
      if (cause instanceof SQLException link) {
        for (int next = 0; link != null && next < Causes.MAX_DEPTH; next++) {
          if (test.test(link)) {
            return link;
          }
          link = link.getNextException();
        }
      }
      cause = cause.getCause();
    }
    return null;
  }

  @Override
  public boolean isGlobalOffsetCollision(SQLException e) {
    return PostgresEventStore.isGlobalOffsetCollision(e);
  }

  @Override
  public boolean isRetryableConflict(SQLException e) {
    return PostgresEventStore.isRetryableConflict(e);
  }

  /** Always {@code null}: PostgreSQL's lock failures take the store's plain failure path. */
  @Override
  public RuntimeException lockFailure(SQLException e, String what) {
    return null;
  }

  @Override
  public String globalOffsetCollisionMessage(String shownStream) {
    return PostgresEventStore.globalOffsetCollisionMessage(shownStream);
  }
}
