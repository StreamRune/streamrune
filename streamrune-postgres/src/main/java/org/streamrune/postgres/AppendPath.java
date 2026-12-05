package org.streamrune.postgres;

import java.sql.SQLException;
import java.util.OptionalLong;

/**
 * How an append reaches the database: one call sends one append once, and answers whether it was
 * stored or refused.
 */
interface AppendPath {

  /**
   * What became of one flight that returned.
   *
   * @param last the global offset of the last event stored; empty for an append without events, and
   *     for one that was refused
   * @param refused the refusal of a keyed append that its caller acts on once nothing is held any
   *     more; {@code null} when the append is stored
   */
  record Flown(OptionalLong last, Refused refused) {

    boolean stored() {
      return refused == null;
    }
  }

  /** The refusals a keyed append does not fail with. */
  enum Refused {

    /** The key is claimed: the recorded result is the answer. */
    KEY_CLAIMED(AppendFlight.KEY_CLAIMED, null, null),

    /** The key's lock is held: the flight is sent again. */
    KEY_BUSY(AppendFlight.KEY_BUSY, "key", "its idempotency key"),

    /** The saga's fence lock is held: the flight is sent again. */
    FENCE_BUSY(AppendFlight.FENCE_BUSY, "fence", "its saga's fence lock");

    private final String sqlState;

    /** The reason its retry is counted under. */
    final String reason;

    /** What the append waits for, in a message. */
    final String waitingFor;

    Refused(String sqlState, String reason, String waitingFor) {
      this.sqlState = sqlState;
      this.reason = reason;
      this.waitingFor = waitingFor;
    }

    /**
     * The refusal {@code e} reports, or {@code null}. A server error that {@link AppendFlight}
     * raises proves that the server skipped the rest of the flight, its {@code COMMIT} included.
     */
    static Refused in(SQLException e) {
      for (Refused refused : values()) {
        if (PostgresAppendFailures.hasSqlState(e, refused.sqlState)) {
          return refused;
        }
      }
      return null;
    }
  }

  /**
   * Sends one append once and returns whether it was stored or refused. Once this returned or
   * threw, the append holds nothing: no connection, and no permit or queue slot. A refusal is
   * returned only for a keyed append.
   *
   * @param deadline the append's, shared by all its flights
   * @throws RuntimeException the mapped failure of the append ({@link
   *     PostgresAppendFailures#ofAppend})
   * @throws SQLException if no connection could be borrowed, or the append failed in a way that is
   *     no conflict and no refusal
   */
  Flown fly(AppendFlight.Input in, AppendDeadline deadline, String shownStream) throws SQLException;

  /**
   * Releases what the path holds between appends; a path that queues appends refuses new ones after
   * it. Idempotent.
   */
  void close();
}
