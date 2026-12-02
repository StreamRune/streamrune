package org.streamrune.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

/**
 * A raw {@code LISTEN streamrune_events} connection of a test, outside every class under test: it
 * hears the NOTIFYs committed from its construction on.
 */
final class ChannelListener implements AutoCloseable {

  private final Connection connection;
  private final List<String> payloads = new ArrayList<>();

  ChannelListener(DataSource source) throws SQLException {
    connection = source.getConnection();
    try (var stmt = connection.createStatement()) {
      stmt.execute("LISTEN streamrune_events");
    }
  }

  /**
   * Waits until a NOTIFY with {@code payload} arrived, within {@code atMost}.
   *
   * @return every payload heard so far, in order
   */
  List<String> await(String payload, Duration atMost) throws SQLException {
    long deadline = System.nanoTime() + atMost.toNanos();
    while (!payloads.contains(payload)) {
      long left = (deadline - System.nanoTime()) / 1_000_000L;
      if (left <= 0) {
        throw new AssertionError("no NOTIFY '" + payload + "' within " + atMost + ": " + payloads);
      }
      read((int) left);
    }
    return List.copyOf(payloads);
  }

  /** Every payload heard so far, after listening for {@code quiet} more. */
  List<String> after(Duration quiet) throws SQLException {
    long deadline = System.nanoTime() + quiet.toNanos();
    for (long left = quiet.toMillis(); left > 0; ) {
      read((int) left);
      left = (deadline - System.nanoTime()) / 1_000_000L;
    }
    return List.copyOf(payloads);
  }

  private void read(int millis) throws SQLException {
    PGNotification[] heard =
        connection.unwrap(PGConnection.class).getNotifications(Math.max(1, millis));
    if (heard != null) {
      for (PGNotification notification : heard) {
        payloads.add(notification.getParameter());
      }
    }
  }

  @Override
  public void close() throws SQLException {
    connection.close();
  }
}
