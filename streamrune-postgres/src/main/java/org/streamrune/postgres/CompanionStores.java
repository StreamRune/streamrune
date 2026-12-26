package org.streamrune.postgres;

import java.sql.SQLException;
import java.util.List;
import java.util.Optional;
import javax.sql.DataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.runtime.jdbc.Connections;

/**
 * The check that an outbox store, a command inbox and an event audit store read the tables an event
 * store writes. An append writes all three on the event store's own connection; the objects handed
 * to the builder only read. Over another database they read tables nobody writes: a relay delivers
 * nothing, and a repeated command is not recognized.
 *
 * <p>Two {@link DataSource} objects can lead to one database: a second pool for the relay, a proxy
 * around the pool. So where the objects differ, both databases are asked for the table, and only an
 * answer that differs is refused.
 */
final class CompanionStores {

  private static final Logger log = LoggerFactory.getLogger(CompanionStores.class);

  // The server by its start, the database by its name, the table (and with it the schema) by its
  // oid. None of them needs a privilege, and a pooler in between does not change them.
  private static final String IDENTITY =
      "SELECT extract(epoch FROM pg_postmaster_start_time())::text, current_database(),"
          + " to_regclass(?)::oid::text";

  private CompanionStores() {}

  /**
   * Refuses {@code role} when its {@code dataSource} leads to another {@code table} than {@code
   * eventStore} does. Asks nothing when both are one object. A database that gives no answer is not
   * refused, with a WARN: whether it can be reached is not what this checks.
   *
   * @throws IllegalStateException if the tables differ
   */
  static void requireSameTable(
      String role, DataSource dataSource, String table, DataSource eventStore) {
    if (dataSource == eventStore) {
      return;
    }
    Optional<Identity> companion = identityOf(role, dataSource, table);
    Optional<Identity> own =
        companion.isEmpty() ? Optional.empty() : identityOf(role, eventStore, table);
    if (own.isPresent() && !own.equals(companion)) {
      throw new IllegalStateException(
          role
              + " is built over another DataSource than the event store, and the two do not lead to"
              + " the same table "
              + table
              + ": the event store writes that table inside its append transaction, on its own"
              + " connection, and the "
              + role
              + " would read another one. Build both over the same database and schema.");
    }
  }

  private record Identity(List<String> values) {}

  private static Optional<Identity> identityOf(String role, DataSource dataSource, String table) {
    try (var conn = Connections.borrow(dataSource);
        var ps = conn.prepareStatement(IDENTITY)) {
      ps.setString(1, table);
      try (var rs = ps.executeQuery()) {
        if (rs.next()) {
          String oid = rs.getString(3);
          return Optional.of(
              new Identity(
                  List.of(rs.getString(1), rs.getString(2), oid == null ? "absent" : oid)));
        }
      }
    } catch (SQLException e) {
      log.warn(
          "Could not check that the {} is over the event store's database; it has to be, because an"
              + " append writes its table on the event store's connection: {}",
          role,
          e.toString());
    }
    return Optional.empty();
  }
}
