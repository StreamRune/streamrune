package org.streamrune.core.backend;

import javax.sql.DataSource;

/**
 * A storage technology StreamRune can run on, chosen by the {@code streamrune.backend} property.
 *
 * <p>A backend is stateless: {@link #verify(DataSource)} checks that a {@code DataSource} is this
 * backend's database, and {@link #open(BackendContext)} builds the {@link BackendStores} bundle
 * over it. An application opens one bundle per {@code DataSource} and closes it on shutdown.
 *
 * <p><b>Provided by StreamRune.</b> StreamRune's backends (PostgreSQL and SQLite) implement it;
 * applications call it and do not implement it, and it may gain abstract methods in a minor
 * release.
 */
public interface StreamRuneBackend {

  /**
   * The value of {@code streamrune.backend} that selects this backend, also the name of the
   * backend's default read-model store ({@link BackendStores#defaultReadModelStore()}).
   *
   * @return the backend's name, for example {@code "postgres"} or {@code "sqlite"}; never blank
   */
  String name();

  /**
   * Fails fast when {@code dataSource} is not this backend's database: the product, its version, or
   * the connection setup this backend needs.
   *
   * <p>A database of another product is refused with an {@link IllegalStateException}. A backend
   * may report an unsupported version of its own product, and a database it cannot reach, with its
   * own exceptions, which an integration may tell apart: Postgres throws its {@code
   * UnsupportedServerVersionException} for a server that is too old, and an {@link
   * org.streamrune.core.EventStoreException} when it cannot read the server's version because the
   * database is unreachable.
   *
   * @param dataSource the application's {@code DataSource}; not {@code null}
   * @throws IllegalStateException if the database is not one this backend runs on; the message
   *     names what the backend expects and what the database is
   * @throws RuntimeException a backend's own exception for an unsupported version of its product,
   *     or for a database it cannot reach, as the backend documents
   */
  void verify(DataSource dataSource);

  /**
   * Builds the store bundle for one {@code DataSource}. Opening touches no table: every store is
   * built, and reaches the database, only when its accessor is first called.
   *
   * @param context the {@code DataSource} and the shared settings the stores are built with; not
   *     {@code null}
   * @return the bundle; the caller closes it when the application stops
   */
  BackendStores open(BackendContext context);
}
