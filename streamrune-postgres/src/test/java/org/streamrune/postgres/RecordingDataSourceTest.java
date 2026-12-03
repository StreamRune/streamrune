package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;
import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.jdbc.PgConnection;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** The recording decorator itself: its event vocabulary and its two fault and race hooks. */
@Testcontainers
class RecordingDataSourceTest {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("streamrune_recorder_test");

  static PGSimpleDataSource dataSource;

  @BeforeAll
  static void connect() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
  }

  private static long backendPid(Connection conn) throws SQLException {
    try (var ps = conn.prepareStatement("SELECT pg_backend_pid()");
        var rs = ps.executeQuery()) {
      rs.next();
      return rs.getLong(1);
    }
  }

  @Test
  void recordsTheEventVocabularyInOrder() throws Exception {
    var recorder = new RecordingDataSource(dataSource);

    try (Connection first = recorder.getConnection()) {
      first.setAutoCommit(false);
      try (var ps = first.prepareStatement("SELECT 1")) {
        ps.setFetchSize(500);
        ps.setQueryTimeout(3);
        StatementTimeout.of(Duration.ofSeconds(7)).applyTo(ps);
        assertSame(first, ps.getConnection());
        try (var rs = ps.executeQuery()) {
          assertTrue(rs.next());
        }
      }
      try (Connection second = recorder.getConnection()) {
        assertEquals(2, recorder.openConnections());
        try (var st = second.createStatement()) {
          st.execute("SELECT 2");
          st.executeQuery("SELECT 3").close();
          st.executeUpdate("SET application_name = 'recorder'");
        }
      }
      first.commit();
      first.rollback();
      first.setAutoCommit(true);
    }

    assertThat(recorder.transcript())
        .containsExactly(
            "open #1",
            "#1 autoCommit=false",
            "#1 prepare SELECT 1",
            "#1 fetchSize=500",
            "#1 queryTimeout=3",
            "#1 queryTimeout=driver",
            "open #2",
            "#2 execute SELECT 2",
            "#2 execute SELECT 3",
            "#2 execute SET application_name = 'recorder'",
            "#2 close",
            "#1 commit",
            "#1 rollback",
            "#1 autoCommit=true",
            "#1 close");
    assertThat(recorder.sql())
        .containsExactly("SELECT 1", "SELECT 2", "SELECT 3", "SET application_name = 'recorder'");
    assertEquals(2, recorder.connectionsOpened());
    assertEquals(0, recorder.openConnections());

    // clear() restarts the numbering and the opened count; a connection still open keeps counting.
    try (Connection held = recorder.getConnection()) {
      recorder.clear();
      assertThat(recorder.transcript()).isEmpty();
      assertEquals(0, recorder.connectionsOpened());
      assertEquals(1, recorder.openConnections());
      try (Connection next = recorder.getConnection()) {
        assertTrue(next.isValid(1));
      }
      assertThat(recorder.transcript()).containsExactly("open #1", "#1 close");
      assertEquals(1, recorder.connectionsOpened());
      assertTrue(held.isValid(1));
    }
    assertEquals(0, recorder.openConnections());
  }

  @Test
  void beforePrepareRunsOnceOnTheSameConnection() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    var runs = new AtomicInteger();
    var hookPid = new AtomicLong();
    recorder.beforePrepare(
        "SELECT pg_backend_pid",
        c -> {
          runs.incrementAndGet();
          hookPid.set(backendPid(c));
        });

    long statementPid;
    try (Connection conn = recorder.getConnection()) {
      statementPid = backendPid(conn);
      assertEquals(statementPid, backendPid(conn));
    }

    assertEquals(1, runs.get(), "the hook is one-shot");
    assertEquals(statementPid, hookPid.get(), "the hook runs on the statement's own connection");
    // The hook's own statement is not recorded; the matching prepare follows it.
    assertThat(recorder.transcript())
        .containsExactly(
            "open #1",
            "#1 prepare SELECT pg_backend_pid()",
            "#1 prepare SELECT pg_backend_pid()",
            "#1 close");
  }

  @Test
  void failNextCloseAfterCommitThrowsAfterDelegating() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    recorder.failNextCloseAfterCommit();

    // A connection that never committed closes cleanly and leaves the arm in place.
    Connection uncommitted = recorder.getConnection();
    uncommitted.close();

    Connection committed = recorder.getConnection();
    committed.setAutoCommit(false);
    openTransaction(committed);
    committed.commit();
    PGConnection physical = committed.unwrap(PGConnection.class);
    var failure = assertThrows(SQLException.class, committed::close);
    assertSame(SQLException.class, failure.getClass());
    assertEquals("injected close failure", failure.getMessage());
    assertNull(failure.getCause());
    assertTrue(((Connection) physical).isClosed(), "the real connection was closed first");
    assertEquals(0, recorder.openConnections());

    // One-shot: the next committed connection closes cleanly.
    try (Connection again = recorder.getConnection()) {
      again.setAutoCommit(false);
      openTransaction(again);
      again.commit();
    }

    assertThat(recorder.transcript())
        .containsExactly(
            "open #1",
            "#1 close",
            "open #2",
            "#2 autoCommit=false",
            "#2 commit",
            "#2 close",
            "open #3",
            "#3 autoCommit=false",
            "#3 commit",
            "#3 close");
  }

  @Test
  void aStatementInAutocommitCountsAsCommitted_andTheCloseThrowsTheArmedFailure() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    Error error = new AssertionError("injected close error");
    recorder.failNextCloseAfterCommitWith(error);

    Connection conn = recorder.getConnection();
    try (var ps = conn.prepareStatement("SELECT 1")) {
      ps.executeQuery().close();
    }
    assertSame(error, assertThrows(AssertionError.class, conn::close));
  }

  @Test
  void anArmedCommitFailureThrowsAfterTheRealCommit() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    recorder.failNextCommitAfterItCommitted();

    try (Connection conn = recorder.getConnection()) {
      conn.setAutoCommit(false);
      openTransaction(conn);
      var failure = assertThrows(SQLException.class, conn::commit);
      assertEquals("injected commit failure", failure.getMessage());
      // One-shot: the next commit returns.
      openTransaction(conn);
      conn.commit();
      conn.setAutoCommit(true);
    }
  }

  @Test
  void aCommitBeforeAnyExecutionIsRecordedAndCommitsNothing() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    recorder.failNextCommitAfterItCommitted();
    recorder.loseNextConnectionAfterCommit();
    recorder.failNextCloseAfterCommit();

    try (Connection conn = recorder.getConnection()) {
      conn.setAutoCommit(false);
      conn.commit();
      conn.prepareStatement("SELECT 1").close();
      conn.commit();
      openTransaction(conn);
      conn.rollback();
      conn.commit();
      assertThat(conn.isClosed()).isFalse();
    }

    assertThat(recorder.transcript())
        .containsExactly(
            "open #1",
            "#1 autoCommit=false",
            "#1 commit",
            "#1 prepare SELECT 1",
            "#1 commit",
            "#1 rollback",
            "#1 commit",
            "#1 close");
  }

  /** What such a hook does belongs to the transaction the text commits. */
  @Test
  void theHookOfATextThatCommitsRunsBeforeItsExecution() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    var runs = new AtomicInteger();
    recorder.beforePrepare("SELECT 1", _ -> runs.incrementAndGet());

    try (Connection conn = recorder.getConnection()) {
      conn.setAutoCommit(false);
      try (var ps = conn.prepareStatement("SELECT 1;COMMIT")) {
        conn.commit();
        assertEquals(0, runs.get());
        ps.execute();
        assertEquals(1, runs.get());
      }
    }
  }

  @Test
  void anArmedConnectionLossClosesTheRealConnectionAfterItsCommit() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    recorder.loseNextConnectionAfterCommit();
    try (Connection conn = recorder.getConnection()) {
      conn.setAutoCommit(false);
      openTransaction(conn);
      conn.commit();
      assertThat(conn.isClosed()).isTrue();
    }
    try (Connection conn = recorder.getConnection()) {
      conn.setAutoCommit(false);
      openTransaction(conn);
      conn.commit();
      assertThat(conn.isClosed()).as("one-shot").isFalse();
    }
  }

  @Test
  void aConnectionOfTheAppendNotifiersThreadIsNotRecorded() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    Thread.ofVirtual()
        .name(AppendNotifier.THREAD_NAME)
        .start(
            () -> {
              try (Connection conn = recorder.getConnection()) {
                conn.prepareStatement("SELECT 1").close();
              } catch (SQLException e) {
                throw new IllegalStateException(e);
              }
            })
        .join();

    assertThat(recorder.transcript()).isEmpty();
    assertThat(recorder.connectionsOpened()).isZero();
    assertThat(recorder.openConnections()).isZero();
  }

  @Test
  void clearKeepsPendingHooksAndTheCloseFailureArm() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    var runs = new AtomicInteger();
    recorder.beforePrepare("SELECT 1", c -> runs.incrementAndGet());
    recorder.failNextCloseAfterCommit();
    try (Connection before = recorder.getConnection()) {
      assertTrue(before.isValid(1));
    }

    recorder.clear();

    Connection conn = recorder.getConnection();
    conn.setAutoCommit(false);
    try (var ps = conn.prepareStatement("SELECT 1")) {
      ps.execute();
    }
    assertEquals(1, runs.get(), "a hook registered before clear() still runs after it");
    conn.commit();
    var failure = assertThrows(SQLException.class, conn::close);
    assertEquals("injected close failure", failure.getMessage());
    assertThat(recorder.transcript())
        .containsExactly(
            "open #1", "#1 autoCommit=false", "#1 prepare SELECT 1", "#1 commit", "#1 close");
  }

  @Test
  void commitAndRollbackAreRecordedBeforeDelegating() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    recorder.failNextCloseAfterCommit();

    // pgjdbc refuses commit and rollback in autocommit mode: the events are recorded all the same.
    try (Connection conn = recorder.getConnection()) {
      assertThrows(SQLException.class, conn::commit);
      assertThrows(SQLException.class, conn::rollback);
    }
    // The refused commit did not count as committed: that close did not consume the arm.
    Connection committed = recorder.getConnection();
    committed.setAutoCommit(false);
    openTransaction(committed);
    committed.commit();
    assertThrows(SQLException.class, committed::close);

    assertThat(recorder.transcript())
        .containsExactly(
            "open #1",
            "#1 commit",
            "#1 rollback",
            "#1 close",
            "open #2",
            "#2 autoCommit=false",
            "#2 commit",
            "#2 close");
  }

  @Test
  void rollbackToSavepointIsDistinctFromRollback() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    try (Connection conn = recorder.getConnection()) {
      conn.setAutoCommit(false);
      Savepoint savepoint = conn.setSavepoint();
      conn.rollback(savepoint);
      conn.rollback();
      conn.setAutoCommit(true);
    }
    assertThat(recorder.transcript())
        .containsExactly(
            "open #1",
            "#1 autoCommit=false",
            "#1 rollback to savepoint",
            "#1 rollback",
            "#1 autoCommit=true",
            "#1 close");
  }

  @Test
  void everyMatchingHookRunsOnceInRegistrationOrder() throws Exception {
    var recorder = new RecordingDataSource(dataSource);
    List<String> runs = new ArrayList<>();
    recorder.beforePrepare("SELECT", c -> runs.add("broad"));
    recorder.beforePrepare("UPDATE", c -> runs.add("other"));
    recorder.beforePrepare("SELECT 1", c -> runs.add("narrow"));

    try (Connection conn = recorder.getConnection()) {
      conn.prepareStatement("SELECT 1").close();
      assertThat(runs).containsExactly("broad", "narrow");
      conn.prepareStatement("SELECT 1").close();
      assertThat(runs).containsExactly("broad", "narrow");
      conn.prepareStatement("UPDATE pg_class SET relname = relname WHERE false").close();
    }
    assertThat(runs).containsExactly("broad", "narrow", "other");
  }

  /** Opens a transaction on the real connection, unrecorded. */
  private static void openTransaction(Connection conn) throws SQLException {
    try (var st = conn.unwrap(PgConnection.class).createStatement()) {
      st.execute("SELECT 1");
    }
  }
}
