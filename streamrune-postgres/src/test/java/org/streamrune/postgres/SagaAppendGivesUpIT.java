package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.postgres.SagaFenceNodes.Node;
import org.streamrune.postgres.SagaFenceNodes.Opened;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A saga's forward command whose append gives up a wait, at its deadline or interrupted: nothing of
 * it is stored and nothing is known against the command. The delivery fails, the saga stays in its
 * forward phase, and the redelivery does the step. Nothing is compensated.
 */
@Testcontainers
@Timeout(120)
class SagaAppendGivesUpIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("saga_append_gives_up");

  private static final String ORDER = "1";

  static PGSimpleDataSource direct;

  private SagaFenceNodes nodes;
  private HikariDataSource pool;

  /** What the forward command's append waits for. */
  private enum Wait {
    PERMIT("an append permit"),
    KEY("its idempotency key"),
    FENCE("its saga's fence lock");

    private final String shown;

    Wait(String shown) {
      this.shown = shown;
    }

    /** Takes what the append of {@code opened}'s command needs, until it is closed. */
    AutoCloseable hold(Node node, EventEnvelope opened) throws SQLException {
      if (this == PERMIT) {
        AppendPermits permits = node.eventStore.appendPermits();
        int taken = permits.available();
        for (int i = 0; i < taken; i++) {
          permits.acquire(AppendDeadline.start(StatementTimeout.DISABLED), "held by the test");
        }
        return () -> {
          for (int i = 0; i < taken; i++) {
            permits.release();
          }
        };
      }
      Connection holder = direct.getConnection();
      holder.setAutoCommit(false);
      if (this == FENCE) {
        SagaFenceLock.lockExclusive(
            holder, SagaFenceNodes.TYPE, SagaFenceNodes.sagaOf(ORDER), StatementTimeout.DISABLED);
      } else {
        try (var st = holder.createStatement()) {
          st.execute(
              "SELECT pg_advisory_xact_lock("
                  + SagaFenceLock.INBOX_CLASS_ID
                  + ", "
                  + SagaFenceLock.objectId(new IdempotencyKey(keyOf(opened)))
                  + ")");
        }
      }
      return holder;
    }
  }

  @BeforeAll
  static void schema() {
    direct = new PGSimpleDataSource();
    direct.setUrl(PG.getJdbcUrl());
    direct.setUser(PG.getUsername());
    direct.setPassword(PG.getPassword());
    new PostgresEventStoreFactory(direct, SagaFenceNodes.REGISTRY).create();
  }

  @BeforeEach
  void fresh() throws Exception {
    nodes = new SagaFenceNodes(direct);
    nodes.clean();
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(PG.getJdbcUrl());
    config.setUsername(PG.getUsername());
    config.setPassword(PG.getPassword());
    config.setMaximumPoolSize(10);
    pool = new HikariDataSource(config);
  }

  @AfterEach
  void closeAll() {
    nodes.closeAll();
    pool.close();
  }

  @ParameterizedTest
  @EnumSource(Wait.class)
  void atItsDeadline(Wait wait) throws Exception {
    Node node = node(Duration.ofSeconds(1));
    EventEnvelope opened = nodes.append(new Opened(ORDER));

    Throwable delivered;
    try (AutoCloseable held = wait.hold(node, opened)) {
      delivered = catchThrowable(() -> node.deliver(opened));
      assertGaveUp(delivered, "gave up after 1000 ms waiting for " + wait.shown);
    }

    assertTheRedeliveryDoesTheStep(node, opened);
  }

  @ParameterizedTest
  @CsvSource({
    "PERMIT, true",
    "PERMIT, false",
    "KEY, true",
    "KEY, false",
    "FENCE, true",
    "FENCE, false"
  })
  void interrupted(Wait wait, boolean virtual) throws Exception {
    Node node = node(Duration.ofSeconds(30));
    EventEnvelope opened = nodes.append(new Opened(ORDER));

    Throwable[] delivered = new Throwable[1];
    boolean[] flag = new boolean[1];
    Runnable delivery =
        () -> {
          delivered[0] = catchThrowable(() -> node.deliver(opened));
          flag[0] = Thread.currentThread().isInterrupted();
        };
    try (AutoCloseable held = wait.hold(node, opened)) {
      Thread thread =
          virtual ? Thread.ofVirtual().start(delivery) : Thread.ofPlatform().start(delivery);
      awaitWaiting(wait, node);
      thread.interrupt();
      assertThat(thread.join(Duration.ofSeconds(20))).as("the delivery ended").isTrue();
      assertGaveUp(delivered[0], "was interrupted waiting for " + wait.shown);
    }
    assertThat(delivered[0]).hasRootCauseInstanceOf(InterruptedException.class);
    assertThat(flag[0]).as("the interrupt is kept").isTrue();

    assertTheRedeliveryDoesTheStep(node, opened);
  }

  /** The append is in its permit wait, or was refused its lock at least once. */
  private static void awaitWaiting(Wait wait, Node node) {
    await()
        .until(
            () ->
                wait == Wait.PERMIT
                    ? node.eventStore.appendPermits().waiting() == 1
                    : node.appendRetries.get() > 0);
  }

  private void assertGaveUp(Throwable delivered, String how) throws Exception {
    assertThat(nodes.row(ORDER).orElseThrow().episodeVersion()).as("no claim").isNull();
    assertThat(nodes.status(ORDER)).isEqualTo(SagaStatus.RUNNING);
    assertThat(delivered)
        .as("the delivery fails: retry later")
        .isInstanceOf(EventStoreException.class)
        .hasMessage("Append to stream 'reservation:" + ORDER + "' " + how)
        .hasCauseInstanceOf(SQLTimeoutException.class);
    assertThat(nodes.storedOrder(ORDER)).isEmpty();
    assertThat(nodes.inboxKeys(ORDER)).isEmpty();
  }

  private void assertTheRedeliveryDoesTheStep(Node node, EventEnvelope opened) throws Exception {
    node.deliver(opened);

    assertThat(nodes.storedOrder(ORDER)).containsExactly("Reserved");
    assertThat(nodes.inboxKeys(ORDER)).containsExactly(keyOf(opened));
    assertThat(nodes.status(ORDER)).isEqualTo(SagaStatus.RUNNING);
    assertThat(nodes.row(ORDER).orElseThrow().episodeVersion()).isNull();
  }

  /** The key of the step's one command. */
  private static String keyOf(EventEnvelope opened) {
    return "saga:"
        + SagaFenceNodes.TYPE.value()
        + ":"
        + SagaFenceNodes.sagaOf(ORDER).value()
        + ":"
        + opened.globalOffset().value()
        + ":0";
  }

  private Node node(Duration statementTimeout) {
    return nodes.node("node-a", pool, statementTimeout, PostgresSagaStore.ROW_WRITE_TIMEOUT);
  }
}
