package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.postgres.SagaFenceNodes.onAnotherThread;
import static org.streamrune.postgres.SagaFenceNodes.outcomeOf;

import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.postgres.SagaFenceNodes.Node;
import org.streamrune.postgres.SagaFenceNodes.Opened;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A process cut off from the database while it is inside a saga's forward append delays another
 * process's timeout claim of that saga by no more than the bounds of the append's transaction.
 *
 * <p>Node A's peer goes silent without closing its sockets: the database host vanishing, from A's
 * side. Node B, on a direct connection, claims the saga at its deadline: its exclusive fence lock
 * waits while A's append holds the saga's shared one, together with the command's inbox key. A's
 * append is cut off at two points. Its whole flight arrived, and it waits for the offset counter:
 * the statement bound (A's statement timeout, two seconds) ends the statement and releases what the
 * transaction holds. Or only a part arrived, and the server waits for the rest after the fence
 * read: the bound of the transaction, one second above, ends the session. When A's socket times out
 * or is closed its delivery fails, and its redelivery, over a new connection, resumes the
 * compensation episode B opened.
 */
@Testcontainers
@Timeout(120)
class SagaForwardFencePartitionIT {

  @Container
  static final PostgreSQLContainer PG =
      new PostgreSQLContainer(PostgresTestImage.NAME).withDatabaseName("saga_fence_partition");

  private static final String ORDER = "1";
  private static final Duration STATEMENT_TIMEOUT = Duration.ofSeconds(2);
  private static final long SLACK_MILLIS = 1_500;

  static PGSimpleDataSource direct;

  private SagaFenceNodes nodes;
  private final List<AutoCloseable> closeables = new ArrayList<>();

  @BeforeAll
  static void schema() {
    direct = dataSource(PG.getJdbcUrl(), "partition-test");
    new PostgresEventStoreFactory(direct, SagaFenceNodes.REGISTRY).create();
  }

  @BeforeEach
  void fresh() throws Exception {
    nodes = new SagaFenceNodes(direct);
    nodes.clean();
  }

  @AfterEach
  void closeAll() throws Exception {
    for (AutoCloseable closeable : closeables) {
      closeable.close();
    }
    closeables.clear();
    nodes.closeAll();
  }

  /** The flight arrived; it waits for the counter when its client goes silent. */
  @Test
  void aNodeCutOffInsideItsAppend_delaysTheOtherNodesClaimByAtMostTheStatementTimeout()
      throws Exception {
    SilentPeerProxy peer = new SilentPeerProxy(PG.getHost(), PG.getMappedPort(5432));
    closeables.add(peer);
    PGSimpleDataSource throughThePeer = dataSource(peer.jdbcUrl(PG.getDatabaseName()), "node-a");
    // A read on a silent socket ends after ten seconds, so A's thread comes back.
    throughThePeer.setSocketTimeout(10);
    Node a = silentNode(throughThePeer);
    EventEnvelope opened = nodes.append(new Opened(ORDER));

    Connection freezer = nodes.freezeAppends();
    closeables.add(freezer);
    long frozenSince = System.nanoTime();
    CompletableFuture<Void> delivery = onAnotherThread(() -> a.deliver(opened));
    int appendPid = nodes.awaitBlockedBy(SagaFenceNodes.backendPid(freezer), "node-a");
    assertThat(nodes.sharedFenceLocksOf(appendPid)).as("it holds the fence").isEqualTo(1);
    peer.silenceOpenConnections();

    // The counter is free again for B's compensation, once A's append has given up on it.
    long claimedAfter = claimByB(frozenSince, freezer::close);

    assertThat(claimedAfter)
        .as("B's claim waits for A's silent append at most A's statement timeout")
        .isLessThan(STATEMENT_TIMEOUT.toMillis() + SLACK_MILLIS);
    assertThat(nodes.sharedFenceLocksOf(appendPid)).as("A's session holds no fence").isZero();
    assertNothingOfAsCommandIsStored();

    // A's socket times out: the append fails, and the delivery with it, to be redelivered.
    assertThat(outcomeOf(delivery)).isInstanceOf(EventStoreException.class);
    // The peer forwards new connections again.
    assertTheRedeliveryResumesTheEpisode(a, opened);
  }

  /** A part of the flight arrived: the fence is read, and the rest never comes. */
  @Test
  void aNodeCutOffInTheMiddleOfItsFlight_delaysTheOtherNodesClaimByAtMostItsTransactionBound()
      throws Exception {
    CutOffProxy peer =
        new CutOffProxy(
            PG.getHost(),
            PG.getMappedPort(5432),
            CutOffProxy.beforeParseOfTextStartingWith("WITH head"));
    closeables.add(peer);
    Node a = silentNode(dataSource(peer.jdbcUrl(PG.getDatabaseName()), "node-a"));
    EventEnvelope opened = nodes.append(new Opened(ORDER));

    long since = System.nanoTime();
    CompletableFuture<Void> delivery = onAnotherThread(() -> a.deliver(opened));
    int appendPid = nodes.silentHoldingTheFence("node-a");

    long claimedAfter = claimByB(since, () -> {});

    assertThat(claimedAfter)
        .as("B's claim waits for A's silent append at most the bound of its transaction")
        .isLessThan(STATEMENT_TIMEOUT.toMillis() + 1_000 + SLACK_MILLIS);
    nodes.awaitGone(appendPid);
    assertThat(peer.errorAfterTheCut().get(10, TimeUnit.SECONDS)).isEqualTo("25P04");
    assertNothingOfAsCommandIsStored();

    peer.close();
    assertThat(outcomeOf(delivery)).isInstanceOf(EventStoreException.class);
    assertTheRedeliveryResumesTheEpisode(
        nodes.node("node-a", dataSource(PG.getJdbcUrl(), "node-a")), opened);
  }

  private Node silentNode(PGSimpleDataSource source) {
    return nodes.node("node-a", source, STATEMENT_TIMEOUT, PostgresSagaStore.ROW_WRITE_TIMEOUT);
  }

  /**
   * B claims the saga at its deadline; {@code afterTheClaim} runs right after the claim, before B's
   * compensation commands.
   *
   * @return the milliseconds from {@code since} until B's claim returned
   */
  private long claimByB(long since, AutoCloseable afterTheClaim) throws Exception {
    Node b = nodes.node("node-b", dataSource(PG.getJdbcUrl(), "node-b"));
    // B's compensation stops after its first command, so A finds the episode still open.
    b.refund.failure = () -> new IllegalStateException("connection reset");
    AtomicLong claimedAt = new AtomicLong();
    b.afterTheNextClaim.set(
        () -> {
          claimedAt.set(System.nanoTime());
          try {
            afterTheClaim.close();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
        });
    nodes.timeOut(b);
    assertThat(claimedAt.get()).as("B's claim returned").isNotZero();
    assertThat(nodes.row(ORDER).orElseThrow().episodeVersion()).as("B claimed").isNotNull();
    long claimedAfter = TimeUnit.NANOSECONDS.toMillis(claimedAt.get() - since);
    System.out.printf(
        "B's claim was written %d ms after A's append (statement timeout %d ms)%n",
        claimedAfter, STATEMENT_TIMEOUT.toMillis());
    return claimedAfter;
  }

  private void assertNothingOfAsCommandIsStored() throws Exception {
    assertThat(nodes.storedOrder(ORDER)).as("nothing of A's command").containsExactly("Released");
    nodes.assertTheFenceHeld(ORDER);
  }

  /** A's redelivery meets the open episode and resumes it. */
  private void assertTheRedeliveryResumesTheEpisode(Node a, EventEnvelope opened) throws Exception {
    assertThat(nodes.storedOrder(ORDER)).containsExactly("Released");
    a.deliver(opened);
    assertThat(nodes.storedOrder(ORDER)).containsExactly("Released", "Refunded");
    assertThat(nodes.status(ORDER)).isEqualTo(SagaStatus.COMPENSATED);
    assertThat(nodes.inboxKeys(ORDER))
        .as("each compensation command once, and no forward command")
        .hasSize(2)
        .allMatch(key -> key.contains(":episode:"));
    nodes.assertTheFenceHeld(ORDER);
  }

  private static PGSimpleDataSource dataSource(String url, String applicationName) {
    PGSimpleDataSource ds = new PGSimpleDataSource();
    ds.setUrl(url);
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    ds.setApplicationName(applicationName);
    return ds;
  }
}
