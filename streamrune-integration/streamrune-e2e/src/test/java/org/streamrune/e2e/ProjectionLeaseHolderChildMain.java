package org.streamrune.e2e;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.postgres.JdbcProjectionRepository;
import org.streamrune.postgres.LeaseBasedLeadership;
import org.streamrune.postgres.PostgresReadModelCheckpoints;
import org.streamrune.runtime.ContinuousProjectionRunner;
import org.streamrune.runtime.ProjectionState;
import org.streamrune.runtime.ScheduledProjectionRunner;

/**
 * The process that dies while it holds a projection's lease, started by {@link
 * ProjectionLeaseHolderKillIT}. It leads the projection through a {@link LeaseBasedLeadership},
 * applies chunks until the one that begins with the crash event, prints {@link #STUCK} at the crash
 * point and waits there to be killed. Its lease stays renewed meanwhile, as in any slow chunk.
 *
 * <p>Arguments: {@code jdbcUrl user password path crashPoint projectionName leaseMillis}. The
 * process ends itself when its standard input ends, so it does not outlive the test's JVM.
 */
public final class ProjectionLeaseHolderChildMain {

  /** Printed once the runner reads {@link ProjectionState#LIVE}. */
  static final String LIVE = "CHILD-LIVE";

  /** Printed at the crash point, followed by the state the runner reports there. */
  static final String STUCK = "CHILD-STUCK";

  /** Exit status of a child whose parent is gone. */
  static final int ORPHANED = 3;

  /** The event a chunk begins with when the child stops in it. */
  static final int CRASH_EVENT = 4;

  /** Events per chunk. */
  static final int CHUNK = 4;

  /** How often a continuous runner polls, and asks for the lease while it stands by. */
  static final Duration POLL = Duration.ofMillis(100);

  /** How often a scheduled runner fires, and asks for the lease. */
  static final Duration CRON_PERIOD = Duration.ofSeconds(1);

  /** The one row of the read model. */
  static final String ROW = "journal";

  private ProjectionLeaseHolderChildMain() {}

  /** The runner path that is in a chunk when the process dies. */
  enum RunnerPath {
    /** A continuous runner that catches up. */
    CATCH_UP,
    /** A continuous runner whose live subscription delivers. */
    LIVE,
    /** A scheduled runner in a fire. */
    SCHEDULED
  }

  /** Where in the chunk the process dies. */
  enum CrashPoint {
    /** Every read-model write of the chunk is made, nothing is committed. */
    BEFORE_COMMIT,
    /** The chunk is committed, the runner has not been told yet. */
    AFTER_COMMIT
  }

  /**
   * One application of an event.
   *
   * @param offset the event's global offset
   * @param n the event's number
   * @param by the process that applied it
   */
  record Applied(long offset, int n, String by) {}

  /**
   * The read model: every application in the order it was made, so an event applied twice, missing
   * or out of order shows.
   *
   * @param applied the applications
   */
  record Journal(List<Applied> applied) {}

  /**
   * Appends each event of a chunk to the {@link Journal}, one write per event.
   *
   * @param name the projection
   * @param by the process that applies
   * @param written called with the chunk's first event number after the chunk's writes
   * @param committed called with the chunk's first event number after the chunk's commit
   */
  record JournalProjection(
      ProjectionName name, String by, Consumer<Integer> written, Consumer<Integer> committed)
      implements Projection {

    @Override
    public void process(List<EventEnvelope> batch) {
      throw new IllegalStateException("driven through the repository overload");
    }

    @Override
    public void process(List<EventEnvelope> batch, ProjectionRepository tx) {
      for (EventEnvelope event : batch) {
        var applied =
            new ArrayList<>(
                tx.findById(name, ROW, Journal.class).map(Journal::applied).orElse(List.of()));
        applied.add(new Applied(event.globalOffset().value(), numberOf(event), by));
        tx.save(name, ROW, new Journal(applied));
      }
      int first = numberOf(batch.getFirst());
      tx.afterCommit(() -> committed.accept(first));
      written.accept(first);
    }

    @Override
    public boolean writesThroughRepository() {
      return true;
    }

    private static int numberOf(EventEnvelope event) {
      return ((E2ETestBase.CountEvent) event.event()).n();
    }
  }

  /**
   * A started runner of either kind.
   *
   * @param state the name of the state it reports
   * @param lastError the last error it reports, or {@code null}
   * @param stop stops it and waits for it
   */
  record Running(Supplier<String> state, Supplier<String> lastError, Runnable stop)
      implements AutoCloseable {
    @Override
    public void close() {
      stop.run();
    }
  }

  /**
   * Starts the runner of {@code path}. Both processes use it, so they run one definition.
   *
   * @param path which runner
   * @param dataSource the database of the events, the leases and the read model
   * @param projection the projection
   * @param leadership the lease the runner asks for
   * @return the started runner
   */
  static Running start(
      RunnerPath path,
      DataSource dataSource,
      JournalProjection projection,
      SubscriptionLeadership leadership) {
    var store = E2ETestBase.eventStore(dataSource);
    var checkpoints = new PostgresReadModelCheckpoints(dataSource);
    var repository = new JdbcProjectionRepository(dataSource);
    if (path == RunnerPath.SCHEDULED) {
      var runner =
          ScheduledProjectionRunner.builder()
              .eventStore(store)
              .offsetStore(checkpoints)
              .atomicProcessor(repository)
              .leadership(leadership)
              .fetchSize(100)
              .batchSize(CHUNK)
              .register(
                  projection.name(),
                  projection,
                  "* * * * * *",
                  ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
              .build();
      runner.start();
      return new Running(
          () -> runner.status().get(projection.name()).state().name(),
          () -> runner.status().get(projection.name()).lastError(),
          runner::close);
    }
    var runner =
        ContinuousProjectionRunner.builder()
            .eventStore(store)
            .offsetStore(checkpoints)
            .atomicProcessor(repository)
            .leadership(leadership)
            .fetchSize(100)
            .batchSize(CHUNK)
            .subscriptionConfig(SubscriptionConfig.pollingOnly(POLL))
            .build();
    Thread.ofVirtual()
        .start(
            () ->
                runner.run(
                    projection.name(), projection, ProjectionDeliveryMode.TRANSACTIONAL_LOCAL));
    return new Running(() -> runner.state().name(), runner::lastError, runner::close);
  }

  /**
   * Leads the projection until it is killed.
   *
   * @param args {@code jdbcUrl user password path crashPoint projectionName leaseMillis}
   * @throws InterruptedException if the main thread is interrupted
   */
  public static void main(String[] args) throws InterruptedException {
    Thread.ofPlatform().daemon().start(ProjectionLeaseHolderChildMain::endWithTheParent);
    var ds = new PGSimpleDataSource();
    ds.setUrl(args[0]);
    ds.setUser(args[1]);
    ds.setPassword(args[2]);
    var path = RunnerPath.valueOf(args[3]);
    var crashPoint = CrashPoint.valueOf(args[4]);
    var name = ProjectionName.of(args[5]);
    var lease = Duration.ofMillis(Long.parseLong(args[6]));

    var started = new CountDownLatch(1);
    var running = new Running[1];
    Consumer<Integer> stick =
        first -> {
          if (first == CRASH_EVENT) {
            awaitUninterruptibly(started);
            System.out.println(STUCK + " " + running[0].state().get());
            awaitUninterruptibly(new CountDownLatch(1));
          }
        };
    Consumer<Integer> pass = _ -> {};
    var projection =
        new JournalProjection(
            name,
            "child",
            crashPoint == CrashPoint.BEFORE_COMMIT ? stick : pass,
            crashPoint == CrashPoint.AFTER_COMMIT ? stick : pass);
    running[0] = start(path, ds, projection, new LeaseBasedLeadership(ds, lease));
    started.countDown();
    if (path == RunnerPath.LIVE) {
      while (!ProjectionState.LIVE.name().equals(running[0].state().get())) {
        Thread.sleep(10);
      }
      System.out.println(LIVE);
    }
    new CountDownLatch(1).await();
  }

  private static void awaitUninterruptibly(CountDownLatch latch) {
    while (true) {
      try {
        latch.await();
        return;
      } catch (InterruptedException _) {
        // The process leaves this point only by being killed.
      }
    }
  }

  private static void endWithTheParent() {
    try {
      while (System.in.read() != -1) {
        // The parent writes nothing; the end of the stream is the signal.
      }
    } catch (IOException _) {
      // A broken pipe says the same.
    }
    Runtime.getRuntime().halt(ORPHANED);
  }
}
