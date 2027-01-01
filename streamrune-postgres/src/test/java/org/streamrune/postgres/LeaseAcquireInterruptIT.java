package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.subscription.SubscriptionLeadership.Lease;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * An acquire that an interrupt of its caller cuts short leaves no lease behind.
 *
 * <p>A stop interrupts the thread that acquires and then resigns the lease. The statement of the
 * acquire may commit after that resign. {@link Gate} holds the acquire at a chosen point, so each
 * order of the interrupt, the commit and the resign is a case of its own and none is a matter of
 * timing. The leases here live for an hour: one that is free within a test was given back.
 */
@Testcontainers
@Timeout(60)
class LeaseAcquireInterruptIT {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_lease_interrupt");

  private static final Duration HOUR = Duration.ofHours(1);
  private static final SubscriptionName NAME = SubscriptionName.of("interrupted");

  static PGSimpleDataSource dataSource;

  private final List<LeaseBasedLeadership> managed = new ArrayList<>();
  private final List<Gate> gates = new ArrayList<>();

  @BeforeAll
  static void migrate() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    Flyway.configure()
        .dataSource(dataSource)
        .locations("classpath:db/streamrune-migration")
        .table("flyway_schema_history_streamrune")
        .load()
        .migrate();
  }

  @BeforeEach
  void clean() throws Exception {
    sql("DELETE FROM subscription_leases");
  }

  @AfterEach
  void closeAll() {
    gates.forEach(g -> g.open.countDown());
    managed.forEach(LeaseBasedLeadership::close);
  }

  /** Where the gate holds the acquire. */
  enum Point {
    /** The caller has its connection; nothing was sent. */
    BORROWED,
    /** The statement is about to be sent. */
    BEFORE_THE_STATEMENT,
    /** The statement has committed and its answer has not reached the acquire. */
    AFTER_THE_COMMIT
  }

  /**
   * A data source whose first acquire stops at one point until the test opens the gate. A thread
   * that is interrupted there gets the {@link SQLException} the driver throws on a virtual thread.
   * The server does not know of that: a statement on its way to it runs, and commits, when the gate
   * opens.
   */
  private static final class Gate {
    private final Point point;
    private final AtomicBoolean first = new AtomicBoolean(true);
    private final AtomicInteger openConnections = new AtomicInteger();
    private final CountDownLatch reached = new CountDownLatch(1);
    private final CountDownLatch open = new CountDownLatch(1);
    private volatile Thread onTheWire;

    Gate(Point point) {
      this.point = point;
    }

    private void hold(Point here, Call atTheServer) throws SQLException {
      if (here != point || !first.compareAndSet(true, false)) {
        return;
      }
      reached.countDown();
      try {
        open.await();
      } catch (InterruptedException _) {
        if (atTheServer != null) {
          onTheWire =
              Thread.ofPlatform()
                  .start(
                      () -> {
                        try {
                          open.await();
                          atTheServer.run();
                        } catch (Throwable e) {
                          throw new IllegalStateException(e);
                        }
                      });
        }
        Thread.currentThread().interrupt();
        throw new SQLException("Closed by interrupt", "08006");
      }
    }

    DataSource over(DataSource target) {
      return proxy(
          DataSource.class,
          target,
          (method, call) -> {
            Object result = call.run();
            if (!method.equals("getConnection")) {
              return result;
            }
            openConnections.incrementAndGet();
            hold(Point.BORROWED, null);
            return connection((Connection) result);
          });
    }

    private Connection connection(Connection target) {
      return proxy(
          Connection.class,
          target,
          (method, call) -> {
            if (method.equals("close")) {
              openConnections.decrementAndGet();
              if (onTheWire != null) {
                return null; // the server ends the session after the statement
              }
            }
            Object result = call.run();
            return method.equals("prepareStatement")
                ? statement((PreparedStatement) result)
                : result;
          });
    }

    private PreparedStatement statement(PreparedStatement target) {
      boolean acquire = target.toString().contains("INSERT INTO subscription_leases");
      return proxy(
          PreparedStatement.class,
          target,
          (method, call) -> {
            if (method.equals("close") && onTheWire != null) {
              return null;
            }
            if (!acquire || !method.equals("executeQuery")) {
              return call.run();
            }
            hold(Point.BEFORE_THE_STATEMENT, call);
            Object result = call.run();
            hold(Point.AFTER_THE_COMMIT, null);
            return result;
          });
    }

    private interface Call {
      Object run() throws Throwable;
    }

    private interface Around {
      Object invoke(String method, Call call) throws Throwable;
    }

    private static <T> T proxy(Class<T> type, T target, Around around) {
      return type.cast(
          Proxy.newProxyInstance(
              type.getClassLoader(),
              new Class<?>[] {type},
              (_, method, args) ->
                  around.invoke(
                      method.getName(),
                      () -> {
                        try {
                          return method.invoke(target, args);
                        } catch (InvocationTargetException e) {
                          throw e.getCause();
                        }
                      })));
    }
  }

  private Gate gate(Point point) {
    var gate = new Gate(point);
    gates.add(gate);
    return gate;
  }

  private LeaseBasedLeadership leadership(DataSource source) {
    var leadership = new LeaseBasedLeadership(source, HOUR);
    managed.add(leadership);
    return leadership;
  }

  /** A caller of {@code tryAcquire} on a thread of its own, as a loop of the runtime is one. */
  private static final class Caller {
    private final AtomicReference<Optional<Lease>> answer = new AtomicReference<>();
    private final AtomicBoolean interrupted = new AtomicBoolean();
    private final Thread thread;

    Caller(LeaseBasedLeadership leadership) {
      thread =
          Thread.ofVirtual()
              .start(
                  () -> {
                    answer.set(leadership.tryAcquire(NAME));
                    interrupted.set(Thread.currentThread().isInterrupted());
                  });
    }

    /** Interrupts the caller and waits for its return. */
    void stop() throws InterruptedException {
      thread.interrupt();
      assertThat(thread.join(Duration.ofSeconds(20))).as("the caller returns").isTrue();
    }
  }

  private static void sql(String statement) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute(statement);
    }
  }

  private static String row() throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement();
        var rs =
            stmt.executeQuery(
                "SELECT epoch || (CASE WHEN lease_until > clock_timestamp() THEN ' live' ELSE"
                    + " ' free' END) FROM subscription_leases WHERE consumer_name = 'interrupted'")) {
      return rs.next() ? rs.getString(1) : "none";
    }
  }

  private static void awaitRow(String expected) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (!row().equals(expected) && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    assertThat(row()).isEqualTo(expected);
  }

  private static void awaitNoConnection(Gate gate) throws Exception {
    if (gate.onTheWire != null) {
      gate.onTheWire.join();
    }
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (gate.openConnections.get() != 0 && System.nanoTime() < deadline) {
      Thread.sleep(5);
    }
    assertThat(gate.openConnections).as("connections not given back").hasValue(0);
  }

  @ParameterizedTest
  @EnumSource(
      value = Point.class,
      names = {"BEFORE_THE_STATEMENT", "AFTER_THE_COMMIT"})
  void anAcquireThatCommitsAfterTheResignGivesItsLeaseBack(Point point) throws Exception {
    var gate = gate(point);
    var stopped = leadership(gate.over(dataSource));
    var caller = new Caller(stopped);
    gate.reached.await();

    caller.stop();
    assertThat(caller.answer.get()).isEmpty();
    assertThat(caller.interrupted).as("the interrupt is the caller's").isTrue();
    stopped.resign(NAME); // the statement is held back: the resign cannot wait for its end
    gate.open.countDown();

    awaitNoConnection(gate);
    assertThat(row()).isEqualTo("1 free");
    assertThat(stopped.current(NAME)).isEmpty();
    assertThat(leadership(dataSource).tryAcquire(NAME)).contains(new Lease(2));
  }

  /** The server holds the statement: the acquire waits for a row another session has locked. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anAcquireTheServerStillRunsGivesItsLeaseBack(boolean autoCommit) throws Exception {
    sql("INSERT INTO subscription_leases VALUES ('interrupted', 'gone', 7, now() - interval '1s')");
    DataSource source =
        Gate.proxy(
            DataSource.class,
            dataSource,
            (method, call) -> {
              Object result = call.run();
              if (method.equals("getConnection")) {
                ((Connection) result).setAutoCommit(autoCommit);
              }
              return result;
            });
    var stopped = leadership(source);
    try (var locker = dataSource.getConnection()) {
      locker.setAutoCommit(false);
      try (var stmt = locker.createStatement()) {
        stmt.execute("SELECT 1 FROM subscription_leases FOR UPDATE");
      }
      var caller = new Caller(stopped);
      awaitAcquireQueued();
      caller.stop();
      assertThat(caller.answer.get()).isEmpty();
      locker.commit();
    }
    stopped.resign(NAME);

    assertThat(row()).as("free as soon as the resign returned").isEqualTo("8 free");
  }

  /**
   * The order that leaves a lease behind, on the real driver and server: the acquire waits for
   * another session's uncommitted row of the name, so the expire of the resign sees no row and
   * returns; then that session rolls back and the acquire commits.
   */
  @Test
  void anAcquireThatCommitsBehindTheResignOnTheServerGivesItsLeaseBack() throws Exception {
    var stopped = leadership(dataSource);
    try (var locker = dataSource.getConnection()) {
      locker.setAutoCommit(false);
      try (var stmt = locker.createStatement()) {
        stmt.execute("INSERT INTO subscription_leases VALUES ('interrupted', 'x', 1, now())");
      }
      var caller = new Caller(stopped);
      awaitAcquireQueued();
      caller.stop();
      stopped.resign(NAME);
      assertThat(row()).as("the acquire has not committed").isEqualTo("none");
      locker.rollback();
    }

    awaitRow("1 free");
    assertThat(leadership(dataSource).tryAcquire(NAME)).contains(new Lease(2));
  }

  private static void awaitAcquireQueued() throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (System.nanoTime() < deadline) {
      try (var conn = dataSource.getConnection();
          var stmt = conn.createStatement();
          var rs =
              stmt.executeQuery(
                  "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
                      + " AND query LIKE 'INSERT INTO subscription_leases%'")) {
        if (rs.next()) {
          return;
        }
      }
      Thread.sleep(5);
    }
    throw new AssertionError("the acquire did not queue behind the row lock");
  }

  @Test
  void theResignWaitsForTheEndOfAnAcquireInFlight() throws Exception {
    var gate = gate(Point.AFTER_THE_COMMIT);
    var stopped = leadership(gate.over(dataSource));
    var caller = new Caller(stopped);
    gate.reached.await();
    caller.stop();

    var resigner = Thread.ofPlatform().start(() -> stopped.resign(NAME));
    awaitRow("1 free"); // the expire of the resign, with the acquire still in flight
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (resigner.isAlive()
        && resigner.getState() != Thread.State.TIMED_WAITING
        && System.nanoTime() < deadline) {
      Thread.onSpinWait();
    }
    assertThat(resigner.getState()).isEqualTo(Thread.State.TIMED_WAITING);
    gate.open.countDown();
    resigner.join();

    assertThat(gate.openConnections).as("the acquire has ended").hasValue(0);
  }

  /** The connection of an acquire whose caller has left fails with an Error when it is closed. */
  @Test
  void anErrorAtTheEndOfAnAbandonedAcquireDelaysNoLaterResign() throws Exception {
    var gate = gate(Point.AFTER_THE_COMMIT);
    DataSource gated = gate.over(dataSource);
    var first = new AtomicBoolean(true);
    var stopped =
        leadership(
            Gate.proxy(
                DataSource.class,
                gated,
                (method, call) -> {
                  Object result = call.run();
                  return method.equals("getConnection") && first.compareAndSet(true, false)
                      ? failingToClose((Connection) result)
                      : result;
                }));
    var caller = new Caller(stopped);
    gate.reached.await();
    caller.stop();
    gate.open.countDown();
    awaitNoConnection(gate);

    var fastest = Duration.ofDays(1);
    for (int i = 0; i < 3; i++) { // one slow resign is the computer's, three are the acquire's
      long start = System.nanoTime();
      stopped.resign(NAME);
      var took = Duration.ofNanos(System.nanoTime() - start);
      fastest = took.compareTo(fastest) < 0 ? took : fastest;
    }

    assertThat(fastest).isLessThan(LeaseBasedLeadership.ACQUIRE_END_WAIT);
    assertThat(row()).isEqualTo("1 free");
  }

  private static Connection failingToClose(Connection target) {
    return Gate.proxy(
        Connection.class,
        target,
        (method, call) -> {
          Object result = call.run();
          if (method.equals("close")) {
            throw new AssertionError("the pool is broken");
          }
          return result;
        });
  }

  /** A resign that cannot reach the database returns without the wait for the acquire. */
  @Test
  void aResignOnADeadDatabaseDoesNotWaitForTheAcquire() throws Exception {
    var gate = gate(Point.BEFORE_THE_STATEMENT);
    var faulting = new FaultInjectingDataSource(gate.over(dataSource)).failAfter(1);
    var stopped = leadership(faulting);
    var caller = new Caller(stopped);
    gate.reached.await();
    caller.stop();

    var resigner = Thread.ofPlatform().unstarted(() -> stopped.resign(NAME));
    long start = System.nanoTime();
    resigner.start();
    resigner.join();
    assertThat(Duration.ofNanos(System.nanoTime() - start))
        .isLessThan(LeaseBasedLeadership.ACQUIRE_END_WAIT);
    gate.open.countDown();
    awaitNoConnection(gate);
    assertThat(row()).isEqualTo("1 free");
  }

  @ParameterizedTest
  @EnumSource(
      value = Point.class,
      names = {"BEFORE_THE_STATEMENT", "AFTER_THE_COMMIT"})
  void aLeaseAnotherInstanceHasTakenSinceStaysWithIt(Point point) throws Exception {
    var gate = gate(point);
    var stopped = leadership(gate.over(dataSource));
    var caller = new Caller(stopped);
    gate.reached.await();
    caller.stop();
    stopped.resign(NAME);
    var other = leadership(dataSource);
    Lease taken = other.tryAcquire(NAME).orElseThrow();

    gate.open.countDown();
    awaitNoConnection(gate);

    assertThat(row()).isEqualTo(taken.epoch() + " live");
    assertThat(other.current(NAME)).contains(taken);
    assertThat(other.tryAcquire(NAME)).contains(taken);
    assertThat(stopped.current(NAME)).isEmpty();
  }

  @Test
  void aNewerEpochOfTheSameInstanceStaysWithIt() throws Exception {
    var gate = gate(Point.AFTER_THE_COMMIT);
    var instance = leadership(gate.over(dataSource));
    var caller = new Caller(instance);
    gate.reached.await();
    caller.stop();
    instance.resign(NAME);
    Lease newer = instance.tryAcquire(NAME).orElseThrow();
    assertThat(newer).isEqualTo(new Lease(2));

    gate.open.countDown();
    awaitNoConnection(gate);

    assertThat(row()).isEqualTo("2 live");
    assertThat(instance.current(NAME)).contains(newer);
  }

  /** The lease was held before: the cut call confirmed it and must not end it. */
  @Test
  void anInterruptedReacquireKeepsTheLeaseTheInstanceHolds() throws Exception {
    var gate = gate(Point.AFTER_THE_COMMIT);
    gate.first.set(false);
    var instance = leadership(gate.over(dataSource));
    Lease held = instance.tryAcquire(NAME).orElseThrow();
    gate.first.set(true);
    var caller = new Caller(instance);
    gate.reached.await();
    caller.stop();
    gate.open.countDown();
    awaitNoConnection(gate);

    assertThat(row()).isEqualTo("1 live");
    assertThat(instance.current(NAME)).contains(held);
  }

  /** The held lease has run out and the cut call took it at a new epoch: neither is left. */
  @Test
  void anInterruptedTakeoverOfTheOwnExpiredLeaseLeavesNone() throws Exception {
    var gate = gate(Point.AFTER_THE_COMMIT);
    gate.first.set(false);
    var instance = leadership(gate.over(dataSource));
    instance.tryAcquire(NAME).orElseThrow();
    sql("UPDATE subscription_leases SET lease_until = now() - interval '1 second'");
    gate.first.set(true);
    var caller = new Caller(instance);
    gate.reached.await();
    caller.stop();
    gate.open.countDown();
    awaitNoConnection(gate);

    assertThat(row()).isEqualTo("2 free");
    assertThat(instance.current(NAME)).as("the epoch before it has ended too").isEmpty();
  }

  @Test
  void anInterruptBeforeTheStatementSendsNothing() throws Exception {
    var gate = gate(Point.BORROWED);
    var stopped = leadership(gate.over(dataSource));
    var caller = new Caller(stopped);
    gate.reached.await();
    caller.stop();

    assertThat(caller.answer.get()).isEmpty();
    assertThat(caller.interrupted).isTrue();
    assertThat(row()).isEqualTo("none");
  }

  /** The connection dies under the acquire its caller has left: nothing was granted. */
  @Test
  void anAcquireWhoseConnectionDiesAfterTheStopLeavesNoLease() throws Exception {
    sql("INSERT INTO subscription_leases VALUES ('interrupted', 'gone', 7, now() - interval '1s')");
    var gate = gate(Point.BORROWED);
    gate.first.set(false);
    var stopped = leadership(gate.over(dataSource));
    try (var locker = dataSource.getConnection()) {
      locker.setAutoCommit(false);
      try (var stmt = locker.createStatement()) {
        stmt.execute("SELECT 1 FROM subscription_leases FOR UPDATE");
      }
      var caller = new Caller(stopped);
      awaitAcquireQueued();
      caller.stop();
      sql(
          "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
              + " AND query LIKE 'INSERT INTO subscription_leases%'");
      awaitNoConnection(gate);
      locker.commit();
    }

    assertThat(row()).isEqualTo("7 free");
    assertThat(stopped.current(NAME)).isEmpty();
  }

  /** The answer of a granted acquire is lost: the lease is not renewed and ends at its TTL. */
  @Test
  void aGrantWhoseAnswerIsLostEndsAtItsTtl() throws Exception {
    var gate = gate(Point.AFTER_THE_COMMIT);
    var ttl = Duration.ofMillis(1500);
    var stopped =
        new LeaseBasedLeadership(
            Gate.proxy(
                DataSource.class,
                gate.over(dataSource),
                (method, call) ->
                    method.equals("getConnection")
                        ? losingAnswers((Connection) call.run())
                        : call.run()),
            ttl);
    managed.add(stopped);
    var caller = new Caller(stopped);
    gate.reached.await();
    caller.stop();
    gate.open.countDown();
    awaitNoConnection(gate);

    assertThat(stopped.current(NAME)).isEmpty();
    awaitRow("1 free");
  }

  private static Connection losingAnswers(Connection target) {
    return Gate.proxy(
        Connection.class,
        target,
        (method, call) -> {
          Object result = call.run();
          return method.equals("prepareStatement")
              ? Gate.proxy(
                  PreparedStatement.class,
                  (PreparedStatement) result,
                  (name, statement) -> {
                    Object answer = statement.run();
                    if (name.equals("executeQuery")) {
                      throw new SQLException("the connection was lost", "08006");
                    }
                    return answer;
                  })
              : result;
        });
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anErrorOfAnAcquireReachesItsCaller(boolean virtual) throws Exception {
    var broken =
        leadership(
            Gate.proxy(
                DataSource.class,
                dataSource,
                (method, call) ->
                    method.equals("getConnection")
                        ? Gate.proxy(
                            Connection.class,
                            (Connection) call.run(),
                            (name, connection) -> {
                              if (name.equals("prepareStatement")) {
                                throw new StackOverflowError("injected");
                              }
                              return connection.run();
                            })
                        : call.run()));
    var thrown = new AtomicReference<Throwable>();
    var builder = virtual ? Thread.ofVirtual() : Thread.ofPlatform();
    builder
        .uncaughtExceptionHandler((_, e) -> thrown.set(e))
        .start(() -> broken.tryAcquire(NAME))
        .join();

    assertThat(thrown.get()).isInstanceOf(StackOverflowError.class);
  }

  /**
   * Interrupts at random moments on the real driver, followed by the resign of a stop: every lease
   * is free when the resign has returned. The acquires wait on nothing of the test's.
   */
  @Test
  void noInterruptedAcquireLeavesALeaseBehind() throws Exception {
    var stopped = leadership(dataSource);
    var random = new java.util.Random(7);
    for (int i = 0; i < 300; i++) {
      var caller = new Caller(stopped);
      java.util.concurrent.locks.LockSupport.parkNanos(random.nextInt(8_000_000));
      caller.stop();
      stopped.resign(NAME);
      assertThat(row()).as("round %d", i).doesNotContain("live");
    }
  }

  /**
   * Two instances contend for one lease under random interrupts: never do both lead, and none is
   * left. As in the loops of the runtime, a stop does not interrupt the resign. Every tenth round
   * goes without an interrupt: a machine on which every acquire takes longer than the wait for the
   * interrupt has leaders too.
   */
  @Test
  void twoInstancesUnderInterruptsNeverLeadTogether() throws Exception {
    var leaders = new AtomicInteger();
    var together = new AtomicInteger();
    var led = new AtomicInteger();
    var contenders = new ArrayList<Thread>();
    for (int n = 0; n < 2; n++) {
      var instance = leadership(dataSource);
      var random = new java.util.Random(n);
      contenders.add(
          Thread.ofPlatform()
              .start(
                  () -> {
                    for (int i = 0; i < 200; i++) {
                      boolean stopped = i % 10 != 0;
                      var resigning = new AtomicBoolean();
                      var loop =
                          Thread.ofVirtual()
                              .start(
                                  () -> {
                                    if (instance.tryAcquire(NAME).isPresent()) {
                                      led.incrementAndGet();
                                      if (leaders.incrementAndGet() > 1) {
                                        together.incrementAndGet();
                                      }
                                      java.util.concurrent.locks.LockSupport.parkNanos(500_000);
                                      leaders.decrementAndGet();
                                    }
                                    synchronized (resigning) {
                                      resigning.set(true);
                                      Thread.interrupted();
                                    }
                                    instance.resign(NAME);
                                  });
                      java.util.concurrent.locks.LockSupport.parkNanos(random.nextInt(8_000_000));
                      synchronized (resigning) {
                        if (stopped && !resigning.get()) {
                          loop.interrupt();
                        }
                      }
                      joinUninterruptibly(loop);
                    }
                  }));
    }
    contenders.forEach(LeaseAcquireInterruptIT::joinUninterruptibly);

    assertThat(led).hasPositiveValue();
    assertThat(together).hasValue(0);
    assertThat(row()).doesNotContain("live");
  }

  private static void joinUninterruptibly(Thread thread) {
    try {
      thread.join();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }
}
