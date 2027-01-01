package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.subscription.SubscriptionLeadership.Lease;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.SubscriptionLease;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * An answer of the database that arrives late decides nothing about a lease that somebody has taken
 * since, and a resign ends no lease that was taken after it.
 *
 * <p>{@link Delay} holds one call of the first instance at a chosen point, so the order of the
 * events is the test's and not a matter of timing.
 */
@Testcontainers
@Timeout(60)
class LeaseOwnershipIT {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_lease_ownership");

  private static final Duration HOUR = Duration.ofHours(1);
  private static final SubscriptionName NAME = SubscriptionName.of("saga:owned");
  private static final String ACQUIRE = "INSERT INTO subscription_leases";
  private static final String RENEW = "SET lease_until = clock_timestamp() + (";

  static PGSimpleDataSource dataSource;

  private final List<LeaseBasedLeadership> managed = new ArrayList<>();
  private final Delay delay = new Delay();
  private final Delay secondDelay = new Delay();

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
    try (var conn = dataSource.getConnection();
        var statement = conn.createStatement()) {
      statement.execute("DELETE FROM subscription_leases");
    }
  }

  @AfterEach
  void closeAll() {
    delay.goOn.countDown();
    secondDelay.goOn.countDown();
    managed.forEach(LeaseBasedLeadership::close);
  }

  /** Holds the one call it is armed for until the test lets it go on. */
  private static final class Delay {
    private static final String THE_CONNECTION = "the connection";

    private final AtomicReference<String> armed = new AtomicReference<>();
    private final CountDownLatch reached = new CountDownLatch(1);
    private final CountDownLatch goOn = new CountDownLatch(1);

    /** The answer of the next statement with {@code sql} in it: it has committed by then. */
    void theAnswerOf(String sql) {
      armed.set(sql);
    }

    void theNextConnection() {
      armed.set(THE_CONNECTION);
    }

    void awaitReached() throws InterruptedException {
      assertThat(reached.await(20, TimeUnit.SECONDS)).as("the delayed call").isTrue();
    }

    private void at(String point) throws SQLException {
      String wanted = armed.get();
      if (wanted == null || !point.contains(wanted) || !armed.compareAndSet(wanted, null)) {
        return;
      }
      reached.countDown();
      try {
        if (!goOn.await(40, TimeUnit.SECONDS)) {
          throw new AssertionError("the test never let the call go on");
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new SQLException("interrupted", e);
      }
    }

    DataSource over(DataSource target) {
      return proxy(
          DataSource.class,
          target,
          (method, call) -> {
            if (!method.equals("getConnection")) {
              return call.run();
            }
            at(THE_CONNECTION);
            return connection((Connection) call.run());
          });
    }

    private Connection connection(Connection target) {
      return proxy(
          Connection.class,
          target,
          (method, call) -> {
            Object result = call.run();
            return method.equals("prepareStatement")
                ? statement((PreparedStatement) result)
                : result;
          });
    }

    private PreparedStatement statement(PreparedStatement target) {
      String sql = target.toString().replaceAll("\\s+", " ");
      return proxy(
          PreparedStatement.class,
          target,
          (method, call) -> {
            Object result = call.run();
            if (method.equals("executeQuery")) {
              at(sql);
            }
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

  private LeaseBasedLeadership delayed(Duration ttl, LongSupplier clock) {
    return managed(new LeaseBasedLeadership(delay.over(dataSource), ttl, clock));
  }

  /** Two calls of one instance can be held, each at a point of its own. */
  private LeaseBasedLeadership delayedTwice(Duration ttl, LongSupplier clock) {
    return managed(new LeaseBasedLeadership(delay.over(secondDelay.over(dataSource)), ttl, clock));
  }

  private LeaseBasedLeadership other(Duration ttl) {
    return managed(new LeaseBasedLeadership(dataSource, ttl));
  }

  private LeaseBasedLeadership managed(LeaseBasedLeadership leadership) {
    managed.add(leadership);
    return leadership;
  }

  private static <T> CompletableFuture<T> onAnotherThread(Supplier<T> call) {
    return CompletableFuture.supplyAsync(call, Thread::startVirtualThread);
  }

  private static CompletableFuture<Void> onAnotherThread(Runnable call) {
    return CompletableFuture.runAsync(call, Thread::startVirtualThread);
  }

  private static <T> T answerOf(CompletableFuture<T> call) throws Exception {
    return call.get(20, TimeUnit.SECONDS);
  }

  private static Optional<Lease> epoch(long epoch) {
    return Optional.of(new Lease(epoch));
  }

  private static boolean isLiveInTheDatabase() throws SQLException {
    try (var conn = dataSource.getConnection();
        var statement = conn.createStatement();
        ResultSet row =
            statement.executeQuery(
                "SELECT 1 FROM subscription_leases WHERE lease_until > clock_timestamp()")) {
      return row.next();
    }
  }

  // --- an answer that arrives late ---

  /** On the real clocks: the lease runs out in the database while its grant is on the way. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void aGrantThatArrivesAfterItsLeaseHasRunOutLeadsNowhere(boolean takenByTheSameInstance)
      throws Exception {
    Duration ttl = Duration.ofSeconds(2);
    var first = delayed(ttl, System::nanoTime);
    var second = other(ttl);
    delay.theAnswerOf(ACQUIRE);
    long asked = System.nanoTime();
    var late = onAnotherThread(() -> first.tryAcquire(NAME));
    delay.awaitReached();
    while (isLiveInTheDatabase() || System.nanoTime() - asked <= ttl.toNanos()) {
      Thread.sleep(20);
    }
    var successor = takenByTheSameInstance ? first : second;
    assertThat(successor.tryAcquire(NAME)).isEqualTo(epoch(2));

    delay.goOn.countDown();

    var held = takenByTheSameInstance ? epoch(2) : Optional.<Lease>empty();
    assertThat(answerOf(late)).isEqualTo(held);
    assertThat(first.current(NAME)).isEqualTo(held);
    assertThat(successor.current(NAME)).isEqualTo(epoch(2));
    assertThat(isLiveInTheDatabase()).as("the lease of the successor").isTrue();
  }

  /** The database may still count the lease as live, with nobody to lead under it. */
  @Test
  void aGrantThatArrivesTooLateIsGivenBack() throws Exception {
    var clock = new AtomicLong();
    var first = delayed(HOUR, clock::get);
    delay.theAnswerOf(ACQUIRE);
    var late = onAnotherThread(() -> first.tryAcquire(NAME));
    delay.awaitReached();
    clock.addAndGet(HOUR.toNanos() + 1);

    delay.goOn.countDown();

    assertThat(answerOf(late)).isEmpty();
    assertThat(first.current(NAME)).isEmpty();
    assertThat(other(HOUR).tryAcquire(NAME)).as("without the TTL").isEqualTo(epoch(2));
  }

  @Test
  void aRenewWhoseAnswerArrivesTooLateDoesNotExtendTheLease() throws Exception {
    var clock = new AtomicLong();
    var first = delayed(HOUR, clock::get);
    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    delay.theAnswerOf(RENEW);
    var late = onAnotherThread(() -> first.tryAcquire(NAME));
    delay.awaitReached();
    clock.addAndGet(HOUR.toNanos() + 1);

    delay.goOn.countDown();

    assertThat(answerOf(late)).isEmpty();
    assertThat(first.current(NAME)).isEmpty();
    assertThat(other(HOUR).tryAcquire(NAME)).as("without the TTL").isEqualTo(epoch(2));
  }

  /** The heartbeat of a lease of three seconds renews every second; the clock is the test's. */
  @Test
  void aHeartbeatWhoseAnswerArrivesTooLateDoesNotExtendTheLease() throws Exception {
    Duration ttl = Duration.ofSeconds(3);
    var clock = new AtomicLong();
    var first = delayed(ttl, clock::get);
    delay.theAnswerOf(RENEW);
    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    delay.awaitReached();
    clock.addAndGet(ttl.toNanos() + 1);

    delay.goOn.countDown();

    var second = other(HOUR);
    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (second.tryAcquire(NAME).isEmpty() && System.nanoTime() < deadline) {
      assertThat(first.current(NAME)).isEmpty();
      Thread.sleep(20);
    }
    assertThat(second.current(NAME)).isEqualTo(epoch(2));
    assertThat(first.current(NAME)).isEmpty();
  }

  /** The time a lease lasts here counts from the request, as it cannot count from later there. */
  @Test
  void theTimeOfALeaseCountsFromTheRequest() throws Exception {
    var clock = new AtomicLong();
    var first = delayed(HOUR, clock::get);
    delay.theAnswerOf(ACQUIRE);
    var slow = onAnotherThread(() -> first.tryAcquire(NAME));
    delay.awaitReached();
    clock.addAndGet(HOUR.toNanos() / 2);
    delay.goOn.countDown();
    assertThat(answerOf(slow)).isEqualTo(epoch(1));

    clock.addAndGet(HOUR.toNanos() / 2);
    assertThat(first.current(NAME)).isEqualTo(epoch(1));
    clock.incrementAndGet();
    assertThat(first.current(NAME)).isEmpty();
  }

  // --- two renews of one lease ---

  /** On the real clocks: the heartbeat's renew is answered late, beside a renew of the caller. */
  @Test
  void aLateHeartbeatDoesNotEndTheLeaseAnotherRenewHasExtended() throws Exception {
    Duration ttl = Duration.ofSeconds(6);
    var first = delayedTwice(ttl, System::nanoTime);
    var second = other(HOUR);
    delay.theAnswerOf(RENEW);
    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    delay.awaitReached();
    long renewed = System.nanoTime();
    Thread.sleep(ttl.toMillis() / 2);
    secondDelay.theAnswerOf(RENEW);
    var live = onAnotherThread(() -> first.tryAcquire(NAME));
    secondDelay.awaitReached();
    while (System.nanoTime() - renewed <= ttl.toNanos()) {
      Thread.sleep(20);
    }

    delay.goOn.countDown();
    Thread.sleep(300); // the heartbeat drops the entry, and must send nothing that ends the lease

    assertThat(isLiveInTheDatabase()).isTrue();
    assertThat(second.tryAcquire(NAME)).isEmpty();
    secondDelay.goOn.countDown();
    assertThat(answerOf(live)).isEqualTo(epoch(1));
    assertThat(first.current(NAME)).isEqualTo(epoch(1));
    assertThat(second.tryAcquire(NAME)).isEmpty();
  }

  @Test
  void aLateRenewLeavesTheLeaseToTheOneSentAfterIt() throws Exception {
    var clock = new AtomicLong();
    var first = delayedTwice(HOUR, clock::get);
    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    var early = renewHeldBy(delay, first);
    clock.addAndGet(HOUR.toNanos() / 2);
    var later = renewHeldBy(secondDelay, first);
    clock.addAndGet(HOUR.toNanos() / 2 + 1);

    delay.goOn.countDown();
    assertThat(answerOf(early)).isEmpty();
    assertThat(other(HOUR).tryAcquire(NAME)).as("beside the later renew").isEmpty();

    secondDelay.goOn.countDown();
    assertThat(answerOf(later)).isEqualTo(epoch(1));
    assertThat(first.current(NAME)).isEqualTo(epoch(1));
    assertThat(isLiveInTheDatabase()).isTrue();
  }

  /** The answer of the later renew is here first. */
  @Test
  void aLateRenewLeavesTheLeaseToTheOneThatHoldsIt() throws Exception {
    var clock = new AtomicLong();
    var first = delayedTwice(HOUR, clock::get);
    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    var early = renewHeldBy(delay, first);
    clock.addAndGet(HOUR.toNanos() / 2);
    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    clock.addAndGet(HOUR.toNanos() / 2 + 1);

    delay.goOn.countDown();

    assertThat(answerOf(early)).isEqualTo(epoch(1));
    assertThat(first.current(NAME)).isEqualTo(epoch(1));
    assertThat(other(HOUR).tryAcquire(NAME)).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theLastOfTwoLateRenewsGivesTheLeaseBack(boolean theEarlierOneIsFirst) throws Exception {
    var clock = new AtomicLong();
    var first = delayedTwice(HOUR, clock::get);
    var second = other(HOUR);
    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    var early = renewHeldBy(delay, first);
    var later = renewHeldBy(secondDelay, first);
    clock.addAndGet(HOUR.toNanos() + 1);

    (theEarlierOneIsFirst ? delay : secondDelay).goOn.countDown();
    assertThat(answerOf(theEarlierOneIsFirst ? early : later)).isEmpty();
    assertThat(second.tryAcquire(NAME)).isEmpty();

    (theEarlierOneIsFirst ? secondDelay : delay).goOn.countDown();
    assertThat(answerOf(theEarlierOneIsFirst ? later : early)).isEmpty();
    assertThat(first.current(NAME)).isEmpty();
    assertThat(second.tryAcquire(NAME)).as("without the TTL").isEqualTo(epoch(2));
    assertThat(first.current(NAME)).isEmpty();
  }

  @Test
  void twoRenewsThatAResignHasOvertakenLeadNowhere() throws Exception {
    var first = delayedTwice(HOUR, System::nanoTime);
    var second = other(HOUR);
    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    var early = renewHeldBy(delay, first);
    var later = renewHeldBy(secondDelay, first);
    onAnotherThread(() -> first.resign(NAME));
    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    while (second.tryAcquire(NAME).isEmpty() && System.nanoTime() < deadline) {
      Thread.sleep(20);
    }
    assertThat(second.current(NAME)).isEqualTo(epoch(2));

    delay.goOn.countDown();
    secondDelay.goOn.countDown();

    assertThat(answerOf(early)).isEmpty();
    assertThat(answerOf(later)).isEmpty();
    assertThat(first.current(NAME)).isEmpty();
    assertThat(isLiveInTheDatabase()).as("the lease of the successor").isTrue();
  }

  /** A renew may wait for the row while a later one of the same lease passes it. */
  @Test
  void aRenewThatWaitedForTheRowTakesNoTimeFromTheLease() throws Exception {
    var first = other(HOUR);
    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    try (var later = dataSource.getConnection();
        var statement = later.createStatement();
        var waiting = dataSource.getConnection()) {
      later.setAutoCommit(false);
      statement.execute("UPDATE subscription_leases SET lease_until = now() + interval '1 hour'");
      var renewed =
          onAnotherThread(
              () -> {
                try {
                  return first.renew(waiting, NAME, 1);
                } catch (SQLException e) {
                  throw new IllegalStateException(e);
                }
              });
      awaitAWaitForTheRow();
      statement.execute(
          "UPDATE subscription_leases SET lease_until = clock_timestamp() + interval '1 hour'");
      String extendedTo;
      try (ResultSet row = statement.executeQuery("SELECT lease_until FROM subscription_leases")) {
        assertThat(row.next()).isTrue();
        extendedTo = row.getString(1);
      }
      later.commit();
      assertThat(answerOf(renewed)).contains(1L);
      try (ResultSet row =
          statement.executeQuery(
              "SELECT 1 FROM subscription_leases WHERE lease_until >= '" + extendedTo + "'")) {
        assertThat(row.next()).isTrue();
      }
    }
  }

  private static void awaitAWaitForTheRow() throws Exception {
    long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
    try (var conn = dataSource.getConnection();
        var statement = conn.createStatement()) {
      while (System.nanoTime() < deadline) {
        try (ResultSet row =
            statement.executeQuery(
                "SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock'"
                    + " AND query LIKE '%subscription_leases%'")) {
          if (row.next()) {
            return;
          }
        }
        Thread.sleep(20);
      }
    }
    throw new AssertionError("the renew never waited for the row");
  }

  private static CompletableFuture<Optional<Lease>> renewHeldBy(
      Delay delay, LeaseBasedLeadership leadership) throws InterruptedException {
    delay.theAnswerOf(RENEW);
    var answer = onAnotherThread(() -> leadership.tryAcquire(NAME));
    delay.awaitReached();
    return answer;
  }

  // --- a resign beside an acquire ---

  @Test
  void aGrantThatAResignHasOvertakenLeadsNowhere() throws Exception {
    var first = delayed(HOUR, System::nanoTime);
    delay.theAnswerOf(ACQUIRE);
    var late = onAnotherThread(() -> first.tryAcquire(NAME));
    delay.awaitReached();
    first.resign(NAME);

    delay.goOn.countDown();

    assertThat(answerOf(late)).isEmpty();
    assertThat(first.current(NAME)).isEmpty();
    assertThat(other(HOUR).tryAcquire(NAME)).isEqualTo(epoch(2));
  }

  /** The resign ends what this instance holds, so nothing is taken under its hands. */
  @Test
  void anAcquireBesideAResignStandsBy() throws Exception {
    var first = delayed(HOUR, System::nanoTime);
    delay.theNextConnection();
    var resign = onAnotherThread(() -> first.resign(NAME));
    delay.awaitReached();
    assertThat(first.tryAcquire(NAME)).isEmpty();

    delay.goOn.countDown();
    answerOf(resign);

    assertThat(first.tryAcquire(NAME)).isEqualTo(epoch(1));
    assertThat(isLiveInTheDatabase()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theCloseOfASubscriptionEndsNoLeaseOfTheNextOne(boolean theFirstHasLed) throws Exception {
    var here = delayed(HOUR, System::nanoTime);
    var there = other(HOUR);
    var lease = SubscriptionLease.of(here, NAME);
    var before = lease.anchor();
    if (theFirstHasLed) {
      assertThat(before.lead(Duration.ZERO)).isTrue();
    }
    delay.theNextConnection();
    var close = onAnotherThread(before::close);
    delay.awaitReached();
    try (var next = lease.anchor()) {
      assertThat(next.lead(Duration.ZERO)).as("while the lease is given back").isFalse();
      assertThat(lease.isLeadingHere()).isFalse();

      delay.goOn.countDown();
      answerOf(close);

      assertThat(next.lead(Duration.ZERO)).isTrue();
      assertThat(there.tryAcquire(NAME)).isEmpty();
      assertThat(next.stillLeads()).isTrue();
      assertThat(here.current(NAME)).isEqualTo(epoch(theFirstHasLed ? 2 : 1));
    }
    assertThat(there.tryAcquire(NAME)).as("the close of the next one gives it back").isPresent();
  }
}
