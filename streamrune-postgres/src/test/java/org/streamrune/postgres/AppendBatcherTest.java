package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import java.io.IOException;
import java.io.PrintWriter;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.logging.Logger;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.StoreBusyException;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.saga.SagaForwardFencedException;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrigin;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.postgres.AppendBatcher.Ended;
import org.streamrune.postgres.AppendBatcher.Outcome;
import org.streamrune.postgres.AppendFlight.Claim;
import org.streamrune.postgres.AppendFlight.Input;
import org.streamrune.postgres.AppendPath.Flown;
import org.streamrune.postgres.AppendPath.Refused;
import org.streamrune.postgres.GroupCommitFlight.Decided;
import org.streamrune.postgres.GroupCommitFlight.Decision;
import org.streamrune.postgres.GroupCommitFlight.Sent;
import org.streamrune.runtime.jdbc.EventAppendSupport.EventRow;

/**
 * The batcher of the group-commit append, with a sender that answers as the database would: what it
 * takes, how it retries and splits a batch the server refused, what each caller gets, and how a
 * caller leaves.
 */
@Timeout(30)
class AppendBatcherTest {

  private static final StatementTimeout BOUND = StatementTimeout.of(Duration.ofSeconds(5));
  private static final AppendDeadline NO_DEADLINE = AppendDeadline.start(StatementTimeout.DISABLED);
  private static final String RACE_MESSAGE =
      "ERROR: duplicate key value violates unique constraint \"%s\"";

  private final Connections connections = new Connections();
  private final FakeSender sender = new FakeSender();
  private final CountingMetrics counts = new CountingMetrics();
  private AppendBatcher batcher = new AppendBatcher(connections, BOUND, counts, sender);
  private final GroupCommitPath path = new GroupCommitPath(batcher);

  @AfterEach
  void closeTheBatcher() {
    sender.open();
    batcher.close();
    assertThat(connections.open()).isZero();
  }

  // ---------------------------------------------------------------- taking

  @Test
  void takesWhatQueued_noTimer() throws Exception {
    Input in = plain("a", 0, 2);

    long start = System.nanoTime();
    Outcome outcome = batcher.submit(in, NO_DEADLINE).get(5, TimeUnit.SECONDS);

    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(1));
    assertThat(sender.batches).containsExactly(List.of(in));
    assertThat(outcome).isEqualTo(Outcome.of(new Decided(Decision.STORED, 0), OptionalLong.of(2)));
  }

  @Test
  void theThreadIsANamedPlatformDaemon() {
    Thread thread = batcher.thread();

    assertThat(thread.getName()).matches("streamrune-append-batcher-\\d+");
    assertThat(thread.isDaemon()).isTrue();
    assertThat(thread.isVirtual()).isFalse();
    assertThat(thread.isAlive()).isTrue();
  }

  @Test
  void capsAt128AppendsAnd4096Events() throws Exception {
    awaitAll(whileABatchIsInFlight(() -> submitAll("small-", 200, 1)));
    assertThat(sender.sizes()).containsExactly(1, 128, 72);

    sender.batches.clear();
    awaitAll(whileABatchIsInFlight(() -> submitAll("many-", 50, 100)));
    assertThat(sender.sizes()).containsExactly(1, 40, 10);
    assertThat(sender.events()).containsExactly(1, 4_000, 1_000);

    sender.batches.clear();
    awaitAll(whileABatchIsInFlight(() -> submitAll("exact-", 3, 2_048)));
    assertThat(sender.events()).containsExactly(1, 4_096, 2_048);
  }

  @Test
  void bigAppend_goesAlone() throws Exception {
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(plain("before", 0, 1), NO_DEADLINE),
                    batcher.submit(plain("big", 0, 5_000), NO_DEADLINE),
                    batcher.submit(plain("after", 0, 1), NO_DEADLINE)));
    awaitAll(queued);

    assertThat(sender.events()).containsExactly(1, 1, 5_000, 1);
    assertThat(queued.get(1).get().last()).isEqualTo(OptionalLong.of(5_002));
  }

  /** The same stream with different expected versions: the second goes in the next batch. */
  @Test
  void sameStreamTwice_secondWaitsForTheNextBatch() throws Exception {
    Input first = plain("x", 0, 1);
    Input other = plain("y", 0, 1);
    Input second = plain("x", 1, 1);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(first, NO_DEADLINE),
                    batcher.submit(other, NO_DEADLINE),
                    batcher.submit(second, NO_DEADLINE)));
    awaitAll(queued);

    assertThat(sender.batches.subList(1, 3))
        .containsExactly(List.of(first, other), List.of(second));
    for (Future<Outcome> future : queued) {
      assertThat(future.get().decided().decision()).isEqualTo(Decision.STORED);
    }
    assertThat(sender.heads).containsEntry(first.stream(), 2L);
  }

  /** The same key on two streams: the second is decided after the first committed. */
  @Test
  void sameKeyTwice_secondWaitsAndReplays() throws Exception {
    Input first = keyed("x", "k", 1);
    Input second = keyed("y", "k", 1);
    sender.answer =
        items -> {
          List<Decided> decided = new ArrayList<>();
          for (Input in : items) {
            boolean claimed = in.claim() != null && !sender.claimed.add(in.claim().key());
            decided.add(new Decided(claimed ? Decision.KEY_CLAIMED : Decision.STORED, 0));
          }
          return new Sent(decided, OptionalLong.of(sender.counter.incrementAndGet()));
        };
    AtomicReference<Flown> replayed = new AtomicReference<>();
    AtomicReference<Thread> caller = new AtomicReference<>();
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> {
              Future<Outcome> taken = batcher.submit(first, NO_DEADLINE);
              caller.set(Thread.ofVirtual().start(() -> replayed.set(fly(second, NO_DEADLINE))));
              await().until(() -> batcher.queued() == 2);
              return List.of(taken);
            });
    awaitAll(queued);
    caller.get().join();

    assertThat(sender.batches.subList(1, 3)).containsExactly(List.of(first), List.of(second));
    assertThat(queued.getFirst().get().decided().decision()).isEqualTo(Decision.STORED);
    assertThat(replayed.get()).isEqualTo(new Flown(OptionalLong.empty(), Refused.KEY_CLAIMED));
  }

  @Test
  void aCallerThatLeft_isNotTaken() throws Exception {
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> {
              Future<Outcome> left = batcher.submit(plain("left", 0, 1), NO_DEADLINE);
              Future<Outcome> stays = batcher.submit(plain("stays", 0, 1), NO_DEADLINE);
              assertThat(left.cancel(false)).isTrue();
              assertThat(left.cancel(false)).isFalse();
              return List.of(stays);
            });
    awaitAll(queued);

    assertThat(sender.named()).containsExactly(sender.named().getFirst(), "stays");
  }

  /** No flight starts after an append's deadline: the batcher leaves it to its caller. */
  @Test
  void anExpiredAppend_isNotTaken() throws Exception {
    AppendDeadline expired = AppendDeadline.start(StatementTimeout.of(Duration.ofMillis(1)));
    await().until(expired::expired);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(plain("late", 0, 1), expired),
                    batcher.submit(plain("in-time", 0, 1), NO_DEADLINE)));
    queued.get(1).get(5, TimeUnit.SECONDS);

    assertThat(sender.named().get(1)).isEqualTo("in-time");
    assertThat(queued.getFirst().isDone()).isFalse();
    assertThat(queued.getFirst().cancel(false)).isTrue();
  }

  // ---------------------------------------------------------------- outcomes

  @Test
  void eachAppendGetsItsOwnDecisionAndBlock() throws Exception {
    sender.answer =
        items -> {
          List<Decided> decided = new ArrayList<>();
          long total = 0;
          for (Input in : items) {
            Decision decision = decisionNamed(in.stream().aggregateId().value());
            decided.add(new Decided(decision, decision == Decision.VERSION_CONFLICT ? 7 : 0));
            total += decision == Decision.STORED ? in.rows().size() : 0;
          }
          return new Sent(decided, total == 0 ? OptionalLong.empty() : OptionalLong.of(100));
        };
    SagaOrigin saga = SagaOrigin.dispatchedBy(SagaType.of("t.Saga"), SagaId.of("s"));
    List<Input> items =
        List.of(
            plain("stored", 0, 3),
            keyed("key-busy", "k1", 1),
            keyed("key-claimed", "k2", 1),
            fenced("fence-busy", "k3", saga),
            fenced("not-forward", "k4", saga),
            plain("version-conflict", 0, 1),
            keyed("stored", "k5", 0));
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> items.stream().map(in -> batcher.submit(in, NO_DEADLINE)).toList());
    awaitAll(queued);
    // The last one shares its stream with the first: it goes in the next batch, alone.
    assertThat(sender.sizes()).containsExactly(1, 6, 1);

    assertThat(flown(queued.get(0).get(), items.get(0)))
        .isEqualTo(new Flown(OptionalLong.of(100), null));
    assertThat(flown(queued.get(1).get(), items.get(1)))
        .isEqualTo(new Flown(OptionalLong.empty(), Refused.KEY_BUSY));
    assertThat(flown(queued.get(2).get(), items.get(2)))
        .isEqualTo(new Flown(OptionalLong.empty(), Refused.KEY_CLAIMED));
    assertThat(flown(queued.get(3).get(), items.get(3)))
        .isEqualTo(new Flown(OptionalLong.empty(), Refused.FENCE_BUSY));
    assertThatThrownBy(() -> flown(queued.get(4).get(), items.get(4)))
        .isInstanceOfSatisfying(
            SagaForwardFencedException.class, e -> assertThat(e.sagaId()).isEqualTo(saga.sagaId()));
    assertThatThrownBy(() -> flown(queued.get(5).get(), items.get(5)))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage(
            "Version conflict on stream 'test:version-conflict': expected version 0 but actual"
                + " head is 7");
    assertThat(flown(queued.get(6).get(), items.get(6)))
        .isEqualTo(new Flown(OptionalLong.empty(), null));
  }

  @Test
  void theBlocksOfTheStoredAppendsAreDenseInQueueOrder() throws Exception {
    sender.answer =
        items -> {
          List<Decided> decided = new ArrayList<>();
          for (Input in : items) {
            boolean lost = in.stream().aggregateId().value().startsWith("lost");
            decided.add(new Decided(lost ? Decision.VERSION_CONFLICT : Decision.STORED, 9));
          }
          return new Sent(decided, OptionalLong.of(50));
        };
    List<Input> items =
        List.of(plain("a", 0, 2), plain("lost-1", 0, 5), keyed("b", "kb", 0), plain("c", 0, 3));
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> items.stream().map(in -> batcher.submit(in, NO_DEADLINE)).toList());
    awaitAll(queued);

    assertThat(queued.get(0).get().last()).isEqualTo(OptionalLong.of(47));
    assertThat(queued.get(1).get().last()).isEmpty();
    assertThat(queued.get(2).get().last()).isEmpty();
    assertThat(queued.get(3).get().last()).isEqualTo(OptionalLong.of(50));
  }

  // ---------------------------------------------------------------- metrics

  @Test
  void recordsBatchSizeDeferralsRedecisionsSplitsAndUnknowns() throws Exception {
    // A deferral: the second append of "x" expects another version, so it waits for a later batch;
    // the blocker's batch and the two that follow commit one append each.
    awaitAll(
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(plain("x", 0, 1), NO_DEADLINE),
                    batcher.submit(plain("x", 1, 1), NO_DEADLINE))));
    await().untilAsserted(() -> assertThat(counts.batches).containsExactly(1, 1, 1));
    assertThat(counts.deferred).hasValue(1);
    assertThat(counts.redecided).hasValue(0);
    assertThat(counts.splits).hasValue(0);
    assertThat(counts.unknowns).isEmpty();

    // A race: the batch of four is decided again and commits whole; its refused flight is not a
    // batch.
    counts.reset();
    AtomicInteger calls = new AtomicInteger();
    sender.answer =
        items -> {
          if (calls.incrementAndGet() == 2) {
            throw raceOf("stream");
          }
          return sender.storeAll(items);
        };
    awaitAll(whileABatchIsInFlight(() -> submitAll("r", 4, 1)));
    await().untilAsserted(() -> assertThat(counts.batches).containsExactly(1, 4));
    assertThat(counts.redecided).hasValue(1);
    assertThat(counts.splits).hasValue(0);

    // A refusal: the batch of four splits in halves, and the half with the refused append splits
    // again; the flights that commit are "b" and "cd".
    counts.reset();
    sender.answer =
        refusing(
            in -> in.stream().aggregateId().value().equals("a"),
            new SQLException("ERROR: invalid input syntax", "22P02"));
    awaitAll(
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(plain("a", 0, 1), NO_DEADLINE),
                    batcher.submit(plain("b", 0, 1), NO_DEADLINE),
                    batcher.submit(plain("c", 0, 1), NO_DEADLINE),
                    batcher.submit(plain("d", 0, 1), NO_DEADLINE))));
    await().untilAsserted(() -> assertThat(counts.batches).containsExactly(1, 1, 2));
    assertThat(counts.splits).hasValue(2);
    assertThat(counts.redecided).hasValue(0);
    assertThat(counts.unknowns).isEmpty();

    // An unknown outcome: five appends, none sent again, no batch committed but the blocker's.
    counts.reset();
    sender.answer =
        refusing(
            in -> in.stream().aggregateId().value().startsWith("u"),
            new SQLException("I/O error", "08006"));
    awaitAll(whileABatchIsInFlight(() -> submitAll("u", 5, 1)));
    await().untilAsserted(() -> assertThat(counts.unknowns).containsExactly(5));
    assertThat(counts.batches).containsExactly(1);
    assertThat(counts.splits).hasValue(0);
  }

  /** A metrics implementation that throws fails no append and does not stop the batcher. */
  @Test
  void throwingMetrics_doNotFailTheBatch() throws Exception {
    batcher.close();
    batcher = new AppendBatcher(connections, BOUND, new ThrowingMetrics(), sender);
    SQLException refused = new SQLException("ERROR: invalid input syntax", "22P02");
    sender.answer =
        items -> {
          if (items.stream().anyMatch(in -> in.stream().aggregateId().value().equals("a"))) {
            throw refused;
          }
          return sender.storeAll(items);
        };

    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(plain("a", 0, 1), NO_DEADLINE),
                    batcher.submit(plain("b", 0, 1), NO_DEADLINE),
                    batcher.submit(plain("b", 1, 1), NO_DEADLINE)));
    awaitAll(queued);

    assertThat((Throwable) queued.get(0).get().failure()).isSameAs(refused);
    assertThat(queued.get(1).get().decided().decision()).isEqualTo(Decision.STORED);
    assertThat(queued.get(2).get().decided().decision()).isEqualTo(Decision.STORED);
    assertThat(batcher.thread().isAlive()).isTrue();
    assertThat(batcher.submit(plain("z", 0, 1), NO_DEADLINE).get(5, TimeUnit.SECONDS).decided())
        .isNotNull();
  }

  // ---------------------------------------------------------------- refusals of the server

  @ParameterizedTest
  @ValueSource(strings = {"stream", "inbox", "40P01", "40001"})
  void race_redecidesOnceThenSplits(String race) throws Exception {
    SQLException refusal = raceOf(race);
    sender.answer = refusing(in -> in.stream().aggregateId().value().equals("a"), refusal);
    List<Input> items =
        List.of(plain("a", 0, 1), plain("b", 0, 1), plain("c", 0, 1), plain("d", 0, 1));
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> items.stream().map(in -> batcher.submit(in, NO_DEADLINE)).toList());
    awaitAll(queued);

    List<String> named = sender.named();
    assertThat(named.subList(1, named.size()))
        .containsExactly("abcd", "abcd", "ab", "ab", "a", "a", "b", "cd");
    assertThat((Throwable) queued.getFirst().get().failure()).isSameAs(refusal);
    for (Future<Outcome> future : queued.subList(1, 4)) {
      assertThat(future.get().decided().decision()).isEqualTo(Decision.STORED);
    }
    assertThat(connections.borrowed()).isEqualTo(sender.batches.size());
  }

  /** The redecision of a race sees the winner's head, and the batch commits. */
  @Test
  void race_redecidedOnce_commitsTheWholeBatch() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    sender.answer =
        items -> {
          if (calls.incrementAndGet() == 2) {
            throw raceOf("stream");
          }
          return sender.storeAll(items);
        };
    List<Future<Outcome>> queued = whileABatchIsInFlight(() -> submitAll("r-", 4, 1));
    awaitAll(queued);

    assertThat(sender.sizes()).containsExactly(1, 4, 4);
    for (Future<Outcome> future : queued) {
      assertThat(future.get().decided()).isNotNull();
    }
  }

  /** A single append that loses a race twice ends with the race's error, mapped by its caller. */
  @Test
  void race_aSingleAppend_isSentTwiceThenFails() {
    sender.answer = refusing(in -> true, raceOf("stream"));
    Input in = plain("a", 3, 1);

    Throwable thrown = catchThrowable(() -> path.fly(in, NO_DEADLINE, "test:a"));

    assertThat(sender.batches).hasSize(2);
    assertThat(thrown)
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'test:a' at expected version 3");
  }

  @Test
  void refusedItem_splitsInHalves_atMostLog2nPlusOneFlightsForIt() throws Exception {
    SQLException refused = new SQLException("ERROR: invalid input syntax", "22P02");
    sender.answer = refusing(in -> in.stream().aggregateId().value().equals("i5"), refused);
    List<Future<Outcome>> queued = whileABatchIsInFlight(() -> submitAll("i", 8, 1));
    awaitAll(queued);

    List<List<Input>> withIt =
        sender.batches.stream()
            .filter(b -> b.stream().anyMatch(in -> in.stream().aggregateId().value().equals("i5")))
            .toList();
    assertThat(withIt).extracting(List::size).containsExactly(8, 4, 2, 1);
    assertThat((Throwable) queued.get(5).get().failure()).isSameAs(refused);
    int stored = 0;
    for (Future<Outcome> future : queued) {
      stored += future.get().decided() != null ? 1 : 0;
    }
    assertThat(stored).isEqualTo(7);
    assertThatThrownBy(() -> flown(queued.get(5).get(), plain("i5", 0, 1))).isSameAs(refused);
  }

  /**
   * A bound, a session's lock_timeout, a missing lane row, a misused lane function, a collision on
   * the offsets: one flight, every append fails with it, none is sent again by the batcher.
   */
  @ParameterizedTest
  @ValueSource(strings = {"57014", "55P03", "SR414", "SR415", "event_stream_pkey"})
  void timeout57014_failsTheWholeBatch(String state) throws Exception {
    SQLException refusal =
        state.startsWith("event_stream")
            ? new SQLException(RACE_MESSAGE.formatted(state), "23505")
            : new SQLException("ERROR: canceling statement", state);
    sender.answer = refusing(in -> in.stream().aggregateId().value().startsWith("t"), refusal);
    List<Future<Outcome>> queued = whileABatchIsInFlight(() -> submitAll("t", 3, 1));
    awaitAll(queued);

    assertThat(sender.sizes()).containsExactly(1, 3);
    for (Future<Outcome> future : queued) {
      assertThat((Throwable) future.get().failure()).isSameAs(refusal);
    }
  }

  @Test
  void theLaneRowMissing_isTheStoresOwnFailure() {
    sender.answer = refusing(in -> true, new SQLException("missing", AppendFlight.LANE_MISSING));

    assertThatThrownBy(() -> path.fly(plain("a", 0, 1), NO_DEADLINE, "test:a"))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessageStartingWith("global_offset_lock row missing");
  }

  @Test
  void aCollisionOnTheOffsets_isTheStoresCollisionFailure() {
    SQLException collision = new SQLException(RACE_MESSAGE.formatted("event_stream_pkey"), "23505");
    sender.answer = refusing(in -> true, collision);

    assertThatThrownBy(() -> path.fly(plain("a", 0, 1), NO_DEADLINE, "test:a"))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage(PostgresEventStore.globalOffsetCollisionMessage("test:a"))
        .hasCause(collision);
    assertThat(sender.sizes()).containsExactly(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"08006", "57P01", "25P04", ""})
  void lostSession_everyAppendUnknown_neverResent(String state) throws Exception {
    SQLException lost = new SQLException("I/O error", state.isEmpty() ? null : state);
    sender.answer = refusing(in -> in.stream().aggregateId().value().startsWith("u"), lost);
    List<Future<Outcome>> queued = whileABatchIsInFlight(() -> submitAll("u", 5, 1));
    awaitAll(queued);

    assertThat(sender.sizes()).containsExactly(1, 5);
    for (Future<Outcome> future : queued) {
      assertThat((Throwable) future.get().failure()).isSameAs(lost);
    }
    assertThatThrownBy(() -> flown(queued.getFirst().get(), plain("u0", 0, 1))).isSameAs(lost);
  }

  /**
   * The driver runs out of memory while it reads the batch's result: it reads on to the end of the
   * text, whose COMMIT may have run, and raises 53200 itself. Never sent again.
   */
  @Test
  void driverOutOfMemory_everyAppendUnknown_neverResent() throws Exception {
    SQLException lost =
        new PSQLException("Ran out of memory retrieving query results.", PSQLState.OUT_OF_MEMORY);
    sender.answer =
        items -> {
          if (items.stream().anyMatch(in -> in.stream().aggregateId().value().startsWith("m"))) {
            sender.storeAll(items);
            throw lost;
          }
          return sender.storeAll(items);
        };
    List<Future<Outcome>> queued = whileABatchIsInFlight(() -> submitAll("m", 4, 1));
    awaitAll(queued);

    assertThat(sender.sizes()).containsExactly(1, 4);
    for (Future<Outcome> future : queued) {
      assertThat((Throwable) future.get().failure()).isSameAs(lost);
    }
  }

  // ---------------------------------------------------------------- followers

  /** The followers of a stored leader write nothing; each conflicts with the leader's new head. */
  @Test
  void follower_ofStoredLeader_conflictsWithLeadersHead() throws Exception {
    Input leader = plain("h", 3, 2);
    Input other = plain("x", 0, 1);
    Input follower = plain("h", 3, 1);
    Input second = plain("h", 3, 4);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(leader, NO_DEADLINE),
                    batcher.submit(other, NO_DEADLINE),
                    batcher.submit(follower, NO_DEADLINE),
                    batcher.submit(second, NO_DEADLINE)));
    awaitAll(queued);

    assertThat(sender.batches.subList(1, sender.batches.size()))
        .containsExactly(List.of(leader, other));
    assertThat(queued.getFirst().get().decided().decision()).isEqualTo(Decision.STORED);
    Outcome conflict = Outcome.of(new Decided(Decision.VERSION_CONFLICT, 5), OptionalLong.empty());
    assertThat(queued.get(2).get()).isEqualTo(conflict);
    assertThat(queued.get(3).get()).isEqualTo(conflict);
    assertThatThrownBy(() -> flown(queued.get(2).get(), follower))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'test:h': expected version 3 but actual head is 5");
  }

  @Test
  void follower_ofConflictedLeader_conflictsWithSameHead() throws Exception {
    sender.answer =
        items -> {
          List<Decided> decided = new ArrayList<>();
          for (Input in : items) {
            boolean hot = in.stream().aggregateId().value().equals("h");
            decided.add(
                new Decided(hot ? Decision.VERSION_CONFLICT : Decision.STORED, hot ? 9 : 0));
          }
          return new Sent(decided, OptionalLong.of(sender.counter.incrementAndGet()));
        };
    Input leader = plain("h", 3, 2);
    Input follower = plain("h", 3, 1);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(leader, NO_DEADLINE), batcher.submit(follower, NO_DEADLINE)));
    awaitAll(queued);

    assertThat(sender.batches.subList(1, sender.batches.size())).containsExactly(List.of(leader));
    Outcome conflict = Outcome.of(new Decided(Decision.VERSION_CONFLICT, 9), OptionalLong.empty());
    assertThat(queued.get(0).get()).isEqualTo(conflict);
    assertThat(queued.get(1).get()).isEqualTo(conflict);
    assertThatThrownBy(() -> flown(queued.get(1).get(), follower))
        .isExactlyInstanceOf(OptimisticLockException.class)
        .hasMessage("Version conflict on stream 'test:h': expected version 3 but actual head is 9");
  }

  /**
   * A leader that is neither stored nor in conflict, refused by a decision, refused alone or with
   * its outcome unknown, sends its followers back to the queue's head: the first of them leads the
   * next batch.
   */
  @ParameterizedTest
  @ValueSource(strings = {"FENCE_BUSY", "22P02", "08006"})
  void follower_ofRefusedLeader_isRequeued(String refusal) throws Exception {
    AtomicBoolean refused = new AtomicBoolean();
    sender.answer =
        items -> {
          boolean hot =
              items.stream().anyMatch(in -> in.stream().aggregateId().value().equals("h"));
          if (hot && refused.compareAndSet(false, true)) {
            if (refusal.equals("FENCE_BUSY")) {
              return new Sent(List.of(new Decided(Decision.FENCE_BUSY, 0)), OptionalLong.empty());
            }
            throw new SQLException("ERROR: refused", refusal);
          }
          return sender.storeAll(items);
        };
    Input leader = plain("h", 3, 2);
    Input follower = plain("h", 3, 1);
    Input next = plain("h", 3, 5);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(leader, NO_DEADLINE),
                    batcher.submit(follower, NO_DEADLINE),
                    batcher.submit(next, NO_DEADLINE)));
    awaitAll(queued);

    assertThat(sender.batches.subList(1, sender.batches.size()))
        .containsExactly(List.of(leader), List.of(follower));
    assertThat(
            queued.get(0).get().decided() == null
                || queued.get(0).get().decided().decision() == Decision.FENCE_BUSY)
        .isTrue();
    assertThat(queued.get(1).get())
        .isEqualTo(Outcome.of(new Decided(Decision.STORED, 3), OptionalLong.of(2)));
    // The second follower followed the first one, which led the next batch.
    assertThat(queued.get(2).get())
        .isEqualTo(Outcome.of(new Decided(Decision.VERSION_CONFLICT, 4), OptionalLong.empty()));
  }

  /**
   * A failure that ends the leader's batch, or of its borrow, is every append's: the followers
   * share it, never sent.
   */
  @ParameterizedTest
  @ValueSource(strings = {"57014", "55P03", "SR414", "event_stream_pkey", "borrow"})
  void follower_sharesItsLeadersBatchWideFailure(String state) throws Exception {
    SQLException failure =
        switch (state) {
          case "event_stream_pkey" -> new SQLException(RACE_MESSAGE.formatted(state), "23505");
          case "borrow" -> new SQLException("Connection is not available", "08001");
          default -> new SQLException("ERROR: canceling statement", state);
        };
    if (!state.equals("borrow")) {
      sender.answer = refusing(in -> in.stream().aggregateId().value().equals("h"), failure);
    }
    Input leader = plain("h", 3, 2);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> {
              if (state.equals("borrow")) {
                connections.refuseNext(failure);
              }
              return List.of(
                  batcher.submit(leader, NO_DEADLINE),
                  batcher.submit(plain("h", 3, 1), NO_DEADLINE),
                  batcher.submit(plain("h", 3, 5), NO_DEADLINE));
            });
    awaitAll(queued);

    assertThat(sender.batches.subList(1, sender.batches.size()))
        .isEqualTo(state.equals("borrow") ? List.of() : List.of(List.of(leader)));
    for (Future<Outcome> future : queued) {
      assertThat((Throwable) future.get().failure()).isSameAs(failure);
    }
  }

  /** A keyed or fenced append never follows, and a keyed leader takes no followers. */
  @Test
  void keyedOrFenced_neverFollows() throws Exception {
    SagaOrigin saga = SagaOrigin.dispatchedBy(SagaType.of("t.Saga"), SagaId.of("s"));
    Input plainLeader = plain("h", 0, 1);
    Input keyedLeader = keyed("g", "kg", 1);
    Input keyed = keyed("h", "kh", 1);
    Input plainAfterKeyed = plain("g", 0, 1);
    Input fenced =
        new Input(
            TestStreams.stream("h"), new Version(0), rows(0, 1), null, saga, List.of(), List.of());
    List<Input> items = List.of(plainLeader, keyedLeader, keyed, plainAfterKeyed, fenced);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> items.stream().map(in -> batcher.submit(in, NO_DEADLINE)).toList());
    awaitAll(queued);

    assertThat(sender.batches.subList(1, sender.batches.size()))
        .containsExactly(
            List.of(plainLeader, keyedLeader), List.of(keyed, plainAfterKeyed), List.of(fenced));
    for (Future<Outcome> future : queued) {
      assertThat(future.get().decided().decision()).isEqualTo(Decision.STORED);
    }
  }

  /** An append without events does not consult the head: it never follows, nor leads followers. */
  @Test
  void withoutEvents_neverFollowsNorLeads() throws Exception {
    Input empty = plain("e", 0, 0);
    Input afterEmpty = plain("e", 0, 1);
    Input leader = plain("h", 0, 1);
    Input emptyAfterLeader = plain("h", 0, 0);
    List<Input> items = List.of(empty, afterEmpty, leader, emptyAfterLeader);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> items.stream().map(in -> batcher.submit(in, NO_DEADLINE)).toList());
    awaitAll(queued);

    assertThat(sender.batches.subList(1, sender.batches.size()))
        .containsExactly(List.of(empty, leader), List.of(afterEmpty, emptyAfterLeader));
  }

  /** The redecision of a race keeps the followers with their leader. */
  @Test
  void follower_staysAttached_whenItsLeaderIsRedecided() throws Exception {
    AtomicBoolean raced = new AtomicBoolean();
    sender.answer =
        items -> {
          boolean hot =
              items.stream().anyMatch(in -> in.stream().aggregateId().value().equals("h"));
          if (hot && raced.compareAndSet(false, true)) {
            throw raceOf("stream");
          }
          return sender.storeAll(items);
        };
    Input leader = plain("h", 0, 2);
    Input follower = plain("h", 0, 1);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(leader, NO_DEADLINE), batcher.submit(follower, NO_DEADLINE)));
    awaitAll(queued);

    assertThat(sender.batches.subList(1, sender.batches.size()))
        .containsExactly(List.of(leader), List.of(leader));
    assertThat(queued.get(1).get())
        .isEqualTo(Outcome.of(new Decided(Decision.VERSION_CONFLICT, 2), OptionalLong.empty()));
  }

  /** A batch split in halves keeps each leader's followers with it; they are never sent. */
  @Test
  void follower_travelsWithItsLeader_whenTheBatchIsSplit() throws Exception {
    SQLException refused = new SQLException("ERROR: invalid input syntax", "22P02");
    sender.answer = refusing(in -> in.stream().aggregateId().value().equals("a"), refused);
    Input leader = plain("h", 0, 2);
    Input follower = plain("h", 0, 1);
    List<Input> items =
        List.of(plain("a", 0, 1), leader, follower, plain("c", 0, 1), plain("d", 0, 1));
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> items.stream().map(in -> batcher.submit(in, NO_DEADLINE)).toList());
    awaitAll(queued);

    List<String> named = sender.named();
    assertThat(named.subList(1, named.size())).containsExactly("ahcd", "ah", "a", "h", "cd");
    assertThat((Throwable) queued.getFirst().get().failure()).isSameAs(refused);
    assertThat(queued.get(2).get())
        .isEqualTo(Outcome.of(new Decided(Decision.VERSION_CONFLICT, 2), OptionalLong.empty()));
  }

  /** Followers do not count toward the cap of appends: they are not sent. */
  @Test
  void followers_doNotCountTowardTheCap() throws Exception {
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> {
              List<Future<Outcome>> futures = new ArrayList<>();
              for (int i = 0; i < 128; i++) {
                futures.add(batcher.submit(plain("s" + i, 0, 1), NO_DEADLINE));
                futures.add(batcher.submit(plain("s" + i, 0, 1), NO_DEADLINE));
              }
              return futures;
            });
    awaitAll(queued);

    // The walk ends at the cap, before the last leader's follower: it leads the next batch.
    assertThat(sender.sizes()).containsExactly(1, 128, 1);
    for (int i = 1; i < 255; i += 2) {
      assertThat(queued.get(i).get().decided().decision()).isEqualTo(Decision.VERSION_CONFLICT);
    }
    assertThat(queued.getLast().get().decided().decision()).isEqualTo(Decision.STORED);
  }

  /** A follower whose leader's batch throws fails with it; the batcher goes on. */
  @Test
  void follower_ofALeaderWhoseBatchThrows_failsWithIt() throws Exception {
    IllegalStateException defect = new IllegalStateException("bug");
    sender.answer =
        items -> {
          if (items.stream().anyMatch(in -> in.stream().aggregateId().value().equals("h"))) {
            throw defect;
          }
          return sender.storeAll(items);
        };
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(plain("h", 0, 2), NO_DEADLINE),
                    batcher.submit(plain("h", 0, 1), NO_DEADLINE)));
    awaitAll(queued);

    // The leader was sent: its outcome is unknown. Its follower was never sent.
    assertEnded(thrown(queued.get(0)), Ended.UNKNOWN, "XX000").hasCause(defect);
    assertEnded(thrown(queued.get(1)), Ended.UNEXPECTED, "XX000").hasCause(defect);
    await().untilAsserted(() -> assertThat(counts.unknowns).containsExactly(1));
    assertThat(sender.named()).containsExactly("blocker", "h");
    assertThat(batcher.submit(plain("next", 0, 1), NO_DEADLINE).get().decided()).isNotNull();
  }

  /** A follower that would go back to the queue of a closed store gets the close as its outcome. */
  @Test
  void follower_ofALeaderRefusedAfterClose_isClosed() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    SQLException refused = new SQLException("ERROR: invalid input syntax", "22P02");
    sender.answer =
        items -> {
          if (items.stream().anyMatch(in -> in.stream().aggregateId().value().equals("h"))) {
            sender.entered.release();
            try {
              release.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            throw refused;
          }
          return sender.storeAll(items);
        };
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(plain("h", 0, 2), NO_DEADLINE),
                    batcher.submit(plain("h", 0, 1), NO_DEADLINE)));
    // The leader's batch entered the sender twice: once for its flight, once in its answer.
    sender.entered.acquire(2);
    Thread closing = Thread.ofPlatform().start(batcher::close);
    await().until(() -> closing.getState() == Thread.State.TIMED_WAITING);
    release.countDown();
    closing.join();

    assertThat((Throwable) queued.getFirst().get().failure()).isSameAs(refused);
    assertThat(queued.get(1).get()).isSameAs(Outcome.CLOSED);
  }

  /**
   * A follower that goes back to the queue after its deadline is never sent: the batcher ends it,
   * and its caller, which may already wait for its outcome whatever happens, fails as an append
   * whose deadline passed while it waited for its batch.
   */
  @Test
  void aRequeuedFollower_pastItsDeadline_endsWithTheDeadline_unsent() throws Exception {
    CountDownLatch release = new CountDownLatch(1);
    SQLException refused = new SQLException("ERROR: invalid input syntax", "22P02");
    sender.answer =
        items -> {
          if (items.stream().anyMatch(in -> in.stream().aggregateId().value().equals("h"))) {
            try {
              release.await();
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
            throw refused;
          }
          return sender.storeAll(items);
        };
    AppendDeadline deadline = AppendDeadline.start(StatementTimeout.of(Duration.ofSeconds(1)));
    Input follower = plain("h", 0, 1);
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    AtomicReference<Thread> caller = new AtomicReference<>();
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> {
              Future<Outcome> leader = batcher.submit(plain("h", 0, 2), NO_DEADLINE);
              caller.set(
                  Thread.ofPlatform()
                      .start(
                          () ->
                              thrown.set(
                                  catchThrowable(() -> path.fly(follower, deadline, "test:h")))));
              await().until(() -> batcher.queued() == 2);
              return List.of(leader);
            });
    await().until(deadline::expired);
    Thread.sleep(50);
    release.countDown();
    awaitAll(queued);
    caller.get().join(5_000);

    assertThat((Throwable) queued.getFirst().get().failure()).isSameAs(refused);
    assertThat(thrown.get())
        .isExactlyInstanceOf(StoreBusyException.class)
        .hasMessage("Append to stream 'test:h' gave up after 1000 ms waiting for its batch")
        .cause()
        .isInstanceOfSatisfying(
            SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("57014"));
    assertThat(sender.batches.stream().flatMap(List::stream)).doesNotContain(follower);
    assertThat(batcher.queued()).isZero();
  }

  // ---------------------------------------------------------------- the batcher's own failures

  /** A failure while a batch is taken fails the appends it reached; the batcher goes on. */
  @Test
  void aFailureWhileTakingABatch_failsItsAppends_batcherContinues() throws Exception {
    IllegalStateException defect = new IllegalStateException("rows unreadable");
    List<EventRow> unreadable =
        new ArrayList<>() {
          @Override
          public int size() {
            throw defect;
          }
        };
    Input hostile =
        new Input(
            TestStreams.stream("hostile"),
            new Version(0),
            unreadable,
            null,
            null,
            List.of(),
            List.of());
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () ->
                List.of(
                    batcher.submit(plain("before", 0, 1), NO_DEADLINE),
                    batcher.submit(hostile, NO_DEADLINE),
                    batcher.submit(plain("after", 0, 1), NO_DEADLINE)));
    awaitAll(queued);

    for (Future<Outcome> future : queued.subList(0, 2)) {
      assertEnded(thrown(future), Ended.UNEXPECTED, "XX000").hasCause(defect);
    }
    assertThat(counts.unknowns).as("nothing of the failed batch was sent").isEmpty();
    assertThat(queued.get(2).get().decided()).isNotNull();
    assertThat(sender.named()).containsExactly("blocker", "after");
    assertThat(batcher.queued()).isZero();
    assertThat(batcher.submit(plain("next", 0, 1), NO_DEADLINE).get().decided()).isNotNull();
  }

  /**
   * When handling a failure fails too, the thread ends: the batcher stops for good, every append it
   * holds or has queued fails, and new ones are refused.
   */
  @Test
  void aFailureOfTheFailureHandling_stopsTheBatcher_failingEveryAppend() throws Exception {
    Error unprintable =
        new Error("unprintable") {
          @Override
          public StackTraceElement[] getStackTrace() {
            throw new IllegalStateException("no stack trace");
          }
        };
    sender.answer =
        items -> {
          if (items.stream().anyMatch(in -> in.stream().aggregateId().value().equals("x"))) {
            throw unprintable;
          }
          return sender.storeAll(items);
        };
    List<Future<Outcome>> queued;
    LogCapture log = LogCapture.attach(PostgresEventStore.class);
    try (log) {
      queued =
          whileABatchIsInFlight(
              () ->
                  List.of(
                      batcher.submit(plain("x", 0, 1), NO_DEADLINE),
                      batcher.submit(plain("x", 1, 1), NO_DEADLINE)));
      awaitAll(queued);
      batcher.thread().join(5_000);
    }

    // The ERROR of the stop carries the failure that ended the thread: here the failure to log
    // the batch's own failure.
    assertThat(log.events(Level.ERROR))
        .filteredOn(event -> event.getFormattedMessage().startsWith("The append batcher"))
        .singleElement()
        .satisfies(
            event ->
                assertThat(event.getThrowableProxy().getClassName())
                    .isEqualTo(IllegalStateException.class.getName()));
    assertEnded(thrown(queued.getFirst()), Ended.UNKNOWN, "XX000").hasCause(unprintable);
    assertThat(queued.get(1).get()).isSameAs(Outcome.STOPPED);
    assertEnded(thrown(queued.get(1)), Ended.STOPPED, "55000").hasNoCause();
    assertThat(batcher.thread().isAlive()).isFalse();
    assertThat(batcher.submit(plain("y", 0, 1), NO_DEADLINE).get()).isSameAs(Outcome.STOPPED);
    assertEnded(
            catchThrowable(() -> path.fly(plain("y", 0, 1), NO_DEADLINE, "test:y")),
            Ended.STOPPED,
            "55000")
        .hasNoCause();
    assertThat(sender.named()).doesNotContain("y");
    batcher.close();
  }

  /**
   * A checked exception that a sender, a connection or a driver wrapper lets out undeclared ends
   * the batcher's thread past its own handling: the batcher stops all the same. The append it was
   * sending ends with an unknown outcome, the queued one and every later one are refused, and the
   * ERROR carries the exception.
   */
  @Test
  void anUndeclaredCheckedException_stopsTheBatcher() throws Exception {
    IOException undeclared = new IOException("a wrapper's checked exception");
    sender.answer =
        items -> {
          if (items.stream().anyMatch(in -> in.stream().aggregateId().value().equals("x"))) {
            throw AppendBatcherTest.<RuntimeException>undeclared(undeclared);
          }
          return sender.storeAll(items);
        };
    List<Future<Outcome>> queued;
    LogCapture log = LogCapture.attach(PostgresEventStore.class);
    try (log) {
      queued =
          whileABatchIsInFlight(
              () ->
                  List.of(
                      batcher.submit(plain("x", 0, 1), NO_DEADLINE),
                      batcher.submit(plain("x", 1, 1), NO_DEADLINE)));
      awaitAll(queued);
      batcher.thread().join(5_000);
    }

    assertThat(queued.get(0).get()).isSameAs(Outcome.STOPPED_IN_FLIGHT);
    assertThat(queued.get(1).get()).isSameAs(Outcome.STOPPED);
    assertThat(batcher.thread().isAlive()).isFalse();
    assertThat(batcher.submit(plain("y", 0, 1), NO_DEADLINE).get(5, TimeUnit.SECONDS))
        .isSameAs(Outcome.STOPPED);
    assertThat(log.events(Level.ERROR))
        .filteredOn(event -> event.getFormattedMessage().startsWith("The append batcher"))
        .singleElement()
        .satisfies(
            event ->
                assertThat(event.getThrowableProxy().getClassName())
                    .isEqualTo(IOException.class.getName()));
    assertThat(sender.named()).doesNotContain("y");
    batcher.close();
  }

  /** Throws {@code failure} past the compiler's check of checked exceptions. */
  @SuppressWarnings("unchecked")
  private static <T extends Throwable> RuntimeException undeclared(Throwable failure) throws T {
    throw (T) failure;
  }

  @Test
  void aNullArgumentFailsItsCaller_notTheBatcher() throws Exception {
    assertThatThrownBy(() -> batcher.submit(null, NO_DEADLINE))
        .isExactlyInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> batcher.submit(plain("a", 0, 1), null))
        .isExactlyInstanceOf(NullPointerException.class);

    assertThat(batcher.submit(plain("a", 0, 1), NO_DEADLINE).get().decided()).isNotNull();
  }

  /** An interrupt that reached the batcher's thread does not fail the borrows after it. */
  @Test
  void anInterruptOfTheBatcherThread_failsNoBorrow() throws Exception {
    batcher.thread().interrupt();

    Outcome outcome = batcher.submit(plain("a", 0, 1), NO_DEADLINE).get(5, TimeUnit.SECONDS);

    assertThat(outcome.decided()).isEqualTo(new Decided(Decision.STORED, 0));
    assertThat(outcome.ended()).isNull();
  }

  @Test
  void borrowFails_everyAppendFails_nextBatchWorks() throws Exception {
    SQLException exhausted = new SQLException("Connection is not available", "08001");
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> {
              connections.refuseNext(exhausted);
              return submitAll("p", 3, 1);
            });
    awaitAll(queued);

    for (Future<Outcome> future : queued) {
      assertThat((Throwable) future.get().failure()).isSameAs(exhausted);
    }
    assertThat(sender.batches).hasSize(1);
    assertThat(batcher.submit(plain("next", 0, 1), NO_DEADLINE).get().decided()).isNotNull();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void errorInSender_failsThatBatch_batcherContinues(boolean error) throws Exception {
    Throwable defect = error ? new StackOverflowError("deep") : new IllegalStateException("bug");
    sender.answer =
        items -> {
          if (sender.batches.size() == 2) {
            if (defect instanceof Error e) {
              throw e;
            }
            throw (RuntimeException) defect;
          }
          return sender.storeAll(items);
        };
    List<Future<Outcome>> queued = whileABatchIsInFlight(() -> submitAll("e", 2, 1));
    awaitAll(queued);

    List<Throwable> thrown = new ArrayList<>();
    for (Future<Outcome> future : queued) {
      thrown.add(thrown(future));
      // The sender threw once the batch was handed to the database: it may have committed.
      assertEnded(thrown.getLast(), Ended.UNKNOWN, "XX000").hasCause(defect);
    }
    await().untilAsserted(() -> assertThat(counts.unknowns).containsExactly(2));
    // Each caller gets an exception of its own.
    assertThat(thrown.get(0)).isNotSameAs(thrown.get(1));
    assertThat(connections.rolledBack()).isEqualTo(1);
    assertThat(connections.restored()).isEqualTo(connections.borrowed());
    assertThat(batcher.submit(plain("next", 0, 1), NO_DEADLINE).get().decided()).isNotNull();
  }

  /**
   * The sender threw before it handed the batch over (binding its values, say): nothing of the
   * batch was sent, so its appends are not stored and no outcome is unknown.
   */
  @Test
  void aFailureBeforeTheHandOver_failsTheBatchAsNotSent_noOutcomeUnknown() throws Exception {
    IllegalStateException defect = new IllegalStateException("bind failed");
    sender.answer =
        items -> {
          if (sender.batches.size() == 2) {
            throw defect;
          }
          return sender.storeAll(items);
        };
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> {
              sender.handsOver = false;
              return submitAll("b", 2, 1);
            });
    awaitAll(queued);

    for (Future<Outcome> future : queued) {
      assertEnded(thrown(future), Ended.UNEXPECTED, "XX000").hasCause(defect);
    }
    assertThat(counts.unknowns).isEmpty();
    assertThat(connections.rolledBack()).isEqualTo(1);
    sender.handsOver = true;
    assertThat(batcher.submit(plain("next", 0, 1), NO_DEADLINE).get().decided()).isNotNull();
  }

  /**
   * The connection was lost before the batch was handed over: nothing of the batch was sent, so it
   * shares the failure as a known one, neither counted as an unknown outcome nor sent again; a
   * follower shares it too.
   */
  @Test
  void aLostConnectionBeforeTheHandOver_failsTheBatch_noOutcomeUnknown() throws Exception {
    SQLException lost = new SQLException("I/O error", "08006");
    sender.answer = refusing(in -> in.stream().aggregateId().value().startsWith("c"), lost);
    List<Future<Outcome>> queued =
        whileABatchIsInFlight(
            () -> {
              sender.handsOver = false;
              List<Future<Outcome>> appends = new ArrayList<>(submitAll("c", 3, 1));
              appends.add(batcher.submit(plain("c0", 0, 2), NO_DEADLINE));
              return appends;
            });
    awaitAll(queued);

    assertThat(sender.sizes()).as("the follower is not sent").containsExactly(1, 3);
    for (Future<Outcome> future : queued) {
      assertThat((Throwable) future.get().failure()).isSameAs(lost);
    }
    assertThat(counts.unknowns).isEmpty();
  }

  @Test
  void aFailedRollback_abortsTheConnection_andLeavesAutoCommitAlone() throws Exception {
    connections.failRollback = true;
    sender.answer = refusing(in -> true, new SQLException("timeout", "57014"));

    Outcome outcome = batcher.submit(plain("a", 0, 1), NO_DEADLINE).get();

    assertThat((Throwable) outcome.failure()).isInstanceOf(SQLException.class);
    assertThat(connections.aborted()).isEqualTo(1);
    assertThat(connections.restored()).isZero();
  }

  @Test
  void aFailingCloseAfterTheCommit_keepsTheResult() throws Exception {
    connections.failClose = true;

    Outcome outcome = batcher.submit(plain("a", 0, 1), NO_DEADLINE).get();

    assertThat(outcome.decided()).isNotNull();
    assertThat(outcome.last()).isEqualTo(OptionalLong.of(1));
  }

  @Test
  void aFailingCloseAfterARefusal_keepsTheRefusal() throws Exception {
    connections.failClose = true;
    SQLException refusal = new SQLException("timeout", "57014");
    sender.answer = refusing(in -> true, refusal);

    assertThat((Throwable) batcher.submit(plain("a", 0, 1), NO_DEADLINE).get().failure())
        .isSameAs(refusal);
  }

  // ---------------------------------------------------------------- the caller

  @Test
  void interruptWhileQueued_leavesUnsent_flagKept() throws Exception {
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    AtomicReference<Boolean> flag = new AtomicReference<>();
    whileABatchIsInFlight(
        () -> {
          Thread caller =
              Thread.ofPlatform()
                  .start(
                      () -> {
                        thrown.set(
                            catchThrowable(
                                () -> path.fly(plain("queued", 0, 1), NO_DEADLINE, "test:queued")));
                        flag.set(Thread.currentThread().isInterrupted());
                      });
          await().until(() -> batcher.queued() == 1);
          caller.interrupt();
          caller.join();
          return List.of();
        });
    await().until(() -> batcher.queued() == 0);

    assertThat(thrown.get())
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Append to stream 'test:queued' was interrupted waiting for its batch");
    assertThat(flag.get()).isTrue();
    assertThat(sender.batches).hasSize(1);
  }

  /**
   * A caller that leaves takes its append out of the queue at once, while the batch before it is
   * still in flight; a walk never meets it.
   */
  @Test
  void aCallerThatLeaves_takesItsAppendOutOfTheQueueAtOnce() throws Exception {
    StatementTimeout bound = StatementTimeout.of(Duration.ofMillis(50));
    whileABatchIsInFlight(
        () -> {
          Thread interrupted =
              Thread.ofPlatform()
                  .start(
                      () ->
                          catchThrowable(
                              () -> path.fly(plain("interrupted", 0, 1), NO_DEADLINE, "test")));
          await().until(() -> batcher.queued() == 1);
          interrupted.interrupt();
          interrupted.join();
          assertThat(batcher.queued()).isZero();

          catchThrowable(() -> path.fly(plain("late", 0, 1), AppendDeadline.start(bound), "test"));
          assertThat(batcher.queued()).isZero();
          return List.of();
        });

    assertThat(sender.named()).containsExactly("blocker");
  }

  /** An interrupt the thread brings along is held back: the append is sent, the flag kept. */
  @Test
  void alreadyInterruptedCaller_isSent_flagKept() throws Exception {
    AtomicReference<Flown> flown = new AtomicReference<>();
    AtomicReference<Boolean> flag = new AtomicReference<>();
    AtomicReference<Thread> caller = new AtomicReference<>();
    whileABatchIsInFlight(
        () -> {
          caller.set(
              Thread.ofPlatform()
                  .start(
                      () -> {
                        Thread.currentThread().interrupt();
                        flown.set(fly(plain("interrupted", 0, 2), NO_DEADLINE));
                        flag.set(Thread.currentThread().isInterrupted());
                      }));
          await().until(() -> batcher.queued() == 1);
          Thread.sleep(50);
          assertThat(caller.get().isAlive()).isTrue();
          return List.of();
        });
    caller.get().join();

    assertThat(flown.get().stored()).isTrue();
    assertThat(flag.get()).isTrue();
    assertThat(sender.named()).containsExactly("blocker", "interrupted");
  }

  @Test
  void interruptInFlight_waitsForOutcome_flagKept() throws Exception {
    sender.close();
    AtomicReference<Flown> flown = new AtomicReference<>();
    AtomicReference<Boolean> flag = new AtomicReference<>();
    Thread caller =
        Thread.ofPlatform()
            .start(
                () -> {
                  flown.set(fly(plain("flying", 0, 3), NO_DEADLINE));
                  flag.set(Thread.currentThread().isInterrupted());
                });
    sender.entered.acquire();
    caller.interrupt();
    Thread.sleep(50);
    caller.interrupt();
    assertThat(caller.isAlive()).isTrue();

    sender.open();
    caller.join();

    assertThat(flown.get()).isEqualTo(new Flown(OptionalLong.of(3), null));
    assertThat(flag.get()).isTrue();
  }

  @Test
  void deadlineWhileQueued_message() throws Exception {
    StatementTimeout bound = StatementTimeout.of(Duration.ofMillis(50));
    AtomicReference<Throwable> thrown = new AtomicReference<>();
    whileABatchIsInFlight(
        () -> {
          thrown.set(
              catchThrowable(
                  () -> path.fly(plain("late", 0, 1), AppendDeadline.start(bound), "test:late")));
          return List.of();
        });
    await().until(() -> batcher.queued() == 0);

    assertThat(thrown.get())
        .isExactlyInstanceOf(StoreBusyException.class)
        .hasMessage("Append to stream 'test:late' gave up after 50 ms waiting for its batch")
        .cause()
        .isInstanceOfSatisfying(
            SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("57014"));
    assertThat(sender.batches).hasSize(1);
  }

  @Test
  void deadlineInFlight_waitsForOutcome() throws Exception {
    sender.close();
    StatementTimeout bound = StatementTimeout.of(Duration.ofMillis(500));
    AtomicReference<Flown> flown = new AtomicReference<>();
    Thread caller =
        Thread.ofPlatform()
            .start(() -> flown.set(fly(plain("slow", 0, 1), AppendDeadline.start(bound))));
    sender.entered.acquire();
    Thread.sleep(700);
    assertThat(caller.isAlive()).isTrue();

    sender.open();
    caller.join();

    assertThat(flown.get().stored()).isTrue();
  }

  // ---------------------------------------------------------------- close

  @Test
  void close_failsQueued_completesInFlight_threadEnds() throws Exception {
    sender.close();
    Future<Outcome> inFlight = batcher.submit(plain("flying", 0, 1), NO_DEADLINE);
    sender.entered.acquire();
    List<Future<Outcome>> queued = submitAll("queued-", 3, 1);
    Thread closing = Thread.ofPlatform().start(batcher::close);

    List<Throwable> thrown = new ArrayList<>();
    for (Future<Outcome> future : queued) {
      assertThat(future.get(5, TimeUnit.SECONDS)).isSameAs(Outcome.CLOSED);
      thrown.add(thrown(future));
      assertEnded(thrown.getLast(), Ended.CLOSED, "55000").hasNoCause();
    }
    assertThat(thrown.get(0)).isNotSameAs(thrown.get(1));
    assertThat(inFlight.isDone()).isFalse();
    assertThat(closing.isAlive()).isTrue();

    sender.open();
    closing.join();

    assertThat(inFlight.get().decided()).isNotNull();
    assertThat(sender.batches).hasSize(1);
    assertThat(batcher.thread().isAlive()).isFalse();
  }

  @Test
  void submitAfterClose_fails() throws Exception {
    batcher.close();
    batcher.close();

    assertThat(batcher.submit(plain("a", 0, 1), NO_DEADLINE).get()).isSameAs(Outcome.CLOSED);
    assertEnded(
            catchThrowable(() -> path.fly(plain("a", 0, 1), NO_DEADLINE, "test:a")),
            Ended.CLOSED,
            "55000")
        .hasNoCause();
    path.close();
    assertThat(batcher.thread().isAlive()).isFalse();
    assertThat(sender.batches).isEmpty();
  }

  /** A batch that outlasts the wait of close() is left to finish; close() returns. */
  @Test
  void close_waitsBoundedForTheBatchInFlight() throws Exception {
    batcher.close();
    batcher =
        new AppendBatcher(
            connections, StatementTimeout.of(Duration.ofMillis(1)), metrics(), sender);
    sender.close();
    Future<Outcome> inFlight = batcher.submit(plain("slow", 0, 1), NO_DEADLINE);
    sender.entered.acquire();

    long start = System.nanoTime();
    batcher.close();

    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(4));
    assertThat(batcher.thread().isAlive()).isTrue();
    sender.open();
    assertThat(inFlight.get(5, TimeUnit.SECONDS).decided()).isNotNull();
    batcher.thread().join();
  }

  @Test
  void close_keepsTheInterruptOfItsCaller() throws Exception {
    sender.close();
    batcher.submit(plain("slow", 0, 1), NO_DEADLINE);
    sender.entered.acquire();
    AtomicReference<Boolean> flag = new AtomicReference<>();
    Thread closing =
        Thread.ofPlatform()
            .start(
                () -> {
                  Thread.currentThread().interrupt();
                  batcher.close();
                  flag.set(Thread.currentThread().isInterrupted());
                });
    closing.join();

    assertThat(flag.get()).isTrue();
    assertThat(batcher.thread().isAlive()).isTrue();
  }

  // ---------------------------------------------------------------- the outcome

  @Test
  void anOutcomeIsADecisionAFailureOrAnEnd() {
    Decided stored = new Decided(Decision.STORED, 0);
    SQLException failure = new SQLException("x");
    OptionalLong none = OptionalLong.empty();
    Error cause = new Error("x");

    assertThatThrownBy(() -> new Outcome(null, none, null, null, null))
        .isExactlyInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Outcome(stored, none, failure, null, null))
        .isExactlyInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Outcome(null, none, failure, Ended.CLOSED, null))
        .isExactlyInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Outcome(stored, null, null, null, null))
        .isExactlyInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new Outcome(null, none, null, Ended.UNEXPECTED, null))
        .isExactlyInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new Outcome(null, none, null, Ended.STOPPED, cause))
        .isExactlyInstanceOf(IllegalArgumentException.class);
    assertThat(new Outcome(null, none, null, Ended.UNKNOWN, null).cause()).isNull();
    assertThat(Outcome.unknown(cause).cause()).isSameAs(cause);
    assertThat(Outcome.STOPPED_IN_FLIGHT.ended()).isEqualTo(Ended.UNKNOWN);
    assertThat((Throwable) Outcome.failed(failure).failure()).isSameAs(failure);
    assertThat(Outcome.unexpected(cause).cause()).isSameAs(cause);
    assertThat(Outcome.CLOSED.ended()).isEqualTo(Ended.CLOSED);
    assertThat(Outcome.STOPPED.ended()).isEqualTo(Ended.STOPPED);
    assertThat(Outcome.EXPIRED.ended()).isEqualTo(Ended.EXPIRED);
  }

  /**
   * Every end the batcher gives an append fails its caller with an SQL cause, so that a saga's
   * forward command is tried again: {@code 55000} for a closed store or a stopped batcher, {@code
   * XX000} with what the batcher threw for its own failure, and the deadline's {@code 57014}.
   */
  @Test
  void everyEnd_failsWithAnSqlCause() {
    IllegalStateException defect = new IllegalStateException("bug");
    AppendDeadline passed = AppendDeadline.start(StatementTimeout.of(Duration.ofMillis(1)));

    assertEnded(GroupCommitPath.ended(Outcome.CLOSED, passed, "s"), Ended.CLOSED, "55000")
        .hasNoCause();
    assertEnded(GroupCommitPath.ended(Outcome.STOPPED, passed, "s"), Ended.STOPPED, "55000")
        .hasNoCause();
    assertEnded(
            GroupCommitPath.ended(Outcome.unexpected(defect), passed, "s"),
            Ended.UNEXPECTED,
            "XX000")
        .hasCause(defect);
    assertEnded(GroupCommitPath.ended(Outcome.unknown(defect), passed, "s"), Ended.UNKNOWN, "XX000")
        .hasCause(defect);
    assertEnded(
            GroupCommitPath.ended(Outcome.STOPPED_IN_FLIGHT, passed, "s"), Ended.UNKNOWN, "XX000")
        .hasNoCause();
    assertThat(GroupCommitPath.ended(Outcome.EXPIRED, passed, "s"))
        .isExactlyInstanceOf(StoreBusyException.class)
        .hasMessage("Append to stream 's' gave up after 1 ms waiting for its batch")
        .cause()
        .isInstanceOfSatisfying(
            SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("57014"));
  }

  // ---------------------------------------------------------------- helpers

  /**
   * Holds the sender in a first batch, runs {@code queue} while it is held, then lets every batch
   * through and waits for the first one.
   */
  private List<Future<Outcome>> whileABatchIsInFlight(Queue queue) throws Exception {
    sender.close();
    sender.entered.drainPermits();
    Future<Outcome> blocker = batcher.submit(plain("blocker", 0, 1), NO_DEADLINE);
    sender.entered.acquire();
    List<Future<Outcome>> queued;
    try {
      queued = queue.run();
    } finally {
      sender.open();
    }
    blocker.get(5, TimeUnit.SECONDS);
    return queued;
  }

  @FunctionalInterface
  private interface Queue {
    List<Future<Outcome>> run() throws Exception;
  }

  private List<Future<Outcome>> submitAll(String prefix, int count, int events) {
    List<Future<Outcome>> futures = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      futures.add(batcher.submit(plain(prefix + i, 0, events), NO_DEADLINE));
    }
    return futures;
  }

  private static void awaitAll(List<Future<Outcome>> futures) throws Exception {
    for (Future<Outcome> future : futures) {
      future.get(10, TimeUnit.SECONDS);
    }
  }

  private Flown fly(Input in, AppendDeadline deadline) {
    try {
      return path.fly(in, deadline, "test");
    } catch (SQLException e) {
      throw new IllegalStateException(e);
    }
  }

  /** What the caller of an append that {@code future} ended throws, made on this thread. */
  private Throwable thrown(Future<Outcome> future) throws Exception {
    Outcome outcome = future.get(5, TimeUnit.SECONDS);
    Throwable thrown = catchThrowable(() -> flown(outcome, plain("any", 0, 1)));
    assertThat(thrown).isNotNull();
    assertThat(thrown.getStackTrace()[0].getClassName()).isEqualTo(GroupCommitPath.class.getName());
    return thrown;
  }

  private Flown flown(Outcome outcome, Input in) throws SQLException {
    return path.flown(outcome, in, NO_DEADLINE, in.stream().value());
  }

  /**
   * Checks the exception of an append the batcher ended: an {@link EventStoreException} with the
   * end's message over an {@link SQLException} with {@code state} and the same message, which no
   * classifier reads as a lost connection. Returns the {@link SQLException} for its cause.
   */
  private static org.assertj.core.api.AbstractThrowableAssert<?, ? extends Throwable> assertEnded(
      Throwable thrown, Ended ended, String state) {
    assertThat(thrown).isExactlyInstanceOf(EventStoreException.class).hasMessage(ended.message);
    assertThat(thrown.getCause())
        .isExactlyInstanceOf(SQLException.class)
        .hasMessage(ended.message)
        .satisfies(e -> assertThat(((SQLException) e).getSQLState()).isEqualTo(state));
    assertThat(PostgresConnectionFailures.CLASSIFIER.isConnectionFailure(thrown)).isFalse();
    return assertThat(thrown.getCause());
  }

  private static Decision decisionNamed(String stream) {
    return stream.equals("blocker")
        ? Decision.STORED
        : Decision.valueOf(stream.toUpperCase(java.util.Locale.ROOT).replace('-', '_'));
  }

  private static Input plain(String stream, long expected, int events) {
    return new Input(
        TestStreams.stream(stream),
        new Version(expected),
        rows(expected, events),
        null,
        null,
        List.of(),
        List.of());
  }

  private static Input keyed(String stream, String key, int events) {
    return new Input(
        TestStreams.stream(stream),
        new Version(0),
        rows(0, events),
        new Claim(IdempotencyKey.of(key), "Cmd"),
        null,
        List.of(),
        List.of());
  }

  private static Input fenced(String stream, String key, SagaOrigin saga) {
    return new Input(
        TestStreams.stream(stream),
        new Version(0),
        rows(0, 1),
        new Claim(IdempotencyKey.of(key), "Cmd"),
        saga,
        List.of(),
        List.of());
  }

  private static List<EventRow> rows(long after, int count) {
    List<EventRow> rows = new ArrayList<>(count);
    for (int i = 1; i <= count; i++) {
      rows.add(new EventRow(after + i, "Type", "{}", "{}", 1));
    }
    return rows;
  }

  private static StreamRuneMetrics metrics() {
    return StreamRuneMetrics.NOOP;
  }

  /** Counts the batcher's metrics. */
  private static final class CountingMetrics implements StreamRuneMetrics {
    final List<Integer> batches = new CopyOnWriteArrayList<>();
    final List<Integer> unknowns = new CopyOnWriteArrayList<>();
    final AtomicInteger deferred = new AtomicInteger();
    final AtomicInteger redecided = new AtomicInteger();
    final AtomicInteger splits = new AtomicInteger();

    @Override
    public void recordAppendBatch(int appends) {
      batches.add(appends);
    }

    @Override
    public void recordAppendBatchDeferred() {
      deferred.incrementAndGet();
    }

    @Override
    public void recordAppendBatchRedecided() {
      redecided.incrementAndGet();
    }

    @Override
    public void recordAppendBatchSplit() {
      splits.incrementAndGet();
    }

    @Override
    public void recordAppendOutcomeUnknown(int appends) {
      unknowns.add(appends);
    }

    void reset() {
      batches.clear();
      unknowns.clear();
      deferred.set(0);
      redecided.set(0);
      splits.set(0);
    }
  }

  /** Metrics whose every method throws. */
  private static final class ThrowingMetrics implements StreamRuneMetrics {
    @Override
    public void recordAppendBatch(int appends) {
      throw new IllegalStateException("metrics");
    }

    @Override
    public void recordAppendBatchDeferred() {
      throw new IllegalStateException("metrics");
    }

    @Override
    public void recordAppendBatchRedecided() {
      throw new IllegalStateException("metrics");
    }

    @Override
    public void recordAppendBatchSplit() {
      throw new IllegalStateException("metrics");
    }

    @Override
    public void recordAppendOutcomeUnknown(int appends) {
      throw new IllegalStateException("metrics");
    }
  }

  private static SQLException raceOf(String race) {
    return switch (race) {
      case "stream" ->
          new SQLException(
              RACE_MESSAGE.formatted(PostgresAppendFailures.STREAM_VERSION_KEY), "23505");
      case "inbox" -> new SQLException(RACE_MESSAGE.formatted("command_inbox_pkey"), "23505");
      default -> new SQLException("ERROR: deadlock or serialization", race);
    };
  }

  /** Refuses with {@code refusal} every batch that has an append {@code refused} accepts. */
  private Answer refusing(Predicate<Input> refused, SQLException refusal) {
    return items -> {
      if (items.stream()
          .anyMatch(
              in -> !in.stream().aggregateId().value().equals("blocker") && refused.test(in))) {
        throw refusal;
      }
      return sender.storeAll(items);
    };
  }

  @FunctionalInterface
  private interface Answer {
    Sent answer(List<Input> items) throws SQLException;
  }

  /**
   * Answers each batch, by default storing every append on a counter; holds every batch while it is
   * closed.
   */
  private static final class FakeSender implements AppendBatcher.Sender {
    final List<List<Input>> batches = new CopyOnWriteArrayList<>();
    final Semaphore entered = new Semaphore(0);
    final Map<StreamId, Long> heads = new ConcurrentHashMap<>();
    final java.util.Set<IdempotencyKey> claimed = ConcurrentHashMap.newKeySet();
    final AtomicLong counter = new AtomicLong();
    volatile CountDownLatch gate = new CountDownLatch(0);
    volatile Answer answer = this::storeAll;

    /** Whether the answer comes after the hand-over, as a sent batch's does. */
    volatile boolean handsOver = true;

    @Override
    public Sent send(Connection conn, List<Input> items, Runnable handOver) throws SQLException {
      assertThat(conn.getAutoCommit()).isFalse();
      batches.add(List.copyOf(items));
      entered.release();
      try {
        gate.await();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException(e);
      }
      if (handsOver) {
        handOver.run();
      }
      return answer.answer(items);
    }

    Sent storeAll(List<Input> items) {
      List<Decided> decided = new ArrayList<>();
      long total = 0;
      for (Input in : items) {
        decided.add(new Decided(Decision.STORED, in.expected().value()));
        heads.put(in.stream(), in.expected().value() + in.rows().size());
        total += in.rows().size();
      }
      return new Sent(decided, OptionalLong.of(counter.addAndGet(total)));
    }

    void close() {
      gate = new CountDownLatch(1);
    }

    void open() {
      gate.countDown();
    }

    List<Integer> sizes() {
      return batches.stream().map(List::size).toList();
    }

    List<Integer> events() {
      return batches.stream().map(b -> b.stream().mapToInt(in -> in.rows().size()).sum()).toList();
    }

    /** Each batch as the concatenated ids of its streams. */
    List<String> named() {
      return batches.stream()
          .map(
              b ->
                  String.join("", b.stream().map(in -> in.stream().aggregateId().value()).toList()))
          .toList();
    }
  }

  /** Connections that record what was done with them. */
  private static final class Connections implements DataSource {
    private final AtomicInteger borrowed = new AtomicInteger();
    private final AtomicInteger closed = new AtomicInteger();
    private final AtomicInteger rolledBack = new AtomicInteger();
    private final AtomicInteger aborted = new AtomicInteger();
    private final AtomicInteger restored = new AtomicInteger();
    private final List<SQLException> refusals = Collections.synchronizedList(new ArrayList<>());
    volatile boolean failRollback;
    volatile boolean failClose;

    void refuseNext(SQLException refusal) {
      refusals.add(refusal);
    }

    int borrowed() {
      return borrowed.get();
    }

    int open() {
      return borrowed.get() - closed.get();
    }

    int rolledBack() {
      return rolledBack.get();
    }

    int aborted() {
      return aborted.get();
    }

    int restored() {
      return restored.get();
    }

    @Override
    public Connection getConnection() throws SQLException {
      synchronized (refusals) {
        if (!refusals.isEmpty()) {
          throw refusals.removeFirst();
        }
      }
      if (Thread.currentThread().isInterrupted()) {
        // As HikariCP's borrow that has to wait.
        throw new SQLException("Interrupted during connection acquisition", "08000");
      }
      borrowed.incrementAndGet();
      boolean[] autoCommit = {true};
      return (Connection)
          Proxy.newProxyInstance(
              Connection.class.getClassLoader(),
              new Class<?>[] {Connection.class},
              (self, method, args) ->
                  switch (method.getName()) {
                    case "getAutoCommit" -> autoCommit[0];
                    case "setAutoCommit" -> {
                      autoCommit[0] = (Boolean) args[0];
                      if (autoCommit[0]) {
                        restored.incrementAndGet();
                      }
                      yield null;
                    }
                    case "rollback" -> {
                      if (failRollback) {
                        throw new SQLException("rollback failed", "08006");
                      }
                      rolledBack.incrementAndGet();
                      yield null;
                    }
                    case "unwrap" -> self;
                    case "abort" -> {
                      aborted.incrementAndGet();
                      yield null;
                    }
                    case "close" -> {
                      closed.incrementAndGet();
                      if (failClose) {
                        throw new SQLException("close failed", "08006");
                      }
                      yield null;
                    }
                    case "toString" -> "fake connection";
                    case "hashCode" -> System.identityHashCode(self);
                    case "equals" -> self == args[0];
                    default -> throw new UnsupportedOperationException(method.getName());
                  });
    }

    @Override
    public Connection getConnection(String user, String password) {
      throw new UnsupportedOperationException();
    }

    @Override
    public PrintWriter getLogWriter() {
      return null;
    }

    @Override
    public void setLogWriter(PrintWriter out) {
      // Nothing is logged.
    }

    @Override
    public void setLoginTimeout(int seconds) {
      // No login.
    }

    @Override
    public int getLoginTimeout() {
      return 0;
    }

    @Override
    public Logger getParentLogger() {
      return Logger.getGlobal();
    }

    @Override
    public <T> T unwrap(Class<T> type) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean isWrapperFor(Class<?> type) {
      return false;
    }
  }
}
