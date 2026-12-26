package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationConfig;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonPOJOBuilder;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.DeadLetterRetryPolicy;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.DomainException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.crypto.CryptoMappingException;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.metrics.MetricNames;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.DeadLetterRetryRunner.RetryOutcome;
import org.streamrune.test.FaultInjectingDeadLetterQueue;
import org.streamrune.test.FaultSchedule;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InjectedFaultException;
import org.streamrune.test.MutableClock;
import org.streamrune.test.RecordingStreamRuneMetrics;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * A dead-letter replay that ends for a cause outside the command ({@link
 * RetryOutcome#NOT_COUNTED}): an open circuit breaker, a veto, an outage of the store or the key
 * store, a payload with a field this release does not know. The entry keeps its attempt count and
 * is replayed again after its backoff; a replay the command itself failed counts, whatever preceded
 * it.
 *
 * <p><b>Crash points.</b> A crash before the dispatch leaves the entry as it was. A crash after the
 * command committed and before the entry is discarded leaves the entry, and the next replay runs
 * under the same key, which the inbox answers. A crash before the write that records an uncounted
 * replay leaves the entry at the head of the order for the next poll; a crash after it leaves the
 * entry behind the others until its backoff has passed. Every re-run converges.
 */
@Timeout(60)
class DeadLetterRetryNotCountedTest {

  private static final AggregateType STOCK = AggregateType.of("stock");
  private static final Instant START = Instant.parse("2026-01-01T00:00:00Z");
  private static final Duration MINUTE = Duration.ofMinutes(1);

  private final MutableClock clock = MutableClock.startingAt(START);
  private final InMemoryDeadLetterQueue queue = new InMemoryDeadLetterQueue(clock);
  private final RecordingStreamRuneMetrics metrics = new RecordingStreamRuneMetrics();
  private final ObjectMapper objectMapper = new ObjectMapper();

  record Reserve(String item) implements Command {}

  record Reserved(String item) implements DomainEvent {}

  record Stock() implements AggregateState {}

  /** A bus with an inbox that answers each keyed execution with what {@code answer} gives. */
  private static final class ScriptedBus implements CommandBus {
    private final List<String> items = new ArrayList<>();
    private Function<Reserve, CommandResult> answer;

    ScriptedBus(Function<Reserve, CommandResult> answer) {
      this.answer = answer;
    }

    @Override
    public boolean supportsIdempotentExecution() {
      return true;
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      throw new UnsupportedOperationException("a keyed entry is replayed under its key");
    }

    @Override
    public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
      items.add(((Reserve) command).item());
      return answer.apply((Reserve) command);
    }
  }

  private static CommandBus.CommandResult success(Reserve command) {
    return new CommandBus.CommandResult(
        List.of(),
        StreamId.of(STOCK, AggregateId.of(command.item())),
        Version.initial(),
        List.of());
  }

  private static CommandBus.CommandResult veto(Reserve command) {
    return new CommandBus.CommandResult(
        List.of(),
        StreamId.of(STOCK, AggregateId.of(command.item())),
        Version.initial(),
        List.of(),
        List.of(),
        "Maintenance",
        CommandBus.ShortCircuitReason.VETOED);
  }

  private static ScriptedBus failing(RuntimeException failure) {
    return new ScriptedBus(
        command -> {
          throw failure;
        });
  }

  private static RuntimeException storeOutage() {
    return new EventStoreException(
        "append failed", new SQLException("connection refused", "08001"));
  }

  private static DeadLetterRetryPolicy policy(int maxRetries, boolean discard) {
    return new DeadLetterRetryPolicy(
        maxRetries, Duration.ZERO, 1.0, discard, DeadLetterRetryPolicy.UnkeyedReplay.OPERATOR_ONLY);
  }

  private DeadLetterRetryRunner.Builder runner(CommandBus bus) {
    return DeadLetterRetryRunner.builder()
        .deadLetterQueue(queue)
        .commandBus(bus)
        .objectMapper(objectMapper)
        .policy(policy(3, false))
        .pollInterval(MINUTE)
        .clock(clock)
        .metrics(metrics)
        .commandTypeRegistry(DeadLetterRetryRunnerTest.typesOf(Reserve.class));
  }

  private CommandId entry(String item) {
    return entry(item, "{\"item\":\"" + item + "\"}");
  }

  private CommandId entry(String item, String payload) {
    return entry("Reserve", item, payload);
  }

  private CommandId entry(String commandType, String item, String payload) {
    CommandId id = CommandId.of("cmd-" + item);
    queue.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            payload,
            commandType,
            id,
            StreamId.of(STOCK, AggregateId.of(item)),
            "java.lang.RuntimeException",
            "failed",
            1,
            clock.instant(),
            null,
            null,
            null,
            IdempotencyKey.of("key-" + item)));
    return id;
  }

  private int attempts(CommandId id) {
    return queue.find(id).orElseThrow().dlqAttempts();
  }

  private void poll(DeadLetterRetryRunner runner, int polls) {
    for (int i = 0; i < polls; i++) {
      clock.advance(MINUTE);
      runner.pollCycle();
    }
  }

  // ---- what is not counted -------------------------------------------------------------------

  /** The breaker opens on the real command bus, and the entry outlives more polls than retries. */
  @Test
  void anOpenCircuitCountsNoAttempt_andTheEntryIsReplayedOnceItCloses() {
    EventTypeRegistry types =
        SimpleEventTypeRegistry.builder()
            .registerEvent(Reserved.class)
            .registerState("Stock", Stock.class)
            .build();
    var inbox = new InMemoryCommandInbox();
    var store = new InMemoryEventStore(types).withCommandInbox(inbox);
    var broken = new AtomicBoolean(true);
    var bus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(types)
            .eventStore(store)
            .commandInbox(inbox)
            .retryPolicy(new org.streamrune.core.RetryPolicy(1, Duration.ZERO, 1.0))
            .interceptors(
                new CircuitBreakerCommandInterceptor(
                    1,
                    Duration.ofMinutes(8),
                    Duration.ofMinutes(8),
                    CircuitBreakerCommandInterceptor.INFRASTRUCTURE_FAILURES,
                    () -> Duration.between(START, clock.instant()).toNanos()))
            .register(
                STOCK,
                Reserve.class,
                c -> AggregateId.of(c.item()),
                new Decider<Reserve, Stock, Reserved>() {
                  @Override
                  public Stock initialState() {
                    return new Stock();
                  }

                  @Override
                  public List<Reserved> decide(Reserve command, Stock state) {
                    if (broken.get()) {
                      throw storeOutage();
                    }
                    return List.of(new Reserved(command.item()));
                  }

                  @Override
                  public Stock evolve(Stock state, Reserved event) {
                    return state;
                  }
                })
            .build();
    try (bus) {
      assertThatThrownBy(() -> bus.execute(new Reserve("other"))).isNotNull(); // opens it
      broken.set(false);
      CommandId id = entry("S");
      var runner = runner(bus).build();

      poll(runner, 5);

      assertThat(attempts(id)).isZero();
      assertThat(runner.retry(id)).isEqualTo(RetryOutcome.NOT_COUNTED);
      assertThat(notCounted("circuit_open")).isEqualTo(6);
      assertThat(metrics.count(MetricNames.DLQ_EXHAUSTED)).isZero();

      poll(runner, 5);

      assertThat(queue.find(id)).as("replayed once the circuit lets a probe through").isEmpty();
      assertThat(store.load(StreamId.of(STOCK, AggregateId.of("S"))).events()).hasSize(1);
    }
  }

  @Test
  void vetoesAndOutagesCountNoAttempt_andNeverDiscardTheCommand() {
    List<ScriptedBus> buses =
        List.of(
            new ScriptedBus(DeadLetterRetryNotCountedTest::veto),
            failing(storeOutage()),
            failing(new RuntimeException(new SQLException("Sorry, acquisition timeout!"))),
            failing(new CryptoOperationException("the key store does not answer")));
    for (int i = 0; i < buses.size(); i++) {
      CommandId id = entry("S" + i);
      var runner = runner(buses.get(i)).policy(policy(1, true)).build();

      poll(runner, 5);

      assertThat(attempts(id)).as("bus %d", i).isZero();
      assertThat(queue.find(id).orElseThrow().lastAttemptAt()).isEqualTo(clock.instant());
      assertThat(buses.get(i).items).as("bus %d", i).hasSize(5);
      queue.discard(id);
    }
    assertThat(metrics.count(MetricNames.DLQ_EXHAUSTED)).isZero();
    assertThat(notCounted("vetoed")).isEqualTo(5);
    assertThat(notCounted("outage")).isEqualTo(15);
  }

  @Test
  void aPayloadWithAFieldThisReleaseDoesNotKnowCountsNoAttempt_andAnyOtherUnreadablePayloadDoes() {
    var bus = new ScriptedBus(DeadLetterRetryNotCountedTest::success);
    CommandId newer = entry("S", "{\"item\":\"S\",\"warehouse\":\"W\"}");
    CommandId unreadable = entry("T", "{\"item\":[]}");
    var runner = runner(bus).build();

    poll(runner, 2);

    assertThat(attempts(newer)).isZero();
    assertThat(attempts(unreadable)).isEqualTo(2);
    assertThat(bus.items).isEmpty();
    assertThat(runner.retry(newer)).isEqualTo(RetryOutcome.NOT_COUNTED);
    assertThat(notCounted("payload")).isEqualTo(3);
  }

  /** The class writes {@code bulk} and does not read it back: no release replays such an entry. */
  record Restock(String item, int quantity) implements Command {
    public boolean isBulk() {
      return quantity > 100;
    }
  }

  @Test
  void aPayloadTheCommandClassWritesAndCannotReadIsCountedAndExhausted() throws Exception {
    CommandId id = entry("Restock", "S", objectMapper.writeValueAsString(new Restock("S", 500)));
    CommandId newer = entry("Restock", "T", "{\"item\":\"T\",\"quantity\":1,\"warehouse\":\"W\"}");
    var runner =
        runner(new ScriptedBus(DeadLetterRetryNotCountedTest::success))
            .commandTypeRegistry(DeadLetterRetryRunnerTest.typesOf(Restock.class))
            .build();

    poll(runner, 5);

    assertThat(attempts(id)).isEqualTo(3);
    assertThat(metrics.count(MetricNames.DLQ_EXHAUSTED)).isEqualTo(1);
    assertThat(attempts(newer)).isZero();
  }

  /** Writes a field by a name no property of the class has. */
  static final class AnyGetter implements Command {
    public String item = "S";

    @JsonAnyGetter
    public Map<String, Object> extra() {
      return Map.of("bulk", true);
    }
  }

  /** Read through its builder, which refuses the field the class writes. */
  @JsonDeserialize(builder = Built.Builder.class)
  static final class Built implements Command {
    public String getItem() {
      return "S";
    }

    public boolean isBulk() {
      return true;
    }

    @JsonPOJOBuilder(withPrefix = "")
    static final class Builder {
      public Builder item(String item) {
        return this;
      }

      public Built build() {
        return new Built();
      }
    }
  }

  @Test
  void aFieldTheClassWritesByAnAnyGetterOrReadsThroughABuilderIsTakenForAnUnknownOne()
      throws Exception {
    for (Command command : List.of(new AnyGetter(), new Built())) {
      String type = command.getClass().getSimpleName();
      CommandId id = entry(type, type, objectMapper.writeValueAsString(command));
      var runner =
          runner(new ScriptedBus(DeadLetterRetryNotCountedTest::success))
              .commandTypeRegistry(DeadLetterRetryRunnerTest.typesOf(command.getClass()))
              .build();

      assertThat(runner.retry(id)).as(type).isEqualTo(RetryOutcome.NOT_COUNTED);
    }
    assertThat(notCounted("payload")).isEqualTo(2);
  }

  @Test
  void aClassTheMapperCannotDescribeIsCounted_andThePollGoesOn() {
    var broken = new AtomicBoolean();
    var mapper =
        new ObjectMapper() {
          @Override
          public SerializationConfig getSerializationConfig() {
            if (broken.get()) {
              throw new IllegalStateException("no description");
            }
            return super.getSerializationConfig();
          }
        };
    CommandId unknown = entry("S", "{\"item\":\"S\",\"warehouse\":\"W\"}");
    clock.advance(Duration.ofSeconds(1));
    CommandId next = entry("T");
    var runner =
        runner(new ScriptedBus(DeadLetterRetryNotCountedTest::success))
            .objectMapper(mapper)
            .build();
    broken.set(true);

    poll(runner, 1);

    assertThat(attempts(unknown)).isEqualTo(1);
    assertThat(queue.find(next)).isEmpty();
  }

  @Test
  void aFailureOfTheDatabaseThatPassesOnItsOwnCountsNoAttempt() {
    List<SQLException> passing =
        List.of(
            new SQLException("connection lost", "08006"),
            new SQLException("deadlock", "40P01"),
            new SQLException("too many connections", "53300"),
            new SQLException("lock timeout", "55P03"),
            new SQLException("statement cancelled", "57014"),
            new SQLException("shutting down", "57P01"),
            new SQLException("I/O error", "58030"),
            new SQLException("password refused", "28P01"),
            new SQLException("the primary became a replica", "25006"),
            new SQLException("out of memory", "53200"),
            new SQLException("a limit of the server", "53400"),
            new SQLException("Sorry, acquisition timeout!"),
            new SQLNonTransientConnectionException("closed"),
            new SQLTransientConnectionException("pool timeout"),
            new SQLTimeoutException("query timeout"),
            new SQLRecoverableException("reconnect"),
            new SQLException("SQLITE_BUSY", null, 5),
            new SQLException("SQLITE_LOCKED_SHAREDCACHE", null, 262),
            new SQLException("SQLITE_IOERR_READ", null, 266),
            new SQLException("SQLITE_NOMEM", null, 7),
            new SQLException("SQLITE_FULL", null, 13),
            new SQLException("SQLITE_CANTOPEN", null, 14));
    for (SQLException failure : passing) {
      assertThat(outcomeOf(failure)).as("%s", failure).isEqualTo(RetryOutcome.NOT_COUNTED);
    }
    assertThat(notCounted("outage")).isEqualTo(passing.size());
  }

  @Test
  void aStatementTheDatabaseRefusesIsCounted() {
    List<SQLException> refused =
        List.of(
            new SQLException("syntax error", "42601"),
            new SQLException("missing table", "42P01"),
            new SQLException("program limit", "54000"),
            new SQLException("object in use", "55006"),
            new SQLException("RAISE", "P0001"),
            new SQLException("internal error", "XX000"),
            new SQLException("SQLITE_ERROR", null, 1),
            new SQLException("SQLITE_CONSTRAINT_UNIQUE", null, 2067),
            new SQLException("no state and no code"));
    for (SQLException failure : refused) {
      assertThat(outcomeOf(failure)).as("%s", failure).isEqualTo(RetryOutcome.FAILED);
    }
    assertThat(
            outcomeOf(new CryptoOperationException("key table", new SQLException("gone", "42P01"))))
        .isEqualTo(RetryOutcome.FAILED);
    assertThat(notCounted("outage")).isZero();
  }

  private RetryOutcome outcomeOf(Exception cause) {
    CommandId id = entry("S");
    var failure =
        cause instanceof CryptoOperationException crypto
            ? crypto
            : new EventStoreException("append failed", cause);
    RetryOutcome outcome = runner(failing(failure)).build().retry(id);
    assertThat(attempts(id)).isEqualTo(outcome == RetryOutcome.FAILED ? 1 : 0);
    queue.discard(id);
    return outcome;
  }

  private long notCounted(String reason) {
    return metrics.count(MetricNames.DLQ_NOT_COUNTED, MetricNames.TAG_REASON, reason);
  }

  // ---- what is still counted -----------------------------------------------------------------

  @Test
  void aPermanentFailureAfterAnOutageIsCountedAndExhaustsTheEntry() {
    var bus = failing(storeOutage());
    CommandId id = entry("S");
    var runner = runner(bus).build();
    poll(runner, 4);
    assertThat(attempts(id)).isZero();

    bus.answer =
        command -> {
          throw new IllegalStateException("the decider is broken");
        };
    poll(runner, 5);

    assertThat(attempts(id)).isEqualTo(3);
    assertThat(bus.items).as("four in the outage, three counted, none after").hasSize(7);
    assertThat(metrics.count(MetricNames.DLQ_EXHAUSTED)).isEqualTo(1);
  }

  @Test
  void aFailureThatIsNoProofOfAnOutageIsCounted() {
    var rejection = new DomainException("out of stock");
    rejection.initCause(new SQLException("connection refused", "08001"));
    List<RuntimeException> failures =
        List.of(
            new NullPointerException("bug"),
            new EventStoreException("no cause"),
            new RuntimeException(new SQLException("duplicate key", "23505")),
            new CryptoMappingException("the blob is damaged"),
            rejection);
    for (int i = 0; i < failures.size(); i++) {
      CommandId id = entry("S" + i);
      var runner = runner(failing(failures.get(i))).build();

      assertThat(runner.retry(id)).as("%s", failures.get(i)).isEqualTo(RetryOutcome.FAILED);
      assertThat(attempts(id)).isEqualTo(1);
    }
  }

  // ---- other entries, and the end ------------------------------------------------------------

  /** An outage takes the batch's only slot, a veto takes none; neither holds the others back. */
  @Test
  void anEntryThatIsNeverCountedDoesNotStarveTheOthers() {
    for (Function<Reserve, CommandBus.CommandResult> stuck :
        List.<Function<Reserve, CommandBus.CommandResult>>of(
            DeadLetterRetryNotCountedTest::veto,
            command -> {
              throw storeOutage();
            })) {
      var bus =
          new ScriptedBus(
              command -> command.item().equals("stuck") ? stuck.apply(command) : success(command));
      CommandId stuckId = entry("stuck");
      clock.advance(Duration.ofSeconds(1));
      entry("first");
      clock.advance(Duration.ofSeconds(1));
      entry("second");
      var runner = runner(bus).batchSize(1).build();

      poll(runner, 4);

      assertThat(bus.items).contains("first", "second");
      assertThat(queue.all()).singleElement().returns(stuckId, e -> e.commandId());
      assertThat(attempts(stuckId)).isZero();
      queue.discard(stuckId);
    }
  }

  @Test
  void aVetoTakesNoSlotOfTheBatch_andAnOutageTakesOne() {
    for (boolean outage : new boolean[] {false, true}) {
      var bus =
          new ScriptedBus(
              command -> {
                if (command.item().equals("other")) {
                  return success(command);
                }
                if (outage) {
                  throw storeOutage();
                }
                return veto(command);
              });
      CommandId stuck = entry("stuck");
      clock.advance(Duration.ofSeconds(1));
      CommandId other = entry("other");

      poll(runner(bus).batchSize(1).build(), 1);

      assertThat(bus.items)
          .as("one poll, outage=%s", outage)
          .isEqualTo(outage ? List.of("stuck") : List.of("stuck", "other"));
      queue.discard(stuck);
      queue.discard(other);
    }
  }

  @Test
  void theInboxWindowEndsTheReplaysOfAnEntryThatIsNeverCounted_andAnOperatorIsTold() {
    var bus = failing(storeOutage());
    CommandId id = entry("S");
    var runner = runner(bus).inboxRetentionMaxAge(Duration.ofMinutes(10)).build();

    poll(runner, 10);
    int replays = bus.items.size();
    poll(runner, 5);

    assertThat(replays).isEqualTo(10);
    assertThat(bus.items).as("no replay past the window").hasSize(replays);
    assertThat(attempts(id)).isZero();
    assertThat(queue.countAwaitingOperator(3, true, clock.instant().minus(Duration.ofMinutes(10))))
        .isEqualTo(1);
  }

  /** A runner built by hand takes the window its bus was given. */
  @Test
  void aRunnerThatIsNotToldTheWindowTakesTheOneOfItsBus() {
    Duration window = Duration.ofMinutes(10);
    var types =
        SimpleEventTypeRegistry.builder()
            .registerEvent(Reserved.class)
            .registerState("Stock", Stock.class)
            .build();
    var inbox = new InMemoryCommandInbox();
    var bus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(types)
            .eventStore(new InMemoryEventStore(types).withCommandInbox(inbox))
            .commandInbox(inbox)
            .inboxRetentionMaxAge(window)
            .deadLetterRetryPolicy(policy(3, false))
            .build();
    try (bus) {
      var told = runner(bus).commandTypeRegistry(null);

      assertThat(told.build().inboxRetentionMaxAge()).isEqualTo(window);
      assertThat(warningsDuring(() -> startAndClose(told))).isEmpty();
      assertThat(told.inboxRetentionMaxAge(Duration.ofMinutes(5)).build().inboxRetentionMaxAge())
          .isEqualTo(Duration.ofMinutes(5));
      assertThat(told.inboxRetentionMaxAge(Duration.ZERO).build().inboxRetentionMaxAge()).isNull();
    }
  }

  @Test
  void aBusThatIsToldItsInboxIsNeverPrunedHasStatedItsWindow() {
    var types = SimpleEventTypeRegistry.builder().registerEvent(Reserved.class).build();
    var inbox = new InMemoryCommandInbox();
    var bus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(types)
            .eventStore(new InMemoryEventStore(types).withCommandInbox(inbox))
            .commandInbox(inbox)
            .deadLetterRetryPolicy(policy(3, false));
    try (var silent = bus.build();
        var told = bus.inboxRetentionMaxAge(Duration.ZERO).build()) {
      assertThat(warningsDuring(() -> startAndClose(runner(told).commandTypeRegistry(null))))
          .isEmpty();
      assertThat(warningsDuring(() -> startAndClose(runner(silent).commandTypeRegistry(null))))
          .hasSize(1);
    }
  }

  @Test
  void aStartThatDoesNotKnowTheInboxWindowSaysSoOnce_andOneThatKnowsItDoesNot() {
    var bus = new ScriptedBus(DeadLetterRetryNotCountedTest::success);

    assertThat(warningsDuring(() -> startAndClose(runner(bus))))
        .singleElement()
        .satisfies(line -> assertThat(line).contains("inboxRetentionMaxAge", "Duration.ZERO"));
    assertThat(
            warningsDuring(
                () -> {
                  startAndClose(runner(bus).inboxRetentionMaxAge(Duration.ofDays(7)));
                  startAndClose(runner(bus).inboxRetentionMaxAge(Duration.ZERO));
                }))
        .isEmpty();
  }

  private static void startAndClose(DeadLetterRetryRunner.Builder builder) {
    try (var runner = builder.build()) {
      runner.start();
    }
  }

  @Test
  void theDeadLetterRetentionDeletesAnEntryThatIsNeverCounted() {
    CommandId id = entry("S");
    var runner = runner(failing(storeOutage())).build();
    poll(runner, 5);

    assertThat(queue.deleteOlderThan(clock.instant().minus(MINUTE), () -> false)).isEqualTo(1);
    assertThat(queue.find(id)).isEmpty();
  }

  @Test
  void aPollNamesTheCausesInOneWarning() {
    entry("veto");
    clock.advance(Duration.ofSeconds(1));
    entry("outage");
    var bus =
        new ScriptedBus(
            command -> {
              if (command.item().equals("veto")) {
                return veto(command);
              }
              throw storeOutage();
            });
    var runner = runner(bus).build();

    List<String> warnings = warningsDuring(() -> poll(runner, 1));

    assertThat(warnings)
        .singleElement()
        .satisfies(
            line ->
                assertThat(line)
                    .contains("2 DLQ replays")
                    .contains("vetoed by an interceptor (1)")
                    .contains("the store or the key store is not available (1)")
                    .containsOnlyOnce("Reserve")
                    .contains(MetricNames.DLQ_NOT_COUNTED)
                    .contains("append failed"));
  }

  // ---- crash points --------------------------------------------------------------------------

  @Test
  void aFailedWriteOfAnUncountedReplayLeavesTheEntryAsItWas_andTheNextPollReplaysIt() {
    var faults = FaultSchedule.none();
    var bus = new ScriptedBus(DeadLetterRetryNotCountedTest::veto);
    CommandId id = entry("S");
    var runner =
        runner(bus).deadLetterQueue(new FaultInjectingDeadLetterQueue(queue, faults)).build();
    faults.failOnce("updateAttempts");
    clock.advance(MINUTE);

    assertThatThrownBy(runner::pollCycle).isInstanceOf(InjectedFaultException.class);
    assertThat(queue.find(id).orElseThrow().lastAttemptAt()).isNull();

    bus.answer = DeadLetterRetryNotCountedTest::success;
    poll(runner, 1);
    assertThat(queue.find(id)).isEmpty();
  }

  @Test
  void aCrashAfterTheWriteOfAnUncountedReplayLeavesTheEntryUncounted_andALaterPollReplaysIt() {
    var faults = FaultSchedule.none();
    var bus = failing(storeOutage());
    CommandId id = entry("S");
    var runner =
        runner(bus).deadLetterQueue(new FaultInjectingDeadLetterQueue(queue, faults)).build();
    faults.crashAfter("updateAttempts");
    clock.advance(MINUTE);

    assertThatThrownBy(runner::pollCycle).isInstanceOf(InjectedFaultException.class);
    assertThat(attempts(id)).isZero();
    assertThat(queue.find(id).orElseThrow().lastAttemptAt()).isEqualTo(clock.instant());

    bus.answer = DeadLetterRetryNotCountedTest::success;
    poll(runner, 1);
    assertThat(queue.find(id)).isEmpty();
  }

  // ---- stop, interrupt and lease -------------------------------------------------------------

  /** Records whether an interrupt was pending when the queue was written. */
  private static final class InterruptWatchingQueue extends FaultInjectingDeadLetterQueue {
    private final List<String> writes = new ArrayList<>();

    InterruptWatchingQueue(DeadLetterQueue delegate) {
      super(delegate);
    }

    @Override
    public void discard(CommandId commandId) {
      writes.add("discard interrupted=" + Thread.currentThread().isInterrupted());
      super.discard(commandId);
    }

    @Override
    public void updateAttempts(CommandId commandId, int attempts, Instant lastAttemptAt) {
      writes.add("updateAttempts interrupted=" + Thread.currentThread().isInterrupted());
      super.updateAttempts(commandId, attempts, lastAttemptAt);
    }
  }

  @Test
  void aStopThatFailsTheReplayWritesNothing() throws Exception {
    var watched = new InterruptWatchingQueue(queue);
    var replaying = new CountDownLatch(1);
    var bus =
        new ScriptedBus(
            command -> {
              replaying.countDown();
              try {
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              throw new IllegalStateException("interrupted");
            });
    CommandId id = entry("S");
    clock.advance(MINUTE);
    var runner = runner(bus).deadLetterQueue(watched).build();
    runner.start();
    assertThat(replaying.await(10, TimeUnit.SECONDS)).isTrue();

    runner.close();

    assertThat(watched.writes).isEmpty();
    assertThat(attempts(id)).isZero();
    assertThat(queue.find(id).orElseThrow().lastAttemptAt()).isNull();
  }

  @Test
  void aStopDuringAReplayThatCommitsDiscardsTheEntryWithoutTheInterrupt() throws Exception {
    var watched = new InterruptWatchingQueue(queue);
    var replaying = new CountDownLatch(1);
    var bus =
        new ScriptedBus(
            command -> {
              replaying.countDown();
              try {
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              return success(command);
            });
    CommandId id = entry("S");
    clock.advance(MINUTE);
    var runner = runner(bus).deadLetterQueue(watched).build();
    runner.start();
    assertThat(replaying.await(10, TimeUnit.SECONDS)).isTrue();

    runner.close();

    assertThat(watched.writes).containsExactly("discard interrupted=false");
    assertThat(queue.find(id)).isEmpty();
  }

  @Test
  void aRetryOnDemandWhoseCommandLeavesTheThreadInterruptedRecordsItsOutcome() {
    var watched = new InterruptWatchingQueue(queue);
    CommandId id = entry("S");
    var bus =
        new ScriptedBus(
            command -> {
              Thread.currentThread().interrupt();
              throw new IllegalStateException("broken");
            });

    RetryOutcome outcome = runner(bus).deadLetterQueue(watched).build().retry(id);

    assertThat(outcome).isEqualTo(RetryOutcome.FAILED);
    assertThat(watched.writes).containsExactly("updateAttempts interrupted=false");
  }

  @Test
  void aPollThreadThatDiesGivesTheLeaseBack() {
    var leadership = ScriptedSubscriptionLeadership.granting();
    var died = new AtomicReference<Thread>();
    var bus =
        new ScriptedBus(
            command -> {
              died.set(Thread.currentThread());
              throw new AssertionError("a bug that is no exception");
            });
    entry("S");
    clock.advance(MINUTE);
    var runner = runner(bus).leadership(leadership).build();
    runner.start();
    while (runner.isRunning()) {
      Thread.onSpinWait();
    }

    assertThat(died.get()).isNotNull();
    assertThat(leadership.resignations()).isEqualTo(1);
    runner.close();
  }

  private static List<String> warningsDuring(Runnable body) {
    var logger =
        (ch.qos.logback.classic.Logger)
            org.slf4j.LoggerFactory.getLogger(DeadLetterRetryRunner.class);
    var appender = new ch.qos.logback.core.read.ListAppender<ILoggingEvent>();
    appender.start();
    logger.addAppender(appender);
    try {
      body.run();
    } finally {
      logger.detachAppender(appender);
    }
    return appender.list.stream()
        .filter(e -> e.getLevel().isGreaterOrEqual(Level.WARN))
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }
}
