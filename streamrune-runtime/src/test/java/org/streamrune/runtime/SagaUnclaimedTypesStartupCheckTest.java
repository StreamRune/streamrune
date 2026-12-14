package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.saga.SagaCommand;
import org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.saga.SagaState;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.test.FaultInjectingSagaStore;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * A start is refused while the saga stores hold a saga that is not over, or a saga dead letter,
 * under a saga type no runner of the process drives, unless the type is listed as another service's
 * or another process holds its lease live ({@link SagaTypeOwnership#requireNoUnclaimedRows}).
 */
class SagaUnclaimedTypesStartupCheckTest {

  record State(SagaStatus status) implements SagaState {}

  /** A saga that declares {@code name}; no test here feeds it an event. */
  record NamedSaga(SagaType sagaType) implements SagaOrchestrator<State>, SagaDecider<State> {
    @Override
    public Class<State> stateType() {
      return State.class;
    }

    @Override
    public State initialState(SagaId sagaId) {
      return new State(SagaStatus.STARTED);
    }

    @Override
    public boolean isStartEvent(EventEnvelope event) {
      return false;
    }

    @Override
    public SagaId extractSagaId(EventEnvelope event) {
      return SagaId.of("unused");
    }

    @Override
    public State evolve(State state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(State state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public List<SagaCommand> compensate(State state, Throwable failure, SagaCommand failed) {
      return List.of();
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofMinutes(5));
    }
  }

  private static final CommandBus KEYED_BUS =
      new CommandBus() {
        @Override
        public boolean supportsIdempotentExecution() {
          return true;
        }

        @Override
        public <C extends Command> CommandResult execute(C command) {
          throw new UnsupportedOperationException();
        }

        @Override
        public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
          throw new UnsupportedOperationException();
        }
      };

  private static final SagaType FULFILLMENT = SagaType.of("fulfillment");
  private static final SagaType REFUND = SagaType.of("refund");
  private static final Instant T0 = Instant.parse("2026-12-14T00:00:00Z");

  private final InMemorySagaStore store = new InMemorySagaStore();
  private final InMemorySagaDeadLetterStore deadLetters = new InMemorySagaDeadLetterStore(store);
  private final Logger log = (Logger) LoggerFactory.getLogger(SagaTypeOwnership.class);
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  private Level levelBefore;

  @BeforeEach
  void captureLogs() {
    levelBefore = log.getLevel();
    log.setLevel(Level.INFO);
    appender.start();
    log.addAppender(appender);
  }

  @AfterEach
  void releaseLogs() {
    log.detachAppender(appender);
    log.setLevel(levelBefore);
  }

  private SagaRunner<State> runner(SagaType name) {
    return SagaRunner.<State>builder()
        .orchestrator(new NamedSaga(name))
        .sagaStore(store)
        .commandBus(KEYED_BUS)
        .sagaDeadLetterStore(deadLetters)
        .forwardFence(false)
        .build();
  }

  private SagaTimeoutRunner<State> stepLockTimeoutRunner(SagaType name) {
    return SagaTimeoutRunner.<State>builder()
        .decider(new NamedSaga(name))
        .sagaStore(store)
        .commandBus(KEYED_BUS)
        .stepLock(new SagaStepLock())
        .build();
  }

  private void row(SagaType type, String id, SagaStatus status) {
    store.create(SagaId.of(id), type, new State(status), status);
  }

  private void deadLetter(SagaType type, SagaId sagaId, long offset) {
    deadLetters.publish(
        new SagaDeadLetterEntry(
            sagaId,
            type,
            GlobalOffset.of(offset),
            EventType.of("Evt"),
            "java.lang.IllegalStateException",
            "boom",
            T0));
  }

  private void check(List<SagaRunner<?>> runners, List<String> otherServiceTypes) {
    SagaTypeOwnership.requireNoUnclaimedRows(
        runners, List.of(), List.of(store), List.of(deadLetters), null, otherServiceTypes);
  }

  private List<String> warnings() {
    return appender.list.stream()
        .filter(e -> e.getLevel() == Level.WARN)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  @Test
  void sagasThatAreNotOverUnderATypeNobodyDrives_refuseTheStart_withTheLineToAdd() {
    row(REFUND, "r-1", SagaStatus.RUNNING);
    row(REFUND, "r-2", SagaStatus.RUNNING);
    row(REFUND, "r-3", SagaStatus.STARTED);
    row(REFUND, "r-4", SagaStatus.COMPLETED);
    deadLetter(REFUND, SagaId.of("r-1"), 10L);
    row(FULFILLMENT, "f-1", SagaStatus.RUNNING);

    assertThatThrownBy(() -> check(List.of(runner(FULFILLMENT)), List.of("billing")))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("refund: STARTED=1, RUNNING=2; saga dead letters\n")
        .hasMessageContaining("No leadership is configured, so no lease of these types was asked")
        .hasMessageContaining("\n  streamrune.saga.other-service-types=billing,refund\n")
        .hasMessageContaining("passes [billing, refund] as otherServiceTypes")
        .hasMessageContaining(
            "the section \"Changing a stored name\" of docs/guide/advanced/type-names.md")
        .message()
        .doesNotContain("fulfillment:");
  }

  @Test
  void eachStatusThatIsNotOver_refusesTheStart() {
    for (SagaStatus status :
        List.of(
            SagaStatus.STARTED, SagaStatus.RUNNING, SagaStatus.COMPENSATING, SagaStatus.FAULTED)) {
      var only = new InMemorySagaStore();
      if (status == SagaStatus.FAULTED) {
        only.create(SagaId.of("r-1"), REFUND, new State(SagaStatus.RUNNING), SagaStatus.RUNNING);
        only.markFaulted(SagaId.of("r-1"), REFUND, 1L);
      } else if (status == SagaStatus.COMPENSATING) {
        only.create(SagaId.of("r-1"), REFUND, new State(SagaStatus.RUNNING), SagaStatus.RUNNING);
        only.claimCompensating(SagaId.of("r-1"), REFUND, new State(status), 1L);
      } else {
        only.create(SagaId.of("r-1"), REFUND, new State(status), status);
      }
      assertThatThrownBy(
              () ->
                  SagaTypeOwnership.requireNoUnclaimedRows(
                      List.of(), List.of(), List.of(only), List.of(), null, List.of()))
          .as(status.name())
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("refund: " + status.name() + "=1");
    }
  }

  @Test
  void aSagaDeadLetterAloneUnderATypeNobodyDrives_refusesTheStart() {
    deadLetter(REFUND, null, 12L);

    assertThatThrownBy(() -> check(List.of(runner(FULFILLMENT)), List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("refund: no saga that is not over; saga dead letters\n")
        .hasMessageContaining("streamrune.saga.other-service-types=refund");
  }

  @Test
  void endedSagasAloneUnderATypeNobodyDrives_areLoggedAtWarn_andTheStartGoesOn() {
    row(REFUND, "r-1", SagaStatus.COMPLETED);
    row(REFUND, "r-2", SagaStatus.COMPENSATED);

    assertThatCode(() -> check(List.of(runner(FULFILLMENT)), List.of())).doesNotThrowAnyException();

    assertThat(warnings())
        .singleElement()
        .satisfies(
            w ->
                assertThat(w)
                    .contains("only ended sagas of the saga type refund")
                    .contains("docs/guide/advanced/type-names.md"));
  }

  @Test
  void aTypeTheAllowListNames_isLeftAlone() {
    row(REFUND, "r-1", SagaStatus.RUNNING);
    deadLetter(REFUND, SagaId.of("r-1"), 10L);

    assertThatCode(() -> check(List.of(runner(FULFILLMENT)), List.of(" refund ")))
        .doesNotThrowAnyException();
    assertThat(warnings()).isEmpty();
  }

  @Test
  void aTypeTheProcessDrives_isLeftAlone() {
    row(REFUND, "r-1", SagaStatus.RUNNING);

    assertThatCode(() -> check(List.of(runner(FULFILLMENT), runner(REFUND)), List.of()))
        .doesNotThrowAnyException();
  }

  /**
   * A live lease of another holder proves a live process of another release drives the type: a
   * replica of the previous release restarting while the next one, which added the type, leads it.
   */
  @Test
  void aTypeWhoseLeaseAnotherHolderHoldsLive_startsWithAWarn_andAnExpiredLeaseDoesNot() {
    row(REFUND, "r-1", SagaStatus.RUNNING);
    var leadership =
        new ScriptedSubscriptionLeadership().heldElsewhere(SubscriptionName.of("saga:refund"));

    assertThatCode(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(store),
                    List.of(deadLetters),
                    leadership,
                    List.of()))
        .doesNotThrowAnyException();
    assertThat(warnings())
        .singleElement()
        .satisfies(w -> assertThat(w).contains("Another process holds the lease saga:refund live"));

    leadership.expireElsewhere(SubscriptionName.of("saga:refund"));
    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(store),
                    List.of(deadLetters),
                    leadership,
                    List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("refund: RUNNING=1")
        .hasMessageContaining("No other process holds the lease saga:<type> of these types live.");
  }

  /**
   * The WARN of a type another process leads says what happens once that process stops: the type is
   * stranded, the health component reports it and the next start is refused.
   */
  @Test
  void theWarnOfALeaseHeldElsewhere_saysWhatHappensWhenThatProcessStops() {
    row(REFUND, "r-1", SagaStatus.RUNNING);
    var leadership =
        new ScriptedSubscriptionLeadership().heldElsewhere(SubscriptionName.of("saga:refund"));

    SagaTypeOwnership.requireNoUnclaimedRows(
        List.of(runner(FULFILLMENT)),
        List.of(),
        List.of(store),
        List.of(deadLetters),
        leadership,
        List.of());

    assertThat(warnings())
        .singleElement()
        .satisfies(
            w ->
                assertThat(w)
                    .contains("(RUNNING=1) of the saga type refund")
                    .contains("When that process stops, nothing drives them")
                    .contains("the health component saga-types, computed when the health is read")
                    .contains("reports DEGRADED once two of its reads a minute apart agree")
                    .contains("the next start of this application is refused")
                    .contains("streamrune.saga.other-service-types"));
  }

  /** The counts are read for the types nothing drives only, and only for the statuses not over. */
  @Test
  void theCountsAreReadForTheTypesNothingDrivesOnly() {
    row(REFUND, "r-1", SagaStatus.RUNNING);
    row(FULFILLMENT, "f-1", SagaStatus.RUNNING);
    List<String> counted = new java.util.ArrayList<>();
    var counting =
        new org.streamrune.test.FaultInjectingSagaStore(store) {
          @Override
          public long countByStatus(SagaType sagaType, SagaStatus status) {
            counted.add(sagaType.value() + "=" + status);
            return super.countByStatus(sagaType, status);
          }
        };

    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(counting),
                    List.of(),
                    null,
                    List.of()))
        .isInstanceOf(IllegalStateException.class);

    assertThat(counted)
        .containsExactlyInAnyOrder(
            "refund=STARTED", "refund=RUNNING", "refund=COMPENSATING", "refund=FAULTED");
  }

  /** A stored value outside the saga name syntax names a type no runner can drive: refused. */
  @Test
  void aStoredValueOutsideTheSagaNameSyntax_refusesTheStart() {
    var odd =
        new org.streamrune.test.FaultInjectingSagaStore(store) {
          @Override
          public java.util.Set<String> storedSagaTypes() {
            return java.util.Set.of("Order Saga");
          }
        };

    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(odd),
                    List.of(),
                    null,
                    List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Order Saga: not a saga type name");
  }

  /** A store that reports its saga types and cannot count them refuses the start. */
  @Test
  void aStoreThatCannotCountTheSagasOfATypeNothingDrives_refusesTheStart() {
    row(REFUND, "r-1", SagaStatus.RUNNING);
    var uncounted =
        new org.streamrune.test.FaultInjectingSagaStore(store) {
          @Override
          public long countByStatus(SagaType sagaType, SagaStatus status) {
            throw new UnsupportedOperationException("no counts");
          }
        };

    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(uncounted),
                    List.of(),
                    null,
                    List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("implements storedSagaTypes but not countByStatus")
        .hasMessageContaining("Implement both.")
        .hasRootCauseMessage("no counts");
  }

  /**
   * One name over two state classes is one name claimed by two sagas: refused between a saga runner
   * and a timeout runner, and between two timeout runners, as between two saga runners.
   */
  @Test
  void aTimeoutRunnerOfAnotherStateClassUnderARunnersName_isRefused() {
    SagaTimeoutRunner<OtherState> other =
        SagaTimeoutRunner.<OtherState>builder()
            .decider(new OtherDecider(REFUND))
            .sagaStore(store)
            .commandBus(KEYED_BUS)
            .stepLock(new SagaStepLock())
            .build();

    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireTimeoutRunnersMatchTheirSagas(
                    List.of(runner(REFUND)), List.of(other)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("The saga type refund is declared over two state classes")
        .hasMessageContaining(OtherState.class.getName())
        .hasMessageContaining(State.class.getName());
    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireTimeoutRunnersMatchTheirSagas(
                    List.of(), List.of(stepLockTimeoutRunner(REFUND), other)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("by the SagaTimeoutRunner of " + NamedSaga.class.getName());
  }

  /** Another saga's state class. */
  record OtherState(SagaStatus status) implements SagaState {}

  /** Another saga's decider that declares {@code name}. */
  record OtherDecider(SagaType sagaType) implements SagaDecider<OtherState> {
    @Override
    public Class<OtherState> stateType() {
      return OtherState.class;
    }

    @Override
    public OtherState initialState(SagaId sagaId) {
      return new OtherState(SagaStatus.STARTED);
    }

    @Override
    public OtherState evolve(OtherState state, EventEnvelope event) {
      return state;
    }

    @Override
    public List<SagaCommand> handle(OtherState state, EventEnvelope event) {
      return List.of();
    }

    @Override
    public Optional<Duration> timeout() {
      return Optional.of(Duration.ofMinutes(5));
    }
  }

  /**
   * The watch reads what the startup check reads, while the process runs: a type another process
   * led at the start is stranded once its lease is gone.
   */
  @Test
  void theWatchReportsATypeStrandedOnceTheLeaseOfAnotherProcessIsGone() {
    row(REFUND, "r-1", SagaStatus.RUNNING);
    var leadership =
        new ScriptedSubscriptionLeadership().heldElsewhere(SubscriptionName.of("saga:refund"));
    SagaTypeWatch watch =
        SagaTypeOwnership.watchUnclaimedRows(
            List.of(runner(FULFILLMENT)),
            List.of(),
            List.of(store),
            List.of(deadLetters),
            leadership,
            List.of());
    var health = new BackgroundRelayHealthContributor();
    health.registerSagaTypeWatch(watch);

    assertThat(watch.stranded()).as("nothing is read before the interval").isEmpty();
    assertThat(health.overallStatus()).isEqualTo(BackgroundRelayHealthContributor.Status.UP);

    leadership.expireElsewhere(SubscriptionName.of("saga:refund"));
    assertThat(health.components())
        .singleElement()
        .satisfies(c -> assertThat(c.name()).isEqualTo("saga-types"));
  }

  /** Without leadership nobody is known to drive the type: the refusal stands. */
  @Test
  void theNoopLeadershipGrantsNoExemption() {
    row(REFUND, "r-1", SagaStatus.RUNNING);

    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(store),
                    List.of(deadLetters),
                    org.streamrune.core.subscription.SubscriptionLeadership.NOOP,
                    List.of()))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void aProcessWithoutASagaStore_runsNoCheck() {
    row(REFUND, "r-1", SagaStatus.RUNNING);

    assertThatCode(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(), List.of(), List.of(), List.of(deadLetters), null, List.of()))
        .doesNotThrowAnyException();
  }

  /** A process that only claims deadlines drives the types of its stepLock timeout runners. */
  @Test
  void inAProcessWithoutASagaRunner_aStepLockTimeoutRunnerDrivesItsType() {
    row(REFUND, "r-1", SagaStatus.RUNNING);
    row(FULFILLMENT, "f-1", SagaStatus.RUNNING);

    assertThatCode(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(),
                    List.of(stepLockTimeoutRunner(REFUND), stepLockTimeoutRunner(FULFILLMENT)),
                    List.of(store),
                    List.of(deadLetters),
                    null,
                    List.of()))
        .doesNotThrowAnyException();
    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(stepLockTimeoutRunner(REFUND)),
                    List.of(store),
                    List.of(deadLetters),
                    null,
                    List.of()))
        .as("beside a SagaRunner, a timeout runner drives nothing on its own")
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("refund: RUNNING=1");
  }

  @Test
  void aStoreThatCannotReportItsSagaTypes_skipsTheCheckWithAWarn() {
    var blind =
        new FaultInjectingSagaStore(store) {
          @Override
          public java.util.Set<String> storedSagaTypes() {
            throw new UnsupportedOperationException("not reported");
          }
        };
    row(REFUND, "r-1", SagaStatus.RUNNING);

    assertThatCode(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(blind),
                    List.of(),
                    null,
                    List.of()))
        .doesNotThrowAnyException();
    assertThat(warnings())
        .singleElement()
        .satisfies(w -> assertThat(w).contains("cannot report its saga types"));
  }

  /**
   * A store whose saga types cannot be read (an unreachable database, a missing schema) refuses the
   * start: the check cannot tell it from a store that holds nothing a release does not drive.
   */
  @Test
  void aStoreWhoseSagaTypesCannotBeRead_refusesTheStart() {
    var unreachable =
        new FaultInjectingSagaStore(store) {
          @Override
          public java.util.Set<String> storedSagaTypes() {
            throw new org.streamrune.core.EventStoreException(
                "Failed to read the stored saga types");
          }
        };
    var unreachableEntries =
        new org.streamrune.test.FaultInjectingSagaDeadLetterStore(deadLetters) {
          @Override
          public java.util.Set<String> storedSagaTypes() {
            throw new org.streamrune.core.EventStoreException(
                "Failed to read the saga types of the saga dead letters");
          }
        };

    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(unreachable),
                    List.of(),
                    null,
                    List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("cannot be read, so the startup check for sagas of a saga type")
        .hasMessageContaining("Failed to read the stored saga types")
        .hasCauseInstanceOf(org.streamrune.core.EventStoreException.class);
    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(store),
                    List.of(unreachableEntries),
                    null,
                    List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Failed to read the saga types of the saga dead letters");
    assertThat(warnings()).isEmpty();
  }

  @Test
  void aTimeoutRunnerOfATypeNoSagaRunnerDrives_isReported() {
    assertThat(
            SagaTypeOwnership.requireTimeoutRunnersMatchTheirSagas(
                List.of(runner(FULFILLMENT)),
                List.of(stepLockTimeoutRunner(FULFILLMENT), stepLockTimeoutRunner(REFUND))))
        .containsExactly(REFUND);
    assertThat(warnings())
        .singleElement()
        .satisfies(w -> assertThat(w).contains("[refund] match no SagaRunner"));

    appender.list.clear();
    assertThat(
            SagaTypeOwnership.requireTimeoutRunnersMatchTheirSagas(
                List.of(), List.of(stepLockTimeoutRunner(REFUND))))
        .containsExactly(REFUND);
    assertThat(warnings()).as("a process without saga runners logs its types at INFO").isEmpty();
    assertThat(appender.list)
        .anySatisfy(
            e -> {
              assertThat(e.getLevel()).isEqualTo(Level.INFO);
              assertThat(e.getFormattedMessage()).contains("[refund]");
            });
  }

  /**
   * The drain-and-switch rule: a saga in flight under the former name refuses the release that
   * renames the saga, until the saga ends under the release that drives the former name and its
   * ended row is retyped (or deleted).
   */
  @Test
  void aSagaInFlightAcrossANameChange_refusesTheReleaseThatRenamesIt_untilDrainedAndRetyped() {
    SagaType former = SagaType.of("order-fulfillment");
    SagaType renamed = SagaType.of("fulfillment");
    row(former, "o-1", SagaStatus.RUNNING);

    assertThatThrownBy(() -> check(List.of(runner(renamed)), List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("order-fulfillment: RUNNING=1\n");

    // (0)-(2): the release that drives the former name ends the saga.
    store.update(
        SagaId.of("o-1"), former, new State(SagaStatus.COMPLETED), SagaStatus.COMPLETED, 1L);
    assertThatCode(() -> check(List.of(runner(renamed)), List.of())).doesNotThrowAnyException();
    assertThat(warnings())
        .singleElement()
        .satisfies(w -> assertThat(w).contains("order-fulfillment"));

    // (3): the ended row retyped; nothing is left under the former name.
    store.delete(SagaId.of("o-1"), former);
    row(renamed, "o-1", SagaStatus.COMPLETED);
    appender.list.clear();
    assertThatCode(() -> check(List.of(runner(renamed)), List.of())).doesNotThrowAnyException();
    assertThat(warnings()).isEmpty();
  }

  @Test
  void theCheckReadsTheStoresOnly() {
    row(REFUND, "r-1", SagaStatus.RUNNING);
    SagaStore before = store;
    try {
      check(List.of(runner(FULFILLMENT)), List.of());
    } catch (IllegalStateException expected) {
      // refused
    }
    assertThat(before.storedSagaTypes()).containsExactly("refund");
    assertThat(before.countByStatus(REFUND, SagaStatus.RUNNING)).isEqualTo(1L);
    assertThat(deadLetters.storedSagaTypes()).isEmpty();
  }

  /**
   * Every store the runners use is read, and every store given, each once: a saga of a type nothing
   * drives in a second saga store, or a dead letter in a second dead-letter store, refuses the
   * start whichever store the configuration calls the default.
   */
  @Test
  void everyStoreTheRunnersUseAndEveryStoreGiven_isRead() {
    var otherStore = new InMemorySagaStore();
    var otherDeadLetters = new InMemorySagaDeadLetterStore(otherStore);
    otherStore.create(SagaId.of("r-1"), REFUND, new State(SagaStatus.RUNNING), SagaStatus.RUNNING);

    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(otherStore),
                    List.of(),
                    null,
                    List.of()))
        .as("a second saga store given beside the runner's")
        .hasMessageContaining("refund: RUNNING=1\n");

    otherStore.delete(SagaId.of("r-1"), REFUND);
    otherDeadLetters.publish(
        new SagaDeadLetterEntry(
            null,
            REFUND,
            GlobalOffset.of(9L),
            EventType.of("Evt"),
            "java.lang.IllegalStateException",
            "boom",
            T0));
    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(),
                    List.of(otherDeadLetters, deadLetters),
                    null,
                    List.of()))
        .as("a second dead-letter store, neither of them the default")
        .hasMessageContaining("refund: no saga that is not over; saga dead letters\n");

    deadLetter(REFUND, SagaId.of("r-2"), 3L);
    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)), List.of(), List.of(), List.of(), null, List.of()))
        .as("the runner's own dead-letter store, with no store given")
        .hasMessageContaining("refund: no saga that is not over; saga dead letters\n");
  }

  /** Two saga stores over the same rows are read once: the store given in place of the runner's. */
  @Test
  void twoStoresOverTheSameRows_areReadOnce() {
    row(REFUND, "r-1", SagaStatus.COMPLETED);
    List<String> reads = new java.util.ArrayList<>();
    var wrapper =
        new org.streamrune.test.FaultInjectingSagaStore(store) {
          @Override
          public java.util.Set<String> storedSagaTypes() {
            reads.add("wrapper");
            return super.storedSagaTypes();
          }
        };

    SagaTypeOwnership.requireNoUnclaimedRows(
        List.of(runner(FULFILLMENT)), List.of(), List.of(wrapper), List.of(), null, List.of());

    assertThat(reads).containsExactly("wrapper");
  }

  /** A process with no saga store and no driver keeps no sagas: no check. */
  @Test
  void aProcessWithNoStoreAndNoDriver_runsNoCheck() {
    assertThatCode(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(), List.of(), List.of(), List.of(), null, List.of()))
        .doesNotThrowAnyException();
  }

  /**
   * A type a runner drives in one store is checked in a second store no runner of it reads: its
   * sagas there wait for nothing in this process.
   */
  @Test
  void aDrivenTypeWaitingInAStoreNoRunnerOfItReads_refusesTheStart() {
    var otherStore = new InMemorySagaStore();
    otherStore.create(
        SagaId.of("f-9"), FULFILLMENT, new State(SagaStatus.RUNNING), SagaStatus.RUNNING);
    row(FULFILLMENT, "f-1", SagaStatus.RUNNING);

    assertThatThrownBy(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(otherStore),
                    List.of(),
                    null,
                    List.of()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(
            "fulfillment: RUNNING=1 in a saga store no SagaRunner of fulfillment reads (build its"
                + " runner over that store, or move the rows to the store its runner reads)\n")
        .message()
        .doesNotContain("No leadership is configured");
    assertThatCode(
            () ->
                SagaTypeOwnership.requireNoUnclaimedRows(
                    List.of(runner(FULFILLMENT)),
                    List.of(),
                    List.of(store),
                    List.of(),
                    null,
                    List.of()))
        .as("the runner's own store")
        .doesNotThrowAnyException();
  }
}
