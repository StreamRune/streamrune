package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.NamingQuarantineFixtures.BROKEN;
import static org.streamrune.runtime.NamingQuarantineFixtures.CUSTOMERS;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.ORDERS;
import static org.streamrune.runtime.NamingQuarantineFixtures.PAYMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.SAGA_TYPE;
import static org.streamrune.runtime.NamingQuarantineFixtures.SHIPMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.STOCK;
import static org.streamrune.runtime.NamingQuarantineFixtures.sagaId;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandAuthorizationPolicy;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.RequireRole;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.UserAuthority;
import org.streamrune.core.UserRoleResolver;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.UserId;
import org.streamrune.runtime.NamingQuarantineFixtures.Empty;
import org.streamrune.runtime.NamingQuarantineFixtures.FlowState;
import org.streamrune.runtime.NamingQuarantineFixtures.NotifyCustomer;
import org.streamrune.runtime.NamingQuarantineFixtures.OpenShipment;
import org.streamrune.runtime.NamingQuarantineFixtures.PaymentRefunded;
import org.streamrune.runtime.NamingQuarantineFixtures.PlaceOrder;
import org.streamrune.runtime.NamingQuarantineFixtures.RefundPayment;
import org.streamrune.runtime.NamingQuarantineFixtures.ReserveStock;
import org.streamrune.runtime.NamingQuarantineFixtures.ShipOrder;
import org.streamrune.runtime.NamingQuarantineFixtures.World;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryEventStore;

/**
 * Where the saga system principal reaches, flow by flow. Every saga command is gated by a policy
 * that refuses a caller without a user, so a saga's own command runs only as the saga principal: on
 * every path the framework dispatches it on, and when a decorator in front of the bus dispatches it
 * again after its dispatch returned. A command dispatched while it runs — from an interceptor, an
 * inline projection, asynchronously, on a second bus, re-entrantly, or a decorator's own command
 * under the saga's key — is refused. Each test states the saga's status, what was stored for the
 * nested command, how many times each decider decided, and the dead-letter count.
 */
class SagaSystemPrincipalScopeTest {

  @RequireRole("ADMIN")
  public record GuardedRefund(String id) implements Command {}

  /** A command no gate refuses, whose decider fails with a failure the dead letter queue takes. */
  public record FailingAudit(String id) implements Command {}

  /** What each flow leaves: the saga's status, the nested command's events, the decisions. */
  private static final Map<String, String> EXPECTED =
      Map.ofEntries(
          Map.entry(
              "s01 forward sequential, nested SYNC",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s02 forward sequential, nested ASYNC",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s03 forward sequential, nested SECOND_BUS",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s04 forward sequential, nested SAME_INSTANCE",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s05 forward sequential, nested SAGA_KEY",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s06 parallel(4), nested SYNC",
              "saga(a)=COMPLETED nestedStored(a-n)=[] saga(b)=COMPLETED nestedStored(b-n)=[] saga(c)=COMPLETED nestedStored(c-n)=[] saga(d)=COMPLETED nestedStored(d-n)=[] decisions[reserve=4 ship=4 notify=4 refund=0] dlq=0"),
          Map.entry(
              "s07 compensation, nested SYNC in RefundPayment",
              "saga(a)=COMPENSATED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=0 refund=1] dlq=0"),
          Map.entry(
              "s08 timeout, nested SYNC in RefundPayment",
              "saga(a)=COMPENSATED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=1] dlq=0"),
          Map.entry(
              "s09 sweeper, nested SYNC in RefundPayment",
              "saga(a)=COMPENSATED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=0 refund=1] dlq=0"),
          Map.entry(
              "s10 quarantine replay with no user bound, nested SYNC in ShipOrder",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=2 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s11 quarantine replay from an operator's request (ADMIN), nested SYNC",
              "saga(a)=COMPLETED nestedStored(a-n)=[PaymentRefunded] decisions[reserve=1 ship=2 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s12 uncaught nested refusal in the forward ReserveStock",
              "saga(a)=COMPENSATED nestedStored(a-n)=[] decisions[reserve=0 ship=0 notify=0 refund=1] dlq=0"),
          Map.entry(
              "s13 uncaught nested refusal in the compensation RefundPayment",
              "saga(a)=FAILED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=0 refund=0] dlq=0"),
          Map.entry(
              "s14 a decorator retries the saga's forward ReserveStock after a blip",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s15 a decorator retries the saga's compensation RefundPayment after a blip",
              "saga(a)=COMPENSATED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=0 refund=1] dlq=0"),
          Map.entry(
              "s16 a decorator dispatches its own command first, under another key",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s17 a decorator dispatches its own command first, under the saga's key",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry("s18 hand-bound marker", "decisions[reserve=0 ship=0 notify=0 refund=0]"),
          Map.entry(
              "s19 a decorator hands the bus a copy under the saga's key",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s20 a decorator hands the bus the instance under another key",
              "saga(a)=RUNNING nestedStored(a-n)=[] decisions[reserve=0 ship=0 notify=0 refund=0] dlq=0"),
          Map.entry(
              "s21 a decorator hands the bus a copy under another key",
              "saga(a)=FAILED nestedStored(a-n)=[] decisions[reserve=0 ship=0 notify=0 refund=0] dlq=0"),
          Map.entry(
              "s22 a decorator runs the saga's command through executeAsync",
              "saga(a)=FAILED nestedStored(a-n)=[] decisions[reserve=0 ship=0 notify=0 refund=0] dlq=0"),
          Map.entry(
              "s23 a nested ungated command fails with a dead-letter-eligible failure",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"),
          Map.entry(
              "s24 the same nested failure while a user's own command runs",
              "saga(a)=no row nestedStored(a-n)=[] decisions[reserve=0 ship=0 notify=0 refund=0] dlq=1"),
          Map.entry(
              "s25 an inline projection dispatches while the saga's ReserveStock runs",
              "saga(a)=COMPLETED nestedStored(a-n)=[] decisions[reserve=1 ship=1 notify=1 refund=0] dlq=0"));

  private static final UserRoleResolver REQUEST_SCOPED =
      new UserRoleResolver() {
        @Override
        public UserAuthority resolve(UserId userId) {
          return UserAuthority.EMPTY;
        }

        @Override
        public boolean requiresRequestContext() {
          return true;
        }
      };

  enum Mode {
    NONE,
    SYNC,
    ASYNC,
    SECOND_BUS,
    SAME_INSTANCE,
    SAGA_KEY,
    FAILING,
    UNCAUGHT
  }

  /** What the interceptors and the policy saw, in order. */
  private final List<String> seen = Collections.synchronizedList(new ArrayList<>());

  private final World w;
  private final CommandBus[] bus = new CommandBus[1];
  private final VirtualThreadCommandBus[] busB = new VirtualThreadCommandBus[1];

  /** The key of the saga's command the decorator last saw. */
  private final AtomicReference<IdempotencyKey> lastSagaKey = new AtomicReference<>();

  private volatile Class<? extends Command> trigger;
  private volatile Mode mode = Mode.NONE;
  private final ThreadLocal<Boolean> nesting = ThreadLocal.withInitial(() -> false);

  SagaSystemPrincipalScopeTest() {
    this.w = new World();
  }

  private final CommandAuthorizationPolicy policy =
      (userId, command) -> {
        seen.add("policy asked: " + command.getClass().getSimpleName() + " as " + userId);
        if (userId == null && !(command instanceof FailingAudit)) {
          throw new AuthorizationException("policy: no user");
        }
      };

  private final CommandInterceptor nestingInterceptor =
      new CommandInterceptor() {
        @Override
        public boolean before(CommandContext ctx) {
          Class<? extends Command> on = trigger;
          if (on == null || !on.isInstance(ctx.command()) || nesting.get()) {
            return true;
          }
          var caller = StreamRuneContext.capture();
          seen.add(
              "outer "
                  + ctx.command().getClass().getSimpleName()
                  + ": sagaDispatch="
                  + StreamRuneContext.isSagaDispatch()
                  + " user="
                  + (caller == null ? null : caller.userId())
                  + " thread="
                  + threadKind());
          String id = idOf(ctx.command()) + "-n";
          nesting.set(true);
          try {
            switch (mode) {
              case SYNC -> bus[0].execute(new GuardedRefund(id));
              case ASYNC ->
                  ((VirtualThreadCommandBus) bus[0]).executeAsync(new GuardedRefund(id)).join();
              case SECOND_BUS ->
                  busB[0].execute(new GuardedRefund(id), IdempotencyKey.of("nested-" + id));
              case SAME_INSTANCE -> bus[0].execute(ctx.command(), IdempotencyKey.of("again-" + id));
              case SAGA_KEY -> bus[0].execute(new GuardedRefund(id), lastSagaKey.get());
              case FAILING -> bus[0].execute(new FailingAudit(id));
              case UNCAUGHT -> {
                nesting.set(false);
                seen.add("nested GuardedRefund dispatched uncaught");
                nesting.set(true);
                bus[0].execute(new GuardedRefund(id));
              }
              default -> {}
            }
            seen.add("nested " + mode + " EXECUTED");
          } catch (RuntimeException e) {
            if (mode == Mode.UNCAUGHT) {
              throw e;
            }
            Throwable cause =
                e instanceof java.util.concurrent.CompletionException && e.getCause() != null
                    ? e.getCause()
                    : e;
            seen.add(
                "nested "
                    + mode
                    + " refused: "
                    + cause.getClass().getSimpleName()
                    + ": "
                    + cause.getMessage());
          } finally {
            nesting.set(false);
          }
          return true;
        }
      };

  private static String threadKind() {
    Thread t = Thread.currentThread();
    return (t.isVirtual() ? "virtual:" : "platform:") + t.getName().replaceAll("[0-9]+$", "N");
  }

  private static String idOf(Command command) {
    return switch (command) {
      case ReserveStock c -> c.id();
      case ShipOrder c -> c.id();
      case NotifyCustomer c -> c.id();
      case RefundPayment c -> c.id();
      default -> "x";
    };
  }

  private VirtualThreadCommandBus.Builder busBuilder(
      EventTypeRegistry names, CommandInterceptor... extra) {
    List<CommandInterceptor> interceptors = new ArrayList<>();
    interceptors.add(new AuthorizationCommandInterceptor(policy));
    interceptors.add(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED));
    interceptors.addAll(List.of(extra));
    interceptors.add(nestingInterceptor);
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(names)
        .eventStore(w.events)
        .locker(new LocalStripedLocker(16))
        .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
        .objectMapper(new ObjectMapper())
        .deadLetterQueue(w.deadLetters)
        .commandInbox(w.inbox)
        .clock(w.clock)
        .interceptors(interceptors)
        .register(ORDERS, PlaceOrder.class, c -> AggregateId.of(c.id()), w.deciders.place)
        .register(STOCK, ReserveStock.class, c -> AggregateId.of(c.id()), w.deciders.reserve)
        .register(SHIPMENTS, ShipOrder.class, c -> AggregateId.of(c.id()), w.deciders.ship)
        .register(SHIPMENTS, OpenShipment.class, c -> AggregateId.of(c.id()), w.deciders.open)
        .register(CUSTOMERS, NotifyCustomer.class, c -> AggregateId.of(c.id()), w.deciders.notify)
        .register(PAYMENTS, RefundPayment.class, c -> AggregateId.of(c.id()), w.deciders.refund)
        .register(
            PAYMENTS,
            FailingAudit.class,
            c -> AggregateId.of(c.id()),
            DeciderFactory.<FailingAudit, Empty, DomainEvent>of(
                Empty::new,
                (c, s) -> {
                  throw new IllegalStateException("store down");
                },
                (s, e) -> s))
        .register(
            PAYMENTS,
            GuardedRefund.class,
            c -> AggregateId.of(c.id()),
            DeciderFactory.<GuardedRefund, Empty, DomainEvent>of(
                Empty::new, (c, s) -> List.of(new PaymentRefunded(c.id())), (s, e) -> s));
  }

  /** One process over the world's stores. */
  private record Process(
      VirtualThreadCommandBus bus,
      SagaRunner<FlowState> runner,
      SagaDeadLetterReplayer replayer,
      SagaTimeoutRunner<FlowState> timeouts,
      SagaCompensationRetrySweeper<FlowState> sweeper) {}

  private Process process(
      EventTypeRegistry names,
      int parallelism,
      Function<VirtualThreadCommandBus, CommandBus> decorate,
      CommandInterceptor... extra) {
    VirtualThreadCommandBus theBus = busBuilder(names, extra).build();
    bus[0] = theBus;
    CommandBus sagaBus = decorate.apply(theBus);
    var runnerBuilder =
        SagaRunner.<FlowState>builder()
            .orchestrator(w.flow)
            .sagaStore(w.sagas)
            .commandBus(sagaBus)
            .sagaDeadLetterStore(w.sagaDeadLetters)
            .clock(w.clock);
    if (parallelism > 1) {
      runnerBuilder.parallelism(parallelism);
    }
    SagaRunner<FlowState> runner = runnerBuilder.build();
    SagaDeadLetterReplayer replayer =
        SagaDeadLetterReplayer.builder()
            .sagaDeadLetterStore(w.sagaDeadLetters)
            .sagaStore(w.sagas)
            .eventStore(w.events)
            .sagaRunner(runner)
            .inboxRetentionMaxAge(Duration.ofDays(7))
            .clock(w.clock)
            .build();
    SagaTimeoutRunner<FlowState> timeouts =
        SagaTimeoutRunner.<FlowState>builder()
            .decider(w.flow)
            .sagaStore(w.sagas)
            .commandBus(sagaBus)
            .sagaType(SAGA_TYPE)
            .stepLock(new SagaStepLock())
            .clock(w.clock)
            .build();
    SagaCompensationRetrySweeper<FlowState> sweeper =
        SagaCompensationRetrySweeper.<FlowState>builder()
            .sagaRunner(runner)
            .sagaStore(w.sagas)
            .leadership(SubscriptionLeadership.NOOP)
            .retryInterval(Duration.ofSeconds(30))
            .giveUpAfter(Duration.ofHours(1))
            .clock(w.clock)
            .build();
    return new Process(theBus, runner, replayer, timeouts, sweeper);
  }

  private static StreamRuneContext.RequestContext request(String user, String... roles) {
    return new StreamRuneContext.RequestContext(
        null,
        UserId.of(user),
        CorrelationId.of("corr-" + user),
        Instant.now(),
        null,
        new UserAuthority(Set.of(roles), Set.of()));
  }

  private void place(Process p, String id, boolean express) {
    ScopedValue.where(StreamRuneContext.CURRENT, request("user-1", "CUSTOMER"))
        .run(() -> p.bus().execute(new PlaceOrder(id, express)));
  }

  /** Delivers the events after the checkpoint as one page, as a subscription's poll thread does. */
  private void deliver(Process p) {
    List<EventEnvelope> page = new ArrayList<>();
    GlobalOffset after = GlobalOffset.of(w.checkpoint);
    List<EventEnvelope> read;
    while (!(read = w.events.readGlobalStream(after, 100)).isEmpty()) {
      page.addAll(read);
      after = read.getLast().globalOffset();
    }
    if (page.isEmpty()) {
      return;
    }
    try {
      p.runner().asEventListener().onEvents(page);
      w.checkpoint = page.getLast().globalOffset().value();
    } catch (RuntimeException e) {
      seen.add("delivery failed: " + e.getClass().getSimpleName() + ": " + e.getMessage());
    }
  }

  private String status(String order) {
    try {
      return String.valueOf(w.row(order).status());
    } catch (RuntimeException e) {
      return "no row";
    }
  }

  private String decisions() {
    return "decisions[reserve="
        + w.deciders.reserve.decisions.get()
        + " ship="
        + w.deciders.ship.decisions.get()
        + " notify="
        + w.deciders.notify.decisions.get()
        + " refund="
        + w.deciders.refund.decisions.get()
        + "]";
  }

  private void report(String name, String... orders) {
    StringBuilder line = new StringBuilder("FLOW ").append(name).append(" :: ");
    for (String order : orders) {
      line.append("saga(")
          .append(order)
          .append(")=")
          .append(status(order))
          .append(" nestedStored(")
          .append(order)
          .append("-n)=")
          .append(w.stored(PAYMENTS, order + "-n"))
          .append(' ');
    }
    line.append(decisions()).append(" dlq=").append(w.deadLetters.all().size());
    assertThat(line.toString())
        .as(() -> "what was seen: " + List.copyOf(seen))
        .isEqualTo("FLOW " + name + " :: " + EXPECTED.get(name));
  }

  // ---- the saga's own commands, forward: sequential ----------------------------------------

  @Test
  void s01_forwardSequential_ownCommandsRunAsTheSaga_nestedSyncRefused() {
    Process p = process(FIXED, 1, b -> b);
    trigger = ReserveStock.class;
    mode = Mode.SYNC;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s01 forward sequential, nested SYNC", "a");
  }

  @Test
  void s02_forwardSequential_nestedAsyncRefused() {
    Process p = process(FIXED, 1, b -> b);
    trigger = ReserveStock.class;
    mode = Mode.ASYNC;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s02 forward sequential, nested ASYNC", "a");
  }

  @Test
  void s03_forwardSequential_nestedOnASecondBus() {
    Process p = process(FIXED, 1, b -> b);
    var inboxB = new InMemoryCommandInbox();
    var eventsB = new InMemoryEventStore(FIXED).withCommandInbox(inboxB);
    busB[0] =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(FIXED)
            .eventStore(eventsB)
            .commandInbox(inboxB)
            .objectMapper(new ObjectMapper())
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .interceptors(
                new AuthorizationCommandInterceptor(policy),
                new AnnotationAuthorizationInterceptor(REQUEST_SCOPED))
            .register(
                PAYMENTS,
                GuardedRefund.class,
                c -> AggregateId.of(c.id()),
                DeciderFactory.<GuardedRefund, Empty, DomainEvent>of(
                    Empty::new, (c, s) -> List.of(new PaymentRefunded(c.id())), (s, e) -> s))
            .build();
    trigger = ReserveStock.class;
    mode = Mode.SECOND_BUS;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    seen.add(
        "second bus stored="
            + eventsB
                .readStream(
                    org.streamrune.core.types.StreamId.of(PAYMENTS, AggregateId.of("a-n")),
                    org.streamrune.core.types.Version.initial(),
                    10)
                .size());
    report("s03 forward sequential, nested SECOND_BUS", "a");
  }

  @Test
  void s04_forwardSequential_theSameInstanceDispatchedAgainInsideItself() {
    Process p = process(FIXED, 1, b -> b);
    trigger = ReserveStock.class;
    mode = Mode.SAME_INSTANCE;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s04 forward sequential, nested SAME_INSTANCE", "a");
  }

  /** A decorator that only records the key of the saga's command. */
  private CommandBus keyRecording(VirtualThreadCommandBus delegate) {
    return new CommandBus() {
      @Override
      public <C extends Command> CommandResult execute(C command) {
        return delegate.execute(command);
      }

      @Override
      public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
        lastSagaKey.set(key);
        return delegate.execute(command, key);
      }

      @Override
      public boolean supportsIdempotentExecution() {
        return delegate.supportsIdempotentExecution();
      }

      @Override
      public Object sagaFenceStorageIdentity() {
        return delegate.sagaFenceStorageIdentity();
      }
    };
  }

  @Test
  void s05_forwardSequential_anotherCommandUnderTheSagasKeyInsideIt() {
    Process p = process(FIXED, 1, this::keyRecording);
    trigger = ReserveStock.class;
    mode = Mode.SAGA_KEY;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s05 forward sequential, nested SAGA_KEY", "a");
  }

  // ---- parallel steps ------------------------------------------------------------------------

  @Test
  void s06_parallelSteps_ownCommandsRunAsTheSaga_nestedRefused() {
    Process p = process(FIXED, 4, b -> b);
    trigger = ReserveStock.class;
    mode = Mode.SYNC;
    for (String id : List.of("a", "b", "c", "d")) {
      place(p, id, false);
    }
    deliver(p);
    deliver(p);
    report("s06 parallel(4), nested SYNC", "a", "b", "c", "d");
  }

  // ---- compensation --------------------------------------------------------------------------

  @Test
  void s07_compensation_ownCommandRunsAsTheSaga_nestedRefused() {
    Process p = process(FIXED, 1, b -> b);
    w.deciders.rejectShipping = true;
    trigger = RefundPayment.class;
    mode = Mode.SYNC;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s07 compensation, nested SYNC in RefundPayment", "a");
  }

  // ---- timeout -------------------------------------------------------------------------------

  @Test
  void s08_timeout_ownCompensationRunsAsTheSaga_nestedRefused() {
    Process p = process(FIXED, 1, b -> b);
    trigger = RefundPayment.class;
    mode = Mode.SYNC;
    place(p, "a", false);
    deliver(p); // the step; its reply is not delivered, so the saga stays RUNNING
    seen.add("before the deadline: saga=" + status("a"));
    w.clock.advance(Duration.ofMinutes(10));
    Thread runner =
        Thread.ofPlatform()
            .name("timeout-runner")
            .start(() -> p.timeouts().pollCycle(w.clock.instant().minus(Duration.ofMinutes(5))));
    try {
      runner.join();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    report("s08 timeout, nested SYNC in RefundPayment", "a");
  }

  // ---- compensation retry sweeper ------------------------------------------------------------

  @Test
  void s09_sweeper_ownCompensationRunsAsTheSaga() {
    AtomicBoolean failOnce = new AtomicBoolean(true);
    CommandInterceptor blip =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            if (ctx.command() instanceof RefundPayment && failOnce.compareAndSet(true, false)) {
              throw new IllegalStateException("store blip");
            }
            return true;
          }
        };
    Process p = process(FIXED, 1, b -> b, blip);
    w.deciders.rejectShipping = true;
    trigger = RefundPayment.class;
    mode = Mode.SYNC;
    place(p, "a", false);
    deliver(p);
    seen.add("after the failed compensation: saga=" + status("a"));
    w.clock.advance(Duration.ofSeconds(45));
    p.sweeper().sweepOnce();
    report("s09 sweeper, nested SYNC in RefundPayment", "a");
  }

  // ---- quarantine replay ---------------------------------------------------------------------

  @Test
  void s10_quarantineReplay_onABackgroundThread() {
    Process broken = process(BROKEN, 1, b -> b);
    place(broken, "a", true);
    deliver(broken);
    seen.add("quarantined: saga=" + status("a") + " entries=" + w.entries("a").size());
    Process fixed = process(FIXED, 1, b -> b);
    trigger = ShipOrder.class;
    mode = Mode.SYNC;
    seen.add("replayAll=" + fixed.replayer().replayAll(sagaId("a")));
    deliver(fixed);
    report("s10 quarantine replay with no user bound, nested SYNC in ShipOrder", "a");
  }

  @Test
  void s11_quarantineReplay_fromAnOperatorsRequest() {
    Process broken = process(BROKEN, 1, b -> b);
    place(broken, "a", true);
    deliver(broken);
    Process fixed = process(FIXED, 1, b -> b);
    trigger = ShipOrder.class;
    mode = Mode.SYNC;
    ScopedValue.where(StreamRuneContext.CURRENT, request("operator", "ADMIN"))
        .run(() -> seen.add("replayAll=" + fixed.replayer().replayAll(sagaId("a"))));
    deliver(fixed);
    report("s11 quarantine replay from an operator's request (ADMIN), nested SYNC", "a");
  }

  // ---- what an uncaught refusal costs --------------------------------------------------------

  @Test
  void s12_uncaughtNestedRefusalInAForwardCommand() {
    Process p = process(FIXED, 1, b -> b);
    trigger = ReserveStock.class;
    mode = Mode.UNCAUGHT;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s12 uncaught nested refusal in the forward ReserveStock", "a");
  }

  @Test
  void s13_uncaughtNestedRefusalInACompensationCommand() {
    Process p = process(FIXED, 1, b -> b);
    w.deciders.rejectShipping = true;
    trigger = RefundPayment.class;
    mode = Mode.UNCAUGHT;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s13 uncaught nested refusal in the compensation RefundPayment", "a");
  }

  // ---- decorators in front of the bus --------------------------------------------------------

  /** A decorator that dispatches the command again when the first dispatch fails with a blip. */
  private CommandBus retrying(VirtualThreadCommandBus delegate) {
    return new CommandBus() {
      @Override
      public <C extends Command> CommandResult execute(C command) {
        return delegate.execute(command);
      }

      @Override
      public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
        try {
          return delegate.execute(command, key);
        } catch (IllegalStateException blip) {
          seen.add("decorator retries " + command.getClass().getSimpleName());
          return delegate.execute(command, key);
        }
      }

      @Override
      public boolean supportsIdempotentExecution() {
        return delegate.supportsIdempotentExecution();
      }

      @Override
      public Object sagaFenceStorageIdentity() {
        return delegate.sagaFenceStorageIdentity();
      }
    };
  }

  private CommandInterceptor blipOnce(Class<? extends Command> on) {
    AtomicBoolean failOnce = new AtomicBoolean(true);
    return new CommandInterceptor() {
      @Override
      public boolean before(CommandContext ctx) {
        if (on.isInstance(ctx.command()) && failOnce.compareAndSet(true, false)) {
          throw new IllegalStateException("store blip");
        }
        return true;
      }
    };
  }

  @Test
  void s14_aDecoratorThatRetriesAForwardCommand() {
    Process p = process(FIXED, 1, this::retrying, blipOnce(ReserveStock.class));
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s14 a decorator retries the saga's forward ReserveStock after a blip", "a");
  }

  @Test
  void s15_aDecoratorThatRetriesACompensationCommand() {
    Process p = process(FIXED, 1, this::retrying, blipOnce(RefundPayment.class));
    w.deciders.rejectShipping = true;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s15 a decorator retries the saga's compensation RefundPayment after a blip", "a");
  }

  /** A decorator that dispatches a command of its own under the saga's key before delegating. */
  private CommandBus auditingFirst(VirtualThreadCommandBus delegate, boolean underTheSagasKey) {
    return new CommandBus() {
      @Override
      public <C extends Command> CommandResult execute(C command) {
        return delegate.execute(command);
      }

      @Override
      public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
        if (command instanceof ReserveStock reserve) {
          try {
            busB[0].execute(
                new GuardedRefund(reserve.id() + "-n"),
                underTheSagasKey ? key : IdempotencyKey.of("audit-" + reserve.id()));
            seen.add("decorator's own GuardedRefund EXECUTED");
          } catch (RuntimeException e) {
            seen.add(
                "decorator's own GuardedRefund refused: "
                    + e.getClass().getSimpleName()
                    + ": "
                    + e.getMessage());
          }
        }
        return delegate.execute(command, key);
      }

      @Override
      public boolean supportsIdempotentExecution() {
        return delegate.supportsIdempotentExecution();
      }

      @Override
      public Object sagaFenceStorageIdentity() {
        return delegate.sagaFenceStorageIdentity();
      }
    };
  }

  private void secondBusOverItsOwnStore() {
    var inboxB = new InMemoryCommandInbox();
    var eventsB = new InMemoryEventStore(FIXED).withCommandInbox(inboxB);
    busB[0] =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(FIXED)
            .eventStore(eventsB)
            .commandInbox(inboxB)
            .objectMapper(new ObjectMapper())
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .interceptors(
                new AuthorizationCommandInterceptor(policy),
                new AnnotationAuthorizationInterceptor(REQUEST_SCOPED))
            .register(
                PAYMENTS,
                GuardedRefund.class,
                c -> AggregateId.of(c.id()),
                DeciderFactory.<GuardedRefund, Empty, DomainEvent>of(
                    Empty::new, (c, s) -> List.of(new PaymentRefunded(c.id())), (s, e) -> s))
            .build();
  }

  @Test
  void s16_aDecoratorDispatchesItsOwnCommandUnderAnotherKeyFirst() {
    secondBusOverItsOwnStore();
    Process p = process(FIXED, 1, b -> auditingFirst(b, false));
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s16 a decorator dispatches its own command first, under another key", "a");
  }

  @Test
  void s17_aDecoratorDispatchesItsOwnCommandUnderTheSagasKeyFirst() {
    secondBusOverItsOwnStore();
    Process p = process(FIXED, 1, b -> auditingFirst(b, true));
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s17 a decorator dispatches its own command first, under the saga's key", "a");
  }

  // ---- a marker bound by hand ----------------------------------------------------------------

  @Test
  void s18_aMarkerBoundByHandWithNoOffer() {
    Process p = process(FIXED, 1, b -> b);
    try {
      ScopedValue.where(StreamRuneContext.SAGA_OWNED, Boolean.TRUE)
          .run(() -> p.bus().execute(new ReserveStock("hand")));
      seen.add("hand-bound marker, sync: EXECUTED");
    } catch (RuntimeException e) {
      seen.add("hand-bound marker, sync: refused " + e.getMessage());
    }
    try {
      ScopedValue.where(StreamRuneContext.SAGA_OWNED, Boolean.TRUE)
          .run(
              () -> p.bus().execute(new ReserveStock("hand-keyed"), IdempotencyKey.of("hand-key")));
      seen.add("hand-bound marker, keyed: EXECUTED");
    } catch (RuntimeException e) {
      seen.add("hand-bound marker, keyed: refused " + e.getMessage());
    }
    assertThat(decisions())
        .as(() -> "what was seen: " + List.copyOf(seen))
        .isEqualTo(EXPECTED.get("s18 hand-bound marker"));
  }

  // ---- more decorators: what reaches the bus -------------------------------------------------

  private static Command copyOf(Command command) {
    return switch (command) {
      case ReserveStock c -> new ReserveStock(c.id());
      case ShipOrder c -> new ShipOrder(c.id(), c.express());
      case NotifyCustomer c -> new NotifyCustomer(c.id());
      case RefundPayment c -> new RefundPayment(c.id());
      default -> command;
    };
  }

  /** A decorator that hands the bus a copy of the command, the command's key or one of its own. */
  private CommandBus handing(VirtualThreadCommandBus delegate, boolean copy, boolean rekey) {
    return new CommandBus() {
      @Override
      public <C extends Command> CommandResult execute(C command) {
        return delegate.execute(command);
      }

      @Override
      public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
        return delegate.execute(
            copy ? copyOf(command) : command,
            rekey ? new IdempotencyKey("decorated:" + key.value()) : key);
      }

      @Override
      public boolean supportsIdempotentExecution() {
        return delegate.supportsIdempotentExecution();
      }

      @Override
      public Object sagaFenceStorageIdentity() {
        return delegate.sagaFenceStorageIdentity();
      }
    };
  }

  @Test
  void s19_aDecoratorHandsACopyUnderTheSagasKey() {
    Process p = process(FIXED, 1, b -> handing(b, true, false));
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s19 a decorator hands the bus a copy under the saga's key", "a");
  }

  @Test
  void s20_aDecoratorHandsTheInstanceUnderAnotherKey() {
    Process p = process(FIXED, 1, b -> handing(b, false, true));
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s20 a decorator hands the bus the instance under another key", "a");
  }

  @Test
  void s21_aDecoratorHandsACopyUnderAnotherKey() {
    Process p = process(FIXED, 1, b -> handing(b, true, true));
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s21 a decorator hands the bus a copy under another key", "a");
  }

  /** A decorator that runs the command through executeAsync and waits for it. */
  private CommandBus asynchronous(VirtualThreadCommandBus delegate) {
    return new CommandBus() {
      @Override
      public <C extends Command> CommandResult execute(C command) {
        return delegate.execute(command);
      }

      @Override
      public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
        try {
          return delegate.executeAsync(command).join();
        } catch (java.util.concurrent.CompletionException e) {
          if (e.getCause() instanceof RuntimeException failure) {
            throw failure;
          }
          throw e;
        }
      }

      @Override
      public boolean supportsIdempotentExecution() {
        return delegate.supportsIdempotentExecution();
      }

      @Override
      public Object sagaFenceStorageIdentity() {
        return delegate.sagaFenceStorageIdentity();
      }
    };
  }

  @Test
  void s22_aDecoratorRunsTheSagasCommandThroughExecuteAsync() {
    Process p = process(FIXED, 1, this::asynchronous);
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s22 a decorator runs the saga's command through executeAsync", "a");
  }

  // ---- a nested command that fails: is it dead-lettered? -------------------------------------

  @Test
  void s23_aNestedCommandThatFailsWhileASagasCommandRuns() {
    Process p = process(FIXED, 1, b -> b);
    trigger = ReserveStock.class;
    mode = Mode.FAILING;
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s23 a nested ungated command fails with a dead-letter-eligible failure", "a");
  }

  @Test
  void s24_theSameNestedFailureInAnOrdinaryRequest() {
    Process p = process(FIXED, 1, b -> b);
    trigger = PlaceOrder.class;
    mode = Mode.FAILING;
    place(p, "a", false);
    report("s24 the same nested failure while a user's own command runs", "a");
  }

  // ---- an inline projection (a process manager on the dispatching thread) --------------------

  @Test
  void s25_anInlineProjectionDispatchesWhileASagasCommandRuns() {
    java.util.concurrent.atomic.AtomicBoolean once =
        new java.util.concurrent.atomic.AtomicBoolean();
    org.streamrune.core.projection.Projection processManager =
        batch -> {
          boolean reserved =
              batch.stream()
                  .anyMatch(e -> e.event() instanceof NamingQuarantineFixtures.StockReserved);
          if (reserved && once.compareAndSet(false, true)) {
            seen.add("projection: sagaDispatch=" + StreamRuneContext.isSagaDispatch());
            try {
              bus[0].execute(new GuardedRefund("a-n"));
              seen.add("projection's GuardedRefund EXECUTED");
            } catch (RuntimeException e) {
              seen.add(
                  "projection's GuardedRefund refused: "
                      + e.getClass().getSimpleName()
                      + ": "
                      + e.getMessage());
            }
          }
        };
    Process p =
        process(
            FIXED,
            1,
            b -> b,
            InlineProjectionInterceptor.builder()
                .register(org.streamrune.core.types.ProjectionName.of("pm"), processManager)
                .build());
    place(p, "a", false);
    deliver(p);
    deliver(p);
    report("s25 an inline projection dispatches while the saga's ReserveStock runs", "a");
  }
}
