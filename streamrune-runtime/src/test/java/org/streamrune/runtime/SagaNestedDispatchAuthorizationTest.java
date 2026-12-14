package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.streamrune.runtime.NamingQuarantineFixtures.CUSTOMERS;
import static org.streamrune.runtime.NamingQuarantineFixtures.FIXED;
import static org.streamrune.runtime.NamingQuarantineFixtures.ORDERS;
import static org.streamrune.runtime.NamingQuarantineFixtures.PAYMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.SHIPMENTS;
import static org.streamrune.runtime.NamingQuarantineFixtures.STOCK;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInterceptor;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.RequireRole;
import org.streamrune.core.RetryPolicy;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.UserAuthority;
import org.streamrune.core.UserRoleResolver;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.CorrelationId;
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
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryEventSubscription;

/**
 * The saga system principal belongs to the saga's own command: a command an interceptor dispatches
 * while a saga's command runs is a dispatch like any other, authorized as the bound user, and with
 * no user it is refused.
 */
class SagaNestedDispatchAuthorizationTest {

  @RequireRole("ADMIN")
  public record GuardedRefund(String id) implements Command {}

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

  @Test
  void aCommandAnInterceptorDispatchesWhileASagasCommandRunsIsAuthorizedLikeAnyOther() {
    var world = new World();
    CommandBus[] bus = new CommandBus[1];
    List<String> observed = new ArrayList<>();
    CommandInterceptor dispatching =
        new CommandInterceptor() {
          @Override
          public boolean before(CommandContext ctx) {
            if (ctx.command() instanceof ReserveStock reserve) {
              var caller = StreamRuneContext.capture();
              observed.add(
                  "outer ReserveStock: sagaDispatch="
                      + StreamRuneContext.isSagaDispatch()
                      + " user="
                      + (caller == null ? null : caller.userId()));
              try {
                bus[0].execute(new GuardedRefund(reserve.id()));
                observed.add("nested GuardedRefund EXECUTED");
              } catch (RuntimeException e) {
                observed.add("nested GuardedRefund refused: " + e);
              }
            }
            return true;
          }
        };
    VirtualThreadCommandBus theBus =
        VirtualThreadCommandBus.builder()
            .eventTypeRegistry(FIXED)
            .eventStore(world.events)
            .locker(new LocalStripedLocker(16))
            .retryPolicy(new RetryPolicy(1, Duration.ofMillis(1), 1.0))
            .objectMapper(new ObjectMapper())
            .deadLetterQueue(world.deadLetters)
            .commandInbox(world.inbox)
            .clock(world.clock)
            .interceptors(new AnnotationAuthorizationInterceptor(REQUEST_SCOPED), dispatching)
            .register(ORDERS, PlaceOrder.class, c -> AggregateId.of(c.id()), world.deciders.place)
            .register(
                STOCK, ReserveStock.class, c -> AggregateId.of(c.id()), world.deciders.reserve)
            .register(SHIPMENTS, ShipOrder.class, c -> AggregateId.of(c.id()), world.deciders.ship)
            .register(
                SHIPMENTS, OpenShipment.class, c -> AggregateId.of(c.id()), world.deciders.open)
            .register(
                CUSTOMERS, NotifyCustomer.class, c -> AggregateId.of(c.id()), world.deciders.notify)
            .register(
                PAYMENTS, RefundPayment.class, c -> AggregateId.of(c.id()), world.deciders.refund)
            .register(
                PAYMENTS,
                GuardedRefund.class,
                c -> AggregateId.of(c.id()),
                DeciderFactory.<GuardedRefund, Empty, DomainEvent>of(
                    Empty::new, (c, s) -> List.of(new PaymentRefunded(c.id())), (s, e) -> s))
            .build();
    bus[0] = theBus;
    SagaRunner<FlowState> runner =
        SagaRunner.<FlowState>builder()
            .orchestrator(world.flow)
            .sagaStore(world.sagas)
            .commandBus(theBus)
            .sagaDeadLetterStore(world.sagaDeadLetters)
            .clock(world.clock)
            .build();
    var subscription =
        new InMemoryEventSubscription((InMemoryEventStore) world.events, runner.asEventListener());
    subscription.start();
    try {
      var request =
          new StreamRuneContext.RequestContext(
              null,
              UserId.of("user-1"),
              CorrelationId.of("corr-1"),
              Instant.now(),
              null,
              new UserAuthority(java.util.Set.of("CUSTOMER"), java.util.Set.of()));
      // Control: the user's own request for the guarded command is denied.
      try {
        ScopedValue.where(StreamRuneContext.CURRENT, request)
            .run(() -> theBus.execute(new GuardedRefund("direct")));
        observed.add("direct GuardedRefund EXECUTED");
      } catch (RuntimeException e) {
        observed.add("direct GuardedRefund refused: " + e.getMessage());
      }
      // The user's request starts the saga; its ReserveStock runs on this thread.
      ScopedValue.where(StreamRuneContext.CURRENT, request)
          .run(() -> theBus.execute(new PlaceOrder("o-1", false)));
      assertThat(observed)
          .containsExactly(
              "direct GuardedRefund refused: Required role: ADMIN",
              "outer ReserveStock: sagaDispatch=true user=null",
              "nested GuardedRefund refused: "
                  + new AuthorizationException("Authentication required"));
      assertThat(world.stored(PAYMENTS, "o-1")).isEmpty();
    } finally {
      subscription.close();
      theBus.close();
    }
  }
}
