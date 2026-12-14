package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Qualifier;
import jakarta.inject.Singleton;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandNames;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.integration.CommandNamesWiring;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.TestEventTypes;

/**
 * The Quarkus {@link StreamRuneCommandNamesValidator} in a real Arc container, over what only the
 * container shows: a second bus under a qualifier of the application's, and a {@code CommandNames}
 * bean in the {@code @Dependent} scope.
 */
class StreamRuneCommandNamesValidatorTest {

  record PlaceOrder(String id) implements Command {}

  record TestState() implements AggregateState {}

  record TestEvent() implements DomainEvent {}

  /** The qualifier an application gives its second bus, so that it is not injected by default. */
  @Qualifier
  @Retention(RetentionPolicy.RUNTIME)
  public @interface SagaBus {}

  static VirtualThreadCommandBus bus(CommandNames names) {
    var registration =
        new DeciderRegistration<PlaceOrder, TestState, TestEvent>(
            AggregateType.of("order"),
            PlaceOrder.class,
            command -> AggregateId.of(command.id()),
            new Decider<>() {
              @Override
              public TestState initialState() {
                return new TestState();
              }

              @Override
              public List<TestEvent> decide(PlaceOrder command, TestState state) {
                return List.of();
              }

              @Override
              public TestState evolve(TestState state, TestEvent event) {
                return state;
              }
            });
    return VirtualThreadCommandBus.builder()
        .eventTypeRegistry(TestEventTypes.simpleNames())
        .eventStore(mock(EventStore.class))
        .commandNames(names)
        .register(
            registration.aggregateType(),
            registration.commandType(),
            registration.idExtractor(),
            registration.decider())
        .build();
  }

  /** The default bus built with the bean, and a qualified second bus built without it. */
  @ApplicationScoped
  public static class QualifiedSecondBus {
    @Produces
    @Singleton
    public CommandNames commandNames() {
      return CommandNames.builder().name("order.Place", PlaceOrder.class).build();
    }

    @Produces
    @Singleton
    public VirtualThreadCommandBus commandBus(CommandNames names) {
      return bus(names);
    }

    @Produces
    @Singleton
    @SagaBus
    public VirtualThreadCommandBus sagaCommandBus() {
      return bus(null);
    }
  }

  /** A producer without a scope, which is {@code @Dependent}, and a bus built with it. */
  @ApplicationScoped
  public static class DependentNames {
    @Produces
    public CommandNames commandNames() {
      return CommandNames.builder().name("order.Place", PlaceOrder.class).build();
    }

    @Produces
    @Singleton
    public VirtualThreadCommandBus commandBus(CommandNames names) {
      return bus(names);
    }
  }

  @Test
  void aQualifiedSecondBusWithoutTheBeanIsRefused() throws Exception {
    assertEquals(
        CommandNamesWiring.ignoredCommandNames(1, 2),
        startupFailure(QualifiedSecondBus.class).getMessage());
  }

  @Test
  void aDependentCommandNamesBeanIsRefusedAsNotASingleton() throws Exception {
    assertEquals(
        CommandNamesWiring.notASingleton("CommandNames"),
        startupFailure(DependentNames.class).getMessage());
  }

  private static Throwable startupFailure(Class<?> application) throws Exception {
    try (var arc =
        RealArcTestContainer.boot(
            List.of(StreamRuneCommandNamesValidator.class, SagaBus.class, application))) {
      Throwable failure =
          org.assertj.core.api.Assertions.catchThrowable(
              () ->
                  arc.container()
                      .beanManager()
                      .getEvent()
                      .select(StartupEvent.class)
                      .fire(new StartupEvent()));
      assertNotNull(failure, "startup must be refused");
      Throwable root = failure;
      while (root.getCause() != null && root.getCause() != root) {
        root = root.getCause();
      }
      assertInstanceOf(IllegalStateException.class, root, String.valueOf(failure));
      return root;
    }
  }
}
