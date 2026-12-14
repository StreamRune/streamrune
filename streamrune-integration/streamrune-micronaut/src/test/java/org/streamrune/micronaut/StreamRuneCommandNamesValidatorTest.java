package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Bean;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Primary;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Qualifier;
import jakarta.inject.Singleton;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandNames;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventStore;
import org.streamrune.core.RequireRole;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.integration.CommandNamesWiring;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.TestEventTypes;

/**
 * The Micronaut validators in a running context, over what only the container shows: a second bus
 * under a qualifier of the application's, and a {@code CommandNames} bean without a scope.
 */
class StreamRuneCommandNamesValidatorTest {

  static final String SPEC = "StreamRuneCommandNamesValidatorTest";

  static final String FIXTURE = "command-names-test.fixture";

  record PlaceOrder(String id) implements Command {}

  @RequireRole("ADMIN")
  record GuardedCommand(String id) implements Command {}

  record TestState() implements AggregateState {}

  record TestEvent() implements DomainEvent {}

  /** The qualifier an application gives its second bus, so that it is not injected by default. */
  @Qualifier
  @Retention(RetentionPolicy.RUNTIME)
  @interface SagaBus {}

  private static <C extends Command> VirtualThreadCommandBus bus(
      Class<C> commandType, CommandNames names) {
    var registration =
        new DeciderRegistration<C, TestState, TestEvent>(
            AggregateType.of("order"),
            commandType,
            command -> AggregateId.of("o-1"),
            new Decider<>() {
              @Override
              public TestState initialState() {
                return new TestState();
              }

              @Override
              public List<TestEvent> decide(C command, TestState state) {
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

  /** The primary bus built with the bean, and a qualified second bus built without it. */
  @Factory
  @Requires(property = "spec.name", value = SPEC)
  @Requires(property = FIXTURE, value = "qualified-bus")
  static class QualifiedSecondBus {
    @Singleton
    CommandNames commandNames() {
      return CommandNames.builder().name("order.Place", PlaceOrder.class).build();
    }

    @Singleton
    @Primary
    VirtualThreadCommandBus commandBus(CommandNames names) {
      return bus(PlaceOrder.class, names);
    }

    @Singleton
    @SagaBus
    VirtualThreadCommandBus sagaCommandBus() {
      return bus(PlaceOrder.class, null);
    }
  }

  /** A {@code @Bean} without a scope, and a bus built with it. */
  @Factory
  @Requires(property = "spec.name", value = SPEC)
  @Requires(property = FIXTURE, value = "prototype-names")
  static class PrototypeNames {
    @Bean
    CommandNames commandNames() {
      return CommandNames.builder().name("order.Place", PlaceOrder.class).build();
    }

    @Singleton
    VirtualThreadCommandBus commandBus(CommandNames names) {
      return bus(PlaceOrder.class, names);
    }
  }

  /** A primary bus with a plain command, and a qualified second bus with the guarded one. */
  @Factory
  @Requires(property = "spec.name", value = SPEC)
  @Requires(property = FIXTURE, value = "qualified-guarded-bus")
  static class QualifiedGuardedBus {
    @Singleton
    @Primary
    VirtualThreadCommandBus commandBus() {
      return bus(PlaceOrder.class, null);
    }

    @Singleton
    @SagaBus
    VirtualThreadCommandBus sagaCommandBus() {
      return bus(GuardedCommand.class, null);
    }
  }

  @Test
  void aQualifiedSecondBusWithoutTheBeanIsRefused() {
    assertEquals(
        CommandNamesWiring.ignoredCommandNames(1, 2), refusal("qualified-bus").getMessage());
  }

  @Test
  void aCommandNamesBeanWithoutAScopeIsRefusedAsNotASingleton() {
    assertEquals(
        CommandNamesWiring.notASingleton("CommandNames"), refusal("prototype-names").getMessage());
  }

  @Test
  void theAuthorizationValidatorChecksAQualifiedSecondBus() {
    Throwable root = refusal("qualified-guarded-bus");
    assertTrue(root.getMessage().contains("UNGUARDED"), root.getMessage());
    assertTrue(root.getMessage().contains(GuardedCommand.class.getName()), root.getMessage());
  }

  private static Throwable refusal(String fixture) {
    Map<String, Object> props =
        Map.of("spec.name", SPEC, FIXTURE, fixture, "micronaut.security.enabled", "false");
    Throwable failure = catchThrowable(() -> ApplicationContext.run(props).close());
    assertNotNull(failure, "startup must be refused");
    Throwable root = failure;
    while (root.getCause() != null && root.getCause() != root) {
      root = root.getCause();
    }
    assertInstanceOf(IllegalStateException.class, root, () -> String.valueOf(failure));
    return root;
  }
}
