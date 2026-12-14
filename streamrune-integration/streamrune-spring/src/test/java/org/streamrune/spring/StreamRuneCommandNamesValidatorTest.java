package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Scope;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandNames;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.integration.CommandNamesWiring;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.TestEventTypes;

/**
 * The Spring {@link StreamRuneCommandNamesValidator} over what only a Spring context shows: a
 * second bus under a qualifier, and a {@code CommandNames} bean in the prototype scope.
 */
class StreamRuneCommandNamesValidatorTest {

  record PlaceOrder(String id) implements Command {}

  record TestState() implements AggregateState {}

  record TestEvent() implements DomainEvent {}

  private static final CommandNames NAMES =
      CommandNames.builder().name("order.Place", PlaceOrder.class).build();

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withConfiguration(AutoConfigurations.of(StreamRuneAutoConfiguration.class))
          .withBean(
              DataSource.class,
              () -> mock(DataSource.class, org.mockito.Answers.RETURNS_DEEP_STUBS))
          .withBean(
              EventTypeRegistry.class,
              () ->
                  SimpleEventTypeRegistry.builder()
                      .registerEvent(TestEvent.class)
                      .registerState(TestState.class)
                      .build())
          .withBean(
              EventStoreFactory.class, () -> (EventStoreFactory) () -> mock(EventStore.class));

  private static DeciderRegistration<PlaceOrder, TestState, TestEvent> registration() {
    return new DeciderRegistration<>(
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
  }

  private static VirtualThreadCommandBus bus(CommandNames names) {
    var registration = registration();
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

  /** A second bus under a qualifier, built without the bean, is refused like any other. */
  @Test
  void aQualifiedSecondBusWithoutTheBeanIsRefused() {
    runner
        .withUserConfiguration(QualifiedSecondBusConfig.class)
        .run(
            ctx ->
                assertThat(ctx.getStartupFailure())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(CommandNamesWiring.ignoredCommandNames(1, 2)));
  }

  /** A prototype bean gives the bus an instance of its own: refused as not a singleton. */
  @Test
  void aPrototypeCommandNamesBeanIsRefusedAsNotASingleton() {
    runner
        .withUserConfiguration(PrototypeNamesConfig.class)
        .run(
            ctx ->
                assertThat(ctx.getStartupFailure())
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(CommandNamesWiring.notASingleton("CommandNames")));
  }

  /** The singleton bean, given to the auto-configured bus, starts. */
  @Test
  void aSingletonCommandNamesBeanStarts() {
    runner
        .withUserConfiguration(SingletonNamesConfig.class)
        .run(
            ctx -> {
              assertThat(ctx).hasNotFailed();
              assertThat(
                      ctx.getBean(VirtualThreadCommandBus.class)
                          .commandTypes()
                          .commandTypeOf(PlaceOrder.class))
                  .isEqualTo("order.Place");
            });
  }

  @Configuration(proxyBeanMethods = false)
  static class QualifiedSecondBusConfig {
    @Bean
    CommandNames commandNames() {
      return NAMES;
    }

    @Bean
    @Primary
    VirtualThreadCommandBus commandBus(CommandNames names) {
      return bus(names);
    }

    @Bean
    @Qualifier("saga")
    VirtualThreadCommandBus sagaCommandBus() {
      return bus(null);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class PrototypeNamesConfig {
    @Bean
    @Scope("prototype")
    CommandNames commandNames() {
      return CommandNames.builder().name("order.Place", PlaceOrder.class).build();
    }

    @Bean
    DeciderRegistration<PlaceOrder, TestState, TestEvent> placeOrder() {
      return registration();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class SingletonNamesConfig {
    @Bean
    CommandNames commandNames() {
      return NAMES;
    }

    @Bean
    DeciderRegistration<PlaceOrder, TestState, TestEvent> placeOrder() {
      return registration();
    }
  }
}
