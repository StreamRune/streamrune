package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandInbox;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreFactory;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.ForwardingCommandBus;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryCommandInbox;
import org.streamrune.test.InMemoryDeadLetterQueue;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.ScriptedSubscriptionLeadership;

/**
 * An application whose {@code @Primary} command bus decorates the auto-configured one: a dead
 * letter is replayed through the decorator, as the command was dispatched the first time.
 */
class DeadLetterReplayDecoratorTest {

  private static final AggregateType TYPE = AggregateType.of("parcel");
  private static final CommandId ENTRY = CommandId.of("cmd-1");

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(Shipped.class)
          .registerState("ParcelState", ParcelState.class)
          .build();

  record Ship(String id) implements Command {}

  record Shipped(String id) implements DomainEvent {}

  record ParcelState() implements AggregateState {}

  static final class ShipDecider implements Decider<Ship, ParcelState, Shipped> {
    @Override
    public ParcelState initialState() {
      return new ParcelState();
    }

    @Override
    public List<Shipped> decide(Ship command, ParcelState state) {
      return List.of(new Shipped(command.id()));
    }

    @Override
    public ParcelState evolve(ParcelState state, Shipped event) {
      return state;
    }
  }

  /** Records what passes through it, where an application would check a tenant. */
  static final class CheckingCommandBus extends ForwardingCommandBus {
    private final List<Command> seen = new CopyOnWriteArrayList<>();

    CheckingCommandBus(CommandBus delegate) {
      super(delegate);
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      seen.add(command);
      return super.execute(command);
    }

    @Override
    public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
      seen.add(command);
      return super.execute(command, key);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class Application {
    @Bean
    @Primary
    CheckingCommandBus checkingCommandBus(VirtualThreadCommandBus commandBus) {
      return new CheckingCommandBus(commandBus);
    }

    @Bean
    DeciderRegistration<Ship, ParcelState, Shipped> ship() {
      return new DeciderRegistration<>(
          TYPE, Ship.class, command -> AggregateId.of(command.id()), new ShipDecider());
    }
  }

  private static InMemoryDeadLetterQueue queueWithOneEntry() {
    var queue = new InMemoryDeadLetterQueue();
    queue.publish(
        new DeadLetterQueue.DeadLetterPublishRequest(
            "{\"id\":\"p-1\"}",
            "Ship",
            ENTRY,
            StreamId.of(TYPE, AggregateId.of("p-1")),
            IllegalStateException.class.getName(),
            "boom",
            1,
            Instant.now(),
            null,
            null,
            null,
            IdempotencyKey.of("op-1")));
    return queue;
  }

  @Test
  void aDeadLetterIsReplayedThroughTheApplicationsPrimaryCommandBus() {
    var queue = queueWithOneEntry();
    var events = new InMemoryEventStore(TYPES);

    new ApplicationContextRunner()
        .withPropertyValues(
            SpringTestMocks.NO_SNAPSHOTS,
            "streamrune.subscription.single-active-consumer.enabled=false")
        .withConfiguration(AutoConfigurations.of(StreamRuneAutoConfiguration.class))
        .withUserConfiguration(Application.class)
        .withBean(EventStore.class, () -> events.withCommandInbox(new InMemoryCommandInbox()))
        .withBean(EventTypeRegistry.class, () -> TYPES)
        .withBean(EventStoreFactory.class, SpringTestMocks::eventStoreFactoryReturningMockStore)
        .withBean(DeadLetterQueue.class, () -> queue)
        .withBean(CommandInbox.class, InMemoryCommandInbox::new)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              var bus = context.getBean(CheckingCommandBus.class);
              assertThat(context.getBean(CommandBus.class)).isSameAs(bus);

              var outcome = context.getBean(DeadLetterRetryRunner.class).retry(ENTRY);

              assertThat(events.load(StreamId.of(TYPE, AggregateId.of("p-1"))).events())
                  .as("events the replay stored, outcome %s", outcome)
                  .hasSize(1);
              assertThat(bus.seen)
                  .as("commands the primary bus saw")
                  .containsExactly(new Ship("p-1"));
            });
  }

  /** Implements {@code CommandBus} and forwards {@code execute(command)} alone. */
  static final class PlainCommandBus implements CommandBus {
    private final CommandBus delegate;
    private final List<Command> seen = new CopyOnWriteArrayList<>();

    PlainCommandBus(CommandBus delegate) {
      this.delegate = delegate;
    }

    @Override
    public <C extends Command> CommandResult execute(C command) {
      seen.add(command);
      return delegate.execute(command);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class ApplicationWithAPlainPrimaryBus {
    @Bean
    @Primary
    PlainCommandBus plainCommandBus(VirtualThreadCommandBus commandBus) {
      return new PlainCommandBus(commandBus);
    }

    @Bean
    DeciderRegistration<Ship, ParcelState, Shipped> ship() {
      return new DeciderRegistration<>(
          TYPE, Ship.class, command -> AggregateId.of(command.id()), new ShipDecider());
    }
  }

  /**
   * A primary bus that does not forward {@code supportsIdempotentExecution()}: with a lease and
   * without one the application starts, the runner replays the entry by itself on the
   * auto-configured bus, and one {@code WARN} names the class and what it has to forward.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @ExtendWith(OutputCaptureExtension.class)
  void aPrimaryBusThatHidesDeduplicationIsPassedByWithAWarning(
      boolean leased, CapturedOutput output) {
    var queue = queueWithOneEntry();
    var events = new InMemoryEventStore(TYPES);
    var runner =
        new ApplicationContextRunner()
            .withPropertyValues(
                SpringTestMocks.NO_SNAPSHOTS,
                "streamrune.subscription.single-active-consumer.enabled=" + leased,
                "streamrune.dead-letter.retry-interval=10ms")
            .withConfiguration(AutoConfigurations.of(StreamRuneAutoConfiguration.class))
            .withUserConfiguration(ApplicationWithAPlainPrimaryBus.class)
            .withBean(EventStore.class, () -> events.withCommandInbox(new InMemoryCommandInbox()))
            .withBean(EventTypeRegistry.class, () -> TYPES)
            .withBean(EventStoreFactory.class, SpringTestMocks::eventStoreFactoryReturningMockStore)
            .withBean(DeadLetterQueue.class, () -> queue)
            .withBean(CommandInbox.class, InMemoryCommandInbox::new);
    if (leased) {
      runner =
          runner.withBean(SubscriptionLeadership.class, ScriptedSubscriptionLeadership::granting);
    }
    runner.run(
        context -> {
          assertThat(context).hasNotFailed();
          await().atMost(Duration.ofSeconds(20)).until(() -> queue.find(ENTRY).isEmpty());

          assertThat(events.load(StreamId.of(TYPE, AggregateId.of("p-1"))).events()).hasSize(1);
          assertThat(context.getBean(PlainCommandBus.class).seen).isEmpty();
        });
    assertThat(output.getAll().lines().filter(line -> line.contains("are replayed on the")))
        .singleElement()
        .asString()
        .contains("WARN", PlainCommandBus.class.getName(), "extend ForwardingCommandBus")
        .contains(
            "supportsIdempotentExecution(), sagaFenceStorageIdentity() and execute(command, key)");
  }

  @Configuration(proxyBeanMethods = false)
  static class ApplicationWithoutAPrimaryBus {
    @Bean
    CheckingCommandBus checkingCommandBus(VirtualThreadCommandBus commandBus) {
      return new CheckingCommandBus(commandBus);
    }
  }

  @Test
  void severalCommandBusesWithNonePrimaryRefuseTheStart() {
    runner(ApplicationWithoutAPrimaryBus.class)
        .run(
            context ->
                assertThat(context)
                    .hasFailed()
                    .getFailure()
                    .rootCause()
                    .hasMessageContaining("expected single matching bean but found 2"));
    runner(ApplicationWithoutAPrimaryBus.class)
        .withPropertyValues("streamrune.dead-letter.enabled=false")
        .run(context -> assertThat(context).hasNotFailed());
  }

  private static ApplicationContextRunner runner(Class<?> application) {
    return new ApplicationContextRunner()
        .withPropertyValues(
            SpringTestMocks.NO_SNAPSHOTS,
            "streamrune.subscription.single-active-consumer.enabled=false")
        .withConfiguration(AutoConfigurations.of(StreamRuneAutoConfiguration.class))
        .withUserConfiguration(application)
        .withBean(EventStore.class, () -> new InMemoryEventStore(TYPES))
        .withBean(EventTypeRegistry.class, () -> TYPES)
        .withBean(EventStoreFactory.class, SpringTestMocks::eventStoreFactoryReturningMockStore)
        .withBean(DeadLetterQueue.class, InMemoryDeadLetterQueue::new)
        .withBean(CommandInbox.class, InMemoryCommandInbox::new);
  }
}
