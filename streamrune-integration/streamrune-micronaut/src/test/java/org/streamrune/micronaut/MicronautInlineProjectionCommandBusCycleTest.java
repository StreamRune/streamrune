package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Provider;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.runtime.InlineProjectionInterceptor;
import org.streamrune.runtime.VirtualThreadCommandBus;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;

/**
 * An {@code INLINE} projection runs in the command bus, so a projection bean that needs the bus to
 * be created closes a cycle: the bus needs its inline interceptor, the interceptor needs the
 * projection, the projection needs the bus. The interceptor's condition and factory method get the
 * projection beans from the context, outside the injection path Micronaut's circular-dependency
 * check follows, so the integration detects the cycle itself: the start is refused with a message
 * that names the projection and the way out; a projection that injects {@code Provider<CommandBus>}
 * or {@code BeanProvider<CommandBus>} runs on the bus.
 */
class MicronautInlineProjectionCommandBusCycleTest {

  private static final String SPEC = "spec.name";

  @Singleton
  @Requires(property = SPEC, value = "inline-bus-cycle")
  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class BusProjection implements Projection {
    BusProjection(CommandBus bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @Singleton
  @Requires(property = SPEC, value = "inline-bus-provider")
  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class BusProviderProjection implements Projection {
    BusProviderProjection(Provider<CommandBus> bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @Singleton
  @Requires(property = SPEC, value = "continuous-bus")
  @ProjectionConfig(
      name = "cycle_continuous",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class ContinuousBusProjection implements Projection {
    ContinuousBusProjection(CommandBus bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** An INLINE projection declared by a factory method whose type is {@code Projection}. */
  @Factory
  @Requires(property = SPEC, value = "undeclared-inline-bus")
  static class UndeclaredProjectionFactory {
    @Singleton
    Projection cycleInline(CommandBus bus) {
      return new UndeclaredProjection();
    }
  }

  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class UndeclaredProjection implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  @Singleton
  @Requires(property = SPEC, value = "inline-bus-bean-provider")
  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class BusBeanProviderProjection implements Projection {
    BusBeanProviderProjection(io.micronaut.context.BeanProvider<CommandBus> bus) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** An application bean that injects the bus, between the projection and the bus. */
  @Singleton
  @Requires(property = SPEC, value = "inline-bus-indirect")
  static class CommandService {
    CommandService(CommandBus bus) {}
  }

  @Singleton
  @Requires(property = SPEC, value = "inline-bus-indirect")
  @ProjectionConfig(
      name = "cycle_inline",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class IndirectBusProjection implements Projection {
    IndirectBusProjection(CommandService service) {}

    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** Records the order the inline projections run in. */
  static final List<String> RAN = new java.util.concurrent.CopyOnWriteArrayList<>();

  /** An INLINE projection that records its name when it runs. */
  abstract static class RecordingProjection implements Projection {
    private final String name;

    RecordingProjection(String name) {
      this.name = name;
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      RAN.add(name);
    }
  }

  @ProjectionConfig(
      name = "first",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class FirstProjection extends RecordingProjection {
    FirstProjection() {
      super("first");
    }
  }

  @ProjectionConfig(
      name = "second",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class SecondProjection extends RecordingProjection {
    SecondProjection() {
      super("second");
    }
  }

  @ProjectionConfig(
      name = "third",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class ThirdProjection extends RecordingProjection {
    ThirdProjection() {
      super("third");
    }
  }

  @Singleton
  @Requires(property = "cycle-test.beside", value = "true")
  @ProjectionConfig(
      name = "beside",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class BesideProjection extends RecordingProjection {
    BesideProjection() {
      super("beside");
    }
  }

  /** Three INLINE projections declared against their {@code @Order}. */
  @Factory
  @Requires(property = SPEC, value = "ordered")
  static class OrderedProjections {
    @Singleton
    @io.micronaut.core.annotation.Order(3)
    ThirdProjection third() {
      return new ThirdProjection();
    }

    @Singleton
    @io.micronaut.core.annotation.Order(1)
    FirstProjection first() {
      return new FirstProjection();
    }

    @Singleton
    @io.micronaut.core.annotation.Order(2)
    SecondProjection second() {
      return new SecondProjection();
    }
  }

  /** An INLINE projection beside a factory that disables its own INLINE projection bean. */
  @Factory
  @Requires(property = SPEC, value = "disabled-typed")
  static class DisablingTypedFactory {
    @Singleton
    FirstProjection first() {
      return new FirstProjection();
    }

    @Singleton
    SecondProjection second() {
      throw new io.micronaut.context.exceptions.DisabledBeanException("not here");
    }
  }

  /** The same with the disabled factory method typed {@code Projection}. */
  @Factory
  @Requires(property = SPEC, value = "disabled-untyped")
  static class DisablingUntypedFactory {
    @Singleton
    FirstProjection first() {
      return new FirstProjection();
    }

    @Singleton
    Projection second() {
      throw new io.micronaut.context.exceptions.DisabledBeanException("not here");
    }
  }

  /** INLINE projections declared as one {@code List<Projection>} bean. */
  @Factory
  @Requires(property = SPEC, value = "list-bean")
  static class ListOfProjections {
    @Singleton
    List<Projection> projections() {
      return List.of(new FirstProjection(), new SecondProjection());
    }
  }

  /** The only INLINE projection, which its factory disables. */
  @Factory
  @Requires(property = SPEC, value = "only-inline-disabled")
  static class OnlyInlineDisabled {
    @Singleton
    SecondProjection second() {
      throw new io.micronaut.context.exceptions.DisabledBeanException("not here");
    }
  }

  @ProjectionConfig(
      name = "disabled_continuous",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class DisabledContinuousProjection implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {}
  }

  /** The only CONTINUOUS projection, which its factory disables. */
  @Factory
  @Requires(property = SPEC, value = "only-continuous-disabled")
  static class OnlyContinuousDisabled {
    @Singleton
    DisabledContinuousProjection continuous() {
      throw new io.micronaut.context.exceptions.DisabledBeanException("not here");
    }
  }

  /** An INLINE projection that is itself {@code Iterable}: one projection, not a container. */
  @ProjectionConfig(
      name = "iterable",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class IterableProjection extends RecordingProjection implements Iterable<String> {
    IterableProjection() {
      super("iterable");
    }

    @Override
    public java.util.Iterator<String> iterator() {
      return List.of("a", "b").iterator();
    }
  }

  @Factory
  @Requires(property = SPEC, value = "iterable")
  static class IterableProjections {
    @Singleton
    IterableProjection iterable() {
      return new IterableProjection();
    }

    @Singleton
    @Requires(property = "cycle-test.iterable-beside", value = "true")
    FirstProjection first() {
      return new FirstProjection();
    }
  }

  /** A recording INLINE projection ordered through {@code Ordered}. */
  abstract static class OrderedRecordingProjection extends RecordingProjection
      implements io.micronaut.core.order.Ordered {
    private final int order;

    OrderedRecordingProjection(String name, int order) {
      super(name);
      this.order = order;
    }

    @Override
    public int getOrder() {
      return order;
    }
  }

  @ProjectionConfig(
      name = "ordered_first",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class OrderedFirst extends OrderedRecordingProjection {
    OrderedFirst() {
      super("first", 1);
    }
  }

  @ProjectionConfig(
      name = "ordered_second",
      mode = ProjectionConfig.Mode.INLINE,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class OrderedSecond extends OrderedRecordingProjection {
    OrderedSecond() {
      super("second", 2);
    }
  }

  /** Two INLINE projections declared against their {@code Ordered} order. */
  @Factory
  @Requires(property = SPEC, value = "ordered-interface")
  static class OrderedInterfaceProjections {
    @Singleton
    OrderedSecond second() {
      return new OrderedSecond();
    }

    @Singleton
    OrderedFirst first() {
      return new OrderedFirst();
    }
  }

  record Ping(String id) implements org.streamrune.core.Command {}

  record Pinged(String id) implements org.streamrune.core.DomainEvent {}

  record PingState() implements org.streamrune.core.AggregateState {}

  /** The registration a command needs to run the inline projections. */
  @Factory
  @Requires(property = "cycle-test.ping", value = "true")
  static class PingRegistration {
    @Singleton
    org.streamrune.runtime.DeciderRegistration<Ping, PingState, Pinged> ping() {
      return new org.streamrune.runtime.DeciderRegistration<>(
          org.streamrune.core.types.AggregateType.of("ping"),
          Ping.class,
          ping -> org.streamrune.core.types.AggregateId.of(ping.id()),
          new org.streamrune.core.Decider<Ping, PingState, Pinged>() {
            @Override
            public PingState initialState() {
              return new PingState();
            }

            @Override
            public List<Pinged> decide(Ping command, PingState state) {
              return List.of(new Pinged(command.id()));
            }

            @Override
            public PingState evolve(PingState state, Pinged event) {
              return state;
            }
          });
    }
  }

  @org.junit.jupiter.api.BeforeEach
  void clearTheRecord() {
    RAN.clear();
  }

  @Test
  void aProjectionThatInjectsTheBusRefusesTheStart() {
    Throwable failure = assertThrows(RuntimeException.class, () -> start("inline-bus-cycle"));

    assertRefusal(failure, "Projection 'cycle_inline' (INLINE) needs CommandBus");
  }

  @Test
  void aProjectionWhoseDeclaredTypeHidesItsModeIsRefusedNamingTheType() {
    Throwable failure = assertThrows(RuntimeException.class, () -> start("undeclared-inline-bus"));

    assertRefusal(
        failure,
        "projection bean of type 'org.streamrune.core.projection.Projection' declared by '"
            + UndeclaredProjectionFactory.class.getName()
            + "'");
  }

  @Test
  void aProjectionThatReachesTheBusThroughAnotherBeanRefusesTheStart() {
    Throwable failure = assertThrows(RuntimeException.class, () -> start("inline-bus-indirect"));

    assertRefusal(failure, "Projection 'cycle_inline' (INLINE) needs CommandBus");
  }

  @Test
  void aDisabledProjectionThatInjectsTheBusIsNotCreated() {
    try (var ctx =
        start("inline-bus-cycle", Map.of("streamrune.projections.cycle_inline.enabled", "false"))) {
      assertFalse(hasInlineInterceptor(ctx), "a disabled INLINE projection: no interceptor");
    }
  }

  @Test
  void aDisabledProjectionThatInjectsTheBusIsNotCreatedBesideAnEnabledOne() {
    try (var ctx =
        start(
            "inline-bus-cycle",
            Map.of(
                "streamrune.projections.cycle_inline.enabled",
                "false",
                "cycle-test.ping",
                "true",
                "cycle-test.beside",
                "true"))) {
      ctx.getBean(VirtualThreadCommandBus.class).execute(new Ping("p-1"));
      assertEquals(List.of("beside"), RAN);
    }
  }

  @Test
  void aProjectionThatInjectsABeanProviderOfTheBusRunsOnTheBus() {
    try (var ctx = start("inline-bus-bean-provider")) {
      assertTrue(hasInlineInterceptor(ctx));
    }
  }

  @Test
  void theOnlyProjectionOfAModeThatItsFactoryDisablesLeavesTheModeEmpty() {
    try (var ctx = start("only-inline-disabled", Map.of())) {
      assertFalse(hasInlineInterceptor(ctx), "no INLINE projection: no inline interceptor");
    }
    try (var ctx = start("only-continuous-disabled", Map.of())) {
      assertTrue(
          ctx.findBean(
                  org.streamrune.runtime.MultiProjectionRunner.class,
                  io.micronaut.inject.qualifiers.Qualifiers.byName(
                      ProjectionFactory.FRAMEWORK_MULTI_RUNNER))
              .isEmpty(),
          "no CONTINUOUS projection: no runner");
    }
  }

  @Test
  void aProjectionThatIsIterableIsOneProjection() {
    try (var ctx = start("iterable", Map.of("cycle-test.ping", "true"))) {
      ctx.getBean(VirtualThreadCommandBus.class).execute(new Ping("p-1"));
      assertEquals(List.of("iterable"), RAN);
    }
    RAN.clear();
    try (var ctx =
        start(
            "iterable", Map.of("cycle-test.ping", "true", "cycle-test.iterable-beside", "true"))) {
      ctx.getBean(VirtualThreadCommandBus.class).execute(new Ping("p-1"));
      assertEquals(Set.of("iterable", "first"), Set.copyOf(RAN));
    }
  }

  @Test
  void theInlineProjectionsRunInTheirOrderedOrder() {
    try (var ctx = start("ordered-interface", Map.of("cycle-test.ping", "true"))) {
      ctx.getBean(VirtualThreadCommandBus.class).execute(new Ping("p-1"));
      assertEquals(List.of("first", "second"), RAN);
    }
  }

  @Test
  void theInlineProjectionsRunInTheirOrder() {
    try (var ctx = start("ordered", Map.of("cycle-test.ping", "true"))) {
      ctx.getBean(VirtualThreadCommandBus.class).execute(new Ping("p-1"));
      assertEquals(List.of("first", "second", "third"), RAN);
    }
  }

  @Test
  void aProjectionBeanItsFactoryDisablesIsAbsent() {
    for (String spec : List.of("disabled-typed", "disabled-untyped")) {
      RAN.clear();
      try (var ctx = start(spec, Map.of("cycle-test.ping", "true"))) {
        ctx.getBean(VirtualThreadCommandBus.class).execute(new Ping("p-1"));
        assertEquals(List.of("first"), RAN, spec);
      }
    }
  }

  @Test
  void aListOfProjectionsBeanGivesItsElements() {
    try (var ctx = start("list-bean", Map.of("cycle-test.ping", "true"))) {
      ctx.getBean(VirtualThreadCommandBus.class).execute(new Ping("p-1"));
      assertEquals(List.of("first", "second"), RAN);
    }
  }

  @Test
  void aProjectionThatInjectsAProviderOfTheBusRunsOnTheBus() {
    try (var ctx = start("inline-bus-provider")) {
      assertTrue(hasInlineInterceptor(ctx));
    }
  }

  @Test
  void aContinuousProjectionThatInjectsTheBusIsNotCreatedWhileTheBusIsBuilt() {
    try (var ctx = start("continuous-bus")) {
      assertFalse(hasInlineInterceptor(ctx), "no INLINE projection: no inline interceptor");
      ctx.getBean(ContinuousBusProjection.class);
      assertNotNull(
          ctx.getBean(
              org.streamrune.runtime.MultiProjectionRunner.class,
              io.micronaut.inject.qualifiers.Qualifiers.byName(
                  ProjectionFactory.FRAMEWORK_MULTI_RUNNER)));
    }
  }

  private static ApplicationContext start(String spec) {
    return start(spec, Map.of());
  }

  private static ApplicationContext start(String spec, Map<String, String> properties) {
    var configuration = new java.util.HashMap<String, Object>(properties);
    configuration.put(SPEC, spec);
    EventTypeRegistry types =
        SimpleEventTypeRegistry.builder()
            .registerEvent(Pinged.class)
            .registerState("PingState", PingState.class)
            .build();
    return ApplicationContext.builder()
        .properties(configuration)
        // The registry the event store reads with names the events the bus appends.
        .singletons(new InMemoryEventStore(types), types, new InMemoryOffsetStore())
        .start();
  }

  private static boolean hasInlineInterceptor(ApplicationContext ctx) {
    return ctx.getBean(VirtualThreadCommandBus.class).interceptors().stream()
        .anyMatch(InlineProjectionInterceptor.class::isInstance);
  }

  private static void assertRefusal(Throwable failure, String expected) {
    StringBuilder all = new StringBuilder();
    for (Throwable t = failure; t != null; t = t.getCause()) {
      all.append(t.getMessage()).append(" | ");
    }
    String messages = all.toString();
    assertTrue(
        messages.contains(expected) && messages.contains("Provider<CommandBus>"),
        () -> "expected the cycle refusal, got: " + messages);
  }
}
