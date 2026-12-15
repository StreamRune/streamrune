package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.inject.Instance;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.streamrune.runtime.BeanValidationInterceptor;
import org.streamrune.runtime.CommandConstraints;
import org.streamrune.runtime.VirtualThreadCommandBus;

/** This module's test class path carries the Bean Validation API and no provider. */
class CommandValidationStartupCheckTest {

  record ConstrainedCommand(@jakarta.validation.constraints.NotBlank String id) {}

  record PlainCommand(String id) {}

  interface OpenCommands {}

  @SuppressWarnings("unchecked")
  private static <T> Instance<T> none() {
    Instance<T> instance = mock(Instance.class);
    when(instance.isUnsatisfied()).thenReturn(true);
    when(instance.isResolvable()).thenReturn(false);
    return instance;
  }

  @SuppressWarnings("unchecked")
  private static <T> Instance<T> producing(T value) {
    Instance<T> instance = mock(Instance.class);
    Instance.Handle<T> handle = mock(Instance.Handle.class);
    when(handle.get()).thenReturn(value);
    when(instance.get()).thenReturn(value);
    when(instance.isUnsatisfied()).thenReturn(false);
    when(instance.isResolvable()).thenReturn(true);
    when(instance.getHandle()).thenReturn(handle);
    return instance;
  }

  @SuppressWarnings("unchecked")
  private static CommandValidationStartupCheck check(
      Map<String, String> properties,
      Instance<jakarta.validation.Validator> validators,
      Instance<BeanValidationInterceptor> interceptors,
      Class<?>... commandTypes) {
    VirtualThreadCommandBus bus = mock(VirtualThreadCommandBus.class);
    when(bus.registeredCommandTypes()).thenReturn(Set.of(commandTypes));
    Instance<VirtualThreadCommandBus> buses = mock(Instance.class);
    when(buses.iterator()).thenAnswer(invocation -> List.of(bus).iterator());
    return new CommandValidationStartupCheck(
        buses, TestProperties.of(properties), validators, interceptors);
  }

  private static CommandValidationStartupCheck withoutProvider(Class<?>... commandTypes) {
    return check(Map.of(), none(), producing(null), commandTypes);
  }

  /** The records the check's logger writes while {@code action} runs (SLF4J reaches JUL here). */
  private static List<java.util.logging.LogRecord> logged(Runnable action) {
    java.util.logging.Logger logger =
        java.util.logging.Logger.getLogger(CommandValidationStartupCheck.class.getName());
    List<java.util.logging.LogRecord> records = new java.util.concurrent.CopyOnWriteArrayList<>();
    java.util.logging.Handler handler =
        new java.util.logging.Handler() {
          @Override
          public void publish(java.util.logging.LogRecord logRecord) {
            records.add(logRecord);
          }

          @Override
          public void flush() {}

          @Override
          public void close() {}
        };
    java.util.logging.Level level = logger.getLevel();
    logger.addHandler(handler);
    logger.setLevel(java.util.logging.Level.INFO);
    try {
      action.run();
    } finally {
      logger.removeHandler(handler);
      logger.setLevel(level);
    }
    return records;
  }

  private static String text(java.util.logging.LogRecord logRecord) {
    return new java.util.logging.SimpleFormatter().formatMessage(logRecord);
  }

  @Test
  void aConstrainedCommandRefusesTheStartNamingTheBootstrapFailure() {
    var check = withoutProvider(PlainCommand.class, ConstrainedCommand.class);

    var refused =
        assertThrows(IllegalStateException.class, () -> check.validate(new StartupEvent()));

    String message = refused.getMessage();
    assertTrue(message.contains(ConstrainedCommand.class.getName()), message);
    assertTrue(message.contains(CommandValidationStartupCheck.PROVIDERS), message);
    assertTrue(message.contains("Cause: "), message);
  }

  @Test
  void commandsWithoutConstraintsStartWithTheInfoLine() {
    var check = withoutProvider(PlainCommand.class);

    var events = logged(() -> check.validate(new StartupEvent()));

    assertEquals(1, events.size(), events.toString());
    assertEquals(java.util.logging.Level.INFO, events.getFirst().getLevel());
    assertEquals(CommandConstraints.NOTHING_TO_VALIDATE, text(events.getFirst()));
  }

  @Test
  void anOpenCommandTypeIsNamedInAWarning() {
    var check = withoutProvider(PlainCommand.class, OpenCommands.class);

    var events = logged(() -> check.validate(new StartupEvent()));

    assertEquals(1, events.size(), events.toString());
    assertEquals(java.util.logging.Level.WARNING, events.getFirst().getLevel());
    assertTrue(
        text(events.getFirst()).contains(OpenCommands.class.getName()), text(events.getFirst()));
  }

  /** A validator that knows the constraints of {@code known} only, as an index-built one does. */
  private static jakarta.validation.Validator knowing(Class<?>... known) {
    jakarta.validation.Validator validator = mock(jakarta.validation.Validator.class);
    when(validator.getConstraintsForClass(any()))
        .thenAnswer(
            invocation -> {
              jakarta.validation.metadata.BeanDescriptor descriptor =
                  mock(jakarta.validation.metadata.BeanDescriptor.class);
              when(descriptor.isBeanConstrained())
                  .thenReturn(List.of(known).contains(invocation.getArgument(0)));
              return descriptor;
            });
    return validator;
  }

  @Test
  void aValidatorThatKnowsTheConstraintsStartsTheApplication() {
    var check =
        check(
            Map.of(),
            producing(knowing(ConstrainedCommand.class)),
            producing(new BeanValidationInterceptor(knowing(ConstrainedCommand.class))),
            PlainCommand.class,
            ConstrainedCommand.class);

    assertDoesNotThrow(() -> check.validate(new StartupEvent()));
  }

  @Test
  void aValidatorThatDoesNotKnowAConstrainedCommandRefusesTheStart() {
    var check =
        check(
            Map.of(),
            producing(knowing()),
            producing(new BeanValidationInterceptor(knowing())),
            PlainCommand.class,
            ConstrainedCommand.class);

    var refused =
        assertThrows(IllegalStateException.class, () -> check.validate(new StartupEvent()));

    String message = refused.getMessage();
    assertTrue(message.contains(ConstrainedCommand.class.getName()), message);
    assertFalse(message.contains(PlainCommand.class.getName()), message);
    assertTrue(message.contains("quarkus.index-dependency.<name>.group-id"), message);
    assertTrue(message.contains("each supertype that declares their constraints"), message);
    assertTrue(message.contains("META-INF/beans.xml"), message);
    assertTrue(message.contains("streamrune.validation-enabled=false"), message);
  }

  /** The interceptor's own validator is asked, not the {@code Validator} bean beside it. */
  @Test
  void theValidatorTheInterceptorHoldsIsAsked() {
    var refused =
        check(
            Map.of(),
            producing(knowing(ConstrainedCommand.class)),
            producing(new BeanValidationInterceptor(knowing())),
            ConstrainedCommand.class);
    var started =
        check(
            Map.of(),
            producing(knowing()),
            producing(new BeanValidationInterceptor(knowing(ConstrainedCommand.class))),
            ConstrainedCommand.class);

    assertThrows(IllegalStateException.class, () -> refused.validate(new StartupEvent()));
    assertDoesNotThrow(() -> started.validate(new StartupEvent()));
  }

  /** An interceptor without a validator, or no single interceptor, has nothing to cross-check. */
  @Test
  void anInterceptorWithoutAValidatorOrAnAmbiguousOneIsNotCrossChecked() {
    var withoutValidator =
        check(
            Map.of(),
            producing(knowing()),
            producing(new BeanValidationInterceptor(null)),
            ConstrainedCommand.class);
    Instance<BeanValidationInterceptor> ambiguousInterceptors =
        producing(new BeanValidationInterceptor(knowing()));
    when(ambiguousInterceptors.isResolvable()).thenReturn(false);
    var ambiguousInterceptor =
        check(Map.of(), producing(knowing()), ambiguousInterceptors, ConstrainedCommand.class);

    assertDoesNotThrow(() -> withoutValidator.validate(new StartupEvent()));
    assertDoesNotThrow(() -> ambiguousInterceptor.validate(new StartupEvent()));
  }

  @Test
  void theApplicationsInterceptorLeavesNothingToCheck() {
    var check =
        check(
            Map.of(),
            none(),
            producing(new BeanValidationInterceptor(null)),
            ConstrainedCommand.class);

    assertDoesNotThrow(() -> check.validate(new StartupEvent()));
  }

  @Test
  void validationSwitchedOffLeavesNothingToCheck() {
    var check =
        check(
            Map.of("streamrune.validation-enabled", "false"),
            none(),
            none(),
            ConstrainedCommand.class);

    assertDoesNotThrow(() -> check.validate(new StartupEvent()));
  }

  @Test
  void anUnresolvableInterceptorCountsAsTheProducersAbsentOne() {
    var check = check(Map.of(), none(), none(), ConstrainedCommand.class);

    assertThrows(IllegalStateException.class, () -> check.validate(new StartupEvent()));
  }

  @Test
  @SuppressWarnings("unchecked")
  void theProducerReturnsNoInterceptorWithoutAProvider() {
    Instance<jakarta.validation.Validator> noValidator = none();

    assertNull(
        new StreamRuneProducers()
            .beanValidationInterceptor(TestProperties.of(Map.of()), noValidator));
    verify(noValidator).isUnsatisfied();
  }
}
