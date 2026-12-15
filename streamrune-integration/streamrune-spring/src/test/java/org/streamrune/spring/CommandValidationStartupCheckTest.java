package org.streamrune.spring;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.validation.beanvalidation.OptionalValidatorFactoryBean;
import org.streamrune.runtime.CommandConstraints;
import org.streamrune.runtime.VirtualThreadCommandBus;

class CommandValidationStartupCheckTest {

  record ConstrainedCommand(@jakarta.validation.constraints.NotBlank String id) {}

  record PlainCommand(String id) {}

  interface OpenCommands {}

  @SuppressWarnings("unchecked")
  private static CommandValidationStartupCheck check(Class<?>... commandTypes) {
    VirtualThreadCommandBus bus = mock(VirtualThreadCommandBus.class);
    when(bus.registeredCommandTypes()).thenReturn(Set.of(commandTypes));
    ObjectProvider<VirtualThreadCommandBus> buses = mock(ObjectProvider.class);
    when(buses.orderedStream()).thenAnswer(invocation -> Stream.of(bus));
    return new CommandValidationStartupCheck(buses);
  }

  private static List<ILoggingEvent> logged(Runnable action) {
    Logger logger = (Logger) LoggerFactory.getLogger(CommandValidationStartupCheck.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    Level level = logger.getLevel();
    logger.setLevel(Level.INFO);
    logger.addAppender(appender);
    try {
      action.run();
    } finally {
      logger.detachAppender(appender);
      logger.setLevel(level);
    }
    return appender.list;
  }

  @Test
  void withAProviderAConstrainedCommandStarts() {
    var check = check(ConstrainedCommand.class);

    assertDoesNotThrow(check::afterSingletonsInstantiated);
  }

  @Test
  void withoutAProviderAConstrainedCommandRefusesTheStartNamingTheFirstCause() {
    var check = check(PlainCommand.class, ConstrainedCommand.class);
    check.providerMissing("HV000183: no EL implementation");
    check.providerMissing("a later cause");

    var refused = assertThrows(IllegalStateException.class, check::afterSingletonsInstantiated);

    String message = refused.getMessage();
    assertTrue(message.contains(ConstrainedCommand.class.getName()), message);
    assertTrue(message.contains(CommandValidationStartupCheck.PROVIDERS), message);
    assertTrue(message.contains("streamrune.validation-enabled=false"), message);
    assertTrue(message.endsWith("Cause: HV000183: no EL implementation"), message);
  }

  @Test
  void withoutAProviderCommandsWithoutConstraintsLogTheInfoLine() {
    var check = check(PlainCommand.class);
    check.providerMissing("none");

    var events = logged(check::afterSingletonsInstantiated);

    assertEquals(1, events.size(), events.toString());
    assertEquals(Level.INFO, events.getFirst().getLevel());
    assertEquals(CommandConstraints.NOTHING_TO_VALIDATE, events.getFirst().getFormattedMessage());
  }

  @Test
  void withoutAProviderAnOpenCommandTypeIsNamedInAWarning() {
    var check = check(PlainCommand.class, OpenCommands.class);
    check.providerMissing("none");

    var events = logged(check::afterSingletonsInstantiated);

    assertEquals(1, events.size(), events.toString());
    assertEquals(Level.WARN, events.getFirst().getLevel());
    assertTrue(
        events.getFirst().getFormattedMessage().contains(OpenCommands.class.getName()),
        events.getFirst().getFormattedMessage());
  }

  @Test
  void onlySpringsValidatorFactoryIsProbedForAProvider() {
    jakarta.validation.Validator own = mock(jakarta.validation.Validator.class);
    when(own.getConstraintsForClass(Object.class))
        .thenThrow(new UnsupportedOperationException("no metadata"));
    assertTrue(StreamRuneAutoConfiguration.BeanValidationConfiguration.hasProvider(own));

    // Not initialized: no target validator behind it, as after a failed provider bootstrap.
    assertFalse(
        StreamRuneAutoConfiguration.BeanValidationConfiguration.hasProvider(
            new OptionalValidatorFactoryBean()));
  }
}
