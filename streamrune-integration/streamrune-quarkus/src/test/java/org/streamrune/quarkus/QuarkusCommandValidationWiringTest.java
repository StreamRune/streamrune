package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import jakarta.validation.Validator;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.metadata.BeanDescriptor;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.Command;
import org.streamrune.core.Decider;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.quarkus.QuarkusApplicationInterceptorWiringTest.InMemoryEventStoreConfig;
import org.streamrune.quarkus.QuarkusApplicationInterceptorWiringTest.Infrastructure;
import org.streamrune.quarkus.QuarkusApplicationInterceptorWiringTest.WidgetEvent;
import org.streamrune.quarkus.QuarkusApplicationInterceptorWiringTest.WidgetState;
import org.streamrune.runtime.BeanValidationInterceptor;
import org.streamrune.runtime.DeciderRegistration;

/**
 * {@link CommandValidationStartupCheck} over the real {@link StreamRuneProducers} in a real Arc
 * container ({@link RealArcTestContainer}), with a {@code Validator} bean that does not know the
 * constraints of the registered command, as {@code quarkus-hibernate-validator} does not know those
 * of a class outside Quarkus' index: the producer's interceptor would pass the command unchecked,
 * so the start is refused. An interceptor bean of the application is held to the validator it
 * validates with.
 */
class QuarkusCommandValidationWiringTest {

  record RenameCommand(@NotBlank String id) implements Command {}

  @Test
  void aValidatorThatDoesNotKnowARegisteredCommandsConstraintsRefusesTheStart() throws Exception {
    try (var arc =
        RealArcTestContainer.boot(
            List.of(
                StreamRuneProducers.class,
                Infrastructure.class,
                InMemoryEventStoreConfig.class,
                RenameRegistrationConfig.class,
                IndexBlindValidatorConfig.class,
                CommandValidationStartupCheck.class))) {
      var check = arc.container().instance(CommandValidationStartupCheck.class).get();

      var refused =
          assertThrows(IllegalStateException.class, () -> check.validate(new StartupEvent()));

      assertTrue(
          refused.getMessage().contains(RenameCommand.class.getName()), refused.getMessage());
      assertTrue(refused.getMessage().contains("quarkus.index-dependency"), refused.getMessage());
    }
  }

  @Test
  void theApplicationsInterceptorOverTheSameValidatorRefusesTheStart() throws Exception {
    try (var arc =
        RealArcTestContainer.boot(
            List.of(
                StreamRuneProducers.class,
                Infrastructure.class,
                InMemoryEventStoreConfig.class,
                RenameRegistrationConfig.class,
                IndexBlindValidatorConfig.class,
                ValidatingInterceptorConfig.class,
                CommandValidationStartupCheck.class))) {
      var check = arc.container().instance(CommandValidationStartupCheck.class).get();

      var refused =
          assertThrows(IllegalStateException.class, () -> check.validate(new StartupEvent()));

      assertTrue(
          refused.getMessage().contains(RenameCommand.class.getName()), refused.getMessage());
    }
  }

  @Test
  void theApplicationsInterceptorWithoutAValidatorChecksNothing() throws Exception {
    try (var arc =
        RealArcTestContainer.boot(
            List.of(
                StreamRuneProducers.class,
                Infrastructure.class,
                InMemoryEventStoreConfig.class,
                RenameRegistrationConfig.class,
                IndexBlindValidatorConfig.class,
                ApplicationInterceptorConfig.class,
                CommandValidationStartupCheck.class))) {
      var check = arc.container().instance(CommandValidationStartupCheck.class).get();

      assertDoesNotThrow(() -> check.validate(new StartupEvent()));
    }
  }

  /** Decides nothing: the check runs before any command. */
  static final class RenameDecider implements Decider<RenameCommand, WidgetState, WidgetEvent> {
    @Override
    public WidgetState initialState() {
      return new WidgetState();
    }

    @Override
    public List<WidgetEvent> decide(RenameCommand command, WidgetState state) {
      return List.of();
    }

    @Override
    public WidgetState evolve(WidgetState state, WidgetEvent event) {
      return state;
    }
  }

  @ApplicationScoped
  public static class RenameRegistrationConfig {
    @Produces
    @Singleton
    public DeciderRegistration<RenameCommand, WidgetState, WidgetEvent> renameRegistration() {
      return new DeciderRegistration<>(
          AggregateType.of("widget"),
          RenameCommand.class,
          command -> AggregateId.of(command.id()),
          new RenameDecider());
    }
  }

  /** A {@code Validator} bean that knows no constraint, as one built over another index would. */
  @ApplicationScoped
  public static class IndexBlindValidatorConfig {
    @Produces
    @Singleton
    public Validator validator() {
      Validator validator = mock(Validator.class);
      BeanDescriptor unconstrained = mock(BeanDescriptor.class);
      when(validator.getConstraintsForClass(any())).thenReturn(unconstrained);
      return validator;
    }
  }

  /**
   * The application's interceptor over the {@code Validator} bean, which replaces the producer's.
   */
  @ApplicationScoped
  public static class ValidatingInterceptorConfig {
    @Produces
    @Singleton
    public BeanValidationInterceptor beanValidationInterceptor(Validator validator) {
      return new BeanValidationInterceptor(validator);
    }
  }

  /** The application's command validation interceptor without a validator, a no-op. */
  @ApplicationScoped
  public static class ApplicationInterceptorConfig {
    @Produces
    @Singleton
    public BeanValidationInterceptor beanValidationInterceptor() {
      return new BeanValidationInterceptor(null);
    }
  }
}
