package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.crypto.CryptoEngine;

/**
 * {@link SagaStateCryptoValidator} resolving its {@code Instance<CryptoEngine>} in a <strong>real
 * Arc container</strong> (see {@link RealArcTestContainer}): two engine beans make the instance
 * ambiguous, which a mocked {@code Instance} cannot show is what Arc reports, and no engine bean at
 * all makes it unsatisfied, which the validator accepts when no saga carries an {@code @Encrypted}
 * field.
 */
class SagaStateCryptoValidatorContainerTest {

  @Test
  void twoCryptoEngineBeansFailStartup() throws Exception {
    try (var arc =
        RealArcTestContainer.boot(List.of(SagaStateCryptoValidator.class, TwoEngines.class))) {
      var validator = arc.container().instance(SagaStateCryptoValidator.class).get();

      IllegalStateException failure =
          assertThrows(IllegalStateException.class, () -> validator.validate(new StartupEvent()));

      assertTrue(
          failure.getMessage().contains("Multiple CryptoEngine beans"), failure.getMessage());
    }
  }

  @Test
  void noCryptoEngineBeanStartsWhenNoSagaIsRegistered() throws Exception {
    try (var arc = RealArcTestContainer.boot(List.of(SagaStateCryptoValidator.class))) {
      var validator = arc.container().instance(SagaStateCryptoValidator.class).get();

      assertDoesNotThrow(() -> validator.validate(new StartupEvent()));
    }
  }

  @Test
  void oneCryptoEngineBeanStartsWhenNoSagaIsRegistered() throws Exception {
    try (var arc =
        RealArcTestContainer.boot(List.of(SagaStateCryptoValidator.class, OneEngine.class))) {
      var validator = arc.container().instance(SagaStateCryptoValidator.class).get();

      assertDoesNotThrow(() -> validator.validate(new StartupEvent()));
    }
  }

  /** An application that produces two engines and designates neither. */
  @ApplicationScoped
  public static class TwoEngines {

    @Produces
    @Singleton
    public CryptoEngine first() {
      return mock(CryptoEngine.class);
    }

    @Produces
    @Singleton
    public CryptoEngine second() {
      return mock(CryptoEngine.class);
    }
  }

  /** An application that produces one engine. */
  @ApplicationScoped
  public static class OneEngine {

    @Produces
    @Singleton
    public CryptoEngine engine() {
      return mock(CryptoEngine.class);
    }
  }
}
