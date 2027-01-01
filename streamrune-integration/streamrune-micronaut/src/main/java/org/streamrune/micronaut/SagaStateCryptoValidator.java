package org.streamrune.micronaut;

import io.micronaut.context.BeanContext;
import io.micronaut.context.event.ApplicationEventListener;
import io.micronaut.context.event.StartupEvent;
import io.micronaut.core.order.Ordered;
import jakarta.inject.Singleton;
import java.util.List;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.runtime.SagaRunner;
import org.streamrune.runtime.SagaStateCryptoValidation;

/**
 * Fails application startup when a registered saga carries an {@code @Encrypted} saga-state field
 * but no {@link CryptoEngine} bean is configured — otherwise that PII would be persisted as
 * PLAINTEXT in {@code saga_state} and could not be crypto-shredded. Mirrors the command/event/state
 * {@code @Encrypted} validation and the {@link StreamRuneAuthorizationValidator} startup-guard
 * pattern.
 */
@Singleton
public class SagaStateCryptoValidator implements ApplicationEventListener<StartupEvent>, Ordered {

  private final List<SagaRunner<?>> sagaRunners;
  private final List<CryptoEngine> cryptoEngines;
  private final BeanContext beanContext;

  /**
   * A validator without a container: several engines are refused, none is chosen.
   *
   * @param sagaRunners the saga runners to check
   * @param cryptoEngines the crypto engines of the application
   */
  public SagaStateCryptoValidator(
      List<SagaRunner<?>> sagaRunners, List<CryptoEngine> cryptoEngines) {
    this(sagaRunners, cryptoEngines, null);
  }

  @jakarta.inject.Inject
  SagaStateCryptoValidator(
      List<SagaRunner<?>> sagaRunners, List<CryptoEngine> cryptoEngines, BeanContext beanContext) {
    this.sagaRunners = sagaRunners;
    this.cryptoEngines = cryptoEngines;
    this.beanContext = beanContext;
  }

  // Without Ordered, Micronaut's ordering among the several
  // ApplicationEventListener<StartupEvent> beans in this module is unspecified, so this
  // fail-closed check could run AFTER StreamRuneLifecycle's had already started the runners —
  // whose first poll (ResilientPollLoop, immediate) can persist data before an invalid
  // configuration is ever reported. A value strictly below StreamRuneLifecycle's own puts every
  // validator ahead of it (Ordered: LOWER value runs first). Mirrors Spring, where
  // SmartInitializingSingleton always completes before any SmartLifecycle starts.
  @Override
  public int getOrder() {
    return 1000;
  }

  @Override
  public void onApplicationEvent(StartupEvent event) {
    CryptoEngine engine =
        PrimaryBean.cryptoEngine(
            cryptoEngines,
            beanContext,
            ", otherwise @Encrypted saga-state fields could be persisted as PLAINTEXT");
    SagaStateCryptoValidation.validate(sagaRunners, engine);
  }
}
