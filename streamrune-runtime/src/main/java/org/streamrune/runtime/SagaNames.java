package org.streamrune.runtime;

import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.types.SagaType;

/**
 * Reads the name a saga declares. Each runner calls it once, when it is built, and keeps the value:
 * no step, claim or replay asks the saga again, so a {@code sagaType()} that throws or changes
 * cannot split one saga's rows across two names.
 */
final class SagaNames {

  private SagaNames() {}

  /**
   * The name {@code orchestrator} declares.
   *
   * @throws IllegalStateException if {@code sagaType()} returns {@code null} or throws; the message
   *     names the class
   */
  static SagaType declaredBy(SagaOrchestrator<?> orchestrator) {
    Class<?> logic =
        orchestrator instanceof SagaDeciderAdapter<?> adapter
            ? adapter.deciderType()
            : orchestrator.getClass();
    SagaType type;
    try {
      type = orchestrator.sagaType();
    } catch (RuntimeException e) {
      throw refused(logic, e);
    }
    return requireDeclared(type, logic);
  }

  /**
   * The name {@code decider} declares.
   *
   * @throws IllegalStateException if {@code sagaType()} returns {@code null} or throws; the message
   *     names the class
   */
  static SagaType declaredBy(SagaDecider<?> decider) {
    SagaType type;
    try {
      type = decider.sagaType();
    } catch (RuntimeException e) {
      throw refused(decider.getClass(), e);
    }
    return requireDeclared(type, decider.getClass());
  }

  private static SagaType requireDeclared(SagaType type, Class<?> logic) {
    if (type == null) {
      throw new IllegalStateException(
          logic.getName()
              + ".sagaType() returned null. A saga declares its name as a constant, e.g."
              + " SagaType.of(\"order-fulfillment\").");
    }
    return type;
  }

  private static IllegalStateException refused(Class<?> logic, RuntimeException cause) {
    return new IllegalStateException(
        logic.getName()
            + ".sagaType() failed: "
            + cause.getMessage()
            + ". A saga declares its name as a constant, e.g. SagaType.of(\"order-fulfillment\").",
        cause);
  }
}
