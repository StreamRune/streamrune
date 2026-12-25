package org.streamrune.quarkus.it;

import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.integration.tck.ContractBeans.AcceptingOutboxPublisher;
import org.streamrune.integration.tck.ContractBeans.ContractCommand;
import org.streamrune.integration.tck.ContractBeans.ContractCommandExecuted;
import org.streamrune.integration.tck.ContractBeans.ContractCommandRegistration;
import org.streamrune.integration.tck.ContractBeans.ContractCommandState;
import org.streamrune.integration.tck.ContractBeans.ContractEventTypes;
import org.streamrune.integration.tck.ContractBeans.OutboxStoreBean;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.test.InMemoryDeadLetterQueue;

/**
 * What the application of {@link QuarkusInjectedRunnerTest} declares, so that the framework builds
 * every background runner it has: a continuous and a scheduled projection, an outbox store with a
 * publisher and a dead letter queue.
 */
@Singleton
@IfBuildProperty(name = RunnerApplication.ENABLED, stringValue = "true")
class RunnerApplication {

  /** The build property that adds these beans to the application. */
  static final String ENABLED = "bootstrap-test.every-runner";

  @Produces
  @Singleton
  DeciderRegistration<ContractCommand, ContractCommandState, ContractCommandExecuted>
      contractCommand() {
    return new ContractCommandRegistration().get();
  }

  @Produces
  @Singleton
  EventTypeRegistry eventTypes() {
    return new ContractEventTypes().get();
  }

  @Produces
  @Singleton
  OutboxStore outboxStore() {
    return new OutboxStoreBean().get();
  }

  @Produces
  @Singleton
  OutboxPublisher outboxPublisher() {
    return new AcceptingOutboxPublisher();
  }

  @Produces
  @Singleton
  DeadLetterQueue deadLetterQueue() {
    return new InMemoryDeadLetterQueue();
  }

  /** A projection that keeps the events it was handed, in order, each as often as it came. */
  abstract static class Recording implements Projection {

    private final List<Object> handed = new CopyOnWriteArrayList<>();

    @Override
    public void process(List<EventEnvelope> batch) {
      batch.forEach(envelope -> handed.add(envelope.event()));
    }

    List<Object> handed() {
      return List.copyOf(handed);
    }

    void forget() {
      handed.clear();
    }
  }

  @Singleton
  @IfBuildProperty(name = ENABLED, stringValue = "true")
  @ProjectionConfig(
      name = Continuous.NAME,
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class Continuous extends Recording {
    static final String NAME = "injected-continuous";
  }

  @Singleton
  @IfBuildProperty(name = ENABLED, stringValue = "true")
  @ProjectionConfig(
      name = Scheduled.NAME,
      mode = ProjectionConfig.Mode.SCHEDULED,
      cron = "* * * * * *",
      deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
  static class Scheduled extends Recording {
    static final String NAME = "injected-scheduled";
  }
}
