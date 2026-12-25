package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.micronaut.context.BeanContext;
import io.micronaut.context.BeanRegistration;
import io.micronaut.context.event.ShutdownEvent;
import io.micronaut.inject.BeanDefinition;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.runtime.VirtualThreadCommandBus;

class StreamRuneShutdownTest {

  private final BeanContext context = mock(BeanContext.class);
  private final StreamRuneShutdown shutdown = new StreamRuneShutdown(context);

  @Test
  void aFailingCloseStopsNeitherTheRestNorTheContext() {
    var retries = active(SagaCompensationRetryLifecycle.class, null);
    var runners = active(StreamRuneLifecycle.class, null);
    var signal = active(AppendSignalLifecycle.class, null);
    var stores = active(BackendStores.class, StreamRuneMicronautModule.class);
    doThrow(new IllegalStateException("boom")).when(retries).close();
    doThrow(new IllegalStateException("boom")).when(runners).close();

    assertDoesNotThrow(() -> shutdown.onApplicationEvent(mock(ShutdownEvent.class)));

    var order = inOrder(retries, runners, signal, stores);
    order.verify(retries).close();
    order.verify(runners).close();
    order.verify(signal).close();
    order.verify(stores).releaseConnections();
  }

  @Test
  void whatTheApplicationMadeIsLeftToIt() {
    var bus = active(VirtualThreadCommandBus.class, StreamRuneShutdownTest.class);
    var leadership = active(SubscriptionLeadership.class, null);

    shutdown.onApplicationEvent(mock(ShutdownEvent.class));

    verify(bus, never()).close();
    verify(leadership, never()).close();
  }

  /** A mock of {@code type} the context holds, made by a method of {@code factory} if any. */
  private <T> T active(Class<T> type, Class<?> factory) {
    T bean = mock(type);
    @SuppressWarnings("unchecked")
    BeanDefinition<T> definition = mock(BeanDefinition.class);
    when(definition.getDeclaringType()).thenReturn(Optional.ofNullable(factory));
    @SuppressWarnings("unchecked")
    BeanRegistration<T> registration = mock(BeanRegistration.class);
    when(registration.getBeanDefinition()).thenReturn(definition);
    when(registration.getBean()).thenReturn(bean);
    when(context.getActiveBeanRegistrations(type)).thenReturn(List.of(registration));
    return bean;
  }
}
