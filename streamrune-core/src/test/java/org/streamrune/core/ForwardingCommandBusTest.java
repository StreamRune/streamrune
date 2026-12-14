package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandBus.CommandResult;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/**
 * Every method of {@link CommandBus}, found by reflection, is declared by {@link
 * ForwardingCommandBus} and forwarded to the same method of the delegate, so a method added to the
 * interface later fails here until the base class forwards it too.
 */
class ForwardingCommandBusTest {

  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("order"), AggregateId.of("o-1"));

  record PlaceOrder(String orderId) implements Command {}

  /** A decorator that overrides nothing: what the base class does on its own. */
  private static final class Plain extends ForwardingCommandBus {
    Plain(CommandBus delegate) {
      super(delegate);
    }
  }

  /** A call the recording delegate received. */
  private record Received(Method method, Object[] args, Thread thread) {}

  private static List<Method> methodsOfCommandBus() {
    return Arrays.stream(CommandBus.class.getMethods())
        .filter(method -> !Modifier.isStatic(method.getModifiers()))
        .sorted(Comparator.comparing(Method::toGenericString))
        .toList();
  }

  @Test
  void everyMethodOfTheInterfaceIsDeclared_theDefaultsAndProbesIncluded() {
    List<Method> methods = methodsOfCommandBus();
    assertFalse(methods.isEmpty());
    List<String> inherited = new ArrayList<>();
    for (Method method : methods) {
      try {
        Method declared =
            ForwardingCommandBus.class.getDeclaredMethod(
                method.getName(), method.getParameterTypes());
        assertTrue(Modifier.isPublic(declared.getModifiers()), declared + " must be public");
        assertFalse(Modifier.isFinal(declared.getModifiers()), declared + " must be overridable");
      } catch (NoSuchMethodException _) {
        inherited.add(method.toGenericString());
      }
    }
    assertTrue(
        inherited.isEmpty(), () -> "ForwardingCommandBus leaves these to a default: " + inherited);
  }

  @Test
  void everyMethodForwardsToTheSameMethodOfTheDelegate_onTheCallingThread() throws Exception {
    for (Method method : methodsOfCommandBus()) {
      List<Received> received = new ArrayList<>();
      Object answer = answerOf(method);
      CommandBus delegate = recording(received, answer);
      Object[] args = argumentsOf(method);

      Object result = invoke(method, new Plain(delegate), args);

      assertEquals(1, received.size(), () -> method + " made " + received + " on the delegate");
      Received call = received.getFirst();
      assertEquals(method, call.method(), () -> method + " forwarded another method");
      assertArrayEquals(args, call.args(), () -> method + " changed its arguments");
      for (int i = 0; i < args.length; i++) {
        assertSame(args[i], call.args()[i], method + " replaced argument " + i);
      }
      assertSame(Thread.currentThread(), call.thread(), () -> method + " left the calling thread");
      assertEquals(answer, result, () -> method + " did not return the delegate's answer");
    }
  }

  @Test
  void aDecoratorThatOverridesOnlyExecute_stillReportsTheWrappedBussProbes() {
    Object fence = new Object();
    CommandBus wrapped =
        new CommandBus() {
          @Override
          public <C extends Command> CommandResult execute(C command) {
            return new CommandResult(List.of(), STREAM, Version.initial(), List.of());
          }

          @Override
          public boolean supportsIdempotentExecution() {
            return true;
          }

          @Override
          public Object sagaFenceStorageIdentity() {
            return fence;
          }
        };
    AtomicInteger counted = new AtomicInteger();
    CommandBus counting =
        new ForwardingCommandBus(wrapped) {
          @Override
          public <C extends Command> CommandResult execute(C command) {
            counted.incrementAndGet();
            return super.execute(command);
          }
        };

    counting.execute(new PlaceOrder("o-1"));

    assertEquals(1, counted.get());
    assertTrue(counting.supportsIdempotentExecution());
    assertSame(fence, counting.sagaFenceStorageIdentity());
  }

  @Test
  void aNullDelegateIsRefused() {
    NullPointerException e = assertThrows(NullPointerException.class, () -> new Plain(null));
    assertEquals("delegate is required", e.getMessage());
  }

  private static CommandBus recording(List<Received> received, Object answer) {
    return (CommandBus)
        Proxy.newProxyInstance(
            CommandBus.class.getClassLoader(),
            new Class<?>[] {CommandBus.class},
            (proxy, method, args) -> {
              if (method.getDeclaringClass() == Object.class) {
                return switch (method.getName()) {
                  case "equals" -> proxy == args[0];
                  case "hashCode" -> System.identityHashCode(proxy);
                  default -> "recording CommandBus";
                };
              }
              received.add(
                  new Received(
                      method, args == null ? new Object[0] : args, Thread.currentThread()));
              return answer;
            });
  }

  /** An answer no default of the interface gives, so a call left to a default shows. */
  private static Object answerOf(Method method) {
    Class<?> type = method.getReturnType();
    if (type == CommandResult.class) {
      return new CommandResult(List.of(), STREAM, new Version(3), List.of());
    }
    if (type == boolean.class) {
      return true;
    }
    if (type == Object.class) {
      return new Object();
    }
    return fail("teach this test an answer of " + type + " for " + method);
  }

  private static Object[] argumentsOf(Method method) {
    return Arrays.stream(method.getParameterTypes())
        .map(
            type -> {
              if (type == Command.class) {
                return new PlaceOrder("o-1");
              }
              if (type == IdempotencyKey.class) {
                return IdempotencyKey.of("order-o-1");
              }
              return fail("teach this test an argument of " + type + " for " + method);
            })
        .toArray();
  }

  private static Object invoke(Method method, Object target, Object[] args) throws Exception {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      if (e.getCause() instanceof Exception cause) {
        throw cause;
      }
      throw e;
    }
  }
}
