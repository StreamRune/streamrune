package org.streamrune.test;

import java.util.Objects;
import java.util.Set;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.types.IdempotencyKey;

/**
 * A {@link org.streamrune.core.ForwardingCommandBus} that injects the faults of a {@link
 * FaultSchedule}: the base class of a bus decorator in a test. A decorator in an application
 * extends {@link org.streamrune.core.ForwardingCommandBus} itself, which forwards without faults.
 *
 * <pre>{@code
 * class CountingBus extends FaultInjectingCommandBus {
 *   final AtomicInteger dispatched = new AtomicInteger();
 *
 *   CountingBus(CommandBus delegate) {
 *     super(delegate);
 *   }
 *
 *   @Override
 *   public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
 *     dispatched.incrementAndGet();
 *     return super.execute(command, key);
 *   }
 * }
 * }</pre>
 *
 * <p>Every method of the interface is overridden and forwarded to the same method of the delegate,
 * on the calling thread, the default methods included: {@code execute(command, key)}, {@code
 * supportsIdempotentExecution()} and {@code sagaFenceStorageIdentity()} reach the delegate's own
 * implementation, never the defaults of {@link CommandBus}. A saga runner therefore accepts the
 * decorator wherever it accepts the delegate (see the decorator section of {@link CommandBus}). A
 * subclass may override a method to observe, block or fail it; {@code super} applies the schedule,
 * {@link #delegate()} does not. A subclass that overrides {@code execute} hands the delegate the
 * command instance and the key it received. This class overrides every method itself, so each one
 * consults the schedule; the base class alone would forward a method added later without faults.
 */
public class FaultInjectingCommandBus extends org.streamrune.core.ForwardingCommandBus {

  private static final Set<String> METHODS = FaultSchedule.methodsOf(CommandBus.class);

  /** The faults injected into the forwarded calls, and their count. */
  protected final FaultSchedule schedule;

  /**
   * Forwards every call to {@code delegate} and injects no fault.
   *
   * @param delegate the bus to forward to
   */
  public FaultInjectingCommandBus(CommandBus delegate) {
    this(delegate, FaultSchedule.none());
  }

  /**
   * Forwards every call to {@code delegate} and injects the faults of {@code schedule}.
   *
   * @param delegate the bus to forward to
   * @param schedule the faults to inject; it learns the method names of {@link CommandBus}
   * @throws IllegalArgumentException if {@code schedule} names a method {@link CommandBus} does not
   *     have
   */
  public FaultInjectingCommandBus(CommandBus delegate, FaultSchedule schedule) {
    super(delegate);
    this.schedule = Objects.requireNonNull(schedule, "schedule is required").forMethods(METHODS);
  }

  @Override
  public <C extends Command> CommandResult execute(C command) {
    return schedule.call("execute", () -> delegate().execute(command));
  }

  @Override
  public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
    return schedule.call("execute", () -> delegate().execute(command, key));
  }

  @Override
  public boolean supportsIdempotentExecution() {
    return schedule.call("supportsIdempotentExecution", delegate()::supportsIdempotentExecution);
  }

  @Override
  public Object sagaFenceStorageIdentity() {
    return schedule.call("sagaFenceStorageIdentity", delegate()::sagaFenceStorageIdentity);
  }
}
