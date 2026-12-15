package org.streamrune.core;

import java.util.Objects;
import org.streamrune.core.types.IdempotencyKey;

/**
 * The base class of a {@link CommandBus} decorator: every method of the interface, the {@code
 * default} methods and the wiring probes included, is forwarded to the wrapped bus, on the calling
 * thread, with the arguments it received, and returns what the wrapped bus returned.
 *
 * <p>A decorator that counts, traces or rate-limits commands extends it and overrides only the
 * methods it changes, handing {@code super} the command instance and the key it received:
 *
 * <pre>{@code
 * final class CountingBus extends ForwardingCommandBus {
 *   private final LongAdder dispatched = new LongAdder();
 *
 *   CountingBus(CommandBus delegate) {
 *     super(delegate);
 *   }
 *
 *   @Override
 *   public <C extends Command> CommandResult execute(C command) {
 *     dispatched.increment();
 *     return super.execute(command);
 *   }
 *
 *   @Override
 *   public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
 *     dispatched.increment();
 *     return super.execute(command, key);
 *   }
 * }
 * }</pre>
 *
 * <p>{@link #supportsIdempotentExecution()} and {@link #sagaFenceStorageIdentity()} report what the
 * wrapped bus reports, so {@code SagaRunner} and {@code SagaTimeoutRunner} accept the decorator
 * wherever they accept the wrapped bus (see the decorator section of {@link CommandBus}). The
 * dead-letter retry runner replays keyed through the decorator as well, and needs the registry the
 * wrapped bus names commands with besides: {@code commandTypeRegistry(bus.commandTypes())}, since
 * it reads the registry only of a {@code VirtualThreadCommandBus} or a {@code StreamRune} facade. A
 * method added to {@link CommandBus} in a later release is forwarded here as well, so a decorator
 * that extends this class keeps reporting the wrapped bus's answer after an upgrade instead of the
 * interface's default.
 */
public abstract class ForwardingCommandBus implements CommandBus {

  private final CommandBus delegate;

  /**
   * Forwards every call to {@code delegate}.
   *
   * @param delegate the bus to forward to
   * @throws NullPointerException if {@code delegate} is {@code null}
   */
  protected ForwardingCommandBus(CommandBus delegate) {
    this.delegate = Objects.requireNonNull(delegate, "delegate is required");
  }

  /**
   * The bus every call is forwarded to.
   *
   * @return the wrapped bus
   */
  protected final CommandBus delegate() {
    return delegate;
  }

  @Override
  public <C extends Command> CommandResult execute(C command) {
    return delegate.execute(command);
  }

  @Override
  public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
    return delegate.execute(command, key);
  }

  @Override
  public boolean supportsIdempotentExecution() {
    return delegate.supportsIdempotentExecution();
  }

  @Override
  public Object sagaFenceStorageIdentity() {
    return delegate.sagaFenceStorageIdentity();
  }
}
