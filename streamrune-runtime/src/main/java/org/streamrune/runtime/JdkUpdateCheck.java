package org.streamrune.runtime;

import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.Internal;

/**
 * Warns when StreamRune starts on a JDK 25 before {@code 25.0.3}, where a virtual thread can wake
 * late from a timed wait.
 *
 * <p>Up to {@code 25.0.2} the JDK's {@code java.util.concurrent.DelayScheduler}, which times {@code
 * Thread.sleep} and every wait with a timeout on a virtual thread, can lose the order of its timers
 * (JDK-8370887). A timer then fires late, by as much as the other pending timers are long. The poll
 * loops and the lease heartbeat of StreamRune run on virtual threads: a subscription can stand
 * still without an error, and an instance can lose its leases because it renews them late.
 *
 * <p>The application starts, with one {@code WARN} line per JVM. The check reads {@link
 * Runtime#version()}, which in a native image is the version of the JDK the image was built with. A
 * vendor's build of an earlier update that carries the fix is warned about as well: its version
 * does not say so.
 *
 * <p>{@link VirtualThreadCommandBus.Builder#build()} runs it, and the three integrations run it
 * when they start.
 *
 * @hidden
 */
@Internal
public final class JdkUpdateCheck {

  private static final Logger LOG = LoggerFactory.getLogger(JdkUpdateCheck.class);

  /** The update of JDK 25 that carries the fix. */
  private static final int FIXED_UPDATE = 3;

  /** Whether the {@code WARN} line was logged in this JVM. */
  private static final AtomicBoolean WARNED = new AtomicBoolean();

  private JdkUpdateCheck() {}

  /** Checks the running JVM, or the JDK the running native image was built with. */
  public static void warnIfAffected() {
    warnIfAffected(Runtime.version(), WARNED);
  }

  /** {@link #warnIfAffected()} on the given version; the seam of the tests. */
  static void warnIfAffected(Runtime.Version version, AtomicBoolean warned) {
    if (isAffected(version) && warned.compareAndSet(false, true)) {
      LOG.warn(
          "StreamRune runs on JDK {}. Before 25.0.3 a virtual thread can wake late from a timed"
              + " wait (JDK-8370887): a subscription can stand still without an error, and an"
              + " instance can lose its leases. Run JDK 25.0.3 or later, and build a native image"
              + " with a GraalVM based on it.",
          version);
    }
  }

  /** Whether {@code version} is a JDK 25 before {@code 25.0.3}. */
  static boolean isAffected(Runtime.Version version) {
    return version.feature() == 25 && version.interim() == 0 && version.update() < FIXED_UPDATE;
  }
}
