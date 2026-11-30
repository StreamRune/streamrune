package org.streamrune.crypto;

import java.util.function.Consumer;

/**
 * Cross-instance cache-invalidation channel for {@link CachedCryptoEngine}, so a GDPR erasure
 * (crypto-shredding) on one replica promptly evicts the forgotten subject's decrypted plaintext
 * from every other replica's local cache rather than leaving it readable until the cache TTL
 * elapses.
 *
 * <p><b>Why this exists.</b> {@link CachedCryptoEngine} serves decrypt cache hits without
 * consulting the delegate. When replica A processes {@code deleteKey(X)} it deletes the durable key
 * and invalidates <em>only its own</em> cache; peer replicas that cached {@code decrypt(X)} keep
 * serving that now-forgotten plaintext until their own entries expire. This channel closes that
 * gap: {@code deleteKey} publishes an opaque per-subject token, and every {@code
 * CachedCryptoEngine} subscribed to the same channel evicts the matching entries on receipt.
 *
 * <p><b>Opaque tokens, never PII.</b> The published {@code token} is a stable, non-reversible hash
 * of the subject id (computed by {@code CachedCryptoEngine}), never the raw subject id — a subject
 * id may itself be PII (an email, a username), and the token traverses a shared transport (e.g. a
 * Postgres {@code NOTIFY} payload that the server may log). An implementation must treat the token
 * as an opaque string and relay it verbatim; it must not attempt to interpret, log-in-cleartext, or
 * transform it.
 *
 * <p><b>A replica that cannot hear drops what it cached once it can.</b> A forget published while
 * this replica's listening side is not established — before it first takes effect, or while its
 * connection is lost — never reaches it. An implementation with a listening side therefore runs
 * every subscriber's {@code onListening} callback each time it starts hearing, after it can hear
 * and before it delivers the first token; {@code CachedCryptoEngine} evicts its whole plaintext
 * cache there, so nothing cached while the replica could not hear outlives that moment. {@link
 * #isListening()} says whether the replica hears right now.
 *
 * <p><b>Best-effort delivery; the TTL bounds what it misses.</b> Prompt cross-instance eviction is
 * layered on top of {@code CachedCryptoEngine}'s mandatory {@code expireAfterWrite} ceiling, which
 * bounds staleness for every case the channel does not cover: a replica whose listening side never
 * takes effect, and a forget delivered late to a replica that hears. Implementations should
 * therefore favor liveness over exactly-once delivery.
 *
 * <p>The {@link #NOOP} implementation does nothing; it is the default wiring when no cross-instance
 * transport (e.g. a Postgres {@code DataSource}) is available, in which case peers converge only
 * via the write-TTL ceiling.
 */
public interface CryptoForgetSignal extends AutoCloseable {

  /**
   * Publishes an opaque per-subject token to every peer subscribed to the same channel, signalling
   * that the subject was forgotten and its cached plaintext must be evicted. Best-effort: a failure
   * to publish must never fail the originating {@code deleteKey} (the durable key deletion already
   * succeeded, and peers are still bounded by the write-TTL ceiling). The one exception is a {@link
   * VirtualMachineError}, a condition of the publishing thread, which an implementation lets
   * through; {@code CachedCryptoEngine} catches anything else a publish throws, an {@link Error}
   * included, and logs it.
   *
   * <p>A channel that delivers on the publisher's thread hands the token to each subscriber in turn
   * and isolates them: what one subscriber throws never keeps the token from the others. An
   * exception is logged; any other {@link Error} is the subscriber's and ends the listening side
   * that subscriber belongs to ({@link #isListeningTerminated()}), not the publish; a {@link
   * VirtualMachineError} is thrown to the publisher once every other subscriber has had the token.
   *
   * @param token an opaque, non-PII token identifying the forgotten subject; never null
   */
  void publish(String token);

  /**
   * Registers a subscriber: {@code onForget} receives the opaque token of every forgotten subject
   * observed on the channel (including, harmlessly, tokens this instance itself published), and
   * {@code onListening} runs each time the channel starts hearing peers' forgets — the first time
   * and after every reconnect — before any token heard from then on is delivered. Forgets published
   * while the channel could not hear are not delivered, so a subscriber that holds state a forget
   * must reach drops all of it in {@code onListening}. {@code CachedCryptoEngine} passes a listener
   * that evicts the matching cache entries and a callback that evicts the whole cache.
   *
   * <p>A callback may throw. {@code CachedCryptoEngine}'s throw when an eviction fails, after the
   * engine has made sure that its cache serves nothing the eviction should have removed. A channel
   * with a listening thread of its own keeps a {@link RuntimeException} from the other subscribers
   * and from that thread, and ends that thread on an {@link Error} ({@link
   * #isListeningTerminated()}). A channel that delivers on the publisher's thread ends the
   * listening side of the subscriber that threw an {@link Error} (see {@link #publish(String)}),
   * and when {@code onListening} throws one there, on the subscribing thread, it ends that
   * listening side, removes the subscriber and throws the {@code Error} to the subscribing thread.
   *
   * @param onForget receives each published token; never null
   * @param onListening runs each time the channel starts hearing; never null
   */
  void subscribe(Consumer<String> onForget, Runnable onListening);

  /**
   * Registers a listener for forgotten subjects' tokens alone: {@link #subscribe(Consumer,
   * Runnable)} with nothing to do when the channel starts hearing.
   *
   * @param onForget receives each published token; never null
   */
  default void subscribe(Consumer<String> onForget) {
    subscribe(onForget, () -> {});
  }

  /**
   * Whether this channel has a listening side on this replica that a subscriber started: {@code
   * true} from the first {@link #subscribe(Consumer, Runnable)} until {@link #close()}, also while
   * that side cannot hear. {@code false} for a channel without one, such as {@link #NOOP}. Health
   * reporting covers a channel for which this is {@code true}, and only such a channel: an
   * implementation with a listening side must override this method and {@link #isListening()}, or
   * the framework health indicators never report it, and {@link #isListeningTerminated()} when an
   * {@link Error} can end that side.
   *
   * @return whether a listening side was started and not closed
   */
  default boolean isSubscribed() {
    return false;
  }

  /**
   * Whether this replica hears peers' forgets on this channel right now: the listening side is
   * established and its subscribers have run {@code onListening} since it was. {@code false} before
   * the first subscribe, while it connects or reconnects, when it cannot be opened, after {@link
   * #close()}, and always for a channel without a listening side.
   *
   * @return whether forgets published now reach this replica
   */
  default boolean isListening() {
    return false;
  }

  /**
   * Whether the listening side of this channel has stopped for good: an {@link Error} ended it —
   * one a subscriber threw, or one of its own — and nothing starts it again short of a restart of
   * the replica. {@link #isListening()} is {@code false} from then on, while {@link
   * #isSubscribed()} keeps its meaning. Health reporting reads this as {@code DOWN}, where a
   * listening side that is only not hearing yet, or reconnecting, reads {@code DEGRADED}. A channel
   * that delivers on the publisher's thread reports it too, once a subscriber's {@link Error} other
   * than a {@link VirtualMachineError} ended its listening side. {@code false} for a channel whose
   * listening side cannot end that way, such as {@link #NOOP}.
   *
   * @return whether the listening side ended on an {@link Error} and stays ended
   */
  default boolean isListeningTerminated() {
    return false;
  }

  @Override
  default void close() {}

  /**
   * No-op channel: no cross-instance transport is available, so peers converge via the TTL only.
   */
  CryptoForgetSignal NOOP =
      new CryptoForgetSignal() {
        @Override
        public void publish(String token) {}

        @Override
        public void subscribe(Consumer<String> onForget, Runnable onListening) {
          // No-op: this signal never delivers a forget notification.
        }

        @Override
        public String toString() {
          return "CryptoForgetSignal.NOOP";
        }
      };
}
