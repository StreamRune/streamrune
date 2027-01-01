package org.streamrune.runtime;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.crypto.CryptoForgetSignal;
import org.streamrune.runtime.health.RelayComponentNames;

/**
 * Aggregates the liveness/degradation of the background relay threads — the outbox relay ({@link
 * OutboxPoller}), the command dead-letter retry runner ({@link DeadLetterRetryRunner}), the saga
 * drivers, the four retention sweepers ({@link RetentionSweeper}), the feed of the Server-Sent
 * Events endpoint ({@link SseEventFeed}), the {@code LISTEN} connection that wakes the poll loops
 * ({@link PushListenerAware}), the listening side of the crypto-shredding forget channel ({@link
 * CryptoForgetSignal}) and the plaintext cache that channel evicts ({@link CachedCryptoEngine}) —
 * into a single health signal.
 *
 * <p>Each relay keeps its own thread alive, logs a failed cycle at ERROR and exposes {@code
 * consecutiveFailures()}/{@code isRunning()}; this contributor is what reads them. The framework
 * health indicators fold it in beside the DataSource and the subscription health, so {@code
 * /health} shows a relay stalled in backoff and one whose thread has died outright (an {@link
 * Error} escaping the poll loop leaves {@code started=true} with the thread dead). A metrics gauge
 * sampled by the loop cannot report the loop's own death, so this health contributor is the piece
 * that catches a wholly dead relay.
 *
 * <p>Status per component:
 *
 * <ul>
 *   <li><b>DOWN</b> — started but the poll thread is not alive/running (died unexpectedly); or, for
 *       the crypto forget channel, its listening side ended on an {@link Error}; or, for a crypto
 *       plaintext cache, the engine stopped using it because it could not evict.
 *   <li><b>DEGRADED</b> — running but with one or more consecutive poll-cycle failures (in
 *       backoff-retry: store/broker unreachable); or, for a component that its own work closed and
 *       started again, waiting for that work past the stop timeout; or, for the outbox relay, its
 *       cycles complete and it delivers nothing, or the transport keeps refusing an entry while
 *       others are delivered; or, for a saga timeout runner, running while a saga's deadline is not
 *       enforced because a step of that saga has not returned; or, for a saga timeout runner or
 *       compensation-retry sweeper that follows its runner's lease, running past the anchor grace
 *       in a process where no subscription ever anchored that lease; or, for the crypto forget
 *       channel, subscribed while this replica does not hear peers' forgets; or, for the watch over
 *       the stored saga types ({@code saga-types}), while sagas that are not over wait under a saga
 *       type nothing drives; or, for the push listener ({@code event-notify-listen}), while it is
 *       without its {@code LISTEN} connection past its reconnect grace or has stopped.
 *   <li><b>UP</b> — running with no consecutive failures, or not started (nothing to be unhealthy
 *       about).
 * </ul>
 *
 * <p>Components are registered optionally: a deployment with no outbox or no DLQ retry runner
 * simply reports on whatever is present, and an empty contributor is {@link Status#UP}. The
 * framework health indicators fold {@link #overallStatus()} into the overall health and expose
 * {@link #components()} as details.
 */
public class BackgroundRelayHealthContributor {

  /** The detail of the {@code saga-types} component that names the stranded saga types. */
  public static final String STRANDED_SAGA_TYPES = "strandedSagaTypes";

  /**
   * The detail of a {@code saga-timeout} and a {@code saga-compensation-retry} component that
   * counts the sagas this release cannot read; absent while there are none.
   */
  static final String UNREADABLE_SAGAS = "unreadableSagas";

  /**
   * The detail of a component that was closed and started again from inside its own work, when that
   * work has gone on for longer than the stop timeout.
   */
  static final String WAITING = "waiting";

  /** The detail of a component that threw when it was asked: the class of the exception. */
  static final String FAILURE = "failure";

  private static final Logger log = LoggerFactory.getLogger(BackgroundRelayHealthContributor.class);

  private final Set<String> failureWarned = ConcurrentHashMap.newKeySet();

  /** Creates a contributor with no component registered yet. */
  public BackgroundRelayHealthContributor() {}

  private static Map<String, String> unreadableSagas(int count) {
    return count == 0 ? Map.of() : Map.of(UNREADABLE_SAGAS, Integer.toString(count));
  }

  /** Aggregate health of a background relay. */
  public enum Status {
    /** The component is healthy. */
    UP,
    /** The component runs, but is impaired. */
    DEGRADED,
    /** The component is not running, or has failed. */
    DOWN
  }

  /**
   * Health of a single background relay component.
   *
   * @param name a stable component name (e.g. {@code outbox-relay}, {@code dead-letter-retry})
   * @param status the component's computed status
   * @param started whether the component was started and not yet closed
   * @param alive whether the component's poll thread is currently alive/running
   * @param consecutiveFailures consecutive poll-cycle failures ({@code 0} when healthy)
   * @param details what the component reports besides its liveness, by key (the stranded saga types
   *     of {@code saga-types}); empty for most components
   */
  public record ComponentHealth(
      String name,
      Status status,
      boolean started,
      boolean alive,
      int consecutiveFailures,
      Map<String, String> details) {

    /** The details are copied; {@code null} is none. */
    public ComponentHealth {
      details = details == null ? Map.of() : Map.copyOf(details);
    }

    /**
     * A component that reports nothing besides its liveness.
     *
     * @param name a stable component name
     * @param status the computed status of the component
     * @param started whether the component was started and not yet closed
     * @param alive whether its thread is alive
     * @param consecutiveFailures the number of failed poll cycles in a row
     */
    public ComponentHealth(
        String name, Status status, boolean started, boolean alive, int consecutiveFailures) {
      this(name, status, started, alive, consecutiveFailures, Map.of());
    }
  }

  /** Minimal liveness view of a background relay, so component status is unit-testable. */
  interface RelayStatusSource {
    String name();

    boolean started();

    boolean alive();

    /** Both readings of one moment, and whether the thread waits for the one before it. */
    default BackgroundLoop.State state() {
      return new BackgroundLoop.State(started(), alive(), false);
    }

    int consecutiveFailures();

    /** Brings the readings up to date before they are read; most sources read fields only. */
    default void refresh() {}

    /** What the component reports besides its liveness, by key; none by default. */
    default Map<String, String> details() {
      return Map.of();
    }

    /**
     * Whether the relay, alive and with no failed cycle, is leaving work undone that it reports
     * itself: an outbox relay's entries the transport does not take, a saga timeout runner's
     * deadline it does not enforce because a step of that saga has not returned, a saga timeout
     * runner's or compensation-retry sweeper's lease that no subscription of this process anchored
     * ({@code leaseUnanchored()}), and the sagas either of them selects and this release cannot
     * read.
     */
    default boolean leavingWorkUndone() {
      return false;
    }

    /** The component's status from its readings; see the class javadoc. */
    default Status status(boolean started, boolean alive, int consecutiveFailures) {
      Status status = statusFor(started, alive, consecutiveFailures);
      return status == Status.UP && started && leavingWorkUndone() ? Status.DEGRADED : status;
    }
  }

  /** A component whose thread is run by a {@link BackgroundLoop}. */
  private interface LoopStatusSource extends RelayStatusSource {

    @Override
    BackgroundLoop.State state();

    @Override
    default boolean started() {
      return state().started();
    }

    @Override
    default boolean alive() {
      return state().alive();
    }
  }

  private final List<RelayStatusSource> sources = new CopyOnWriteArrayList<>();

  /** The forget channels registered so far, in order; guarded by itself. */
  private final List<CryptoForgetSignal> cryptoForgetSignals = new ArrayList<>();

  /** The push listeners registered so far; guarded by itself. */
  private final List<PushListenerAware> pushListeners = new ArrayList<>();

  /** The engines whose plaintext cache is registered so far, in order; guarded by itself. */
  private final List<CachedCryptoEngine> cachedCryptoEngines = new ArrayList<>();

  /**
   * Registers the outbox relay to be reported on. A {@code null} is ignored. A relay whose cycles
   * complete is still DEGRADED while it delivers nothing: while its last batch failed on the
   * transport alone (the broker is down, an exchange is missing, no queue is bound), and while a
   * publish has run for longer than the claim lease. It is DEGRADED as well while the transport
   * keeps refusing single entries and takes others. The detail {@code deliveries} says which.
   *
   * @param outboxPoller the outbox relay to report on. A {@code null} is ignored
   */
  public void registerOutboxPoller(OutboxPoller outboxPoller) {
    if (outboxPoller == null) {
      return;
    }
    register(
        new LoopStatusSource() {
          @Override
          public String name() {
            return RelayComponentNames.OUTBOX_RELAY;
          }

          @Override
          public BackgroundLoop.State state() {
            return outboxPoller.loopState();
          }

          @Override
          public int consecutiveFailures() {
            return outboxPoller.consecutiveFailures();
          }

          @Override
          public boolean leavingWorkUndone() {
            return outboxPoller.publishOverdue()
                || outboxPoller.deliveriesFailing()
                || outboxPoller.waitingEntries() > 0;
          }

          @Override
          public Map<String, String> details() {
            if (!outboxPoller.isStarted()) {
              return Map.of();
            }
            if (outboxPoller.publishOverdue()) {
              return Map.of("deliveries", "a publish has run for longer than the claim lease");
            }
            if (outboxPoller.deliveriesFailing()) {
              return Map.of(
                  "deliveries", "the last batch failed on the transport; its entries wait");
            }
            int waiting = outboxPoller.waitingEntries();
            return waiting == 0
                ? Map.of()
                : Map.of(
                    "deliveries",
                    "entries the transport keeps refusing while it takes others: "
                        + waiting
                        + "; the relay's WARN names one");
          }
        });
  }

  /**
   * Registers the command DLQ retry runner to be reported on. A {@code null} is ignored.
   *
   * @param dlqRetryRunner the runner to report on. A {@code null} is ignored
   */
  public void registerDlqRetryRunner(DeadLetterRetryRunner dlqRetryRunner) {
    if (dlqRetryRunner == null) {
      return;
    }
    register(
        new LoopStatusSource() {
          @Override
          public String name() {
            return RelayComponentNames.DEAD_LETTER_RETRY;
          }

          @Override
          public BackgroundLoop.State state() {
            return dlqRetryRunner.loopState();
          }

          @Override
          public int consecutiveFailures() {
            return dlqRetryRunner.consecutiveFailures();
          }
        });
  }

  /**
   * Registers a {@link SagaCompensationRetrySweeper} to be reported on. A {@code null} is ignored.
   * The component name is {@code saga-compensation-retry:<saga type>} — or, {@code
   * saga-compensation-retry:<saga type>:sampling-only} when the sweeper was built with {@code
   * compensationRetryEnabled(false)}, so the component name itself does not imply an active
   * re-drive driver for one that only samples the saga backlog gauges. The saga type is {@link
   * SagaCompensationRetrySweeper#sagaType()}, the name the saga declares: one name per saga, so the
   * framework health indicators — which key each component's details by {@code "relay." + name} —
   * show each saga's driver. A dead sweeper thread ({@code isStarted() && !isAlive()}) is reported
   * DOWN — the exact operator-blindness this contributor was built to prevent, now applied to the
   * business-critical saga drivers that strand refunds/stock when they die. A started, alive
   * sweeper is reported DEGRADED while {@link SagaCompensationRetrySweeper#leaseUnanchored()}: it
   * follows its runner's lease and no subscription of this process has anchored it, so it re-drives
   * nothing here. It is reported DEGRADED too while it selects sagas whose stored state this
   * release cannot read; the detail {@code unreadableSagas} counts them.
   *
   * @param sweeper the sweeper to report on. A {@code null} is ignored
   */
  public void registerSagaCompensationRetrySweeper(SagaCompensationRetrySweeper<?> sweeper) {
    if (sweeper == null) {
      return;
    }
    register(
        new LoopStatusSource() {
          @Override
          public String name() {
            return RelayComponentNames.sagaCompensationRetry(sweeper.sagaType().value())
                + (sweeper.isCompensationRetryEnabled()
                    ? ""
                    : RelayComponentNames.SAMPLING_ONLY_SUFFIX);
          }

          @Override
          public BackgroundLoop.State state() {
            return sweeper.loopState();
          }

          @Override
          public int consecutiveFailures() {
            return sweeper.consecutiveFailures();
          }

          @Override
          public boolean leavingWorkUndone() {
            return sweeper.leaseUnanchored() || sweeper.unreadableSagas() > 0;
          }

          @Override
          public Map<String, String> details() {
            return unreadableSagas(sweeper.unreadableSagas());
          }
        });
  }

  /**
   * Registers a {@link SagaTimeoutRunner} to be reported on. A {@code null} is ignored. The
   * component name is {@code saga-timeout:<saga type>}, the saga type being {@link
   * SagaTimeoutRunner#sagaType()} — the name the saga declares. A dead timeout-runner thread
   * ({@code isStarted() && !isAlive()}) is reported DOWN, so a timed-out saga that never fires its
   * compensation shows in the health check. A started, alive runner is reported DEGRADED while
   * {@link SagaTimeoutRunner#claimsDeferredPastTheWait()} is above zero: its latest poll waited for
   * a step of a saga past its deadline, the step was still in flight, and the claim is not made
   * underneath it — that saga's deadline is not enforced in this process until the step returns.
   * That happens only for a runner whose forward fence is off, or a timeout runner built with a
   * step lock alone: with the fence on the claim is made once the wait has passed. It is reported
   * DEGRADED too while {@link SagaTimeoutRunner#leaseUnanchored()}: it follows its runner's lease
   * and no subscription of this process has anchored it, so it claims no deadline here; and while
   * sagas past their deadline have a stored state this release cannot read, which the detail {@code
   * unreadableSagas} counts.
   *
   * @param runner the runner to report on. A {@code null} is ignored
   */
  public void registerSagaTimeoutRunner(SagaTimeoutRunner<?> runner) {
    if (runner == null) {
      return;
    }
    register(
        new LoopStatusSource() {
          @Override
          public String name() {
            return RelayComponentNames.sagaTimeout(runner.sagaType().value());
          }

          @Override
          public BackgroundLoop.State state() {
            return runner.loopState();
          }

          @Override
          public int consecutiveFailures() {
            return runner.consecutiveFailures();
          }

          @Override
          public boolean leavingWorkUndone() {
            return runner.claimsDeferredPastTheWait() > 0
                || runner.leaseUnanchored()
                || runner.unreadableSagas() > 0;
          }

          @Override
          public Map<String, String> details() {
            return unreadableSagas(runner.unreadableSagas());
          }
        });
  }

  /**
   * Registers the watch over the saga types the stores hold ({@link SagaTypeWatch}), as the
   * component {@value RelayComponentNames#SAGA_TYPES}. A {@code null} is ignored. The component is
   * DEGRADED while a saga type is stranded — sagas that are not over, or saga dead letters, of a
   * type no driver of the process drives, no other holder leads and the list of other services'
   * types leaves out, found by two reads in a row — or while the latest read of the stores failed;
   * UP otherwise. Its detail {@value #STRANDED_SAGA_TYPES} names the stranded types. Reading the
   * component reads the stores at most once per {@link SagaTypeWatch#INTERVAL}.
   *
   * @param watch the watch to report on. A {@code null} is ignored
   */
  public void registerSagaTypeWatch(SagaTypeWatch watch) {
    if (watch == null) {
      return;
    }
    register(
        new RelayStatusSource() {
          @Override
          public String name() {
            return RelayComponentNames.SAGA_TYPES;
          }

          @Override
          public void refresh() {
            watch.refreshIfDue();
          }

          @Override
          public boolean started() {
            return true;
          }

          @Override
          public boolean alive() {
            return true;
          }

          @Override
          public int consecutiveFailures() {
            return watch.consecutiveFailures();
          }

          @Override
          public boolean leavingWorkUndone() {
            return !watch.stranded().isEmpty();
          }

          @Override
          public Map<String, String> details() {
            Set<String> stranded = watch.stranded();
            return stranded.isEmpty()
                ? Map.of()
                : Map.of(STRANDED_SAGA_TYPES, String.join(",", stranded));
          }
        });
  }

  /**
   * Registers a retention sweeper to be reported on. A {@code null} is ignored. The component name
   * is the sweeper's own {@link RetentionSweeper#name()} (e.g. {@code outbox-retention-sweeper}).
   * Without it, a sweeper thread killed by an {@link Error} (which {@link ResilientPollLoop} cannot
   * retry) is invisible: its table grows unbounded and the gauge it feeds — {@code
   * streamrune.saga.faulted_backlog} is sampled only by the saga dead-letter sweeper — freezes at
   * its last value while {@code /health} stays UP. A sweeper whose retention is disabled never
   * starts a thread and reports UP; a started sweeper whose thread died reports DOWN.
   *
   * @param sweeper the sweeper to report on. A {@code null} is ignored
   */
  public void registerRetentionSweeper(RetentionSweeper sweeper) {
    if (sweeper == null) {
      return;
    }
    register(
        new RelayStatusSource() {
          @Override
          public String name() {
            return sweeper.name();
          }

          @Override
          public boolean started() {
            return sweeper.isStarted();
          }

          @Override
          public boolean alive() {
            return sweeper.isAlive();
          }

          @Override
          public BackgroundLoop.State state() {
            return switch (sweeper) {
              case InboxRetentionSweeper inbox -> inbox.loopState();
              case OutboxRetentionSweeper outbox -> outbox.loopState();
              case DeadLetterRetentionSweeper deadLetters -> deadLetters.loopState();
              case SagaDeadLetterRetentionSweeper sagas -> sagas.loopState();
              default -> new BackgroundLoop.State(started(), alive(), false);
            };
          }

          @Override
          public int consecutiveFailures() {
            return sweeper.consecutiveFailures();
          }
        });
  }

  /**
   * Registers the feed of the Server-Sent Events endpoint to be reported on. A {@code null} is
   * ignored. The component name is {@code sse-event-feed}. A feed whose polling thread has died
   * ({@code isStarted() && !isRunning()}) is reported DOWN: the endpoint keeps admitting clients
   * and writing keepalives, and no event reaches them. A feed whose reads fail is DEGRADED.
   *
   * @param feed the feed to report on. A {@code null} is ignored
   */
  public void registerSseEventFeed(SseEventFeed feed) {
    if (feed == null) {
      return;
    }
    register(
        new RelayStatusSource() {
          @Override
          public String name() {
            return RelayComponentNames.SSE_EVENT_FEED;
          }

          @Override
          public boolean started() {
            return feed.isStarted();
          }

          @Override
          public boolean alive() {
            return feed.isRunning();
          }

          @Override
          public int consecutiveFailures() {
            return feed.consecutiveFailures();
          }
        });
  }

  /**
   * Registers what a forget reaches of {@code engine}, when {@code engine} is a {@link
   * CachedCryptoEngine}: its forget channel, as {@link
   * #registerCryptoForgetSignal(CryptoForgetSignal)} does when the channel has a listening side
   * that was started ({@link CryptoForgetSignal#isSubscribed()}), and its plaintext cache, when the
   * engine has a forget channel at all. Otherwise — a {@code null}, an engine without a plaintext
   * cache, a cache on {@link CryptoForgetSignal#NOOP}, which nothing ever asks to evict — nothing
   * is registered.
   *
   * <p>The cache is reported as {@code crypto-plaintext-cache}: {@code UP} while the engine uses
   * it, and {@code DOWN} once {@link CachedCryptoEngine#isCacheDisabled()} — the eviction of one
   * subject that a forget required threw, and so did the eviction of everything in its place, or
   * the eviction of everything as the channel started hearing threw — so the engine reads every
   * plaintext from the key store and serves nothing from the cache. It stays {@code DOWN} until the
   * replica is restarted. {@code alive} reads whether the cache is in use; {@code
   * consecutiveFailures} is always {@code 0}. An engine is reported once however often it is
   * registered; the cache of a second engine is reported as {@code crypto-plaintext-cache-2}, a
   * third as {@code crypto-plaintext-cache-3}, and so on.
   *
   * @param engine the engine whose forget channel and plaintext cache are reported. A {@code null}
   *     is ignored
   */
  public void registerCryptoEngine(CryptoEngine engine) {
    if (engine instanceof CachedCryptoEngine cached) {
      registerCryptoForgetSignal(cached.forgetSignal());
      registerCryptoPlaintextCache(cached);
    }
  }

  private void registerCryptoPlaintextCache(CachedCryptoEngine engine) {
    if (engine.forgetSignal() == CryptoForgetSignal.NOOP) {
      return;
    }
    synchronized (cachedCryptoEngines) {
      for (CachedCryptoEngine registered : cachedCryptoEngines) {
        if (registered == engine) {
          return;
        }
      }
      cachedCryptoEngines.add(engine);
      String name =
          cachedCryptoEngines.size() == 1
              ? RelayComponentNames.CRYPTO_PLAINTEXT_CACHE
              : RelayComponentNames.CRYPTO_PLAINTEXT_CACHE + "-" + cachedCryptoEngines.size();
      register(
          new RelayStatusSource() {
            @Override
            public String name() {
              return name;
            }

            @Override
            public boolean started() {
              return true;
            }

            @Override
            public boolean alive() {
              return !engine.isCacheDisabled();
            }

            @Override
            public int consecutiveFailures() {
              return 0;
            }
          });
    }
  }

  /**
   * Registers a crypto forget channel to be reported on as {@code crypto-forget-listen}, when its
   * listening side was started ({@link CryptoForgetSignal#isSubscribed()}); a {@code null} or a
   * channel without one is ignored. The component reads {@code DEGRADED} while the channel is
   * subscribed and does not hear peers' forgets ({@link CryptoForgetSignal#isListening()} is {@code
   * false}): before its listening side first takes effect, while it reconnects, or when it cannot
   * be opened at all. Meanwhile the replica serves cached plaintext of subjects a peer may have
   * forgotten; once it hears again the engine drops that cache. It reads {@code DOWN} once the
   * listening side has stopped for good ({@link CryptoForgetSignal#isListeningTerminated()}): an
   * {@link Error} ended it, it does not reconnect, and the replica stays deaf to peers' forgets,
   * its cache bounded by the write-TTL alone, until it is restarted. {@code alive} reads whether it
   * listens; {@code consecutiveFailures} is always {@code 0}.
   *
   * <p>This method reports the channel alone. The plaintext cache of the engine that hears it is
   * reported by {@link #registerCryptoEngine(CryptoEngine)}, which registers both.
   *
   * <p>A channel is reported once: registering the same instance again — the integration's
   * registrar for an engine and the application's own call for its channel — changes nothing. A
   * second, different channel is reported as {@code crypto-forget-listen-2}, a third as {@code
   * crypto-forget-listen-3}, and so on, so that no component hides another under the same name in
   * the health details.
   *
   * @param signal the forget channel to report on. A {@code null} is ignored
   */
  public void registerCryptoForgetSignal(CryptoForgetSignal signal) {
    if (signal == null || !signal.isSubscribed()) {
      return;
    }
    // Registered under the lock too, so that the components list in the order they are numbered.
    synchronized (cryptoForgetSignals) {
      for (CryptoForgetSignal registered : cryptoForgetSignals) {
        if (registered == signal) {
          return;
        }
      }
      cryptoForgetSignals.add(signal);
      String name =
          cryptoForgetSignals.size() == 1
              ? RelayComponentNames.CRYPTO_FORGET_LISTEN
              : RelayComponentNames.CRYPTO_FORGET_LISTEN + "-" + cryptoForgetSignals.size();
      registerCryptoForgetComponent(name, signal);
    }
  }

  private void registerCryptoForgetComponent(String name, CryptoForgetSignal signal) {
    register(
        new RelayStatusSource() {
          @Override
          public String name() {
            return name;
          }

          @Override
          public boolean started() {
            return signal.isSubscribed();
          }

          @Override
          public boolean alive() {
            return signal.isListening();
          }

          @Override
          public int consecutiveFailures() {
            return 0;
          }

          @Override
          public Status status(boolean started, boolean alive, int consecutiveFailures) {
            if (!started || alive) {
              return Status.UP;
            }
            return signal.isListeningTerminated() ? Status.DOWN : Status.DEGRADED;
          }
        });
  }

  /** The detail of the {@code event-notify-listen} component that names the listener's state. */
  public static final String PUSH_LISTENER_STATE = "state";

  /**
   * Registers the listener that wakes the poll loops of the process ({@link PushListenerAware}) to
   * be reported on as {@code event-notify-listen}. A {@code null} is ignored, and so is a listener
   * registered before: the same instance is reported once. The detail {@code state} names its
   * {@link PushListenerAware.PushListenerState} in lower case ({@code listening}, {@code
   * connecting}, {@code reconnecting}, {@code stopped}, {@code disabled}).
   *
   * <p>The component reads {@code UP} while the listener listens, connects within its reconnect
   * grace, or is {@code disabled} (push switched off: nothing is expected to listen). It reads
   * {@code DEGRADED} while it is {@code reconnecting} past that grace, or {@code stopped}: the poll
   * loops then deliver on their interval alone, so the component never reads {@code DOWN}. {@code
   * started} is {@code false} for {@code disabled} only; {@code alive} reads whether it listens or
   * connects; {@code consecutiveFailures} is always {@code 0}.
   *
   * @param listener the listener to report on. A {@code null} is ignored
   */
  public void registerPushListener(PushListenerAware listener) {
    if (listener == null) {
      return;
    }
    synchronized (pushListeners) {
      for (PushListenerAware registered : pushListeners) {
        if (registered == listener) {
          return;
        }
      }
      pushListeners.add(listener);
    }
    register(
        new RelayStatusSource() {
          @Override
          public String name() {
            return RelayComponentNames.EVENT_NOTIFY_LISTEN;
          }

          @Override
          public boolean started() {
            return listener.pushListenerState() != PushListenerAware.PushListenerState.DISABLED;
          }

          @Override
          public boolean alive() {
            PushListenerAware.PushListenerState state = listener.pushListenerState();
            return state == PushListenerAware.PushListenerState.LISTENING
                || state == PushListenerAware.PushListenerState.CONNECTING;
          }

          @Override
          public int consecutiveFailures() {
            return 0;
          }

          @Override
          public Map<String, String> details() {
            return Map.of(
                PUSH_LISTENER_STATE,
                listener.pushListenerState().name().toLowerCase(java.util.Locale.ROOT));
          }

          @Override
          public Status status(boolean started, boolean alive, int consecutiveFailures) {
            return !started || alive ? Status.UP : Status.DEGRADED;
          }
        });
  }

  /** Package-private registration hook for tests and the typed register* methods above. */
  void register(RelayStatusSource source) {
    sources.add(source);
  }

  /**
   * Per-component health for every registered background relay. A component that throws when it is
   * asked, such as a forget channel of the application, is {@link Status#DEGRADED} with the
   * exception's class as its detail {@value #FAILURE}, logged once per episode; the others are
   * reported as usual.
   *
   * @return the health of every registered component
   */
  public List<ComponentHealth> components() {
    var components = new ArrayList<ComponentHealth>(sources.size());
    for (RelayStatusSource s : sources) {
      HealthReads.Answer<ComponentHealth> answer = HealthReads.ask(() -> healthOf(s));
      if (!answer.failed()) {
        failureWarned.remove(s.name());
        components.add(answer.value());
        continue;
      }
      if (failureWarned.add(s.name())) {
        log.warn(
            "Health component '{}' cannot be asked; it reads DEGRADED until it answers again",
            s.name(),
            answer.failure());
      }
      components.add(
          new ComponentHealth(
              s.name(),
              Status.DEGRADED,
              true,
              true,
              0,
              Map.of(FAILURE, answer.failure().getClass().getName())));
    }
    return components;
  }

  private static ComponentHealth healthOf(RelayStatusSource s) {
    s.refresh();
    BackgroundLoop.State state = s.state();
    boolean started = state.started();
    boolean alive = state.alive();
    int failures = s.consecutiveFailures();
    Status status = s.status(started, alive, failures);
    Map<String, String> details = s.details();
    if (state.waiting()) {
      status = status == Status.UP ? Status.DEGRADED : status;
      details = new HashMap<>(details);
      details.put(
          WAITING,
          "for the work that closed and restarted it; it does nothing until that has ended");
    }
    return new ComponentHealth(s.name(), status, started, alive, failures, details);
  }

  /**
   * Maps a component's raw liveness into a {@link Status}: DOWN if started-but-not-alive (dead poll
   * thread), DEGRADED if started-and-alive with consecutive failures, else UP.
   */
  static Status statusFor(boolean started, boolean alive, int consecutiveFailures) {
    if (started && !alive) {
      return Status.DOWN;
    }
    if (started && consecutiveFailures > 0) {
      return Status.DEGRADED;
    }
    return Status.UP;
  }

  /**
   * Worst status across all registered components: {@link Status#DOWN} if any is down, else {@link
   * Status#DEGRADED} if any is degraded, else {@link Status#UP} (including when nothing is
   * registered).
   *
   * @return the worst status of the registered components
   */
  public Status overallStatus() {
    Status worst = Status.UP;
    for (ComponentHealth c : components()) {
      if (c.status() == Status.DOWN) {
        return Status.DOWN;
      }
      if (c.status() == Status.DEGRADED) {
        worst = Status.DEGRADED;
      }
    }
    return worst;
  }
}
