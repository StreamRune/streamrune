package org.streamrune.runtime;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.streamrune.core.EventStore;
import org.streamrune.core.Internal;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.subscription.LeaseRole;
import org.streamrune.core.subscription.SubscriptionHealth;
import org.streamrune.core.subscription.SubscriptionLifecycle;
import org.streamrune.core.subscription.SubscriptionLifecycleState;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.SubscriptionName;

/**
 * Tracks the health of registered subscriptions — lifecycle state, lag, consecutive delivery errors
 * and failed reads — computed on demand when a health endpoint is read.
 *
 * <p>Each subscription gets one of three statuses:
 *
 * <ul>
 *   <li>{@code DOWN} — the subscription is not processing and will not resume on its own: its
 *       lifecycle is {@code STOPPED}, or its runner marked it terminally halted ({@link
 *       #markTerminalError}). A {@code DOWN} subscription turns the framework health checks {@code
 *       DOWN}, and those are the checks a readiness probe consults.
 *   <li>{@code DEGRADED} — still running, but behind or failing: lag at or above {@link
 *       #lagThreshold()}, one or more consecutive delivery errors or failed reads of the event
 *       stream ({@link ReadFailureAware}), {@code PAUSED}, a dead LISTEN/NOTIFY push path, or a
 *       checkpoint ahead of the event stream head (a database whose event table was restored to an
 *       earlier point than the checkpoint; logged once per episode at {@code WARN}, with lag
 *       reported as 0), or a checkpoint or a head that cannot be read. It shows in the
 *       subscription's own health detail and never changes the overall check.
 *   <li>{@code UP} — otherwise.
 * </ul>
 *
 * <p>An entry's {@link SubscriptionHealth#errorCount() errorCount} is the delivery errors recorded
 * for it ({@link #recordError}, cleared by {@link #recordSuccess}) plus, for a registration that
 * implements {@link ReadFailureAware}, the reads of the event stream that failed in a row. A read
 * that fails is not a delivery error: no page reached the listener. It is counted all the same,
 * because a subscription that cannot read the next page has stopped advancing exactly as one whose
 * listener throws, and it retries the read on its own: a deployment that makes the event readable
 * lets it go on.
 *
 * <p>Each entry also carries the subscription's role under its single-active-consumer lease ({@link
 * LeaseRole}), read from a registration that implements {@link LeaseRoleAware} and {@code
 * NOT_REPORTED} for any other. The role does not change the status rules: a standby is {@code
 * RUNNING} and shares the leader's lag. A standby subscription has no delivery errors and no failed
 * reads: it reads nothing, and its run of errors ends with its lease, so reading its health clears
 * the count, and it counts afresh when the subscription leads again. A projection runner's entry
 * keeps its errors while it stands by: they are batches it dead-lettered or skipped, holes in the
 * read model that standing by does not close, and they clear when it processes a clean batch.
 *
 * <p><b>Where lag is read.</b> A registration made with {@link #register(SubscriptionName,
 * SubscriptionLifecycle, OffsetStore, String)} measures its lag against the checkpoint in the
 * {@link OffsetStore} it names — a projection runner registers each projection with the offset
 * store of the pair it reads and commits through, so a projection routed to a read-model store is
 * measured against that store's checkpoints and its entry names the store ({@link
 * SubscriptionHealth#store()}). Every other registration reads the offset store this contributor
 * was built with: the event store's subscription checkpoint in the framework integrations.
 *
 * <p>Lag never makes a subscription {@code DOWN}. It is measured against the checkpoint all
 * replicas share, so every replica reports the same value: a new projection replaying the store, a
 * projection reset for a rebuild, or a burst of appends would read {@code DOWN} on every replica at
 * once, and a readiness probe would take the whole fleet out of service until the one active
 * consumer caught up. Alert on the {@code streamrune.subscriptions.lag} gauge instead. Consecutive
 * errors and failed reads are not {@code DOWN} either: the subscription is still retrying (a
 * dead-lettering or skipping projection is even still advancing), and taking the instance out of
 * service does not help it recover. An event that no replica can read fails the read on every
 * replica that leads the subscription in turn: a {@code DOWN} for it would take the whole fleet out
 * of service.
 *
 * <p><b>A store that does not answer.</b> {@link #health()} reads each checkpoint and then the head
 * of the event store, once for all subscriptions, and it never throws because of what a store, a
 * lease or a component of the application does. A subscription whose checkpoint cannot be read, and
 * every subscription while the head cannot be, reads {@code DEGRADED} with its last known lag (0
 * when there is none) and says so in its {@link SubscriptionHealth#reason() reason}; a {@code WARN}
 * names the cause at once and is repeated every few minutes. A database outage is no {@code DOWN}
 * here, for the reason lag is none: every replica would leave service at once. The call waits for
 * at most 2 seconds for the checkpoints and 2 seconds for the head, and sends a store one statement
 * at a time. A read that has not returned after 30 seconds, on a connection whose peer is gone,
 * lets a new one start beside it. The recorded start of a subscription is read again after a
 * minute.
 *
 * <p>When a {@link StreamRuneMetrics} is supplied, every {@link #health()} sample also reports each
 * subscription's lag via {@link StreamRuneMetrics#recordSubscriptionLag(SubscriptionName, long)} so
 * the lag is graphable/alertable as a meter, not just observable through the health status. With
 * the default {@link StreamRuneMetrics#NOOP} the behaviour is unchanged.
 *
 * <p>{@link #NOOP} is the contributor of a component that tracks no health: it registers nothing,
 * records nothing and reports no subscription. It is the default of every {@code
 * healthContributor(...)} builder method.
 */
public final class SubscriptionHealthContributor {

  private static final org.slf4j.Logger log =
      org.slf4j.LoggerFactory.getLogger(SubscriptionHealthContributor.class);

  // Names whose lease-role probe threw and was logged; guards the WARN to once per episode.
  private final Set<SubscriptionName> roleProbeFailedWarned = ConcurrentHashMap.newKeySet();

  // Names whose read-failure probe threw and was logged; guards the WARN to once per episode.
  private final Set<SubscriptionName> readProbeFailedWarned = ConcurrentHashMap.newKeySet();

  // Names whose state could not be asked; the same.
  private final Set<SubscriptionName> stateProbeFailedWarned = ConcurrentHashMap.newKeySet();

  /**
   * The stores that did not answer the last call: the WARN comes at once and is repeated while the
   * store does not answer. An answer takes the entry away.
   */
  private final Map<Object, FailureLogLimiter> unreadStores =
      Collections.synchronizedMap(new IdentityHashMap<>());

  /** The key of the head in {@link #unreadStores}: one object may be both kinds of store. */
  private static final Object HEAD = new Object();

  private final LongSupplier nanoTime;

  /**
   * How long a recorded start is reported without reading it again. It changes only when a
   * projection is reset or its checkpoint discarded, possibly by another instance.
   */
  private static final Duration START_KEPT = Duration.ofMinutes(1);

  private final ConcurrentHashMap<SubscriptionName, KnownStart> knownStarts =
      new ConcurrentHashMap<>();

  private final HealthReads reads;

  /** The default {@link #lagThreshold()}: 1000 events. */
  public static final long DEFAULT_LAG_THRESHOLD = 1000;

  /**
   * The contributor that tracks nothing: {@link #register}, {@link #replaceLifecycle}, {@link
   * #markTerminalError}, {@link #recordError}, {@link #recordSuccess} and {@link #unregister} do
   * nothing, {@link #health()} is empty, {@link #overallStatus()} is {@code UP} and {@link
   * #currentLag} is 0. It reads no store and emits no meter. A subscription built with it delivers
   * to its listener unwrapped ({@link HealthTrackingEventListener#tracking}).
   */
  public static final SubscriptionHealthContributor NOOP = new SubscriptionHealthContributor();

  private final EventStore eventStore;
  private final OffsetStore offsetStore;
  private final long lagThreshold;
  private final StreamRuneMetrics metrics;

  private final ConcurrentHashMap<SubscriptionName, SubscriptionEntry> subscriptions =
      new ConcurrentHashMap<>();

  /**
   * The checkpoint each name registered with its own offset store reads, and that store's name. A
   * name absent here reads {@link #offsetStore}. Kept apart from {@link #subscriptions} and, unlike
   * it, kept across {@link #unregister}: the live lag gauge outlives the entry (a meter is never
   * removed), and it must go on reading the checkpoint the registration's runner advances, not
   * {@link #offsetStore}, which holds no checkpoint for a projection routed to a read-model store.
   * One small entry per projection name; only a later {@link #register(SubscriptionName,
   * SubscriptionLifecycle, OffsetStore, String)} of the name replaces it.
   */
  private final ConcurrentHashMap<SubscriptionName, CheckpointSource> checkpointSources =
      new ConcurrentHashMap<>();

  /**
   * The last successfully computed lag per subscription, so the live {@code subscriptions.lag}
   * gauge can hold it across a failed store read instead of reporting 0 (the caught-up value).
   * Keyed separately from {@link #subscriptions} because {@link #register} wires the supplier gauge
   * BEFORE publishing the map entry, so the supplier can legitimately fire while no entry exists
   * yet.
   */
  private final ConcurrentHashMap<SubscriptionName, AtomicLong> lastKnownLag =
      new ConcurrentHashMap<>();

  /** The {@link #NOOP} contributor: no stores, no metrics, nothing registered. */
  private SubscriptionHealthContributor() {
    this.eventStore = null;
    this.offsetStore = null;
    this.lagThreshold = DEFAULT_LAG_THRESHOLD;
    this.metrics = StreamRuneMetrics.NOOP;
    this.reads = new HealthReads();
    this.nanoTime = System::nanoTime;
  }

  /**
   * A contributor with the {@link #DEFAULT_LAG_THRESHOLD} and no metrics.
   *
   * @param eventStore the event store to read the head from
   * @param offsetStore the offset store that holds the checkpoints
   */
  public SubscriptionHealthContributor(EventStore eventStore, OffsetStore offsetStore) {
    this(eventStore, offsetStore, DEFAULT_LAG_THRESHOLD, StreamRuneMetrics.NOOP);
  }

  /**
   * A contributor with the {@link #DEFAULT_LAG_THRESHOLD} and an explicit metrics collector, so the
   * integrations can wire the auto-configured {@link StreamRuneMetrics} bean (and {@code
   * streamrune.subscriptions.lag} is emitted). With {@link StreamRuneMetrics#NOOP} the behaviour is
   * identical to {@link #SubscriptionHealthContributor(EventStore, OffsetStore)}.
   *
   * @param eventStore the event store to read the head from
   * @param offsetStore the offset store that holds the checkpoints
   * @param metrics the collector that receives the lag gauge
   */
  public SubscriptionHealthContributor(
      EventStore eventStore, OffsetStore offsetStore, StreamRuneMetrics metrics) {
    this(eventStore, offsetStore, DEFAULT_LAG_THRESHOLD, metrics);
  }

  /**
   * A contributor with the given {@link #lagThreshold()} and no metrics.
   *
   * @param eventStore the event store to read the head from
   * @param offsetStore the offset store that holds the checkpoints
   * @param lagThreshold the lag, in events, at which a running subscription is reported {@code
   *     DEGRADED}
   */
  public SubscriptionHealthContributor(
      EventStore eventStore, OffsetStore offsetStore, long lagThreshold) {
    this(eventStore, offsetStore, lagThreshold, StreamRuneMetrics.NOOP);
  }

  /**
   * Creates a contributor with the given lag threshold and metrics collector.
   *
   * @param lagThreshold the lag, in events, at which a running subscription is reported {@code
   *     DEGRADED} — see {@link #lagThreshold()}; at least 1
   * @param metrics the collector that receives the lag gauge; {@link StreamRuneMetrics#NOOP} for
   *     none, not {@code null}
   * @throws IllegalArgumentException if {@code lagThreshold} is below 1
   * @throws NullPointerException if {@code metrics} is {@code null}
   * @param eventStore the event store to read the head from
   * @param offsetStore the offset store that holds the checkpoints
   */
  public SubscriptionHealthContributor(
      EventStore eventStore,
      OffsetStore offsetStore,
      long lagThreshold,
      StreamRuneMetrics metrics) {
    this(eventStore, offsetStore, lagThreshold, metrics, new HealthReads(), System::nanoTime);
  }

  /** With the bounds of the store reads, and the clock of the repeated WARNs. */
  SubscriptionHealthContributor(
      EventStore eventStore,
      OffsetStore offsetStore,
      long lagThreshold,
      StreamRuneMetrics metrics,
      HealthReads reads,
      LongSupplier nanoTime) {
    if (lagThreshold < 1) {
      throw new IllegalArgumentException(
          "lagThreshold must be at least 1 event, was " + lagThreshold);
    }
    this.eventStore = eventStore;
    this.offsetStore = offsetStore;
    this.lagThreshold = lagThreshold;
    this.metrics =
        GuardedMetrics.of(
            Objects.requireNonNull(metrics, "metrics is required"),
            "SubscriptionHealthContributor");
    this.reads = reads;
    this.nanoTime = nanoTime;
  }

  /**
   * The lag, in events between the global head and a subscription's checkpoint, at or above which a
   * running subscription is reported {@code DEGRADED}. Lag alone never reports {@code DOWN}.
   *
   * @return the lag, in events, at which a running subscription is reported {@code DEGRADED}
   */
  public long lagThreshold() {
    return lagThreshold;
  }

  /**
   * Registers {@code subscription} under {@code name}, starting a fresh episode (no errors, not
   * terminally halted), on whatever checkpoint source {@code name} already has. A name never given
   * one by {@link #register(SubscriptionName, SubscriptionLifecycle, OffsetStore, String)} is
   * measured against the offset store this contributor was built with, and its entry names no
   * store. A name that was given one keeps it: a subscription self-registers this way when it
   * starts ({@code PollingEventSubscription}, {@code HybridEventSubscription}), and the live
   * subscription a projection runner's {@link ContinuousProjectionRunner.SubscriptionFactory}
   * builds for a projection routed to a read-model store must not repoint that projection's lag at
   * this contributor's offset store, where it has no row. Only the four-argument {@code register}
   * changes a name's source.
   *
   * @param name the subscription's name; for a projection, its projection name
   * @param subscription the lifecycle whose state the entry reports
   */
  public void register(SubscriptionName name, SubscriptionLifecycle subscription) {
    if (this == NOOP) {
      return;
    }
    registerEntry(name, subscription);
  }

  /**
   * Registers {@code subscription} under {@code name}, starting a fresh episode, with its lag
   * measured against {@code checkpoints} instead of the offset store this contributor was built
   * with. A projection runner registers each projection this way, with the offset store of the pair
   * it reads the projection's position from and commits it through: a projection routed to a
   * read-model store keeps its checkpoint in that store, so measured against this contributor's
   * offset store its lag would grow with every append and the entry would read {@code DEGRADED}
   * however current the read model is.
   *
   * <p>The source holds for {@code name} until the next call of this method: {@link
   * #replaceLifecycle} keeps it, so does the two-argument {@link #register(SubscriptionName,
   * SubscriptionLifecycle)}, and so does {@link #unregister}, because the live lag gauge keeps
   * reading after the entry is gone.
   *
   * @param name the subscription's name; for a projection, its projection name
   * @param subscription the lifecycle whose state the entry reports
   * @param checkpoints the offset store holding {@code name}'s checkpoint; not {@code null}
   * @param store the name of the checkpoint target {@code checkpoints} belongs to ({@link
   *     org.streamrune.core.projection.CheckpointTarget#name()}), reported as {@link
   *     SubscriptionHealth#store()}; {@code null} for a runner's default pair, which has none
   * @throws NullPointerException if {@code checkpoints} is {@code null}
   */
  public void register(
      SubscriptionName name,
      SubscriptionLifecycle subscription,
      OffsetStore checkpoints,
      String store) {
    Objects.requireNonNull(checkpoints, "checkpoints is required");
    if (this == NOOP) {
      return;
    }
    // Before the entry and the lag gauge: the gauge may sample the moment it is registered.
    checkpointSources.put(name, new CheckpointSource(checkpoints, store));
    registerEntry(name, subscription);
  }

  /**
   * Publishes a fresh entry for {@code name} on whatever checkpoint source {@code name} has: the
   * shared body of both {@code register} methods and of {@link #replaceLifecycle}'s fallback.
   */
  private void registerEntry(SubscriptionName name, SubscriptionLifecycle subscription) {
    // A fresh registration starts with no held lag, so a restarted/reset projection
    // never inherits the previous incarnation's last known value. Cleared before the gauge is
    // registered, since registration may sample the supplier immediately.
    lastKnownLag.remove(name);
    knownStarts.remove(name);
    // Register the live supplier lag gauge BEFORE publishing the map entry. If the
    // map entry went in first, a concurrent health scrape could observe it and call
    // metrics.recordSubscriptionLag(name, ...) — registering a competing PUSH gauge with the same
    // name+tag — before this supplier gauge is registered. Micrometer then dedups by id and
    // DISCARDS the supplier, permanently freezing streamrune.subscriptions.lag for that
    // subscription at its startup sample. Registering the supplier first means
    // the push-path guard (supplierBackedLagGauges.containsKey) always short-circuits, so no
    // competing meter is created. currentLag(name) reads the event store / offset store, not the
    // subscriptions map, and returns 0 defensively on any failure, so it is safe to call before the
    // map entry exists. Idempotent per name (the metrics impl registers the meter once).
    //
    // The metrics are guarded (GuardedMetrics) — this sits BEFORE subscriptions.put.
    // registerSubscriptionLagGauge performs live registry operations (MicrometerStreamRuneMetrics
    // does registry.remove + Gauge.builder(...).register(registry)) that can throw: a
    // PrometheusMeterRegistry rejects a meter whose id collides with an existing collector using
    // different label keys, a user MeterFilter can throw, and a registry mid-shutdown throws
    // IllegalStateException. Propagating would publish NO health entry for the projection and end
    // ContinuousProjectionRunner.run(), which registers inside its try: a projection that could
    // process everything reported DOWN because a meter could not be registered. Health tracking
    // degrades to "no lag meter". Only a VirtualMachineError leaves the guard, and run() registers
    // inside its try so even that hits the finally bookkeeping.
    metrics.registerSubscriptionLagGauge(name, () -> currentLag(name));
    // A fresh registration replaces any prior entry, clearing a previous terminal-error marking so
    // a restarted/reset projection starts healthy again.
    subscriptions.put(
        name,
        new SubscriptionEntry(
            subscription,
            new AtomicInteger(0),
            new AtomicBoolean(false),
            new AtomicBoolean(false),
            new AtomicBoolean(false)));
  }

  /**
   * Swaps the {@link SubscriptionLifecycle} view backing an existing, non-terminal entry for {@code
   * name}, preserving its accrued {@code errorCount} (and the terminal-error / push- path-warned
   * flags) instead of starting a fresh episode.
   *
   * <p>{@link #register} always starts fresh (errorCount reset to 0) — correct for a genuinely new
   * registration, but wrong for the catch-up-&gt;live transition: the standby view registered by
   * the {@code ContinuousProjectionRunner} for its whole run may have just accrued errors from a
   * dead-lettered/skipped catch-up chunk, and swapping in the live lifecycle via plain {@code
   * register} silently discarded that count the instant the runner reported itself LIVE — a poison
   * in the very last catch-up page followed by a quiet live stream then read UP over a read model
   * with a hole, with no clean batch ever having run to legitimately earn it. This keeps the error
   * count intact across the swap so the DEGRADED verdict earned during catch-up survives into LIVE
   * until a genuinely clean batch resets it via {@link #recordSuccess}.
   *
   * <p>Falls back to a fresh registration — a fresh episode, on the checkpoint source {@code name}
   * was last registered with — only when no entry is currently registered for {@code name} (nothing
   * to preserve). A <b>terminally errored</b> existing entry is NOT a fresh-register case —
   * swapping in a fresh entry silently cleared {@code terminalError} back to {@code false}, i.e.
   * DOWN silently became UP, exactly the "silently resurrect" outcome this javadoc has always said
   * must not happen. A terminal entry takes the SAME swap-only path as any other existing entry:
   * only the {@link SubscriptionLifecycle} reference changes, and {@code errorCount}/{@code
   * terminalError}/{@code pushPathDeadWarned} — including a {@code true} {@code terminalError} —
   * carry over unchanged, because those are the SAME {@link
   * java.util.concurrent.atomic.AtomicBoolean}/{@link java.util.concurrent.atomic.AtomicInteger}
   * instances, not copied values. The runner does not call this after {@link #markTerminalError} in
   * practice, but the method stays total and correct either way.
   *
   * @param name the name of the subscription
   * @param subscription the lifecycle view that replaces the current one
   */
  public void replaceLifecycle(SubscriptionName name, SubscriptionLifecycle subscription) {
    if (this == NOOP) {
      return;
    }
    SubscriptionEntry existing = subscriptions.get(name);
    if (existing == null) {
      registerEntry(name, subscription);
      return;
    }
    subscriptions.put(
        name,
        new SubscriptionEntry(
            subscription,
            existing.errorCount(),
            existing.terminalError(),
            existing.pushPathDeadWarned(),
            existing.checkpointAheadWarned()));
  }

  /**
   * Current processing lag for {@code name} — the gap between the global stream head and the
   * subscription's last committed offset — computed on demand. Backs the live {@code
   * subscriptions.lag} supplier gauge so a metrics scrape reads current lag without a
   * health-endpoint scrape. Never throws into a scrape.
   *
   * <p><b>A failed read must not look healthy.</b> Swallowing every {@link RuntimeException} and
   * returning {@code 0}, silently, would report the value a perfectly caught-up subscription
   * reports. So a {@code statement_timeout} on {@code lastGlobalOffset()}, a revoked {@code
   * subscription_checkpoint} SELECT grant, or a momentarily exhausted pool would make every scrape
   * read lag=0 while the projection makes no progress and the backlog grows — and {@code
   * docs/guide/production.md}'s "alert on rising {@code streamrune.subscriptions.lag}" would be
   * structurally unfirable during exactly the store trouble it exists to catch, with no log line to
   * correlate against.
   *
   * <p>The gauge HOLDS ITS LAST KNOWN VALUE on a read failure and a WARN naming the subscription is
   * logged for the scrape — the same discipline as {@code OutboxPoller.sampleObservability} /
   * {@code DeadLetterRetryRunner.sampleObservability}, whose backlog gauges also hold rather than
   * reset. Before the first successful sample there is no last known value and 0 is reported,
   * accompanied by that WARN.
   *
   * <p>An {@link UnsupportedOperationException} from the store is not a failure but a permanent
   * capability gap (the store cannot report its head at all): that path returns 0 without a WARN,
   * see {@link #computeLag(SubscriptionName)}.
   *
   * @param name the name of the subscription
   * @return the current lag, in events
   */
  public long currentLag(SubscriptionName name) {
    if (this == NOOP) {
      return 0;
    }
    AtomicLong lastKnown = lastKnownLag.computeIfAbsent(name, k -> new AtomicLong(0));
    try {
      long lag = computeLag(name).lag();
      lastKnown.set(lag);
      return lag;
    } catch (RuntimeException e) {
      long held = lastKnown.get();
      log.warn(
          "Failed to compute lag for subscription '{}' this scrape;"
              + " streamrune.subscriptions.lag holds its last known value ({}): {}",
          name,
          held,
          e.getMessage());
      return held;
    }
  }

  /**
   * Removes {@code name}'s entry from {@link #health()}. The checkpoint source a {@link
   * #register(SubscriptionName, SubscriptionLifecycle, OffsetStore, String)} gave it is kept, so
   * the lag gauge, which outlives the entry, still reads the right checkpoint.
   *
   * @param name the subscription to remove
   */
  public void unregister(SubscriptionName name) {
    subscriptions.remove(name);
    roleProbeFailedWarned.remove(name);
    readProbeFailedWarned.remove(name);
    stateProbeFailedWarned.remove(name);
    lastKnownLag.remove(name);
    knownStarts.remove(name);
  }

  /**
   * Marks the subscription {@code name} as terminally halted: its health is forced to {@link
   * SubscriptionHealth.Status#DOWN} and STAYS DOWN, surviving the runner thread's exit. Unlike
   * {@link #unregister(SubscriptionName)}, the subscription remains in the health view so {@link
   * #overallStatus()} keeps reporting DOWN while the read model is permanently frozen.
   *
   * <p>Called by a projection runner on a <em>permanent ERROR exit</em> (e.g. the default HALT
   * strategy exhausting its retry budget, or a live subscription dying unexpectedly) instead of
   * unregistering. A deliberate CLEAN stop (app shutdown / {@code stopProjections}) still
   * unregisters; a leadership-loss STANDBY wait never reaches this path — so only a genuine halt
   * reports DOWN.
   *
   * <p>If the subscription is not currently registered (a projection that halted during catch-up,
   * before its live subscription was registered), a synthetic terminal-DOWN entry is created so the
   * halt is still visible in the health endpoint.
   *
   * @param name the name of the subscription that is halted
   */
  public void markTerminalError(SubscriptionName name) {
    if (this == NOOP) {
      return;
    }
    subscriptions.compute(
        name,
        (k, existing) -> {
          if (existing == null) {
            return new SubscriptionEntry(
                null,
                new AtomicInteger(0),
                new AtomicBoolean(true),
                new AtomicBoolean(false),
                new AtomicBoolean(false));
          }
          existing.terminalError().set(true);
          return existing;
        });
  }

  /**
   * Records a failed delivery of the subscription.
   *
   * @param name the name of the subscription
   */
  public void recordError(SubscriptionName name) {
    var entry = subscriptions.get(name);
    if (entry != null) {
      entry.errorCount().incrementAndGet();
    }
  }

  /**
   * Records a successful delivery of the subscription.
   *
   * @param name the name of the subscription
   */
  public void recordSuccess(SubscriptionName name) {
    var entry = subscriptions.get(name);
    if (entry != null) {
      entry.errorCount().set(0);
    }
  }

  /**
   * A sample of every registered subscription. It does not throw because a store or a component of
   * the application fails, and it waits for the stores for 4 seconds at most: see the class
   * documentation.
   *
   * @return a sample of every registered subscription
   */
  public List<SubscriptionHealth> health() {
    return report(null).subscriptions();
  }

  /**
   * {@link #health()} and the head of {@code shown}, for a health check that shows both. The head
   * is read once for the two, within the same limits.
   *
   * @param shown the event store whose head the check shows, or {@code null} for none
   * @return the subscriptions and the head
   * @hidden
   */
  @Internal
  public HealthReport report(EventStore shown) {
    var entries = new ArrayList<>(subscriptions.entrySet());
    // The checkpoints are read BEFORE the head. The head only grows and a checkpoint never passes
    // the head it was read against, so in this order a checkpoint above the head cannot come from
    // a batch committing between the reads (read the other way round, an old head and a newer
    // checkpoint can pair up): see lagOf.
    Map<SubscriptionName, Sample<Checkpoint>> checkpoints =
        readCheckpoints(entries.stream().map(Map.Entry::getKey).toList());
    // Without a checkpoint there is nothing to compare the head with.
    boolean compared = checkpoints.values().stream().anyMatch(Sample::isRead);
    Map<EventStore, HealthReads.Answer<Head>> heads =
        readHeads(compared ? eventStore : null, shown);
    Sample<Head> head = compared ? headToCompare(heads.get(eventStore)) : Sample.notAsked();
    List<SubscriptionHealth> healths =
        entries.stream()
            .map(e -> computeHealth(e.getKey(), e.getValue(), checkpoints.get(e.getKey()), head))
            .toList();
    if (shown == null) {
      return new HealthReport(healths, 0, null);
    }
    HealthReads.Answer<Head> answer = heads.get(shown);
    if (answer == null || answer.failed()) {
      return new HealthReport(healths, 0, messageOf(answer));
    }
    GlobalOffset offset = answer.value().offset();
    return new HealthReport(healths, offset == null ? 0 : offset.value(), null);
  }

  private static String messageOf(HealthReads.Answer<?> answer) {
    if (answer == null) {
      return "no answer in time";
    }
    String message = answer.failure().getMessage();
    return message != null ? message : answer.failure().getClass().getName();
  }

  /** What came of reading each checkpoint; a store that does not answer all of them is logged. */
  private Map<SubscriptionName, Sample<Checkpoint>> readCheckpoints(List<SubscriptionName> names) {
    var namesByStore = new IdentityHashMap<OffsetStore, List<SubscriptionName>>();
    names.forEach(
        name -> namesByStore.computeIfAbsent(storeOf(name), _ -> new ArrayList<>()).add(name));
    var answers = new ConcurrentHashMap<SubscriptionName, HealthReads.Answer<Checkpoint>>();
    var readsByStore = new IdentityHashMap<Object, List<Runnable>>();
    namesByStore.forEach(
        (store, itsNames) ->
            readsByStore.put(
                store,
                itsNames.stream()
                    .<Runnable>map(
                        name ->
                            () ->
                                answers.put(
                                    name, HealthReads.ask(() -> readCheckpoint(store, name))))
                    .toList()));
    reads.run(readsByStore);
    // A copy: an answer that comes later is newer than the head and must not meet it.
    var inTime = Map.copyOf(answers);
    var checkpoints = new HashMap<SubscriptionName, Sample<Checkpoint>>();
    namesByStore.forEach(
        (store, itsNames) -> {
          var unread = new ArrayList<String>();
          String cause = null;
          for (SubscriptionName name : itsNames) {
            HealthReads.Answer<Checkpoint> answer = inTime.get(name);
            checkpoints.put(name, Sample.of(answer));
            if (answer == null || answer.failed()) {
              unread.add(name.value());
              cause = cause == null ? causeOf(answer) : cause;
            }
          }
          if (unread.isEmpty()) {
            unreadStores.remove(store);
            return;
          }
          long calls = unansweredCallsToReport(store);
          if (calls > 0) {
            log.warn(
                "The checkpoints of {} could not be read for the health check: {}. They read"
                    + " DEGRADED with their last known lag until the store answers ({} health"
                    + " call(s) since the last report)",
                unread,
                cause,
                calls);
          }
        });
    return checkpoints;
  }

  /** Counts a health call {@code store} did not answer; how many to report, 0 for no report now. */
  private long unansweredCallsToReport(Object store) {
    FailureLogLimiter limiter =
        unreadStores.computeIfAbsent(store, _ -> new FailureLogLimiter(nanoTime));
    limiter.count();
    return limiter.claim();
  }

  private Checkpoint readCheckpoint(OffsetStore store, SubscriptionName name) {
    ProjectionName row = ProjectionName.of(name.value());
    GlobalOffset offset =
        Objects.requireNonNull(store.getLastOffset(row), "the store returned no offset");
    KnownStart known = knownStarts.get(name);
    if (known != null && System.nanoTime() - known.readAt() < START_KEPT.toNanos()) {
      return new Checkpoint(offset, known.start());
    }
    GlobalOffset start = store.startOffset(row).orElse(null);
    if (start == null) {
      knownStarts.remove(name);
    } else {
      knownStarts.put(name, new KnownStart(start, System.nanoTime()));
    }
    return new Checkpoint(offset, start);
  }

  /** The heads of the given stores, read side by side; {@code null} stands for no store. */
  private Map<EventStore, HealthReads.Answer<Head>> readHeads(EventStore... stores) {
    Map<EventStore, HealthReads.Answer<Head>> answers =
        Collections.synchronizedMap(new IdentityHashMap<>());
    var toRead = new IdentityHashMap<Object, List<Runnable>>();
    for (EventStore store : stores) {
      if (store != null) {
        toRead.put(
            store,
            List.of(() -> answers.put(store, HealthReads.ask(() -> headOfTheStream(store)))));
      }
    }
    reads.run(toRead);
    synchronized (answers) {
      // A copy: an answer that comes later must not change what this call reports.
      return new IdentityHashMap<>(answers);
    }
  }

  /** The head the checkpoints are compared with; one that could not be read is logged. */
  private Sample<Head> headToCompare(HealthReads.Answer<Head> head) {
    if (head != null && !head.failed()) {
      unreadStores.remove(HEAD);
      return Sample.of(head);
    }
    long calls = unansweredCallsToReport(HEAD);
    if (calls > 0) {
      log.warn(
          "The head of the event store could not be read for the health check: {}. Every"
              + " subscription reads DEGRADED with its last known lag until the store answers ({}"
              + " health call(s) since the last report)",
          causeOf(head),
          calls);
    }
    return Sample.of(head);
  }

  private static String causeOf(HealthReads.Answer<?> answer) {
    return answer == null ? "no answer in time" : answer.failure().toString();
  }

  /**
   * The aggregate status of a fresh {@link #health()} sample. A health check that also reports the
   * individual subscriptions should use {@link #overallStatus(List)} on the sample it reports: each
   * call here samples every subscription again, so the two could disagree.
   *
   * @return the aggregate status of a fresh sample
   */
  public SubscriptionHealth.Status overallStatus() {
    return overallStatus(health());
  }

  /**
   * The aggregate status of one health sample: {@code DOWN} if any subscription is {@code DOWN},
   * otherwise {@code DEGRADED} if any is {@code DEGRADED}, otherwise {@code UP} (also for an empty
   * sample).
   *
   * @param healths the sample to aggregate
   * @return the aggregate status of the sample
   */
  public static SubscriptionHealth.Status overallStatus(List<SubscriptionHealth> healths) {
    if (healths.isEmpty()) {
      return SubscriptionHealth.Status.UP;
    }
    if (healths.stream().anyMatch(h -> h.status() == SubscriptionHealth.Status.DOWN)) {
      return SubscriptionHealth.Status.DOWN;
    }
    if (healths.stream().anyMatch(h -> h.status() == SubscriptionHealth.Status.DEGRADED)) {
      return SubscriptionHealth.Status.DEGRADED;
    }
    return SubscriptionHealth.Status.UP;
  }

  private SubscriptionHealth computeHealth(
      SubscriptionName name,
      SubscriptionEntry entry,
      Sample<Checkpoint> checkpoint,
      Sample<Head> head) {
    LeaseRole role = roleOf(name, entry.subscription());
    // A standby delivers no page, so no delivered page can end the run of errors it had when it
    // lost its lease: the run ended with the lease. It reports none, and the count starts afresh
    // when the subscription leads again. A projection runner's errors are holes in the shared read
    // model instead, which standing by does not close: its views keep them (StandbyKeepsErrors).
    if (role == LeaseRole.STANDBY && !(entry.subscription() instanceof StandbyKeepsErrors)) {
      entry.errorCount().set(0);
    }
    int errors =
        (int)
            Math.min(
                Integer.MAX_VALUE,
                (long) entry.errorCount().get()
                    + (role == LeaseRole.STANDBY ? 0 : failedReadsOf(name, entry.subscription())));
    CheckpointSource source = checkpointSources.get(name);
    String store = source == null ? null : source.store();
    GlobalOffset startOffset = checkpoint.isRead() ? checkpoint.value().start() : null;
    boolean lagRead = checkpoint.isRead() && head.isRead();
    LagSample sample =
        lagRead
            ? lagOf(name, checkpoint.value().offset(), head.value())
            : new LagSample(heldLagOf(name), false);
    long lag = sample.lag();
    // The metrics are guarded (GuardedMetrics): computeHealth() runs once per subscription for
    // EVERY health() call, and a metrics-backend hiccup must not fail the whole /health scrape.
    // The guard logs the first failure and then at most once per interval, so a persistently
    // throwing sink does not flood the log at scrape cadence.
    // A lag that was not read is not recorded: the meter holds its last value.
    if (lagRead) {
      lastKnownLag.computeIfAbsent(name, _ -> new AtomicLong()).set(lag);
      metrics.recordSubscriptionLag(name, lag);
    }
    if (entry.terminalError().get()) {
      // Definitively halted projection: report DOWN regardless of lag/error-count, and do not
      // require a live subscription — it may already be gone after the runner thread exited.
      SubscriptionLifecycleState state =
          stateOf(name, entry.subscription()).orElse(SubscriptionLifecycleState.STOPPED);
      return new SubscriptionHealth(
          name, state, lag, errors, SubscriptionHealth.Status.DOWN, role, store, startOffset);
    }
    Optional<SubscriptionLifecycleState> known = stateOf(name, entry.subscription());
    SubscriptionLifecycleState state = known.orElse(SubscriptionLifecycleState.RUNNING);
    if (state == SubscriptionLifecycleState.STOPPED) {
      return new SubscriptionHealth(
          name, state, lag, errors, SubscriptionHealth.Status.DOWN, role, store, startOffset);
    }
    var reasons = new ArrayList<String>();
    if (known.isEmpty()) {
      reasons.add("the subscription does not report its state");
    }
    if (state == SubscriptionLifecycleState.PAUSED) {
      reasons.add("paused");
    }
    if (!checkpoint.isRead()) {
      reasons.add("the checkpoint cannot be read (" + checkpoint.unread() + ")");
    } else if (!head.isRead()) {
      reasons.add("the head of the event store cannot be read (" + head.unread() + ")");
    }
    if (errors > 0) {
      reasons.add(errors + " failed deliveries or reads in a row");
    }
    if (sample.checkpointAhead()) {
      reasons.add("the checkpoint is ahead of the event store");
    }
    if (lag >= lagThreshold) {
      reasons.add("the lag is at or above " + lagThreshold);
    }
    if (pushPathIsDead(name, entry, state)) {
      reasons.add("the LISTEN/NOTIFY push path is down");
    }
    // Lag, errors and failed reads describe a subscription that is still running and retrying, so
    // they are DEGRADED however large they grow: see the class documentation.
    return reasons.isEmpty()
        ? new SubscriptionHealth(
            name, state, lag, errors, SubscriptionHealth.Status.UP, role, store, startOffset)
        : new SubscriptionHealth(
            name,
            state,
            lag,
            errors,
            SubscriptionHealth.Status.DEGRADED,
            role,
            store,
            startOffset,
            String.join("; ", reasons));
  }

  /**
   * The state a registration reports; empty for one without a subscription, and for one that throws
   * or returns {@code null}, which logs one WARN per episode.
   */
  private Optional<SubscriptionLifecycleState> stateOf(
      SubscriptionName name, SubscriptionLifecycle subscription) {
    if (subscription == null) {
      return Optional.empty();
    }
    return Optional.ofNullable(
        probe(
            name,
            subscription::state,
            null,
            stateProbeFailedWarned,
            "State probe failed for subscription '{}' — it reads DEGRADED until the probe answers"
                + " again"));
  }

  /**
   * The role a registration reports; {@code NOT_REPORTED} for one that is not role-aware, and for
   * one whose probe fails — a custom {@link LeaseRoleAware} must not take the whole health scrape
   * down.
   */
  private LeaseRole roleOf(SubscriptionName name, SubscriptionLifecycle subscription) {
    if (!(subscription instanceof LeaseRoleAware aware)) {
      return LeaseRole.NOT_REPORTED;
    }
    return probe(
        name,
        aware::leaseRole,
        LeaseRole.NOT_REPORTED,
        roleProbeFailedWarned,
        "Lease-role probe failed for subscription '{}' — it reports NOT_REPORTED until the probe"
            + " answers again");
  }

  /**
   * The reads of the event stream that failed in a row for a registration that is {@link
   * ReadFailureAware}; {@code 0} for any other, and for one whose probe fails — a custom
   * implementation must not take the whole health scrape down.
   */
  private int failedReadsOf(SubscriptionName name, SubscriptionLifecycle subscription) {
    if (!(subscription instanceof ReadFailureAware aware)) {
      return 0;
    }
    return Math.max(
        0,
        probe(
            name,
            aware::consecutiveReadFailures,
            0,
            readProbeFailedWarned,
            "Read-failure probe failed for subscription '{}' — its failed reads are not counted"
                + " until the probe answers again"));
  }

  /**
   * What {@code question} answers, or {@code fallback} when it throws or answers {@code null}. A
   * failing probe logs {@code warning} once per episode: it is armed again when the probe answers.
   */
  private static <T> T probe(
      SubscriptionName name,
      Supplier<T> question,
      T fallback,
      Set<SubscriptionName> warned,
      String warning) {
    HealthReads.Answer<T> answer =
        HealthReads.ask(() -> Objects.requireNonNull(question.get(), "the probe returned null"));
    if (!answer.failed()) {
      warned.remove(name);
      return answer.value();
    }
    if (warned.add(name)) {
      log.warn(warning, name, answer.failure());
    }
    return fallback;
  }

  /**
   * Whether a dead LISTEN/NOTIFY push path makes the subscription DEGRADED.
   *
   * <p>A hybrid subscription that loses its push path keeps delivering — polling guarantees it — so
   * this must never be DOWN, and it must never downgrade an already-DOWN/DEGRADED verdict. But it
   * must not read UP either: without this, a listener that failed at startup, or that cannot get a
   * LISTEN connection back ({@code max_connections} reached, credentials scoped to the main pool
   * only, TLS handshake failure, a failed-over primary that is not reachable), left every
   * subscription silently delivering at the poll interval instead of in milliseconds, with {@code
   * /health} UP and every metric reading healthy. {@code
   * streamrune.subscriptions.listener.reconnects} could not express it: a listener that dies before
   * its first reconnect never increments it, and one that dies after exhausting a finite cap stops
   * incrementing it — both read exactly what a healthy listener reads.
   *
   * <p>The WARN fires once per transition into the dead state, not once per health scrape: a health
   * endpoint is scraped continuously and a per-scrape log would bury the signal it is meant to
   * raise. Recovery (a push path back to LIVE) re-arms it, so a flapping listener is visible as
   * repeated warnings rather than one lost line.
   */
  private boolean pushPathIsDead(
      SubscriptionName name, SubscriptionEntry entry, SubscriptionLifecycleState state) {
    if (!(entry.subscription() instanceof PushHealthAware pushAware)) {
      return false;
    }
    HealthReads.Answer<PushHealthAware.PushPathStatus> pushStatus =
        HealthReads.ask(pushAware::pushPathStatus);
    if (pushStatus.failed()) {
      // Health reporting must never be taken out by a subscription's own probe.
      log.warn("Push-path health probe failed for subscription '{}'", name, pushStatus.failure());
      return false;
    }
    if (pushStatus.value() != PushHealthAware.PushPathStatus.DEAD) {
      // LIVE, or NOT_CONFIGURED (a pollingOnly subscription — expected, never a fault).
      entry.pushPathDeadWarned().set(false);
      return false;
    }
    // A subscription that is not RUNNING is already described by its lifecycle state; a stopped
    // subscription's listener is legitimately down and must not be reported as a degradation.
    if (state != SubscriptionLifecycleState.RUNNING) {
      return false;
    }
    if (entry.pushPathDeadWarned().compareAndSet(false, true)) {
      log.warn(
          "Subscription '{}' has a DEAD LISTEN/NOTIFY push path — delivery continues via polling"
              + " but at the poll interval instead of in milliseconds until the push path is back."
              + " The listener failed to start, exhausted its reconnect cap, or has been without a"
              + " LISTEN connection for longer than its reconnect grace; check the listener's"
              + " earlier ERROR and WARN lines. Reported as DEGRADED in subscription health.",
          name);
    }
    return true;
  }

  /**
   * One lag sample: the gap between the stream head and the checkpoint, never negative, and whether
   * the checkpoint was found ahead of the head.
   */
  private record LagSample(long lag, boolean checkpointAhead) {
    static final LagSample UNKNOWN = new LagSample(0, false);
  }

  /**
   * What came of a store read.
   *
   * @param value the answer, or {@code null} when there is none
   * @param unread why there is none, without the message of an exception
   */
  private record Sample<T>(T value, String unread) {
    static <T> Sample<T> of(HealthReads.Answer<T> answer) {
      if (answer == null) {
        return new Sample<>(null, "no answer in time");
      }
      return answer.failed()
          ? new Sample<>(null, answer.failure().getClass().getName())
          : new Sample<>(answer.value(), null);
    }

    static <T> Sample<T> notAsked() {
      return new Sample<>(null, "not asked");
    }

    boolean isRead() {
      return value != null;
    }
  }

  /**
   * A checkpoint as a health call read it.
   *
   * @param start the recorded start, or {@code null} for none
   */
  private record Checkpoint(GlobalOffset offset, GlobalOffset start) {}

  /**
   * @param readAt when it was read, in {@link System#nanoTime()}
   */
  private record KnownStart(GlobalOffset start, long readAt) {}

  /**
   * @param offset the head of the event stream, or {@code null} for a store that cannot report it
   */
  private record Head(GlobalOffset offset) {}

  private OffsetStore storeOf(SubscriptionName name) {
    CheckpointSource source = checkpointSources.get(name);
    return source == null ? offsetStore : source.checkpoints();
  }

  private long heldLagOf(SubscriptionName name) {
    AtomicLong held = lastKnownLag.get(name);
    return held == null ? 0 : held.get();
  }

  private LagSample computeLag(SubscriptionName name) {
    // The checkpoint before the head, as in health().
    GlobalOffset checkpoint = storeOf(name).getLastOffset(ProjectionName.of(name.value()));
    return lagOf(name, checkpoint, headOfTheStream(eventStore));
  }

  private static Head headOfTheStream(EventStore eventStore) {
    // EventStore.lastGlobalOffset() reports the head of the global stream. Reading it with
    // readGlobalStream(Long.MAX_VALUE - 1, 1) would not do: that returns events with an offset
    // STRICTLY GREATER than the argument, always empty against a real store, so the head would
    // be 0 and no lag would ever be reported.
    try {
      return new Head(eventStore.lastGlobalOffset());
    } catch (UnsupportedOperationException _) {
      return new Head(null);
    }
  }

  /**
   * The lag of a checkpoint that was read before {@code head}. A checkpoint above such a head means
   * that the database is inconsistent: the event table was restored to an earlier point than the
   * checkpoint, or rows were deleted, and the events later appended at the offsets in between are
   * never delivered to this subscription.
   */
  private LagSample lagOf(SubscriptionName name, GlobalOffset checkpoint, Head head) {
    GlobalOffset globalHead = head.offset();
    if (globalHead == null) {
      // Lag is unknown; report 0 rather than failing the health endpoint. Lifecycle- and
      // error-based checks still apply.
      return LagSample.UNKNOWN;
    }
    SubscriptionEntry entry = subscriptions.get(name);
    if (checkpoint.value() > globalHead.value()) {
      if (entry != null && entry.checkpointAheadWarned().compareAndSet(false, true)) {
        log.warn(
            "Subscription '{}' has its checkpoint at offset {}, ahead of the event stream head {}."
                + " A consistent database never shows this: the event table was restored to an"
                + " earlier point than the checkpoint, or events were deleted, and the events"
                + " appended at the offsets in between will never reach this subscription. Restore"
                + " both to the same point (see the backup and restore section of the production"
                + " guide). Reported as DEGRADED in subscription health, with lag 0.",
            name,
            checkpoint.value(),
            globalHead.value());
      }
      return new LagSample(0, true);
    }
    if (entry != null) {
      entry.checkpointAheadWarned().set(false);
    }
    return new LagSample(globalHead.value() - checkpoint.value(), false);
  }

  /**
   * Where one registration's checkpoint is read.
   *
   * @param checkpoints the offset store holding the checkpoint
   * @param store the checkpoint target's name, or {@code null} when it has none
   */
  private record CheckpointSource(OffsetStore checkpoints, String store) {}

  /**
   * @param pushPathDeadWarned one-shot latch so the dead-push-path WARN fires once per transition
   *     rather than once per health scrape; cleared whenever the push path is observed live (or not
   *     configured) again, so a flapping listener warns per episode.
   * @param checkpointAheadWarned one-shot latch, same shape, so a checkpoint found ahead of the
   *     stream head WARNs once per episode; cleared when a sample finds it at or behind the head.
   */
  private record SubscriptionEntry(
      SubscriptionLifecycle subscription,
      AtomicInteger errorCount,
      AtomicBoolean terminalError,
      AtomicBoolean pushPathDeadWarned,
      AtomicBoolean checkpointAheadWarned) {}
}
