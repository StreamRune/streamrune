package org.streamrune.runtime;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.health.RelayComponentNames;

/**
 * Startup guards over the saga types of an application: a saga type has one {@link SagaRunner} over
 * a saga store, a saga type name belongs to one saga, and no saga store row waits under a saga type
 * nothing drives.
 *
 * <p><b>One runner per saga type.</b> A saga's type is the name it declares ({@code sagaType()}).
 * The saga store keeps rows by saga type and saga id, and a runner routes the reply to a saga's
 * command by the saga type and saga id the command bus wrote into the reply ({@code
 * EventMetadata.sagaOrigin()}). Two runners of one saga type over the same store are therefore one
 * saga type with two sets of logic: both load and write the same rows, each resolves the replies to
 * the other's commands to that row, and whichever subscription is ahead applies its own {@code
 * evolve} to it — the other then skips the event as a redelivery. No routing method can tell the
 * two apart, because the reply does not reach one. Two runners that declare one name over two
 * different state classes are refused whatever their stores: the name is also their lease, their
 * metric series and their health components.
 *
 * <p><b>Rows nobody drives.</b> {@link #requireNoUnclaimedRows} refuses a start while the saga
 * store holds a non-terminal saga, or the saga dead-letter store an entry, of a saga type no runner
 * of the process drives: a saga renamed without draining, a runner left out of a deployment, a
 * rollback across a release that added a saga type. No runner of such a process delivers their
 * replies, compensates them or replays their dead letters.
 *
 * <p>The framework never builds a {@code SagaRunner}; applications do, and the three integration
 * modules discover the beans. They call these checks at startup, in the step that validates the
 * configuration, ahead of the runners, sweepers and subscriptions the integration starts itself;
 * the application does not start. A subscription that an application starts on its own while its
 * beans are created is already polling when the refusal stops the startup. A hand-wired application
 * calls the methods itself, or keeps the rules. Two runners of one saga type also have two step
 * locks ({@link SagaStepLock}): the steps of one are not excluded from the other's, and a timeout
 * runner built from one of them does not wait for the other's deliveries. Two such runners given a
 * leadership also carry two lease objects for one lease name ({@link SagaRunner#lease()}): each
 * anchors its own, both are granted under the process's one holder, and both deliver.
 *
 * <p><b>The same store.</b> Two runners share their rows when their stores are one instance, or
 * when the two instances say they keep the same rows ({@link SagaStore#storageIdentity()}): two
 * {@code PostgresSagaStore}s over one {@code DataSource} are one store, whatever mapper each has.
 * Two runners of one saga type over stores with <em>different</em> identities are not refused. The
 * identity is what a store answers without I/O, so it has a limit: two {@code DataSource} objects
 * configured for one database, and a wrapper that does not forward the identity of the store it
 * wraps, are two stores to this check although their runners share rows. The check of rows nobody
 * drives reads such a split per identity: a type a runner drives over one of the two is refused for
 * its rows read through the other, which no runner of it was built over. Give the two one identity
 * (a wrapper forwards the identity of the store it wraps) to read them as one.
 *
 * <p>Lives in {@code org.streamrune.runtime} for the same reason {@code SagaStateCryptoValidation}
 * does: it reads {@link SagaRunner}'s package-private state.
 */
public final class SagaTypeOwnership {

  private static final Logger LOG = LoggerFactory.getLogger(SagaTypeOwnership.class);

  /** The property that lists the saga types another service drives over the same database. */
  public static final String OTHER_SERVICE_TYPES_PROPERTY = "streamrune.saga.other-service-types";

  /** Where the drain-and-switch and the rules for adding and removing a saga type are written. */
  static final String RUNBOOK =
      "the section \"Changing a stored name\" of docs/guide/advanced/type-names.md";

  private SagaTypeOwnership() {}

  /**
   * Refuses two runners that drive the same saga type over the same {@code SagaStore} (one
   * instance, or two with equal {@link SagaStore#storageIdentity() storage identities}), and two
   * runners that declare one saga type name over two different state classes, whatever their
   * stores. The same runner listed twice is one runner.
   *
   * @param sagaRunners the discovered saga runners; {@code null}/empty is a no-op, {@code null}
   *     elements are skipped
   * @throws IllegalStateException for the first such pair, naming the saga type and what each of
   *     the two runners was built from
   */
  public static void requireOneRunnerPerSagaType(Collection<? extends SagaRunner<?>> sagaRunners) {
    if (sagaRunners == null || sagaRunners.isEmpty()) {
      return;
    }
    List<SagaRunner<?>> accepted = new ArrayList<>();
    for (SagaRunner<?> runner : sagaRunners) {
      if (runner == null || accepted.contains(runner)) {
        continue;
      }
      for (SagaRunner<?> earlier : accepted) {
        if (!earlier.sagaType().equals(runner.sagaType())) {
          continue;
        }
        if (!earlier.stateType().equals(runner.stateType())) {
          throw new IllegalStateException(
              "Two SagaRunner instances declare the saga type "
                  + runner.sagaType().value()
                  + " over two state classes: one is built from "
                  + earlier.sagaLogicName()
                  + " (state "
                  + earlier.stateType().getName()
                  + "), the other from "
                  + runner.sagaLogicName()
                  + " (state "
                  + runner.stateType().getName()
                  + "). A saga type name belongs to one saga: it names its rows, its lease, its"
                  + " metric series and its health components. Give each saga a name of its own"
                  + " in sagaType().");
        }
        if (keepTheSameRows(earlier.sagaStore(), runner.sagaStore())) {
          throw new IllegalStateException(
              "Two SagaRunner instances drive the saga type "
                  + runner.sagaType().value()
                  + " over the same SagaStore: one is built from "
                  + earlier.sagaLogicName()
                  + ", the other from "
                  + runner.sagaLogicName()
                  + ". A saga type belongs to one saga: both runners load and write the same saga"
                  + " rows, and each takes the replies to the other's commands for its own,"
                  + " because a reply names its saga by the saga type and the saga id. Give each"
                  + " saga a name of its own in sagaType(), or register one runner for it.");
        }
      }
      accepted.add(runner);
    }
  }

  /**
   * Refuses a start while a saga store holds a saga that is not over (a status that is not
   * {@linkplain SagaStatus#isTerminal() terminal}: {@code STARTED}, {@code RUNNING}, {@code
   * COMPENSATING} or {@code FAULTED}), or a saga dead-letter store an entry, under a saga type
   * that:
   *
   * <ul>
   *   <li>no driver of the process drives — a {@link SagaRunner} of that type; in a process with no
   *       {@code SagaRunner}, a {@link SagaTimeoutRunner} built with {@code stepLock(...)} for it;
   *   <li>{@code otherServiceTypes} does not list; and
   *   <li>whose lease {@code saga:<type>} ({@link SagaRunner#LEASE_NAME_PREFIX}) no other holder
   *       holds live ({@link SubscriptionLeadership#heldByAnother}).
   * </ul>
   *
   * <p><b>The stores read.</b> Every store the drivers use — each runner's saga store and saga
   * dead-letter store, each timeout runner's saga store — and every store given, each read once:
   * two saga stores that keep the same rows ({@link SagaStore#storageIdentity()}) are one, a
   * dead-letter store given twice is one. An application with two saga stores is checked over both,
   * whichever of them its configuration calls the default.
   *
   * <p>The reads are bounded by what the check needs: the stored saga types ({@link
   * SagaStore#storedSagaTypes()}, {@link SagaDeadLetterStore#storedSagaTypes()}), and, for a type
   * no driver drives and the list leaves out, the count of each status that is not over ({@link
   * SagaStore#countByStatus}). A stored value outside the saga name syntax names a type no runner
   * can drive, and is refused.
   *
   * <p>A type whose lease another holder holds live is driven by a live process of another release
   * (a replica of the previous release restarting while the next one leads the type, or a replica
   * of the next release starting while one of the previous release still leads a type the next
   * release removed or renamed): it is logged at WARN and the start goes on. When that process
   * stops, nothing drives the type: {@link #watchUnclaimedRows} reports it when the health is read,
   * and the next start of the process is refused. A type with only ended sagas is logged at WARN
   * with the runbook. A store that cannot report its saga types ({@link
   * UnsupportedOperationException}, an optional capability) skips its part of the check with a
   * WARN. A store whose saga types cannot be read (an unreachable database, a missing schema), and
   * one that reports them but cannot count them, refuse the start: call the check after the schema
   * migration.
   *
   * <p>The refusal names each type with its count per status that is not over and whether it has
   * dead letters, whether a lease was asked, the runbook, and the property line that lifts it —
   * {@value #OTHER_SERVICE_TYPES_PROPERTY} merged with {@code otherServiceTypes} — ready to paste;
   * a hand-wired application passes the same list as {@code otherServiceTypes}.
   *
   * @param sagaRunners the process's saga runners; {@code null} elements are skipped
   * @param timeoutRunners the process's saga timeout runners; {@code null} elements are skipped
   * @param sagaStores the saga stores of the process besides its drivers'; {@code null} elements
   *     are skipped. No store at all runs no check (the process keeps no sagas)
   * @param deadLetterStores the saga dead-letter stores besides the runners'; {@code null} elements
   *     are skipped
   * @param leadership the process's leadership; {@code null} grants no exemption
   * @param otherServiceTypes the saga types another service drives over the same database; {@code
   *     null} is none
   * @throws IllegalStateException if a saga type is refused, or a store's saga types cannot be read
   */
  public static void requireNoUnclaimedRows(
      Collection<? extends SagaRunner<?>> sagaRunners,
      Collection<? extends SagaTimeoutRunner<?>> timeoutRunners,
      Collection<? extends SagaStore> sagaStores,
      Collection<? extends SagaDeadLetterStore> deadLetterStores,
      SubscriptionLeadership leadership,
      Collection<String> otherServiceTypes) {
    Stores stores = Stores.of(sagaRunners, timeoutRunners, sagaStores, deadLetterStores);
    if (stores.sagaStores().isEmpty()) {
      return;
    }
    Assessment found =
        assess(
            drivenTypes(sagaRunners, timeoutRunners),
            listed(otherServiceTypes),
            stores,
            leadership,
            true);
    for (String type : found.endedOnly()) {
      LOG.warn(
          "The saga store holds only ended sagas of the saga type {}, which no SagaRunner of this"
              + " application drives: a saga type renamed or removed. They are kept;"
              + " retype or delete them as {} says.",
          type,
          RUNBOOK);
    }
    found
        .ledElsewhere()
        .forEach(
            (type, held) ->
                LOG.warn(
                    "The saga store holds sagas ({}) of the saga type {}, which no SagaRunner of"
                        + " this application drives. Another process holds the lease {}{} live"
                        + " and drives them, so the start goes on. When that process stops,"
                        + " nothing drives them: the health component {}, computed when the"
                        + " health is read, reports DEGRADED once two of its reads a minute apart"
                        + " agree, and the next start of this application is refused. Drain them"
                        + " with the release that drives them, or list the type in {}; see {}.",
                    held,
                    type,
                    SagaRunner.LEASE_NAME_PREFIX,
                    type,
                    RelayComponentNames.SAGA_TYPES,
                    OTHER_SERVICE_TYPES_PROPERTY,
                    RUNBOOK));
    if (!found.refused().isEmpty()) {
      throw new IllegalStateException(
          refusal(found.refused(), found.unreadStores(), otherServiceTypes, leadership));
    }
  }

  /**
   * A watch over the same rows {@link #requireNoUnclaimedRows} checks at startup, for a process
   * that keeps running: {@link SagaTypeWatch#stranded()} names the saga types whose sagas that are
   * not over, or saga dead letters, wait while no driver of the process drives them, the list
   * leaves them out and no other holder holds their lease live — a type a process of another
   * release drove when this one started, after that process stopped. The integrations register it
   * as the health component {@value RelayComponentNames#SAGA_TYPES}. It reads what the startup
   * check reads, over the same stores, when the health is read and at most once per {@link
   * SagaTypeWatch#INTERVAL}; see {@link SagaTypeWatch} for when it reports a type.
   *
   * @param sagaRunners the process's saga runners; {@code null} elements are skipped
   * @param timeoutRunners the process's saga timeout runners; {@code null} elements are skipped
   * @param sagaStores the saga stores of the process besides its drivers'
   * @param deadLetterStores the saga dead-letter stores besides the runners'
   * @param leadership the process's leadership; {@code null} grants no exemption
   * @param otherServiceTypes the saga types another service drives; {@code null} is none
   * @return the watch, which reads nothing until it is asked
   */
  public static SagaTypeWatch watchUnclaimedRows(
      Collection<? extends SagaRunner<?>> sagaRunners,
      Collection<? extends SagaTimeoutRunner<?>> timeoutRunners,
      Collection<? extends SagaStore> sagaStores,
      Collection<? extends SagaDeadLetterStore> deadLetterStores,
      SubscriptionLeadership leadership,
      Collection<String> otherServiceTypes) {
    Stores stores = Stores.of(sagaRunners, timeoutRunners, sagaStores, deadLetterStores);
    Set<String> driven = drivenTypes(sagaRunners, timeoutRunners);
    Set<String> listed = listed(otherServiceTypes);
    return new SagaTypeWatch(
        () -> assess(driven, listed, stores, leadership, false).refused(),
        Clock.systemUTC(),
        SagaTypeWatch.INTERVAL);
  }

  /**
   * Refuses a {@link SagaTimeoutRunner} whose saga type name is a saga runner's, or another timeout
   * runner's, over another state class: a name belongs to one saga, and the timeout runner would
   * claim the other saga's rows and apply its own {@code timeout()} and {@code compensate()} to
   * them. Then reports each timeout runner whose saga type no {@link SagaRunner} drives: logged at
   * WARN when the process runs saga runners (the timeout runner's decider names another saga, or
   * the runner of its saga is missing), at INFO when it runs none (a process that only claims
   * deadlines, with {@code stepLock(...)}). A timeout runner built with {@code sagaRunner(...)}
   * always matches: its builder refuses another type.
   *
   * @param sagaRunners the process's saga runners; {@code null} elements are skipped
   * @param timeoutRunners the process's saga timeout runners; {@code null} elements are skipped
   * @return the saga types of the timeout runners no saga runner drives, in name order
   * @throws IllegalStateException if two of them declare one name over two state classes
   */
  public static List<SagaType> requireTimeoutRunnersMatchTheirSagas(
      Collection<? extends SagaRunner<?>> sagaRunners,
      Collection<? extends SagaTimeoutRunner<?>> timeoutRunners) {
    Map<String, Class<?>> stateClasses = new TreeMap<>();
    Map<String, String> drivers = new TreeMap<>();
    if (sagaRunners != null) {
      for (SagaRunner<?> runner : sagaRunners) {
        if (runner != null) {
          stateClasses.putIfAbsent(runner.sagaType().value(), runner.stateType());
          drivers.putIfAbsent(
              runner.sagaType().value(), "the SagaRunner of " + runner.sagaLogicName());
        }
      }
    }
    Set<String> runnerTypes = new TreeSet<>(stateClasses.keySet());
    Set<String> unmatched = new TreeSet<>();
    if (timeoutRunners != null) {
      for (SagaTimeoutRunner<?> timeoutRunner : timeoutRunners) {
        if (timeoutRunner == null) {
          continue;
        }
        String type = timeoutRunner.sagaType().value();
        Class<?> known = stateClasses.putIfAbsent(type, timeoutRunner.stateType());
        String driver = "the SagaTimeoutRunner of " + timeoutRunner.deciderName();
        if (known != null && !known.equals(timeoutRunner.stateType())) {
          throw new IllegalStateException(
              "The saga type "
                  + type
                  + " is declared over two state classes: by "
                  + drivers.get(type)
                  + " (state "
                  + known.getName()
                  + ") and by "
                  + driver
                  + " (state "
                  + timeoutRunner.stateType().getName()
                  + "). A saga type name belongs to one saga: a timeout runner claims the rows of"
                  + " its name. Build the timeout runner from the decider of that saga, or give the"
                  + " other saga a name of its own in sagaType().");
        }
        drivers.putIfAbsent(type, driver);
        if (!runnerTypes.contains(type)) {
          unmatched.add(type);
        }
      }
    }
    if (unmatched.isEmpty()) {
      return List.of();
    }
    if (runnerTypes.isEmpty()) {
      LOG.info(
          "No SagaRunner in this application; the SagaTimeoutRunner beans claim the deadlines of"
              + " the saga types {}",
          unmatched);
    } else {
      LOG.warn(
          "The SagaTimeoutRunner beans of the saga types {} match no SagaRunner of this application"
              + " (saga types {}). A timeout runner claims the sagas of the type its decider's"
              + " sagaType() names: return the name of the saga it times out, or add the runner of"
              + " that saga.",
          unmatched,
          runnerTypes);
    }
    return unmatched.stream().map(SagaType::of).toList();
  }

  /** Whether two stores are one instance, or say they keep the same rows. */
  static boolean keepTheSameRows(SagaStore first, SagaStore second) {
    return first == second || storageOf(first).equals(storageOf(second));
  }

  /**
   * Refuses a component that acts through {@code runner} on rows it reads from another store: it
   * would read a saga in one place and step or fault it in the other.
   *
   * @throws IllegalArgumentException when the stores do not keep the same rows
   */
  static void requireRowsOfTheRunner(
      String component, SagaRunner<?> runner, SagaStore componentStore) {
    if (keepTheSameRows(runner.sagaStore(), componentStore)) {
      return;
    }
    throw new IllegalArgumentException(
        component
            + ": sagaStore does not keep the rows of the SagaRunner of saga type '"
            + runner.sagaType().value()
            + "': the runner has a "
            + runner.sagaStore().getClass().getName()
            + " and this builder was given a "
            + componentStore.getClass().getName()
            + " with another storageIdentity(). Pass the store the runner was built with; a store"
            + " that wraps it must return the wrapped store's storageIdentity().");
  }

  /**
   * Warns of a compensation-retry sweeper that reads another store than its runner steps. It is no
   * refusal: the integrations build the sweeper over the {@code SagaStore} bean for every runner,
   * and different identities do not prove different rows ({@link SagaStore#storageIdentity}).
   */
  static void warnOfOtherRowsThanTheRunner(SagaRunner<?> runner, SagaStore sweeperStore) {
    if (keepTheSameRows(runner.sagaStore(), sweeperStore)) {
      return;
    }
    LOG.warn(
        "The compensation-retry sweeper of saga type {} reads a {} and its SagaRunner steps a {}"
            + " with another storageIdentity(). If the two do not keep the same rows, no stuck"
            + " compensation of this saga type is retried and the backlog gauges count other rows."
            + " Build the SagaRunner over the SagaStore of the sweeper (with an integration, the"
            + " SagaStore bean); a store that wraps it returns the wrapped store's"
            + " storageIdentity().",
        runner.sagaType().value(),
        sweeperStore.getClass().getName(),
        runner.sagaStore().getClass().getName());
  }

  /** A store's storage identity; the store itself for one that answers {@code null}. */
  private static Object storageOf(SagaStore store) {
    Object identity = store.storageIdentity();
    return identity != null ? identity : store;
  }

  /**
   * The saga types the process drives: those of its saga runners; in a process with none, those of
   * its timeout runners built with {@code stepLock(...)}.
   */
  private static Set<String> drivenTypes(
      Collection<? extends SagaRunner<?>> sagaRunners,
      Collection<? extends SagaTimeoutRunner<?>> timeoutRunners) {
    Set<String> types = typesOf(sagaRunners);
    if (!types.isEmpty() || timeoutRunners == null) {
      return types;
    }
    for (SagaTimeoutRunner<?> timeoutRunner : timeoutRunners) {
      if (timeoutRunner != null && timeoutRunner.builtWithStepLock()) {
        types.add(timeoutRunner.sagaType().value());
      }
    }
    return types;
  }

  private static Set<String> typesOf(Collection<? extends SagaRunner<?>> sagaRunners) {
    Set<String> types = new TreeSet<>();
    if (sagaRunners != null) {
      for (SagaRunner<?> runner : sagaRunners) {
        if (runner != null) {
          types.add(runner.sagaType().value());
        }
      }
    }
    return types;
  }

  private static Set<String> listed(Collection<String> otherServiceTypes) {
    Set<String> listed = new LinkedHashSet<>();
    if (otherServiceTypes != null) {
      for (String type : otherServiceTypes) {
        if (type != null && !type.isBlank()) {
          listed.add(type.strip());
        }
      }
    }
    return listed;
  }

  /**
   * The stores the check reads, each once: the saga stores (one per set of rows, {@link
   * #keepTheSameRows}) and the saga dead-letter stores (one per instance). A store given is read in
   * place of a driver's store that keeps the same rows.
   */
  record Stores(
      List<SagaStore> sagaStores,
      List<SagaDeadLetterStore> deadLetterStores,
      Map<SagaStore, Set<String>> drivenIn) {

    /**
     * Stores with no record of which types are driven in which store: the types driven anywhere.
     */
    Stores(List<SagaStore> sagaStores, List<SagaDeadLetterStore> deadLetterStores) {
      this(sagaStores, deadLetterStores, Map.of());
    }

    /**
     * Whether a driver of {@code type} reads {@code store}'s rows; for a store the drivers were not
     * recorded for, whether a driver of the process drives the type at all.
     */
    boolean drives(SagaStore store, String type, Set<String> drivenAnywhere) {
      Set<String> here = drivenIn.get(store);
      return here != null ? here.contains(type) : drivenAnywhere.contains(type);
    }

    static Stores of(
        Collection<? extends SagaRunner<?>> sagaRunners,
        Collection<? extends SagaTimeoutRunner<?>> timeoutRunners,
        Collection<? extends SagaStore> sagaStores,
        Collection<? extends SagaDeadLetterStore> deadLetterStores) {
      List<SagaStore> sagas = new ArrayList<>();
      List<SagaDeadLetterStore> deadLetters = new ArrayList<>();
      if (sagaStores != null) {
        sagaStores.forEach(store -> addSagaStore(sagas, store));
      }
      if (deadLetterStores != null) {
        deadLetterStores.forEach(store -> addDeadLetterStore(deadLetters, store));
      }
      if (sagaRunners != null) {
        for (SagaRunner<?> runner : sagaRunners) {
          if (runner != null) {
            addSagaStore(sagas, runner.sagaStore());
            addDeadLetterStore(deadLetters, runner.sagaDeadLetterStore());
          }
        }
      }
      if (timeoutRunners != null) {
        for (SagaTimeoutRunner<?> timeoutRunner : timeoutRunners) {
          if (timeoutRunner != null) {
            addSagaStore(sagas, timeoutRunner.sagaStore());
          }
        }
      }
      Map<SagaStore, Set<String>> drivenIn = new java.util.IdentityHashMap<>();
      boolean timeoutRunnersDrive = typesOf(sagaRunners).isEmpty();
      for (SagaStore store : sagas) {
        Set<String> here = new TreeSet<>();
        if (sagaRunners != null) {
          for (SagaRunner<?> runner : sagaRunners) {
            if (runner != null && keepTheSameRows(store, runner.sagaStore())) {
              here.add(runner.sagaType().value());
            }
          }
        }
        if (timeoutRunnersDrive && timeoutRunners != null) {
          for (SagaTimeoutRunner<?> timeoutRunner : timeoutRunners) {
            if (timeoutRunner != null
                && timeoutRunner.builtWithStepLock()
                && keepTheSameRows(store, timeoutRunner.sagaStore())) {
              here.add(timeoutRunner.sagaType().value());
            }
          }
        }
        drivenIn.put(store, here);
      }
      return new Stores(
          List.copyOf(sagas),
          List.copyOf(deadLetters),
          java.util.Collections.unmodifiableMap(drivenIn));
    }

    private static void addSagaStore(List<SagaStore> stores, SagaStore store) {
      if (store != null && stores.stream().noneMatch(s -> keepTheSameRows(s, store))) {
        stores.add(store);
      }
    }

    private static void addDeadLetterStore(
        List<SagaDeadLetterStore> stores, SagaDeadLetterStore store) {
      if (store != null && stores.stream().noneMatch(s -> s == store)) {
        stores.add(store);
      }
    }
  }

  /**
   * What the stores hold under the saga types no driver drives and the list leaves out.
   *
   * @param refused each type that refuses a start, with what waits under it
   * @param ledElsewhere each type whose lease another holder holds live, with what waits under it
   * @param endedOnly the types with ended sagas only
   * @param unreadStores the refused types a runner of the process drives over another store
   */
  record Assessment(
      Map<String, String> refused,
      Map<String, String> ledElsewhere,
      Set<String> endedOnly,
      Set<String> unreadStores) {}

  /**
   * Reads the stored saga types, and for each one no driver drives and the list leaves out, the
   * counts of the statuses that are not over, whether it has dead letters, and its lease.
   *
   * @param logSkips whether a store that cannot report its saga types is logged (the startup check)
   *     or skipped in silence (the watch, which runs again)
   */
  static Assessment assess(
      Set<String> driven,
      Set<String> listed,
      Stores stores,
      SubscriptionLeadership leadership,
      boolean logSkips) {
    Map<String, List<SagaStore>> holders = new TreeMap<>();
    for (SagaStore store : stores.sagaStores()) {
      for (String type : storedTypesOf(store, logSkips)) {
        holders.computeIfAbsent(type, _ -> new ArrayList<>()).add(store);
      }
    }
    Set<String> withDeadLetters = new TreeSet<>();
    for (SagaDeadLetterStore store : stores.deadLetterStores()) {
      withDeadLetters.addAll(deadLetterTypesOf(store, logSkips));
    }
    Set<String> stored = new TreeSet<>(holders.keySet());
    stored.addAll(withDeadLetters);
    Map<String, String> refused = new TreeMap<>();
    Map<String, String> ledElsewhere = new TreeMap<>();
    Set<String> endedOnly = new TreeSet<>();
    Set<String> unreadStores = new TreeSet<>();
    for (String type : stored) {
      if (listed.contains(type)) {
        continue;
      }
      // A type a driver drives is checked in the stores no driver of it reads: its sagas there
      // wait for nothing in this process.
      boolean drivenAnywhere = driven.contains(type);
      List<SagaStore> unread = new ArrayList<>();
      for (SagaStore store : holders.getOrDefault(type, List.of())) {
        if (!stores.drives(store, type, driven)) {
          unread.add(store);
        }
      }
      if (drivenAnywhere && unread.isEmpty()) {
        continue;
      }
      if (type == null || !SagaType.SYNTAX.matcher(type).matches()) {
        refused.put(
            String.valueOf(type),
            "not a saga type name ("
                + SagaType.SYNTAX.pattern()
                + "), so no SagaRunner can drive it");
        continue;
      }
      Map<SagaStatus, Long> notOver = new EnumMap<>(SagaStatus.class);
      for (SagaStore store : unread) {
        notOverCounts(store, SagaType.of(type)).forEach((s, n) -> notOver.merge(s, n, Long::sum));
      }
      boolean deadLetters = !drivenAnywhere && withDeadLetters.contains(type);
      if (notOver.isEmpty() && !deadLetters) {
        if (!drivenAnywhere) {
          endedOnly.add(type);
        }
        continue;
      }
      String waiting = describe(notOver) + (deadLetters ? "; saga dead letters" : "");
      if (drivenAnywhere) {
        // A runner of the type is in this process, over another store: its lease covers that
        // store's sagas, not these, so no lease is asked.
        unreadStores.add(type);
        refused.put(
            type,
            waiting
                + " in a saga store no SagaRunner of "
                + type
                + " reads (build its runner over that store, or move the rows to the store its"
                + " runner reads)");
        continue;
      }
      if (leadElsewhere(leadership, type)) {
        ledElsewhere.put(type, waiting);
      } else {
        refused.put(type, waiting);
      }
    }
    return new Assessment(refused, ledElsewhere, endedOnly, unreadStores);
  }

  private static Set<String> storedTypesOf(SagaStore sagaStore, boolean logSkips) {
    try {
      return sagaStore.storedSagaTypes();
    } catch (UnsupportedOperationException _) {
      if (logSkips) {
        LOG.warn(
            "{} cannot report its saga types; the startup check for sagas of a saga type no"
                + " SagaRunner drives is skipped for the saga store",
            sagaStore.getClass().getName());
      }
      return Set.of();
    } catch (RuntimeException unreadable) {
      throw unreadable(sagaStore, unreadable);
    }
  }

  /** The count of each status that is not over, for the statuses with at least one saga. */
  private static Map<SagaStatus, Long> notOverCounts(SagaStore sagaStore, SagaType type) {
    Map<SagaStatus, Long> counts = new EnumMap<>(SagaStatus.class);
    for (SagaStatus status : SagaStatus.values()) {
      if (status.isTerminal()) {
        continue;
      }
      long count;
      try {
        count = sagaStore.countByStatus(type, status);
      } catch (UnsupportedOperationException uncounted) {
        // A store that reports its saga types and cannot count them cannot tell an ended saga
        // from one that waits: the check fails closed, naming what the store lacks.
        throw new IllegalStateException(
            sagaStore.getClass().getName()
                + " implements storedSagaTypes but not countByStatus: the startup check for sagas"
                + " of a saga type no SagaRunner drives counts the sagas of such a type with it."
                + " Implement both.",
            uncounted);
      } catch (RuntimeException unreadable) {
        throw unreadable(sagaStore, unreadable);
      }
      if (count > 0) {
        counts.put(status, count);
      }
    }
    return counts;
  }

  private static Set<String> deadLetterTypesOf(
      SagaDeadLetterStore deadLetterStore, boolean logSkips) {
    try {
      return deadLetterStore.storedSagaTypes();
    } catch (UnsupportedOperationException _) {
      if (logSkips) {
        LOG.warn(
            "{} cannot report its saga types; the startup check for saga dead letters of a saga"
                + " type no SagaRunner drives is skipped",
            deadLetterStore.getClass().getName());
      }
      return Set.of();
    } catch (RuntimeException unreadable) {
      throw unreadable(deadLetterStore, unreadable);
    }
  }

  /**
   * A store whose saga types cannot be read — the database is unreachable, or its schema does not
   * exist — refuses the start: the check cannot tell a store that holds no saga of a type nothing
   * drives from one it cannot see. The integrations run the check after the event store has applied
   * the schema migration, so a first start on a fresh database reads empty tables.
   */
  static IllegalStateException unreadable(Object store, RuntimeException cause) {
    return new IllegalStateException(
        "The saga types stored by "
            + store.getClass().getName()
            + " cannot be read, so the startup check for sagas of a saga type no SagaRunner"
            + " drives cannot run: "
            + cause.getMessage()
            + ". Make the database reachable, with the schema of db/streamrune-migration (or of"
            + " the SQLite baseline) applied, and start again.",
        cause);
  }

  /** Whether another holder holds the type's lease live. */
  private static boolean leadElsewhere(SubscriptionLeadership leadership, String type) {
    if (leadership == null) {
      return false;
    }
    return leadership.heldByAnother(SubscriptionName.of(SagaRunner.LEASE_NAME_PREFIX + type));
  }

  private static String describe(Map<SagaStatus, Long> counts) {
    if (counts.isEmpty()) {
      return "no saga that is not over";
    }
    return counts.entrySet().stream()
        .map(e -> e.getKey().name() + "=" + e.getValue())
        .collect(Collectors.joining(", "));
  }

  private static String refusal(
      Map<String, String> refused,
      Set<String> unreadStores,
      Collection<String> otherServiceTypes,
      SubscriptionLeadership leadership) {
    Set<String> merged = listed(otherServiceTypes);
    merged.addAll(refused.keySet());
    String list = String.join(",", merged);
    StringBuilder message =
        new StringBuilder(
            "The saga stores hold sagas that are not over, or saga dead letters, of saga types no"
                + " SagaRunner of this application drives over the store that holds them:");
    refused.forEach(
        (type, counts) -> message.append("\n  ").append(type).append(": ").append(counts));
    message.append('\n');
    if (refused.keySet().stream()
        .anyMatch(
            type -> !unreadStores.contains(type) && SagaType.SYNTAX.matcher(type).matches())) {
      message.append(
          leadership == null || leadership == SubscriptionLeadership.NOOP
              ? "No leadership is configured, so no lease of these types was asked for. "
              : "No other process holds the lease saga:<type> of these types live. ");
    }
    message
        .append(
            "No SagaRunner of this application delivers their replies, compensates them or"
                + " replays their dead letters. If a saga was renamed or removed, drain it first"
                + " with the release that drives it: see ")
        .append(RUNBOOK)
        .append(
            ". In a rollback across a rename of a saga of this application, first restore the"
                + " saga's subscription name of the release rolled back to (the rename renames the"
                + " subscription with the saga): on the other release's subscription this"
                + " application would read past the replies of their sagas. When the release of the"
                + " new name returns after such a rollback, do not list the old name: discard the"
                + " collision entries the old release wrote under it (error type"
                + " org.streamrune.core.saga.SagaTypeCollisionException). If another service,"
                + " another release during a rollout, or a rollback on its own subscription drives"
                + " these types over the same database, list them; add this line to the"
                + " configuration:\n  ")
        .append(OTHER_SERVICE_TYPES_PROPERTY)
        .append('=')
        .append(list)
        .append("\n(a hand-wired application passes [")
        .append(String.join(", ", merged))
        .append("] as otherServiceTypes to SagaTypeOwnership.requireNoUnclaimedRows).");
    return message.toString();
  }
}
