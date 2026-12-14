package org.streamrune.runtime;

import java.time.Clock;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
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
 * rollback across a release that added a saga type. Nothing in such a process would deliver their
 * replies, time them out, compensate or replay them.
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
 * wraps, are two stores to this check although their runners share rows.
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
   * Refuses a start while the saga store holds a saga that is not over (a status that is not
   * {@linkplain SagaStatus#isTerminal() terminal}: {@code STARTED}, {@code RUNNING}, {@code
   * COMPENSATING} or {@code FAULTED}), or the saga dead-letter store an entry, under a saga type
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
   * stops, nothing drives the type: {@link #watchUnclaimedRows} reports it, and the next start of
   * the process is refused. A type with only ended sagas is logged at WARN with the runbook. A
   * store that cannot report its saga types ({@link UnsupportedOperationException}, an optional
   * capability) skips its part of the check with a WARN. A store whose saga types cannot be read
   * (an unreachable database, a missing schema) refuses the start: call the check after the schema
   * migration.
   *
   * <p>The refusal names each type with its count per status that is not over and its dead letters,
   * the runbook, and the property line that lifts it — {@value #OTHER_SERVICE_TYPES_PROPERTY}
   * merged with {@code otherServiceTypes} — ready to paste; a hand-wired application passes the
   * same list as {@code otherServiceTypes}. One call checks one saga store and one dead-letter
   * store: an application with two calls the check once for each.
   *
   * @param sagaRunners the process's saga runners; {@code null} elements are skipped
   * @param timeoutRunners the process's saga timeout runners; {@code null} elements are skipped
   * @param sagaStore the saga store; {@code null} runs no check (the process keeps no sagas)
   * @param deadLetterStore the saga dead-letter store; {@code null} checks the saga store alone
   * @param leadership the process's leadership; {@code null} grants no exemption
   * @param otherServiceTypes the saga types another service drives over the same database; {@code
   *     null} is none
   * @throws IllegalStateException if a saga type is refused, or a store's saga types cannot be read
   */
  public static void requireNoUnclaimedRows(
      Collection<? extends SagaRunner<?>> sagaRunners,
      Collection<? extends SagaTimeoutRunner<?>> timeoutRunners,
      SagaStore sagaStore,
      SagaDeadLetterStore deadLetterStore,
      SubscriptionLeadership leadership,
      Collection<String> otherServiceTypes) {
    if (sagaStore == null) {
      return;
    }
    Assessment found =
        assess(
            drivenTypes(sagaRunners, timeoutRunners),
            listed(otherServiceTypes),
            sagaStore,
            deadLetterStore,
            leadership,
            true);
    for (String type : found.endedOnly()) {
      LOG.warn(
          "The saga store holds only ended sagas of the saga type {}, which no SagaRunner of this"
              + " application drives: a saga type that was renamed or removed. They are kept;"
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
                        + " nothing drives them: the health component {} reports DEGRADED and the"
                        + " next start of this application is refused. Drain them with the"
                        + " release that drives them, or list the type in {}; see {}.",
                    held,
                    type,
                    SagaRunner.LEASE_NAME_PREFIX,
                    type,
                    RelayComponentNames.SAGA_TYPES,
                    OTHER_SERVICE_TYPES_PROPERTY,
                    RUNBOOK));
    if (!found.refused().isEmpty()) {
      throw new IllegalStateException(refusal(found.refused(), otherServiceTypes, leadership));
    }
  }

  /**
   * A watch over the same rows {@link #requireNoUnclaimedRows} checks at startup, for a process
   * that keeps running: {@link SagaTypeWatch#stranded()} names the saga types whose sagas that are
   * not over, or saga dead letters, wait while no driver of the process drives them, the list
   * leaves them out and no other holder holds their lease live — a type a process of another
   * release drove when this one started, after that process stopped. The integrations register it
   * as the health component {@value RelayComponentNames#SAGA_TYPES}, {@code DEGRADED} while a type
   * is stranded or the stores cannot be read. It reads what the startup check reads, at most once
   * per {@link SagaTypeWatch#INTERVAL}.
   *
   * @param sagaRunners the process's saga runners; {@code null} elements are skipped
   * @param timeoutRunners the process's saga timeout runners; {@code null} elements are skipped
   * @param sagaStore the saga store (required)
   * @param deadLetterStore the saga dead-letter store; {@code null} watches the saga store alone
   * @param leadership the process's leadership; {@code null} grants no exemption
   * @param otherServiceTypes the saga types another service drives; {@code null} is none
   * @return the watch, which reads nothing until it is asked
   */
  public static SagaTypeWatch watchUnclaimedRows(
      Collection<? extends SagaRunner<?>> sagaRunners,
      Collection<? extends SagaTimeoutRunner<?>> timeoutRunners,
      SagaStore sagaStore,
      SagaDeadLetterStore deadLetterStore,
      SubscriptionLeadership leadership,
      Collection<String> otherServiceTypes) {
    Objects.requireNonNull(sagaStore, "sagaStore");
    Set<String> driven = drivenTypes(sagaRunners, timeoutRunners);
    Set<String> listed = listed(otherServiceTypes);
    return new SagaTypeWatch(
        () -> assess(driven, listed, sagaStore, deadLetterStore, leadership, false).refused(),
        Clock.systemUTC(),
        SagaTypeWatch.INTERVAL);
  }

  /**
   * Reports each {@link SagaTimeoutRunner} whose saga type no {@link SagaRunner} drives: logged at
   * WARN when the process runs saga runners (the timeout runner's decider names another saga, or
   * the runner of its saga is missing), at INFO when it runs none (a process that only claims
   * deadlines, with {@code stepLock(...)}). A timeout runner built with {@code sagaRunner(...)}
   * always matches: its builder refuses another type.
   *
   * <p>Refuses a timeout runner whose saga type name is a saga runner's, or another timeout
   * runner's, over another state class: a name belongs to one saga, and the timeout runner would
   * claim the other saga's rows and apply its own {@code timeout()} and {@code compensate()} to
   * them.
   *
   * @param sagaRunners the process's saga runners; {@code null} elements are skipped
   * @param timeoutRunners the process's saga timeout runners; {@code null} elements are skipped
   * @return the saga types of the timeout runners no saga runner drives, in name order
   * @throws IllegalStateException if two of them declare one name over two state classes
   */
  public static List<String> reportTimeoutRunnersWithoutASagaRunner(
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
    return List.copyOf(unmatched);
  }

  /** Whether two stores are one instance, or say they keep the same rows. */
  static boolean keepTheSameRows(SagaStore first, SagaStore second) {
    return first == second || storageOf(first).equals(storageOf(second));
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
   * What the stores hold under the saga types no driver drives and the list leaves out.
   *
   * @param refused each type that refuses a start, with what waits under it
   * @param ledElsewhere each type whose lease another holder holds live, with what waits under it
   * @param endedOnly the types with ended sagas only
   */
  record Assessment(
      Map<String, String> refused, Map<String, String> ledElsewhere, Set<String> endedOnly) {}

  /**
   * Reads the stored saga types, and for each one no driver drives and the list leaves out, the
   * counts of the statuses that are not over, its dead letters and its lease.
   *
   * @param logSkips whether a store that cannot report its saga types is logged (the startup check)
   *     or skipped in silence (the watch, which runs again)
   */
  static Assessment assess(
      Set<String> driven,
      Set<String> listed,
      SagaStore sagaStore,
      SagaDeadLetterStore deadLetterStore,
      SubscriptionLeadership leadership,
      boolean logSkips) {
    Set<String> stored = new TreeSet<>(storedTypesOf(sagaStore, logSkips));
    Map<String, Long> deadLetters = deadLettersOf(deadLetterStore, logSkips);
    stored.addAll(deadLetters.keySet());
    Map<String, String> refused = new TreeMap<>();
    Map<String, String> ledElsewhere = new TreeMap<>();
    Set<String> endedOnly = new TreeSet<>();
    for (String type : stored) {
      if (driven.contains(type) || listed.contains(type)) {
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
      Map<SagaStatus, Long> notOver = notOverCounts(sagaStore, SagaType.of(type));
      long entries = deadLetters.getOrDefault(type, 0L);
      if (notOver.isEmpty() && entries == 0) {
        endedOnly.add(type);
        continue;
      }
      String waiting = describe(notOver) + "; saga dead letters: " + entries;
      if (leadElsewhere(leadership, type)) {
        ledElsewhere.put(type, waiting);
      } else {
        refused.put(type, waiting);
      }
    }
    return new Assessment(refused, ledElsewhere, endedOnly);
  }

  private static Set<String> storedTypesOf(SagaStore sagaStore, boolean logSkips) {
    try {
      return sagaStore.storedSagaTypes();
    } catch (UnsupportedOperationException e) {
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
      } catch (RuntimeException unreadable) {
        // A store that reports its saga types and cannot count them cannot tell an ended saga
        // from one that waits: the check fails closed.
        throw unreadable(sagaStore, unreadable);
      }
      if (count > 0) {
        counts.put(status, count);
      }
    }
    return counts;
  }

  private static Map<String, Long> deadLettersOf(
      SagaDeadLetterStore deadLetterStore, boolean logSkips) {
    if (deadLetterStore == null) {
      return Map.of();
    }
    try {
      Map<String, Long> entries = new TreeMap<>();
      deadLetterStore
          .storedSagaTypes()
          .forEach(
              (type, count) -> {
                if (count != null && count > 0) {
                  entries.put(type, count);
                }
              });
      return entries;
    } catch (UnsupportedOperationException e) {
      if (logSkips) {
        LOG.warn(
            "{} cannot report its saga types; the startup check for saga dead letters of a saga"
                + " type no SagaRunner drives is skipped",
            deadLetterStore.getClass().getName());
      }
      return Map.of();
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
      Collection<String> otherServiceTypes,
      SubscriptionLeadership leadership) {
    Set<String> merged = listed(otherServiceTypes);
    merged.addAll(refused.keySet());
    String list = String.join(",", merged);
    StringBuilder message =
        new StringBuilder(
            "The saga stores hold sagas that are not over, or saga dead letters, of saga types no"
                + " SagaRunner of this application drives:");
    refused.forEach(
        (type, counts) -> message.append("\n  ").append(type).append(": ").append(counts));
    message
        .append('\n')
        .append(
            leadership == null || leadership == SubscriptionLeadership.NOOP
                ? "No leadership is configured, so no lease of these types was asked for."
                : "No other process holds the lease saga:<type> of these types live.")
        .append(
            " No SagaRunner of this application delivers their replies, compensates them or"
                + " replays their dead letters. If a saga was renamed or removed, drain it first"
                + " with the release that drives it: see ")
        .append(RUNBOOK)
        .append(
            ". If another service, or another release during a rollout or a rollback, drives these"
                + " types over the same database, list them; add this line to the configuration:\n  ")
        .append(OTHER_SERVICE_TYPES_PROPERTY)
        .append('=')
        .append(list)
        .append("\n(a hand-wired application passes [")
        .append(String.join(", ", merged))
        .append("] as otherServiceTypes to SagaTypeOwnership.requireNoUnclaimedRows).");
    return message.toString();
  }
}
