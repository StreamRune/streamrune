package org.streamrune.runtime;

import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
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

  /** The statuses of a saga that is not over: such a row needs a runner of its type. */
  private static final Set<SagaStatus> NOT_OVER =
      EnumSet.of(
          SagaStatus.STARTED, SagaStatus.RUNNING, SagaStatus.COMPENSATING, SagaStatus.FAULTED);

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
   * Refuses a start while the saga store holds a saga that is not over ({@code STARTED}, {@code
   * RUNNING}, {@code COMPENSATING} or {@code FAULTED}), or the saga dead-letter store an entry,
   * under a saga type that:
   *
   * <ul>
   *   <li>no driver of the process drives — a {@link SagaRunner} of that type; in a process with no
   *       {@code SagaRunner}, a {@link SagaTimeoutRunner} built with {@code stepLock(...)} for it;
   *   <li>{@code otherServiceTypes} does not list; and
   *   <li>whose lease {@code saga:<type>} ({@link SagaRunner#LEASE_NAME_PREFIX}) no other holder
   *       holds live ({@link SubscriptionLeadership#heldByAnother}).
   * </ul>
   *
   * <p>A type whose lease another holder holds live is driven by a live process of another release
   * (a replica of the previous release restarting while the next one leads the type, or the next
   * release starting while the previous one still leads a type it removed): it is logged at WARN
   * and the start goes on. A type with only terminal rows is logged at WARN with the runbook. A
   * store that cannot report its saga types ({@link UnsupportedOperationException}, an optional
   * capability) skips its part of the check with a WARN. A store whose saga types cannot be read
   * (an unreachable database, a missing schema) refuses the start: call the check after the schema
   * migration.
   *
   * <p>The refusal names each type with its row count per status and its dead letters, the runbook,
   * and the property line that lifts it — {@value #OTHER_SERVICE_TYPES_PROPERTY} merged with {@code
   * otherServiceTypes} — ready to paste; a hand-wired application passes the same list as {@code
   * otherServiceTypes}.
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
    Set<String> driven = drivenTypes(sagaRunners, timeoutRunners);
    Set<String> listed = listed(otherServiceTypes);
    Map<String, Map<SagaStatus, Long>> rows = rowsOf(sagaStore);
    Map<String, Long> deadLetters = deadLettersOf(deadLetterStore);
    Set<String> stored = new TreeSet<>(rows.keySet());
    stored.addAll(deadLetters.keySet());
    Map<String, String> refused = new TreeMap<>();
    for (String type : stored) {
      if (driven.contains(type) || listed.contains(type)) {
        continue;
      }
      Map<SagaStatus, Long> counts = rows.getOrDefault(type, Map.of());
      long entries = deadLetters.getOrDefault(type, 0L);
      boolean waiting = entries > 0 || counts.keySet().stream().anyMatch(NOT_OVER::contains);
      if (!waiting) {
        LOG.warn(
            "The saga store holds ended sagas ({}) of the saga type {}, which no SagaRunner of this"
                + " application drives: a saga type that was renamed or removed. They are kept;"
                + " retype or delete them as {} says.",
            describe(counts),
            type,
            RUNBOOK);
        continue;
      }
      if (leadElsewhere(leadership, type)) {
        LOG.warn(
            "The saga store holds sagas ({}; saga dead letters: {}) of the saga type {}, which no"
                + " SagaRunner of this application drives. Another process holds the lease {}{}"
                + " live, so it drives them: the start goes on. A rollout that adds or removes a"
                + " saga type passes through this state; see {}.",
            describe(counts),
            entries,
            type,
            SagaRunner.LEASE_NAME_PREFIX,
            type,
            RUNBOOK);
        continue;
      }
      refused.put(type, describe(counts) + "; saga dead letters: " + entries);
    }
    if (!refused.isEmpty()) {
      throw new IllegalStateException(refusal(refused, otherServiceTypes));
    }
  }

  /**
   * Reports each {@link SagaTimeoutRunner} whose saga type no {@link SagaRunner} drives: logged at
   * WARN when the process runs saga runners (the timeout runner's decider names another saga, or
   * the runner of its saga is missing), at INFO when it runs none (a process that only claims
   * deadlines, with {@code stepLock(...)}). A timeout runner built with {@code sagaRunner(...)}
   * always matches: its builder refuses another type.
   *
   * @param sagaRunners the process's saga runners; {@code null} elements are skipped
   * @param timeoutRunners the process's saga timeout runners; {@code null} elements are skipped
   * @return the saga types of the timeout runners no saga runner drives, in name order
   */
  public static List<String> reportTimeoutRunnersWithoutASagaRunner(
      Collection<? extends SagaRunner<?>> sagaRunners,
      Collection<? extends SagaTimeoutRunner<?>> timeoutRunners) {
    Set<String> runnerTypes = typesOf(sagaRunners);
    Set<String> unmatched = new TreeSet<>();
    if (timeoutRunners != null) {
      for (SagaTimeoutRunner<?> timeoutRunner : timeoutRunners) {
        if (timeoutRunner != null && !runnerTypes.contains(timeoutRunner.sagaType().value())) {
          unmatched.add(timeoutRunner.sagaType().value());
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

  private static Map<String, Map<SagaStatus, Long>> rowsOf(SagaStore sagaStore) {
    try {
      return sagaStore.storedSagaTypes();
    } catch (UnsupportedOperationException e) {
      LOG.warn(
          "{} cannot report its saga types; the startup check for sagas of a saga type no"
              + " SagaRunner drives is skipped for the saga store",
          sagaStore.getClass().getName());
      return Map.of();
    } catch (RuntimeException unreadable) {
      throw unreadable(sagaStore, unreadable);
    }
  }

  private static Map<String, Long> deadLettersOf(SagaDeadLetterStore deadLetterStore) {
    if (deadLetterStore == null) {
      return Map.of();
    }
    try {
      return deadLetterStore.storedSagaTypes();
    } catch (UnsupportedOperationException e) {
      LOG.warn(
          "{} cannot report its saga types; the startup check for saga dead letters of a saga type"
              + " no SagaRunner drives is skipped",
          deadLetterStore.getClass().getName());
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

  /**
   * Whether another holder holds the type's lease live. A stored value outside the saga type syntax
   * names no lease any runner could hold.
   */
  private static boolean leadElsewhere(SubscriptionLeadership leadership, String type) {
    if (leadership == null || !SagaType.SYNTAX.matcher(type).matches()) {
      return false;
    }
    return leadership.heldByAnother(SubscriptionName.of(SagaRunner.LEASE_NAME_PREFIX + type));
  }

  private static String describe(Map<SagaStatus, Long> counts) {
    if (counts.isEmpty()) {
      return "no saga rows";
    }
    return new TreeMap<>(counts)
        .entrySet().stream()
            .map(e -> e.getKey().name() + "=" + e.getValue())
            .collect(Collectors.joining(", "));
  }

  private static String refusal(Map<String, String> refused, Collection<String> otherServiceTypes) {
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
        .append(
            "\nNothing in this application would deliver their replies, time them out, compensate"
                + " them or replay their dead letters. If a saga was renamed or removed, drain it"
                + " first with the release that drives it: see ")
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
