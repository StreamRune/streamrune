package org.streamrune.test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.saga.SagaDecider;
import org.streamrune.core.saga.SagaOrchestrator;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.SagaType;

/**
 * Compares the names an application stores its commands, events, snapshot states and sagas under
 * with a names file the application commits, so that a rename that would change a stored name fails
 * a test instead of a deployment.
 *
 * <pre>{@code
 * @Test
 * void storedNamesAreKept() {
 *   StoredNamesAssertion.of(Path.of("src/test/resources/stored-names.txt"))
 *       .commands(commandBus.commandTypes())
 *       .events(eventTypeRegistry)
 *       .sagas(List.of(new OrderFulfillmentSaga()))
 *       .sagaDeciders(List.of(new RefundSaga()))
 *       .assertMatches();
 * }
 * }</pre>
 *
 * <p>The file holds one name per line, prefixed by its kind: {@code command <name>}, {@code event
 * <name>}, {@code state <name>} or {@code saga <name>}; blank lines and lines starting with {@code
 * #} are ignored. {@link #render()} writes the file for the registries as they are, for the first
 * commit.
 *
 * <p>{@link #assertMatches()} fails, naming every mismatch and the line that fixes it, when:
 *
 * <ul>
 *   <li>a name in the file is not answered: no registered class has it as its name or as an alias.
 *       Rows and entries stored under it would not be read. A class renamed without its stored name
 *       kept is the usual cause: pin the stored name ({@code CommandNames.name} or {@code
 *       registerCommand(name, Class)} for a command, {@code registerEvent(name, Class)} for an
 *       event) or keep it as an alias. A saga name has no alias: a saga whose {@code sagaType()}
 *       changed returns the stored name again, or its sagas are drained and its rows retyped first
 *       (the drain-and-switch of the type names guide page);
 *   <li>a canonical name the registry writes is not in the file: a name is new. Add its line when
 *       the class is new; when it was renamed, the other mismatch of the same kind names the stored
 *       name to pin.
 * </ul>
 *
 * <p>The file binds a name to no class: a stored name handed to another class (a pin on the wrong
 * class) passes, and that class then answers the rows and replays the dead-letter entries stored
 * under the name.
 *
 * <p>Only the kinds given are compared: a file may hold the lines of other kinds.
 */
public final class StoredNamesAssertion {

  private static final String COMMAND = "command";
  private static final String EVENT = "event";
  private static final String STATE = "state";
  private static final String SAGA = "saga";

  private final Path namesFile;
  private CommandTypeRegistry commands;
  private EventTypeRegistry events;
  private Map<String, String> sagas;
  private Map<String, Class<?>> sagaStateClasses;

  private StoredNamesAssertion(Path namesFile) {
    this.namesFile = Objects.requireNonNull(namesFile, "namesFile is required");
  }

  /**
   * An assertion against the names file at {@code namesFile}.
   *
   * @param namesFile the committed names file
   * @return the assertion; give it the registries to compare
   */
  public static StoredNamesAssertion of(Path namesFile) {
    return new StoredNamesAssertion(namesFile);
  }

  /**
   * Compares the command names: those of a command bus's {@code commandTypes()}.
   *
   * @param commandTypes the registry the command bus names its commands through
   * @return this assertion
   */
  public StoredNamesAssertion commands(CommandTypeRegistry commandTypes) {
    this.commands = Objects.requireNonNull(commandTypes, "commandTypes is required");
    return this;
  }

  /**
   * Compares the event and snapshot state names of {@code eventTypes}, which must list its classes
   * ({@link EventTypeRegistry#registeredTypes()}).
   *
   * @param eventTypes the registry the event store reads with
   * @return this assertion
   */
  public StoredNamesAssertion events(EventTypeRegistry eventTypes) {
    this.events = Objects.requireNonNull(eventTypes, "eventTypes is required");
    return this;
  }

  /**
   * Compares the saga names: the {@code sagaType()} of each orchestrator. A call adds to the sagas
   * of earlier calls and of {@link #sagaDeciders}.
   *
   * @param orchestrators the application's saga orchestrators
   * @return this assertion
   * @throws IllegalArgumentException if an element is {@code null}, or two sagas declare one name
   *     over two state classes
   */
  public StoredNamesAssertion sagas(Collection<? extends SagaOrchestrator<?>> orchestrators) {
    Objects.requireNonNull(orchestrators, "orchestrators is required");
    for (SagaOrchestrator<?> orchestrator : orchestrators) {
      if (orchestrator == null) {
        throw new IllegalArgumentException("A saga orchestrator is required, not null");
      }
      addSaga(orchestrator.sagaType(), orchestrator.stateType(), orchestrator.getClass());
    }
    return this;
  }

  /**
   * Compares the saga names the saga deciders declare: the {@code sagaType()} of each — a decider a
   * {@code SagaRunner} is built from ({@code SagaRunner.Builder#decider}), or the one a {@code
   * SagaTimeoutRunner} times out. The orchestrator and the decider of one saga declare one name
   * over one state class: one saga. A call adds to the sagas of earlier calls and of {@link
   * #sagas}.
   *
   * @param deciders the application's saga deciders
   * @return this assertion
   * @throws IllegalArgumentException if an element is {@code null}, or two sagas declare one name
   *     over two state classes
   */
  public StoredNamesAssertion sagaDeciders(Collection<? extends SagaDecider<?>> deciders) {
    Objects.requireNonNull(deciders, "deciders is required");
    for (SagaDecider<?> decider : deciders) {
      if (decider == null) {
        throw new IllegalArgumentException("A saga decider is required, not null");
      }
      addSaga(decider.sagaType(), decider.stateType(), decider.getClass());
    }
    return this;
  }

  private void addSaga(SagaType name, Class<?> stateClass, Class<?> sagaClass) {
    if (sagas == null) {
      sagas = new TreeMap<>();
      sagaStateClasses = new TreeMap<>();
    }
    Class<?> known = sagaStateClasses.putIfAbsent(name.value(), stateClass);
    if (known != null && !known.equals(stateClass)) {
      throw new IllegalArgumentException(
          "Two sagas declare the saga name '%s' over two state classes: %s and %s"
              .formatted(name.value(), sagas.get(name.value()), classLiteral(sagaClass)));
    }
    sagas.putIfAbsent(name.value(), classLiteral(sagaClass));
  }

  /**
   * The names file for the registries given, sorted by kind and name: the file to commit.
   *
   * @return the file's content
   */
  public String render() {
    var lines = new StringBuilder("# Stored names: a line per name this application writes.\n");
    current()
        .forEach(
            (kind, names) ->
                names
                    .keySet()
                    .forEach(
                        name ->
                            lines.append(kind).append(' ').append(writable(name)).append('\n')));
    return lines.toString();
  }

  /**
   * {@code name}, when a line of the file can hold it and read it back: no line break, no leading
   * or trailing whitespace.
   *
   * @throws IllegalStateException for a name the file cannot hold
   */
  private static String writable(String name) {
    if (name.isEmpty()
        || !name.strip().equals(name)
        || name.indexOf('\n') >= 0
        || name.indexOf('\r') >= 0) {
      throw new IllegalStateException(
          "The stored name '"
              + name.replace("\n", "\\n").replace("\r", "\\r")
              + "' cannot be written to a names file: a line holds a name without a line break"
              + " and without leading or trailing whitespace");
    }
    return name;
  }

  /**
   * Fails when the names file and the registries disagree, as the class description lists.
   *
   * @throws AssertionError naming every mismatch and the line that fixes it; or, when the file does
   *     not exist, giving the content to commit
   * @throws IllegalStateException if no registry was given
   */
  public void assertMatches() {
    if (commands == null && events == null && sagas == null) {
      throw new IllegalStateException(
          "Give the registries to compare: commands(...), events(...), sagas(...)");
    }
    Map<String, List<String>> stored = read();
    Map<String, Map<String, String>> current = current();
    var problems = new ArrayList<String>();
    current.forEach(
        (kind, written) -> {
          List<String> storedNames = stored.getOrDefault(kind, List.of());
          var unanswered = storedNames.stream().filter(name -> !answers(kind, name)).toList();
          var unlisted =
              written.entrySet().stream().filter(e -> !storedNames.contains(e.getKey())).toList();
          for (String name : unanswered) {
            String fix =
                unlisted.size() == 1
                    ? pinLine(kind, name, unlisted.getFirst().getValue())
                    : pinLine(kind, name, "<the class>");
            problems.add(
                (kind.equals(SAGA)
                        ? "%s name '%s' is in the names file and no saga declares it: its rows and"
                            + " dead letters would not be found. If the saga's sagaType() changed,"
                            + " return the stored name again (%s), or drain the saga and retype its"
                            + " rows first. If the saga was removed after its drain, delete its"
                            + " line"
                        : "%s name '%s' is in the names file and no registered class answers to"
                            + " it: what is stored under it would not be read. If its class was"
                            + " renamed, keep the stored name: %s. If the name was retired on"
                            + " purpose (an alias dropped once nothing stored under it remains, a"
                            + " removed command), delete its line")
                    .formatted(capitalized(kind), name, fix));
          }
          for (var e : unlisted) {
            problems.add(
                ("%s name '%s' of %s is written and not in the names file: if the class is new,"
                        + " add the line '%s %s'%s")
                    .formatted(
                        capitalized(kind),
                        e.getKey(),
                        e.getValue(),
                        kind,
                        e.getKey(),
                        unanswered.isEmpty()
                            ? ""
                            : "; if it was renamed, pin its stored name (see above)"));
          }
        });
    if (!problems.isEmpty()) {
      throw new AssertionError(
          "The stored names of "
              + namesFile
              + " do not match the registries:\n  - "
              + String.join("\n  - ", problems));
    }
  }

  private Map<String, List<String>> read() {
    List<String> lines;
    try {
      lines = Files.readAllLines(namesFile, StandardCharsets.UTF_8);
    } catch (NoSuchFileException missing) {
      throw new AssertionError(
          "The names file "
              + namesFile
              + " does not exist. Commit it with the names the registries write now:\n"
              + render());
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot read the names file " + namesFile, e);
    }
    var stored = new LinkedHashMap<String, List<String>>();
    int number = 0;
    for (String raw : lines) {
      number++;
      String line = raw.strip();
      if (line.isEmpty() || line.startsWith("#")) {
        continue;
      }
      // The name is the rest of the line: an event or state name may hold a space.
      String[] parts = line.split("\\s+", 2);
      if (parts.length != 2 || !List.of(COMMAND, EVENT, STATE, SAGA).contains(parts[0])) {
        throw new AssertionError(
            "Line %d of %s is not '<command|event|state|saga> <name>': %s"
                .formatted(number, namesFile, line));
      }
      stored.computeIfAbsent(parts[0], _ -> new ArrayList<>()).add(parts[1]);
    }
    return stored;
  }

  /** Kind to canonical name to the class it is written for, sorted, for the kinds given. */
  private Map<String, Map<String, String>> current() {
    var current = new LinkedHashMap<String, Map<String, String>>();
    if (commands != null) {
      var names = new TreeMap<String, String>();
      for (Class<?> type : commands.registeredTypes()) {
        names.put(commands.commandTypeOf(type), classLiteral(type));
      }
      current.put(COMMAND, names);
    }
    if (events != null) {
      var eventNames = new TreeMap<String, String>();
      var stateNames = new TreeMap<String, String>();
      for (Class<?> type : events.registeredTypes()) {
        try {
          eventNames.put(events.eventTypeOf(type).value(), classLiteral(type));
        } catch (UnregisteredEventClassException notAnEvent) {
          stateNames.put(events.stateTypeOf(type), classLiteral(type));
        }
      }
      current.put(EVENT, eventNames);
      current.put(STATE, stateNames);
    }
    if (sagas != null) {
      current.put(SAGA, sagas);
    }
    return current;
  }

  private boolean answers(String kind, String name) {
    try {
      return switch (kind) {
        case COMMAND -> commands.resolveCommandType(name).isPresent();
        case EVENT -> events.resolveEventType(new EventType(name)) != null;
        case SAGA -> sagas.containsKey(name);
        default -> events.resolveStateType(name) != null;
      };
    } catch (UnknownEventTypeException unknown) {
      return false;
    }
  }

  private static String pinLine(String kind, String name, String classLiteral) {
    return switch (kind) {
      case COMMAND ->
          "CommandNames.name(\"%s\", %s), or CommandNames.alias(\"%s\", %s) beside its new name"
              .formatted(name, classLiteral, name, classLiteral);
      case EVENT ->
          "registerEvent(\"%s\", %s), or registerEventAlias(\"%s\", %s) beside its new name"
              .formatted(name, classLiteral, name, classLiteral);
      case SAGA -> "sagaType() of %s returning SagaType.of(\"%s\")".formatted(classLiteral, name);
      default -> "registerState(\"%s\", %s)".formatted(name, classLiteral);
    };
  }

  private static String classLiteral(Class<?> type) {
    String canonical = type.getCanonicalName();
    return (canonical != null ? canonical : type.getName()) + ".class";
  }

  private static String capitalized(String kind) {
    return Character.toUpperCase(kind.charAt(0)) + kind.substring(1);
  }
}
