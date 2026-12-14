package org.streamrune.runtime;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.CommandFailureClassification;
import org.streamrune.core.CommandNames;
import org.streamrune.core.DeciderFactory;
import org.streamrune.core.DerivedCommandNaming;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.IdempotencyKeyConflictException;
import org.streamrune.core.IdempotencyKeyConflictException.RecordedName;
import org.streamrune.core.NoDeciderException;
import org.streamrune.core.SimpleCommandTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.UnregisteredCommandClassException;
import org.streamrune.core.UnregisteredEventClassException;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaTypeCollisionException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;
import org.streamrune.core.types.StreamId;
import org.streamrune.runtime.SagaCommandDispatch.CompensationOutcome;
import org.streamrune.runtime.SagaCommandDispatch.ForwardVerdict;
import org.streamrune.test.InMemorySagaDeadLetterStore;
import org.streamrune.test.InMemorySagaStore;

/**
 * Holds {@code docs/guide/advanced/type-names.md} to the code:
 *
 * <ul>
 *   <li>the troubleshooting table is read row by row: each row's failure is built as the
 *       classifiers receive it (through the command bus's own mappings where the bus maps it), and
 *       the three verdicts the row states are asserted against {@link CommandFailureClassification}
 *       (request), {@link SagaCommandDispatch#forwardVerdict} (saga forward) and {@link
 *       SagaCommandDispatch#compensationVerdict} (saga compensation); a row the test cannot build
 *       fails, and so does a failure the table leaves out;
 *   <li>every message the page quotes matches a message the code produces, with each {@code
 *       <placeholder>} standing for any text, and every such message is quoted. The start-up
 *       refusals of the framework integrations are read from the source of {@code
 *       CommandNamesWiring} in {@code streamrune-integration-api}, which this module cannot depend
 *       on: each message method's string literals, with any other expression standing for any text;
 *   <li>every class, and every method written {@code Class#method} or {@code Class.method(...)},
 *       that the page names exists.
 * </ul>
 *
 * <p>The page and that source are declared as inputs of this module's {@code docLintTest} task.
 */
class TypeNamesDocLintTest {

  private static final String PAGE = "docs/guide/advanced/type-names.md";

  private static final String SAGA_GUIDE = "docs/guide/advanced/saga.md";

  private static final String SAGA_QUARANTINE_HEADER =
      "| Evidence anywhere in the cause chain | Why it is quarantined |";

  private static final String TABLE_HEADER =
      "| Failure | Request command | Saga forward command | Saga compensation command |"
          + " What the operator sees | Remedy |";

  private static final Pattern BACKTICKED = Pattern.compile("`([^`]+)`");

  private static final Pattern PLACEHOLDER = Pattern.compile("<[^>]+>");

  /** The packages a simple class name on the page is looked up in. */
  private static final List<String> PACKAGES =
      List.of(
          "org.streamrune.core.",
          "org.streamrune.core.audit.",
          "org.streamrune.core.projection.",
          "org.streamrune.core.saga.",
          "org.streamrune.core.subscription.",
          "org.streamrune.core.types.",
          "org.streamrune.runtime.",
          "org.streamrune.test.",
          "java.lang.");

  /** The source the integrations' start-up refusals are read from. */
  private static final String WIRING_SOURCE =
      "streamrune-integration/streamrune-integration-api/src/main/java/org/streamrune/integration/"
          + "CommandNamesWiring.java";

  /** The message methods of {@code CommandNamesWiring} the page quotes. */
  private static final List<String> WIRING_MESSAGES =
      List.of(
          "twoCommandNames",
          "twoCommandTypeRegistries",
          "bothDeclared",
          "ignoredCommandNames",
          "ignoredCommandTypeRegistry",
          "notASingleton",
          "unusedCommandNames",
          "busesDisagree",
          "busesCollide",
          "noReplayRegistry",
          "replayRegistryAmbiguous");

  private static final Pattern STRING_LITERAL = Pattern.compile("\"((?:[^\"\\\\]|\\\\.)*)\"");

  /** An event class for the failures this test builds. */
  record Sample() implements DomainEvent {}

  /** Command roots for the messages of the command names this test produces. */
  sealed interface Orders extends Command {
    record Create() implements Orders {}

    record Cancel() implements Orders {}

    non-sealed interface Extension extends Orders {}
  }

  /** A second root whose leaf shares a simple name with one of {@link Orders}. */
  sealed interface Billing extends Command {
    record Cancel() implements Billing {}
  }

  /** An implementation of the non-sealed leaf of {@link Orders} that nothing names. */
  record Plugin() implements Orders.Extension {}

  /** A command class no registration covers. */
  record Unrelated() implements Command {}

  /** The state of the sample deciders. */
  record SampleState() implements AggregateState {}

  /**
   * Each row's failure as the classifiers receive it, keyed by the row's first cell up to its
   * colon.
   */
  private static Map<String, List<Throwable>> failures() {
    Map<String, List<Throwable>> failures = new LinkedHashMap<>();
    failures.put(
        "`UnregisteredEventClassException`",
        List.of(UnregisteredEventClassException.forEvent(Sample.class)));
    failures.put(
        "`UnregisteredEventClassException` caused by `UnsupportedOperationException`",
        List.of(
            VirtualThreadCommandBus.unnamedEvent(
                SimpleEventTypeRegistry.builder().build(),
                Sample.class,
                new UnsupportedOperationException("not implemented"))));
    failures.put(
        "`UnknownEventTypeException`",
        List.of(new UnknownEventTypeException("event type", "Sample", List.of("Other"))));
    failures.put(
        "`UnregisteredCommandClassException`",
        List.of(UnregisteredCommandClassException.forCommand(Plugin.class)));
    failures.put(
        "`NoDeciderException`",
        List.of(new NoDeciderException(Unrelated.class, List.of(Orders.class))));
    StreamId stream = StreamId.of(AggregateType.of("order"), AggregateId.of("o-1"));
    StreamId other = StreamId.of(AggregateType.of("order"), AggregateId.of("o-2"));
    failures.put(
        "`IdempotencyKeyConflictException` stamped `UNKNOWN`",
        List.of(
            conflict(stream, stream).withRecordedName(RecordedName.UNKNOWN),
            conflict(stream, stream, "ShipOrderV2").withRecordedName(RecordedName.UNKNOWN)));
    failures.put(
        "`IdempotencyKeyConflictException` on another stream, or stamped `KNOWN` or `UNSTAMPED`",
        List.of(
            conflict(other, stream).withRecordedName(RecordedName.UNKNOWN),
            conflict(other, stream).withRecordedName(RecordedName.KNOWN),
            conflict(stream, stream).withRecordedName(RecordedName.KNOWN),
            conflict(stream, stream)));
    return failures;
  }

  private static IdempotencyKeyConflictException conflict(StreamId recorded, StreamId presented) {
    return conflict(recorded, presented, "DispatchOrder");
  }

  private static IdempotencyKeyConflictException conflict(
      StreamId recorded, StreamId presented, String presentedName) {
    return new IdempotencyKeyConflictException(
        IdempotencyKey.of("op-1"), "ShipOrder", recorded, presentedName, presented);
  }

  /** The message a call that refuses the names throws. */
  private static String refusal(Runnable call) {
    try {
      call.run();
    } catch (RuntimeException e) {
      return e.getMessage();
    }
    throw new AssertionError("the call refuses nothing");
  }

  /** The messages the page quotes: those of the failures, and the saga step's quarantine line. */
  private static List<String> producedMessages() {
    List<String> messages = new ArrayList<>();
    messages.add(SagaStepExecutor.QUARANTINE_LOG.replace("{}", "X"));
    messages.add(UnregisteredEventClassException.forEvent(Sample.class).getMessage());
    messages.add(
        VirtualThreadCommandBus.unnamedEvent(
                SimpleEventTypeRegistry.builder().build(),
                Sample.class,
                new UnsupportedOperationException("not implemented"))
            .getMessage());
    messages.add(
        DerivedCommandTypes.from(
                List.of(
                    new DeciderRegistration<>(
                        AggregateType.of("order"),
                        Orders.class,
                        command -> AggregateId.of("o-1"),
                        DeciderFactory.<Orders, SampleState, DomainEvent>of(
                            SampleState::new, (command, state) -> List.of(), (state, e) -> state))),
                CommandNames.builder().name("order.Create", Orders.Create.class).build())
            .describe());
    messages.add(
        refusal(
            () ->
                DerivedCommandNaming.derive(
                    List.of(Orders.class, Billing.class), CommandNames.builder().build())));
    messages.add(
        refusal(
            () ->
                DerivedCommandNaming.derive(
                    List.of(Orders.class),
                    CommandNames.builder().name("Unrelated", Unrelated.class).build())));
    messages.add(
        DerivedCommandNaming.coverageMessage(
            SimpleCommandTypeRegistry.builder().build(), List.of(Orders.Cancel.class)));
    messages.add(UnregisteredCommandClassException.forCommand(Plugin.class).getMessage());
    messages.addAll(sagaNameMessages());
    return messages;
  }

  /**
   * The messages of the saga names: the syntax refusal, the refusal of one name over two state
   * classes, the lines of the refusal of sagas of a type nothing drives, and the {@code ERROR} line
   * of a start event quarantined over a row of another saga type.
   */
  private static List<String> sagaNameMessages() {
    List<String> messages = new ArrayList<>();
    messages.add(refusal(() -> SagaType.of("OrderFulfillment")));
    var store = new InMemorySagaStore();
    messages.add(
        refusal(
            () ->
                SagaTypeOwnership.requireOneRunnerPerSagaType(
                    List.of(
                        SagaRunner.<SagaTypeOwnershipTest.OrderState>builder()
                            .orchestrator(new SagaTypeOwnershipTest.OrderOrchestrator())
                            .sagaStore(store)
                            .commandBus(KEYED_BUS)
                            .sagaDeadLetterStore(new InMemorySagaDeadLetterStore(store))
                            .forwardFence(false)
                            .build(),
                        SagaRunner.<SagaTypeOwnershipTest.ShipmentState>builder()
                            .orchestrator(new SagaTypeOwnershipTest.ShipmentNamedLikeOrder())
                            .sagaStore(new InMemorySagaStore())
                            .commandBus(KEYED_BUS)
                            .sagaDeadLetterStore(
                                new InMemorySagaDeadLetterStore(new InMemorySagaStore()))
                            .forwardFence(false)
                            .build()))));
    store.create(
        SagaId.of("r-1"),
        SagaType.of("refund"),
        new SagaTypeOwnershipTest.OrderState(SagaStatus.RUNNING),
        SagaStatus.RUNNING);
    var deadLetters = new InMemorySagaDeadLetterStore(store);
    deadLetters.publish(
        new org.streamrune.core.saga.SagaDeadLetterStore.SagaDeadLetterEntry(
            SagaId.of("r-2"),
            SagaType.of("refund"),
            org.streamrune.core.types.GlobalOffset.of(3L),
            org.streamrune.core.types.EventType.of("Evt"),
            "java.lang.IllegalStateException",
            "boom",
            java.time.Instant.EPOCH));
    messages.addAll(
        List.of(
            refusal(
                    () ->
                        SagaTypeOwnership.requireNoUnclaimedRows(
                            List.of(),
                            List.of(),
                            List.of(store),
                            List.of(deadLetters),
                            new org.streamrune.test.ScriptedSubscriptionLeadership(),
                            List.of("billing")))
                .split("\n")));
    messages.add(
        SagaStepExecutor.GENESIS_COLLISION_LOG
            .replaceFirst(
                "\\{\\}",
                Matcher.quoteReplacement(
                    new SagaTypeCollisionException(
                            SagaId.of("o-1"),
                            SagaType.of("order-fulfillment"),
                            SagaType.of("fulfillment"))
                        .getMessage()))
            .replace("{}", "fulfillment"));
    return messages;
  }

  private static final CommandBus KEYED_BUS =
      new CommandBus() {
        @Override
        public boolean supportsIdempotentExecution() {
          return true;
        }

        @Override
        public <C extends Command> CommandResult execute(C command) {
          throw new UnsupportedOperationException();
        }

        @Override
        public <C extends Command> CommandResult execute(C command, IdempotencyKey key) {
          throw new UnsupportedOperationException();
        }
      };

  /**
   * The start-up refusals of the integrations the page quotes, each as a pattern: the string
   * literals of its message method in {@code CommandNamesWiring}, any other expression of the
   * method's {@code return} standing for any text.
   */
  private static Map<String, Pattern> wiringMessages() {
    String source = String.join("\n", read(WIRING_SOURCE));
    Map<String, Pattern> messages = new LinkedHashMap<>();
    for (String method : WIRING_MESSAGES) {
      Matcher body =
          Pattern.compile(
                  "public static String " + method + "\\([^)]*\\) \\{\\s*return (.*?);\\n  \\}",
                  Pattern.DOTALL)
              .matcher(source);
      assertTrue(body.find(), WIRING_SOURCE + " has no message method " + method);
      String expression = body.group(1);
      StringBuilder regex = new StringBuilder();
      Matcher literal = STRING_LITERAL.matcher(expression);
      int from = 0;
      while (literal.find()) {
        if (!expression.substring(from, literal.start()).replaceAll("[\\s+]", "").isEmpty()) {
          regex.append(".+?");
        }
        regex.append(Pattern.quote(literal.group(1).replace("\\\"", "\"")));
        from = literal.end();
      }
      if (!expression.substring(from).replaceAll("[\\s+]", "").isEmpty()) {
        regex.append(".+?");
      }
      messages.put(method, Pattern.compile(regex.toString(), Pattern.DOTALL));
    }
    return messages;
  }

  @Test
  void theTroubleshootingTableStatesTheVerdictsOfTheClassifiers() {
    Map<String, List<Throwable>> failures = failures();
    List<String> problems = new ArrayList<>();
    Set<String> rows = new TreeSet<>();
    for (List<String> row : rows(TABLE_HEADER)) {
      String cell = row.getFirst();
      int colon = cell.indexOf(':');
      String key = colon < 0 ? cell : cell.substring(0, colon);
      rows.add(key);
      List<Throwable> built = failures.get(key);
      if (built == null) {
        problems.add("a row this test cannot build: " + cell);
        continue;
      }
      for (Throwable failure : built) {
        problems.addAll(requestVerdict(key, row.get(1), failure));
        problems.addAll(forwardVerdict(key, row.get(2), failure));
        problems.addAll(compensationVerdict(key, row.get(3), failure));
      }
    }
    for (String key : failures.keySet()) {
      if (!rows.contains(key)) {
        problems.add("missing from the table: " + key);
      }
    }
    assertNoProblems("problem(s) with the troubleshooting table of " + PAGE, problems);
  }

  @Test
  void everyQuotedMessageIsOneTheCodeProduces() {
    List<String> quoted = quotedLines();
    assertFalse(quoted.isEmpty(), PAGE + " quotes no message");
    List<String> produced = producedMessages();
    Map<String, Pattern> wiring = wiringMessages();
    List<String> problems = new ArrayList<>();
    for (String line : quoted) {
      Pattern pattern = asPattern(line);
      if (produced.stream().noneMatch(m -> pattern.matcher(m).matches())
          && wiring.values().stream().noneMatch(w -> w.matcher(line).matches())) {
        problems.add("quoted, and produced by no code: " + line);
      }
    }
    for (String message : produced) {
      if (quoted.stream().noneMatch(q -> asPattern(q).matcher(message).matches())) {
        problems.add("produced, and not quoted: " + message);
      }
    }
    wiring.forEach(
        (method, pattern) -> {
          if (quoted.stream().noneMatch(q -> pattern.matcher(q).matches())) {
            problems.add("CommandNamesWiring." + method + " is not quoted");
          }
        });
    assertNoProblems("problem(s) with the messages " + PAGE + " quotes", problems);
  }

  @Test
  void everyNameThePageUsesExists() {
    List<String> problems = new ArrayList<>();
    List<String> spans = inlineSpans(PAGE, problems);
    Pattern method =
        Pattern.compile("([A-Z]\\w*(?:\\.[A-Z]\\w*)*)(?:#|\\.)([a-z]\\w*)(\\([^()]*\\))?");
    Pattern simpleClass = Pattern.compile("[A-Z][a-z]\\w*(?:\\.[A-Z]\\w*)*");
    Pattern qualified = Pattern.compile("(?:[a-z]\\w*\\.)+[A-Z]\\w*");
    Pattern bareMethod = Pattern.compile("([a-z][a-zA-Z0-9]*)(\\([^()]*\\))?");
    Pattern constant = Pattern.compile("[A-Z][A-Z0-9_]*");
    Pattern column = Pattern.compile("([a-z][a-z0-9_]*)\\.([a-z][a-z0-9_]*)");
    Pattern property = Pattern.compile("streamrune\\.[a-z0-9.-]+");
    Pattern tag = Pattern.compile("[a-z]+\\.[a-z]+");
    Pattern meter = Pattern.compile("streamrune\\.[a-z0-9_]+(?:\\.[a-z0-9_]+)*");
    Set<String> properties = configurationKeys();
    Set<String> sagaForms = sagaForms();
    Set<String> relayComponents = relayComponents();
    Pattern tableName = Pattern.compile("[a-z][a-z0-9]*(?:_[a-z0-9]+)+");
    String baseline = String.join("\n", read(BASELINE));
    for (String name : spans) {
      Matcher m;
      if (name.equals(BackgroundRelayHealthContributor.STRANDED_SAGA_TYPES)) {
        // the detail of the saga-types health component
      } else if ((m = method.matcher(name)).matches()) {
        Optional<Class<?>> type = classNamed(m.group(1));
        if (type.isEmpty()) {
          problems.add("no such class: " + m.group(1) + " (in " + name + ")");
        } else if (!hasMethod(type.get(), m.group(2))) {
          problems.add("no such method: " + name);
        }
      } else if (simpleClass.matcher(name).matches()) {
        if (classNamed(name).isEmpty()) {
          problems.add("no such class: " + name);
        }
      } else if (qualified.matcher(name).matches() && name.startsWith("org.streamrune.")) {
        try {
          Class.forName(name);
        } catch (ClassNotFoundException e) {
          problems.add("no such class: " + name);
        }
      } else if ((m = bareMethod.matcher(name)).matches()) {
        String methodName = m.group(1);
        if (METHOD_OWNERS.stream().noneMatch(owner -> hasMethod(owner, methodName))) {
          problems.add("no method of " + METHOD_OWNERS + " is named " + name);
        }
      } else if (constant.matcher(name).matches()) {
        if (!isConstant(name)) {
          problems.add("not a status, a replay outcome or a log level: " + name);
        }
      } else if (property.matcher(name).matches()) {
        if (!properties.contains(name)) {
          problems.add("not a configuration key of " + CONFIGURATION + ": " + name);
        }
      } else if (meter.matcher(name).matches()) {
        if (!meterNames().contains(name)) {
          problems.add("not a meter of MetricNames: " + name);
        }
      } else if (TAGS_AND_SPANS.contains(name)) {
        // a metric tag or the command span's name, checked by the set's construction
      } else if ((m = column.matcher(name)).matches()) {
        Matcher table =
            Pattern.compile("CREATE TABLE " + m.group(1) + " \\((.*?)\\n\\);", Pattern.DOTALL)
                .matcher(baseline);
        if (!table.find()) {
          problems.add("no table " + m.group(1) + " in " + BASELINE + " (in " + name + ")");
        } else if (!Pattern.compile("(?m)^\\s+" + m.group(2) + "\\s")
            .matcher(table.group(1))
            .find()) {
          problems.add("no column " + name + " in " + BASELINE);
        }
      } else if (relayComponents.contains(name)) {
        // a health component of RelayComponentNames
      } else if (tableName.matcher(name).matches()
          && baseline.contains("CREATE TABLE " + name + " (")) {
        // a table of the baseline
      } else if (sagaForms.contains(PLACEHOLDER.matcher(name).replaceAll("<>"))) {
        // a saga's key, correlation id or lease name, in the form the code builds
      } else if (name.startsWith(SagaRunner.LEASE_NAME_PREFIX)
          && SagaType.SYNTAX
              .matcher(name.substring(SagaRunner.LEASE_NAME_PREFIX.length()))
              .matches()) {
        // the lease of one saga type
      } else if (name.equals(SagaType.SYNTAX.pattern())) {
        // the saga name syntax, as SagaType states it
      } else if (name.contains("=")
          && property.matcher(name.substring(0, name.indexOf('='))).matches()) {
        if (!properties.contains(name.substring(0, name.indexOf('=')))) {
          problems.add("not a configuration key of " + CONFIGURATION + ": " + name);
        }
      } else if (tag.matcher(name).matches()) {
        problems.add("a metric tag the test does not know: " + name);
      } else {
        problems.add("a span of no checked shape: " + name);
      }
    }
    assertNoProblems("problem(s) with the names " + PAGE + " uses", problems);
  }

  /**
   * The backticked spans of {@code relative}'s prose, read line by line outside its fenced blocks,
   * so a fence's backticks cannot pair with an inline span's. A prose line with an odd number of
   * backticks is reported: its spans cannot be read.
   */
  private static List<String> inlineSpans(String relative, List<String> problems) {
    List<String> spans = new ArrayList<>();
    boolean fenced = false;
    int lineNumber = 0;
    for (String line : read(relative)) {
      lineNumber++;
      if (line.startsWith("```")) {
        fenced = !fenced;
        continue;
      }
      if (fenced) {
        continue;
      }
      if (line.chars().filter(c -> c == '`').count() % 2 != 0) {
        problems.add(relative + ":" + lineNumber + " has an unpaired backtick");
      }
      Matcher span = BACKTICKED.matcher(line);
      while (span.find()) {
        spans.add(span.group(1));
      }
    }
    assertFalse(fenced, relative + " ends inside a fenced block");
    return spans;
  }

  /**
   * Every naming refusal the classifiers quarantine has a row in the page's table, and the saga
   * guide's table of quarantine evidence lists exactly those classes.
   */
  @Test
  void everyNamingRefusalHasItsRowsInTheGuides() {
    List<String> problems = new ArrayList<>();
    Set<String> keys = new TreeSet<>();
    for (List<String> row : rows(TABLE_HEADER)) {
      Matcher first = BACKTICKED.matcher(row.getFirst());
      if (first.find()) {
        keys.add(first.group(1));
      }
    }
    Set<String> evidence = new TreeSet<>();
    for (List<String> row : rows(SAGA_GUIDE, SAGA_QUARANTINE_HEADER)) {
      Matcher first = BACKTICKED.matcher(row.getFirst());
      if (first.find()) {
        evidence.add(first.group(1));
      }
    }
    Set<String> refusals = new TreeSet<>();
    for (Class<? extends Throwable> refusal : SagaCommandDispatch.NAMING_REFUSALS) {
      refusals.add(refusal.getSimpleName());
      if (!keys.contains(refusal.getSimpleName())) {
        problems.add(PAGE + " has no row for " + refusal.getSimpleName());
      }
    }
    if (!evidence.equals(refusals)) {
      problems.add(
          SAGA_GUIDE + " lists " + evidence + " as quarantine evidence, the code " + refusals);
    }
    assertNoProblems("problem(s) with the naming-refusal tables", problems);
  }

  private static List<String> requestVerdict(String key, String cell, Throwable failure) {
    List<String> problems = new ArrayList<>();
    boolean deadLettered;
    if (cell.startsWith("**dead-lettered**")) {
      deadLettered = true;
    } else if (cell.startsWith("**rejected**")) {
      deadLettered = false;
    } else {
      return List.of(key + ": request verdict not read: " + cell);
    }
    if (CommandFailureClassification.DLQ_ELIGIBLE.test(failure) != deadLettered) {
      problems.add(key + ": the request column says dead-lettered=" + deadLettered);
    }
    boolean counted;
    if (cell.contains("not counted by the circuit breaker")) {
      counted = false;
    } else if (cell.contains("counted by the circuit breaker")) {
      counted = true;
    } else {
      return List.of(key + ": the request column does not say what the circuit breaker does");
    }
    if (CommandFailureClassification.BREAKER_ELIGIBLE.test(failure) != counted) {
      problems.add(key + ": the request column says breaker-counted=" + counted);
    }
    return problems;
  }

  private static List<String> forwardVerdict(String key, String cell, Throwable failure) {
    ForwardVerdict stated;
    if (cell.startsWith("**quarantined**")) {
      stated = ForwardVerdict.QUARANTINE;
    } else if (cell.startsWith("**retried later**")) {
      stated = ForwardVerdict.RETRY_LATER;
    } else if (cell.startsWith("**compensated**")) {
      stated = ForwardVerdict.COMPENSATE;
    } else {
      return List.of(key + ": saga forward verdict not read: " + cell);
    }
    ForwardVerdict actual = SagaCommandDispatch.forwardVerdict(failure);
    return actual == stated
        ? List.of()
        : List.of(key + ": the saga forward column says " + stated + ", the code " + actual);
  }

  private static List<String> compensationVerdict(String key, String cell, Throwable failure) {
    CompensationOutcome stated;
    if (cell.startsWith("**retried**, not counted")) {
      stated = CompensationOutcome.RETRY_REFUSED;
    } else if (cell.startsWith("**retried**, counted")) {
      stated = CompensationOutcome.RETRY;
    } else if (cell.startsWith("**failed**")) {
      stated = CompensationOutcome.FAILED;
    } else {
      return List.of(key + ": saga compensation verdict not read: " + cell);
    }
    CompensationOutcome actual = SagaCommandDispatch.compensationVerdict(failure);
    return actual == stated
        ? List.of()
        : List.of(key + ": the saga compensation column says " + stated + ", the code " + actual);
  }

  /** The lines of the page's {@code text} code blocks. */
  private static List<String> quotedLines() {
    List<String> quoted = new ArrayList<>();
    boolean inside = false;
    for (String line : read(PAGE)) {
      if (line.equals("```text")) {
        inside = true;
      } else if (line.equals("```")) {
        inside = false;
      } else if (inside && !line.isBlank()) {
        quoted.add(line);
      }
    }
    return quoted;
  }

  /** {@code quoted} as a pattern in which each {@code <placeholder>} stands for any text. */
  private static Pattern asPattern(String quoted) {
    StringBuilder regex = new StringBuilder();
    Matcher placeholder = PLACEHOLDER.matcher(quoted);
    int from = 0;
    while (placeholder.find()) {
      regex.append(Pattern.quote(quoted.substring(from, placeholder.start()))).append(".+?");
      from = placeholder.end();
    }
    regex.append(Pattern.quote(quoted.substring(from)));
    return Pattern.compile(regex.toString(), Pattern.DOTALL);
  }

  /** The baseline whose tables and columns the page names. */
  private static final String BASELINE =
      "streamrune-postgres/src/main/resources/db/streamrune-migration/V001__streamrune_baseline.sql";

  /**
   * The configuration reference, whose key table each integration's configuration doc-lint holds to
   * its properties type.
   */
  private static final String CONFIGURATION = "docs/guide/configuration.md";

  /** The classes a method the page names without its class belongs to. */
  private static final List<Class<?>> METHOD_OWNERS =
      List.of(
          SimpleEventTypeRegistry.Builder.class,
          SagaDeadLetterReplayer.class,
          org.streamrune.core.saga.SagaDecider.class,
          org.streamrune.core.EventMetadata.class,
          org.streamrune.core.CommandNames.Builder.class,
          org.streamrune.core.SimpleCommandTypeRegistry.Builder.class,
          VirtualThreadCommandBus.Builder.class,
          SagaTimeoutRunner.Builder.class,
          org.streamrune.core.DeadLetterRetryPolicy.class);

  /** The health components of {@code RelayComponentNames} that are whole names. */
  private static Set<String> relayComponents() {
    Set<String> names = new TreeSet<>();
    for (java.lang.reflect.Field field :
        org.streamrune.runtime.health.RelayComponentNames.class.getFields()) {
      if (field.getType() == String.class
          && !field.getName().endsWith("_PREFIX")
          && !field.getName().endsWith("_SUFFIX")) {
        try {
          names.add((String) field.get(null));
        } catch (IllegalAccessException e) {
          throw new IllegalStateException(e);
        }
      }
    }
    return names;
  }

  /**
   * The forms the page writes a saga's stored names in, each built by the code and with its parts
   * as {@code <placeholder>}s: the forward and the compensation idempotency key, the reserved
   * correlation id and the lease name.
   */
  private static Set<String> sagaForms() {
    SagaType type = SagaType.of("t");
    SagaId id = SagaId.of("i");
    Set<String> forms = new TreeSet<>();
    forms.add(placeholders(SagaCommandDispatch.forwardKey(type, id, 1L, 2).value()));
    forms.add(placeholders(SagaCommandDispatch.episodeCompensationKey(type, id, 1L, 2).value()));
    forms.add(
        placeholders(
            org.streamrune.core.saga.SagaOrigin.dispatchedBy(type, id).correlationId().value()));
    forms.add(placeholders(SagaRunner.LEASE_NAME_PREFIX + type.value()));
    return forms;
  }

  /**
   * {@code text} with each part of a saga name the test made ({@code t}, {@code i}, digits) as
   * {@code <>}.
   */
  private static String placeholders(String text) {
    return String.join(
        ":",
        java.util.Arrays.stream(text.split(":"))
            .map(part -> part.equals("t") || part.equals("i") || part.matches("\\d+") ? "<>" : part)
            .toList());
  }

  /** The metric tags and the span name the page names, built from their constants. */
  private static final Set<String> TAGS_AND_SPANS =
      Set.of(
          org.streamrune.core.metrics.MetricNames.TAG_COMMAND_TYPE,
          org.streamrune.core.metrics.MetricNames.TAG_SAGA_TYPE,
          org.streamrune.core.tracing.TraceAttributes.commandSpanName("<name>"));

  /** The names of the meters {@code MetricNames} declares. */
  private static Set<String> meterNames() {
    Set<String> names = new TreeSet<>();
    for (java.lang.reflect.Field field :
        org.streamrune.core.metrics.MetricNames.class.getFields()) {
      if (java.lang.reflect.Modifier.isStatic(field.getModifiers())
          && field.getType() == String.class) {
        try {
          names.add((String) field.get(null));
        } catch (IllegalAccessException e) {
          throw new IllegalStateException(e);
        }
      }
    }
    return names;
  }

  /**
   * Whether {@code name} is a saga status, a replay or resume outcome, the stamp of a key conflict,
   * or a log level.
   */
  private static boolean isConstant(String name) {
    for (Class<? extends Enum<?>> type :
        List.<Class<? extends Enum<?>>>of(
            org.streamrune.core.saga.SagaStatus.class,
            SagaDeadLetterReplayer.ReplayOutcome.class,
            SagaDeadLetterReplayer.ResumeOutcome.class,
            IdempotencyKeyConflictException.RecordedName.class,
            BackgroundRelayHealthContributor.Status.class,
            DeadLetterRetryRunner.RetryOutcome.class,
            org.slf4j.event.Level.class)) {
      for (Enum<?> value : type.getEnumConstants()) {
        if (value.name().equals(name)) {
          return true;
        }
      }
    }
    return false;
  }

  /** The keys of the configuration reference's tables. */
  private static Set<String> configurationKeys() {
    Set<String> keys = new TreeSet<>();
    Pattern row = Pattern.compile("^\\| `(streamrune\\.[a-z0-9.-]+)` \\|");
    for (String line : read(CONFIGURATION)) {
      Matcher key = row.matcher(line);
      if (key.find()) {
        keys.add(key.group(1));
      }
    }
    assertFalse(keys.isEmpty(), CONFIGURATION + " lists no key");
    return keys;
  }

  /** The class a page names: a simple name in one of {@link #PACKAGES}, nested types after dots. */
  private static Optional<Class<?>> classNamed(String name) {
    String binary = name.replace('.', '$');
    for (String pkg : PACKAGES) {
      try {
        return Optional.of(Class.forName(pkg + binary));
      } catch (ClassNotFoundException e) {
        // not in this package
      }
    }
    return Optional.empty();
  }

  private static boolean hasMethod(Class<?> type, String name) {
    for (Method method : type.getMethods()) {
      if (method.getName().equals(name)) {
        return true;
      }
    }
    return false;
  }

  /** The cells of the data rows of the page's table whose header is {@code header}. */
  private static List<List<String>> rows(String header) {
    return rows(PAGE, header);
  }

  /**
   * The cells of the data rows of {@code relative}'s table whose header is {@code header}, which
   * may be indented (a table inside a list item).
   */
  private static List<List<String>> rows(String relative, String header) {
    List<String> lines = read(relative).stream().map(String::strip).toList();
    int start = lines.indexOf(header);
    assertTrue(start >= 0, "no table with the header " + header);
    List<List<String>> rows = new ArrayList<>();
    for (int i = start + 2; i < lines.size() && lines.get(i).startsWith("|"); i++) {
      List<String> cells = new ArrayList<>();
      String row = lines.get(i);
      for (String cell : row.substring(1, row.length() - 1).split("\\|", -1)) {
        cells.add(cell.strip());
      }
      rows.add(cells);
    }
    assertFalse(rows.isEmpty(), "the table " + header + " has no rows");
    return rows;
  }

  private static List<String> read(String relative) {
    try {
      return Files.readAllLines(root().resolve(relative));
    } catch (IOException e) {
      throw new IllegalStateException("cannot read " + relative, e);
    }
  }

  private static Path root() {
    Path dir = Path.of("").toAbsolutePath();
    while (dir != null && !Files.exists(dir.resolve("settings.gradle.kts"))) {
      dir = dir.getParent();
    }
    if (dir == null) {
      throw new IllegalStateException(
          "no settings.gradle.kts above " + Path.of("").toAbsolutePath());
    }
    return dir;
  }

  private static void assertNoProblems(String what, List<String> problems) {
    if (!problems.isEmpty()) {
      fail(problems.size() + " " + what + ":\n  " + String.join("\n  ", problems));
    }
  }
}
