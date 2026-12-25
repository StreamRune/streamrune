package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Replaces;
import io.micronaut.context.annotation.Requires;
import io.micronaut.core.propagation.PropagatedContextConfiguration;
import io.micronaut.core.type.Argument;
import io.micronaut.http.MediaType;
import io.micronaut.http.annotation.Controller;
import io.micronaut.http.annotation.Get;
import io.micronaut.http.annotation.Produces;
import io.micronaut.http.context.ServerRequestContext;
import io.micronaut.http.sse.Event;
import io.micronaut.json.JsonMapper;
import io.micronaut.runtime.server.EmbeddedServer;
import io.micronaut.serde.Encoder;
import io.micronaut.serde.Serializer;
import io.micronaut.serde.annotation.Serdeable;
import io.micronaut.serde.exceptions.SerdeException;
import jakarta.inject.Singleton;
import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.streamrune.core.AggregateState;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.Decider;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.integration.RequestIdentityPolicy;
import org.streamrune.integration.SseAuthorizer;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.SseEventPublisher;
import org.streamrune.test.InMemoryEventStore;
import reactor.core.publisher.Flux;

/**
 * An event the application's JSON mapper cannot write ends the streams it was published to and
 * leaves nothing of itself in any log; an event the mapper can write has the bytes Micronaut gives
 * it.
 */
class SseUnwritableEventTest {

  private static final String SPEC = "SseUnwritableEventTest";
  private static final AggregateType ORDER = AggregateType.of("order");

  /** The personal data of the events no mapper can write. */
  private static final String SECRET = "ada-lovelace@example.com";

  sealed interface OrderCommand extends Command permits OrderCommand.Add {
    /** What is added is decided by {@code what}; a command carries no personal data. */
    record Add(String orderId, String what) implements OrderCommand {}
  }

  record OrderState() implements AggregateState {}

  sealed interface OrderEvent extends DomainEvent
      permits OrderEvent.Placed,
          OrderEvent.NotIntrospected,
          OrderEvent.Checked,
          OrderEvent.Unchecked,
          OrderEvent.Assertion,
          OrderEvent.OtherError {

    @Serdeable
    record Placed(String note) implements OrderEvent {}

    /** Serde knows no type without an introspection. */
    record NotIntrospected(String note) implements OrderEvent {}

    /** Its serializer fails with a checked exception that shows the data, and so does its cause. */
    record Checked(String note) implements OrderEvent {}

    /** Its serializer fails with an unchecked exception that shows the data. */
    record Unchecked(String note) implements OrderEvent {}

    /** Its serializer fails with an assertion that shows the data, and so does its cause. */
    record Assertion(String note) implements OrderEvent {}

    /** Its serializer fails with an error of its own. */
    record OtherError() implements OrderEvent {}
  }

  static final class OrderDecider implements Decider<OrderCommand, OrderState, OrderEvent> {
    @Override
    public OrderState initialState() {
      return new OrderState();
    }

    @Override
    public List<OrderEvent> decide(OrderCommand command, OrderState state) {
      return switch (command) {
        case OrderCommand.Add add ->
            List.of(
                switch (add.what()) {
                  case "NotIntrospected" -> new OrderEvent.NotIntrospected(SECRET);
                  case "Checked" -> new OrderEvent.Checked(SECRET);
                  case "Unchecked" -> new OrderEvent.Unchecked(SECRET);
                  case "Assertion" -> new OrderEvent.Assertion(SECRET);
                  case "OtherError" -> new OrderEvent.OtherError();
                  default -> new OrderEvent.Placed(add.what());
                });
      };
    }

    @Override
    public OrderState evolve(OrderState state, OrderEvent event) {
      return state;
    }
  }

  @ParameterizedTest
  @CsvSource({
    "NotIntrospected, SerdeException",
    "Checked, SerdeException",
    "Unchecked, IllegalStateException",
    "Assertion, AssertionError"
  })
  void anEventTheMapperCannotWriteEndsItsStreamsAndLeavesNothingOfItselfInTheLogs(
      String unwritable, String failure) throws Exception {
    try (var app = new App();
        var logs = new CapturedLogs()) {
      Client first = app.open("o-1");
      Client second = app.open("o-1");
      Client other = app.open("o-2");
      app.add("o-1", "before");
      first.awaitData("{\"note\":\"before\"}");
      second.awaitData("{\"note\":\"before\"}");

      app.add("o-1", unwritable);

      assertThat(first.ending).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(Ending.CUT);
      assertThat(second.ending).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(Ending.CUT);
      await().atMost(Duration.ofSeconds(5)).until(() -> app.controller.openStreamCount() == 1);
      await().atMost(Duration.ofSeconds(5)).until(() -> app.publisher.subscribed("o-1") == 0);

      // Another client's stream is untouched.
      app.add("o-2", "after");
      other.awaitData("{\"note\":\"after\"}");
      assertThat(other.ending).isNotDone();

      // A client that reconnects gets the events stored from then on. The unwritable one is not
      // redelivered, so it does not end the new stream.
      Client again = app.open("o-1");
      app.add("o-1", "later");
      again.awaitData("{\"note\":\"later\"}");
      assertThat(again.data()).containsExactly("{\"note\":\"later\"}");

      // The next event of the type ends the new stream again.
      app.add("o-1", unwritable);
      assertThat(again.ending).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(Ending.CUT);
      await().atMost(Duration.ofSeconds(5)).until(() -> app.publisher.subscribed("o-1") == 0);
      assertThat(other.ending).isNotDone();

      assertThat(logs.texts())
          .as("no log event of any logger at any level shows the event's data")
          .filteredOn(text -> text.contains(SECRET))
          .isEmpty();
      assertThat(logs.standardError()).as("System.err").doesNotContain(SECRET);
      List<String> warnings =
          logs.atLeast(Level.WARN).stream()
              .filter(event -> event.getLoggerName().contains(".Sse"))
              .map(ILoggingEvent::getFormattedMessage)
              .toList();
      assertThat(warnings)
          .as("the framework's one line per stream names the event, its type and the failure")
          .hasSize(3)
          .allSatisfy(
              line ->
                  assertThat(line)
                      .containsPattern("event \\d+ of stream order:o-1 ")
                      .contains("OrderEvent$" + unwritable + " cannot be written as JSON (")
                      .contains("." + failure + ")"));
      assertThat(warnings)
          .as("the advice for a type Serde does not know is given for such a type only")
          .allSatisfy(
              line ->
                  assertThat(line.contains("@Serdeable"))
                      .isEqualTo(unwritable.equals("NotIntrospected")));
      assertThat(logs.atLeast(Level.WARN))
          .as("the exception that ends a stream has no stack trace to log")
          .filteredOn(event -> event.getLoggerName().contains(".Sse"))
          .filteredOn(event -> event.getThrowableProxy() != null)
          .allSatisfy(
              event ->
                  assertThat(event.getThrowableProxy().getStackTraceElementProxyArray()).isEmpty());
    }
  }

  /** A worker in the middle of a hand-over may still deliver to a stream that has just ended. */
  @Test
  void nothingIsWrittenForAStreamThatHasEnded() {
    var subscribed = new ArrayList<SseEventPublisher.SseSubscriber>();
    var publisher =
        new SseEventPublisher() {
          @Override
          public void subscribe(
              StreamId streamId, SseSubscriber subscriber, Consumer<Throwable> onDisconnect) {
            subscribed.add(subscriber);
          }
        };
    var controller =
        new SseController(
            publisher, (caller, streamId) -> true, RequestIdentityPolicy.of(null, false));
    var stream = controller.stream("order", "wire", List.of(), SseCallers.anonymous());
    stream.subscribe().dispose();
    try (var logs = new CapturedLogs()) {
      subscribed.getFirst().send(envelope(1, new OrderEvent.NotIntrospected(SECRET)));

      assertThat(logs.atLeast(Level.WARN))
          .filteredOn(event -> event.getLoggerName().contains(".Sse"))
          .isEmpty();
    }
  }

  /** The disconnect interrupts the worker, so a serializer that waits for something fails. */
  @Test
  void anEncodeAClientInterruptsByLeavingIsNoFailureOfTheEvent() throws Exception {
    var worker = new CompletableFuture<Thread>();
    JsonMapper waiting = mock(JsonMapper.class);
    when(waiting.writeValueAsBytes(any(Argument.class), any()))
        .thenAnswer(
            call -> {
              worker.complete(Thread.currentThread());
              try {
                new CountDownLatch(1).await();
              } catch (InterruptedException e) {
                throw new IllegalStateException(e);
              }
              return null;
            });
    try (var publisher = new SseEventPublisher();
        var logs = new CapturedLogs()) {
      var stream = controller(publisher, waiting);
      var client = stream.subscribe();
      publisher.publish(envelope(1, new OrderEvent.Placed(SECRET)));
      Thread encoding = worker.get(10, TimeUnit.SECONDS);

      client.dispose();

      assertThat(encoding.join(Duration.ofSeconds(10))).isTrue();
      assertThat(logs.atLeast(Level.WARN))
          .filteredOn(event -> event.getLoggerName().contains(".Sse"))
          .isEmpty();
    }
  }

  @Test
  void anEventIsWrittenWhenTheContextIsPropagatedInScopedValues() {
    PropagatedContextConfiguration.set(PropagatedContextConfiguration.Mode.SCOPED_VALUE);
    try (var publisher = new SseEventPublisher()) {
      var data = new CopyOnWriteArrayList<Object>();
      controller(publisher, JsonMapper.createDefault())
          .subscribe(frame -> data.add(frame.getData()));

      publisher.publish(envelope(1, new OrderEvent.Placed("written")));

      await()
          .atMost(Duration.ofSeconds(10))
          .untilAsserted(() -> assertThat(data).contains("{\"note\":\"written\"}"));
    } finally {
      PropagatedContextConfiguration.reset();
    }
  }

  private static Flux<Event<?>> controller(SseEventPublisher publisher, JsonMapper mapper) {
    return new SseController(
            publisher,
            (caller, streamId) -> true,
            RequestIdentityPolicy.of(null, false),
            mapper,
            Duration.ofMinutes(5),
            Duration.ofSeconds(30))
        .stream("order", "wire", List.of(), SseCallers.anonymous());
  }

  /**
   * The publisher evicts the client and then lets the error end the stream's delivery worker, which
   * reports it as uncaught. A wait of Awaitility fails on an uncaught error of any thread unless it
   * is told not to, and the worker can still be on its way there when the client sees its
   * connection cut.
   */
  @Test
  void anyOtherErrorEndsTheStreamToo() throws Exception {
    try (var app = new App();
        var logs = new CapturedLogs()) {
      Client client = app.open("o-1");

      app.add("o-1", "OtherError");

      assertThat(client.ending).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(Ending.CUT);
      var worker = await().dontCatchUncaughtExceptions().atMost(Duration.ofSeconds(5));
      worker.until(() -> app.controller.openStreamCount() == 0);
      worker.until(() -> app.publisher.subscribed("o-1") == 0);
      // The JVM's report of the uncaught error: the worker has ended, so no later wait meets it.
      worker.until(
          () -> logs.standardError().contains("java.lang.Error: an error of the serializer"));
    }
  }

  @Test
  void anEventTheMapperCanWriteHasTheBytesMicronautGivesIt() throws Exception {
    assertSameBytes(Map.of());
  }

  @Test
  void theApplicationsSerdeConfigurationIsUsed() throws Exception {
    assertThat(
            assertSameBytes(
                Map.of(
                    "micronaut.serde.serialization.inclusion",
                    "ALWAYS",
                    "micronaut.serde.jackson.pretty-print",
                    "true")))
        .as("a document of several lines is written as several data lines")
        .contains("data:   \"missing\" : null,\n");
  }

  /**
   * Reads {@link #frames()} from the endpoint and from a controller that leaves them to Micronaut.
   */
  private static String assertSameBytes(Map<String, Object> configuration) throws Exception {
    try (var app = new App(configuration)) {
      String byMicronaut = app.readUntil("/reference", "\"last\"", () -> {});
      String byTheEndpoint =
          app.readUntil(
              "/api/sse/order/wire", "\"last\"", () -> frames().forEach(app.publisher::publish));

      assertThat(byMicronaut).contains("data: \"aware for client-7\"\n");
      // The opening keepalive is a comment frame Micronaut frames itself: the blank lines after it
      // are Micronaut's, and any number of them means the same to a client.
      assertThat(byTheEndpoint).startsWith(": keepalive\n\n");
      assertThat(byTheEndpoint.replaceFirst("^: keepalive\n+", "")).isEqualTo(byMicronaut);
      return byMicronaut;
    }
  }

  @Serdeable
  record Rich(
      String text,
      String missing,
      String empty,
      List<String> none,
      Map<String, Object> map,
      BigDecimal amount,
      long offset,
      double ratio,
      Instant at,
      Payment payment)
      implements DomainEvent {}

  @Serdeable
  @JsonInclude(JsonInclude.Include.ALWAYS)
  record Nulls(String missing, List<String> none) implements DomainEvent {}

  @Serdeable
  record NoFields() implements DomainEvent {}

  @Serdeable
  record Last(String last) implements DomainEvent {}

  @Serdeable
  @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
  @JsonSubTypes(@JsonSubTypes.Type(value = Card.class, name = "card"))
  sealed interface Payment extends DomainEvent permits Card {}

  @Serdeable
  record Card(String brand) implements Payment {}

  /** Written by a serializer of the application. */
  record Custom(String note) implements DomainEvent {}

  /** Written by a serializer that reads the request the stream was opened with. */
  record RequestAware(String note) implements DomainEvent {}

  private static List<EventEnvelope> frames() {
    Map<String, Object> map = new HashMap<>();
    map.put("key", null);
    List<DomainEvent> events =
        List.of(
            new Rich(
                "line\nbreak \"quoted\" \u0000   Žofie 😀 </script> data: x",
                null,
                "",
                List.of(),
                map,
                new BigDecimal("1234567890.12345678901234567890"),
                9007199254740993L,
                0.1,
                Instant.parse("2026-01-01T00:00:00.123456789Z"),
                new Card("visa")),
            new Nulls(null, List.of()),
            new NoFields(),
            new Card("polymorphic root"),
            new Custom("custom"),
            new RequestAware("aware"),
            new Last("last"));
    List<EventEnvelope> frames = new ArrayList<>();
    for (DomainEvent event : events) {
      frames.add(envelope(frames.size() + 1L, event));
    }
    return frames;
  }

  private static EventEnvelope envelope(long offset, DomainEvent event) {
    return new EventEnvelope(
        GlobalOffset.of(offset),
        StreamId.of(ORDER, AggregateId.of("wire")),
        new Version(offset),
        new EventType(event.getClass().getSimpleName()),
        event,
        new EventMetadata(
            EventId.of("evt-" + offset),
            CommandId.of("cmd-" + offset),
            null,
            CorrelationId.of("corr-" + offset),
            null,
            null,
            Instant.now()));
  }

  /** A publisher that tells how many subscriptions a stream has. */
  static final class CountingPublisher extends SseEventPublisher {
    private final Map<SseSubscriber, StreamId> subscribed = new ConcurrentHashMap<>();

    @Override
    public void subscribe(
        StreamId streamId, SseSubscriber subscriber, Consumer<Throwable> onDisconnect) {
      subscribed.put(subscriber, streamId);
      super.subscribe(streamId, subscriber, onDisconnect);
    }

    @Override
    public void unsubscribe(StreamId streamId, SseSubscriber subscriber) {
      super.unsubscribe(streamId, subscriber);
      subscribed.remove(subscriber);
    }

    long subscribed(String orderId) {
      StreamId stream = StreamId.of(ORDER, AggregateId.of(orderId));
      return subscribed.values().stream().filter(stream::equals).count();
    }
  }

  /** The application on an embedded server, and the HTTP client of its tests. */
  private static final class App implements AutoCloseable {
    private final EmbeddedServer server;
    private final HttpClient http =
        HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    private final SseController controller;
    private final CountingPublisher publisher;
    private final CommandBus bus;

    App() {
      this(Map.of());
    }

    App(Map<String, Object> configuration) {
      Map<String, Object> props = new HashMap<>(configuration);
      props.put("spec.name", SPEC);
      props.put("micronaut.server.port", "-1");
      props.put("micronaut.security.enabled", "false");
      props.put("streamrune.sse.enabled", "true");
      props.put("streamrune.sse.polling-interval", "20ms");
      props.put("streamrune.sse.keep-alive-interval", "30s");
      server = ApplicationContext.run(EmbeddedServer.class, props);
      controller = server.getApplicationContext().getBean(SseController.class);
      publisher = server.getApplicationContext().getBean(CountingPublisher.class);
      bus = server.getApplicationContext().getBean(CommandBus.class);
    }

    void add(String orderId, String what) {
      bus.execute(new OrderCommand.Add(orderId, what));
    }

    HttpResponse<InputStream> get(String path) throws Exception {
      HttpResponse<InputStream> response =
          http.send(
              HttpRequest.newBuilder(URI.create("http://localhost:" + server.getPort() + path))
                  .header("Accept", "text/event-stream")
                  .header("X-Client", "client-7")
                  .timeout(Duration.ofSeconds(10))
                  .build(),
              HttpResponse.BodyHandlers.ofInputStream());
      assertThat(response.statusCode()).isEqualTo(200);
      return response;
    }

    /** Connects and waits for the opening frame: the client is subscribed. */
    Client open(String orderId) throws Exception {
      Client client = new Client(get("/api/sse/order/" + orderId).body());
      await().atMost(Duration.ofSeconds(5)).until(() -> client.lines.contains(": keepalive"));
      return client;
    }

    /**
     * Reads the body up to the end of the frame that holds {@code marker}; {@code onFirstByte} runs
     * when the response has begun.
     */
    String readUntil(String path, String marker, Runnable onFirstByte) throws Exception {
      try (InputStream body = get(path).body()) {
        var text = new ByteArrayOutputStream();
        boolean begun = false;
        while (true) {
          int b = body.read();
          assertThat(b).as("the stream ended: %s", text).isNotNegative();
          text.write(b);
          if (!begun && path.startsWith("/api/sse")) {
            begun = true;
            onFirstByte.run();
          }
          String read = text.toString(StandardCharsets.UTF_8);
          if (read.contains(marker) && read.endsWith("\n\n")) {
            return read;
          }
        }
      }
    }

    @Override
    public void close() {
      http.shutdownNow();
      server.stop();
    }
  }

  /** How a response body ended: completed by the server, or cut with the connection. */
  enum Ending {
    COMPLETED,
    CUT
  }

  /** One connected client: the lines it has read, and how its stream ended. */
  private static final class Client {
    private final List<String> lines = new CopyOnWriteArrayList<>();
    private final CompletableFuture<Ending> ending = new CompletableFuture<>();

    Client(InputStream body) {
      Thread.ofVirtual().start(() -> ending.complete(read(body)));
    }

    private Ending read(InputStream body) {
      try (BufferedReader reader =
          new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8))) {
        String line;
        while ((line = reader.readLine()) != null) {
          lines.add(line);
        }
        return Ending.COMPLETED;
      } catch (IOException _) {
        return Ending.CUT;
      }
    }

    List<String> data() {
      return lines.stream()
          .filter(line -> line.startsWith("data: "))
          .map(line -> line.substring("data: ".length()))
          .toList();
    }

    void awaitData(String data) {
      await().atMost(Duration.ofSeconds(10)).until(() -> data().contains(data));
    }
  }

  /** Hands the frames to Micronaut, which encodes the events itself. */
  @Controller("/reference")
  @Requires(property = "spec.name", value = SPEC)
  static class ReferenceController {
    @Get
    @Produces(MediaType.TEXT_EVENT_STREAM)
    Flux<Event<?>> frames() {
      return Flux.<Event<?>>fromIterable(
              SseUnwritableEventTest.frames().stream()
                  .<Event<?>>map(
                      frame ->
                          Event.of(frame.event()).id(String.valueOf(frame.globalOffset().value())))
                  .toList())
          .concatWith(Flux.never());
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  static class CustomSerializer implements Serializer<Custom> {
    @Override
    public void serialize(
        Encoder encoder, EncoderContext context, Argument<? extends Custom> type, Custom value)
        throws IOException {
      encoder.encodeString("custom:" + value.note());
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  static class RequestAwareSerializer implements Serializer<RequestAware> {
    @Override
    public void serialize(
        Encoder encoder,
        EncoderContext context,
        Argument<? extends RequestAware> type,
        RequestAware value)
        throws IOException {
      String client =
          ServerRequestContext.currentRequest()
              .map(request -> request.getHeaders().get("X-Client"))
              .orElse("nobody");
      encoder.encodeString(value.note() + " for " + client);
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  static class AssertionFailure implements Serializer<OrderEvent.Assertion> {
    @Override
    public void serialize(
        Encoder encoder,
        EncoderContext context,
        Argument<? extends OrderEvent.Assertion> type,
        OrderEvent.Assertion value) {
      throw new AssertionError(
          "cannot write " + value.note(), new IllegalStateException("cause " + value.note()));
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  static class OtherErrorFailure implements Serializer<OrderEvent.OtherError> {
    @Override
    public void serialize(
        Encoder encoder,
        EncoderContext context,
        Argument<? extends OrderEvent.OtherError> type,
        OrderEvent.OtherError value) {
      throw new Error("an error of the serializer");
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  static class CheckedFailure implements Serializer<OrderEvent.Checked> {
    @Override
    public void serialize(
        Encoder encoder,
        EncoderContext context,
        Argument<? extends OrderEvent.Checked> type,
        OrderEvent.Checked value)
        throws IOException {
      throw new SerdeException(
          "cannot write " + value.note(), new IllegalStateException("cause " + value.note()));
    }
  }

  @Singleton
  @Requires(property = "spec.name", value = SPEC)
  static class UncheckedFailure implements Serializer<OrderEvent.Unchecked> {
    @Override
    public void serialize(
        Encoder encoder,
        EncoderContext context,
        Argument<? extends OrderEvent.Unchecked> type,
        OrderEvent.Unchecked value) {
      throw new IllegalStateException("cannot write " + value.note());
    }
  }

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class ApplicationFixture {

    private static final EventTypeRegistry TYPES =
        SimpleEventTypeRegistry.builder()
            .registerEvent(OrderEvent.Placed.class)
            .registerEvent(OrderEvent.NotIntrospected.class)
            .registerEvent(OrderEvent.Checked.class)
            .registerEvent(OrderEvent.Unchecked.class)
            .registerEvent(OrderEvent.Assertion.class)
            .registerEvent(OrderEvent.OtherError.class)
            .registerState("OrderState", OrderState.class)
            .build();

    /** The registry the event store reads with: the bus names the events through it. */
    @Singleton
    EventTypeRegistry eventTypeRegistry() {
      return TYPES;
    }

    @Singleton
    EventStore eventStore() {
      return new InMemoryEventStore(TYPES);
    }

    @Singleton
    @Replaces(SseEventPublisher.class)
    CountingPublisher sseEventPublisher() {
      return new CountingPublisher();
    }

    @Singleton
    DeciderRegistration<OrderCommand, OrderState, OrderEvent> orderRegistration() {
      return new DeciderRegistration<>(
          ORDER,
          OrderCommand.class,
          command ->
              switch (command) {
                case OrderCommand.Add add -> AggregateId.of(add.orderId());
              },
          new OrderDecider());
    }

    @Singleton
    SseAuthorizer sseAuthorizer() {
      return (caller, streamId) -> true;
    }
  }
}
