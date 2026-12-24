package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Requires;
import io.micronaut.runtime.server.EmbeddedServer;
import io.micronaut.serde.annotation.Serdeable;
import jakarta.inject.Singleton;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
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
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
import org.streamrune.integration.SseAuthorizer;
import org.streamrune.runtime.BackgroundRelayHealthContributor;
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.SseEventFeed;
import org.streamrune.runtime.SseEventPublisher;
import org.streamrune.test.InMemoryEventStore;

/**
 * With {@code streamrune.sse.enabled=true} the Server-Sent Events endpoint is fed by the
 * integration: a command executed through the bus reaches a connected client of the event's stream
 * with no application code publishing it.
 *
 * <p>Boots a real embedded server with the module, connects a real HTTP client to {@code
 * /api/sse/order/o-1}, and executes commands through the {@link CommandBus} bean.
 */
class SseLiveFeedTest {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(OrderEvent.Placed.class)
          .registerState("OrderState", OrderState.class)
          .build();

  private static final String SPEC = "SseLiveFeedTest";

  /** Switches the fixture's own {@link SseEventFeed} bean on. */
  private static final String OWN_FEED = "sse-live-feed-test.own-feed";

  private static final AggregateType ORDER = AggregateType.of("order");
  private static final ObjectMapper JSON = new ObjectMapper();

  /** How soon a client sees the stream open: far below the keepalive interval of the test. */
  private static final Duration OPENS_WITHIN = Duration.ofSeconds(5);

  /** Per call of the fixture's authorizer: whether it ran on a virtual thread. */
  private static final List<Boolean> AUTHORIZER_ON_VIRTUAL_THREAD = new CopyOnWriteArrayList<>();

  sealed interface OrderCommand extends Command permits OrderCommand.Place {
    record Place(String orderId, String note) implements OrderCommand {}
  }

  record OrderState() implements AggregateState {}

  sealed interface OrderEvent extends DomainEvent permits OrderEvent.Placed {
    /** Serdeable, as the JSON of a frame is written by the application's Micronaut serializer. */
    @Serdeable
    record Placed(String note) implements OrderEvent {}
  }

  static final class OrderDecider implements Decider<OrderCommand, OrderState, OrderEvent> {
    @Override
    public OrderState initialState() {
      return new OrderState();
    }

    @Override
    public List<OrderEvent> decide(OrderCommand command, OrderState state) {
      return switch (command) {
        case OrderCommand.Place place -> List.of(new OrderEvent.Placed(place.note()));
      };
    }

    @Override
    public OrderState evolve(OrderState state, OrderEvent event) {
      return state;
    }
  }

  @BeforeEach
  void forgetEarlierAuthorizerCalls() {
    AUTHORIZER_ON_VIRTUAL_THREAD.clear();
  }

  @Test
  void aCommandExecutedThroughTheBusReachesTheClientOfItsStreamAndNoOtherStreamsEventDoes()
      throws Exception {
    Map<String, Object> props = new HashMap<>();
    props.put("spec.name", SPEC);
    props.put("micronaut.server.port", "-1");
    props.put("micronaut.security.enabled", "false");
    props.put("streamrune.sse.enabled", "true");
    props.put("streamrune.sse.polling-interval", "50ms");
    props.put("streamrune.sse.keep-alive-interval", "100ms");

    EmbeddedServer server = ApplicationContext.run(EmbeddedServer.class, props);
    HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    boolean stopped = false;
    try {
      ApplicationContext context = server.getApplicationContext();
      SseEventFeedLifecycle feed = context.getBean(SseEventFeedLifecycle.class);
      assertThat(feed.isRunning()).as("the feed starts with the application").isTrue();

      HttpResponse<InputStream> response =
          client.send(
              HttpRequest.newBuilder(
                      URI.create("http://localhost:" + server.getPort() + "/api/sse/order/o-1"))
                  .header("Accept", "text/event-stream")
                  .build(),
              HttpResponse.BodyHandlers.ofInputStream());
      assertThat(response.statusCode()).isEqualTo(200);
      // StreamRuneContextFilter runs on the blocking executor and proceeds synchronously, so the
      // controller, and with it the authorizer, runs there too: an authorizer may read a database.
      assertThat(AUTHORIZER_ON_VIRTUAL_THREAD)
          .as("the authorizer runs on a virtual thread of the blocking executor, not an event loop")
          .isNotEmpty()
          .containsOnly(true);
      List<String> dataLines = new CopyOnWriteArrayList<>();
      CompletableFuture<Ending> ending = new CompletableFuture<>();
      Thread.ofVirtual().start(() -> ending.complete(collectDataLines(response.body(), dataLines)));
      SseController controller = context.getBean(SseController.class);
      await().atMost(Duration.ofSeconds(5)).until(() -> controller.openStreamCount() == 1);

      CommandBus bus = context.getBean(CommandBus.class);
      // The other stream's event is stored first: were it routed to this client, it would be
      // written before the frame the test waits for.
      bus.execute(new OrderCommand.Place("o-2", "placed-on-o-2"));
      bus.execute(new OrderCommand.Place("o-1", "placed-on-o-1"));

      await()
          .atMost(Duration.ofSeconds(10))
          .until(() -> dataLines.stream().anyMatch(line -> line.contains("placed-on-o-1")));
      assertThat(dataLines)
          .as("only the events of order/o-1 stored after the start are written to its client")
          .hasSize(1)
          .noneMatch(line -> line.contains("placed-on-o-2"))
          .noneMatch(line -> line.contains("stored-before-the-start"));
      // The data field is the event as a JSON object, written by the application's Micronaut
      // serializer.
      assertThat(JSON.readTree(dataLines.getFirst().substring("data:".length())))
          .isEqualTo(JSON.readTree("{\"note\":\"placed-on-o-1\"}"));

      server.stop();
      stopped = true;
      assertThat(feed.isRunning()).as("the feed stops with the application").isFalse();
      assertThat(controller.openStreamCount()).as("no stream is left open").isZero();
      // The embedded server stops before the application context destroys its beans: the client
      // sees the server close its connection, and the controller then releases the stream. The
      // wire shows that the stream ended, not that it was completed.
      assertThat(ending)
          .as("the client's connection ended with the server")
          .succeedsWithin(Duration.ofSeconds(5));
    } finally {
      if (!stopped) {
        server.stop();
      }
      client.shutdownNow();
    }
  }

  /**
   * The response is committed when the client is subscribed, not with the first event or the first
   * periodic keepalive: the endpoint writes one comment frame right after it registered the client
   * with the publisher. A client that has read that frame is therefore subscribed, and an event
   * stored from then on reaches it.
   */
  @Test
  void theStreamOpensWithACommentFrameAtOnce_andAnEventStoredAfterItIsDelivered() throws Exception {
    Map<String, Object> props = new HashMap<>();
    props.put("spec.name", SPEC);
    props.put("micronaut.server.port", "-1");
    props.put("micronaut.security.enabled", "false");
    props.put("streamrune.sse.enabled", "true");
    props.put("streamrune.sse.polling-interval", "50ms");
    // The periodic keepalive is far beyond every bound below: it is not what opens the stream.
    props.put("streamrune.sse.keep-alive-interval", "30s");

    EmbeddedServer server = ApplicationContext.run(EmbeddedServer.class, props);
    HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    try {
      HttpResponse<InputStream> response =
          client.send(
              HttpRequest.newBuilder(
                      URI.create("http://localhost:" + server.getPort() + "/api/sse/order/o-1"))
                  .header("Accept", "text/event-stream")
                  // The status line and the headers must arrive within the bound.
                  .timeout(OPENS_WITHIN)
                  .build(),
              HttpResponse.BodyHandlers.ofInputStream());
      assertThat(response.statusCode()).isEqualTo(200);
      List<List<String>> frames = new CopyOnWriteArrayList<>();
      Thread.ofVirtual().start(() -> collectFrames(response.body(), frames));
      await().atMost(OPENS_WITHIN).until(() -> !frames.isEmpty());
      assertThat(frames.getFirst())
          .as("the opening frame, the same bytes on the three integrations")
          .containsExactly(": keepalive");

      // No wait for the subscription: the frame the client has read is the proof of it.
      server
          .getApplicationContext()
          .getBean(CommandBus.class)
          .execute(new OrderCommand.Place("o-1", "placed-after-it"));

      await()
          .atMost(Duration.ofSeconds(10))
          .until(
              () ->
                  frames.stream()
                      .flatMap(List::stream)
                      .anyMatch(line -> line.contains("placed-after-it")));
    } finally {
      server.stop();
      client.shutdownNow();
    }
  }

  /**
   * A keepalive is a comment and nothing else: no {@code data:} line, so a client that follows the
   * Server-Sent Events specification dispatches no message for it, neither for the opening frame
   * nor for the periodic ones. The one message it dispatches is the stored event.
   */
  @Test
  void aKeepaliveIsACommentWithoutADataLine_soAClientDispatchesOnlyTheEvents() throws Exception {
    Map<String, Object> props = sseEnabled();
    props.put("micronaut.server.port", "-1");
    props.put("streamrune.sse.polling-interval", "50ms");
    props.put("streamrune.sse.keep-alive-interval", "100ms");

    EmbeddedServer server = ApplicationContext.run(EmbeddedServer.class, props);
    HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    try {
      HttpResponse<InputStream> response =
          client.send(
              HttpRequest.newBuilder(
                      URI.create("http://localhost:" + server.getPort() + "/api/sse/order/o-1"))
                  .header("Accept", "text/event-stream")
                  .timeout(OPENS_WITHIN)
                  .build(),
              HttpResponse.BodyHandlers.ofInputStream());
      assertThat(response.statusCode()).isEqualTo(200);
      List<List<String>> frames = new CopyOnWriteArrayList<>();
      Thread.ofVirtual().start(() -> collectFrames(response.body(), frames));

      // The opening frame and two periodic ones.
      await().atMost(Duration.ofSeconds(5)).until(() -> frames.size() >= 3);
      assertThat(List.copyOf(frames))
          .as("every frame of a stream without events is the comment alone")
          .containsOnly(List.of(": keepalive"));

      server
          .getApplicationContext()
          .getBean(CommandBus.class)
          .execute(new OrderCommand.Place("o-1", "the-event"));
      await()
          .atMost(Duration.ofSeconds(10))
          .until(() -> messagesDispatched(frames).stream().anyMatch(m -> m.contains("the-event")));
      int framesUpToTheEvent = frames.size();
      await().atMost(Duration.ofSeconds(5)).until(() -> frames.size() >= framesUpToTheEvent + 2);

      assertThat(messagesDispatched(frames))
          .as("the client dispatches the event and no keepalive")
          .containsExactly("{\"note\":\"the-event\"}");
    } finally {
      server.stop();
      client.shutdownNow();
    }
  }

  @Test
  void theFeedIsNotPartOfAnApplicationWithoutTheEndpoint() {
    Map<String, Object> props = new HashMap<>();
    props.put("spec.name", SPEC);
    props.put("micronaut.security.enabled", "false");

    try (ApplicationContext context = ApplicationContext.run(props)) {
      assertThat(context.containsBean(SseController.class)).isFalse();
      assertThat(context.containsBean(SseEventFeedLifecycle.class))
          .as("no endpoint, so nothing reads the global stream for it")
          .isFalse();
    }
  }

  /** Reads the stream as frames: the lines up to each blank line. */
  private static void collectFrames(InputStream body, List<List<String>> frames) {
    try (BufferedReader lines =
        new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8))) {
      List<String> frame = new ArrayList<>();
      String line;
      while ((line = lines.readLine()) != null) {
        if (line.isEmpty()) {
          frames.add(List.copyOf(frame));
          frame.clear();
        } else {
          frame.add(line);
        }
      }
    } catch (IOException _) {
      // the stream was cut instead of completed; the test asserts on what was read
    }
  }

  /**
   * The data of every message a client dispatches for the frames, as the Server-Sent Events
   * specification has it interpret them: a line that starts with a colon is a comment, a line
   * without a colon is a field with an empty value, one space after the colon is dropped, the
   * values of several {@code data} fields are joined with line feeds, and a frame is dispatched if
   * it has a {@code data} field, one with an empty value included.
   */
  private static List<String> messagesDispatched(List<List<String>> frames) {
    List<String> messages = new ArrayList<>();
    for (List<String> frame : frames) {
      List<String> data = new ArrayList<>();
      for (String line : frame) {
        int colon = line.indexOf(':');
        String field = colon < 0 ? line : line.substring(0, colon);
        String value = colon < 0 ? "" : line.substring(colon + 1);
        if (field.equals("data")) {
          data.add(value.startsWith(" ") ? value.substring(1) : value);
        }
      }
      if (!data.isEmpty()) {
        messages.add(String.join("\n", data));
      }
    }
    return messages;
  }

  /** How a response body ended: completed by the server, or cut with the connection. */
  enum Ending {
    COMPLETED,
    CUT
  }

  /**
   * Reads the stream's data lines until the body ends, and reports how it ended. A completed
   * chunked response ends with its terminating chunk and reads as end of stream; a connection cut
   * before that chunk fails the read. Which of the two a stopping server produces is the server's
   * behaviour, so the test above asserts only that the body ended.
   */
  private static Ending collectDataLines(InputStream body, List<String> dataLines) {
    try (BufferedReader lines =
        new BufferedReader(new InputStreamReader(body, StandardCharsets.UTF_8))) {
      String line;
      while ((line = lines.readLine()) != null) {
        if (line.startsWith("data:")) {
          dataLines.add(line);
        }
      }
      return Ending.COMPLETED;
    } catch (IOException _) {
      return Ending.CUT;
    }
  }

  /** The feed's polling thread is watched like the framework's other pollers. */
  @Test
  void theFeedIsReportedByTheRelayHealthContributor() {
    try (ApplicationContext context = ApplicationContext.run(sseEnabled())) {
      assertThat(context.getBean(BackgroundRelayHealthContributor.class).components())
          .filteredOn(component -> "sse-event-feed".equals(component.name()))
          .singleElement()
          .satisfies(
              feed -> {
                assertThat(feed.started()).isTrue();
                assertThat(feed.alive()).isTrue();
                assertThat(feed.status()).isEqualTo(BackgroundRelayHealthContributor.Status.UP);
              });
    }
  }

  /**
   * A polling interval below one millisecond would be no pause between two reads of the global
   * stream. The application does not start, and the failure names the property.
   */
  @Test
  void aPollingIntervalBelowOneMillisecondFailsTheStartAndNamesTheProperty() {
    Map<String, Object> props = sseEnabled();
    props.put("streamrune.sse.polling-interval", "PT0.0005S");

    assertThatThrownBy(() -> ApplicationContext.run(props).close())
        .hasRootCauseInstanceOf(IllegalArgumentException.class)
        .rootCause()
        .hasMessageContaining("streamrune.sse.polling-interval")
        .hasMessageContaining("at least 1ms");
  }

  /**
   * An application that declares its own feed replaces the framework's and starts and stops it
   * itself: the framework neither creates a second feed nor starts the application's.
   */
  @Test
  void anApplicationsOwnFeedReplacesTheFrameworksAndIsLeftToTheApplication() {
    Map<String, Object> props = sseEnabled();
    props.put(OWN_FEED, "true");

    try (ApplicationContext context = ApplicationContext.run(props)) {
      assertThat(context.getBeansOfType(SseEventFeed.class))
          .as("the framework's feed backs off")
          .singleElement()
          .satisfies(
              feed ->
                  assertThat(feed.isStarted())
                      .as("the framework does not start a feed it did not create")
                      .isFalse());
      assertThat(context.getBean(SseEventFeedLifecycle.class).isRunning()).isFalse();
      assertThat(context.getBean(BackgroundRelayHealthContributor.class).components())
          .noneMatch(component -> "sse-event-feed".equals(component.name()));
    }
  }

  private static Map<String, Object> sseEnabled() {
    Map<String, Object> props = new HashMap<>();
    props.put("spec.name", SPEC);
    props.put("micronaut.security.enabled", "false");
    props.put("streamrune.sse.enabled", "true");
    return props;
  }

  /** The application's own feed, which the application would start and stop. */
  @Factory
  @Requires(property = "spec.name", value = SPEC)
  @Requires(property = OWN_FEED, value = "true")
  static class ApplicationFeedFixture {

    @Singleton
    SseEventFeed applicationFeed(EventStore eventStore, SseEventPublisher publisher) {
      return new SseEventFeed(eventStore, publisher, Duration.ofSeconds(1));
    }
  }

  @Factory
  @Requires(property = "spec.name", value = SPEC)
  static class ApplicationFixture {

    /** The registry the event store reads with: the bus names the events through it. */
    @Singleton
    EventTypeRegistry eventTypeRegistry() {
      return TYPES;
    }

    /** Holds one event of {@code order/o-1} before the application starts. */
    @Singleton
    EventStore eventStore() {
      InMemoryEventStore store = new InMemoryEventStore(TYPES);
      StreamId stream = StreamId.of(ORDER, AggregateId.of("o-1"));
      store.append(
          stream,
          List.of(
              new EventEnvelope(
                  GlobalOffset.of(1),
                  stream,
                  new Version(1),
                  new EventType("Placed"),
                  new OrderEvent.Placed("stored-before-the-start"),
                  new EventMetadata(
                      EventId.of("evt-history"),
                      CommandId.of("cmd-history"),
                      null,
                      CorrelationId.of("corr-history"),
                      null,
                      null,
                      Instant.now()))),
          Version.initial());
      return store;
    }

    @Singleton
    DeciderRegistration<OrderCommand, OrderState, OrderEvent> orderRegistration() {
      return new DeciderRegistration<>(
          ORDER,
          OrderCommand.class,
          command ->
              switch (command) {
                case OrderCommand.Place place -> AggregateId.of(place.orderId());
              },
          new OrderDecider());
    }

    @Singleton
    SseAuthorizer sseAuthorizer() {
      return (caller, streamId) -> {
        AUTHORIZER_ON_VIRTUAL_THREAD.add(Thread.currentThread().isVirtual());
        return true;
      };
    }
  }
}
