package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.databind.ObjectMapper;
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
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.context.LifecycleAutoConfiguration;
import org.springframework.boot.autoconfigure.context.PropertyPlaceholderAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.http.converter.autoconfigure.HttpMessageConvertersAutoConfiguration;
import org.springframework.boot.jackson.autoconfigure.JacksonAutoConfiguration;
import org.springframework.boot.tomcat.autoconfigure.servlet.TomcatServletWebServerAutoConfiguration;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.boot.web.server.context.WebServerInitializedEvent;
import org.springframework.boot.webmvc.autoconfigure.DispatcherServletAutoConfiguration;
import org.springframework.boot.webmvc.autoconfigure.WebMvcAutoConfiguration;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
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
import org.streamrune.core.audit.AuditStore;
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
import org.streamrune.runtime.DeciderRegistration;
import org.streamrune.runtime.SseEventFeed;
import org.streamrune.runtime.SseEventPublisher;
import org.streamrune.test.InMemoryEventStore;

/**
 * With {@code streamrune.sse.enabled=true} the Server-Sent Events endpoint is fed by the
 * integration: a command executed through the bus reaches a connected client of the event's stream
 * with no application code publishing it.
 *
 * <p>Boots a real embedded Tomcat with the auto-configuration, connects a real HTTP client to
 * {@code /api/sse/order/o-1}, and executes commands through the {@link CommandBus} bean.
 */
class SseLiveFeedTest {

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder()
          .registerEvent(OrderEvent.Placed.class)
          .registerState("OrderState", OrderState.class)
          .build();

  private static final AggregateType ORDER = AggregateType.of("order");
  private static final ObjectMapper JSON = new ObjectMapper();

  /** How soon a client sees the stream open: far below the keepalive interval of the test. */
  private static final Duration OPENS_WITHIN = Duration.ofSeconds(5);

  sealed interface OrderCommand extends Command permits OrderCommand.Place {
    record Place(String orderId, String note) implements OrderCommand {}
  }

  record OrderState() implements AggregateState {}

  sealed interface OrderEvent extends DomainEvent permits OrderEvent.Placed {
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

  @Test
  void aCommandExecutedThroughTheBusReachesTheClientOfItsStreamAndNoOtherStreamsEventDoes()
      throws Exception {
    ConfigurableApplicationContext context =
        new SpringApplicationBuilder(SseApplication.class)
            .web(WebApplicationType.SERVLET)
            .registerShutdownHook(false)
            .properties(
                "server.port=0",
                "streamrune.sse.enabled=true",
                "streamrune.sse.polling-interval=50ms",
                "streamrune.sse.keep-alive-interval=100ms")
            .run();
    HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    boolean closed = false;
    try {
      int port = ((WebServerApplicationContext) context).getWebServer().getPort();
      HttpResponse<InputStream> response =
          client.send(
              HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/sse/order/o-1"))
                  .header("Accept", "text/event-stream")
                  .build(),
              HttpResponse.BodyHandlers.ofInputStream());
      assertThat(response.statusCode()).isEqualTo(200);
      List<String> dataLines = new CopyOnWriteArrayList<>();
      CompletableFuture<Ending> ending = new CompletableFuture<>();
      Thread.ofVirtual().start(() -> ending.complete(collectDataLines(response.body(), dataLines)));
      await()
          .atMost(Duration.ofSeconds(5))
          .until(() -> context.getBean(SseController.class).activeCountForTest() == 1);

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
      // The data field is the event as a JSON object, written by Spring's JSON message converter.
      assertThat(JSON.readTree(dataLines.getFirst().substring("data:".length())))
          .isEqualTo(JSON.readTree("{\"note\":\"placed-on-o-1\"}"));

      SseEventFeed feed = context.getBean(SseEventFeed.class);
      assertThat(feed.isRunning()).as("the feed runs while the application does").isTrue();
      context.close();
      closed = true;
      assertThat(feed.isRunning()).as("the feed stops with the application").isFalse();
      assertThat(ending.get(5, TimeUnit.SECONDS))
          .as("the server completed the client's stream; it did not cut the connection")
          .isEqualTo(Ending.COMPLETED);
    } finally {
      if (!closed) {
        context.close();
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
    ConfigurableApplicationContext context =
        new SpringApplicationBuilder(SseApplication.class)
            .web(WebApplicationType.SERVLET)
            .registerShutdownHook(false)
            .properties(
                "server.port=0",
                "streamrune.sse.enabled=true",
                "streamrune.sse.polling-interval=50ms",
                // The periodic keepalive is far beyond every bound below: it is not what opens the
                // stream.
                "streamrune.sse.keep-alive-interval=30s")
            .run();
    HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    try (context) {
      int port = ((WebServerApplicationContext) context).getWebServer().getPort();
      HttpResponse<InputStream> response =
          client.send(
              HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/sse/order/o-1"))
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
      context.getBean(CommandBus.class).execute(new OrderCommand.Place("o-1", "placed-after-it"));

      await()
          .atMost(Duration.ofSeconds(10))
          .until(
              () ->
                  frames.stream()
                      .flatMap(List::stream)
                      .anyMatch(line -> line.contains("placed-after-it")));
    } finally {
      client.shutdownNow();
    }
  }

  /**
   * An event the publisher delivers while the client is being registered is not lost and does not
   * overtake a later one: the emitter holds it ahead of the opening frame, and Spring MVC writes
   * both, in that order, when it takes the emitter over.
   */
  @Test
  void anEventDeliveredWhileTheClientIsBeingRegisteredIsWrittenAheadOfTheOpeningFrame()
      throws Exception {
    ConfigurableApplicationContext context =
        new SpringApplicationBuilder(EarlyEventApplication.class)
            .web(WebApplicationType.SERVLET)
            .registerShutdownHook(false)
            .properties(
                "server.port=0",
                "streamrune.sse.enabled=true",
                "streamrune.sse.polling-interval=50ms",
                "streamrune.sse.keep-alive-interval=30s")
            .run();
    HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    try (context) {
      int port = ((WebServerApplicationContext) context).getWebServer().getPort();
      HttpResponse<InputStream> response =
          client.send(
              HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/sse/order/o-1"))
                  .header("Accept", "text/event-stream")
                  .timeout(OPENS_WITHIN)
                  .build(),
              HttpResponse.BodyHandlers.ofInputStream());
      assertThat(response.statusCode()).isEqualTo(200);
      List<List<String>> frames = new CopyOnWriteArrayList<>();
      Thread.ofVirtual().start(() -> collectFrames(response.body(), frames));

      await().atMost(OPENS_WITHIN).until(() -> frames.size() >= 2);
      assertThat(frames.getFirst())
          .as("the event delivered during the registration is the first frame")
          .anyMatch(line -> line.contains("delivered-during-the-registration"));
      assertThat(frames.get(1)).as("the opening comment follows it").containsExactly(": keepalive");

      context.getBean(CommandBus.class).execute(new OrderCommand.Place("o-1", "placed-after-it"));
      await()
          .atMost(Duration.ofSeconds(10))
          .until(
              () ->
                  frames.stream()
                      .flatMap(List::stream)
                      .anyMatch(line -> line.contains("placed-after-it")));
    } finally {
      client.shutdownNow();
    }
  }

  /**
   * The feed is running before the web server accepts its first request, so no client can be
   * subscribed to a stream nothing feeds yet. The feed and Spring Boot's web server start in the
   * same lifecycle phase; this pins the order within it.
   */
  @Test
  void theFeedIsRunningWhenTheWebServerStartsToAcceptRequests() {
    List<Boolean> feedRunningWhenTheWebServerStarted = new CopyOnWriteArrayList<>();
    ApplicationListener<ApplicationEvent> atWebServerStart =
        event -> {
          if (event instanceof WebServerInitializedEvent started) {
            feedRunningWhenTheWebServerStarted.add(
                started.getApplicationContext().getBean(SseEventFeed.class).isRunning());
          }
        };
    try (var _ =
        new SpringApplicationBuilder(SseApplication.class)
            .web(WebApplicationType.SERVLET)
            .registerShutdownHook(false)
            .listeners(atWebServerStart)
            .properties("server.port=0", "streamrune.sse.enabled=true")
            .run()) {
      assertThat(feedRunningWhenTheWebServerStarted)
          .as("the state of the feed at the moment the web server was started")
          .containsExactly(true);
    }
  }

  /** How a response body ended: completed by the server, or cut with the connection. */
  enum Ending {
    COMPLETED,
    CUT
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
   * Reads the stream's data lines until the body ends, and reports how it ended. A completed
   * chunked response ends with its terminating chunk and reads as end of stream; a connection cut
   * before that chunk fails the read.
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

  /**
   * {@link SseApplication} with a publisher that hands every new subscriber one event before its
   * registration returns: what a publish racing the registration looks like to the endpoint.
   */
  @Configuration(proxyBeanMethods = false)
  @Import(SseApplication.class)
  static class EarlyEventApplication {

    @Bean
    SseEventPublisher sseEventPublisher() {
      return new SseEventPublisher() {
        @Override
        public void subscribe(
            StreamId streamId, SseSubscriber subscriber, Consumer<Throwable> onDisconnect) {
          super.subscribe(streamId, subscriber, onDisconnect);
          subscriber.send(
              new EventEnvelope(
                  GlobalOffset.of(1_000),
                  streamId,
                  new Version(1),
                  new EventType("Placed"),
                  new OrderEvent.Placed("delivered-during-the-registration"),
                  new EventMetadata(
                      EventId.of("evt-early"),
                      CommandId.of("cmd-early"),
                      null,
                      CorrelationId.of("corr-early"),
                      null,
                      null,
                      Instant.now())));
        }
      };
    }
  }

  /** The servlet web stack plus the StreamRune auto-configuration, on an in-memory event store. */
  @Configuration(proxyBeanMethods = false)
  @ImportAutoConfiguration({
    PropertyPlaceholderAutoConfiguration.class,
    LifecycleAutoConfiguration.class,
    TomcatServletWebServerAutoConfiguration.class,
    DispatcherServletAutoConfiguration.class,
    WebMvcAutoConfiguration.class,
    HttpMessageConvertersAutoConfiguration.class,
    JacksonAutoConfiguration.class,
    StreamRuneAutoConfiguration.class
  })
  static class SseApplication {

    @Bean
    DataSource dataSource() {
      return mock(DataSource.class, org.mockito.Answers.RETURNS_DEEP_STUBS);
    }

    @Bean
    AuditStore auditStore() {
      return mock(AuditStore.class);
    }

    /** The registry the event store reads with: the bus names the events through it. */
    @Bean
    EventTypeRegistry eventTypeRegistry() {
      return TYPES;
    }

    /** Holds one event of {@code order/o-1} before the application starts. */
    @Bean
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

    @Bean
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

    @Bean
    SseAuthorizer sseAuthorizer() {
      return (caller, streamId) -> true;
    }
  }
}
