package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;
import org.streamrune.test.InMemoryOutboxStore;

/**
 * A receiver that answers with the response headers and then stops sending the body: the attempt
 * ends within the publisher's in-flight horizon, and the relay goes on to the next entry.
 */
class HttpOutboxStalledReceiverTest {

  private static final Duration DEADLINE = Duration.ofSeconds(1);
  private static final Duration MARGIN = Duration.ofSeconds(5);

  private final AtomicInteger requests = new AtomicInteger();
  private final List<Socket> connections = new CopyOnWriteArrayList<>();
  private ServerSocket server;

  @BeforeEach
  void startReceiver() throws IOException {
    server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    Thread.ofVirtual()
        .start(
            () -> {
              while (!server.isClosed()) {
                try {
                  Socket connection = server.accept();
                  connections.add(connection);
                  Thread.ofVirtual().start(() -> answer(connection));
                } catch (IOException _) {
                  return;
                }
              }
            });
  }

  @AfterEach
  void stopReceiver() throws IOException {
    server.close();
    for (Socket connection : connections) {
      connection.close();
    }
  }

  /** The first request gets three of the ten bytes its answer announces; the others all of it. */
  private void answer(Socket connection) {
    try {
      var in = connection.getInputStream();
      var head = new StringBuilder();
      while (head.indexOf("\r\n\r\n") < 0) {
        head.append((char) in.read());
      }
      in.readNBytes(2); // the payload, {}
      String body = requests.incrementAndGet() == 1 ? "abc" : "0123456789";
      var out = connection.getOutputStream();
      out.write(
          ("HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\n" + body)
              .getBytes(StandardCharsets.US_ASCII));
      out.flush();
    } catch (IOException _) {
      // The client gave the exchange up.
    }
  }

  private URI endpoint() {
    return URI.create("http://127.0.0.1:" + server.getLocalPort() + "/hook");
  }

  @Test
  void thePublishEndsWithinTheHorizon() throws Exception {
    var publisher = HttpOutboxPublisher.of(endpoint(), DEADLINE);
    Thread publish =
        Thread.ofVirtual()
            .start(
                () -> {
                  try {
                    publisher.publish(entry("e-1"));
                  } catch (Exception _) {
                    // Whether it counts as delivered is not the point here: it has to end.
                  }
                });

    boolean ended = publish.join(publisher.inFlightHorizon().plus(MARGIN));

    assertThat(ended).as("publish returned within the horizon plus %s", MARGIN).isTrue();
  }

  @Test
  void theRelayDeliversTheNextEntry() {
    var store = new InMemoryOutboxStore();
    var publisher = HttpOutboxPublisher.of(endpoint(), DEADLINE);
    var relay =
        OutboxPoller.builder()
            .outboxStore(store)
            .publisher(publisher)
            .batchSize(1)
            .pollInterval(Duration.ofMillis(50))
            .build();
    store.save(entry("e-1"));
    relay.start();
    try {
      await().atMost(Duration.ofSeconds(5)).until(() -> requests.get() == 1);
      store.save(entry("e-2"));

      await()
          .alias("a second request reaches the receiver")
          .atMost(publisher.inFlightHorizon().plus(MARGIN))
          .until(() -> requests.get() >= 2);
    } finally {
      relay.close();
    }
  }

  private static OutboxEntry entry(String id) {
    return OutboxEntry.pending(
        OutboxEntryId.of(id),
        "{}",
        "Event",
        StreamId.of(AggregateType.of("order"), AggregateId.of(id)));
  }
}
