package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sun.net.httpserver.HttpServer;
import java.io.EOFException;
import java.io.IOException;
import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.channels.UnresolvedAddressException;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.outbox.OutboxPublisher.FailureKind;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.test.InMemoryOutboxStore;

/** What each cause an exchange of the HTTP client can end with means for the entry. */
class HttpOutboxClientFailureTest {

  private static final URI ENDPOINT = URI.create("http://127.0.0.1:1/hook");

  @Test
  void anExecutorShutDownWhileTheReceiverHasTheRequest_keepsTheClaim() throws Exception {
    var received = new CountDownLatch(1);
    var answer = new CountDownLatch(1);
    var server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        exchange -> {
          received.countDown();
          try {
            answer.await(10, TimeUnit.SECONDS);
          } catch (InterruptedException _) {
            Thread.currentThread().interrupt();
          }
          exchange.sendResponseHeaders(200, -1);
          exchange.close();
        });
    server.start();
    var executor = Executors.newFixedThreadPool(2);
    var client = HttpClient.newBuilder().executor(executor).build();
    var store =
        new InMemoryOutboxStore(
            Clock.systemUTC(), Duration.ofMinutes(4), OutboxOrderingMode.AVAILABILITY_FIRST);
    store.save(entry());
    var relay =
        OutboxPoller.builder()
            .outboxStore(store)
            .publisher(
                HttpOutboxPublisher.of(
                    URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/"), client))
            .build();
    try {
      Thread cycle = Thread.ofVirtual().start(relay::pollCycle);
      assertThat(received.await(10, TimeUnit.SECONDS)).isTrue();
      executor.shutdown();
      answer.countDown();
      assertThat(cycle.join(Duration.ofSeconds(20))).isTrue();

      var held = store.findByStatus(OutboxStatus.IN_PROGRESS, 10);
      assertThat(held).hasSize(1);
      assertThat(held.getFirst().attempts()).isZero();
    } finally {
      answer.countDown();
      server.stop(0);
      executor.shutdownNow();
      client.shutdownNow();
    }
  }

  static Arguments[] causes() {
    return new Arguments[] {
      // The client itself failed: whether the receiver has the request is not known.
      Arguments.of(new RejectedExecutionException("executor is shut down"), FailureKind.IN_FLIGHT),
      Arguments.of(new IllegalStateException("unchecked"), FailureKind.IN_FLIGHT),
      Arguments.of(new CancellationException("cancelled"), FailureKind.IN_FLIGHT),
      Arguments.of(new Exception("checked"), FailureKind.IN_FLIGHT),
      Arguments.of(new StackOverflowError(), FailureKind.IN_FLIGHT),
      Arguments.of(new InterruptedException("a client thread"), FailureKind.IN_FLIGHT),
      // The connection failed after the request may have left.
      Arguments.of(new IOException("connection reset"), FailureKind.IN_FLIGHT),
      Arguments.of(new EOFException(), FailureKind.IN_FLIGHT),
      Arguments.of(new HttpTimeoutException("request timed out"), FailureKind.IN_FLIGHT),
      Arguments.of(new SSLException("bad record"), FailureKind.IN_FLIGHT),
      // The request never left.
      Arguments.of(new HttpConnectTimeoutException("connect"), FailureKind.TRANSPORT),
      Arguments.of(new ConnectException("refused"), FailureKind.TRANSPORT),
      Arguments.of(new UnknownHostException("host"), FailureKind.TRANSPORT),
      Arguments.of(new SSLHandshakeException("certificate"), FailureKind.TRANSPORT),
      Arguments.of(new UnresolvedAddressException(), FailureKind.TRANSPORT),
    };
  }

  @ParameterizedTest
  @MethodSource("causes")
  void theCauseOfAFailedExchangeDecides(Throwable cause, FailureKind expected) {
    assertThat(kindOf(CompletableFuture.failedFuture(cause))).isEqualTo(expected);
  }

  @Test
  void aCancelledExchangeAndAClientThatThrowsAtOnceAreInFlight() {
    var cancelled = new CompletableFuture<HttpResponse<Object>>();
    cancelled.cancel(true);
    assertThat(kindOf(cancelled)).isEqualTo(FailureKind.IN_FLIGHT);

    var client = mock(HttpClient.class);
    when(client.sendAsync(any(), any())).thenThrow(new RejectedExecutionException("full"));
    assertThat(kindOf(client)).isEqualTo(FailureKind.IN_FLIGHT);
  }

  private static FailureKind kindOf(CompletableFuture<HttpResponse<Object>> exchange) {
    var client = mock(HttpClient.class);
    when(client.sendAsync(any(), any())).thenReturn(exchange);
    return kindOf(client);
  }

  private static FailureKind kindOf(HttpClient client) {
    var publisher = HttpOutboxPublisher.of(ENDPOINT, client);
    Exception failure = catchException(() -> publisher.publish(entry()));
    assertThat(failure).isInstanceOf(IOException.class);
    return publisher.classifyFailure(failure);
  }

  private static OutboxEntry entry() {
    return OutboxEntry.pending(OutboxEntryId.of("e-1"), "{}", "Event");
  }
}
