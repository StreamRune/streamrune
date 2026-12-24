package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.types.StreamId;
import org.streamrune.integration.SseAuthorizer;
import org.streamrune.runtime.SseEventPublisher;

/**
 * An HTTP/2 client that goes away ends its Server-Sent Events stream in an application with the
 * Micrometer extension, whose HTTP server metrics take part in the end of every request. The stream
 * ends because its client left: the keepalive and the timeout of the endpoint are longer than the
 * test waits.
 */
@QuarkusTest
@TestProfile(SseHttp2DisconnectTest.SseWithHttpMetrics.class)
@QuarkusTestResource(PostgresResource.class)
class SseHttp2DisconnectTest {

  private static final Duration ENDS_WITHIN = Duration.ofSeconds(10);

  /** The endpoint and the Micrometer extension, which the other applications run without. */
  public static class SseWithHttpMetrics implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "streamrune.sse.enabled", "true",
          "streamrune.sse.keep-alive-interval", "PT5M",
          "streamrune.sse.timeout", "PT1M",
          "quarkus.micrometer.enabled", "true");
    }
  }

  /** Lets every caller read every stream. */
  @Singleton
  @IfBuildProperty(name = "streamrune.sse.enabled", stringValue = "true")
  static class AllowAll implements SseAuthorizer {
    @Override
    public boolean isAuthorized(StreamRuneContext.RequestContext caller, StreamId streamId) {
      return true;
    }
  }

  @Inject SseEventPublisher publisher;

  @TestHTTPResource("/api/sse/order/o-1")
  URI feed;

  @Test
  void aClosedStreamEnds() throws Exception {
    try (HttpClient client = http2()) {
      InputStream frames = open(client);
      frames.close();

      assertTheStreamEnds();
    }
  }

  @Test
  void theStreamOfAClosedConnectionEnds() throws Exception {
    HttpClient client = http2();
    open(client);
    client.shutdownNow();

    assertTheStreamEnds();
  }

  private static HttpClient http2() {
    return HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).build();
  }

  /** Opens the feed and reads the first byte of its opening frame. */
  private InputStream open(HttpClient client) throws Exception {
    HttpResponse<InputStream> response =
        client.send(
            HttpRequest.newBuilder(feed)
                .header("Accept", "text/event-stream")
                .header("X-User-Id", "alice")
                .build(),
            HttpResponse.BodyHandlers.ofInputStream());
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.version()).isEqualTo(HttpClient.Version.HTTP_2);
    assertThat(response.body().read()).isEqualTo(':');
    assertThat(publisher.hasSubscribers()).as("the stream is open").isTrue();
    return response.body();
  }

  private void assertTheStreamEnds() throws InterruptedException {
    long until = System.nanoTime() + ENDS_WITHIN.toNanos();
    while (publisher.hasSubscribers() && System.nanoTime() < until) {
      Thread.sleep(20);
    }
    assertThat(publisher.hasSubscribers()).as("the stream of a client that left is open").isFalse();
  }
}
