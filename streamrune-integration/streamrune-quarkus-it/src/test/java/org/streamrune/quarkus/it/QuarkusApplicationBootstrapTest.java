package org.streamrune.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.enterprise.inject.spi.CDI;
import jakarta.inject.Inject;
import jakarta.inject.Named;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.streamrune.integration.tck.ForgetResultSample;
import org.streamrune.integration.tck.SubjectExportSample;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * Starts a Quarkus application on streamrune-quarkus with Quarkus REST and an Agroal PostgreSQL
 * datasource, configured through {@code application.properties} and a system property, and uses it.
 *
 * <p>The application starts at all only when SmallRye accepts the projection keys the integration
 * reads by name ({@code streamrune.projections.<name>.enabled}, {@code
 * streamrune.projections.<name>.error-strategy}, {@code
 * streamrune.projections.auto-discovery.enabled}) from a file and a system property, and when the
 * StreamRune request filter, which Quarkus REST creates during static initialization, needs no
 * runtime configuration to be created.
 */
@QuarkusTest
@QuarkusTestResource(PostgresResource.class)
class QuarkusApplicationBootstrapTest {

  @Inject
  @Named("streamRuneMultiProjectionRunner")
  MultiProjectionRunner runner;

  @Inject VirtualThreadCommandBus commandBus;

  @TestHTTPResource("/caller")
  URI caller;

  @TestHTTPResource("/export")
  URI export;

  @TestHTTPResource("/forget/partial")
  URI forgottenInPart;

  @TestHTTPResource("/forget/without-purgers")
  URI forgottenWithoutPurgers;

  /**
   * An application-scoped {@code CommandNames} bean reaches the command bus, and the start-up check
   * of the names, which compares the bean by instance, accepts it.
   */
  @Test
  void anApplicationScopedCommandNamesBeanReachesTheCommandBus() {
    assertThat(commandBus.commandNames()).isPresent();
  }

  @Test
  void theProjectionKeysOfTheFileAndOfASystemPropertyApply() {
    Set<String> running =
        runner.status().keySet().stream().map(name -> name.value()).collect(Collectors.toSet());

    assertThat(running).containsExactlyInAnyOrder("orders", "order-totals");
  }

  @Test
  void theRequestFilterBuildsTheContextWithTheRuntimeIdentityMode() throws Exception {
    HttpResponse<String> response =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(caller)
                    .timeout(Duration.ofSeconds(30))
                    .header("X-Correlation-Id", "bootstrap-correlation")
                    .header("X-User-Id", "gateway-user")
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString());

    assertThat(response.statusCode()).isEqualTo(200);
    // streamrune.security.trust-user-id-header=true, read from the runtime configuration: the
    // trusted-gateway mode takes the user from X-User-Id.
    assertThat(response.body()).isEqualTo("bootstrap-correlation\ngateway-user");
  }

  /**
   * The request identity validator checks the identity source only when the request filter is a
   * bean, which it asks the {@code BeanManager} for by class name; that lookup is invisible to
   * Arc's removal of unused beans, which is on here, as in every Quarkus application. Quarkus REST
   * keeps the filter as a bean, so the validator ran its rule and logged the identity mode it found
   * (trusted gateway, from {@code streamrune.security.trust-user-id-header=true}). Were the filter
   * not found, the rule, which refuses a start whose authorization could never see an identity,
   * would be skipped without a word.
   */
  @Test
  void theIdentityValidatorFindsTheRequestFilterQuarkusRestRegistered() throws Exception {
    String log =
        java.nio.file.Files.readString(
            java.nio.file.Path.of(System.getProperty("quarkus-it.start-log")),
            java.nio.charset.StandardCharsets.UTF_8);

    assertThat(log).contains("Request identity: TRUSTED_GATEWAY");
  }

  /**
   * Written by the JSON mapper quarkus-rest-jackson configures by default: a Jackson 2 mapper on
   * Quarkus 3 and a Jackson 3 mapper on Quarkus 4, each the only mapper bean of the application.
   */
  @Test
  void aResourceReturnsTheSubjectsDataOfASubjectExport() throws Exception {
    boolean quarkus3 = System.getProperty("expected-quarkus-version").startsWith("3.");
    assertThat(hasBean("com.fasterxml.jackson.databind.ObjectMapper")).isEqualTo(quarkus3);
    assertThat(hasBean("tools.jackson.databind.ObjectMapper")).isEqualTo(!quarkus3);

    SubjectExportSample.assertIsTheSubjectsData(get(export));
  }

  /** Written by the JSON mapper quarkus-rest-jackson configures by default. */
  @Test
  void aResourceReturnsTheOutcomeOfAnErasure() throws Exception {
    ForgetResultSample.assertIsPartial(get(forgottenInPart));
    ForgetResultSample.assertIsWithoutPurgers(get(forgottenWithoutPurgers));
  }

  /** Whether the application has a bean of the type; not if the type is not on the class path. */
  private static boolean hasBean(String type) {
    try {
      return CDI.current()
          .select(Class.forName(type, false, Thread.currentThread().getContextClassLoader()))
          .isResolvable();
    } catch (ClassNotFoundException _) {
      return false;
    }
  }

  private static String get(URI uri) throws Exception {
    HttpResponse<String> response =
        HttpClient.newHttpClient()
            .send(
                HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(30)).GET().build(),
                HttpResponse.BodyHandlers.ofString());

    assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    return response.body();
  }
}
