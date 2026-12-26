package org.streamrune.crypto.vault;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathMatching;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import java.net.http.HttpClient;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.InMemoryForgottenSubjectStore;

/** The address, the token and the time limits of the requests the engine sends. */
class VaultCryptoEngineRequestTest {

  private static final SubjectId ALICE = SubjectId.of("alice");
  private static final byte[] CIPHERTEXT = "vault:v1:abc".getBytes(UTF_8);
  private static final String PLAINTEXT_RESPONSE =
      "{\"data\":{\"plaintext\":\""
          + Base64.getEncoder().encodeToString("pii".getBytes(UTF_8))
          + "\"}}";
  private static final String TOKEN_HEADER = "X-Vault-Token";

  private static WireMockServer vault;

  private final InMemoryForgottenSubjectStore tombstones = new InMemoryForgottenSubjectStore();

  @BeforeAll
  static void start() {
    vault = new WireMockServer(WireMockConfiguration.options().dynamicPort());
    vault.start();
  }

  @AfterAll
  static void stop() {
    vault.stop();
  }

  @BeforeEach
  void aVaultThatDecrypts() {
    vault.resetAll();
    vault.stubFor(
        post(urlPathMatching("/v1/transit/decrypt/.*")).willReturn(okJson(PLAINTEXT_RESPONSE)));
  }

  private VaultCryptoEngine.Builder builder() {
    return VaultCryptoEngine.builder()
        .httpClient(HttpClient.newHttpClient())
        .vaultAddress("http://localhost:" + vault.port())
        .token("test-token")
        .maxRetries(0)
        .retryDelay(Duration.ofMillis(1))
        .forgottenSubjectStore(tombstones);
  }

  // ---- time limits ------------------------------------------------------------------------------

  /** The headers arrive at once and the body does not: the caller is not held. */
  @Test
  void aResponseBodyThatStallsEndsWithTheRequestTimeout() {
    vault.stubFor(
        post(urlPathMatching("/v1/transit/decrypt/.*"))
            .willReturn(okJson(PLAINTEXT_RESPONSE).withChunkedDribbleDelay(10, 60_000)));
    var engine = builder().requestTimeout(Duration.ofMillis(300)).build();

    assertTimeoutPreemptively(
        Duration.ofSeconds(20),
        () -> {
          var failure =
              assertThrows(CryptoOperationException.class, () -> engine.decrypt(ALICE, CIPHERTEXT));
          assertEquals(CryptoOperationException.class, failure.getClass(), "retried");
          assertInstanceOf(HttpTimeoutException.class, failure.getCause());
        });
  }

  /** What the evidence is for (a later reinstate) is worth less than the erasure's record. */
  @Test
  void anErasureDoesNotWaitForAVaultThatDoesNotAnswerTheKeyRead() {
    vault.stubFor(
        get(urlPathMatching("/v1/transit/keys/.*"))
            .willReturn(aResponse().withStatus(200).withFixedDelay(60_000)));
    vault.stubFor(any(anyUrl()).atPriority(10).willReturn(aResponse().withStatus(204)));
    var engine = builder().requestTimeout(Duration.ofSeconds(30)).maxRetries(5).build();

    assertTimeoutPreemptively(Duration.ofSeconds(20), () -> engine.deleteKey(ALICE));

    assertTrue(tombstones.isForgotten(ALICE));
  }

  @Test
  void anErasureReadsTheKeyOnce() {
    vault.stubFor(
        get(urlPathMatching("/v1/transit/keys/.*")).willReturn(aResponse().withStatus(500)));
    vault.stubFor(any(anyUrl()).atPriority(10).willReturn(aResponse().withStatus(204)));

    builder().maxRetries(3).build().deleteKey(ALICE);

    vault.verify(1, getRequestedFor(urlPathMatching("/v1/transit/keys/.*")));
    assertTrue(tombstones.isForgotten(ALICE));
  }

  // ---- token ------------------------------------------------------------------------------------

  @Test
  void aRenewedTokenIsUsedByTheNextOperation() {
    var token = new AtomicReference<>("first");
    var engine = builder().tokenSupplier(token::get).build();
    engine.decrypt(ALICE, CIPHERTEXT);

    token.set("second\n"); // as an agent writes it into a file

    engine.decrypt(ALICE, CIPHERTEXT);
    vault.verify(1, postRequestedFor(anyUrl()).withHeader(TOKEN_HEADER, equalTo("first")));
    vault.verify(1, postRequestedFor(anyUrl()).withHeader(TOKEN_HEADER, equalTo("second")));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", " \n", "hvs.secret\nX-Other: 1", "hvs.sécret"})
  void aValueThatIsNoTokenFailsTheOperationWithoutShowingIt(String value) {
    var engine = builder().tokenSupplier(() -> value).build();

    var failure =
        assertThrows(CryptoOperationException.class, () -> engine.decrypt(ALICE, CIPHERTEXT));

    for (Throwable t = failure; t != null; t = t.getCause()) {
      assertFalse(String.valueOf(t.getMessage()).contains("cret"), "the token is in a message");
    }
    vault.verify(0, postRequestedFor(anyUrl()));
  }

  @Test
  void aSupplierThatFailsIsRetriedLikeAVaultThatDoesNotAnswer() {
    var cause = new IllegalStateException("no token file");
    var engine =
        builder()
            .tokenSupplier(
                () -> {
                  throw cause;
                })
            .build();

    var failure =
        assertThrows(CryptoOperationException.class, () -> engine.decrypt(ALICE, CIPHERTEXT));

    assertEquals(CryptoOperationException.class, failure.getClass());
    assertEquals(cause, failure.getCause());
  }

  @Test
  void aBuilderWithoutATokenIsRefused() {
    var withoutToken = builder().token(null);
    assertThrows(IllegalStateException.class, withoutToken::build);
    var withoutSupplier = builder().tokenSupplier(null);
    assertThrows(IllegalStateException.class, withoutSupplier::build);
  }

  // ---- address ----------------------------------------------------------------------------------

  @ParameterizedTest
  @ValueSource(
      strings = {
        "vault:8200",
        "vault.example",
        "ftp://vault:8200",
        "http://",
        "http:///v1",
        "http://user:pa55word@vault:8200",
        "http://vault:8200?x=pa55word",
        "http://vault:8200#x",
        "http://vault host:8200/pa55word"
      })
  void anAddressNoRequestCanBeSentToIsRefusedAtBuild(String address) {
    var builder = builder().vaultAddress(address);

    var failure = assertThrows(IllegalArgumentException.class, builder::build);

    assertFalse(String.valueOf(failure).contains("pa55word"), "credentials are in the message");
    assertEquals(null, failure.getCause());
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", "  "})
  void aMissingAddressIsRefusedAtBuild(String address) {
    var builder = builder().vaultAddress(address);
    assertThrows(IllegalStateException.class, builder::build);
  }

  @Test
  void trailingSlashesOfTheAddressAreIgnored() {
    var engine = builder().vaultAddress("http://localhost:" + vault.port() + "//").build();

    assertArrayEquals("pii".getBytes(UTF_8), engine.decrypt(ALICE, CIPHERTEXT));
  }

  @ParameterizedTest
  @ValueSource(strings = {"https://vault.example:8200", "https://proxy.example/vault/"})
  void anHttpsAddressIsAccepted(String address) {
    var builder = builder().vaultAddress(address);
    assertDoesNotThrow(builder::build);
  }
}
