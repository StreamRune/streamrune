package org.streamrune.crypto.vault;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.streamrune.core.crypto.CryptoMappingException;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.crypto.SubjectForgottenException;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.ForgottenSubjectStore;

/**
 * The engine reports a failure of its tombstone store by the crypto rule, whatever store the
 * application supplied: a {@link CryptoOperationException} of the store passes unchanged, anything
 * else (a {@link KeyNotFoundException} or a {@link SubjectForgottenException} of the store
 * included) becomes a bare {@link CryptoOperationException} with the store's failure as its cause
 * and no raw subject id in its message, so the callers read it as an outage a retry may heal.
 */
class VaultCryptoEngineTombstoneStoreFailureTest {

  private static final SubjectId SUBJECT = SubjectId.of("alice@example.com");
  private static final byte[] PLAINTEXT = "secret".getBytes(StandardCharsets.UTF_8);

  private HttpClient httpClient;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void vaultAnswers() throws Exception {
    httpClient = mock(HttpClient.class);
    HttpResponse<String> keyRead = mock(HttpResponse.class);
    when(keyRead.statusCode()).thenReturn(200);
    when(keyRead.body())
        .thenReturn("{\"data\":{\"keys\":{\"1\":1000000000},\"ciphertext\":\"x\"}}");
    when(keyRead.headers())
        .thenReturn(
            HttpHeaders.of(
                Map.of(
                    "Date",
                    List.of(
                        DateTimeFormatter.RFC_1123_DATE_TIME.format(
                            Instant.now().atZone(ZoneOffset.UTC)))),
                (a, b) -> true));
    when(httpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(keyRead);
  }

  private VaultCryptoEngine engineOver(ForgottenSubjectStore store) {
    return VaultCryptoEngine.builder()
        .httpClient(httpClient)
        .vaultAddress("http://localhost:8200")
        .token("test-token")
        .engineMount("transit")
        .retryDelay(Duration.ofMillis(1))
        .forgottenSubjectStore(store)
        .build();
  }

  @Test
  void anUncheckedFailureOfTheStoreIsABareCryptoOperationExceptionInEveryOperation() {
    var failure = new IllegalStateException("tombstone pool closed");
    VaultCryptoEngine engine = engineOver(new FailingStore(() -> failure, false));

    assertWrapped(failure, "encrypt", () -> engine.encrypt(SUBJECT, PLAINTEXT));
    assertWrapped(failure, "decrypt", () -> engine.decrypt(SUBJECT, "vault:v1:AAAA".getBytes()));
    assertWrapped(failure, "deleteKey", () -> engine.deleteKey(SUBJECT));
    assertWrapped(failure, "reinstate", () -> engine.reinstate(SUBJECT));
    assertWrapped(failure, "isKeyAvailable", () -> engine.isKeyAvailable(SUBJECT));
  }

  @Test
  void aStoreThatFailsAfterReportingTheSubjectForgottenFailsTheReinstateBare() {
    var failure = new IllegalArgumentException("a store that refuses its own evidence read");
    VaultCryptoEngine engine = engineOver(new FailingStore(() -> failure, true));

    assertWrapped(failure, "reinstate (evidence)", () -> engine.reinstate(SUBJECT));
  }

  @Test
  void aCryptoOperationExceptionOfTheStorePassesUnchanged() {
    for (CryptoOperationException own :
        new CryptoOperationException[] {
          new CryptoOperationException("the store's own outage"),
          new CryptoMappingException("the store's own mapping verdict")
        }) {
      VaultCryptoEngine engine = engineOver(new FailingStore(() -> own, false));
      assertSame(own, assertThrows(RuntimeException.class, () -> engine.deleteKey(SUBJECT)));
      assertSame(own, assertThrows(RuntimeException.class, () -> engine.isKeyAvailable(SUBJECT)));
    }
  }

  /**
   * A tombstone store answers whether a subject is forgotten; it has no key verdict to give. A
   * {@link KeyNotFoundException} or a {@code SubjectForgottenException} it throws is a failure of
   * the store, never the engine's verdict on the subject: {@code decrypt} must not read it as an
   * erasure.
   */
  @Test
  void aKeyVerdictOfTheStoreIsAFailureOfTheStoreNotTheEnginesVerdict() {
    for (RuntimeException verdict :
        new RuntimeException[] {
          new KeyNotFoundException("the store's backend missed"),
          new SubjectForgottenException("the store's own refusal")
        }) {
      VaultCryptoEngine engine = engineOver(new FailingStore(() -> verdict, false));
      assertWrapped(verdict, "decrypt", () -> engine.decrypt(SUBJECT, "vault:v1:AAAA".getBytes()));
      assertWrapped(verdict, "deleteKey", () -> engine.deleteKey(SUBJECT));
    }
  }

  private static void assertWrapped(RuntimeException failure, String operation, Executable call) {
    CryptoOperationException thrown = assertThrows(CryptoOperationException.class, call, operation);
    assertEquals(CryptoOperationException.class, thrown.getClass(), operation + ": the bare type");
    assertSame(failure, thrown.getCause(), operation + ": the store's failure is the cause");
    assertFalse(
        thrown.getMessage().contains(SUBJECT.value()),
        operation + ": no raw subject id in " + thrown.getMessage());
  }

  /**
   * A tombstone store whose every call fails, except {@code isForgotten} when {@code forgotten}:
   * that one reports the subject forgotten.
   */
  private static final class FailingStore implements ForgottenSubjectStore {

    private final Supplier<RuntimeException> failure;
    private final boolean forgotten;

    FailingStore(Supplier<RuntimeException> failure, boolean forgotten) {
      this.failure = failure;
      this.forgotten = forgotten;
    }

    @Override
    public boolean isForgotten(SubjectId subjectId) {
      if (forgotten) {
        return true;
      }
      throw failure.get();
    }

    @Override
    public void forget(SubjectId subjectId) {
      throw failure.get();
    }

    @Override
    public void forget(SubjectId subjectId, Instant keyCreatedAt) {
      throw failure.get();
    }

    @Override
    public Optional<Instant> keyCreatedAt(SubjectId subjectId) {
      throw failure.get();
    }

    @Override
    public Optional<Instant> forgottenAt(SubjectId subjectId) {
      throw failure.get();
    }

    @Override
    public void reinstate(SubjectId subjectId) {
      throw failure.get();
    }
  }
}
