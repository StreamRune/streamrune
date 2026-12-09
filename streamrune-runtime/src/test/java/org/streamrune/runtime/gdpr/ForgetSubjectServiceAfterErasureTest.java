package org.streamrune.runtime.gdpr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.gdpr.SubjectDataPurger;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.UserId;
import org.streamrune.runtime.CachingQueryBus;

/**
 * {@link CryptoEngine#afterErasure}: called once per forget, after the purgers and the query-cache
 * eviction, never when {@code deleteKey} failed; whatever it throws is logged by type and does not
 * change the result, an {@link Error} excepted, which is held like every post-shred Error.
 */
class ForgetSubjectServiceAfterErasureTest {

  private static final SubjectId SUBJECT = SubjectId.of("alice@example.com");

  private final CryptoEngine crypto = mock(CryptoEngine.class);
  private final SubjectDataPurger purger = mock(SubjectDataPurger.class);
  private final CachingQueryBus cache = mock(CachingQueryBus.class);
  private ListAppender<ILoggingEvent> logged;

  @BeforeEach
  void attachLog() {
    when(purger.name()).thenReturn("customers");
    logged = new ListAppender<>();
    logged.start();
    ((ch.qos.logback.classic.Logger) GdprAuditWriter.logger()).addAppender(logged);
  }

  @AfterEach
  void detachLog() {
    ((ch.qos.logback.classic.Logger) GdprAuditWriter.logger()).detachAppender(logged);
  }

  private ForgetSubjectService service() {
    return ForgetSubjectService.builder()
        .withoutSnapshotPurge()
        .cryptoEngine(crypto)
        .purgers(List.of(purger))
        .queryCache(cache)
        .build();
  }

  @Test
  void theEnginesCleanUpRunsLastAfterThePurgersAndTheEviction() {
    ForgetResult result = service().forget(SUBJECT, UserId.of("dpo"));

    InOrder order = inOrder(crypto, purger, cache);
    order.verify(crypto).deleteKey(SUBJECT);
    order.verify(purger).purge(SUBJECT);
    order.verify(cache).evictAll();
    order.verify(crypto).afterErasure(SUBJECT);
    assertTrue(result.fullyErased());
  }

  @Test
  void aFailedDeleteKeyRunsNoCleanUp() {
    doThrow(new IllegalStateException("down")).when(crypto).deleteKey(any());

    assertThrows(IllegalStateException.class, () -> service().forget(SUBJECT, UserId.of("dpo")));

    verify(crypto, never()).afterErasure(any());
  }

  @Test
  void aCleanUpThatThrowsIsLoggedByTypeAndChangesNothing() {
    doThrow(new IllegalStateException("file of alice@example.com is busy"))
        .when(crypto)
        .afterErasure(SUBJECT);

    ForgetResult result = service().forget(SUBJECT, UserId.of("dpo"));

    assertTrue(result.fullyErased());
    List<String> warnings =
        logged.list.stream()
            .filter(e -> e.getLevel() == Level.WARN)
            .map(ILoggingEvent::getFormattedMessage)
            .toList();
    assertEquals(
        List.of(
            "GDPR forget for subject-hash="
                + SUBJECT.redacted()
                + ": the crypto engine's clean-up after the erasure failed (the erasure stands;"
                + " its next call retries the clean-up): java.lang.IllegalStateException"),
        warnings);
  }

  @Test
  void anErrorFromTheCleanUpIsThrownAfterEverythingRan() {
    AssertionError error = new AssertionError("linkage");
    doThrow(error).when(crypto).afterErasure(SUBJECT);

    AssertionError thrown =
        assertThrows(AssertionError.class, () -> service().forget(SUBJECT, UserId.of("dpo")));

    assertSame(error, thrown);
    verify(purger).purge(SUBJECT);
    verify(cache).evictAll();
  }
}
