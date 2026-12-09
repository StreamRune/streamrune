package org.streamrune.runtime.gdpr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.sql.SQLException;
import java.time.format.DateTimeParseException;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.audit.AuditStore;
import org.streamrune.core.gdpr.SubjectDataCollector;
import org.streamrune.core.gdpr.SubjectDataPurger;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.UserId;
import org.streamrune.runtime.CachingQueryBus;
import org.streamrune.test.InMemoryCryptoEngine;

/**
 * What a failure the GDPR services record says about itself in the audit row and the WARN line: its
 * exception type and, when a {@link SQLException} caused it, that exception's type and SQLState,
 * never its message. A purger, a collector or a query cache works on the subject's data, and the
 * message of its failure can quote it: a JDBC driver puts the key a foreign key still references
 * into the message of the refused {@code DELETE}. The audit log keeps every row for good and the
 * log is outside every erasure, so neither may carry the text. The caller still gets the message,
 * through {@link ForgetResult.PurgeOutcome#detail()} and the cause of {@link GdprExportException}.
 */
class GdprFailureTextTest {

  private static final SubjectId SUBJECT = SubjectId.of("alice@example.com");

  /** What pgjdbc reports when a foreign key still references the purged row. */
  private static final String DRIVER_DETAIL =
      "ERROR: update or delete on table \"customer_view\" violates foreign key constraint"
          + " \"order_view_customer_id_fkey\" on table \"order_view\"\n  Detail: Key"
          + " (customer_id)=(alice@example.com) is still referenced from table \"order_view\".";

  private final AuditStore audit = mock(AuditStore.class);
  private ListAppender<ILoggingEvent> logged;

  @BeforeEach
  void attachLog() {
    logged = new ListAppender<>();
    logged.start();
    ((ch.qos.logback.classic.Logger) GdprAuditWriter.logger()).addAppender(logged);
  }

  @AfterEach
  void detachLog() {
    ((ch.qos.logback.classic.Logger) GdprAuditWriter.logger()).detachAppender(logged);
  }

  @Test
  void aFailedPurgeRecordsTheTypesAndTheSqlStateNotTheDriversMessage() {
    SQLException driver = new SQLException(DRIVER_DETAIL, "23503");
    SubjectDataPurger customers =
        purger(
            "customer-view",
            new IllegalStateException("customer_view purge failed: " + DRIVER_DETAIL, driver));
    var service =
        ForgetSubjectService.builder()
            .withoutSnapshotPurge()
            .cryptoEngine(new InMemoryCryptoEngine())
            .auditStore(audit)
            .purgers(List.of(customers))
            .build();

    ForgetResult result = service.forget(SUBJECT, UserId.of("dpo"));

    assertEquals(
        List.of(
            "purge of read model 'customer-view' failed: java.lang.IllegalStateException caused"
                + " by java.sql.SQLException (SQLState 23503)"),
        failureRows());
    assertNoSubjectText();
    assertTrue(
        result.purgeOutcomes().getFirst().detail().contains("alice@example.com"),
        "the caller gets the failure's message, and decides what to do with it");
  }

  @Test
  void aFailedQueryCacheEvictionRecordsItsTypeOnly() {
    CachingQueryBus bus = mock(CachingQueryBus.class);
    doThrow(new IllegalStateException("cached answer of alice@example.com is locked"))
        .when(bus)
        .evictAll();
    var service =
        ForgetSubjectService.builder()
            .withoutSnapshotPurge()
            .cryptoEngine(new InMemoryCryptoEngine())
            .auditStore(audit)
            .queryCache(bus)
            .build();

    service.forget(SUBJECT, UserId.of("dpo"));

    assertEquals(
        List.of("query-cache eviction failed: java.lang.IllegalStateException"), failureRows());
    assertNoSubjectText();
  }

  /** A collector's parse failure quotes the subject's own data, here a date of birth. */
  @Test
  void aFailedCollectorRecordsItsTypeOnly() {
    SubjectDataCollector profile =
        new SubjectDataCollector() {
          @Override
          public String name() {
            return "profile";
          }

          @Override
          public Object collect(SubjectId subjectId) {
            throw new DateTimeParseException(
                "Text '1985-13-01' could not be parsed for alice@example.com", "1985-13-01", 5);
          }
        };
    var service =
        ExportSubjectDataService.builder().collectors(List.of(profile)).auditStore(audit).build();

    var thrown =
        assertThrows(GdprExportException.class, () -> service.export(SUBJECT, UserId.of("dpo")));

    assertEquals(
        List.of("collector profile failed: java.time.format.DateTimeParseException"),
        failureRows());
    assertNoSubjectText(false);
    assertTrue(thrown.getCause().getMessage().contains("1985-13-01"), "the caller gets the cause");
  }

  @Test
  void aSqlExceptionWithoutASqlStateIsNamedByItsTypeAlone() {
    assertEquals(
        "java.sql.SQLException", GdprFailures.describe(new SQLException("no state, quoted id")));
    assertEquals(
        "java.lang.RuntimeException caused by java.sql.SQLException",
        GdprFailures.describe(new RuntimeException("x", new SQLException("y"))));
    assertEquals(
        "java.sql.SQLException (SQLState 40001)",
        GdprFailures.describe(new SQLException("quoted id", "40001")));
  }

  private static SubjectDataPurger purger(String name, RuntimeException failure) {
    return new SubjectDataPurger() {
      @Override
      public String name() {
        return name;
      }

      @Override
      public void purge(SubjectId subjectId) {
        throw failure;
      }
    };
  }

  private List<String> failureRows() {
    var captor = ArgumentCaptor.forClass(AuditEntry.class);
    verify(audit, atLeast(1)).save(captor.capture());
    return captor.getAllValues().stream()
        .filter(e -> e.outcome() == AuditOutcome.FAILURE)
        .map(AuditEntry::errorMessage)
        .toList();
  }

  /** No audit row and no WARN line carries the subject's raw id or data. */
  private void assertNoSubjectText() {
    assertNoSubjectText(true);
  }

  private void assertNoSubjectText(boolean warned) {
    var captor = ArgumentCaptor.forClass(AuditEntry.class);
    verify(audit, atLeast(1)).save(captor.capture());
    for (AuditEntry entry : captor.getAllValues()) {
      String row = entry.aggregateId() + " " + entry.userId() + " " + entry.errorMessage();
      assertFalse(row.contains("alice@example.com"), row);
      assertFalse(row.contains("1985-13-01"), row);
    }
    List<String> warnings =
        logged.list.stream()
            .filter(e -> e.getLevel() == Level.WARN)
            .map(ILoggingEvent::getFormattedMessage)
            .toList();
    assertEquals(warned, !warnings.isEmpty(), "whether the service logs the failure");
    for (String warning : warnings) {
      assertFalse(warning.contains("alice@example.com"), warning);
      assertFalse(warning.contains("1985-13-01"), warning);
    }
  }
}
