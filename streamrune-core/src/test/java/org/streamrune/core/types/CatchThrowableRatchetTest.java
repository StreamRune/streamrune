package org.streamrune.core.types;

import static java.util.Map.entry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Pins, per production source file, how many {@code catch} clauses name {@code Throwable} or {@code
 * Error}. The build fails when a file gains such a clause, when a file that had none gains one, and
 * when a file loses one without lowering its pin here.
 *
 * <p>Why a pin and not a ban: the framework catches {@code Throwable} on purpose at a known set of
 * boundaries — the top of a worker or listener thread, which must report the failure before the
 * thread dies; tracing and interceptor wrappers that record the failure on a span and rethrow it
 * unchanged; cleanup that releases a lock, a connection or a lease and rethrows; and the test
 * contracts, which assert that a store's failure surfaces. Each of those sites was reviewed when it
 * was written. A new one is a new boundary decision, so it has to show up in a diff of this file,
 * where a reviewer sees it, instead of slipping in silently. Lowering a pin is the ratchet working:
 * a removed site must lower its count, so the slack cannot be spent later by an unreviewed catch.
 *
 * <p>The scan reuses {@link LogSinkPolicyRatchetTest#productionSources()}, so it covers exactly the
 * tree that ratchet covers, with the same Gradle input declaration. Comments and string literals
 * are blanked first ({@link LoggingFacadeRatchetTest#blankCommentsAndLiterals(String)}), so prose
 * that mentions a {@code catch} does not count. A multi-catch counts once when any of its
 * alternatives is {@code Throwable} or {@code Error}; a subtype such as {@code AssertionError} or
 * {@code VirtualMachineError} is a deliberate, narrower choice and does not count.
 */
class CatchThrowableRatchetTest {

  /**
   * Repository-relative path, mapped to the number of {@code Throwable} / {@code Error} catches.
   */
  private static final Map<String, Integer> PINNED =
      Map.ofEntries(
          entry("streamrune-core/src/main/java/org/streamrune/core/CommandInterceptor.java", 6),
          entry(
              "streamrune-crypto/streamrune-crypto-api/src/main/java/org/streamrune/crypto/CachedCryptoEngine.java",
              7),
          entry(
              "streamrune-crypto/streamrune-crypto-api/src/main/java/org/streamrune/crypto/CryptoMetricsGuard.java",
              2),
          entry(
              "streamrune-crypto/streamrune-postgres-crypto/src/main/java/org/streamrune/crypto/postgres/PostgresCryptoForgetSignal.java",
              2),
          entry(
              "streamrune-crypto/streamrune-postgres-crypto/src/main/java/org/streamrune/crypto/postgres/PostgresCryptoTransactions.java",
              2),
          entry(
              "streamrune-crypto/streamrune-sqlite-crypto/src/main/java/org/streamrune/crypto/sqlite/InProcessCryptoForgetSignal.java",
              3),
          entry(
              "streamrune-integration/streamrune-micronaut/src/main/java/org/streamrune/micronaut/SseController.java",
              3),
          entry(
              "streamrune-integration/streamrune-quarkus/src/main/java/org/streamrune/quarkus/DownstreamFailureGuard.java",
              1),
          entry(
              "streamrune-integration/streamrune-quarkus/src/main/java/org/streamrune/quarkus/SseController.java",
              5),
          entry(
              "streamrune-integration/streamrune-spring/src/main/java/org/streamrune/spring/SseController.java",
              3),
          entry("streamrune-postgres/src/main/java/org/streamrune/postgres/AppendBatcher.java", 2),
          entry(
              "streamrune-postgres/src/main/java/org/streamrune/postgres/LeaseBasedLeadership.java",
              2),
          entry(
              "streamrune-postgres/src/main/java/org/streamrune/postgres/PgAdvisoryLocker.java", 7),
          entry(
              "streamrune-postgres/src/main/java/org/streamrune/postgres/PostgresNotificationSubscription.java",
              1),
          entry(
              "streamrune-postgres/src/main/java/org/streamrune/postgres/PostgresTransactions.java",
              2),
          entry("streamrune-runtime/src/main/java/org/streamrune/runtime/BackgroundLoop.java", 1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/ContinuousProjectionRunner.java",
              1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/DeadLetterRetryRunner.java",
              1),
          entry("streamrune-runtime/src/main/java/org/streamrune/runtime/GuardedMetrics.java", 5),
          entry("streamrune-runtime/src/main/java/org/streamrune/runtime/GuardedTracing.java", 20),
          entry("streamrune-runtime/src/main/java/org/streamrune/runtime/HealthReads.java", 1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/HealthTrackingEventListener.java",
              1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/KeyedPageExecutor.java", 6),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/LocalStripedLocker.java", 4),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/MultiProjectionRunner.java",
              1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/OpenTelemetryTracing.java",
              5),
          entry("streamrune-runtime/src/main/java/org/streamrune/runtime/OutboxPoller.java", 1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/PollingEventSubscription.java",
              1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/ProjectionConsumer.java", 1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/ResilientPollLoop.java", 1),
          entry("streamrune-runtime/src/main/java/org/streamrune/runtime/SagaRunner.java", 5),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/SagaTimeoutRunner.java", 3),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/ScheduledProjectionRunner.java",
              1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/SseEventPublisher.java", 1),
          entry("streamrune-runtime/src/main/java/org/streamrune/runtime/StreamRune.java", 1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/TracingCommandInterceptor.java",
              1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/TracingEventListener.java",
              1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/TracingProjectionDecorator.java",
              1),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/VirtualThreadCommandBus.java",
              11),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/gdpr/ExportSubjectDataService.java",
              2),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/gdpr/ForgetSubjectService.java",
              8),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/jdbc/AfterCommitActions.java",
              2),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/jdbc/EventAppendSupport.java",
              3),
          entry(
              "streamrune-runtime/src/main/java/org/streamrune/runtime/jdbc/EventReadPath.java", 4),
          entry("streamrune-sqlite/src/main/java/org/streamrune/sqlite/FlockFileLock.java", 4),
          entry("streamrune-sqlite/src/main/java/org/streamrune/sqlite/SqliteTransactions.java", 4),
          entry(
              "streamrune-test/src/main/java/org/streamrune/test/AtomicBatchProcessorContract.java",
              3),
          entry("streamrune-test/src/main/java/org/streamrune/test/CryptoKeyStoreContract.java", 4),
          entry(
              "streamrune-test/src/main/java/org/streamrune/test/DeadLetterQueueContract.java", 1),
          entry(
              "streamrune-test/src/main/java/org/streamrune/test/EventAuditStoreContract.java", 2),
          entry(
              "streamrune-test/src/main/java/org/streamrune/test/ForgottenSubjectStoreContract.java",
              1),
          entry("streamrune-test/src/main/java/org/streamrune/test/InMemoryEventStore.java", 3));

  /**
   * A catch clause: optional {@code final} and annotations, the alternatives of a (multi-)catch,
   * and the parameter name. Group 1 holds the alternatives.
   */
  private static final Pattern CATCH =
      Pattern.compile(
          "\\bcatch\\s*\\(\\s*(?:(?:final|@[\\w.]+)\\s+)*"
              + "((?:[\\w.]+\\s*\\|\\s*)*[\\w.]+)\\s+\\w+\\s*\\)");

  private static final Pattern BROAD = Pattern.compile("(?:java\\.lang\\.)?(?:Throwable|Error)");

  @Test
  void everyProductionCatchOfThrowableOrErrorIsPinned() {
    Map<String, Integer> actual = new TreeMap<>();
    for (Path file : LogSinkPolicyRatchetTest.productionSources()) {
      int count = countIn(LogSinkPolicyRatchetTest.readSource(file));
      if (count > 0) {
        actual.put(repositoryPath(file), count);
      }
    }
    List<String> drift = new ArrayList<>();
    for (Map.Entry<String, Integer> e : actual.entrySet()) {
      Integer pinned = PINNED.get(e.getKey());
      if (pinned == null) {
        drift.add(e.getKey() + ": " + e.getValue() + " catch(es), not pinned");
      } else if (!pinned.equals(e.getValue())) {
        drift.add(e.getKey() + ": " + e.getValue() + " catch(es), pinned " + pinned);
      }
    }
    for (Map.Entry<String, Integer> e : new TreeMap<>(PINNED).entrySet()) {
      if (!actual.containsKey(e.getKey())) {
        drift.add(e.getKey() + ": 0 catch(es), pinned " + e.getValue() + "; remove the entry");
      }
    }
    if (!drift.isEmpty()) {
      fail(
          "catch (Throwable | Error) sites drifted from the pins in CatchThrowableRatchetTest."
              + " Catch the narrowest type that the code handles; where a boundary must catch"
              + " Throwable, update the pin in the same change so the review sees it:\n  "
              + String.join("\n  ", drift));
    }
  }

  @Test
  void theScannerCountsEveryBroadForm() {
    for (String broad :
        List.of(
            "} catch (Throwable t) {",
            "} catch (Error e) {",
            "} catch (final Throwable t) {",
            "} catch (java.lang.Throwable t) {",
            "} catch (java.lang.Error e) {",
            "} catch (IOException | Error e) {",
            "} catch (RuntimeException | Throwable t) {",
            "} catch(Throwable _) {",
            "} catch (final @Nullable Throwable t) {")) {
      assertEquals(1, countIn(List.of(broad)), "must count: " + broad);
    }
  }

  @Test
  void theScannerIgnoresNarrowTypesCommentsAndLiterals() {
    List<String> source =
        List.of(
            "} catch (Exception e) {",
            "} catch (RuntimeException | IOException e) {",
            "} catch (AssertionError e) {",
            "} catch (VirtualMachineError e) {",
            "} catch (OutOfMemoryError e) {",
            "} catch (ThrowableHolder h) {",
            "// } catch (Throwable t) {",
            "/** Never write catch (Throwable t) here. */",
            "String s = \"catch (Error e)\";",
            "/* catch (Throwable t)",
            "   catch (Error e) */");
    assertEquals(0, countIn(source));
  }

  @Test
  void aMultiCatchWithBothBroadTypesCountsOnce() {
    assertEquals(1, countIn(List.of("} catch (Error | Throwable t) {")));
  }

  private static int countIn(List<String> lines) {
    String code = LoggingFacadeRatchetTest.blankCommentsAndLiterals(String.join("\n", lines));
    Matcher m = CATCH.matcher(code);
    int count = 0;
    while (m.find()) {
      for (String alternative : m.group(1).split("\\|")) {
        if (BROAD.matcher(alternative.strip()).matches()) {
          count++;
          break;
        }
      }
    }
    return count;
  }

  private static String repositoryPath(Path file) {
    String path = file.toString().replace('\\', '/');
    for (String key : PINNED.keySet()) {
      if (path.endsWith("/" + key)) {
        return key;
      }
    }
    return LogSinkPolicyRatchetTest.repositoryRoot().relativize(file).toString().replace('\\', '/');
  }
}
