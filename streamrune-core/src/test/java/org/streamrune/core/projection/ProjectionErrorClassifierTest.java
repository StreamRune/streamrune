package org.streamrune.core.projection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.InvalidTypeIdException;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.BatchUpdateException;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLIntegrityConstraintViolationException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EmptySource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.EventDeserializationException;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.LockException;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.ReadModelSerializationException;
import org.streamrune.core.UnknownEventTypeException;
import org.streamrune.core.crypto.CryptoMappingException;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.crypto.SubjectForgottenException;

/** Cause-chain classification unit tests for {@link ProjectionErrorClassifier#DEFAULT}. */
class ProjectionErrorClassifierTest {

  private final ProjectionErrorClassifier classifier = ProjectionErrorClassifier.DEFAULT;

  @Test
  void eventStoreException_isTransient() {
    assertThat(classifier.classify(new EventStoreException("db down")))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void sqlException_isTransient() {
    assertThat(classifier.classify(new SQLException("connection reset")))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void ioException_isTransient() {
    assertThat(classifier.classify(new IOException("broken pipe")))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void uncheckedIoException_isTransient() {
    assertThat(classifier.classify(new UncheckedIOException(new IOException("nope"))))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void nestedSqlExceptionUnderRuntime_isTransient() {
    // A projection wraps a SQL failure in a plain RuntimeException — the chain must still resolve
    // to TRANSIENT so a read-model failover blip is retried, not dead-lettered.
    var wrapped = new RuntimeException("processing failed", new SQLException("timeout"));
    assertThat(classifier.classify(wrapped)).isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void deeplyNestedInfraCause_isTransient() {
    var deep =
        new IllegalStateException(
            "outer", new RuntimeException("mid", new EventStoreException("inner store error")));
    assertThat(classifier.classify(deep)).isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void optimisticLockException_isTransient() {
    // The atomic projection offset guard throws OptimisticLockException on a
    // benign already-applied re-delivery. Under the DLQ strategy that must be TRANSIENT (retried
    // then skipped once the advanced offset is re-read), NOT POISON — a spurious dead-letter of a
    // batch that was already applied.
    assertThat(classifier.classify(new OptimisticLockException("projection offset advanced")))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void lockException_isTransient() {
    assertThat(classifier.classify(new LockException("could not acquire advisory lock")))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void lockExceptionSubtype_isTransient() {
    // LockException documents that shipped lockers may throw an aggregate-scoped subtype; the
    // instanceof walk must classify those TRANSIENT too, not just the exact type.
    class StripedLockException extends LockException {
      StripedLockException(String m) {
        super(m);
      }
    }
    assertThat(classifier.classify(new StripedLockException("striped lock busy")))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void nestedOptimisticLockUnderRuntime_isTransient() {
    var wrapped =
        new RuntimeException("apply failed", new OptimisticLockException("offset advanced"));
    assertThat(classifier.classify(wrapped)).isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void nullPointerException_isPoison() {
    assertThat(classifier.classify(new NullPointerException("bad mapping")))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void plainRuntimeException_isPoison() {
    assertThat(classifier.classify(new RuntimeException("boom")))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void nonInfraCauseChain_isPoison() {
    var chain = new IllegalArgumentException("bad", new IllegalStateException("also bad"));
    assertThat(classifier.classify(chain)).isEqualTo(ProjectionErrorClass.POISON);
  }

  // ── The walk must resolve the FAMILY precedence (mirroring
  // ReadPoisonClassifier and SagaStateConversion.isDeterministic), not stop at the first
  // EventStoreException frame. ──

  @Test
  void subjectForgottenBuriedUnderEventStoreException_isPoison() {
    // JdbcProjectionRepository wraps a Jackson JsonMappingException carrying a
    // SubjectForgottenException (a projection save touching a GDPR-erased subject) into an
    // EventStoreException. The old walk returned TRANSIENT on that first ESE frame — an endless
    // retry of a failure no retry can ever clear.
    var wrapped =
        new EventStoreException(
            "Failed to save projection",
            new IOException(
                "jackson mapping", new SubjectForgottenException("subject key deleted")));
    assertThat(classifier.classify(wrapped)).isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void subjectForgottenTopLevel_isPoison() {
    assertThat(classifier.classify(new SubjectForgottenException("subject key deleted")))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void eventDeserializationException_isPoison() {
    // The store's typed frame for a stored payload that deterministically cannot be bound. It
    // extends EventStoreException, so the old first-frame ESE rule binned it TRANSIENT — an
    // endless retry against stored bytes that re-fail identically forever.
    var typed =
        new EventDeserializationException(
            "Failed to deserialize event data", new IOException("unmappable payload"));
    assertThat(classifier.classify(typed)).isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void unknownEventTypeException_isPoison() {
    // A persisted type name with no registered class re-fails identically on every retry.
    var unknown =
        new UnknownEventTypeException("event type", "RetiredEvent", java.util.List.of("Kept"));
    assertThat(classifier.classify(unknown)).isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void cryptoMappingException_isPoison() {
    // The crypto layer's deterministic mapping refusal (e.g. a record constructor rejecting the
    // post-forget [REDACTED] tombstone) — minted only by CryptoShreddingModule, never by an
    // engine, so it is always deterministic.
    assertThat(classifier.classify(new CryptoMappingException("constructor rejected tombstone")))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void bareCryptoOperationException_isTransient() {
    // A bare CryptoOperationException is engine-raised evidence about the key store or the key (a
    // Vault/KMS blip, a disabled key), not about the event. The old rule matched none of the six
    // frames, so the first routine vault hiccup dead-lettered the batch as POISON.
    assertThat(classifier.classify(new CryptoOperationException("KMS timeout")))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void wrappedBareCryptoOperationException_isTransient() {
    var wrapped =
        new RuntimeException(
            "process failed",
            new IOException("jackson mapping", new CryptoOperationException("vault outage")));
    assertThat(classifier.classify(wrapped)).isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void transientEngineEvidenceUnderDeterministicFrame_isTransient() {
    // Family precedence (ReadPoisonClassifier / SagaStateConversion): engine/JDBC evidence
    // anywhere in the chain outranks every deterministic-looking outer frame — a key-store outage
    // that surfaced wrapped in the store's typed deterministic frame must still retry.
    var chain =
        new EventDeserializationException(
            "Failed to deserialize event data", new CryptoOperationException("KMS outage"));
    assertThat(classifier.classify(chain)).isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void sqlEvidenceUnderDeterministicFrame_isTransient() {
    var chain =
        new EventDeserializationException(
            "Failed to deserialize event data",
            new IOException("socket read", new SQLException("connection reset")));
    assertThat(classifier.classify(chain)).isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void deterministicFrameOutranksItsOwnIoCause_isPoison() {
    // The typed deterministic frame ALWAYS wraps an IOException (Jackson parse/bind failures are
    // IOExceptions) — the weak IO-transient evidence underneath must NOT override the typed frame,
    // or every EventDeserializationException would classify TRANSIENT and the fix would vanish.
    var chain =
        new RuntimeException(
            "process failed",
            new EventDeserializationException(
                "unmappable stored payload", new IOException("unrecognized field")));
    assertThat(classifier.classify(chain)).isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void aReadModelTheMapperCannotWrite_isPoison_unlessItsCauseSaysOtherwise() {
    assertThat(classifier.classify(unwritable(new IOException("no serializer"))))
        .isEqualTo(ProjectionErrorClass.POISON);
    assertThat(classifier.classify(new RuntimeException("process failed", unwritable(null))))
        .isEqualTo(ProjectionErrorClass.POISON);
    assertThat(
            classifier.classify(
                unwritable(
                    new IOException("mapping", new CryptoOperationException("key store down")))))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
    assertThat(
            classifier.classify(
                unwritable(new IOException("mapping", new SubjectForgottenException("forgotten")))))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  /** JSON that does not parse or bind fails again, whoever wraps the mapper's exception. */
  @Test
  void aJsonFailure_isPoison() {
    JsonProcessingException malformed = jsonFailure("{\"id\":", Row.class);
    JsonProcessingException mistyped = jsonFailure("{\"id\":\"one\"}", Row.class);

    for (JsonProcessingException failure : List.of(malformed, mistyped)) {
      assertThat(classifier.classify(new UncheckedIOException(failure)))
          .isEqualTo(ProjectionErrorClass.POISON);
      assertThat(classifier.classify(new EventStoreException("Failed to find: 1", failure)))
          .isEqualTo(ProjectionErrorClass.POISON);
    }
  }

  /** A field, a type or an enum constant a newer release wrote: that release reads it. */
  @Test
  void jsonOfANewerRelease_isTransient() {
    JsonProcessingException unknownField = jsonFailure("{\"id\":1,\"tax\":2}", Row.class);
    JsonProcessingException unknownType = jsonFailure("{\"type\":\"new\"}", Shape.class);
    JsonProcessingException unknownConstant = jsonFailure("{\"state\":\"REFUNDED\"}", Order.class);
    JsonProcessingException unknownKey = jsonFailure("{\"totals\":{\"REFUNDED\":1}}", Order.class);
    assertThat(unknownField).isInstanceOf(UnrecognizedPropertyException.class);
    assertThat(unknownType).isInstanceOf(InvalidTypeIdException.class);

    assertThat(classifier.classify(new EventStoreException("Failed to find: 1", unknownField)))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
    assertThat(classifier.classify(new EventStoreException("Failed to find: 1", unknownType)))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
    assertThat(classifier.classify(new EventStoreException("Failed to find: 1", unknownConstant)))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
    assertThat(classifier.classify(new EventStoreException("Failed to find: 1", unknownKey)))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  /** The data may hold any text, also the words Jackson has for an unknown constant. */
  @Test
  void aValueThatReadsLikeJacksonsMessage_isPoison() {
    JsonProcessingException failure =
        jsonFailure("{\"id\":\"not one of the values accepted for Enum class\"}", Row.class);
    assertThat(failure).hasMessageContaining("not one of the values accepted for Enum class");

    assertThat(classifier.classify(new EventStoreException("Failed to find: 1", failure)))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  /** Neither is a name that a newer release could have added. */
  @Test
  void anEnumFromANumberOrAnEmptyText_isPoison() {
    for (String state : List.of("7", "\"\"")) {
      assertThat(
              classifier.classify(
                  new EventStoreException(
                      "Failed to find: 1", jsonFailure("{\"state\":" + state + "}", Order.class))))
          .isEqualTo(ProjectionErrorClass.POISON);
    }
  }

  /** In a native image the accessors are found through this file only. */
  @Test
  void theNativeImageMetadataNamesTheAccessors() throws Exception {
    var accessors = new ArrayList<String>();
    try (var file =
        ProjectionErrorClassifier.class.getResourceAsStream(
            "/META-INF/native-image/org.streamrune/streamrune-core/reachability-metadata.json")) {
      for (JsonNode entry : new ObjectMapper().readTree(file).get("reflection")) {
        String type = entry.get("type").asText();
        String method = entry.get("methods").get(0).get("name").asText();
        accessors.add(type + "." + method);
        if (type.startsWith("com.fasterxml")) {
          assertThat(Class.forName(type).getDeclaredMethod(method)).isNotNull();
        }
      }
    }
    assertThat(accessors)
        .containsExactlyInAnyOrder(
            "com.fasterxml.jackson.databind.exc.MismatchedInputException.getTargetType",
            "com.fasterxml.jackson.databind.exc.InvalidFormatException.getValue",
            "tools.jackson.databind.exc.MismatchedInputException.getTargetType",
            "tools.jackson.databind.exc.InvalidFormatException.getValue");
  }

  /** Jackson passes on what its source or an accessor throws; that failure decides. */
  @Test
  void aJsonFailureCausedByTheInfrastructure_isTransient() {
    for (Throwable cause :
        List.of(
            new IOException("connection reset"),
            new SQLException("connection lost", "08006"),
            new CryptoOperationException("key store down"))) {
      assertThat(
              classifier.classify(
                  new UncheckedIOException(new JsonMappingException(null, "mapping", cause))))
          .isEqualTo(ProjectionErrorClass.TRANSIENT);
    }
  }

  record Row(int id) {}

  enum State {
    OPEN,
    PAID
  }

  record Order(State state, java.util.Map<State, Integer> totals) {}

  @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
  interface Shape {}

  private static JsonProcessingException jsonFailure(String json, Class<?> type) {
    try {
      new ObjectMapper().readValue(json, type);
    } catch (JsonProcessingException failure) {
      return failure;
    }
    throw new AssertionError("the JSON was read");
  }

  private static ReadModelSerializationException unwritable(Throwable cause) {
    return new ReadModelSerializationException("Failed to save projection: orders/1", cause);
  }

  @Test
  void cyclicCauseChain_terminates_andIsPoison() {
    // A two-node cycle: a → b → a. A naive unbounded getCause() walk would loop forever; the
    // depth-bounded walk must terminate. Neither node is infrastructure, so the classification is
    // POISON. assertTimeoutPreemptively fails the test if the walk hangs (the pre-fix behavior).
    var a = new RuntimeException("a");
    var b = new RuntimeException("b");
    a.initCause(b);
    b.initCause(a);

    assertTimeoutPreemptively(
        Duration.ofSeconds(2),
        () -> assertThat(classifier.classify(a)).isEqualTo(ProjectionErrorClass.POISON));
  }

  @Test
  void transientCauseInACycle_isStillTransient() {
    // Even inside a cycle, an infrastructure cause reached before the depth cap must classify
    // TRANSIENT — the guard bounds the walk without changing what a reachable infra cause means.
    var infra = new EventStoreException("db down");
    var wrapper = new RuntimeException("wrap", infra);
    // Close the loop back to wrapper so the chain would never terminate on its own.
    infra.initCause(wrapper);

    assertTimeoutPreemptively(
        Duration.ofSeconds(2),
        () -> assertThat(classifier.classify(wrapper)).isEqualTo(ProjectionErrorClass.TRANSIENT));
  }

  @Test
  void aReaderBehindTheStoredSchema_isTransient_evenUnderADeterministicFrame() {
    var schemaAhead =
        new org.streamrune.core.EventSchemaAheadException(
            "OrderPlaced is stored at schema_version 2",
            new org.streamrune.core.types.EventType("OrderPlaced"),
            2,
            1);
    assertThat(classifier.classify(schemaAhead)).isEqualTo(ProjectionErrorClass.TRANSIENT);
    assertThat(classifier.classify(new EventDeserializationException("wrapped", schemaAhead)))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  // ── An SQLException is evidence about the backend, unless it reports the data of the statement
  // ──

  @ParameterizedTest
  @ValueSource(
      strings = {
        "22000", "22001", "22003", "22023", "22P02", "22P04", "22P05", "23502", "23503", "23505",
        "23514", "44000", "54001", "54011", "54023"
      })
  void anSqlStateAboutTheData_isPoison(String sqlState) {
    assertThat(classifier.classify(new SQLException("refused", sqlState)))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  @ParameterizedTest
  @NullSource
  @EmptySource
  @ValueSource(
      strings = {
        "54000", "2", "2200H", "22P07", "40001", "40002", "40P01", "55P03", "57014", "57P01",
        "08006", "53100", "58030", "25P02", "28P01", "XX000", "42P01", "42501", "0A000", "21000",
        "2F000", "P0001"
      })
  void anyOtherSqlState_isTransient(String sqlState) {
    assertThat(classifier.classify(new SQLException("failed", sqlState)))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void theJdbcTypesOfDataFailures_arePoisonWithoutAnSqlState() {
    assertThat(classifier.classify(new SQLDataException("too long")))
        .isEqualTo(ProjectionErrorClass.POISON);
    assertThat(classifier.classify(new SQLIntegrityConstraintViolationException("duplicate")))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void anExhaustedSequence_isTransientWhateverItsJdbcType() {
    assertThat(classifier.classify(new SQLDataException("limit reached", "2200H")))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void aDataFailureInsideTheStoresWrapper_isPoison() {
    var wrapped =
        new RuntimeException(
            "process failed", new EventStoreException("save failed", uniqueViolation()));
    assertThat(classifier.classify(wrapped)).isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void aDataFailureUnderACryptoFailure_isTransient() {
    assertThat(classifier.classify(new CryptoOperationException("key store", uniqueViolation())))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void aCryptoFailureUnderADataFailure_isTransient() {
    var chain = new SQLException("refused", "23505", new CryptoOperationException("KMS outage"));
    assertThat(classifier.classify(chain)).isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void aDataFailureUnderAForgottenSubject_isPoison() {
    assertThat(classifier.classify(new SubjectForgottenException("forgotten", uniqueViolation())))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void theFirstSqlStateOfTheChainDecides() {
    // A store's translated exception names the state; the driver's own exception below has none.
    var driver = new SQLException("[SQLITE_CONSTRAINT_CHECK]", null, 19);
    assertThat(classifier.classify(new SQLException("CHECK failed", "23000", 19, driver)))
        .isEqualTo(ProjectionErrorClass.POISON);
    assertThat(classifier.classify(new SQLException("no state", uniqueViolation())))
        .isEqualTo(ProjectionErrorClass.POISON);
    assertThat(classifier.classify(new SQLException("reset", "08006", uniqueViolation())))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
    assertThat(
            classifier.classify(
                new SQLException("refused", "23505", new SQLException("reset", "08006"))))
        .isEqualTo(ProjectionErrorClass.POISON);
  }

  @Test
  void aBatchFailureWithoutAnSqlState_isDecidedByItsNextException() {
    var batch = new BatchUpdateException("batch failed", null, new int[0]);
    batch.setNextException(new SQLException("no state either"));
    batch.setNextException(uniqueViolation());
    assertThat(classifier.classify(new EventStoreException("save failed", batch)))
        .isEqualTo(ProjectionErrorClass.POISON);

    var deadlock = new BatchUpdateException("batch failed", null, new int[0]);
    deadlock.setNextException(new SQLException("deadlock detected", "40P01"));
    deadlock.setNextException(uniqueViolation());
    assertThat(classifier.classify(deadlock)).isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void aCyclicNextExceptionChain_terminates_andIsTransient() {
    class SelfLinked extends SQLException {
      SelfLinked() {
        super("no state");
      }

      @Override
      public SQLException getNextException() {
        return this;
      }
    }
    assertTimeoutPreemptively(
        Duration.ofSeconds(2),
        () ->
            assertThat(classifier.classify(new SelfLinked()))
                .isEqualTo(ProjectionErrorClass.TRANSIENT));
  }

  @ParameterizedTest
  @CsvSource({
    "22P05, POISON", "23505, POISON", "44000, POISON",
    "40P01, TRANSIENT", "55P03, TRANSIENT", "2200H, TRANSIENT"
  })
  void anAbortedTransaction_isJudgedByTheFailureThatAbortedIt(
      String sqlState, ProjectionErrorClass expected) {
    var first = new SQLException("the first failure", sqlState);

    assertThat(classifier.classify(new EventStoreException("commit failed", aborted(first))))
        .isEqualTo(expected);
    assertThat(classifier.classify(aborted(aborted(new EventStoreException("wrapped", first)))))
        .isEqualTo(expected);
    var batch = new BatchUpdateException("batch failed", "25P02", new int[0], first);
    batch.setNextException(aborted(null));
    assertThat(classifier.classify(batch)).isEqualTo(expected);
  }

  @Test
  void anAbortedTransactionWithoutTheFailureThatAbortedIt_isTransient() {
    assertThat(classifier.classify(aborted(null))).isEqualTo(ProjectionErrorClass.TRANSIENT);
    assertThat(classifier.classify(aborted(new SQLException("no state"))))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
    assertThat(classifier.classify(new EventDeserializationException("wrapped", aborted(null))))
        .isEqualTo(ProjectionErrorClass.TRANSIENT);
  }

  @Test
  void anAbortedTransactionInACycle_terminates_andIsTransient() {
    var a = aborted(null);
    var b = aborted(a);
    a.initCause(b);
    class SelfLinked extends SQLException {
      SelfLinked() {
        super("aborted", "25P02");
      }

      @Override
      public SQLException getNextException() {
        return this;
      }
    }
    assertTimeoutPreemptively(
        Duration.ofSeconds(2),
        () -> {
          assertThat(classifier.classify(a)).isEqualTo(ProjectionErrorClass.TRANSIENT);
          assertThat(classifier.classify(new SelfLinked()))
              .isEqualTo(ProjectionErrorClass.TRANSIENT);
        });
  }

  /** What a statement of a failed PostgreSQL transaction throws; no cause for {@code null}. */
  private static SQLException aborted(Throwable first) {
    var aborted = new SQLException("current transaction is aborted", "25P02");
    if (first != null) {
      aborted.initCause(first);
    }
    return aborted;
  }

  private static SQLException uniqueViolation() {
    return new SQLException("duplicate key value violates unique constraint", "23505");
  }
}
