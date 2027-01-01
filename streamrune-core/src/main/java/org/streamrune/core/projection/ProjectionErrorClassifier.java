package org.streamrune.core.projection;

/**
 * Classifies a projection processing failure as {@link ProjectionErrorClass#TRANSIENT} or {@link
 * ProjectionErrorClass#POISON}. Consulted by the {@link ProjectionErrorStrategy#SKIP} and {@link
 * ProjectionErrorStrategy#DLQ} strategies: TRANSIENT failures are retried with bounded backoff
 * (skipped or dead-lettered only if the bound is exhausted); POISON failures are skipped or
 * dead-lettered after the first failure. A TRANSIENT failure that says that the database or the key
 * store serves nobody counts towards no bound: a refused or lost connection to it, a pool without a
 * connection to give, a server that shuts down or has no disk space. The batch is retried for as
 * long as that lasts. A connection of the projection's own that is refused or lost counts. {@link
 * ProjectionErrorStrategy#HALT} retries every failure and does not ask. A {@link RuntimeException}
 * from {@link #classify} is logged at ERROR, and the failure is treated as POISON.
 */
@FunctionalInterface
public interface ProjectionErrorClassifier {

  /**
   * Classifies {@code error} as a transient infrastructure blip or a deterministic poison batch.
   *
   * @param error the failure to classify
   * @return the class of the failure
   */
  ProjectionErrorClass classify(Throwable error);

  /**
   * Default classifier: infrastructure/SQL/IO failures are {@link ProjectionErrorClass#TRANSIENT};
   * a row the database refuses, deterministic typed frames and everything unrecognized are {@link
   * ProjectionErrorClass#POISON}. Mirrors {@code SagaRunner}'s split — store I/O propagates and
   * retries, orchestrator logic is poison.
   *
   * <p>The cause chain is walked, because a projection's {@code process()} typically wraps a SQL
   * failure as an {@link org.streamrune.core.EventStoreException} or a {@code SQLException}-caused
   * runtime: a read-model DB failover blip therefore classifies TRANSIENT, while a value too long
   * for its column, or a {@code NullPointerException} from projection logic, classifies POISON.
   *
   * <p>A CAS/lock conflict ({@link org.streamrune.core.OptimisticLockException} or {@link
   * org.streamrune.core.LockException}, deliberately <b>not</b> subtypes of {@link
   * org.streamrune.core.EventStoreException}) is also classified TRANSIENT. The atomic projection
   * offset guard throws {@code OptimisticLockException} on a benign already-applied re-delivery in
   * a split-brain window; treating it as POISON would spuriously dead-letter a batch that was in
   * fact already applied. As TRANSIENT it is retried-then-skipped — the projection recovers on the
   * next read of the advanced offset rather than dead-lettering.
   *
   * <p><b>The WHOLE chain is walked with the family's precedence</b> (mirroring {@code
   * ReadPoisonClassifier} and {@code SagaStateConversion.isDeterministic}), instead of
   * early-returning TRANSIENT on the first infrastructure-looking frame. The rules, in the order
   * each frame is tested:
   *
   * <ul>
   *   <li>{@link org.streamrune.core.crypto.SubjectForgottenException} anywhere ⇒ <b>POISON</b>
   *       (short-circuit). The subject was crypto-shredded by a GDPR erasure; no retry can ever
   *       succeed. It typically surfaces buried — {@code JdbcProjectionRepository} wraps the
   *       Jackson {@code JsonMappingException} carrying it into an {@code EventStoreException} —
   *       which is why a rule that judges only the outermost frame would retry it forever.
   *   <li>{@link org.streamrune.core.EventSchemaAheadException} anywhere ⇒ <b>TRANSIENT</b>
   *       (short-circuit). A stored event is at a {@code schema_version} above this reader's
   *       upcaster chain — a replica on the previous release during a rolling deployment. It reads
   *       fine once the replica is upgraded, so it is never quarantined, whatever frame wraps it.
   *   <li>{@link org.streamrune.core.EventDeserializationException} / {@link
   *       org.streamrune.core.UnknownEventTypeException} / {@link
   *       org.streamrune.core.crypto.CryptoMappingException} / {@link
   *       org.streamrune.core.ReadModelSerializationException} ⇒ flag <b>deterministic</b>, keep
   *       walking. The first is the store's typed frame for a stored payload that deterministically
   *       cannot be bound (it extends {@code EventStoreException}, so a rule that stops at the
   *       first {@code EventStoreException} frame would bin it TRANSIENT); the second is a registry
   *       lookup that re-fails identically; the third is the crypto layer's deterministic verdict,
   *       raised both by {@code CryptoShreddingModule} (a mapping refusal) and by every shipped
   *       {@code CryptoEngine} (a verdict on the blob itself — see {@link
   *       org.streamrune.core.crypto.CryptoMappingException}); the fourth is a read model the
   *       mapper cannot write, which fails again for the same events.
   *   <li>a {@link java.sql.SQLException} that reports the data of the statement ⇒ flag
   *       <b>deterministic</b>, keep walking: its SQLSTATE class is {@code 22} (data exception),
   *       {@code 23} (integrity constraint violation) or {@code 44} (a view's {@code WITH CHECK
   *       OPTION}), its SQLSTATE is {@code 54001}, {@code 54011} or {@code 54023} (a statement too
   *       complex, with too many columns or too many arguments), or it is a {@link
   *       java.sql.SQLDataException} or a {@link
   *       java.sql.SQLIntegrityConstraintViolationException}. The same row is refused again. Two
   *       codes of class {@code 22} report the state of the database instead, which an operator
   *       heals, and are transient: {@code 2200H}, a sequence at its limit, and {@code 22P07}, a
   *       stored composite value whose row type was altered. The first {@code SQLException} of the
   *       chain that has an SQLSTATE, or is one of the two types, decides, and the {@code
   *       SQLException}s below it are not looked at; for one without an SQLSTATE its {@link
   *       java.sql.SQLException#getNextException()} chain is searched the same way, so a {@link
   *       java.sql.BatchUpdateException} is judged by the statement that failed. {@code 25P02} does
   *       not decide: PostgreSQL answers with it once a statement of the transaction has failed,
   *       and its driver attaches that first failure as the cause, so a failure the projection
   *       caught is judged as if it had propagated. A unique or foreign key violation that a race
   *       with another writer caused is deterministic by this rule too.
   *   <li>a bare {@link org.streamrune.core.crypto.CryptoOperationException} (i.e. NOT its {@code
   *       CryptoMappingException} subtype) or a deciding {@link java.sql.SQLException} of any other
   *       SQLSTATE ⇒ <b>TRANSIENT</b> (short-circuit). Engine/JDBC evidence outranks every
   *       deterministic marker: it reports a condition of the backend or the key (an outage, a DB
   *       blip, a deadlock, a table a migration has yet to create, a disabled or inaccessible key
   *       an operator restores), not of the event, so the same event can succeed once that
   *       condition clears — even when it surfaced wrapped in a deterministic-looking outer frame.
   *   <li>a Jackson exception ({@code JsonProcessingException} of Jackson 2, {@code
   *       JacksonException} of Jackson 3) ⇒ flag <b>deterministic</b>, keep walking, although
   *       Jackson 2 makes it an {@code IOException}: the same JSON fails again. That covers an
   *       event the projection parses and a stored read model that does not bind to its class. A
   *       frame of the next rule <em>below</em> it takes the flag back, because Jackson then passes
   *       on a failure of the source it read from. A property, a type id or an enum constant the
   *       class does not know ({@code UnrecognizedPropertyException}, {@code
   *       InvalidTypeIdException}, and for the constant an {@code InvalidFormatException} whose
   *       target type is an enum and whose value is a name) is weak transient evidence instead: a
   *       newer release wrote it, during a rolling deployment or before a rollback, and that
   *       release reads it.
   *   <li>a plain {@link org.streamrune.core.EventStoreException} / {@link
   *       org.streamrune.core.OptimisticLockException} / {@link org.streamrune.core.LockException}
   *       / {@link java.io.IOException} / {@link java.io.UncheckedIOException} ⇒ flag
   *       <b>transient</b>, keep walking. Weak evidence only: it must not override a deterministic
   *       typed frame (the typed frames always wrap a Jackson {@code IOException} cause), but a
   *       deeper {@code SubjectForgottenException} must still be reachable.
   * </ul>
   *
   * <p>After the walk: {@code SQLException}s of which none decided (no SQLSTATE, or {@code 25P02}
   * alone) ⇒ TRANSIENT; a flagged deterministic frame wins over weak transient evidence ⇒ POISON;
   * otherwise transient evidence ⇒ TRANSIENT; otherwise (projection logic bugs, such as an NPE) ⇒
   * POISON.
   */
  ProjectionErrorClassifier DEFAULT = ProjectionErrorClassifier::classifyDefault;

  /**
   * Implementation of {@link #DEFAULT}. Walks the whole cause chain with the precedence documented
   * on {@link #DEFAULT}.
   *
   * <p>The walk is depth-bounded: a self-referential or cyclic cause chain (e.g. {@code
   * a.initCause(b); b.initCause(a)}, or a JDK/library edge that returns a non-terminating {@code
   * getCause()}) would otherwise loop forever. The cap is far beyond any legitimate exception
   * chain, so a real chain is always classified fully; only a pathological cycle stops early (as
   * POISON — the safe default: an unclassifiable failure is retried at most zero times, never
   * silently treated as a recoverable blip).
   */
  private static ProjectionErrorClass classifyDefault(Throwable error) {
    boolean sawDeterministic = false;
    boolean sawTransient = false;
    boolean sawJson = false;
    boolean sawSql = false;
    ProjectionErrorClass sqlVerdict = null;
    int remaining = 128;
    for (Throwable t = error; t != null && remaining-- > 0; t = t.getCause()) {
      if (t instanceof org.streamrune.core.crypto.SubjectForgottenException) {
        return ProjectionErrorClass.POISON;
      }
      if (t instanceof org.streamrune.core.EventSchemaAheadException) {
        // This reader is behind the stored schema: the event reads fine once it is upgraded.
        return ProjectionErrorClass.TRANSIENT;
      }
      if (t instanceof org.streamrune.core.EventDeserializationException
          || t instanceof org.streamrune.core.UnknownEventTypeException
          || t instanceof org.streamrune.core.crypto.CryptoMappingException
          || t instanceof org.streamrune.core.ReadModelSerializationException) {
        sawDeterministic = true;
      } else if (t instanceof java.sql.SQLException sql) {
        sawSql = true;
        if (sqlVerdict == null) {
          sqlVerdict = sqlVerdict(sql);
          if (sqlVerdict == ProjectionErrorClass.TRANSIENT) {
            return ProjectionErrorClass.TRANSIENT;
          }
        }
      } else if (t instanceof org.streamrune.core.crypto.CryptoOperationException) {
        // Fail-safe short-circuit: engine evidence outranks every deterministic marker, so a
        // key-store outage that surfaced wrapped in a typed deterministic frame still retries.
        return ProjectionErrorClass.TRANSIENT;
      } else if (isA(t, ProjectionFailureNames.JACKSON)) {
        if (isA(t, ProjectionFailureNames.UNKNOWN_IN_THIS_RELEASE)
            || ProjectionFailureNames.isUnknownEnumConstant(t)) {
          sawTransient = true;
        } else {
          sawJson = true;
        }
      } else if (t instanceof org.streamrune.core.EventStoreException
          || t instanceof org.streamrune.core.OptimisticLockException
          || t instanceof org.streamrune.core.LockException
          || t instanceof java.io.IOException
          || t instanceof java.io.UncheckedIOException) {
        sawTransient = true;
        sawJson = false;
      }
    }
    if (sawSql && sqlVerdict == null) {
      return ProjectionErrorClass.TRANSIENT;
    }
    if (sawDeterministic || sawJson || sqlVerdict == ProjectionErrorClass.POISON) {
      return ProjectionErrorClass.POISON;
    }
    return sawTransient ? ProjectionErrorClass.TRANSIENT : ProjectionErrorClass.POISON;
  }

  /** Whether the class of {@code failure} or a superclass has one of {@code names}. */
  private static boolean isA(Throwable failure, java.util.Set<String> names) {
    for (Class<?> c = failure.getClass(); c != Throwable.class; c = c.getSuperclass()) {
      if (names.contains(c.getName())) {
        return true;
      }
    }
    return false;
  }

  /**
   * What the first exception of {@code failure}'s {@code getNextException()} chain that has an
   * SQLSTATE, or one of JDBC's two types for refused data, says: POISON when it reports the data of
   * the statement, TRANSIENT otherwise, {@code null} when no exception of the chain says anything.
   * {@code 25P02} says nothing: it reports that an earlier statement failed, not why. At most 16
   * links are followed, so a cyclic chain ends.
   */
  private static ProjectionErrorClass sqlVerdict(java.sql.SQLException failure) {
    java.sql.SQLException e = failure;
    for (int link = 0; e != null && link <= 16; link++, e = e.getNextException()) {
      String sqlState = e.getSQLState();
      if ("25P02".equals(sqlState)) { // in_failed_sql_transaction: the failure before it decides
        continue;
      }
      if (isNotAboutTheRow(sqlState)) {
        return ProjectionErrorClass.TRANSIENT;
      }
      if (e instanceof java.sql.SQLDataException
          || e instanceof java.sql.SQLIntegrityConstraintViolationException) {
        return ProjectionErrorClass.POISON;
      }
      if (sqlState != null && sqlState.length() >= 2) {
        return ProjectionFailureNames.DATA_SQLSTATE_CLASSES.contains(sqlState.substring(0, 2))
                || ProjectionFailureNames.STATEMENT_LIMITS.contains(sqlState)
            ? ProjectionErrorClass.POISON
            : ProjectionErrorClass.TRANSIENT;
      }
    }
    return null;
  }

  /**
   * Whether {@code sqlState} is one of the codes that stand in a class about the data of the
   * statement but report the state of the database: every row fails until an operator acts.
   */
  private static boolean isNotAboutTheRow(String sqlState) {
    return "2200H".equals(sqlState) // sequence_generator_limit_exceeded
        || "22P07".equals(sqlState); // datum_version_mismatch
  }
}
