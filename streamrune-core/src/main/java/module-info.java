/** The StreamRune core: the API that applications use and the SPIs that backends implement. */
open module org.streamrune.core {
  requires com.fasterxml.jackson.annotation;
  // Transitive: javax.sql.DataSource is in exported signatures (org.streamrune.core.backend), and
  // ProjectionErrorClassifier.DEFAULT reads the SQLSTATE of a java.sql.SQLException.
  requires transitive java.sql;

  exports org.streamrune.core;
  exports org.streamrune.core.audit;
  exports org.streamrune.core.backend;
  exports org.streamrune.core.crypto;
  exports org.streamrune.core.gdpr;
  exports org.streamrune.core.metrics;
  exports org.streamrune.core.outbox;
  exports org.streamrune.core.projection;
  exports org.streamrune.core.saga;
  exports org.streamrune.core.subscription;
  exports org.streamrune.core.tracing;
  exports org.streamrune.core.types;
  exports org.streamrune.core.upcasting;
}
