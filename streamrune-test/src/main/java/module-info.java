/** Test fixtures, in-memory doubles and contract suites for the StreamRune SPIs. */
open module org.streamrune.test {
  // Transitive: the exported fixtures and doubles implement and return core, runtime and crypto
  // types and name JUnit's and Jackson's, so a test module that requires this one reads them too.
  requires transitive org.streamrune.core;
  requires transitive org.streamrune.runtime;
  requires transitive org.streamrune.crypto;
  requires transitive org.junit.jupiter.api;
  requires transitive com.fasterxml.jackson.core;
  requires transitive com.fasterxml.jackson.databind;
  requires com.fasterxml.jackson.datatype.jsr310;
  requires java.sql;
  requires org.slf4j;

  exports org.streamrune.test;
}
