/**
 * Crypto shredding for StreamRune: field encryption, a key cache and the forgotten-subject store.
 */
open module org.streamrune.crypto {
  // Transitive: the exported signatures name the core crypto SPI and value types (CryptoEngine,
  // SubjectId, StreamRuneMetrics), Jackson's databind and core types (CryptoShreddingModule is a
  // SimpleModule) and SLF4J's Logger, so a module that requires this one reads them too.
  requires transitive org.streamrune.core;
  requires transitive com.fasterxml.jackson.databind;
  requires transitive com.fasterxml.jackson.core;
  requires transitive org.slf4j;
  requires com.github.benmanes.caffeine;

  exports org.streamrune.crypto;
}
