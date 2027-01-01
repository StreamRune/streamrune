package org.streamrune.spring;

import org.springframework.beans.factory.NoSuchBeanDefinitionException;
import org.springframework.boot.diagnostics.AbstractFailureAnalyzer;
import org.springframework.boot.diagnostics.FailureAnalysis;

/** Explains a startup failure caused by a missing {@code DataSource} or {@code CryptoEngine}. */
public class StreamRuneFailureAnalyzer
    extends AbstractFailureAnalyzer<NoSuchBeanDefinitionException> {
  /** Creates the analyzer. */
  public StreamRuneFailureAnalyzer() {}

  @Override
  protected FailureAnalysis analyze(Throwable rootFailure, NoSuchBeanDefinitionException cause) {
    Class<?> missingType = cause.getBeanType();
    String beanType = missingType != null ? missingType.getName() : "";

    if (beanType.equals("javax.sql.DataSource")) {
      return new FailureAnalysis(
          "StreamRune requires a DataSource bean but none was found. "
              + "The streamrune-postgres module is on the classpath and needs a database connection.",
          "Add spring-boot-starter-jdbc to your dependencies and configure a DataSource, "
              + "or remove streamrune-postgres if you don't need persistence.",
          cause);
    }

    if (beanType.equals("org.streamrune.core.crypto.CryptoEngine")) {
      // Name only knobs that actually exist. There is no single "provider"
      // selector key — each backend is enabled by its own streamrune.crypto.<backend>.enabled flag
      // (@ConditionalOnProperty on the five
      // *CryptoEngineConfiguration classes) plus that backend's required companion settings. A
      // guard test asserts every streamrune.* key this class names is a real, bound-or-read
      // property (StreamRuneFailureAnalyzerTest), so a renamed knob cannot strand an operator
      // in a boot-failure outage.
      return new FailureAnalysis(
          "StreamRune encryption is enabled but no CryptoEngine bean was found.",
          "Register a CryptoEngine bean, or enable exactly one built-in backend: "
              + "streamrune.crypto.filesystem.enabled=true "
              + "(with streamrune.crypto.filesystem.key-directory), "
              + "streamrune.crypto.postgres.enabled=true (requires a DataSource bean and"
              + " streamrune.backend=postgres), "
              + "streamrune.crypto.sqlite.enabled=true (requires a DataSource bean and"
              + " streamrune.backend=sqlite), "
              + "streamrune.crypto.vault.enabled=true (with streamrune.crypto.vault.token; "
              + "a DataSource is required for the durable erasure tombstone store), or "
              + "streamrune.crypto.aws.enabled=true (with streamrune.crypto.aws.region and "
              + "streamrune.crypto.aws.kms-key-id; a DataSource is required for the durable "
              + "erasure tombstone store).",
          cause);
    }

    return null;
  }
}
