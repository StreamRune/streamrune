package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Primary;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.projection.ProjectionDeadLetterStore;
import org.streamrune.core.types.SubjectId;
import org.streamrune.test.InMemoryCryptoEngine;
import org.streamrune.test.InMemoryProjectionDeadLetterStore;

/** Which of several beans of a type the integration takes, on a running container. */
class PrimaryBeanTest {

  private static final String PRIMARY = "primary-bean-test.primary";
  private static final String SECOND = "primary-bean-test.second";

  record Part(String name) {}

  @Factory
  static class Parts {

    @Singleton
    @Named("first")
    @Requires(property = SECOND)
    Part first() {
      return new Part("first");
    }

    @Singleton
    @Named("second")
    @Requires(property = SECOND, value = "true")
    Part second() {
      return new Part("second");
    }

    @Singleton
    @Primary
    @Requires(property = PRIMARY, value = "true")
    Part primary() {
      return new Part("primary");
    }
  }

  @Test
  void thePrimaryOneOfSeveralIsTaken() {
    try (var context = ApplicationContext.run(Map.of(SECOND, "true", PRIMARY, "true"))) {
      List<Part> parts = List.copyOf(context.getBeansOfType(Part.class));
      assertEquals(3, parts.size());
      assertEquals("primary", take(parts, context).name());
    }
  }

  @Test
  void severalWithoutAPrimaryOneAreRefused() {
    try (var context = ApplicationContext.run(Map.of(SECOND, "true"))) {
      List<Part> parts = List.copyOf(context.getBeansOfType(Part.class));
      var refusal = assertThrows(IllegalStateException.class, () -> take(parts, context));
      assertEquals("several: 2", refusal.getMessage());
    }
  }

  @Test
  void withoutAContainerSeveralAreRefusedAndOneIsTaken() {
    var part = new Part("only");
    assertSame(part, take(List.of(part), null));
    assertNull(take(List.of(), null));
    assertThrows(IllegalStateException.class, () -> take(List.of(part, new Part("b")), null));
  }

  private static final String ENGINE_METHOD = "primary-bean-test.engine-method";
  private static final String ENGINE_CLASS = "primary-bean-test.engine-class";
  private static final String PRIMARY_ENGINE = "primary-bean-test.primary-engine";
  private static final String DEAD_LETTERS = "primary-bean-test.dead-letters";
  private static final String PRIMARY_DEAD_LETTERS = "primary-bean-test.primary-dead-letters";

  /** An application's engine as a bean of its own class. */
  @Singleton
  @Requires(property = ENGINE_CLASS, value = "true")
  static class ApplicationEngine implements CryptoEngine {

    private final CryptoEngine engine = new InMemoryCryptoEngine();

    @Override
    public byte[] encrypt(SubjectId subjectId, byte[] plaintext) {
      return engine.encrypt(subjectId, plaintext);
    }

    @Override
    public byte[] decrypt(SubjectId subjectId, byte[] ciphertext) {
      return engine.decrypt(subjectId, ciphertext);
    }

    @Override
    public void deleteKey(SubjectId subjectId) {
      engine.deleteKey(subjectId);
    }

    @Override
    public boolean isKeyAvailable(SubjectId subjectId) {
      return engine.isKeyAvailable(subjectId);
    }
  }

  @Factory
  static class Engines {

    @Singleton
    @Requires(property = ENGINE_METHOD, value = "true")
    CryptoEngine engine() {
      return new InMemoryCryptoEngine();
    }

    @Singleton
    @Primary
    @Requires(property = PRIMARY_ENGINE, value = "true")
    CryptoEngine primaryEngine() {
      return new InMemoryCryptoEngine();
    }
  }

  @Factory
  static class DeadLetterStores {

    @Singleton
    @Requires(property = DEAD_LETTERS, value = "true")
    ProjectionDeadLetterStore declaredByItsInterface() {
      return new InMemoryProjectionDeadLetterStore();
    }

    @Singleton
    @Requires(property = DEAD_LETTERS, value = "true")
    InMemoryProjectionDeadLetterStore declaredByItsClass() {
      return new InMemoryProjectionDeadLetterStore();
    }

    @Singleton
    @Primary
    @Requires(property = PRIMARY_DEAD_LETTERS, value = "true")
    ProjectionDeadLetterStore primary() {
      return new InMemoryProjectionDeadLetterStore();
    }
  }

  /**
   * The integration's engine beside an application's: which type a bean method declares, and
   * whether the cache wraps the integration's engine, decides nothing.
   */
  @ParameterizedTest
  @CsvSource({
    ENGINE_METHOD + ", true",
    ENGINE_METHOD + ", false",
    ENGINE_CLASS + ", true",
    ENGINE_CLASS + ", false"
  })
  void twoEnginesOfDifferentDeclaredTypesAreRefused(
      String engine, String cached, @TempDir Path keys) {
    var configuration = withEngine(keys, cached, engine);
    var refusal =
        assertThrows(
            RuntimeException.class,
            () -> {
              try (var _ = ApplicationContext.run(configuration)) {
                // The start is refused: by the integration, or by the container for a bean that
                // is injected with the engine.
              }
            });
    String message = refusal.getMessage();
    assertTrue(message.contains("CryptoEngine"), message);
    assertTrue(
        message.contains("none is @Primary")
            || message.contains("Multiple possible bean candidates found"),
        message);
  }

  @ParameterizedTest
  @ValueSource(strings = {"true", "false"})
  void theApplicationsPrimaryEngineIsTaken(String cached, @TempDir Path keys) {
    try (var context = ApplicationContext.run(withEngine(keys, cached, PRIMARY_ENGINE))) {
      List<CryptoEngine> engines = List.copyOf(context.getBeansOfType(CryptoEngine.class));
      assertEquals(2, engines.size());
      assertInstanceOf(InMemoryCryptoEngine.class, PrimaryBean.cryptoEngine(engines, context, ""));
    }
  }

  private static Map<String, Object> withEngine(Path keys, String cached, String engine) {
    return Map.of(
        "streamrune.gdpr.snapshot-purge",
        "none",
        "streamrune.crypto.filesystem.enabled",
        "true",
        "streamrune.crypto.filesystem.key-directory",
        keys.toString(),
        "streamrune.crypto.cache.enabled",
        cached,
        engine,
        "true");
  }

  @Test
  void twoProjectionDeadLetterStoresAreRefusedUnlessOneIsPrimary() {
    try (var context = ApplicationContext.run(Map.of(DEAD_LETTERS, "true"))) {
      List<ProjectionDeadLetterStore> stores =
          List.copyOf(context.getBeansOfType(ProjectionDeadLetterStore.class));
      assertEquals(2, stores.size());
      var refusal =
          assertThrows(
              IllegalStateException.class,
              () -> new ProjectionFactory(context).resolveSingleDlq(stores));
      assertTrue(
          refusal.getMessage().startsWith("Multiple ProjectionDeadLetterStore beans"),
          refusal.getMessage());
    }
    try (var context =
        ApplicationContext.run(Map.of(DEAD_LETTERS, "true", PRIMARY_DEAD_LETTERS, "true"))) {
      List<ProjectionDeadLetterStore> stores =
          List.copyOf(context.getBeansOfType(ProjectionDeadLetterStore.class));
      assertEquals(3, stores.size());
      assertSame(
          context.getBean(ProjectionDeadLetterStore.class),
          new ProjectionFactory(context).resolveSingleDlq(stores));
    }
  }

  private static Part take(List<Part> parts, ApplicationContext context) {
    return PrimaryBean.of(parts, context, Part.class, count -> "several: " + count);
  }
}
