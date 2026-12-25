package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.integration.tck.FlywayUnderTest;

/**
 * Checks the Flyway native-image metadata the Micronaut integration ships against the Flyway the
 * framework is built with and the one the Micronaut platform BOM manages, which an application runs
 * when it enforces that BOM or is built with Maven.
 *
 * <p>Schema auto-initialization runs Flyway inside the application, and Flyway reaches parts of
 * itself by name at run time: it copies its configuration extensions field by field, or through
 * Jackson 3 when an application has it, and instantiates its log creator from a class name. A
 * native image can do that only for what was registered at build time; without the fields the
 * binary stops at startup with a {@code MissingReflectionRegistrationError}. Flyway's plugins need
 * no entry: native-image registers the providers of a {@code ServiceLoader} lookup on its own.
 *
 * <p>What Flyway needs is read from its jars, so an upgrade of Flyway or of the BOM that adds,
 * renames or removes one of those classes fails here instead of in an application's native binary.
 * The registration itself takes effect only in a native image, which the demo's native smoke test
 * builds and starts on an empty database.
 */
class FlywayNativeImageMetadataTest {

  private static final String METADATA =
      "/META-INF/native-image/org.streamrune/streamrune-micronaut-flyway/reachability-metadata.json";

  /**
   * {@code PluginRegister#getCopy()} copies every configuration extension. An extension that
   * inherits {@code ConfigurationExtension#copy()} is copied reflectively: a new instance from
   * {@code getDeclaredConstructor()}, then {@code MergeUtils.copyModel}, which walks {@code
   * getDeclaredFields()} of the class and its superclasses.
   */
  @ParameterizedTest
  @MethodSource("org.streamrune.integration.tck.FlywayUnderTest#all")
  void registersEveryConfigurationExtensionFlywayCopiesFieldByField(FlywayUnderTest flyway)
      throws Exception {
    Map<String, JsonNode> registered = reflectionEntries();
    Set<String> copied = flyway.reflectivelyCopiedExtensions();

    assertThat(copied)
        .contains(
            "org.flywaydb.database.postgresql.PostgreSQLConfigurationExtension",
            "org.flywaydb.core.api.migration.baseline.BaselineMigrationConfigurationExtension");
    for (String extension : copied) {
      Class<?> type = flyway.type(extension);
      assertThat(type.getSuperclass())
          .as("%s declares all of its fields itself", extension)
          .isEqualTo(Object.class);
      assertThat(type.getDeclaredConstructor().getParameterCount()).isZero();
      assertThat(registered).as("reflection entry for %s", extension).containsKey(extension);
      assertThat(registered.get(extension).path("allDeclaredFields").asBoolean())
          .as("%s is registered with its declared fields", extension)
          .isTrue();
      assertThat(registersNoArgumentConstructor(registered.get(extension)))
          .as("%s is registered with its no-argument constructor", extension)
          .isTrue();
    }
  }

  /**
   * With Jackson 3 on the class path ({@code tools.jackson.databind.ObjectMapper}), {@code
   * ConfigurationExtension#copy()} writes the extension to JSON and reads it back instead of
   * copying its fields. Jackson then invokes the getter and the setter of every property, and those
   * of a Flyway type a property holds. A native image refuses the call for a method that is not
   * registered, and the application stops at startup.
   */
  @ParameterizedTest
  @MethodSource("org.streamrune.integration.tck.FlywayUnderTest#all")
  void registersTheAccessorsJacksonCopiesEveryConfigurationExtensionThrough(FlywayUnderTest flyway)
      throws Exception {
    Map<String, JsonNode> registered = reflectionEntries();
    Map<String, Set<String>> accessors = flyway.accessorsOfTheCopiedTypes();

    assertThat(accessors.keySet()).contains("org.flywaydb.database.postgresql.TransactionalModel");
    for (Map.Entry<String, Set<String>> copied : accessors.entrySet()) {
      JsonNode entry = registered.get(copied.getKey());
      assertThat(entry).as("reflection entry for %s", copied.getKey()).isNotNull();
      assertThat(registersNoArgumentConstructor(entry))
          .as("%s is registered with its no-argument constructor", copied.getKey())
          .isTrue();
      Set<String> methods = registeredMethods(entry);
      methods.remove("<init>()");
      assertThat(methods)
          .as("the accessors %s is registered with", copied.getKey())
          .isEqualTo(copied.getValue());
    }
  }

  /**
   * Flyway's plugin interfaces mark the methods that are no settings, {@code getNamespace()} among
   * them, with {@link JsonIgnore}. Jackson sees the mark only when it can list the interface's
   * methods; otherwise it takes {@code getNamespace()} for a property and calls it.
   */
  @ParameterizedTest
  @MethodSource("org.streamrune.integration.tck.FlywayUnderTest#all")
  void registersTheInterfacesOnWhichFlywayMarksWhatJacksonLeavesOut(FlywayUnderTest flyway)
      throws Exception {
    Set<String> interfaces = flyway.interfacesThatMarkIgnoredMethods();

    assertThat(interfaces)
        .containsExactlyInAnyOrder(
            FlywayUnderTest.CONFIGURATION_EXTENSION, "org.flywaydb.core.extensibility.Plugin");
    assertThat(reflectionEntries().keySet()).containsAll(interfaces);
  }

  /**
   * StreamRune tells Flyway to log through SLF4J ({@code ShippedMigrationSeries}), and {@code
   * LogFactory} instantiates the log creator for it from this class name, through {@code
   * getDeclaredConstructor()}.
   */
  @ParameterizedTest
  @MethodSource("org.streamrune.integration.tck.FlywayUnderTest#all")
  void registersFlywaysSlf4jLogCreatorWithItsNoArgumentConstructor(FlywayUnderTest flyway)
      throws Exception {
    Map<String, JsonNode> registered = reflectionEntries();
    Class<?> logCreator = flyway.type(FlywayUnderTest.LOG_CREATOR);

    assertThat(flyway.type("org.flywaydb.core.api.logging.LogCreator"))
        .isAssignableFrom(logCreator);
    assertThat(logCreator.getDeclaredConstructor().getParameterCount()).isZero();
    assertThat(registered).containsKey(FlywayUnderTest.LOG_CREATOR);
    assertThat(registersNoArgumentConstructor(registered.get(FlywayUnderTest.LOG_CREATOR)))
        .isTrue();
  }

  /** An entry for a class none of the versions has would register nothing. */
  @Test
  void registersNothingButWhatTheCopyOfTheExtensionsNeedsAndTheLogCreator() throws Exception {
    Set<String> expected = new LinkedHashSet<>(Set.of(FlywayUnderTest.LOG_CREATOR));
    for (FlywayUnderTest flyway : FlywayUnderTest.all()) {
      try (flyway) {
        expected.addAll(flyway.typesOfTheCopy());
      }
    }
    JsonNode metadata = metadata();

    assertThat(reflectionEntries().keySet()).containsExactlyInAnyOrderElementsOf(expected);
    for (JsonNode entry : metadata.path("reflection")) {
      assertThat(entry.path("condition").isMissingNode())
          .as("Flyway runs at startup, before a condition type is reached: %s", entry)
          .isTrue();
    }
    assertThat(metadata.path("resources").isMissingNode())
        .as("the resources Flyway reads are registered in resource-config.json")
        .isTrue();
  }

  private static boolean registersNoArgumentConstructor(JsonNode entry) {
    for (JsonNode method : entry.path("methods")) {
      if ("<init>".equals(method.path("name").asText())
          && method.path("parameterTypes").isArray()
          && method.path("parameterTypes").isEmpty()) {
        return true;
      }
    }
    return false;
  }

  private static Set<String> registeredMethods(JsonNode entry) {
    Set<String> signatures = new LinkedHashSet<>();
    for (JsonNode method : entry.path("methods")) {
      StringJoiner parameters = new StringJoiner(",", "(", ")");
      method.path("parameterTypes").forEach(parameter -> parameters.add(parameter.asText()));
      signatures.add(method.path("name").asText() + parameters);
    }
    return signatures;
  }

  private Map<String, JsonNode> reflectionEntries() throws IOException {
    Map<String, JsonNode> byType = new LinkedHashMap<>();
    for (JsonNode entry : metadata().path("reflection")) {
      assertThat(byType.put(entry.path("type").asText(), entry))
          .as("one entry per type: %s", entry)
          .isNull();
    }
    return byType;
  }

  private JsonNode metadata() throws IOException {
    try (InputStream in = getClass().getResourceAsStream(METADATA)) {
      assertThat(in).as(METADATA).isNotNull();
      return new ObjectMapper().readTree(in);
    }
  }
}
