package org.streamrune.quarkus.graal;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.Set;
import java.util.StringJoiner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.streamrune.integration.tck.FlywayUnderTest;

/**
 * Checks the Flyway native-image metadata the Quarkus integration ships against the Flyway the
 * framework is built with and the one the Quarkus BOM manages, which an application runs when it
 * enforces that BOM or is built with Maven.
 *
 * <p>Schema auto-initialization runs Flyway inside the application, and Flyway reaches parts of
 * itself by name at run time: it finds its plugins with {@code ServiceLoader}, copies its
 * configuration extensions field by field, or through Jackson 3 when an application has it, and
 * instantiates its log creator from a class name. A native image can do each of those only for what
 * was registered at build time, and a Quarkus build registers none of it on its own: it switches
 * GraalVM's {@code ServiceLoader} registration off and does not apply the GraalVM
 * reachability-metadata repository. Without the registration the binary fails at startup inside
 * Flyway.
 *
 * <p>What Flyway needs is read from its jars, so an upgrade of Flyway or of the BOM that adds,
 * renames or removes one of those classes fails here instead of in an application's native binary.
 * The registration itself takes effect only in a native image, which the demo's native smoke test
 * builds and starts on an empty database.
 */
class FlywayNativeImageMetadataTest {

  private static final String DIRECTORY =
      "/META-INF/native-image/org.streamrune/streamrune-quarkus-flyway/";
  private static final String INSERT_ROW_LOCK = "org.flywaydb.core.internal.database.InsertRowLock";

  /**
   * {@code PluginRegister} loads every provider the service files name with {@code
   * ServiceLoader.load(Plugin.class)}, the PostgreSQL database type among them. {@code
   * ServiceLoader} instantiates a provider through its public no-argument constructor, and refuses
   * the whole lookup when a named provider cannot be loaded.
   */
  @ParameterizedTest
  @MethodSource("org.streamrune.integration.tck.FlywayUnderTest#all")
  void registersEveryFlywayPluginWithItsNoArgumentConstructor(FlywayUnderTest flyway)
      throws Exception {
    Map<String, JsonNode> registered = reflectionEntries();
    Set<String> plugins = flyway.plugins();

    assertThat(plugins)
        .contains(
            "org.flywaydb.database.postgresql.PostgreSQLDatabaseType",
            "org.flywaydb.core.internal.resource.CoreResourceTypeProvider");
    for (String plugin : plugins) {
      assertThat(flyway.type(plugin).getConstructor().getParameterCount()).isZero();
      assertThat(registered).as("reflection entry for the plugin %s", plugin).containsKey(plugin);
      assertThat(registersNoArgumentConstructor(registered.get(plugin)))
          .as("%s is registered with its no-argument constructor", plugin)
          .isTrue();
    }
  }

  /** {@code ServiceLoader} reads the provider names from this resource in the image. */
  @Test
  void registersTheServiceFileFlywayReadsItsPluginsFrom() throws Exception {
    JsonNode resources = metadata().path("resources");

    assertThat(resources).hasSize(1);
    assertThat(resources.get(0).path("glob").asText())
        .isEqualTo(FlywayUnderTest.PLUGIN_SERVICE_FILE);
    assertThat(resources.get(0).path("condition").isMissingNode()).isTrue();
  }

  /**
   * {@code PluginRegister#getCopy()} copies every configuration extension. An extension that
   * inherits {@code ConfigurationExtension#copy()} is copied reflectively: a new instance from
   * {@code getDeclaredConstructor()}, then {@code MergeUtils.copyModel}, which walks {@code
   * getDeclaredFields()} of the class and its superclasses. A native image answers that with no
   * fields for a class registered without them, and the copy silently loses the extension's
   * settings.
   */
  @ParameterizedTest
  @MethodSource("org.streamrune.integration.tck.FlywayUnderTest#all")
  void registersTheFieldsOfEveryConfigurationExtensionFlywayCopiesFieldByField(
      FlywayUnderTest flyway) throws Exception {
    Map<String, JsonNode> registered = reflectionEntries();
    Set<String> copied = flyway.reflectivelyCopiedExtensions();

    assertThat(copied)
        .contains(
            "org.flywaydb.database.postgresql.PostgreSQLConfigurationExtension",
            "org.flywaydb.core.api.migration.baseline.BaselineMigrationConfigurationExtension");
    for (String extension : copied) {
      assertThat(flyway.type(extension).getSuperclass())
          .as("%s declares all of its fields itself", extension)
          .isEqualTo(Object.class);
      assertThat(registered.get(extension).path("allDeclaredFields").asBoolean())
          .as("%s is registered with its declared fields", extension)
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
  void registersNothingButFlywaysPluginsTheirCopyAndTheLogCreator() throws Exception {
    Set<String> expected = new LinkedHashSet<>(Set.of(FlywayUnderTest.LOG_CREATOR));
    Set<String> copied = new LinkedHashSet<>();
    for (FlywayUnderTest flyway : FlywayUnderTest.all()) {
      try (flyway) {
        expected.addAll(flyway.plugins());
        expected.addAll(flyway.typesOfTheCopy());
        copied.addAll(flyway.reflectivelyCopiedExtensions());
      }
    }

    assertThat(reflectionEntries().keySet()).containsExactlyInAnyOrderElementsOf(expected);
    assertThat(reflectionEntries().values())
        .filteredOn(entry -> entry.path("allDeclaredFields").asBoolean())
        .extracting(entry -> entry.path("type").asText())
        .as("only a copied extension needs its fields")
        .containsExactlyInAnyOrderElementsOf(copied);
    for (JsonNode entry : metadata().path("reflection")) {
      assertThat(entry.path("condition").isMissingNode())
          .as("Flyway runs at startup, before a condition type is reached: %s", entry)
          .isTrue();
    }
  }

  /**
   * Quarkus initializes every class at image build time, and {@code InsertRowLock} keeps a {@link
   * Random} in a static field. Native-image refuses a {@code Random} in the image heap, so the
   * build fails unless the class is initialized at run time.
   */
  @ParameterizedTest
  @MethodSource("org.streamrune.integration.tck.FlywayUnderTest#all")
  void initializesFlywaysInsertRowLockAtRunTime(FlywayUnderTest flyway) throws Exception {
    Properties properties = new Properties();
    try (InputStream in = getClass().getResourceAsStream(DIRECTORY + "native-image.properties")) {
      assertThat(in).as("native-image.properties").isNotNull();
      properties.load(in);
    }

    assertThat(properties.getProperty("Args"))
        .isEqualTo("--initialize-at-run-time=" + INSERT_ROW_LOCK);
    assertThat(flyway.type(INSERT_ROW_LOCK).getDeclaredFields())
        .as("%s keeps a static Random", INSERT_ROW_LOCK)
        .anyMatch(FlywayNativeImageMetadataTest::isStaticRandom);
  }

  private static boolean isStaticRandom(Field field) {
    return Modifier.isStatic(field.getModifiers()) && field.getType() == Random.class;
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
    String resource = DIRECTORY + "reachability-metadata.json";
    try (InputStream in = getClass().getResourceAsStream(resource)) {
      assertThat(in).as(resource).isNotNull();
      return new ObjectMapper().readTree(in);
    }
  }
}
