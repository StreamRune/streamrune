package org.streamrune.micronaut;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Checks the Flyway native-image metadata the Micronaut integration ships against the Flyway on the
 * class path.
 *
 * <p>Schema auto-initialization runs Flyway inside the application, and Flyway reaches parts of
 * itself by name at run time: it copies its configuration extensions field by field, or through
 * Jackson 3 when an application has it, and instantiates its log creator from a class name. A
 * native image can do that only for what was registered at build time; without the fields the
 * binary stops at startup with a {@code MissingReflectionRegistrationError}. Flyway's plugins need
 * no entry: native-image registers the providers of a {@code ServiceLoader} lookup on its own.
 *
 * <p>What Flyway needs is read from the class path, so a Flyway upgrade that adds, renames or
 * removes one of those classes fails here instead of in an application's native binary. The
 * registration itself takes effect only in a native image, which the demo's native smoke test
 * builds and starts on an empty database.
 */
class FlywayNativeImageMetadataTest {

  private static final String METADATA =
      "/META-INF/native-image/org.streamrune/streamrune-micronaut-flyway/reachability-metadata.json";
  private static final String PLUGIN_SERVICE_FILE =
      "META-INF/services/org.flywaydb.core.extensibility.Plugin";
  private static final String CONFIGURATION_EXTENSION =
      "org.flywaydb.core.extensibility.ConfigurationExtension";
  private static final String LOG_CREATOR =
      "org.flywaydb.core.internal.logging.slf4j.Slf4jLogCreator";

  /**
   * {@code PluginRegister#getCopy()} copies every configuration extension. An extension that
   * inherits {@code ConfigurationExtension#copy()} is copied reflectively: a new instance from
   * {@code getDeclaredConstructor()}, then {@code MergeUtils.copyModel}, which walks {@code
   * getDeclaredFields()} of the class and its superclasses.
   */
  @Test
  void registersEveryConfigurationExtensionFlywayCopiesFieldByField() throws Exception {
    Map<String, JsonNode> registered = reflectionEntries();
    Set<String> copied = reflectivelyCopiedConfigurationExtensions();

    assertThat(copied)
        .contains(
            "org.flywaydb.database.postgresql.PostgreSQLConfigurationExtension",
            "org.flywaydb.core.api.migration.baseline.BaselineMigrationConfigurationExtension");
    for (String extension : copied) {
      Class<?> type = Class.forName(extension);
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
  @Test
  void registersTheAccessorsJacksonCopiesEveryConfigurationExtensionThrough() throws Exception {
    Map<String, JsonNode> registered = reflectionEntries();
    Map<Class<?>, Set<String>> accessors = accessorsOfTheCopiedTypes();

    assertThat(accessors.keySet())
        .extracting(Class::getName)
        .contains("org.flywaydb.database.postgresql.TransactionalModel");
    for (Map.Entry<Class<?>, Set<String>> copied : accessors.entrySet()) {
      JsonNode entry = registered.get(copied.getKey().getName());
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
  @Test
  void registersTheInterfacesOnWhichFlywayMarksWhatJacksonLeavesOut() throws Exception {
    Set<String> interfaces = interfacesThatMarkIgnoredMethods();

    assertThat(interfaces)
        .containsExactlyInAnyOrder(
            CONFIGURATION_EXTENSION, "org.flywaydb.core.extensibility.Plugin");
    assertThat(reflectionEntries().keySet()).containsAll(interfaces);
  }

  /**
   * StreamRune tells Flyway to log through SLF4J ({@code ShippedMigrationSeries}), and {@code
   * LogFactory} instantiates the log creator for it from this class name, through {@code
   * getDeclaredConstructor()}.
   */
  @Test
  void registersFlywaysSlf4jLogCreatorWithItsNoArgumentConstructor() throws Exception {
    Map<String, JsonNode> registered = reflectionEntries();
    Class<?> logCreator = Class.forName(LOG_CREATOR);

    assertThat(Class.forName("org.flywaydb.core.api.logging.LogCreator"))
        .isAssignableFrom(logCreator);
    assertThat(logCreator.getDeclaredConstructor().getParameterCount()).isZero();
    assertThat(registered).containsKey(LOG_CREATOR);
    assertThat(registersNoArgumentConstructor(registered.get(LOG_CREATOR))).isTrue();
  }

  /** An entry for a class Flyway renamed or dropped would register nothing. */
  @Test
  void registersNothingButWhatTheCopyOfTheExtensionsNeedsAndTheLogCreator() throws Exception {
    Set<String> expected = typesOfTheCopy();
    expected.add(LOG_CREATOR);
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

  /**
   * Per type Jackson copies a configuration extension through, the getter and setter signatures of
   * its properties: the extensions, and the Flyway types their properties hold.
   */
  private Map<Class<?>, Set<String>> accessorsOfTheCopiedTypes() throws Exception {
    Map<Class<?>, Set<String>> accessors = new LinkedHashMap<>();
    Deque<Class<?>> open = new ArrayDeque<>();
    for (String extension : reflectivelyCopiedConfigurationExtensions()) {
      open.add(Class.forName(extension));
    }
    while (!open.isEmpty()) {
      Class<?> type = open.remove();
      if (accessors.containsKey(type)) {
        continue;
      }
      Set<String> signatures = new LinkedHashSet<>();
      for (Method getter : type.getMethods()) {
        String property = propertyRead(getter);
        if (property == null || isIgnoredByJackson(type, getter)) {
          continue;
        }
        Class<?> value = getter.getReturnType();
        signatures.add(getter.getName() + "()");
        signatures.add(
            type.getMethod("set" + property, value).getName() + "(" + value.getName() + ")");
        if (value.getName().startsWith("org.flywaydb.")) {
          open.add(value);
        }
      }
      accessors.put(type, signatures);
    }
    return accessors;
  }

  /** The property a getter reads, with its first letter in upper case; {@code null} for others. */
  private static String propertyRead(Method method) {
    if (method.getParameterCount() != 0
        || method.getDeclaringClass() == Object.class
        || Modifier.isStatic(method.getModifiers())) {
      return null;
    }
    String name = method.getName();
    if (name.startsWith("get") && name.length() > 3) {
      return name.substring(3);
    }
    if (name.startsWith("is") && name.length() > 2 && method.getReturnType() == boolean.class) {
      return name.substring(2);
    }
    return null;
  }

  /** Whether the method, or the interface method it implements, is marked {@link JsonIgnore}. */
  private static boolean isIgnoredByJackson(Class<?> type, Method method) {
    return Stream.concat(Stream.of(type), allInterfaces(type))
        .flatMap(declaring -> Stream.of(declaring.getDeclaredMethods()))
        .anyMatch(
            declared ->
                declared.getName().equals(method.getName())
                    && declared.getParameterCount() == 0
                    && declared.isAnnotationPresent(JsonIgnore.class));
  }

  private Set<String> interfacesThatMarkIgnoredMethods() throws Exception {
    Set<String> marking = new LinkedHashSet<>();
    for (String extension : reflectivelyCopiedConfigurationExtensions()) {
      allInterfaces(Class.forName(extension))
          .filter(
              type ->
                  Stream.of(type.getDeclaredMethods())
                      .anyMatch(method -> method.isAnnotationPresent(JsonIgnore.class)))
          .forEach(type -> marking.add(type.getName()));
    }
    return marking;
  }

  private static Stream<Class<?>> allInterfaces(Class<?> type) {
    return Stream.of(type.getInterfaces())
        .flatMap(parent -> Stream.concat(Stream.of(parent), allInterfaces(parent)));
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

  /** The types registered for the copy: the extensions, what they hold and their interfaces. */
  private Set<String> typesOfTheCopy() throws Exception {
    Set<String> types = interfacesThatMarkIgnoredMethods();
    accessorsOfTheCopiedTypes().keySet().forEach(type -> types.add(type.getName()));
    return types;
  }

  /** The plugins among those on the class path that inherit the reflective copy. */
  private Set<String> reflectivelyCopiedConfigurationExtensions() throws Exception {
    Class<?> configurationExtension = Class.forName(CONFIGURATION_EXTENSION);
    Set<String> copied = new LinkedHashSet<>();
    for (String plugin : pluginsOnTheClassPath()) {
      Class<?> type = Class.forName(plugin);
      if (configurationExtension.isAssignableFrom(type)
          && type.getMethod("copy").getDeclaringClass() == configurationExtension) {
        copied.add(plugin);
      }
    }
    return copied;
  }

  /** Every provider named by a Flyway plugin service file on the class path. */
  private Set<String> pluginsOnTheClassPath() throws IOException {
    Set<String> plugins = new LinkedHashSet<>();
    for (URL url :
        Collections.list(getClass().getClassLoader().getResources(PLUGIN_SERVICE_FILE))) {
      try (BufferedReader reader =
          new BufferedReader(new InputStreamReader(url.openStream(), StandardCharsets.UTF_8))) {
        for (String line = reader.readLine(); line != null; line = reader.readLine()) {
          int comment = line.indexOf('#');
          String provider = (comment < 0 ? line : line.substring(0, comment)).strip();
          if (!provider.isEmpty()) {
            plugins.add(provider);
          }
        }
      }
    }
    return plugins;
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
