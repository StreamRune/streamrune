package org.streamrune.integration.tck;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

/**
 * One version of Flyway, and what it reaches by name at run time: the native-image metadata of an
 * integration has to register that.
 *
 * <p>An application runs the version its build resolves, which is not always the one the framework
 * is built with: an enforced framework BOM, or Maven's {@code dependencyManagement}, takes the
 * version that BOM manages. {@link #all()} returns both. JUnit closes one that is the argument of a
 * parameterized test.
 */
public final class FlywayUnderTest implements AutoCloseable {

  /** The interface of a plugin that holds settings, which Flyway copies with its configuration. */
  public static final String CONFIGURATION_EXTENSION =
      "org.flywaydb.core.extensibility.ConfigurationExtension";

  /** The log creator StreamRune names to Flyway. */
  public static final String LOG_CREATOR =
      "org.flywaydb.core.internal.logging.slf4j.Slf4jLogCreator";

  /** The {@code ServiceLoader} file that names Flyway's plugins. */
  public static final String PLUGIN_SERVICE_FILE =
      "META-INF/services/org.flywaydb.core.extensibility.Plugin";

  /** A system property per BOM: the prefix and the BOM's name, with the jars of its Flyway. */
  private static final String MANAGED = "streamrune.test.managed-flyway.";

  private final String origin;
  private final ClassLoader loader;

  private FlywayUnderTest(String origin, ClassLoader loader) {
    this.origin = origin;
    this.loader = loader;
  }

  /**
   * The Flyway on the class path of the tests, and the one of each BOM the module's build resolves
   * and passes to its tests.
   *
   * @return at least two
   */
  public static List<FlywayUnderTest> all() {
    var flyways = new ArrayList<FlywayUnderTest>();
    flyways.add(new FlywayUnderTest("the framework", FlywayUnderTest.class.getClassLoader()));
    new TreeMap<>(System.getProperties())
        .forEach(
            (key, jars) -> {
              if (key.toString().startsWith(MANAGED)) {
                flyways.add(
                    new FlywayUnderTest(
                        key.toString().substring(MANAGED.length()), isolated(jars.toString())));
              }
            });
    if (flyways.size() < 2) {
      throw new IllegalStateException("the build passes no Flyway of a BOM: no " + MANAGED + "*");
    }
    return flyways;
  }

  /** Loads Flyway from {@code jars} alone, and everything else as the tests do. */
  private static ClassLoader isolated(String jars) {
    URL[] urls =
        Stream.of(jars.split(File.pathSeparator))
            .map(
                jar -> {
                  try {
                    return new File(jar).toURI().toURL();
                  } catch (IOException e) {
                    throw new IllegalStateException(e);
                  }
                })
            .toArray(URL[]::new);
    return new URLClassLoader(urls, FlywayUnderTest.class.getClassLoader()) {
      @Override
      protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (!name.startsWith("org.flywaydb.")) {
          return super.loadClass(name, resolve);
        }
        synchronized (getClassLoadingLock(name)) {
          Class<?> loaded = findLoadedClass(name);
          return loaded != null ? loaded : findClass(name);
        }
      }

      @Override
      public URL getResource(String name) {
        return findResource(name);
      }

      @Override
      public Enumeration<URL> getResources(String name) throws IOException {
        return findResources(name);
      }
    };
  }

  /**
   * The class of this Flyway with the given name.
   *
   * @param name the class name
   * @return the class, not initialized
   * @throws ClassNotFoundException if this version has none
   */
  public Class<?> type(String name) throws ClassNotFoundException {
    return Class.forName(name, false, loader);
  }

  /**
   * The provider names in the service files of its jars.
   *
   * @return the plugin classes
   * @throws IOException if a service file cannot be read
   */
  public Set<String> plugins() throws IOException {
    Set<String> plugins = new LinkedHashSet<>();
    for (URL url : Collections.list(loader.getResources(PLUGIN_SERVICE_FILE))) {
      try (InputStream in = url.openStream()) {
        new String(in.readAllBytes(), StandardCharsets.UTF_8)
            .lines()
            .map(line -> line.replaceFirst("#.*", "").strip())
            .filter(provider -> !provider.isEmpty())
            .forEach(plugins::add);
      }
    }
    return plugins;
  }

  /**
   * The configuration extensions among its plugins that inherit {@code
   * ConfigurationExtension#copy()}, which copies them reflectively.
   *
   * @return the class names
   * @throws Exception if Flyway cannot be read
   */
  public Set<String> reflectivelyCopiedExtensions() throws Exception {
    Class<?> configurationExtension = type(CONFIGURATION_EXTENSION);
    Set<String> copied = new LinkedHashSet<>();
    for (String plugin : plugins()) {
      Class<?> type = type(plugin);
      if (configurationExtension.isAssignableFrom(type)
          && type.getMethod("copy").getDeclaringClass() == configurationExtension) {
        copied.add(plugin);
      }
    }
    return copied;
  }

  /**
   * Per type Jackson copies a configuration extension through, the getter and setter signatures of
   * its properties: the extensions, and the Flyway types their properties hold.
   *
   * @return the signatures by class name
   * @throws Exception if Flyway cannot be read
   */
  public Map<String, Set<String>> accessorsOfTheCopiedTypes() throws Exception {
    Map<String, Set<String>> accessors = new LinkedHashMap<>();
    Deque<String> open = new ArrayDeque<>(reflectivelyCopiedExtensions());
    while (!open.isEmpty()) {
      Class<?> type = type(open.remove());
      if (accessors.containsKey(type.getName())) {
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
          open.add(value.getName());
        }
      }
      accessors.put(type.getName(), signatures);
    }
    return accessors;
  }

  /**
   * The interfaces of the copied extensions that mark a method with {@link JsonIgnore}.
   *
   * @return the class names
   * @throws Exception if Flyway cannot be read
   */
  public Set<String> interfacesThatMarkIgnoredMethods() throws Exception {
    Set<String> marking = new LinkedHashSet<>();
    for (String extension : reflectivelyCopiedExtensions()) {
      allInterfaces(type(extension))
          .filter(
              type ->
                  Stream.of(type.getDeclaredMethods())
                      .anyMatch(method -> method.isAnnotationPresent(JsonIgnore.class)))
          .forEach(type -> marking.add(type.getName()));
    }
    return marking;
  }

  /**
   * The types the copy needs: the extensions, what they hold and their interfaces.
   *
   * @return the class names
   * @throws Exception if Flyway cannot be read
   */
  public Set<String> typesOfTheCopy() throws Exception {
    Set<String> types = interfacesThatMarkIgnoredMethods();
    types.addAll(accessorsOfTheCopiedTypes().keySet());
    return types;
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

  private static Stream<Class<?>> allInterfaces(Class<?> type) {
    return Stream.of(type.getInterfaces())
        .flatMap(parent -> Stream.concat(Stream.of(parent), allInterfaces(parent)));
  }

  /** Closes the jars of a Flyway that comes from a BOM; the class path of the tests stays open. */
  @Override
  public void close() throws IOException {
    if (loader instanceof URLClassLoader jars && jars != FlywayUnderTest.class.getClassLoader()) {
      jars.close();
    }
  }

  /** The version and where it comes from, for the name of a test. */
  @Override
  public String toString() {
    try (InputStream in = loader.getResourceAsStream("org/flywaydb/core/internal/version.txt")) {
      return "Flyway "
          + new String(in.readAllBytes(), StandardCharsets.UTF_8).strip()
          + " of "
          + origin;
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
