package org.streamrune.quarkus.graal;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.classfile.ClassFile;
import java.lang.classfile.ClassModel;
import java.lang.ref.Cleaner;
import java.util.List;
import java.util.Properties;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.zip.ZipFile;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

/**
 * Checks that the classes of the PostgreSQL driver that keep a {@link Cleaner} are initialized at
 * run time in a native image.
 *
 * <p>Quarkus initializes every class at image build time, and native-image refuses a {@code
 * Cleaner} in the image heap, because its thread runs in the builder only. An application with
 * {@code quarkus-jdbc-postgresql} has the setting from there. An application on SQLite does not,
 * and its image holds the driver too, because the backend is a run-time setting.
 *
 * <p>The classes are read from the driver on the class path, so a driver upgrade that renames or
 * adds one fails here. Whether a whole image on SQLite builds is checked by the native smoke test
 * of the demo's notifications service.
 */
class PostgresDriverNativeImageTest {

  private static final String PROPERTIES =
      "/META-INF/native-image/org.streamrune/streamrune-quarkus-postgresql/native-image.properties";

  @Test
  void initializesEveryDriverClassThatKeepsACleanerAtRunTime() throws Exception {
    List<String> keepingACleaner = driverClassesThatKeepACleaner();

    assertThat(keepingACleaner).isNotEmpty();
    assertThat(args()).isEqualTo("--initialize-at-run-time=" + String.join(",", keepingACleaner));
  }

  private static String args() throws IOException {
    var properties = new Properties();
    try (InputStream in = PostgresDriverNativeImageTest.class.getResourceAsStream(PROPERTIES)) {
      assertThat(in).as(PROPERTIES).isNotNull();
      properties.load(in);
    }
    return properties.getProperty("Args");
  }

  /**
   * Reads the classes as this JVM loads them: the driver has some of them once per Java version.
   */
  private static List<String> driverClassesThatKeepACleaner() throws Exception {
    var driver =
        new File(
            PGSimpleDataSource.class.getProtectionDomain().getCodeSource().getLocation().toURI());
    try (var jar = new JarFile(driver, false, ZipFile.OPEN_READ, Runtime.version())) {
      return jar.versionedStream()
          .filter(entry -> entry.getName().endsWith(".class"))
          .map(entry -> parse(jar, entry))
          .filter(PostgresDriverNativeImageTest::keepsACleaner)
          .map(model -> model.thisClass().asInternalName().replace('/', '.'))
          .sorted()
          .toList();
    }
  }

  private static ClassModel parse(JarFile jar, JarEntry entry) {
    try (InputStream in = jar.getInputStream(entry)) {
      return ClassFile.of().parse(in.readAllBytes());
    } catch (IOException e) {
      throw new IllegalStateException(entry.getName(), e);
    }
  }

  private static boolean keepsACleaner(ClassModel model) {
    return model.fields().stream()
        .anyMatch(field -> field.fieldType().equalsString(Cleaner.class.descriptorString()));
  }
}
