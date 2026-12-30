package org.streamrune.core.release;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.jar.JarOutputStream;
import java.util.zip.ZipEntry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@code .github/scripts/check-signed-repository.sh}, which the Release workflow runs over the
 * signed repository before it hands the files out: a module that is incomplete, a file without a
 * good signature, a second key and another version each fail the release. The stand-in for {@code
 * gpg} reads the verdict and the key from the signature file.
 */
class SignedRepositoryScriptTest {

  private static final String SCRIPT = ".github/scripts/check-signed-repository.sh";

  private static final List<String> SUFFIXES =
      List.of(".pom", ".module", ".jar", "-sources.jar", "-javadoc.jar");

  @TempDir Path dir;

  private Path repository;

  private String keyId = "";

  @BeforeEach
  void aCompleteSignedRepository() throws IOException {
    Path bin = Files.createDirectory(dir.resolve("bin"));
    RepositoryScripts.executable(
        bin,
        "gpg",
        """
        for a in "$@"; do
          case "$a" in
            --import) cat > /dev/null; exit 0 ;;
            *.asc) read -r verdict key < "$a"; echo "[GNUPG:] $verdict 0 name"; echo "[GNUPG:] VALIDSIG $key 2027"; exit 0 ;;
          esac
        done
        """);
    RepositoryScripts.executable(bin, "gpgconf", "exit 0\n");
    repository = dir.resolve("m2");
    module("streamrune-core", "1.1.0");
    module("streamrune-runtime", "1.1.0");
    Files.writeString(
        repository.resolve("org/streamrune/streamrune-core/maven-metadata-local.xml"), "<x/>");
  }

  @Test
  void aCompleteRepositorySignedByOneKeyPassesAndNamesTheKey() {
    RepositoryScripts.Result result = check();

    assertThat(result.exitCode()).as(result.output()).isZero();
    assertThat(result.output()).contains("2 modules, 10 files, 0 problems.").endsWith("KEY1\n");
  }

  @Test
  void aFileWithoutASignatureIsNamed() throws IOException {
    Files.delete(file("streamrune-runtime", ".jar.asc"));

    assertRefused("streamrune-runtime/1.1.0/streamrune-runtime-1.1.0.jar has no signature.");
  }

  @Test
  void aSignatureThatIsNotGoodIsNamed() throws IOException {
    Files.writeString(file("streamrune-core", ".pom.asc"), "BADSIG KEY1\n");

    assertRefused("streamrune-core-1.1.0.pom is not a good one");
  }

  @Test
  void aSecondKeyIsRefused() throws IOException {
    Files.writeString(file("streamrune-core", ".pom.asc"), "GOODSIG KEY2\n");

    assertRefused("More than one key signed: ");
  }

  @Test
  void anIncompleteModuleIsRefused() throws IOException {
    Files.delete(file("streamrune-core", "-javadoc.jar"));

    assertRefused("streamrune-core has no streamrune-core-1.1.0-javadoc.jar.");
  }

  @Test
  void anotherVersionBesideTheReleaseIsRefused() throws IOException {
    module("streamrune-core", "1.0.0");

    assertRefused("streamrune-core holds the version 1.0.0, not only 1.1.0.");
  }

  @Test
  void anEmptyRepositoryIsRefused() throws IOException {
    repository = Files.createDirectory(dir.resolve("empty"));

    assertRefused("No module was published");
  }

  @Test
  void aMissingAndAnUnexpectedModuleAreRefused() throws IOException {
    module("streamrune-e2e", "1.1.0");
    Files.move(
        repository.resolve("org/streamrune/streamrune-runtime"), dir.resolve("streamrune-runtime"));

    assertRefused("The module streamrune-runtime is missing.");
    assertRefused("streamrune-e2e is not a module of this release.");
  }

  @Test
  void aSignedPomAndGradleMetadataOfAnotherVersionAreRefused() throws IOException {
    Files.writeString(file("streamrune-core", ".pom"), pom("streamrune-core", "1.0.0"));
    Files.writeString(
        file("streamrune-runtime", ".module"), metadata("streamrune-runtime", "1.2.0-SNAPSHOT"));

    assertRefused("The POM of streamrune-core names org.streamrune:streamrune-core:1.0.0");
    assertRefused("The Gradle metadata of streamrune-runtime names");
    assertRefused("streamrune-runtime-1.1.0.module names a snapshot.");
  }

  @Test
  void aSignedJarThatIsCutOffIsRefused() throws IOException {
    Path jar = file("streamrune-core", ".jar");
    byte[] whole = Files.readAllBytes(jar);
    Files.write(jar, Arrays.copyOf(whole, whole.length / 2));

    assertRefused("streamrune-core-1.1.0.jar is not a whole archive.");
  }

  @Test
  void aFileBesideTheModulesIsRefused() throws IOException {
    Files.writeString(repository.resolve("org/streamrune/loose.jar"), "x");

    assertRefused("org/streamrune/loose.jar belongs to no module at 1.1.0.");
  }

  @Test
  void aKeyOtherThanTheConfiguredOneIsRefused() {
    keyId = "KEY1";
    assertThat(check().exitCode()).isZero();

    keyId = "KEY2";
    assertRefused("The key KEY1 signed, not the one SIGNING_KEY_ID names (KEY2).");
  }

  @Test
  void withoutNamesTheModulesOfTheCheckoutAreExpected() {
    RepositoryScripts.Result result = check(repository.toString(), "1.1.0");

    assertThat(result.exitCode()).as(result.output()).isEqualTo(1);
    assertThat(result.output())
        .contains("The module streamrune-postgres is missing.")
        .contains("The module streamrune-spring-boot-starter is missing.")
        .doesNotContain("is not a module of this release");
  }

  private void assertRefused(String problem) {
    RepositoryScripts.Result result = check();
    assertThat(result.exitCode()).as(result.output()).isEqualTo(1);
    assertThat(result.output()).contains(problem);
  }

  private RepositoryScripts.Result check() {
    return check(repository.toString(), "1.1.0", "streamrune-core", "streamrune-runtime");
  }

  private RepositoryScripts.Result check(String... args) {
    String path = dir.resolve("bin") + File.pathSeparator + System.getenv("PATH");
    return RepositoryScripts.runScript(
        SCRIPT, dir, Map.of("PATH", path, "SIGNING_KEY", "key", "SIGNING_KEY_ID", keyId), args);
  }

  private Path file(String module, String suffix) {
    return repository.resolve("org/streamrune/" + module + "/1.1.0/" + module + "-1.1.0" + suffix);
  }

  private void module(String module, String version) throws IOException {
    Path target =
        Files.createDirectories(repository.resolve("org/streamrune/" + module + "/" + version));
    for (String suffix : SUFFIXES) {
      String name = module + "-" + version + suffix;
      if (suffix.endsWith(".jar")) {
        jar(target.resolve(name));
      } else if (suffix.equals(".pom")) {
        Files.writeString(target.resolve(name), pom(module, version));
      } else {
        Files.writeString(target.resolve(name), metadata(module, version));
      }
      Files.writeString(target.resolve(name + ".asc"), "GOODSIG KEY1\n");
    }
  }

  private static void jar(Path file) throws IOException {
    try (JarOutputStream jar = new JarOutputStream(Files.newOutputStream(file))) {
      jar.putNextEntry(new ZipEntry("META-INF/LICENSE"));
      jar.write("text".getBytes(StandardCharsets.UTF_8));
    }
  }

  private static String pom(String module, String version) {
    return """
        <project>
          <groupId>org.streamrune</groupId>
          <artifactId>%s</artifactId>
          <version>%s</version>
        </project>
        """
        .formatted(module, version);
  }

  private static String metadata(String module, String version) {
    return """
        {
          "component": {
            "group": "org.streamrune",
            "module": "%s",
            "version": "%s"
          }
        }
        """
        .formatted(module, version);
  }
}
