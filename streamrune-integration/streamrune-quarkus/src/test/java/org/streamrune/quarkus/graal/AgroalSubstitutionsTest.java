package org.streamrune.quarkus.graal;

import static org.assertj.core.api.Assertions.assertThat;

import com.oracle.svm.core.annotate.Substitute;
import com.oracle.svm.core.annotate.TargetClass;
import java.io.IOException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * The Agroal substitution keeps a native image without Agroal buildable. It works only while every
 * way into the classes that name Agroal types goes through the substituted class, while that class
 * names no Agroal type itself, and while the methods it replaces keep their signatures; the image
 * builder applies it, so a gap would otherwise surface only in a Quarkus native build of an
 * application without Agroal.
 */
class AgroalSubstitutionsTest {

  private static final String ACCESS = "org.streamrune.quarkus.AgroalAccess";

  /** The classes of this module whose bytecode names an Agroal type. */
  private static final Set<String> AGROAL_CLASSES =
      Set.of(
          "org.streamrune.quarkus.AgroalPoolSizes",
          "org.streamrune.quarkus.AgroalForgetListenPool",
          "org.streamrune.quarkus.AgroalForgetListenPool$ListenSettings");

  @Test
  void agroalIsOnThisClasspathSoTheSubstitutionDoesNotApply() {
    assertThat(new AgroalAbsent().getAsBoolean()).isFalse();
  }

  @Test
  void theSubstitutionTargetsTheAgroalAccessAndAppliesOnlyWithoutAgroal() {
    TargetClass target = Target_AgroalAccess.class.getAnnotation(TargetClass.class);

    assertThat(target.className()).isEqualTo(ACCESS);
    assertThat(target.onlyWith()).containsExactly(AgroalAbsent.class);
  }

  @Test
  void everyMethodOfTheAgroalAccessIsSubstitutedWithTheSameSignature() throws Exception {
    Class<?> access = Class.forName(ACCESS);
    List<Method> declared =
        Arrays.stream(access.getDeclaredMethods()).filter(method -> !method.isSynthetic()).toList();
    List<Method> replacements =
        Arrays.stream(Target_AgroalAccess.class.getDeclaredMethods())
            .filter(method -> method.isAnnotationPresent(Substitute.class))
            .toList();

    assertThat(replacements)
        .extracting(Method::getName)
        .containsExactlyInAnyOrderElementsOf(declared.stream().map(Method::getName).toList());
    for (Method replacement : replacements) {
      Method original =
          Arrays.stream(access.getDeclaredMethods())
              .filter(method -> method.getName().equals(replacement.getName()))
              .filter(
                  method ->
                      Arrays.equals(method.getParameterTypes(), replacement.getParameterTypes()))
              .findFirst()
              .orElseThrow(
                  () ->
                      new AssertionError(
                          "AgroalAccess has no method "
                              + replacement.getName()
                              + Arrays.toString(replacement.getParameterTypes())
                              + " for the substitute to replace"));
      assertThat(original.getReturnType()).isEqualTo(replacement.getReturnType());
      assertThat(Modifier.isStatic(original.getModifiers()))
          .isEqualTo(Modifier.isStatic(replacement.getModifiers()));
    }
  }

  @Test
  void onlyTheAgroalAccessLeadsToTheClassesThatNameAgroalTypes() throws Exception {
    Map<String, String> bytecode = mainClasses();

    Set<String> namingAgroal = new TreeSet<>();
    bytecode.forEach(
        (name, bytes) -> {
          if (bytes.contains("io/agroal/")) {
            namingAgroal.add(name);
          }
        });
    assertThat(namingAgroal)
        .as(
            "a class that names an Agroal type fails the native build of an application without"
                + " Agroal unless only the substituted AgroalAccess leads to it")
        .isEqualTo(new TreeSet<>(AGROAL_CLASSES));

    Set<String> leadingThere = new TreeSet<>();
    bytecode.forEach(
        (name, bytes) -> {
          if (AGROAL_CLASSES.contains(name)) {
            return;
          }
          for (String agroalClass : AGROAL_CLASSES) {
            if (bytes.contains(agroalClass.replace('.', '/'))) {
              leadingThere.add(name);
            }
          }
        });
    assertThat(leadingThere).containsExactly(ACCESS);
  }

  /** The main classes of this module, by name, each with its bytecode as ISO-8859-1 text. */
  private static Map<String, String> mainClasses()
      throws IOException, URISyntaxException, ClassNotFoundException {
    Path classes =
        Path.of(Class.forName(ACCESS).getProtectionDomain().getCodeSource().getLocation().toURI());
    Map<String, String> found = new TreeMap<>();
    List<Path> files = new ArrayList<>();
    try (Stream<Path> walk = Files.walk(classes)) {
      walk.filter(path -> path.toString().endsWith(".class")).forEach(files::add);
    }
    for (Path file : files) {
      String relative = classes.relativize(file).toString();
      String name =
          relative
              .substring(0, relative.length() - ".class".length())
              .replace(file.getFileSystem().getSeparator(), ".");
      found.put(name, new String(Files.readAllBytes(file), StandardCharsets.ISO_8859_1));
    }
    return found;
  }
}
