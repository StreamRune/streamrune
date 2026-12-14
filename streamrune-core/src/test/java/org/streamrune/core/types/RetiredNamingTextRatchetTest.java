package org.streamrune.core.types;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * Keeps the published text from describing command and saga names as a class: the guides, the
 * references, the READMEs and the javadoc of main sources must not say that a saga type is the
 * state's class name, that the dead-letter runner learns command types from deciders, that a saga
 * type comes from {@code SagaType.fromClass}, or give a saga key or correlation id without the saga
 * type. The text is read with its line breaks and comment markers folded into single spaces, so a
 * phrase a reflow broke across two lines is still found. {@code CHANGELOG.md} is not read: it names
 * what was removed.
 */
class RetiredNamingTextRatchetTest {

  /** The retired phrases, as expressions over text whose whitespace is folded to one space. */
  private static final List<Pattern> RETIRED =
      List.of(
          Pattern.compile("saga state's fully[- ]qualified class name"),
          Pattern.compile("saga type[^.]{0,80}fully[- ]qualified class name"),
          Pattern.compile("learns command types"),
          Pattern.compile("SagaType\\.fromClass"),
          Pattern.compile("streamrune:saga:<sagaId>"),
          Pattern.compile("saga:<(?:id|sagaId)>:"));

  private static final Set<String> PRUNED =
      Set.of(
          "build",
          "out",
          ".git",
          ".gradle",
          ".idea",
          ".vscode",
          "node_modules",
          "test",
          "scratchpad",
          "spikes",
          "graal-report",
          "graal-report-aes",
          ".boost",
          ".kotlin");

  private static final Pattern COMMENT_MARKERS =
      Pattern.compile("(?m)^\\s*(?:/\\*\\*|\\*/|\\*|//)");

  @Test
  void noPublishedTextUsesARetiredNamingPhrase() {
    Path root = repositoryRoot();
    List<String> problems = new ArrayList<>();
    for (Path file : publishedText(root)) {
      String folded;
      try {
        folded =
            COMMENT_MARKERS.matcher(Files.readString(file)).replaceAll(" ").replaceAll("\\s+", " ");
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
      for (Pattern retired : RETIRED) {
        var match = retired.matcher(folded);
        if (match.find()) {
          problems.add(root.relativize(file) + ": " + match.group());
        }
      }
    }
    assertTrue(problems.isEmpty(), "retired naming phrases:\n  " + String.join("\n  ", problems));
  }

  /** The {@code .md} files except the changelog, and the {@code .java} files of main sources. */
  private static List<Path> publishedText(Path root) {
    List<Path> files = new ArrayList<>();
    try {
      Files.walkFileTree(
          root,
          new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
              Path name = dir.getFileName();
              return name != null && !dir.equals(root) && PRUNED.contains(name.toString())
                  ? FileVisitResult.SKIP_SUBTREE
                  : FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
              String name = file.getFileName().toString();
              if (name.endsWith(".md") && !name.equals("CHANGELOG.md")
                  || name.endsWith(".java") && file.toString().contains("/src/main/java/")) {
                files.add(file);
              }
              return FileVisitResult.CONTINUE;
            }
          });
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return files;
  }

  private static Path repositoryRoot() {
    Path dir = Path.of("").toAbsolutePath();
    while (dir != null && !Files.exists(dir.resolve("settings.gradle.kts"))) {
      dir = dir.getParent();
    }
    if (dir == null) {
      throw new IllegalStateException("cannot locate the repository root");
    }
    return dir;
  }
}
