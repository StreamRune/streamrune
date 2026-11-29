package org.streamrune.core.release;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** {@link RepositoryWalk}, against a throwaway tree. */
class RepositoryWalkTest {

  @Test
  void generatedAndIgnoredDirectoriesAreNotEntered(@TempDir Path root) throws IOException {
    Path readme = write(root, "README.md");
    Path template = write(root, ".github/ISSUE_TEMPLATE/bug.md");
    Path nested = write(root, "m/docs/page.md");
    Path dotFile = write(root, "m/.gitignore");
    for (String skipped :
        List.of("build", "out", "reports", "node_modules", ".gradle", ".git", ".worktrees")) {
      write(root, skipped + "/at-the-root.md");
      write(root, "m/" + skipped + "/nested.md");
    }
    List<String> entered = new ArrayList<>();
    RepositoryWalk walk =
        new RepositoryWalk(root) {
          @Override
          public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
            FileVisitResult result = super.preVisitDirectory(dir, attrs);
            if (result == FileVisitResult.CONTINUE) {
              entered.add(root.relativize(dir).toString().replace('\\', '/'));
            }
            return result;
          }
        };

    Files.walkFileTree(root, walk);

    assertThat(walk.files()).containsExactlyInAnyOrder(readme, template, nested, dotFile);
    assertThat(entered)
        .containsExactlyInAnyOrder("", ".github", ".github/ISSUE_TEMPLATE", "m", "m/docs");
  }

  @Test
  void aDirectoryRemovedDuringTheWalkDoesNotFailIt(@TempDir Path root) throws IOException {
    Path parent = root.resolve("m");
    for (String name : List.of("a", "b", "c", "d")) {
      write(root, "m/" + name + "/deeper/page.md");
      write(root, "m/" + name + ".md");
    }
    // When the walk reaches the first entry of m, every other entry of m is deleted. The walker has
    // already read the listing that names them, so each one fails with NoSuchFileException: what a
    // sibling task of a parallel build does when it deletes a directory the walk has listed.
    List<Path> vanished = new ArrayList<>();
    RepositoryWalk walk =
        new RepositoryWalk(root) {
          private boolean deleted;

          @Override
          public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
            deleteSiblingsOnce(dir);
            return super.preVisitDirectory(dir, attrs);
          }

          @Override
          public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
            deleteSiblingsOnce(file);
            return super.visitFile(file, attrs);
          }

          @Override
          public FileVisitResult visitFileFailed(Path file, IOException exc) throws IOException {
            vanished.add(file);
            return super.visitFileFailed(file, exc);
          }

          private void deleteSiblingsOnce(Path entry) {
            if (!deleted && parent.equals(entry.getParent())) {
              deleted = true;
              deleteEverythingIn(parent, entry);
            }
          }
        };

    Files.walkFileTree(root, walk);

    assertThat(vanished)
        .as("the walk listed entries that were deleted before it reached them")
        .isNotEmpty();
    assertThat(walk.files()).isNotEmpty().isEqualTo(RepositoryWalk.regularFiles(root));
  }

  @Test
  void aDirectoryRemovedWhileItIsBeingReadDoesNotFailTheWalk(@TempDir Path root)
      throws IOException {
    write(root, "kept.md");
    Path doomed = write(root, "m/page.md").getParent();
    RepositoryWalk walk =
        new RepositoryWalk(root) {
          @Override
          public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
            // Removed after it was opened and before its listing is read.
            if (dir.equals(doomed)) {
              deleteTree(doomed);
            }
            return super.preVisitDirectory(dir, attrs);
          }
        };

    Files.walkFileTree(root, walk);

    assertThat(walk.files()).containsExactly(root.resolve("kept.md"));
  }

  @Test
  void aSymbolicLinkToAFileIsListed(@TempDir Path root) throws IOException {
    Path page = write(root, "docs/page.md");
    Path link = Files.createSymbolicLink(root.resolve("LINK.md"), page);
    Files.createSymbolicLink(root.resolve("DANGLING.md"), root.resolve("nowhere.md"));

    assertThat(RepositoryWalk.regularFiles(root)).containsExactly(link, page);
  }

  @Test
  void anEntryThatWasReplacedRatherThanRemovedIsStillListed(@TempDir Path root) throws IOException {
    Path replaced = write(root, "m/replaced.md");
    Path inside = write(root, "n/inside.md");
    RepositoryWalk walk = new RepositoryWalk(root);

    walk.visitFileFailed(replaced, new NoSuchFileException(replaced.toString()));
    walk.postVisitDirectory(inside.getParent(), new NoSuchFileException(inside.toString()));

    assertThat(walk.files()).containsExactly(replaced, inside);
  }

  @Test
  void everyOtherFailureAndAMissingRootStillFail(@TempDir Path root) throws IOException {
    Path file = write(root, "m/unreadable.md");
    RepositoryWalk walk = new RepositoryWalk(root);
    AccessDeniedException denied = new AccessDeniedException(file.toString());
    IOException broken = new IOException("directory iteration failed");

    assertThatThrownBy(() -> walk.visitFileFailed(file, denied)).isSameAs(denied);
    assertThatThrownBy(() -> walk.postVisitDirectory(file.getParent(), broken)).isSameAs(broken);
    assertThatThrownBy(() -> RepositoryWalk.regularFiles(root.resolve("gone")))
        .isInstanceOf(UncheckedIOException.class)
        .hasCauseInstanceOf(NoSuchFileException.class);
  }

  private static Path write(Path root, String relative) throws IOException {
    Path file = root.resolve(relative);
    Files.createDirectories(file.getParent());
    Files.writeString(file, "text\n");
    return file;
  }

  /** Deletes every entry of {@code dir} except {@code keep}, recursively. */
  private static void deleteEverythingIn(Path dir, Path keep) {
    try (Stream<Path> entries = Files.list(dir)) {
      entries.filter(e -> !e.equals(keep)).toList().forEach(RepositoryWalkTest::deleteTree);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void deleteTree(Path entry) {
    try (Stream<Path> tree = Files.walk(entry)) {
      for (Path path : tree.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(path);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
