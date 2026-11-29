package org.streamrune.core.release;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * The regular files of the repository, for the tests of this package, collected from a tree that
 * other tasks of the same build rewrite while it is walked.
 *
 * <p>Build output and the directories git ignores are not walked: sibling tasks create and delete
 * files under {@code build/} all the time. An entry reported missing after it was listed is
 * skipped, unless it exists again, in which case it was replaced and is walked. Every other {@link
 * IOException}, and a missing root, fail the walk.
 *
 * <p>One change goes unreported: a directory deleted and created again while its own listing is
 * being read can be read short, because neither macOS nor Linux fails that listing. No task of the
 * build replaces a directory the walk enters.
 */
class RepositoryWalk extends SimpleFileVisitor<Path> {

  /**
   * Build output and ignored directories that do not start with a dot. Every directory that does,
   * {@code .gradle} and {@code .git} among them, is skipped too, except {@code .github}.
   */
  private static final Set<String> SKIPPED = Set.of("build", "out", "reports", "node_modules");

  private final Path root;
  private final Set<Path> files = new TreeSet<>();

  RepositoryWalk(Path root) {
    this.root = root;
  }

  /** The regular files under {@code root}, sorted. */
  static List<Path> regularFiles(Path root) {
    RepositoryWalk walk = new RepositoryWalk(root);
    try {
      Files.walkFileTree(root, walk);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return walk.files();
  }

  /** The regular files this walk has visited, sorted. */
  List<Path> files() {
    return List.copyOf(files);
  }

  @Override
  public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
    if (dir.equals(root)) {
      return FileVisitResult.CONTINUE;
    }
    String name = dir.getFileName().toString();
    boolean skipped = SKIPPED.contains(name) || (name.startsWith(".") && !name.equals(".github"));
    return skipped ? FileVisitResult.SKIP_SUBTREE : FileVisitResult.CONTINUE;
  }

  @Override
  public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
    // A symbolic link to a file is read like the file it points to.
    if (attrs.isRegularFile() || Files.isRegularFile(file)) {
      files.add(file);
    }
    return FileVisitResult.CONTINUE;
  }

  /** Listed, then gone before its attributes could be read or its directory opened. */
  @Override
  public FileVisitResult visitFileFailed(Path file, IOException exc) throws IOException {
    return skipIfVanished(file, exc);
  }

  /** A directory whose listing failed part-way through. */
  @Override
  public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
    return exc == null ? FileVisitResult.CONTINUE : skipIfVanished(dir, exc);
  }

  private FileVisitResult skipIfVanished(Path path, IOException exc) throws IOException {
    if (!(exc instanceof NoSuchFileException) || path.equals(root)) {
      throw exc;
    }
    if (Files.exists(path, LinkOption.NOFOLLOW_LINKS)) {
      Files.walkFileTree(path, this);
    }
    return FileVisitResult.CONTINUE;
  }
}
