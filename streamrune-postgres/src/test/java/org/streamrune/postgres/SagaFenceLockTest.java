package org.streamrune.postgres;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.SagaType;

/** The keys of the saga fence lock and of the idempotency key's lock. */
class SagaFenceLockTest {

  /**
   * The event store and the saga store compute the key independently, also in two versions of an
   * application during a rolling deployment: the hash is a protocol and must not change.
   */
  @Test
  void theKeyIsAFixedFunctionOfTheSagaTypeAndId() {
    assertEquals(0x53524746, SagaFenceLock.CLASS_ID);
    assertEquals(
        1173324710, SagaFenceLock.objectId(SagaType.of("fence.Saga"), SagaId.of("saga-1")));
    assertNotEquals(
        SagaFenceLock.objectId(SagaType.of("fence.Saga"), SagaId.of("saga-1")),
        SagaFenceLock.objectId(SagaType.of("fence.Other"), SagaId.of("saga-1")),
        "the type is part of the key");
  }

  /** Appends under one key meet on this lock, also across two versions of an application. */
  @Test
  void theInboxKeyLockIsAFixedFunctionOfTheKey() {
    assertEquals(0x5352494B, SagaFenceLock.INBOX_CLASS_ID);
    assertEquals(0xE3069283, SagaFenceLock.objectId(IdempotencyKey.of("123456789")));
    assertNotEquals(
        SagaFenceLock.objectId(IdempotencyKey.of("key-č")),
        SagaFenceLock.objectId(IdempotencyKey.of("key-c")));
  }

  /** An append only tries its two locks, and they live in two classes. */
  @Test
  void theAppendTriesItsLocksInTwoClasses() {
    assertEquals(
        "pg_try_advisory_xact_lock(1397901643, ?)", SagaFenceLock.TRY_LOCK_KEY, "the key's lock");
    assertEquals(
        "pg_try_advisory_xact_lock_shared(1397901126, ?)",
        SagaFenceLock.TRY_LOCK_SHARED,
        "the saga's fence lock");
  }

  /**
   * The exclusive lock's statement, as the saga store sends it: the isolation pin first, the
   * transaction's idle bound when the row-write bound is set, the lock last — one round trip.
   */
  @Test
  void theExclusiveLockStatementPinsTheIsolationBoundsTheIdleTimeAndLocks() throws Exception {
    SagaType type = SagaType.of("fence.Saga");
    SagaId id = SagaId.of("saga-1");
    String lock = "SELECT pg_advisory_xact_lock(1397901126, 1173324710)";

    Connection bounded = mock(Connection.class);
    Statement boundedStatement = mock(Statement.class);
    when(bounded.createStatement()).thenReturn(boundedStatement);
    SagaFenceLock.lockExclusive(bounded, type, id, StatementTimeout.of(Duration.ofMillis(5000)));
    verify(boundedStatement)
        .execute(
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;"
                + " SET LOCAL idle_in_transaction_session_timeout = 5000; "
                + lock);
    verify(boundedStatement).setQueryTimeout(5);

    Connection unbounded = mock(Connection.class);
    Statement unboundedStatement = mock(Statement.class);
    when(unbounded.createStatement()).thenReturn(unboundedStatement);
    SagaFenceLock.lockExclusive(unbounded, type, id, StatementTimeout.DISABLED);
    verify(unboundedStatement).execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED; " + lock);
    verify(unboundedStatement, never()).setQueryTimeout(org.mockito.ArgumentMatchers.anyInt());
  }

  /**
   * No other main source takes a two-key advisory lock, so nothing else can meet these locks' key
   * space; one-key locks ({@code pg_advisory_xact_lock(bigint)}) live in a separate space.
   */
  @Test
  void onlyTheSagaFenceTakesATwoKeyAdvisoryLock() {
    Pattern twoKeyLock =
        Pattern.compile("pg_(?:try_)?advisory_(?:xact_)?lock(?:_shared)?\\s*\\([^(),]*,");
    List<String> others = new ArrayList<>();
    for (Path file : mainSources()) {
      if ("SagaFenceLock.java".equals(file.getFileName().toString())) {
        continue;
      }
      if (twoKeyLock.matcher(read(file)).find()) {
        others.add(file.toString());
      }
    }
    assertTrue(others.isEmpty(), "two-key advisory locks outside SagaFenceLock: " + others);
  }

  private static List<Path> mainSources() {
    Path root = Path.of("").toAbsolutePath();
    while (!Files.exists(root.resolve("settings.gradle.kts"))) {
      root = root.getParent();
    }
    List<Path> sources = mainSources(new MainSourceWalk(root));
    assertTrue(
        sources.stream().anyMatch(file -> file.endsWith("SagaFenceLock.java")),
        "the walk of " + root + " did not reach the main sources");
    return sources;
  }

  private static List<Path> mainSources(MainSourceWalk walk) {
    try {
      Files.walkFileTree(walk.root, walk);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return List.copyOf(walk.sources);
  }

  /**
   * Every main source and SQL file under the root. Build output and dot directories are not walked:
   * sibling tasks of a parallel build create and delete files under {@code build/} all the time. An
   * entry reported missing after it was listed is skipped, unless it exists again, in which case it
   * was replaced and is walked. Every other I/O failure, and a missing root, fail the walk. One
   * change goes unreported: a directory deleted and created again while its own listing is being
   * read can be read short, because neither macOS nor Linux fails that listing. No task of the
   * build replaces a directory the walk enters.
   */
  private static class MainSourceWalk extends SimpleFileVisitor<Path> {

    private final Path root;
    private final Set<Path> sources = new TreeSet<>();

    MainSourceWalk(Path root) {
      this.root = root;
    }

    @Override
    public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attrs) {
      if (directory.equals(root)) {
        return FileVisitResult.CONTINUE;
      }
      String name = directory.getFileName().toString();
      return name.equals("build") || name.startsWith(".")
          ? FileVisitResult.SKIP_SUBTREE
          : FileVisitResult.CONTINUE;
    }

    @Override
    public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
      String path = file.toString().replace('\\', '/');
      if (path.contains("/src/main/") && (path.endsWith(".java") || path.endsWith(".sql"))) {
        sources.add(file);
      }
      return FileVisitResult.CONTINUE;
    }

    @Override
    public FileVisitResult visitFileFailed(Path file, IOException exc) throws IOException {
      return skipIfVanished(file, exc);
    }

    @Override
    public FileVisitResult postVisitDirectory(Path directory, IOException exc) throws IOException {
      return exc == null ? FileVisitResult.CONTINUE : skipIfVanished(directory, exc);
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

  @Test
  void aDirectoryRemovedDuringTheSourceWalkDoesNotFailIt(@TempDir Path root) throws IOException {
    for (String module : List.of("a", "b", "c")) {
      Path source = root.resolve(module + "/src/main/java/Source.java");
      Files.createDirectories(source.getParent());
      Files.writeString(source, "class Source {}\n");
    }
    // When the walk enters the first module, the other two are deleted: the listing of the root
    // that names them has been read already.
    List<Path> vanished = new ArrayList<>();
    MainSourceWalk walk =
        new MainSourceWalk(root) {
          private Path survivor;

          @Override
          public FileVisitResult preVisitDirectory(Path directory, BasicFileAttributes attrs) {
            if (survivor == null && root.equals(directory.getParent())) {
              survivor = directory;
              for (String module : List.of("a", "b", "c")) {
                if (!root.resolve(module).equals(survivor)) {
                  deleteTree(root.resolve(module));
                }
              }
            }
            return super.preVisitDirectory(directory, attrs);
          }

          @Override
          public FileVisitResult visitFileFailed(Path file, IOException exc) throws IOException {
            vanished.add(file);
            return super.visitFileFailed(file, exc);
          }
        };

    List<Path> sources = mainSources(walk);

    assertEquals(2, vanished.size(), "the walk listed the two modules that were deleted");
    assertEquals(1, sources.size(), sources.toString());
    assertTrue(Files.exists(sources.getFirst()), sources.toString());
  }

  @Test
  void theSourceWalkStillListsASourceThatWasReplacedRatherThanRemoved(@TempDir Path root)
      throws IOException {
    Path replaced = root.resolve("a/src/main/java/Replaced.java");
    Files.createDirectories(replaced.getParent());
    Files.writeString(replaced, "class Replaced {}\n");
    MainSourceWalk walk = new MainSourceWalk(root);

    walk.visitFileFailed(replaced, new NoSuchFileException(replaced.toString()));

    assertEquals(Set.of(replaced), walk.sources);
  }

  @Test
  void theSourceWalkFailsOnEveryOtherFailureAndOnAMissingRoot(@TempDir Path root)
      throws IOException {
    Path file = Files.writeString(root.resolve("unreadable.sql"), "select 1;\n");
    MainSourceWalk walk = new MainSourceWalk(root);
    AccessDeniedException denied = new AccessDeniedException(file.toString());
    IOException broken = new IOException("directory iteration failed");

    assertSame(
        denied,
        assertThrows(AccessDeniedException.class, () -> walk.visitFileFailed(file, denied)));
    assertSame(
        broken, assertThrows(IOException.class, () -> walk.postVisitDirectory(root, broken)));
    UncheckedIOException rootGone =
        assertThrows(
            UncheckedIOException.class,
            () -> mainSources(new MainSourceWalk(root.resolve("gone"))));
    assertInstanceOf(NoSuchFileException.class, rootGone.getCause());
  }

  private static void deleteTree(Path directory) {
    try (Stream<Path> tree = Files.walk(directory)) {
      for (Path path : tree.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(path);
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static String read(Path file) {
    try {
      return Files.readString(file);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
