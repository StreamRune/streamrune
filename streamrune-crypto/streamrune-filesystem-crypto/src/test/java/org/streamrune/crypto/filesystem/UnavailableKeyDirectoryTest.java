package org.streamrune.crypto.filesystem;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.types.SubjectId;

/**
 * A key directory that holds none of the store's keys (its volume is not mounted, or the path is
 * wrong) is a key store that does not answer, which is retried. It is not the erasure of every
 * subject, which read models store as {@code [REDACTED]}.
 */
class UnavailableKeyDirectoryTest {

  private static final SubjectId ALICE = SubjectId.of("alice");
  private static final SubjectId BOB = SubjectId.of("bob");
  private static final byte[] PLAINTEXT = "alice@example.com".getBytes(StandardCharsets.UTF_8);

  @TempDir Path dir;

  private Path volume;
  private byte[] ciphertext;

  @BeforeEach
  void aStoreWithOneSubject() {
    volume = dir.resolve("keys");
    ciphertext = engine(volume).encrypt(ALICE, PLAINTEXT);
    assertArrayEquals(PLAINTEXT, engine(volume).decrypt(ALICE, ciphertext));
  }

  @Test
  void aMissingDirectoryIsNotAnErasure() {
    var engine = engine(dir.resolve("not-there"));

    assertThrows(CryptoOperationException.class, () -> engine.decrypt(ALICE, ciphertext));
  }

  @Test
  void anEmptyMountPointIsNotAnErasure() throws Exception {
    var engine = engine(Files.createDirectory(dir.resolve("mount-point")));

    assertThrows(CryptoOperationException.class, () -> engine.decrypt(ALICE, ciphertext));
  }

  @Test
  void theDirectoryOfAnotherStoreIsNotAnErasure() {
    var other = dir.resolve("other-store");
    engine(other).encrypt(BOB, PLAINTEXT);

    assertThrows(CryptoOperationException.class, () -> engine(other).decrypt(ALICE, ciphertext));
  }

  /** An engine that has seen the store writes nothing into the empty directory under its mount. */
  @Test
  void nothingIsWrittenWhileTheVolumeOfARunningEngineIsAway() throws Exception {
    var engine = engine(volume);
    var mounted = dir.resolve("mounted-elsewhere");
    Files.move(volume, mounted);
    Files.createDirectory(volume);

    assertRefusedForNow(() -> engine.encrypt(BOB, PLAINTEXT));
    assertRefusedForNow(() -> engine.deleteKey(ALICE));
    assertRefusedForNow(() -> engine.reinstate(ALICE));
    assertRefusedForNow(() -> engine.decrypt(ALICE, ciphertext));
    assertRefusedForNow(() -> engine.isKeyAvailable(ALICE));
    assertHoldsNothing(volume);

    Files.delete(volume);
    Files.move(mounted, volume);
    assertArrayEquals(PLAINTEXT, engine.decrypt(ALICE, ciphertext));
    engine.deleteKey(ALICE);
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(ALICE, ciphertext));
  }

  /** A value that was encrypted before shows that the directory is not the first start's. */
  @Test
  void nothingIsWrittenOnceAReadHasMissedItsKey() throws Exception {
    var empty = Files.createDirectory(dir.resolve("mount-point"));
    var engine = engine(empty);
    assertRefusedForNow(() -> engine.decrypt(ALICE, ciphertext));

    assertRefusedForNow(() -> engine.encrypt(BOB, PLAINTEXT));
    assertRefusedForNow(() -> engine.deleteKey(ALICE));
    assertHoldsNothing(empty);
  }

  /** The way out that the message names, for keys that are lost for good. */
  @Test
  void aStoreIsStartedAnewInADirectoryPreparedForIt() throws Exception {
    var empty = Files.createDirectory(dir.resolve("mount-point"));
    var engine = engine(empty);
    assertRefusedForNow(() -> engine.decrypt(ALICE, ciphertext));

    Files.createDirectory(empty.resolve("00"));

    byte[] written = engine.encrypt(BOB, PLAINTEXT);
    assertArrayEquals(PLAINTEXT, engine.decrypt(BOB, written));
    engine.deleteKey(ALICE);
    assertThrows(KeyNotFoundException.class, () -> engine.decrypt(ALICE, ciphertext));
  }

  /** With the option on, a volume that is away at the start stops the application there. */
  @Test
  void aStoreThatMustExistIsRefusedAtBuildWhenItDoesNot() throws Exception {
    var empty = Files.createDirectory(dir.resolve("mount-point"));
    for (Path directory : List.of(empty, dir.resolve("not-there"))) {
      var failure =
          assertThrows(IllegalStateException.class, () -> engineOverAnExistingStore(directory));
      assertTrue(failure.getMessage().contains(directory.toString()), failure.getMessage());
      assertTrue(failure.getMessage().contains("subdirectory 00"), failure.getMessage());
    }
    assertHoldsNothing(empty);

    Files.createDirectory(empty.resolve("00"));
    var engine = engineOverAnExistingStore(empty);
    assertArrayEquals(PLAINTEXT, engine.decrypt(BOB, engine.encrypt(BOB, PLAINTEXT)));
  }

  /** A wrong path: entries of another program that only have the name of a shard. */
  @Test
  void anEntryThatOnlyHasTheNameOfAShardIsNoKeyStore() throws Exception {
    var other = Files.createDirectory(dir.resolve("other-program"));
    Files.createFile(other.resolve("db"));
    Files.createFile(Files.createDirectory(other.resolve("ca")).resolve("root.pem"));
    Files.createFile(Files.createDirectory(other.resolve("de")).resolve("ab".repeat(32) + ".key"));

    assertThrows(IllegalStateException.class, () -> engineOverAnExistingStore(other));
    var engine = engine(other);
    try (LogCapture log = LogCapture.attach(FileSystemCryptoEngine.class)) {
      engine.encrypt(BOB, PLAINTEXT);

      assertEquals(1, log.warnings().size(), () -> log.warnings().toString());
    }
    engineOverAnExistingStore(other);
  }

  /** The files 1.0.0 writes are enough: a key, or the tombstone of a subject without one. */
  @Test
  void theStoreOfAnyVersionCountsAsExisting() throws Exception {
    assertArrayEquals(PLAINTEXT, engineOverAnExistingStore(volume).decrypt(ALICE, ciphertext));
    try (var files = Files.walk(volume)) {
      assertEquals(1, files.filter(Files::isRegularFile).count(), "a key file and no marker");
    }
  }

  private static FileSystemCryptoEngine engineOverAnExistingStore(Path directory) {
    return FileSystemCryptoEngine.builder()
        .keyDirectory(directory)
        .requireExistingKeyStore(true)
        .build();
  }

  /** A first start looks like an unmounted volume, so it is allowed and logged. */
  @Test
  void aNewStoreIsLoggedOnce() throws Exception {
    var empty = Files.createDirectory(dir.resolve("first-start"));
    var engine = engine(empty);
    try (LogCapture log = LogCapture.attach(FileSystemCryptoEngine.class)) {
      engine.encrypt(ALICE, PLAINTEXT);
      engine.encrypt(BOB, PLAINTEXT);

      assertEquals(1, log.warnings().size(), () -> log.warnings().toString());
      assertTrue(
          log.warnings().getFirst().getFormattedMessage().contains(empty + " holds no key store"));
    }
  }

  private static void assertRefusedForNow(Executable operation) {
    var failure = assertThrows(CryptoOperationException.class, operation);
    assertEquals(CryptoOperationException.class, failure.getClass(), "retried, not quarantined");
  }

  private static void assertHoldsNothing(Path directory) throws IOException {
    try (var entries = Files.list(directory)) {
      assertEquals(List.of(), entries.toList());
    }
  }

  /** The erasure itself keeps its meaning. */
  @Test
  void aForgottenSubjectIsAnErasure() {
    engine(volume).deleteKey(ALICE);

    assertThrows(KeyNotFoundException.class, () -> engine(volume).decrypt(ALICE, ciphertext));
  }

  private static FileSystemCryptoEngine engine(Path directory) {
    return FileSystemCryptoEngine.builder().keyDirectory(directory).build();
  }
}
