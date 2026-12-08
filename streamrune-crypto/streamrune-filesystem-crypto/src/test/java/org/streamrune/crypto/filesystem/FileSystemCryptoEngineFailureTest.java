package org.streamrune.crypto.filesystem;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.FileSystem;
import java.nio.file.FileSystems;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.types.SubjectId;

/**
 * After its argument checks, an operation of the engine reports a failure of the key store that is
 * not one of its typed verdicts as a bare {@link CryptoOperationException} with the original as its
 * cause, checked or unchecked, and never with the raw subject id in its message: the read path and
 * the sagas read the bare type as a key-store outage that a retry heals, while an unknown unchecked
 * exception would read as a value that can never be decrypted.
 */
class FileSystemCryptoEngineFailureTest {

  private static final SubjectId SUBJECT = SubjectId.of("alice@example.com");

  @TempDir Path tempDir;

  /** An unchecked failure of a force (here the one a directory iteration raises). */
  @Test
  void anUncheckedFailureOfAForceIsABareCryptoOperationException() {
    var failure = new DirectoryIteratorException(new IOException("injected force failure"));
    FileSystemCryptoEngine.Durability failing =
        new FileSystemCryptoEngine.Durability() {
          @Override
          public void forceFile(Path file) {
            throw failure;
          }

          @Override
          public void forceDirectory(Path directory) {
            throw failure;
          }
        };
    var engine = FileSystemCryptoEngine.builder().keyDirectory(tempDir).durability(failing).build();

    // In this order: the erasure leaves its tombstone (written before its first force), so the
    // reinstate finds a shard to force.
    Map<String, Executable> operations = new LinkedHashMap<>();
    operations.put("encrypt", () -> engine.encrypt(SUBJECT, bytes("pii")));
    operations.put("deleteKey", () -> engine.deleteKey(SUBJECT));
    operations.put("reinstate", () -> engine.reinstate(SUBJECT));
    for (var operation : operations.entrySet()) {
      var thrown = assertThrows(CryptoOperationException.class, operation.getValue());
      assertBare(operation.getKey(), thrown);
      assertSame(failure, thrown.getCause(), operation.getKey());
    }
  }

  /**
   * An unchecked failure of the file system itself ({@link java.nio.file.ClosedFileSystemException}
   * and the like): a key directory on a closed file system.
   */
  @Test
  void anUncheckedFailureOfTheKeyDirectoryIsABareCryptoOperationException() throws IOException {
    FileSystem zip =
        FileSystems.newFileSystem(tempDir.resolve("keys.zip"), Map.of("create", "true"));
    var engine = FileSystemCryptoEngine.builder().keyDirectory(zip.getPath("/keys")).build();
    zip.close();

    Map<String, Executable> operations = new LinkedHashMap<>();
    operations.put("encrypt", () -> engine.encrypt(SUBJECT, bytes("pii")));
    operations.put("decrypt", () -> engine.decrypt(SUBJECT, bytes("not a value")));
    operations.put("deleteKey", () -> engine.deleteKey(SUBJECT));
    operations.put("reinstate", () -> engine.reinstate(SUBJECT));
    operations.put("isKeyAvailable", () -> engine.isKeyAvailable(SUBJECT));
    for (var operation : operations.entrySet()) {
      var thrown = assertThrows(CryptoOperationException.class, operation.getValue());
      assertBare(operation.getKey(), thrown);
      // The provider's unchecked failure: ClosedFileSystemException for most calls, though the zip
      // provider's delete on a closed file system fails otherwise.
      assertInstanceOf(RuntimeException.class, thrown.getCause(), operation.getKey());
      assertFalse(thrown.getCause() instanceof CryptoOperationException, operation.getKey());
    }
  }

  private static void assertBare(String operation, CryptoOperationException thrown) {
    assertEquals(CryptoOperationException.class, thrown.getClass(), operation);
    assertFalse(thrown.getMessage().contains(SUBJECT.value()), operation + ": " + thrown);
  }

  private static byte[] bytes(String s) {
    return s.getBytes(StandardCharsets.UTF_8);
  }
}
