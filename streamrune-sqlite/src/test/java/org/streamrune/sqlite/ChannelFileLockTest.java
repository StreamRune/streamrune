package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ChannelFileLockTest {

  @TempDir Path dir;

  /** A lock whose release fails. */
  private static final class FailingLock extends FileLock {
    FailingLock(FileChannel channel) {
      super(channel, 0, Long.MAX_VALUE, false);
    }

    @Override
    public boolean isValid() {
      return true;
    }

    @Override
    public void release() throws IOException {
      throw new IOException("release failed");
    }
  }

  /** A channel whose close fails. */
  private static final class FailingCloseChannel extends FileChannel {
    @Override
    protected void implCloseChannel() throws IOException {
      throw new IOException("close failed");
    }

    @Override
    public int read(ByteBuffer dst) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long read(ByteBuffer[] dsts, int offset, int length) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int write(ByteBuffer src) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long write(ByteBuffer[] srcs, int offset, int length) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long position() {
      throw new UnsupportedOperationException();
    }

    @Override
    public FileChannel position(long newPosition) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long size() {
      throw new UnsupportedOperationException();
    }

    @Override
    public FileChannel truncate(long size) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void force(boolean metaData) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long transferTo(long position, long count, WritableByteChannel target) {
      throw new UnsupportedOperationException();
    }

    @Override
    public long transferFrom(ReadableByteChannel src, long position, long count) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int read(ByteBuffer dst, long position) {
      throw new UnsupportedOperationException();
    }

    @Override
    public int write(ByteBuffer src, long position) {
      throw new UnsupportedOperationException();
    }

    @Override
    public MappedByteBuffer map(MapMode mode, long position, long size) {
      throw new UnsupportedOperationException();
    }

    @Override
    public FileLock lock(long position, long size, boolean shared) {
      throw new UnsupportedOperationException();
    }

    @Override
    public FileLock tryLock(long position, long size, boolean shared) {
      throw new UnsupportedOperationException();
    }
  }

  @Test
  void releaseClosesTheChannelWhenTheLockReleaseFails() throws IOException {
    FileChannel channel =
        FileChannel.open(Files.createFile(dir.resolve("a.lock")), StandardOpenOption.WRITE);
    var lock = new ChannelFileLock(channel, new FailingLock(channel));

    assertThatThrownBy(lock::release)
        .isInstanceOf(IOException.class)
        .hasMessage("release failed")
        .hasNoSuppressedExceptions();
    assertThat(channel.isOpen()).isFalse();
  }

  @Test
  void releaseKeepsTheFirstFailureAndSuppressesTheCloseFailure() {
    var channel = new FailingCloseChannel();
    var lock = new ChannelFileLock(channel, new FailingLock(channel));

    assertThatThrownBy(lock::release)
        .isInstanceOf(IOException.class)
        .hasMessage("release failed")
        .satisfies(
            e ->
                assertThat(e.getSuppressed())
                    .singleElement()
                    .isInstanceOf(IOException.class)
                    .extracting(Throwable::getMessage)
                    .isEqualTo("close failed"));
  }

  @Test
  void aReleasedLockCanBeAcquiredAgain() throws IOException {
    Path file = Files.createFile(dir.resolve("b.lock"));
    ChannelFileLock first = ChannelFileLock.tryAcquire(file);
    assertThat(first).isNotNull();
    first.release();

    ChannelFileLock second = ChannelFileLock.tryAcquire(file);
    assertThat(second).isNotNull();
    second.release();
  }
}
