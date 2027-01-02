package org.streamrune.core.projection;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import org.streamrune.core.types.StreamId;

/**
 * One of {@code count} partitions of the global stream. A partition holds whole event streams:
 * every event of a stream is in the same partition, so a reader of one partition sees the events of
 * a stream in version order.
 *
 * <p>The partition of a stream is {@link #bucketOf(StreamId)} modulo {@code count}. Another count
 * spreads the streams differently.
 *
 * @param count how many partitions the global stream is divided into, from {@code 1} to {@value
 *     #MAX_COUNT}
 * @param index which of them this is, from {@code 0} to {@code count - 1}
 */
public record StreamPartition(int count, int index) {

  /** The largest {@code count}. */
  public static final int MAX_COUNT = 64;

  /** Checks that the count and the index are in range. */
  public StreamPartition {
    if (count < 1 || count > MAX_COUNT) {
      throw new IllegalArgumentException(
          "count must be between 1 and " + MAX_COUNT + ", got " + count);
    }
    if (index < 0 || index >= count) {
      throw new IllegalArgumentException(
          "index must be between 0 and " + (count - 1) + ", got " + index);
    }
  }

  /**
   * The bucket of a stream: the first four bytes of the SHA-256 digest of its text form {@link
   * StreamId#value()} in UTF-8, as a big-endian integer with the sign bit cleared.
   *
   * <p>The function never changes. A reader keeps the offset up to which it has read its partition,
   * and a stream that moved to another partition would meet a reader that is already past its
   * events.
   *
   * @param streamId the stream
   * @return its bucket, not negative
   */
  public static int bucketOf(StreamId streamId) {
    Objects.requireNonNull(streamId, "streamId is required");
    byte[] digest = sha256().digest(streamId.value().getBytes(StandardCharsets.UTF_8));
    return ByteBuffer.wrap(digest).getInt() & Integer.MAX_VALUE;
  }

  /**
   * Whether the events of a stream are in this partition.
   *
   * @param streamId the stream
   * @return {@code true} if they are
   */
  public boolean contains(StreamId streamId) {
    return bucketOf(streamId) % count == index;
  }

  private static MessageDigest sha256() {
    try {
      return MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("every Java platform provides SHA-256", e);
    }
  }
}
