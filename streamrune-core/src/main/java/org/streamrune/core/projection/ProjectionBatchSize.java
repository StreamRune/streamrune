package org.streamrune.core.projection;

/**
 * How many events a projection runner hands to {@link Projection#process} at a time, and how many
 * it reads from the event store at a time while the projection catches up.
 *
 * <p>While a projection catches up, and on each tick of a scheduled one, the runner reads a page of
 * at most {@code fetchSize} events and cuts it into batches of at most {@code batchSize}: a batch
 * holds at most the smaller of the two. Once a continuous projection is live, only {@code
 * batchSize} counts. A page is held in memory, and the batch is the unit of the commit and of
 * {@link ProjectionErrorStrategy#SKIP} and {@link ProjectionErrorStrategy#DLQ}.
 *
 * @param batchSize the largest batch, at least 1
 * @param fetchSize the largest page, at least 1
 */
public record ProjectionBatchSize(int batchSize, int fetchSize) {

  /** The sizes of a runner that is given none: batches of 50 events, pages of 100. */
  public static final ProjectionBatchSize DEFAULT = new ProjectionBatchSize(50, 100);

  /**
   * Checks the sizes.
   *
   * @throws IllegalArgumentException if a size is not positive
   */
  public ProjectionBatchSize {
    if (fetchSize <= 0) {
      throw new IllegalArgumentException("fetchSize must be positive");
    }
    if (batchSize <= 0) {
      throw new IllegalArgumentException("batchSize must be positive");
    }
  }

  /**
   * The sizes for a batch size alone: the page is the default one, or as large as the batch when
   * the batch is larger.
   *
   * @param batchSize the largest batch, at least 1
   * @return the sizes
   * @throws IllegalArgumentException if {@code batchSize} is not positive
   */
  public static ProjectionBatchSize ofBatch(int batchSize) {
    return new ProjectionBatchSize(batchSize, Math.max(DEFAULT.fetchSize, batchSize));
  }

  /**
   * The sizes for a fetch size alone: the batch is the default one, or as large as the page when
   * the page is smaller.
   *
   * @param fetchSize the largest page, at least 1
   * @return the sizes
   * @throws IllegalArgumentException if {@code fetchSize} is not positive
   */
  public static ProjectionBatchSize ofFetch(int fetchSize) {
    return new ProjectionBatchSize(Math.min(DEFAULT.batchSize, fetchSize), fetchSize);
  }

  /**
   * Whether a batch can be as large as {@code batchSize} while the projection catches up.
   *
   * @return {@code false} when {@code batchSize} is above {@code fetchSize}
   */
  public boolean batchFitsThePage() {
    return batchSize <= fetchSize;
  }
}
