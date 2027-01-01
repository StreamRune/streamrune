package org.streamrune.core.projection;

/**
 * Emission produced by a windowed projection.
 *
 * @param window the time window
 * @param state the accumulated state at emission time
 * @param isFinal true on close (watermark passed end+grace); false for late re-emissions
 * @param <W> the state type
 * @deprecated it belongs to {@code WindowedProjection}, which is deprecated: keep a read model with
 *     the window in its id.
 */
@Deprecated(since = "1.1.0")
public record WindowResult<W>(Window window, W state, boolean isFinal) {

  /** Checks that the window is set. */
  public WindowResult {
    if (window == null) {
      throw new IllegalArgumentException("window is required");
    }
  }
}
