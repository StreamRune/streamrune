package org.streamrune.runtime;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.Internal;

/**
 * Takes over the page of events an event store has returned. Each reader does so once, inside the
 * read, and goes on from the copy: an event store of the application's own may return a list that
 * still grows, and a reader that looks at it twice skips what was added in between.
 *
 * @hidden
 */
@Internal
public final class EventPages {

  private EventPages() {}

  /**
   * An unmodifiable copy. What the list throws comes out as it is, a checked exception of a list in
   * another language too.
   *
   * @param page what the event store returned
   * @return the events it held
   */
  public static List<EventEnvelope> copyOf(List<EventEnvelope> page) {
    return Collections.unmodifiableList(new ArrayList<>(page));
  }

  /**
   * As {@link #copyOf}, for a poll loop that tries again after a {@link RuntimeException} only: a
   * checked exception arrives wrapped.
   *
   * @param page what the event store returned
   * @return the events it held
   */
  public static List<EventEnvelope> copyForAPollLoop(List<EventEnvelope> page) {
    try {
      return copyOf(page);
    } catch (RuntimeException failed) {
      throw failed;
    } catch (Exception failed) {
      throw new IllegalStateException("The page of events could not be read", failed);
    }
  }
}
