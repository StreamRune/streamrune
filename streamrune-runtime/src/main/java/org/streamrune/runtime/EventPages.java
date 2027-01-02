package org.streamrune.runtime;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.Internal;

/**
 * The page a subscription has read, as it delivers it and saves its end.
 *
 * @hidden
 */
@Internal
public final class EventPages {

  private EventPages() {}

  /**
   * A copy that stays as it is. An event store of the application's own may return a list that
   * still grows: the listener would get fewer events than the checkpoint saved after it covers.
   *
   * <p>Call it inside the read: what the list throws is a failure of the read. Code in another
   * language throws checked exceptions too; they arrive unchecked, so that the read is tried again.
   *
   * @param page what the event store returned
   * @return an unmodifiable copy
   */
  public static List<EventEnvelope> copyOf(List<EventEnvelope> page) {
    try {
      return Collections.unmodifiableList(new ArrayList<>(page));
    } catch (RuntimeException failed) {
      throw failed;
    } catch (Exception failed) {
      throw new IllegalStateException("The page of events could not be read", failed);
    }
  }
}
