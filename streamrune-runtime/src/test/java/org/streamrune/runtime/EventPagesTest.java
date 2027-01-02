package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventEnvelope;

class EventPagesTest {

  @Test
  void theCopyKeepsWhatThePageHeld_andCannotBeChanged() {
    List<EventEnvelope> page = new ArrayList<>();

    List<EventEnvelope> copy = EventPages.copyOf(page);
    page.add(null);

    assertThat(copy).isEmpty();
    assertThatThrownBy(() -> copy.add(null)).isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void aFailureOfTheList_arrivesAsItIs() {
    for (Exception failure :
        List.of(new IllegalArgumentException("unreadable"), new InterruptedException())) {
      assertThatThrownBy(() -> EventPages.copyOf(failing(failure))).isSameAs(failure);
    }
  }

  @Test
  void forAPollLoop_onlyACheckedFailureIsWrapped() {
    var unchecked = new IllegalArgumentException("unreadable");
    var checked = new InterruptedException();

    assertThatThrownBy(() -> EventPages.copyForAPollLoop(failing(unchecked))).isSameAs(unchecked);
    assertThatThrownBy(() -> EventPages.copyForAPollLoop(failing(checked)))
        .isInstanceOf(IllegalStateException.class)
        .hasCause(checked);
  }

  private static List<EventEnvelope> failing(Exception failure) {
    return new AbstractList<>() {
      @Override
      public EventEnvelope get(int index) {
        throw EventPagesTest.<RuntimeException>undeclared(failure);
      }

      @Override
      public int size() {
        return 1;
      }
    };
  }

  @SuppressWarnings("unchecked")
  private static <E extends Exception> E undeclared(Exception failure) throws E {
    throw (E) failure;
  }
}
