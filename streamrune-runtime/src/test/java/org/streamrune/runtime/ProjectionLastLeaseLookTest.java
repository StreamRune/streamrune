package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.runtime.PathHarness.Op;
import org.streamrune.runtime.ProjectionPathFailedBatchTest.ForwardingLeadership;

/**
 * A look at the lease that throws right before a failed batch is skipped, dead-lettered or moved
 * past gives nothing up: the batch is read again, whatever kind of exception it is.
 */
class ProjectionLastLeaseLookTest {
  /** Throws without declaring it, as code in Kotlin or Scala can. */
  @SuppressWarnings("unchecked")
  private static <T extends Throwable> void raise(Throwable problem) throws T {
    throw (T) problem;
  }

  @ParameterizedTest
  @CsvSource({
    "LIVE,SKIP,2,true",
    "LIVE,DLQ,2,true",
    "LIVE,DLQ,3,true",
    "LIVE,SKIP,2,false",
    "LIVE,DLQ,2,false",
    "LIVE,DLQ,3,false",
    "CATCH_UP,SKIP,2,true",
    "SCHEDULED,SKIP,2,true",
    "CATCH_UP,DLQ,2,true",
    "SCHEDULED,DLQ,2,true",
    "CATCH_UP,DLQ,3,true",
    "SCHEDULED,DLQ,3,true",
    "CATCH_UP,SKIP,2,false",
    "SCHEDULED,SKIP,2,false",
    "CATCH_UP,DLQ,2,false",
    "SCHEDULED,DLQ,2,false",
    "CATCH_UP,DLQ,3,false",
    "SCHEDULED,DLQ,3,false"
  })
  void aLookThatThrows_isFollowedByAnotherTry(
      Path path, ProjectionErrorStrategy strategy, int look, boolean checked) throws Exception {
    try (var h = new PathHarness(path).leased().strategy(strategy).firesOnce()) {
      var armed = new AtomicReference<Thread>();
      var calls = new AtomicInteger();
      var lease =
          new ForwardingLeadership(h.leadership) {
            @Override
            public Optional<Lease> current(SubscriptionName n) {
              if (armed.get() == Thread.currentThread() && calls.incrementAndGet() == look) {
                if (checked)
                  ProjectionLastLeaseLookTest.<RuntimeException>raise(
                      new IOException("lease check"));
                throw new IllegalStateException("lease check");
              }
              return super.current(n);
            }
          };
      h.continuous(b -> b.leadership(lease)).scheduled(b -> b.leadership(lease));
      h.onBatch(
          delivery -> {
            if (delivery.number() == 1) {
              armed.set(Thread.currentThread());
              throw new IllegalArgumentException("bad batch");
            }
          });
      h.startWith(1);
      h.awaitThat("applied or terminated", () -> h.checkpoint() == 1 || h.state().equals("ERROR"));
      String observed =
          path
              + " "
              + strategy
              + " look="
              + look
              + " checked="
              + checked
              + " state="
              + h.state()
              + " checkpoint="
              + h.checkpoint()
              + " attempts="
              + h.deliveries().size()
              + " dlq="
              + h.deadLetterEntries().size()
              + " error="
              + h.lastError();
      assertThat(h.calls(Op.ADVANCE)).isEmpty();
      assertThat(h.deadLetterEntries()).hasSize(look == 3 ? 1 : 0);
      assertThat(h.applied()).as(observed).isEqualTo(Map.of(1L, 1));
      assertThat(h.deliveries()).hasSize(2);
      assertThat(h.checkpoint()).isEqualTo(1);
    }
  }

  /** Twice the tries that halt a projection on an event it can never read. */
  @ParameterizedTest
  @EnumSource(
      value = Path.class,
      names = {"CATCH_UP", "SCHEDULED"})
  void aLookBeforeAPageThatKeepsThrowing_isNoEventThatCannotBeRead(Path path) throws Exception {
    try (var h = new PathHarness(path).leased().bound(3)) {
      var failures = new AtomicInteger();
      var failing = new AtomicReference<Thread>();
      var lease =
          new ForwardingLeadership(h.leadership) {
            @Override
            public Optional<Lease> current(SubscriptionName n) {
              // The look before the page, and the ones of the wait after it.
              if (failing.get() == null) {
                failing.set(Thread.currentThread());
              }
              if (failing.get() == Thread.currentThread() && failures.incrementAndGet() <= 12) {
                ProjectionLastLeaseLookTest.<RuntimeException>raise(new IOException("lease check"));
              }
              return super.current(n);
            }
          };
      h.continuous(b -> b.leadership(lease)).scheduled(b -> b.leadership(lease));
      h.startWith(1);

      h.awaitThat("applied or ended", () -> h.checkpoint() == 1 || h.state().equals("ERROR"));

      assertThat(h.lastError()).isNull();
      assertThat(h.applied()).isEqualTo(Map.of(1L, 1));
      assertThat(h.messages(Level.ERROR)).noneMatch(line -> line.contains("halting"));
      assertThat(failures).hasValueGreaterThan(12);
    }
  }
}
