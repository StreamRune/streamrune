package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.test.FaultInjectingEventStore;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.test.InMemoryOffsetStore;

/**
 * The start of a virtual thread can make a carrier thread, which copies an {@code
 * InheritableThreadLocal} on the thread that starts the runner. The first virtual thread of a JVM
 * always does, so each runner gets a JVM of its own.
 */
class ProjectionRunnerCarrierThreadTest {

  @ParameterizedTest
  @ValueSource(strings = {"scheduled", "multi"})
  void aStopMeanwhile_isNotHeldUp(String kind, @TempDir Path dir) throws Exception {
    Path output = dir.resolve("output.txt");
    Process child =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                Child.class.getName(),
                kind)
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      assertThat(child.waitFor(60, TimeUnit.SECONDS)).isTrue();
      assertThat(Files.readAllLines(output))
          .contains(Child.STOPPED, Child.RELEASED, Child.UNTOUCHED);
    } finally {
      child.destroyForcibly();
    }
  }

  /** Stops the runner from another thread, and waits for that stop, while a carrier is made. */
  static final class Child {
    static final String STOPPED = "the stop has returned";
    static final String RELEASED = "the runner is released";
    static final String UNTOUCHED = "nothing was read, applied or checkpointed";

    private static final ProjectionName NAME = ProjectionName.of("first");
    private static Runnable stop;

    public static void main(String[] args) {
      var touched = new AtomicInteger();
      var events =
          new FaultInjectingEventStore(
              new InMemoryEventStore(SimpleEventTypeRegistry.builder().build())) {
            @Override
            public List<EventEnvelope> readGlobalStream(GlobalOffset after, int limit) {
              touched.incrementAndGet();
              return super.readGlobalStream(after, limit);
            }
          };
      var offsets = new InMemoryOffsetStore();
      Projection projection = batch -> touched.incrementAndGet();
      Runnable start;
      Runnable reset;
      if (args[0].equals("scheduled")) {
        var runner =
            ScheduledProjectionRunner.builder()
                .eventStore(events)
                .offsetStore(offsets)
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .stopTimeoutMs(300)
                .register(
                    NAME,
                    projection,
                    "* * * * * *",
                    ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        start = runner::start;
        stop = runner::stop;
        reset = () -> runner.reset(NAME);
      } else {
        var runner =
            MultiProjectionRunner.builder()
                .eventStore(events)
                .offsetStore(offsets)
                .atomicProcessor(AtomicBatchProcessor.nonAtomicAtLeastOnce())
                .stopTimeout(Duration.ofMillis(300))
                .register(NAME, projection, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
                .build();
        start = runner::start;
        stop = runner::stop;
        reset = () -> runner.reset(NAME);
      }
      var copies = new AtomicInteger();
      var inherited =
          new InheritableThreadLocal<String>() {
            @Override
            protected String childValue(String parent) {
              // The first copy is for the thread of the projection, the second for the carrier.
              if (copies.incrementAndGet() == 2) {
                stopFromAnotherThread();
              }
              return parent;
            }
          };
      inherited.set("value");

      start.run();

      if (touched.get() == 0 && offsets.getLastOffset(NAME).value() == 0) {
        System.out.println(UNTOUCHED);
      }
      reset.run(); // refused on a runner that is started
      System.out.println(RELEASED);
      System.exit(0);
    }

    private static void stopFromAnotherThread() {
      var returned = new CountDownLatch(1);
      Thread.ofPlatform()
          .daemon()
          .inheritInheritableThreadLocals(false)
          .start(
              () -> {
                stop.run();
                returned.countDown();
              });
      try {
        if (returned.await(20, TimeUnit.SECONDS)) {
          System.out.println(STOPPED);
        }
      } catch (InterruptedException e) {
        throw new AssertionError(e);
      }
    }
  }
}
