package org.streamrune.crypto.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.tuple;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.KeyNotFoundException;
import org.streamrune.core.types.SubjectId;
import org.streamrune.crypto.CachedCryptoEngine;
import org.streamrune.runtime.BackgroundRelayHealthContributor;
import org.streamrune.runtime.BackgroundRelayHealthContributor.Status;
import org.streamrune.sqlite.SqliteDatabase;

/**
 * The in-process forget signal delivers a published token to every subscriber of every open signal
 * on the same database file in this JVM, after each subscriber's {@code onListening}, and {@code
 * close()} stops delivery to the closed signal's subscribers.
 */
class InProcessCryptoForgetSignalTest {

  @TempDir Path dir;

  private SqliteDatabase database;
  private SqliteDatabase otherDatabase;

  @BeforeEach
  void open() {
    database = SqliteDatabase.open(SqliteFiles.dataSource(dir.resolve("signal.db")));
    otherDatabase = SqliteDatabase.open(SqliteFiles.dataSource(dir.resolve("other.db")));
  }

  @AfterEach
  void close() {
    database.close();
    otherDatabase.close();
  }

  @Test
  void aTokenReachesEverySubscriberOfEverySignalOnTheFile_andNoOtherFile() {
    List<String> own = new CopyOnWriteArrayList<>();
    List<String> peer = new CopyOnWriteArrayList<>();
    List<String> elsewhere = new CopyOnWriteArrayList<>();
    try (var signal = new InProcessCryptoForgetSignal(database);
        var sameFile = new InProcessCryptoForgetSignal(database);
        var otherFile = new InProcessCryptoForgetSignal(otherDatabase)) {
      signal.subscribe(own::add);
      sameFile.subscribe(peer::add);
      otherFile.subscribe(elsewhere::add);

      signal.publish("token-1");
      sameFile.publish("token-2");

      assertThat(own).containsExactly("token-1", "token-2");
      assertThat(peer).containsExactly("token-1", "token-2");
      assertThat(elsewhere).isEmpty();
    }
  }

  @Test
  void onListeningRunsOnceAtSubscribe_andTheSignalHearsUntilClosed() {
    var signal = new InProcessCryptoForgetSignal(database);
    List<String> events = new CopyOnWriteArrayList<>();
    assertThat(signal.isSubscribed()).isFalse();
    assertThat(signal.isListening()).isFalse();

    signal.subscribe(events::add, () -> events.add("listening"));
    signal.publish("token");

    assertThat(events).containsExactly("listening", "token");
    assertThat(signal.isSubscribed()).isTrue();
    assertThat(signal.isListening()).isTrue();
    signal.close();
    assertThat(signal.isSubscribed()).isFalse();
    assertThat(signal.isListening()).isFalse();
  }

  @Test
  void closeStopsDeliveryToItsSubscribers_theOtherSignalsKeepHearing() {
    List<String> closedOnes = new CopyOnWriteArrayList<>();
    List<String> openOnes = new CopyOnWriteArrayList<>();
    var closing = new InProcessCryptoForgetSignal(database);
    try (var staying = new InProcessCryptoForgetSignal(database)) {
      closing.subscribe(closedOnes::add);
      staying.subscribe(openOnes::add);

      closing.close();
      closing.close();
      closing.publish("after-close");
      staying.publish("still-open");

      assertThat(closedOnes).isEmpty();
      assertThat(openOnes).containsExactly("after-close", "still-open");
      closing.subscribe(closedOnes::add, () -> closedOnes.add("listening"));
      staying.publish("again");
      assertThat(closedOnes).as("a subscribe after close registers nothing").isEmpty();
      assertThat(closing.isSubscribed()).isFalse();
    }
  }

  @Test
  void aThrowingSubscriberStopsNeitherTheOthersNorThePublisher() {
    List<String> heard = new CopyOnWriteArrayList<>();
    try (var signal = new InProcessCryptoForgetSignal(database)) {
      signal.subscribe(
          token -> {
            throw new IllegalStateException("listener fails");
          });
      signal.subscribe(heard::add);

      signal.publish("token");

      assertThat(heard).containsExactly("token");
    }
  }

  @Test
  void anErrorOfASubscriberTerminatesItsSignal_theOtherSignalsHearTheToken_thePublishReturns() {
    List<String> sibling = new CopyOnWriteArrayList<>();
    List<String> first = new CopyOnWriteArrayList<>();
    List<String> second = new CopyOnWriteArrayList<>();
    var failure = new NoClassDefFoundError("a class of the subscriber is missing");
    try (var logs = LogCapture.attach(InProcessCryptoForgetSignal.class);
        var failing = new InProcessCryptoForgetSignal(database);
        var publisher = new InProcessCryptoForgetSignal(database);
        var other = new InProcessCryptoForgetSignal(database)) {
      publisher.subscribe(first::add);
      failing.subscribe(
          token -> {
            throw failure;
          });
      failing.subscribe(sibling::add);
      other.subscribe(second::add);

      publisher.publish("token");

      assertThat(first).containsExactly("token");
      assertThat(second).containsExactly("token");
      assertThat(failing.isListeningTerminated()).isTrue();
      assertThat(failing.isListening()).isFalse();
      assertThat(failing.isSubscribed()).as("subscribed until closed").isTrue();
      assertThat(publisher.isListeningTerminated()).isFalse();
      assertThat(other.isListening()).isTrue();
      assertThat(logs.errors())
          .singleElement()
          .satisfies(e -> assertThat(e.getThrowableProxy()).isNotNull());

      sibling.clear();
      publisher.publish("later");
      failing.subscribe(sibling::add, () -> sibling.add("listening"));
      publisher.publish("after-subscribe");

      assertThat(sibling).as("an ended signal delivers nothing and registers nothing").isEmpty();
      assertThat(first).containsExactly("token", "later", "after-subscribe");
      assertThat(second).containsExactly("token", "later", "after-subscribe");
      assertThat(logs.errors()).hasSize(1);
      failing.close();
      assertThat(failing.isListeningTerminated()).as("stays ended after close").isTrue();
      assertThat(failing.isSubscribed()).isFalse();
    }
  }

  @Test
  void aVirtualMachineErrorReachesThePublisherAfterEveryOtherSignalHeardTheToken() {
    List<String> heard = new CopyOnWriteArrayList<>();
    var overflow = new StackOverflowError("one subscriber's stack");
    var outOfMemory = new OutOfMemoryError("another subscriber's heap");
    try (var publisher = new InProcessCryptoForgetSignal(database);
        var overflowing = new InProcessCryptoForgetSignal(database);
        var exhausted = new InProcessCryptoForgetSignal(database);
        var other = new InProcessCryptoForgetSignal(database)) {
      publisher.subscribe(heard::add);
      overflowing.subscribe(
          token -> {
            throw overflow;
          });
      exhausted.subscribe(
          token -> {
            throw outOfMemory;
          });
      other.subscribe(heard::add);

      Throwable thrown = catchThrowable(() -> publisher.publish("token"));

      assertThat(heard).containsExactly("token", "token");
      assertThat(thrown).isIn(overflow, outOfMemory);
      assertThat(thrown.getSuppressed())
          .as("the first is thrown, the other suppressed on it")
          .containsExactly(thrown == overflow ? outOfMemory : overflow);
      assertThat(overflowing.isListeningTerminated()).isFalse();
      assertThat(overflowing.isListening()).as("a VirtualMachineError ends no signal").isTrue();
      assertThat(exhausted.isListening()).isTrue();
    }
  }

  @Test
  void oneVirtualMachineErrorThrownByTwoSubscribersReachesThePublisherAsItIs() {
    // The JVM throws one preallocated OutOfMemoryError from wherever memory runs out.
    var outOfMemory = new OutOfMemoryError("preallocated");
    try (var publisher = new InProcessCryptoForgetSignal(database);
        var other = new InProcessCryptoForgetSignal(database)) {
      publisher.subscribe(
          token -> {
            throw outOfMemory;
          });
      other.subscribe(
          token -> {
            throw outOfMemory;
          });

      assertThat(catchThrowable(() -> publisher.publish("token"))).isSameAs(outOfMemory);
      assertThat(outOfMemory.getSuppressed()).isEmpty();
    }
  }

  @Test
  void anErrorOfOnListeningTerminatesTheSignal_andReachesTheSubscriber() {
    List<String> earlier = new CopyOnWriteArrayList<>();
    List<String> failed = new CopyOnWriteArrayList<>();
    List<String> peer = new CopyOnWriteArrayList<>();
    var failure = new AssertionError("the first eviction fails");
    try (var logs = LogCapture.attach(InProcessCryptoForgetSignal.class);
        var signal = new InProcessCryptoForgetSignal(database);
        var publisher = new InProcessCryptoForgetSignal(database)) {
      publisher.subscribe(peer::add);
      signal.subscribe(earlier::add);

      Throwable thrown =
          catchThrowable(
              () ->
                  signal.subscribe(
                      failed::add,
                      () -> {
                        throw failure;
                      }));
      publisher.publish("token");
      signal.publish("own");

      assertThat(thrown).isSameAs(failure);
      assertThat(signal.isListeningTerminated()).isTrue();
      assertThat(signal.isListening()).isFalse();
      assertThat(failed).as("a subscriber whose onListening failed hears nothing").isEmpty();
      assertThat(earlier).as("the ended signal's other subscriber hears nothing").isEmpty();
      assertThat(peer).containsExactly("token", "own");
      assertThat(logs.errors()).hasSize(1);
    }
  }

  @Test
  void anExceptionOfOnListeningReachesTheSubscriber_andTheSignalKeepsHearing() {
    List<String> heard = new CopyOnWriteArrayList<>();
    var failure = new IllegalStateException("the first eviction fails");
    try (var signal = new InProcessCryptoForgetSignal(database)) {
      Throwable thrown =
          catchThrowable(
              () ->
                  signal.subscribe(
                      heard::add,
                      () -> {
                        throw failure;
                      }));
      signal.publish("token");

      assertThat(thrown).isSameAs(failure);
      assertThat(signal.isListeningTerminated()).isFalse();
      assertThat(heard).containsExactly("token");
    }
  }

  /**
   * The framework health indicators read an in-process signal a subscriber's Error ended as DOWN.
   */
  @Test
  void aSignalThatASubscribersErrorEndedReadsDownInHealth() {
    try (var ending = new InProcessCryptoForgetSignal(database);
        var staying = new InProcessCryptoForgetSignal(database);
        var logs = LogCapture.attach(InProcessCryptoForgetSignal.class)) {
      ending.subscribe(
          token -> {
            throw new LinkageError("the subscriber's code cannot be linked");
          });
      staying.subscribe(token -> {});
      var health = new BackgroundRelayHealthContributor();
      health.registerCryptoForgetSignal(ending);
      health.registerCryptoForgetSignal(staying);
      assertThat(health.overallStatus()).isEqualTo(Status.UP);

      staying.publish("token");

      assertThat(health.components())
          .extracting(
              BackgroundRelayHealthContributor.ComponentHealth::name,
              BackgroundRelayHealthContributor.ComponentHealth::status)
          .containsExactly(
              tuple("crypto-forget-listen", Status.DOWN),
              tuple("crypto-forget-listen-2", Status.UP));
      assertThat(health.overallStatus()).isEqualTo(Status.DOWN);
    }
  }

  @Test
  void aNullTokenIsIgnored_aPublishWithoutSubscribersDoesNothing() {
    List<String> heard = new CopyOnWriteArrayList<>();
    try (var lonely = new InProcessCryptoForgetSignal(otherDatabase)) {
      lonely.publish("nobody hears this");
    }
    try (var signal = new InProcessCryptoForgetSignal(database)) {
      signal.subscribe(heard::add);
      signal.publish(null);
      assertThat(heard).isEmpty();
    }
  }

  /**
   * A token published while a subscriber's {@code onListening} runs waits until it has returned:
   * the eviction {@code CachedCryptoEngine} does there never follows a forget it should precede.
   */
  @Test
  @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void aTokenPublishedDuringOnListeningIsDeliveredAfterIt() throws Exception {
    List<String> events = new CopyOnWriteArrayList<>();
    var listeningStarted = new CountDownLatch(1);
    var releaseListening = new CountDownLatch(1);
    try (var signal = new InProcessCryptoForgetSignal(database);
        var publisher = new InProcessCryptoForgetSignal(database)) {
      Thread subscriber =
          Thread.ofPlatform()
              .start(
                  () ->
                      signal.subscribe(
                          events::add,
                          () -> {
                            listeningStarted.countDown();
                            await(releaseListening);
                            events.add("listening");
                          }));
      assertThat(listeningStarted.await(10, TimeUnit.SECONDS)).isTrue();
      Thread publishing = Thread.ofPlatform().start(() -> publisher.publish("token"));
      publishing.join(200);
      assertThat(events).as("the token waits for onListening").isEmpty();

      releaseListening.countDown();
      subscriber.join();
      publishing.join();

      assertThat(events).containsExactly("listening", "token");
    }
  }

  /**
   * A token published while a subscriber's {@code onListening} runs, and that waits for it, is not
   * delivered to that subscriber when {@code onListening} throws an {@link Error}: the subscriber
   * never finished its first eviction. The test holds the signal's lifecycle lock while {@code
   * onListening} fails, so the end of the signal cannot remove the subscriber before the waiting
   * publisher reaches it: only the mark the subscriber gets under its own lock keeps the token out.
   */
  @Test
  @Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
  void aTokenPublishedDuringAFailingOnListeningIsNotDeliveredToThatSubscriber() throws Exception {
    List<String> events = new CopyOnWriteArrayList<>();
    List<String> peer = new CopyOnWriteArrayList<>();
    var listeningStarted = new CountDownLatch(1);
    var releaseListening = new CountDownLatch(1);
    try (var logs = LogCapture.attach(InProcessCryptoForgetSignal.class);
        var signal = new InProcessCryptoForgetSignal(database);
        var publisher = new InProcessCryptoForgetSignal(database)) {
      publisher.subscribe(peer::add);
      Thread subscriber =
          Thread.ofPlatform()
              .start(
                  () ->
                      catchThrowable(
                          () ->
                              signal.subscribe(
                                  events::add,
                                  () -> {
                                    listeningStarted.countDown();
                                    await(releaseListening);
                                    throw new AssertionError("the first eviction fails");
                                  })));
      assertThat(listeningStarted.await(10, TimeUnit.SECONDS)).isTrue();
      Thread publishing = Thread.ofPlatform().start(() -> publisher.publish("token"));
      // The publisher's only wait is the monitor of the subscriber whose onListening runs.
      awaitState(publishing, Thread.State.BLOCKED);

      synchronized (lifecycleLock(signal)) {
        releaseListening.countDown();
        publishing.join(TimeUnit.SECONDS.toMillis(10));
        assertThat(publishing.isAlive()).as("the publish needs no lifecycle lock").isFalse();
        // The subscribing thread waits for the lifecycle lock to end the signal.
        awaitState(subscriber, Thread.State.BLOCKED);
      }
      subscriber.join();

      assertThat(events).isEmpty();
      assertThat(peer).containsExactly("token");
      assertThat(signal.isListeningTerminated()).isTrue();
    }
  }

  /**
   * A subscriber's throwable whose {@code getMessage()} throws makes the log call that reports it
   * throw too; the other signals on the file still get the token and the publish returns.
   */
  @Test
  void aFailureThatCannotBeLoggedStopsNeitherTheOtherSignalsNorThePublisher() {
    List<String> first = new CopyOnWriteArrayList<>();
    List<String> second = new CopyOnWriteArrayList<>();
    try (var logs = LogCapture.attach(InProcessCryptoForgetSignal.class);
        var publisher = new InProcessCryptoForgetSignal(database);
        var throwingException = new InProcessCryptoForgetSignal(database);
        var throwingError = new InProcessCryptoForgetSignal(database);
        var other = new InProcessCryptoForgetSignal(database)) {
      publisher.subscribe(first::add);
      throwingException.subscribe(
          token -> {
            throw new IllegalStateException() {
              @Override
              public String getMessage() {
                throw new IllegalArgumentException("the message cannot be read");
              }
            };
          });
      throwingError.subscribe(
          token -> {
            throw new AssertionError() {
              @Override
              public String getMessage() {
                throw new IllegalArgumentException("the message cannot be read");
              }
            };
          });
      other.subscribe(second::add);

      publisher.publish("token");
      publisher.publish("again");

      assertThat(first).containsExactly("token", "again");
      assertThat(second).containsExactly("token", "again");
      assertThat(throwingError.isListeningTerminated()).isTrue();
      assertThat(throwingException.isListening()).isTrue();
    }
  }

  private static Object lifecycleLock(InProcessCryptoForgetSignal signal) throws Exception {
    java.lang.reflect.Field lifecycle =
        InProcessCryptoForgetSignal.class.getDeclaredField("lifecycle");
    lifecycle.setAccessible(true);
    return lifecycle.get(signal);
  }

  private static void awaitState(Thread thread, Thread.State state) throws InterruptedException {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
    while (thread.getState() != state) {
      assertThat(System.nanoTime()).as("%s reaches %s", thread, state).isLessThan(deadline);
      Thread.sleep(1);
    }
  }

  /**
   * Two cached engines on one file in this JVM, wired with signals on that file: a forget through
   * one evicts the other's cached plaintext at once.
   */
  @Test
  void aForgetThroughOneCachedEngineEvictsAnotherOnTheSameFile() {
    database.migrate(org.streamrune.sqlite.SqliteSchemaSeries.CRYPTO);
    SubjectId subject = SubjectId.of("signal-subject");
    try (var signalA = new InProcessCryptoForgetSignal(database);
        var signalB = new InProcessCryptoForgetSignal(database)) {
      CryptoEngine engineA = cached(signalA);
      CryptoEngine engineB = cached(signalB);
      byte[] plaintext = "pii".getBytes(StandardCharsets.UTF_8);
      byte[] ciphertext = engineA.encrypt(subject, plaintext);
      assertThat(engineB.decrypt(subject, ciphertext)).isEqualTo(plaintext);

      engineA.deleteKey(subject);

      org.assertj.core.api.Assertions.assertThatThrownBy(() -> engineB.decrypt(subject, ciphertext))
          .isInstanceOf(KeyNotFoundException.class);
    }
  }

  /**
   * A subscriber on the file whose callback throws an {@link Error} — standing in for another
   * engine whose eviction fails — fails neither the erasure that committed nor the eviction of the
   * other engines on the file.
   */
  @Test
  void deleteKeyReturnsWhenAnotherSubscriberOnTheFileThrowsAnError_andTheOtherEnginesEvict() {
    database.migrate(org.streamrune.sqlite.SqliteSchemaSeries.CRYPTO);
    SubjectId subject = SubjectId.of("erased-subject");
    try (var logs = LogCapture.attach(InProcessCryptoForgetSignal.class);
        var signalA = new InProcessCryptoForgetSignal(database);
        var signalB = new InProcessCryptoForgetSignal(database);
        var failing = new InProcessCryptoForgetSignal(database)) {
      CryptoEngine engineA = cached(signalA);
      CryptoEngine engineB = cached(signalB);
      failing.subscribe(
          token -> {
            throw new AssertionError("another subscriber's eviction fails");
          });
      byte[] ciphertext = engineA.encrypt(subject, "pii".getBytes(StandardCharsets.UTF_8));
      engineB.decrypt(subject, ciphertext);

      engineA.deleteKey(subject);

      org.assertj.core.api.Assertions.assertThatThrownBy(() -> engineB.decrypt(subject, ciphertext))
          .isInstanceOf(KeyNotFoundException.class);
      assertThat(failing.isListeningTerminated()).isTrue();
      assertThat(signalB.isListening()).isTrue();
    }
  }

  /**
   * A {@link VirtualMachineError} of a subscriber reaches the erasure after the key deletion
   * committed and the other engines evicted; calling the erasure again converges: the key stays
   * deleted and the forget is published again.
   */
  @Test
  void aVirtualMachineErrorOfASubscriberReachesTheErasureAfterTheKeyIsDeleted_andARetryConverges() {
    database.migrate(org.streamrune.sqlite.SqliteSchemaSeries.CRYPTO);
    SubjectId subject = SubjectId.of("erased-subject");
    var outOfMemory = new OutOfMemoryError("the subscriber's heap");
    var throwOnce = new java.util.concurrent.atomic.AtomicBoolean(true);
    List<String> heard = new CopyOnWriteArrayList<>();
    try (var signalA = new InProcessCryptoForgetSignal(database);
        var signalB = new InProcessCryptoForgetSignal(database);
        var exhausted = new InProcessCryptoForgetSignal(database)) {
      CryptoEngine engineA = cached(signalA);
      CryptoEngine engineB = cached(signalB);
      exhausted.subscribe(
          token -> {
            heard.add(token);
            if (throwOnce.getAndSet(false)) {
              throw outOfMemory;
            }
          });
      byte[] ciphertext = engineA.encrypt(subject, "pii".getBytes(StandardCharsets.UTF_8));
      engineB.decrypt(subject, ciphertext);

      assertThat(catchThrowable(() -> engineA.deleteKey(subject))).isSameAs(outOfMemory);

      org.assertj.core.api.Assertions.assertThatThrownBy(() -> engineB.decrypt(subject, ciphertext))
          .isInstanceOf(KeyNotFoundException.class);
      org.assertj.core.api.Assertions.assertThatThrownBy(() -> engineA.decrypt(subject, ciphertext))
          .as("the key deletion committed before the error")
          .isInstanceOf(KeyNotFoundException.class);

      engineA.deleteKey(subject);

      assertThat(heard).as("the retry publishes the forget again").hasSize(2);
      assertThat(heard.get(1)).isEqualTo(heard.get(0));
      assertThat(exhausted.isListening()).isTrue();
    }
  }

  @Test
  void nullArgumentsAreRefused() {
    assertThatIllegalArgumentException()
        .isThrownBy(() -> new InProcessCryptoForgetSignal(null))
        .withMessage("database must not be null");
    try (var signal = new InProcessCryptoForgetSignal(database)) {
      assertThatIllegalArgumentException()
          .isThrownBy(() -> signal.subscribe(null, () -> {}))
          .withMessage("listener must not be null");
      assertThatIllegalArgumentException()
          .isThrownBy(() -> signal.subscribe(token -> {}, null))
          .withMessage("onListening must not be null");
      assertThat(signal.toString()).contains(database.file().toString());
    }
  }

  private CryptoEngine cached(InProcessCryptoForgetSignal signal) {
    return CachedCryptoEngine.builder()
        .delegate(SqliteCryptoEngine.builder().database(database).build())
        .forgetSignal(signal)
        .build();
  }

  private static void await(CountDownLatch latch) {
    try {
      latch.await(10, TimeUnit.SECONDS);
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    }
  }
}
