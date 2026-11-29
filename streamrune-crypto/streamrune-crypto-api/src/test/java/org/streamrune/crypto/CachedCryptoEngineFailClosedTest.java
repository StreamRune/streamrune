package org.streamrune.crypto;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.github.benmanes.caffeine.cache.Ticker;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.types.SubjectId;

/**
 * What {@link CachedCryptoEngine} does when an eviction its forget channel asks for throws: it
 * evicts everything, and when that throws too it stops using its cache. The cache is made to throw
 * through its ticker, which every read, store and eviction of the cache consults — so a ticker that
 * keeps throwing also proves that a closed cache is not touched by a decrypt.
 */
class CachedCryptoEngineFailClosedTest {

  private static final SubjectId ALICE = SubjectId.of("alice");
  private static final SubjectId BOB = SubjectId.of("bob");
  private static final byte[] CIPHERTEXT = "cipher".getBytes(StandardCharsets.UTF_8);

  private final FaultyTicker ticker = new FaultyTicker();
  private final DirectForgetSignal channel = new DirectForgetSignal();
  private final CountingEngine delegate = new CountingEngine();
  private CachedCryptoEngine engine;
  private LogCapture logs;

  @BeforeEach
  void setUp() {
    logs = LogCapture.attach(CachedCryptoEngine.class);
    // The removal listener makes the cache run its maintenance on the calling thread, so that no
    // background thread reads the ticker and takes a failure meant for an eviction.
    engine =
        CachedCryptoEngine.builder()
            .delegate(delegate)
            .forgetSignal(channel)
            .ticker(ticker)
            .removalListener((key, value, cause) -> {})
            .build();
  }

  @AfterEach
  void tearDown() {
    logs.close();
  }

  @Test
  void aForgetWhoseEvictionThrowsEvictsTheWholeCache() {
    engine.decrypt(ALICE, CIPHERTEXT);
    engine.decrypt(BOB, CIPHERTEXT);
    var failure = new IllegalStateException("the cache cannot evict one subject");
    ticker.failNext(1, failure);

    Throwable thrown = thrownBy(() -> channel.forget(ALICE));

    assertSame(failure, thrown, "the channel sees the eviction's own failure");
    assertEquals(0, failure.getSuppressed().length);
    assertFalse(engine.isCacheDisabled(), "the eviction of everything succeeded");
    engine.decrypt(ALICE, CIPHERTEXT);
    engine.decrypt(BOB, CIPHERTEXT);
    assertEquals(2, delegate.decrypts(ALICE), "the forgotten subject is read from the key store");
    assertEquals(2, delegate.decrypts(BOB), "the whole cache went, not one subject");
    engine.decrypt(ALICE, CIPHERTEXT);
    assertEquals(2, delegate.decrypts(ALICE), "the cache is in use again after the eviction");
    assertTrue(logs.errors().isEmpty());
  }

  @Test
  void aForgetWhoseEvictionThrowsAnErrorEvictsTheWholeCacheAndThrowsThatError() {
    engine.decrypt(ALICE, CIPHERTEXT);
    var failure = new AssertionError("the cache cannot evict one subject");
    ticker.failNext(1, failure);

    assertSame(failure, thrownBy(() -> channel.forget(ALICE)));

    assertFalse(engine.isCacheDisabled());
    engine.decrypt(ALICE, CIPHERTEXT);
    assertEquals(2, delegate.decrypts(ALICE));
  }

  @Test
  void whenEvictingEverythingThrowsTooTheCacheIsNotUsedAgain() {
    engine.decrypt(ALICE, CIPHERTEXT);
    engine.decrypt(BOB, CIPHERTEXT);
    assertFalse(engine.isCacheDisabled());
    var failure = new IllegalStateException("the cache cannot evict");
    ticker.failAlways(failure);

    Throwable thrown = thrownBy(() -> channel.forget(ALICE));

    assertSame(failure, thrown);
    assertTrue(engine.isCacheDisabled());
    // The ticker still throws: a decrypt that read or wrote the cache would throw with it.
    assertArrayEquals(delegate.plaintext(ALICE), engine.decrypt(ALICE, CIPHERTEXT));
    assertArrayEquals(delegate.plaintext(ALICE), engine.decrypt(ALICE, CIPHERTEXT));
    engine.decrypt(BOB, CIPHERTEXT);
    assertEquals(3, delegate.decrypts(ALICE), "every decrypt goes to the delegate");
    assertEquals(2, delegate.decrypts(BOB));

    // A cache that works again stays closed: nothing was stored and nothing is read.
    ticker.heal();
    engine.decrypt(ALICE, CIPHERTEXT);
    engine.decrypt(ALICE, CIPHERTEXT);
    assertEquals(5, delegate.decrypts(ALICE));
    assertTrue(engine.isCacheDisabled());
  }

  @Test
  void closingTheCacheIsLoggedOnceWithoutTheTokenOrTheSubject() {
    engine.decrypt(ALICE, CIPHERTEXT);
    ticker.failAlways(new IllegalStateException("the cache cannot evict"));

    thrownBy(() -> channel.forget(ALICE));
    channel.forget(ALICE);
    channel.startListening();

    assertEquals(1, logs.errors().size(), "the cache is closed once and reported once");
    String message = logs.errors().getFirst().getFormattedMessage();
    assertTrue(message.contains("Restart this replica"), message);
    assertFalse(message.contains(ALICE.value()), message);
    assertFalse(message.contains(token(ALICE)), message);
  }

  @Test
  void anErrorFromBothEvictionsClosesTheCacheAndIsThrown() {
    engine.decrypt(ALICE, CIPHERTEXT);
    var failure = new AssertionError("the cache cannot evict");
    ticker.failAlways(failure);

    assertSame(failure, thrownBy(() -> channel.forget(ALICE)));

    assertTrue(engine.isCacheDisabled());
    engine.decrypt(ALICE, CIPHERTEXT);
    assertEquals(2, delegate.decrypts(ALICE));
  }

  @Test
  void oneErrorInstanceThrownByEveryStepIsThrownAsItself() {
    engine.decrypt(ALICE, CIPHERTEXT);
    // The JVM throws one preallocated OutOfMemoryError from wherever memory runs out: the eviction,
    // the eviction of everything and the release of the cache all throw this instance.
    var outOfMemory = new OutOfMemoryError("shared instance");
    ticker.failAlways(outOfMemory);

    Throwable thrown = thrownBy(() -> channel.forget(ALICE));

    assertSame(outOfMemory, thrown, "not an IllegalArgumentException for self-suppression");
    assertEquals(0, outOfMemory.getSuppressed().length);
    assertTrue(engine.isCacheDisabled());
  }

  @Test
  void theFailureOfTheSecondEvictionIsSuppressedOnTheFirst() {
    engine.decrypt(ALICE, CIPHERTEXT);
    var first = new IllegalStateException("one subject");
    var second = new IllegalStateException("everything");
    ticker.failNext(1, first);
    ticker.thenFailAlways(second);

    assertSame(first, thrownBy(() -> channel.forget(ALICE)));

    assertSame(second, first.getSuppressed()[0]);
    assertTrue(engine.isCacheDisabled());
  }

  @Test
  void aChannelThatStartsListeningWhileTheCacheCannotEvictClosesTheCache() {
    engine.decrypt(ALICE, CIPHERTEXT);
    var failure = new IllegalStateException("the cache cannot evict");
    ticker.failAlways(failure);

    assertSame(failure, thrownBy(channel::startListening));

    assertTrue(engine.isCacheDisabled());
    assertEquals(1, logs.errors().size());
    engine.decrypt(ALICE, CIPHERTEXT);
    assertEquals(2, delegate.decrypts(ALICE), "what was cached while deaf is not served");
  }

  @Test
  void anErrorWhileTheChannelStartsListeningClosesTheCacheAndIsThrown() {
    var failure = new AssertionError("the cache cannot evict");
    ticker.failAlways(failure);

    assertSame(failure, thrownBy(channel::startListening));

    assertTrue(engine.isCacheDisabled());
  }

  @Test
  void aClosedCacheAnswersLaterSignalsWithoutThrowing() {
    engine.decrypt(ALICE, CIPHERTEXT);
    ticker.failAlways(new IllegalStateException("the cache cannot evict"));
    thrownBy(() -> channel.forget(ALICE));

    assertNull(thrownBy(() -> channel.forget(BOB)), "a closed cache has nothing to evict");
    assertNull(thrownBy(channel::startListening));
    ticker.heal();
    assertNull(thrownBy(() -> channel.forget(BOB)));
    assertNull(thrownBy(channel::startListening));
    assertTrue(engine.isCacheDisabled(), "nothing opens the cache again");
  }

  @Test
  void aClosedCacheDoesNotStandInTheWayOfAnErasureOrAnswerForAKey() {
    engine.decrypt(ALICE, CIPHERTEXT);
    assertTrue(engine.isKeyAvailable(ALICE), "an open cache answers for a cached subject");
    ticker.failAlways(new IllegalStateException("the cache cannot evict"));
    thrownBy(() -> channel.forget(ALICE));

    engine.deleteKey(ALICE);

    assertEquals(List.of(ALICE), delegate.deleted);
    assertEquals(List.of(token(ALICE), token(ALICE)), channel.published);
    assertFalse(
        engine.isKeyAvailable(ALICE),
        "an entry left in a closed cache proves no key: ask the store");
    assertEquals(1, delegate.keyChecks.get());
  }

  @Test
  void aDecryptInFlightWhileTheCacheClosesStoresNothing() throws Exception {
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    delegate.onDecrypt =
        subject -> {
          entered.countDown();
          await(release);
        };
    try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
      Future<byte[]> inFlight = executor.submit(() -> engine.decrypt(ALICE, CIPHERTEXT));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      delegate.onDecrypt = subject -> {};

      ticker.failAlways(new IllegalStateException("the cache cannot evict"));
      thrownBy(() -> channel.forget(ALICE));
      release.countDown();

      // The ticker throws on a store: the decrypt returning proves that it stored nothing.
      assertArrayEquals(delegate.plaintext(ALICE), inFlight.get(10, TimeUnit.SECONDS));
    }
    engine.decrypt(ALICE, CIPHERTEXT);
    assertEquals(2, delegate.decrypts(ALICE));
  }

  @Test
  void aDecryptWaitingForItsStripeWhileTheCacheClosesDoesNotReadTheCache() throws Exception {
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    delegate.onDecrypt =
        subject -> {
          entered.countDown();
          await(release);
        };
    try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
      Future<byte[]> holder = executor.submit(() -> engine.decrypt(ALICE, CIPHERTEXT));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      delegate.onDecrypt = subject -> {};
      // Misses the open cache and waits for the stripe the first decrypt holds.
      var waiting = new CountDownLatch(1);
      Future<byte[]> waiter =
          executor.submit(
              () -> {
                waiting.countDown();
                return engine.decrypt(ALICE, CIPHERTEXT);
              });
      assertTrue(waiting.await(10, TimeUnit.SECONDS));
      Thread.sleep(50);

      ticker.failAlways(new IllegalStateException("the cache cannot evict"));
      thrownBy(() -> channel.forget(ALICE));
      release.countDown();

      // Whether it got the stripe or gave up waiting, it reads the delegate, never the cache.
      assertArrayEquals(delegate.plaintext(ALICE), holder.get(10, TimeUnit.SECONDS));
      assertArrayEquals(delegate.plaintext(ALICE), waiter.get(10, TimeUnit.SECONDS));
    }
    assertEquals(2, delegate.decrypts(ALICE));
  }

  @Test
  void aDecryptInFlightWhileTheWholeCacheIsEvictedInPlaceOfOneSubjectStaysUncached()
      throws Exception {
    var entered = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    delegate.onDecrypt =
        subject -> {
          entered.countDown();
          await(release);
        };
    try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
      Future<byte[]> inFlight = executor.submit(() -> engine.decrypt(ALICE, CIPHERTEXT));
      assertTrue(entered.await(10, TimeUnit.SECONDS));
      delegate.onDecrypt = subject -> {};

      // The eviction of the subject fails before or after it advanced the subject's counter; the
      // eviction of everything advances the counter every decrypt reads.
      ticker.failNext(1, new IllegalStateException("the cache cannot evict one subject"));
      thrownBy(() -> channel.forget(ALICE));
      release.countDown();
      inFlight.get(10, TimeUnit.SECONDS);
    }
    assertFalse(engine.isCacheDisabled());
    engine.decrypt(ALICE, CIPHERTEXT);
    assertEquals(2, delegate.decrypts(ALICE), "the result read before the forget was not stored");
  }

  private static Throwable thrownBy(Runnable action) {
    try {
      action.run();
      return null;
    } catch (Throwable thrown) {
      return thrown;
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      if (!latch.await(10, TimeUnit.SECONDS)) {
        fail("the test never released the decrypt in flight");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      fail(e);
    }
  }

  private static String token(SubjectId subject) {
    try {
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256")
                  .digest(subject.value().getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** A ticker that throws what the test tells it to, on the next reads or on every read. */
  private static final class FaultyTicker implements Ticker {
    private final AtomicInteger failuresLeft = new AtomicInteger();
    private volatile Throwable next;
    private volatile Throwable always;
    private volatile Throwable afterNext;

    void failNext(int reads, Throwable failure) {
      next = failure;
      failuresLeft.set(reads);
    }

    void failAlways(Throwable failure) {
      always = failure;
    }

    /** Once the reads of {@link #failNext} are used up, every read throws {@code failure}. */
    void thenFailAlways(Throwable failure) {
      afterNext = failure;
    }

    void heal() {
      always = null;
      afterNext = null;
      failuresLeft.set(0);
    }

    @Override
    public long read() {
      if (failuresLeft.get() > 0) {
        if (failuresLeft.decrementAndGet() == 0 && afterNext != null) {
          always = afterNext;
        }
        throw sneaky(next);
      }
      Throwable failure = always;
      if (failure != null) {
        throw sneaky(failure);
      }
      return 0;
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> RuntimeException sneaky(Throwable failure) throws T {
      throw (T) failure;
    }
  }

  /** A channel that hands each signal to its subscribers on the calling thread, unguarded. */
  private static final class DirectForgetSignal implements CryptoForgetSignal {
    private final List<Consumer<String>> listeners = new CopyOnWriteArrayList<>();
    private final List<Runnable> onListening = new CopyOnWriteArrayList<>();
    private final List<String> published = new CopyOnWriteArrayList<>();

    @Override
    public void publish(String token) {
      published.add(token);
    }

    @Override
    public void subscribe(Consumer<String> onForget, Runnable onListening) {
      listeners.add(onForget);
      this.onListening.add(onListening);
    }

    void forget(SubjectId subject) {
      published.add(token(subject));
      listeners.forEach(listener -> listener.accept(token(subject)));
    }

    void startListening() {
      onListening.forEach(Runnable::run);
    }
  }

  /** A delegate that counts its calls per subject and returns a plaintext derived from it. */
  private static final class CountingEngine implements CryptoEngine {
    private final Map<SubjectId, AtomicInteger> decrypts = new ConcurrentHashMap<>();
    private final List<SubjectId> deleted = new CopyOnWriteArrayList<>();
    private final AtomicInteger keyChecks = new AtomicInteger();
    private volatile Consumer<SubjectId> onDecrypt = subject -> {};

    int decrypts(SubjectId subject) {
      AtomicInteger count = decrypts.get(subject);
      return count == null ? 0 : count.get();
    }

    byte[] plaintext(SubjectId subject) {
      return ("plain-" + subject.value()).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public byte[] encrypt(SubjectId subjectId, byte[] plaintext) {
      return plaintext;
    }

    @Override
    public byte[] decrypt(SubjectId subjectId, byte[] ciphertext) {
      decrypts.computeIfAbsent(subjectId, s -> new AtomicInteger()).incrementAndGet();
      onDecrypt.accept(subjectId);
      return plaintext(subjectId);
    }

    @Override
    public void deleteKey(SubjectId subjectId) {
      deleted.add(subjectId);
    }

    @Override
    public boolean isKeyAvailable(SubjectId subjectId) {
      keyChecks.incrementAndGet();
      return false;
    }
  }
}
