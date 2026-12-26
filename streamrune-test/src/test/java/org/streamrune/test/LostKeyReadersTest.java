package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.crypto.CryptoEngine;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubjectId;
import org.streamrune.core.types.Version;
import org.streamrune.crypto.CryptoShreddingModule;
import org.streamrune.runtime.MultiProjectionRunner;

/**
 * What the readers of an event do when its key is missing without a record of an erasure: they stop
 * or retry. No read model gets the {@code [REDACTED]} of an erased subject, and once the keys are
 * back the event is read as it was written.
 */
class LostKeyReadersTest {

  record Registered(String userId, @Encrypted(subjectId = "userId") String email)
      implements DomainEvent {}

  record UserView(String userId, String email) {}

  private static final ProjectionName USERS = ProjectionName.of("users");
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("user"), AggregateId.of("u-1"));

  private final KeyStores keys = new KeyStores();
  private final InMemoryEventStore events =
      new InMemoryEventStore(
          SimpleEventTypeRegistry.builder().registerEvent("Registered", Registered.class).build(),
          keys);
  private final InMemoryProjectionRepository readModels = new InMemoryProjectionRepository();
  private final InMemoryProjectionDeadLetterStore deadLetters =
      new InMemoryProjectionDeadLetterStore();

  @BeforeEach
  void anEventWhoseKeyIsLost() {
    events.append(
        STREAM,
        List.of(
            EventStoreFixture.event(
                STREAM,
                new Version(1),
                EventType.of("Registered"),
                new Registered("u-1", "a@example.com"))),
        Version.initial());
    keys.lose();
  }

  @Test
  void everyReadOfTheStreamFailsAsOneToRetry() {
    assertRetryable(() -> events.load(STREAM));
    assertRetryable(() -> events.readStream(STREAM, Version.initial(), 10));
    assertRetryable(() -> events.readGlobalStream(GlobalOffset.initial(), 10));

    keys.restore();
    assertEquals(
        new Registered("u-1", "a@example.com"),
        events.readStream(STREAM, Version.initial(), 10).getFirst().event());
  }

  private static void assertRetryable(Executable read) {
    var failure = assertThrows(EventStoreException.class, read);
    assertEquals(EventStoreException.class, failure.getClass(), "not the poison of an event");
    Throwable cause = failure;
    while (cause != null && cause.getClass() != CryptoOperationException.class) {
      cause = cause.getCause();
    }
    assertNotNull(cause, "the crypto failure stays in the cause chain");
  }

  /** Also the strategies that move past a batch: this batch is not at fault. */
  @ParameterizedTest
  @EnumSource(ProjectionErrorStrategy.class)
  void aProjectionWaitsForTheKeyAndWritesNothing(ProjectionErrorStrategy strategy)
      throws Exception {
    try (var runner = runner(strategy)) {
      runner.start();
      ProjectionRunnerGuideSamplesTest.waitUntil(() -> keys.misses.get() >= 3);

      assertEquals(0, readModels.rowCount(USERS));
      assertEquals(GlobalOffset.initial(), readModels.committedOffset(USERS));
      assertEquals(List.of(), deadLetters.all());

      keys.restore();
      ProjectionRunnerGuideSamplesTest.waitUntil(() -> readModels.rowCount(USERS) == 1);
    }
    assertEquals(
        Optional.of(new UserView("u-1", "a@example.com")),
        readModels.findById(USERS, "u-1", UserView.class));
  }

  /** The other side of the rule: the erasure of the subject lets the projection go on. */
  @Test
  void aForgetOfTheSubjectLetsTheProjectionGoOn() throws Exception {
    keys.deleteKey(SubjectId.of("u-1"));
    try (var runner = runner(ProjectionErrorStrategy.HALT)) {
      runner.start();
      ProjectionRunnerGuideSamplesTest.waitUntil(() -> readModels.rowCount(USERS) == 1);
    }
    assertEquals(
        Optional.of(new UserView("u-1", CryptoShreddingModule.REDACTED)),
        readModels.findById(USERS, "u-1", UserView.class));
  }

  private MultiProjectionRunner runner(ProjectionErrorStrategy strategy) {
    var projection =
        new BaseProjection(readModels, "users") {
          @Override
          public void process(List<EventEnvelope> batch) {
            for (var envelope : batch) {
              if (envelope.event() instanceof Registered e) {
                save(e.userId(), new UserView(e.userId(), e.email()));
              }
            }
          }
        };
    return MultiProjectionRunner.builder()
        .eventStore(events)
        .offsetStore(readModels)
        .atomicProcessor(readModels)
        .deadLetterStore(deadLetters)
        .register(USERS, projection, strategy, ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
        .build();
  }

  /** An engine whose key store can be swapped for an empty one, as a wrong or lost volume does. */
  private static final class KeyStores implements CryptoEngine {
    private final InMemoryCryptoEngine own = new InMemoryCryptoEngine();
    private volatile InMemoryCryptoEngine current = own;
    private final AtomicInteger misses = new AtomicInteger();

    void lose() {
      current = new InMemoryCryptoEngine();
    }

    void restore() {
      current = own;
    }

    @Override
    public byte[] encrypt(SubjectId subjectId, byte[] plaintext) {
      return current.encrypt(subjectId, plaintext);
    }

    @Override
    public byte[] decrypt(SubjectId subjectId, byte[] ciphertext) {
      try {
        return current.decrypt(subjectId, ciphertext);
      } catch (CryptoOperationException e) {
        misses.incrementAndGet();
        throw e;
      }
    }

    @Override
    public void deleteKey(SubjectId subjectId) {
      current.deleteKey(subjectId);
    }

    @Override
    public boolean isKeyAvailable(SubjectId subjectId) {
      return current.isKeyAvailable(subjectId);
    }
  }
}
