package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionCommitFencedException;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/**
 * What a processor that is both {@link AtomicBatchProcessor#transactional()} and {@link
 * AtomicBatchProcessor#fencesCheckpoint()} promises. {@code transactional()}: (i) the repository
 * handed to the updater is non-null; (ii) an updater exception commits nothing; (iii) a write
 * through the handed repository and the checkpoint become visible together, never one without the
 * other. {@code fencesCheckpoint()}: (iv) a stale epoch is rejected before the updater runs, and
 * the checkpoint does not move. (v) {@code writesTo(this)} is true, and stays true through a {@link
 * Proxy} that forwards to the real object. And what {@link AtomicBatchProcessor#serializesReplay()}
 * {@code == true} promises: a replay and a batch of one projection never run at the same time, a
 * replay applies its writes all-or-nothing, and it moves neither the offset nor the epoch; and,
 * where the lock is per projection ({@link #locksPerProjection()}), a replay of one projection does
 * not wait for an open batch of another. The updater's exception reaches the caller unchanged, the
 * same instance, from a batch and from a replay; a write failure the updater catches still fails
 * the batch or the replay; an after-commit action that throws leaves the batch committed ({@link
 * #rethrowsAfterCommitFailures()}). Run by {@code InMemoryProjectionRepositoryContractTest}
 * (streamrune-test) and {@code JdbcProjectionRepositoryContractTest} (streamrune-postgres): the
 * test-time half of "startup verifies the shared transaction" — the static {@code
 * ProjectionDeliveryPolicy} and {@code ProjectionFencingPolicy} trust the two flags, this suite is
 * what makes them honest.
 */
public abstract class AtomicBatchProcessorContract {

  private static final StreamId CONTRACT_STREAM =
      StreamId.of(AggregateType.of("contract"), AggregateId.of("contract-stream"));

  private static final AtomicInteger NAMES = new AtomicInteger();

  /** For a subclass that supplies the store under test through the abstract hooks. */
  protected AtomicBatchProcessorContract() {}

  /**
   * The processor under test. It must also be the {@link ProjectionRepository} it writes through.
   *
   * @return the processor under test
   */
  protected abstract AtomicBatchProcessor processor();

  /**
   * A repository whose {@code writeTargetIdentity()} names a DIFFERENT store than the processor.
   *
   * @return a repository of another store
   */
  protected abstract ProjectionRepository repositoryOfAnotherStore();

  /**
   * An {@link OffsetStore} over the SAME checkpoint the processor advances.
   *
   * @return the offset store that shares the processor's checkpoint
   */
  protected abstract OffsetStore offsetStore();

  /**
   * The checkpoint as a second reader sees it (another connection for JDBC).
   *
   * @param name the projection
   * @return the committed checkpoint
   */
  protected abstract GlobalOffset committedOffset(ProjectionName name);

  /**
   * A read-model row as a second reader sees it (another connection for JDBC), or empty.
   *
   * @param name the projection
   * @param id the row id
   * @return the committed row, or empty
   */
  protected abstract Optional<ContractView> readFromOutside(ProjectionName name, String id);

  /**
   * Whether the processor's lock is per projection, so a replay of one projection runs while a
   * batch of another is open (PostgreSQL's checkpoint-row lock, the in-memory per-projection
   * monitor: yes). A store whose write lock spans every projection returns {@code false} (SQLite,
   * whose write lock covers the whole database file): there a replay of one projection waits for an
   * open batch of any other, and the case that proves the opposite is skipped.
   *
   * @return {@code true} if the lock a batch and a replay take is per projection
   */
  protected boolean locksPerProjection() {
    return true;
  }

  /**
   * Whether a {@link RuntimeException} of an after-commit action reaches the caller of {@code
   * executeAtomically} once every action has run. {@code false} by default: a production processor
   * logs it and returns normally, because the batch is committed, and a batch reported as failed
   * would be retried, rejected by the overlap guard and drop the projection to standby. A test
   * double that rethrows it so that a test sees it ({@code InMemoryProjectionRepository}) returns
   * {@code true}; with it too the batch and its checkpoint stay committed.
   *
   * @return {@code true} if the first failure of an after-commit action is rethrown
   */
  protected boolean rethrowsAfterCommitFailures() {
    return false;
  }

  /**
   * The processor under test seen as the repository it writes through.
   *
   * @return {@link #processor()} as a {@link ProjectionRepository}
   */
  protected ProjectionRepository repository() {
    return (ProjectionRepository) processor();
  }

  /**
   * A projection name no other test in this JVM has used.
   *
   * @return a fresh projection name
   */
  protected ProjectionName freshName() {
    return ProjectionName.of("contract_" + NAMES.incrementAndGet());
  }

  /**
   * The read model the contract writes.
   *
   * @param id the row id
   * @param value the payload
   */
  public record ContractView(String id, String value) {
    /**
     * Jackson creator, so a serializing store can read the row back.
     *
     * @param id the row id
     * @param value the payload
     */
    @JsonCreator
    public ContractView(@JsonProperty("id") String id, @JsonProperty("value") String value) {
      this.id = id;
      this.value = value;
    }
  }

  /**
   * The event the contract's batches carry.
   *
   * @param payload the payload
   */
  public record ContractEvent(String payload) implements DomainEvent {}

  /**
   * One envelope per global offset in {@code [fromOffset, toOffset]}.
   *
   * @param fromOffset the first global offset, inclusive
   * @param toOffset the last global offset, inclusive
   * @return the batch
   */
  protected static List<EventEnvelope> batch(long fromOffset, long toOffset) {
    var events = new ArrayList<EventEnvelope>();
    for (long o = fromOffset; o <= toOffset; o++) {
      events.add(
          new EventEnvelope(
              GlobalOffset.of(o),
              CONTRACT_STREAM,
              new Version(o),
              new EventType("ContractEvent"),
              new ContractEvent("p" + o),
              new EventMetadata(
                  IdGenerator.generateEventId(),
                  IdGenerator.generateCommandId(),
                  null,
                  CorrelationId.of("contract"),
                  null,
                  null,
                  Instant.now())));
    }
    return events;
  }

  /** The processor declares both capabilities this suite proves. */
  @Test
  public void declaresTransactionalAndFencesCheckpoint() {
    assertTrue(processor().transactional(), "the suite proves transactional()");
    assertTrue(processor().fencesCheckpoint(), "the suite proves fencesCheckpoint()");
  }

  /** (i) The updater always receives a repository. */
  @Test
  public void handedRepositoryIsNonNull() {
    var name = freshName();
    var handed = new AtomicReference<ProjectionRepository>();
    processor()
        .executeAtomically(name, batch(1, 1), GlobalOffset.of(1), 0L, handed::set, offsetStore());
    assertNotNull(handed.get(), "(i) a transactional processor always hands a repository");
  }

  /** (ii) An updater exception rolls back the write and the checkpoint; the rerun applies once. */
  @Test
  public void updaterExceptionCommitsNothing_andTheRerunAppliesOnce() {
    var name = freshName();
    var attempts = new AtomicInteger();
    assertThrows(
        IllegalStateException.class,
        () ->
            processor()
                .executeAtomically(
                    name,
                    batch(1, 2),
                    GlobalOffset.of(2),
                    0L,
                    repo -> {
                      attempts.incrementAndGet();
                      repo.save(name, "a", new ContractView("a", "first"));
                      throw new IllegalStateException("boom after the write");
                    },
                    offsetStore()));
    assertTrue(readFromOutside(name, "a").isEmpty(), "(ii) the write was rolled back");
    assertEquals(GlobalOffset.initial(), committedOffset(name), "(ii) the checkpoint did not move");

    processor()
        .executeAtomically(
            name,
            batch(1, 2),
            GlobalOffset.of(2),
            0L,
            repo -> {
              attempts.incrementAndGet();
              repo.save(name, "a", new ContractView("a", "second"));
            },
            offsetStore());
    assertEquals(2, attempts.get());
    assertEquals(Optional.of(new ContractView("a", "second")), readFromOutside(name, "a"));
    assertEquals(GlobalOffset.of(2), committedOffset(name));
  }

  /** (iii) The write and the checkpoint move are invisible until both commit. */
  @Test
  public void writeAndCheckpointBecomeVisibleTogether_neverOneWithoutTheOther() {
    var name = freshName();
    processor()
        .executeAtomically(
            name,
            batch(1, 3),
            GlobalOffset.of(3),
            0L,
            repo -> {
              repo.save(name, "a", new ContractView("a", "v"));
              // (iii) inside the transaction a second reader sees NEITHER the row NOR the move.
              assertTrue(readFromOutside(name, "a").isEmpty(), "row invisible before commit");
              assertEquals(GlobalOffset.initial(), committedOffset(name), "checkpoint unmoved");
            },
            offsetStore());
    assertEquals(Optional.of(new ContractView("a", "v")), readFromOutside(name, "a"));
    assertEquals(GlobalOffset.of(3), committedOffset(name));
    assertEquals(GlobalOffset.of(3), offsetStore().getLastOffset(name), "same checkpoint");
  }

  /** (iv) A commit from a superseded epoch fails before the updater writes anything. */
  @Test
  public void staleEpochIsRejectedBeforeTheUpdaterRuns() {
    var name = freshName();
    processor().stampFencingEpoch(name, 2L);
    var updaterRan = new AtomicBoolean();
    var rejection =
        assertThrows(
            ProjectionCommitFencedException.class,
            () ->
                processor()
                    .executeAtomically(
                        name,
                        batch(1, 1),
                        GlobalOffset.of(1),
                        1L,
                        repo -> {
                          updaterRan.set(true);
                          repo.save(name, "a", new ContractView("a", "stale"));
                        },
                        offsetStore()));
    assertEquals(ProjectionCommitFencedException.Guard.EPOCH_FENCE, rejection.guard());
    assertFalse(updaterRan.get(), "(iv) the fence runs before the updater");
    assertTrue(readFromOutside(name, "a").isEmpty());
    assertEquals(GlobalOffset.initial(), committedOffset(name));
  }

  /** A batch that starts at or before the checkpoint is rejected and not applied twice. */
  @Test
  public void overlappingBatchIsRejected_andTheReadModelIsNotDoubleApplied() {
    var name = freshName();
    processor()
        .executeAtomically(
            name,
            batch(1, 2),
            GlobalOffset.of(2),
            0L,
            repo -> repo.save(name, "a", new ContractView("a", "once")),
            offsetStore());
    var overlap =
        assertThrows(
            ProjectionCommitFencedException.class,
            () ->
                processor()
                    .executeAtomically(
                        name,
                        batch(2, 3),
                        GlobalOffset.of(3),
                        0L,
                        repo -> repo.save(name, "a", new ContractView("a", "twice")),
                        offsetStore()));
    assertEquals(ProjectionCommitFencedException.Guard.OVERLAP, overlap.guard());
    assertEquals(Optional.of(new ContractView("a", "once")), readFromOutside(name, "a"));
    assertEquals(GlobalOffset.of(2), committedOffset(name));

    var nonAdvancing =
        assertThrows(
            ProjectionCommitFencedException.class,
            () ->
                processor()
                    .executeAtomically(
                        name, List.of(), GlobalOffset.of(2), 0L, repo -> {}, offsetStore()));
    assertEquals(ProjectionCommitFencedException.Guard.MONOTONIC, nonAdvancing.guard());
  }

  /** A replay writes behind the checkpoint and moves neither the offset nor the epoch. */
  @Test
  public void replayAppliesItsWrites_andMovesNeitherTheOffsetNorTheEpoch() {
    var name = freshName();
    assertTrue(processor().serializesReplay(), "the processor serializes a replay with a batch");
    processor().stampFencingEpoch(name, 5L);
    processor()
        .executeAtomically(
            name,
            batch(1, 3),
            GlobalOffset.of(3),
            5L,
            repo -> repo.save(name, "a", new ContractView("a", "live")),
            offsetStore());
    var handed = new AtomicReference<ProjectionRepository>();

    processor()
        .executeReplay(
            name,
            batch(2, 2),
            repo -> {
              handed.set(repo);
              repo.save(name, "b", new ContractView("b", "replayed"));
              assertTrue(readFromOutside(name, "b").isEmpty(), "row invisible before the commit");
            });

    assertNotNull(handed.get(), "a replay is handed a repository like a batch");
    assertEquals(Optional.of(new ContractView("b", "replayed")), readFromOutside(name, "b"));
    assertEquals(Optional.of(new ContractView("a", "live")), readFromOutside(name, "a"));
    assertEquals(GlobalOffset.of(3), committedOffset(name), "the offset did not move");
    // The epoch did not move either: the leader's next batch commits, an older epoch is rejected.
    assertThrows(
        ProjectionCommitFencedException.class,
        () ->
            processor()
                .executeAtomically(
                    name, batch(4, 4), GlobalOffset.of(4), 4L, repo -> {}, offsetStore()));
    processor()
        .executeAtomically(name, batch(4, 4), GlobalOffset.of(4), 5L, repo -> {}, offsetStore());
    assertEquals(GlobalOffset.of(4), committedOffset(name));
  }

  /** A replay for a projection that has no checkpoint yet leaves it at the start. */
  @Test
  public void replayForAProjectionWithoutACheckpoint_leavesTheCheckpointAtTheStart() {
    var name = freshName();
    processor()
        .executeReplay(name, batch(1, 1), repo -> repo.save(name, "a", new ContractView("a", "r")));
    assertEquals(Optional.of(new ContractView("a", "r")), readFromOutside(name, "a"));
    assertEquals(GlobalOffset.initial(), committedOffset(name));
    assertEquals(GlobalOffset.initial(), offsetStore().getLastOffset(name));
  }

  /** A replay whose updater throws commits nothing; its after-commit actions never run. */
  @Test
  public void replayUpdaterExceptionCommitsNothing() {
    var name = freshName();
    var afterCommitRan = new AtomicBoolean();
    assertThrows(
        IllegalStateException.class,
        () ->
            processor()
                .executeReplay(
                    name,
                    batch(1, 1),
                    repo -> {
                      repo.save(name, "a", new ContractView("a", "replayed"));
                      repo.afterCommit(() -> afterCommitRan.set(true));
                      throw new IllegalStateException("boom after the write");
                    }));
    assertTrue(readFromOutside(name, "a").isEmpty(), "the replayed write was rolled back");
    assertFalse(afterCommitRan.get());
    assertEquals(GlobalOffset.initial(), committedOffset(name));

    var ran = new AtomicReference<String>();
    processor()
        .executeReplay(
            name,
            batch(1, 1),
            repo -> {
              repo.save(name, "a", new ContractView("a", "replayed"));
              repo.afterCommit(
                  () ->
                      ran.set(
                          readFromOutside(name, "a").isPresent() ? "after-commit" : "too-early"));
            });
    assertEquals("after-commit", ran.get());
  }

  /** A replay does not start while a batch of the same projection is open. */
  @Test
  public void replayWaitsForAnOpenBatchOfTheSameProjection() throws InterruptedException {
    var name = freshName();
    assertSecondWaitsForFirst(
        updater ->
            processor()
                .executeAtomically(
                    name, batch(1, 1), GlobalOffset.of(1), 0L, updater, offsetStore()),
        updater -> processor().executeReplay(name, batch(1, 1), updater));
  }

  /** A batch does not start while a replay of the same projection is open. */
  @Test
  public void batchWaitsForAnOpenReplayOfTheSameProjection() throws InterruptedException {
    var name = freshName();
    assertSecondWaitsForFirst(
        updater -> processor().executeReplay(name, batch(1, 1), updater),
        updater ->
            processor()
                .executeAtomically(
                    name, batch(1, 1), GlobalOffset.of(1), 0L, updater, offsetStore()));
  }

  /** A replay of one projection does not wait for an open batch of another. */
  @Test
  public void replayDoesNotWaitForAnOpenBatchOfAnotherProjection() throws InterruptedException {
    Assumptions.assumeTrue(locksPerProjection(), "the store's write lock spans every projection");
    var open = freshName();
    var other = freshName();
    var firstIsOpen = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var failure = new AtomicReference<Throwable>();
    Thread first =
        Thread.ofPlatform()
            .start(
                () -> {
                  try {
                    processor()
                        .executeAtomically(
                            open,
                            batch(1, 1),
                            GlobalOffset.of(1),
                            0L,
                            repo -> {
                              firstIsOpen.countDown();
                              awaitRelease(release);
                            },
                            offsetStore());
                  } catch (Throwable t) {
                    failure.set(t);
                  }
                });
    try {
      assertTrue(firstIsOpen.await(30, TimeUnit.SECONDS), "the first transaction opened");
      var replayed = new AtomicBoolean();
      processor().executeReplay(other, batch(1, 1), repo -> replayed.set(true));
      assertTrue(replayed.get(), "the lock is per projection");
    } finally {
      release.countDown();
      first.join(30_000);
    }
    assertNull(failure.get());
  }

  /**
   * Opens {@code first} and holds its updater, starts {@code second} on another thread, and asserts
   * that the second updater runs only after the first transaction is over.
   */
  private static void assertSecondWaitsForFirst(
      Consumer<AtomicBatchProcessor.ProjectionUpdater> first,
      Consumer<AtomicBatchProcessor.ProjectionUpdater> second)
      throws InterruptedException {
    var firstIsOpen = new CountDownLatch(1);
    var release = new CountDownLatch(1);
    var firstIsOver = new AtomicBoolean();
    var secondRanWhileFirstWasOpen = new AtomicBoolean();
    var secondRan = new CountDownLatch(1);
    var failure = new AtomicReference<Throwable>();
    Thread holder =
        Thread.ofPlatform()
            .start(
                () -> {
                  try {
                    first.accept(
                        repo -> {
                          firstIsOpen.countDown();
                          awaitRelease(release);
                          firstIsOver.set(true);
                        });
                  } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                  }
                });
    assertTrue(firstIsOpen.await(30, TimeUnit.SECONDS), "the first transaction opened");
    Thread waiter =
        Thread.ofPlatform()
            .start(
                () -> {
                  try {
                    second.accept(
                        repo -> {
                          secondRanWhileFirstWasOpen.set(!firstIsOver.get());
                          secondRan.countDown();
                        });
                  } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                    secondRan.countDown();
                  }
                });
    try {
      assertFalse(
          secondRan.await(500, TimeUnit.MILLISECONDS),
          "the second transaction must wait while the first holds the projection's lock");
    } finally {
      release.countDown();
      holder.join(30_000);
      waiter.join(30_000);
    }
    assertNull(failure.get());
    assertTrue(secondRan.await(0, TimeUnit.MILLISECONDS), "the second transaction ran afterwards");
    assertFalse(secondRanWhileFirstWasOpen.get());
  }

  private static void awaitRelease(CountDownLatch release) {
    try {
      if (!release.await(60, TimeUnit.SECONDS)) {
        throw new IllegalStateException("the open transaction was never released");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /** An after-commit action sees the committed write, and never runs after a rollback. */
  @Test
  public void afterCommitRunsAfterTheCommit_andIsDroppedOnRollback() {
    var name = freshName();
    var ran = new AtomicReference<String>();
    processor()
        .executeAtomically(
            name,
            batch(1, 1),
            GlobalOffset.of(1),
            0L,
            repo -> {
              repo.save(name, "a", new ContractView("a", "v"));
              repo.afterCommit(
                  () ->
                      ran.set(
                          readFromOutside(name, "a").isPresent() ? "after-commit" : "too-early"));
            },
            offsetStore());
    assertEquals("after-commit", ran.get());

    var dropped = new AtomicBoolean();
    assertThrows(
        IllegalStateException.class,
        () ->
            processor()
                .executeAtomically(
                    name,
                    batch(2, 2),
                    GlobalOffset.of(2),
                    0L,
                    repo -> {
                      repo.afterCommit(() -> dropped.set(true));
                      throw new IllegalStateException("rollback");
                    },
                    offsetStore()));
    assertFalse(dropped.get(), "an after-commit action of a rolled-back transaction never runs");
  }

  /** (v) The processor writes to its own store and not to another one. */
  @Test
  public void writesToItself_andNotToAnotherStore() {
    assertTrue(processor().writesTo(repository()), "(v)");
    assertFalse(processor().writesTo(repositoryOfAnotherStore()));
  }

  /** (v) A forwarding proxy on either side keeps {@code writesTo} true. */
  @Test
  public void writesToStaysTrueThroughAForwardingProxyOnEitherSide() {
    Object real = processor();
    InvocationHandler forward = (proxy, method, args) -> method.invoke(real, args);
    var proxied =
        Proxy.newProxyInstance(
            getClass().getClassLoader(),
            new Class<?>[] {ProjectionRepository.class, AtomicBatchProcessor.class},
            forward);
    var proxiedProcessor = (AtomicBatchProcessor) proxied;
    var proxiedRepository = (ProjectionRepository) proxied;
    assertTrue(processor().writesTo(proxiedRepository), "real processor, proxied repository");
    assertTrue(proxiedProcessor.writesTo(repository()), "proxied processor, real repository");
    assertTrue(proxiedProcessor.writesTo(proxiedRepository), "both proxied");
    assertFalse(proxiedProcessor.writesTo(repositoryOfAnotherStore()));
  }

  /**
   * The updater's exception reaches the caller of {@code executeAtomically} and of {@code
   * executeReplay} as the same instance, whatever its type: the processor neither wraps nor
   * replaces it, so the caller classifies the application's own failure.
   */
  @Test
  public void anUpdatersExceptionReachesTheCallerAsTheSameInstance() {
    var name = freshName();
    for (RuntimeException failure :
        List.of(
            new IllegalArgumentException("the updater's own failure"),
            new EventStoreException("a store failure the updater lets out"))) {
      var fromTheBatch =
          assertThrows(
              RuntimeException.class,
              () ->
                  processor()
                      .executeAtomically(
                          name,
                          batch(1, 1),
                          GlobalOffset.of(1),
                          0L,
                          repo -> {
                            repo.save(name, "a", new ContractView("a", "batch"));
                            throw failure;
                          },
                          offsetStore()));
      assertSame(failure, fromTheBatch, "executeAtomically");
      var fromTheReplay =
          assertThrows(
              RuntimeException.class,
              () ->
                  processor()
                      .executeReplay(
                          name,
                          batch(1, 1),
                          repo -> {
                            repo.save(name, "a", new ContractView("a", "replay"));
                            throw failure;
                          }));
      assertSame(failure, fromTheReplay, "executeReplay");
    }
    assertTrue(readFromOutside(name, "a").isEmpty(), "nothing was committed");
    assertEquals(GlobalOffset.initial(), committedOffset(name));
  }

  /**
   * A write the store refuses fails its transaction, also when the updater catches the exception
   * and returns: the batch and the replay throw an {@link EventStoreException} and apply nothing,
   * so a replayer keeps the range's dead-letter entry. The refused value holds U+0000, which every
   * store refuses as PostgreSQL's {@code jsonb} does.
   */
  @Test
  public void aCaughtWriteFailureCommitsNothing() {
    var name = freshName();
    processor().prepareReadModel(name);
    var caught = new AtomicInteger();
    var afterCommitRan = new AtomicBoolean();
    AtomicBatchProcessor.ProjectionUpdater updater =
        repo -> {
          repo.afterCommit(() -> afterCommitRan.set(true));
          repo.save(name, "a", new ContractView("a", "v"));
          try {
            repo.save(name, "b", new ContractView("b", "refused \u0000"));
          } catch (EventStoreException _) {
            caught.incrementAndGet();
          }
        };

    assertThrows(
        EventStoreException.class,
        () -> processor().executeReplay(name, batch(1, 1), updater),
        "executeReplay");
    assertThrows(
        EventStoreException.class,
        () ->
            processor()
                .executeAtomically(
                    name, batch(1, 1), GlobalOffset.of(1), 0L, updater, offsetStore()),
        "executeAtomically");

    assertEquals(2, caught.get(), "the store refused the write");
    assertTrue(readFromOutside(name, "a").isEmpty(), "nothing was committed");
    assertEquals(GlobalOffset.initial(), committedOffset(name));
    assertFalse(afterCommitRan.get(), "an after-commit action of a discarded transaction ran");
  }

  /**
   * Catching a refused write does not change what {@code SKIP} and {@code DLQ} do: {@link
   * ProjectionErrorClassifier#DEFAULT} classifies the batch's failure as it classifies the refusal
   * itself. So a store keeps the refusal, or the cause that classifies it, in the cause chain of
   * the exception the batch fails with. What the class is, is the store's matter. A write after the
   * refusal may be refused as well or be accepted: the batch commits neither.
   */
  @Test
  public void aCaughtRefusalIsClassifiedAsIfItHadPropagated() {
    var name = freshName();
    processor().prepareReadModel(name);
    for (boolean goesOn : List.of(false, true)) {
      var refusal = new AtomicReference<EventStoreException>();
      var failure =
          assertThrows(
              EventStoreException.class,
              () ->
                  processor()
                      .executeAtomically(
                          name,
                          batch(1, 1),
                          GlobalOffset.of(1),
                          0L,
                          repo -> {
                            refusal.set(
                                assertThrows(
                                    EventStoreException.class,
                                    () -> repo.save(name, "b", new ContractView("b", "\u0000"))));
                            if (goesOn) {
                              try {
                                repo.save(name, "c", new ContractView("c", "v"));
                              } catch (EventStoreException _) {
                                // A store may refuse every write after the failed one.
                              }
                            }
                          },
                          offsetStore()));

      assertEquals(
          ProjectionErrorClassifier.DEFAULT.classify(refusal.get()),
          ProjectionErrorClassifier.DEFAULT.classify(failure));
      assertTrue(readFromOutside(name, "c").isEmpty(), "nothing was committed");
      assertEquals(GlobalOffset.initial(), committedOffset(name));
    }
  }

  /**
   * An after-commit action that throws does not fail the batch: the remaining actions run, the
   * batch and its checkpoint stay committed, and the next batch follows it. A production processor
   * logs the failure and returns normally (see {@link #rethrowsAfterCommitFailures()}).
   */
  @Test
  public void aFailingAfterCommitActionLeavesTheBatchCommitted() {
    var name = freshName();
    var failure = new IllegalStateException("the after-commit action failed");
    var laterActionRan = new AtomicBoolean();
    Executable commit =
        () ->
            processor()
                .executeAtomically(
                    name,
                    batch(1, 1),
                    GlobalOffset.of(1),
                    0L,
                    repo -> {
                      repo.save(name, "a", new ContractView("a", "v"));
                      repo.afterCommit(
                          () -> {
                            throw failure;
                          });
                      repo.afterCommit(() -> laterActionRan.set(true));
                    },
                    offsetStore());
    if (rethrowsAfterCommitFailures()) {
      assertSame(failure, assertThrows(IllegalStateException.class, commit));
    } else {
      assertDoesNotThrow(commit);
    }
    assertTrue(laterActionRan.get(), "the remaining actions still run");
    assertEquals(Optional.of(new ContractView("a", "v")), readFromOutside(name, "a"));
    assertEquals(GlobalOffset.of(1), committedOffset(name));

    processor()
        .executeAtomically(name, batch(2, 2), GlobalOffset.of(2), 0L, repo -> {}, offsetStore());
    assertEquals(GlobalOffset.of(2), committedOffset(name), "the next batch follows it");
  }
}
