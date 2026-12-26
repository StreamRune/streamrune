package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.streamrune.test.AtomicBatchProcessorContract.batch;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionErrorClassifier;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.test.AtomicBatchProcessorContract.ContractView;

/**
 * What a transactional, fencing {@link AtomicBatchProcessor} does with a write its store refuses
 * when the updater catches the exception and returns: the batch or the replay still fails and
 * commits nothing, and the failure is classified as the refusal is. {@link
 * AtomicBatchProcessorContract} holds the promises without a caught failure.
 *
 * <p>To run it on a processor of your own, extend it and implement the four hooks as for {@link
 * AtomicBatchProcessorContract}. The shipped processors run it as a nested class of their {@code
 * AtomicBatchProcessorContract} tests.
 */
public abstract class AtomicBatchProcessorFailureContract {

  private static final AtomicInteger NAMES = new AtomicInteger();

  /** For a subclass that supplies the processor under test through the hooks. */
  protected AtomicBatchProcessorFailureContract() {}

  /**
   * The processor under test.
   *
   * @return the processor under test
   */
  protected abstract AtomicBatchProcessor processor();

  /**
   * An {@link OffsetStore} over the same checkpoint the processor advances.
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
   * A projection name no other test in this JVM has used.
   *
   * @return a fresh projection name
   */
  protected ProjectionName freshName() {
    return ProjectionName.of("failure_contract_" + NAMES.incrementAndGet());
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
}
