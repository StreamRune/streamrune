package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.AtomicBatchProcessor;
import org.streamrune.core.projection.CheckpointTarget;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;

/**
 * What {@link ConsumerCheckpoint} asks of the offset store and the processor it holds, call by
 * call, and which of the two sources it takes them from.
 */
class ConsumerCheckpointTest {

  private static final ProjectionName NAME = ProjectionName.of("orders");
  private static final AtomicBatchProcessor.ProjectionUpdater UPDATER = repository -> {};

  private final List<String> calls = new ArrayList<>();
  private final RecordingStore eventStoreOffsets = new RecordingStore("events");
  private final RecordingProcessor eventStoreCommits = new RecordingProcessor("events");
  private final RecordingStore readModelOffsets = new RecordingStore("models");
  private final RecordingProcessor readModelCommits = new RecordingProcessor("models");
  private final CheckpointTarget readModels =
      new CheckpointTarget("models-db", readModelOffsets, readModelCommits);

  private final Logger log = (Logger) LoggerFactory.getLogger(ConsumerCheckpoint.class);
  private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

  @BeforeEach
  void captureTheLog() {
    appender.start();
    log.addAppender(appender);
  }

  @AfterEach
  void releaseTheLog() {
    log.detachAppender(appender);
  }

  // ---- where the checkpoint lives --------------------------------------------------------------

  @Test
  void of_keepsTheGivenPairAndTargetName() {
    var checkpoint =
        ConsumerCheckpoint.of(NAME, eventStoreOffsets, eventStoreCommits, "event-store");

    assertThat(checkpoint.checkpoints()).isSameAs(eventStoreOffsets);
    assertThat(checkpoint.processor()).isSameAs(eventStoreCommits);
    assertThat(checkpoint.targetName()).isEqualTo("event-store");
  }

  @Test
  void ofTarget_takesBothHalvesAndTheNameFromTheTarget() {
    var checkpoint = ConsumerCheckpoint.ofTarget(NAME, readModels, "SomeRunner", "run(name)");

    assertThat(checkpoint.checkpoints()).isSameAs(readModelOffsets);
    assertThat(checkpoint.processor()).isSameAs(readModelCommits);
    assertThat(checkpoint.targetName()).isEqualTo("models-db");
  }

  @Test
  void ofTarget_withoutATarget_refusesAndNamesTheCallForTheOwnPair() {
    assertThatIllegalArgumentException()
        .isThrownBy(() -> ConsumerCheckpoint.ofTarget(NAME, null, "SomeRunner", "run(name)"))
        .withMessage(
            "SomeRunner projection 'orders': target is required; call run(name) to use the"
                + " runner's own pair");
  }

  @Test
  void resolve_withATarget_takesBothHalvesFromIt_neverFromTheDefaultPair() {
    var checkpoint =
        ConsumerCheckpoint.resolve(
            NAME, readModels, eventStoreOffsets, eventStoreCommits, "SomeRunner");

    checkpoint.position();
    checkpoint.stamp(7);
    checkpoint.commit(List.of(), GlobalOffset.of(5), 7, UPDATER, true);
    checkpoint.advance(GlobalOffset.of(6), 7);

    assertThat(checkpoint.targetName()).isEqualTo("models-db");
    assertThat(calls)
        .containsExactly(
            "models getLastOffset orders",
            "models stamp orders 7",
            "models prepare orders",
            "models commit orders 0 events to 5 epoch 7 in models",
            "models commit orders 0 events to 6 epoch 7 in models");
  }

  @Test
  void resolve_withoutATarget_takesTheDefaultPair_whichHasNoName() {
    var checkpoint =
        ConsumerCheckpoint.resolve(NAME, null, eventStoreOffsets, eventStoreCommits, "SomeRunner");

    assertThat(checkpoint.checkpoints()).isSameAs(eventStoreOffsets);
    assertThat(checkpoint.processor()).isSameAs(eventStoreCommits);
    assertThat(checkpoint.targetName()).isNull();
  }

  @Test
  void resolve_withoutATargetAndAWholeDefaultPair_refusesByName() {
    assertThatIllegalArgumentException()
        .isThrownBy(() -> ConsumerCheckpoint.resolve(NAME, null, null, null, "SomeRunner"))
        .withMessageStartingWith("SomeRunner projection 'orders' has no checkpoint source");
    assertThatIllegalArgumentException()
        .isThrownBy(
            () -> ConsumerCheckpoint.resolve(NAME, null, eventStoreOffsets, null, "SomeRunner"))
        .withMessageContaining("has no checkpoint source");
    assertThatIllegalArgumentException()
        .isThrownBy(
            () -> ConsumerCheckpoint.resolve(NAME, null, null, eventStoreCommits, "SomeRunner"))
        .withMessageContaining("has no checkpoint source");
  }

  @Test
  void requireWholeDefaultPair_acceptsBothOrNeither_andNamesTheMissingHalf() {
    assertThatCode(
            () -> {
              ConsumerCheckpoint.requireWholeDefaultPair(eventStoreOffsets, eventStoreCommits);
              ConsumerCheckpoint.requireWholeDefaultPair(null, null);
            })
        .doesNotThrowAnyException();
    assertThatIllegalArgumentException()
        .isThrownBy(() -> ConsumerCheckpoint.requireWholeDefaultPair(eventStoreOffsets, null))
        .withMessageStartingWith("atomicProcessor is required");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> ConsumerCheckpoint.requireWholeDefaultPair(null, eventStoreCommits))
        .withMessageStartingWith("offsetStore is required");
  }

  // ---- what each call asks of the store --------------------------------------------------------

  @Test
  void positionAndStart_readTheStoreOnEveryCall() {
    var checkpoint = own();
    eventStoreOffsets.last = GlobalOffset.of(3);
    eventStoreOffsets.start = Optional.of(GlobalOffset.of(1));
    assertThat(checkpoint.position()).isEqualTo(GlobalOffset.of(3));
    eventStoreOffsets.last = GlobalOffset.of(4);

    assertThat(checkpoint.position()).isEqualTo(GlobalOffset.of(4));
    assertThat(checkpoint.start()).contains(GlobalOffset.of(1));
    assertThat(calls)
        .containsExactly(
            "events getLastOffset orders",
            "events getLastOffset orders",
            "events startOffset orders");
  }

  @Test
  void stamp_goesToTheProcessorAlone() {
    own().stamp(9);

    assertThat(calls).containsExactly("events stamp orders 9");
  }

  @Test
  void commit_ofAProjectionThatWritesTheReadModel_preparesItFirst() {
    own().commit(events(2), GlobalOffset.of(8), 4, UPDATER, true);

    assertThat(calls)
        .containsExactly(
            "events prepare orders", "events commit orders 2 events to 8 epoch 4 in events");
    assertThat(eventStoreCommits.lastUpdater).isSameAs(UPDATER);
  }

  @Test
  void commit_ofAProjectionThatWritesElsewhere_preparesNothing() {
    own().commit(events(2), GlobalOffset.of(8), 0, UPDATER, false);

    assertThat(calls).containsExactly("events commit orders 2 events to 8 epoch 0 in events");
  }

  @Test
  void commit_whosePreparationFails_commitsNothing_andPassesTheFailureOn() {
    var failure = new IllegalStateException("no table");
    eventStoreCommits.prepareFailure = failure;

    assertThatThrownBy(() -> own().commit(events(1), GlobalOffset.of(1), 0, UPDATER, true))
        .isSameAs(failure);
    assertThat(calls).containsExactly("events prepare orders");
  }

  @Test
  void advance_commitsAnEmptyBatchThatWritesNothing_andPreparesNothing() {
    own().advance(GlobalOffset.of(12), 5);

    assertThat(calls).containsExactly("events commit orders 0 events to 12 epoch 5 in events");
    // Fails if the updater touches the repository it is handed.
    eventStoreCommits.lastUpdater.update(null);
  }

  @Test
  void requireNameFits_asksTheProcessor_andPassesItsRefusalOn() {
    var checkpoint = own();
    checkpoint.requireNameFits();
    assertThat(calls).containsExactly("events checkName orders");

    var refusal = new IllegalArgumentException("too long");
    eventStoreCommits.nameRefusal = refusal;
    assertThatThrownBy(checkpoint::requireNameFits).isSameAs(refusal);
  }

  @Test
  void label_namesTheProcessor_andTheTargetWhenThereIsOne() {
    var atLeastOnce = AtomicBatchProcessor.nonAtomicAtLeastOnce();

    assertThat(ConsumerCheckpoint.of(NAME, eventStoreOffsets, atLeastOnce, null).label())
        .isEqualTo("nonAtomicAtLeastOnce");
    assertThat(ConsumerCheckpoint.of(NAME, readModelOffsets, atLeastOnce, "models-db").label())
        .isEqualTo("nonAtomicAtLeastOnce (checkpoint target 'models-db')");
    assertThat(own().label()).isEqualTo(RecordingProcessor.class.getName());
  }

  // ---- the reset -------------------------------------------------------------------------------

  @Test
  void reset_looksAtTheStart_rewinds_andReadsBack() {
    eventStoreOffsets.last = GlobalOffset.of(20);

    own().reset();

    assertThat(eventStoreOffsets.last).isEqualTo(GlobalOffset.initial());
    assertThat(calls)
        .containsExactly(
            "events startOffset orders", "events reset orders", "events getLastOffset orders");
    assertThat(appender.list).isEmpty();
  }

  @Test
  void reset_thatDoesNotRewind_failsAndNamesTheStore() {
    eventStoreOffsets.last = GlobalOffset.of(20);
    eventStoreOffsets.ignoresReset = true;
    readModelOffsets.last = GlobalOffset.of(30);
    readModelOffsets.ignoresReset = true;

    assertThatThrownBy(() -> own().reset())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith(
            "OffsetStore.reset(\"orders\") of the runner's default offset store returned but the"
                + " checkpoint did not rewind to initial (still at 20)");
    assertThatThrownBy(
            () ->
                ConsumerCheckpoint.ofTarget(NAME, readModels, "SomeRunner", "reset(name)").reset())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageStartingWith(
            "OffsetStore.reset(\"orders\") of checkpoint target 'models-db' returned but the"
                + " checkpoint did not rewind to initial (still at 30)");
  }

  @Test
  void reset_ofAProjectionThatBeganAtTheHead_warnsThatItReplaysFromTheFirstEvent() {
    eventStoreOffsets.start = Optional.of(GlobalOffset.of(15));
    eventStoreOffsets.last = GlobalOffset.of(20);

    own().reset();

    assertThat(appender.list)
        .singleElement()
        .satisfies(
            event -> {
              assertThat(event.getLevel()).isEqualTo(Level.WARN);
              assertThat(event.getFormattedMessage())
                  .startsWith("Projection 'orders' began at the head, after offset 15.");
            });
  }

  @Test
  void reset_ofAProjectionThatBeganAtTheFirstEvent_warnsOfNothing() {
    eventStoreOffsets.start = Optional.of(GlobalOffset.initial());

    own().reset();

    assertThat(appender.list).isEmpty();
  }

  // ---- support ---------------------------------------------------------------------------------

  private ConsumerCheckpoint own() {
    return ConsumerCheckpoint.of(NAME, eventStoreOffsets, eventStoreCommits, null);
  }

  private static List<EventEnvelope> events(int count) {
    return Collections.nCopies(count, null);
  }

  /** One position in memory; writes down each call with the store's label. */
  private final class RecordingStore implements OffsetStore {

    private final String label;
    private GlobalOffset last = GlobalOffset.initial();
    private Optional<GlobalOffset> start = Optional.empty();
    private boolean ignoresReset;

    private RecordingStore(String label) {
      this.label = label;
    }

    @Override
    public GlobalOffset getLastOffset(ProjectionName name) {
      calls.add(label + " getLastOffset " + name.value());
      return last;
    }

    @Override
    public void saveOffset(ProjectionName name, GlobalOffset offset) {
      calls.add(label + " saveOffset " + name.value());
      last = offset;
    }

    @Override
    public Optional<GlobalOffset> startOffset(ProjectionName name) {
      calls.add(label + " startOffset " + name.value());
      return start;
    }

    @Override
    public void reset(ProjectionName name) {
      calls.add(label + " reset " + name.value());
      if (!ignoresReset) {
        last = GlobalOffset.initial();
      }
    }
  }

  /** Commits nothing; writes down each call with the processor's label and the store handed in. */
  private final class RecordingProcessor implements AtomicBatchProcessor {

    private final String label;
    private ProjectionUpdater lastUpdater;
    private RuntimeException prepareFailure;
    private RuntimeException nameRefusal;

    private RecordingProcessor(String label) {
      this.label = label;
    }

    @Override
    public void executeAtomically(
        ProjectionName name,
        List<EventEnvelope> batch,
        GlobalOffset newOffset,
        long fencingEpoch,
        ProjectionUpdater updater,
        OffsetStore offsets) {
      calls.add(
          "%s commit %s %d events to %d epoch %d in %s"
              .formatted(
                  label,
                  name.value(),
                  batch.size(),
                  newOffset.value(),
                  fencingEpoch,
                  ((RecordingStore) offsets).label));
      lastUpdater = updater;
    }

    @Override
    public void stampFencingEpoch(ProjectionName name, long fencingEpoch) {
      calls.add(label + " stamp " + name.value() + " " + fencingEpoch);
    }

    @Override
    public void checkProjectionName(ProjectionName name) {
      calls.add(label + " checkName " + name.value());
      if (nameRefusal != null) {
        throw nameRefusal;
      }
    }

    @Override
    public void prepareReadModel(ProjectionName name) {
      calls.add(label + " prepare " + name.value());
      if (prepareFailure != null) {
        throw prepareFailure;
      }
    }
  }
}
