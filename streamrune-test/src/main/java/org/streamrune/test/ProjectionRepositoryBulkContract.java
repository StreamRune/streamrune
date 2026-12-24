package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.streamrune.core.LockMode;
import org.streamrune.core.PageRequest;
import org.streamrune.core.Sort;
import org.streamrune.core.SortDirection;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;

/**
 * What {@code findAllById}, {@code saveAll} and {@code deleteAllById} of a {@link
 * ProjectionRepository} promise, whether the repository inherits them or overrides them: they leave
 * the rows, contents and versions that the single-row calls leave, one save per row and call; a
 * found row is returned in the order of the first occurrence of its id and a missing one is absent;
 * a repeated id counts once; empty input does nothing; an illegal argument is refused before the
 * first write; a call that failed can be repeated; and inside a batch the writes commit or roll
 * back with it.
 *
 * <p>Implement {@link #repository()} to run the suite on a repository. Three optional hooks add
 * what not every repository has:
 *
 * <ul>
 *   <li>{@link #supportsBatches()} with {@link #inBatch}: the cases of a batch's transaction. With
 *       {@link #runsInBatch()} the other cases run on the transaction-scoped repository too: extend
 *       the suite once for the repository and once for its transaction-scoped view.
 *   <li>{@link #runsEachCallInOneTransaction()}: the interface lets a failed call outside a batch
 *       leave some of its rows stored; a repository that applies all rows of a call or none says so
 *       here and is held to it.
 *   <li>{@link #supportsStorageOutage()} with {@link #storeWithFailingStorage(StorageFailure)}: a
 *       storage failure is the store's exception, and neither an empty nor an illegal call reaches
 *       the storage.
 * </ul>
 *
 * <p>The order in which a call locks its rows is not visible through the interface, so a store that
 * overrides the methods proves it in a test of its own. Run by {@code
 * InMemoryProjectionRepositoryBulkContractTest} (streamrune-test).
 */
public abstract class ProjectionRepositoryBulkContract {

  private static final AtomicInteger NAMES = new AtomicInteger();

  /** More rows than a store is likely to put into one statement. */
  private static final int MANY = 2_500;

  /** For a subclass that supplies the repository under test through the hooks. */
  protected ProjectionRepositoryBulkContract() {}

  /**
   * The repository under test, as a caller outside a batch uses it.
   *
   * @return the repository under test
   */
  protected abstract ProjectionRepository repository();

  /**
   * Whether {@link #inBatch} is implemented; {@code false} by default.
   *
   * @return whether the suite can run a batch on the store
   */
  protected boolean supportsBatches() {
    return false;
  }

  /**
   * Runs {@code work} on a repository bound to one transaction of the store under test: commits
   * when {@code work} returns; rolls back and lets the exception through, the same instance, when
   * it throws. {@code AtomicBatchProcessor.executeReplay(name, List.of(), work::accept)} does that.
   * Called only when {@link #supportsBatches()}.
   *
   * @param name the projection the batch belongs to
   * @param work what the batch does
   */
  protected void inBatch(ProjectionName name, Consumer<ProjectionRepository> work) {
    throw new UnsupportedOperationException("the suite cannot run a batch on the store");
  }

  /**
   * Whether every case runs its calls on the transaction-scoped repository of {@link #inBatch}
   * instead of {@link #repository()}, which then only reads what was committed; {@code false} by
   * default. Needs {@link #supportsBatches()}.
   *
   * @return whether the transaction-scoped repository is the one under test
   */
  protected boolean runsInBatch() {
    return false;
  }

  /**
   * Whether one {@code saveAll} call applies all its rows or none, and stamps them with one {@code
   * updated_at}, outside a batch too. {@code false} by default, because the interface does not
   * promise it: the inherited methods save row by row.
   *
   * @return whether a call is one transaction
   */
  protected boolean runsEachCallInOneTransaction() {
    return false;
  }

  /**
   * Whether the suite can build a repository whose storage fails, with {@link
   * #storeWithFailingStorage(StorageFailure)}; {@code false} by default.
   *
   * @return whether {@link #storeWithFailingStorage(StorageFailure)} is implemented
   */
  protected boolean supportsStorageOutage() {
    return false;
  }

  /**
   * A repository of its own whose every request for a connection fails as {@code kind} says. It
   * never shares a data source, a pool or a handle with the store under test, which the other cases
   * go on using. Called only when {@link #supportsStorageOutage()}.
   *
   * @param kind how the storage fails
   * @return a repository whose storage fails
   */
  protected ProjectionRepository storeWithFailingStorage(StorageFailure kind) {
    throw new UnsupportedOperationException("the suite cannot fail the storage of the store");
  }

  /**
   * A projection name no other test in this JVM has used.
   *
   * @return a fresh projection name
   */
  protected ProjectionName freshName() {
    return ProjectionName.of("bulk_contract_" + NAMES.incrementAndGet());
  }

  /**
   * The read model the contract writes.
   *
   * @param id the row id, also stored in the read model
   * @param value the payload
   */
  public record BulkRow(String id, String value) {
    /**
     * Jackson creator, so a serializing store can read the row back.
     *
     * @param id the row id
     * @param value the payload
     */
    @JsonCreator
    public BulkRow(@JsonProperty("id") String id, @JsonProperty("value") String value) {
      this.id = id;
      this.value = value;
    }
  }

  private void run(ProjectionName name, Consumer<ProjectionRepository> work) {
    if (runsInBatch()) {
      inBatch(name, work);
    } else {
      work.accept(repository());
    }
  }

  /** One row per id, in the order given, each holding {@code value}. */
  private static Map<String, BulkRow> rows(String value, List<String> ids) {
    var rows = new LinkedHashMap<String, BulkRow>();
    ids.forEach(id -> rows.put(id, new BulkRow(id, value)));
    return rows;
  }

  private static Map<String, BulkRow> rows(String value, String... ids) {
    return rows(value, List.of(ids));
  }

  /** Every row of {@code name}: its id, then its value and version. */
  private static Map<String, String> contents(ProjectionRepository repo, ProjectionName name) {
    var contents = new TreeMap<String, String>();
    for (BulkRow row : repo.findAll(name, BulkRow.class)) {
      var stored = repo.findById(name, row.id(), BulkRow.class, LockMode.OPTIMISTIC).orElseThrow();
      contents.put(row.id(), stored.data().value() + " v" + stored.version());
    }
    return contents;
  }

  /** Asserts what the repository under test reads, and what is committed. */
  private void assertContents(ProjectionName name, Map<String, String> expected) {
    run(name, repo -> assertEquals(expected, contents(repo, name)));
    assertEquals(expected, contents(repository(), name));
  }

  /** The found rows come in the order of the ids, each once; a missing id is not in the map. */
  @Test
  public void findAllByIdReturnsTheFoundRowsInTheOrderOfTheIds() {
    var name = freshName();
    run(
        name,
        repo -> {
          repo.saveAll(name, rows("x", "a", "b", "c", "other"));

          Map<String, BulkRow> found =
              repo.findAllById(name, List.of("c", "missing", "a", "c", "b", "a"), BulkRow.class);

          assertEquals(List.of("c", "a", "b"), List.copyOf(found.keySet()));
          assertEquals(rows("x", "a", "b", "c"), found);
          assertFalse(found.containsKey("missing"));
        });
    run(
        name,
        repo ->
            assertEquals(
                List.of("b", "a"),
                List.copyOf(repo.findAllById(name, List.of("b", "a"), BulkRow.class).keySet())));
  }

  /** A projection nothing was written for has no rows to find or to delete. */
  @Test
  public void aProjectionWithoutRowsFindsAndDeletesNothing() {
    var name = freshName();
    run(
        name,
        repo -> {
          assertEquals(Map.of(), repo.findAllById(name, List.of("a", "b"), BulkRow.class));
          repo.deleteAllById(name, List.of("a", "b"));
        });
    assertContents(name, Map.of());
  }

  /** An inserted row starts at version 0; every call that holds a row adds one to its version. */
  @Test
  public void saveAllInsertsAtVersionZeroAndAddsOnePerCall() {
    var name = freshName();
    run(name, repo -> repo.save(name, "a", new BulkRow("a", "single")));
    run(name, repo -> repo.saveAll(name, rows("first", "b", "a")));
    assertContents(name, Map.of("a", "first v1", "b", "first v0"));

    run(
        name,
        repo -> {
          repo.saveAll(name, rows("second", "a", "c"));
          repo.saveAll(name, rows("third", "c", "a"));
        });
    assertContents(name, Map.of("a", "third v3", "b", "first v0", "c", "third v1"));
  }

  /** A repeated id counts once, a missing one is skipped, and the other rows stay. */
  @Test
  public void deleteAllByIdDeletesTheRowsOfTheIdsAndNoOther() {
    var name = freshName();
    run(name, repo -> repo.saveAll(name, rows("x", "a", "b", "c", "d")));
    var ids = List.of("c", "missing", "a", "c");
    run(
        name,
        repo -> {
          repo.deleteAllById(name, ids);
          assertEquals(Map.of("b", "x v0", "d", "x v0"), contents(repo, name));
          repo.deleteAllById(name, ids);
        });
    assertContents(name, Map.of("b", "x v0", "d", "x v0"));
  }

  /** The bulk calls and the single-row calls leave the same rows, contents and versions. */
  @Test
  public void bulkCallsLeaveWhatTheSingleCallsLeave() {
    var bulk = freshName();
    var single = freshName();
    var created = rows("created", "e", "a", "c", "b", "d");
    var changed = rows("changed", "d", "a", "f");
    var deleted = List.of("c", "a", "missing");
    var again = rows("again", "a", "b");
    run(
        bulk,
        repo -> {
          repo.saveAll(bulk, created);
          repo.saveAll(bulk, changed);
          repo.deleteAllById(bulk, deleted);
          repo.saveAll(bulk, again);
        });
    run(
        single,
        repo -> {
          created.forEach((id, row) -> repo.save(single, id, row));
          changed.forEach((id, row) -> repo.save(single, id, row));
          deleted.forEach(id -> repo.delete(single, id));
          again.forEach((id, row) -> repo.save(single, id, row));
        });

    Map<String, String> expected = contents(repository(), single);
    assertEquals("again v0", expected.get("a"), "a row saved after its delete is a new row");
    assertContents(bulk, expected);
  }

  /** The rows of another projection under the same ids are neither read nor written. */
  @Test
  public void bulkCallsStayWithinTheirProjection() {
    var name = freshName();
    var other = freshName();
    run(other, repo -> repo.saveAll(other, rows("other", "a", "b")));
    run(
        name,
        repo -> {
          assertEquals(Map.of(), repo.findAllById(name, List.of("a", "b"), BulkRow.class));
          repo.saveAll(name, rows("mine", "a"));
          repo.deleteAllById(name, List.of("b"));
        });
    assertContents(name, Map.of("a", "mine v0"));
    assertContents(other, Map.of("a", "other v0", "b", "other v0"));
  }

  /** Empty input returns an empty map or does nothing. */
  @Test
  public void emptyInputDoesNothing() {
    var name = freshName();
    run(name, repo -> repo.saveAll(name, rows("x", "a")));
    run(name, repo -> assertEmptyCallsDoNothing(repo, name));
    assertContents(name, Map.of("a", "x v0"));
  }

  private static void assertEmptyCallsDoNothing(ProjectionRepository repo, ProjectionName name) {
    assertEquals(Map.of(), repo.findAllById(name, List.of(), BulkRow.class));
    repo.saveAll(name, Map.of());
    repo.deleteAllById(name, List.of());
  }

  /** A {@code null} argument, element or value and a blank id are refused, and nothing is done. */
  @Test
  public void illegalArgumentsAreRefusedBeforeTheFirstWrite() {
    var name = freshName();
    run(name, repo -> repo.saveAll(name, rows("x", "a", "b")));
    run(name, repo -> assertIllegalArgumentsAreRefused(repo, name));
    assertContents(name, Map.of("a", "x v0", "b", "x v0"));
  }

  private static void assertIllegalArgumentsAreRefused(
      ProjectionRepository repo, ProjectionName name) {
    var ids = List.of("a", "b");
    refused("no projection name", () -> repo.findAllById(null, ids, BulkRow.class));
    refused("no ids", () -> repo.findAllById(name, null, BulkRow.class));
    refused("no type", () -> repo.findAllById(name, ids, null));
    refused("no projection name", () -> repo.saveAll(null, rows("y", ids)));
    refused("no read models", () -> repo.saveAll(name, null));
    refused("no projection name", () -> repo.deleteAllById(null, ids));
    refused("no ids", () -> repo.deleteAllById(name, null));
    refused("no projection name, no rows", () -> repo.saveAll(null, Map.of()));
    refused("no type, no ids", () -> repo.findAllById(name, List.of(), null));
    for (String illegal : new String[] {null, "", "  "}) {
      var withIllegal = Arrays.asList("a", "b", illegal);
      String what = "id '" + illegal + "'";
      refused(what, () -> repo.findAllById(name, withIllegal, BulkRow.class));
      refused(what, () -> repo.deleteAllById(name, withIllegal));
      refused(what, () -> repo.saveAll(name, rows("y", withIllegal)));
    }
    var withNullValue = new HashMap<>(rows("y", "a", "b"));
    withNullValue.put("z", null);
    refused("a null read model", () -> repo.saveAll(name, withNullValue));
  }

  private static void refused(String what, Runnable call) {
    assertThrows(IllegalArgumentException.class, call::run, what);
  }

  /** Ids outside the Basic Multilingual Plane, whose UTF-16 order is not their code-point order. */
  @Test
  public void idsWithSupplementaryCharactersAreOrdinaryIds() {
    var name = freshName();
    var ids = List.of("\uD83D\uDE00", "\uFFFD", "a\uD83D\uDE00", "a\uFFFD", "a");
    run(
        name,
        repo -> {
          repo.saveAll(name, rows("x", ids));
          var found = repo.findAllById(name, ids, BulkRow.class);
          assertEquals(ids, List.copyOf(found.keySet()));
          assertEquals(rows("x", ids), found);
          repo.deleteAllById(name, ids.subList(0, 3));
        });
    assertContents(name, Map.of("a\uFFFD", "x v0", "a", "x v0"));
  }

  /** There is no limit on the rows of a call: a store that splits it still answers as one. */
  @Test
  public void aCallTakesThousandsOfRows() {
    var name = freshName();
    var ids = new ArrayList<>(IntStream.range(0, MANY).mapToObj(i -> "row-" + i).toList());
    Collections.reverse(ids);
    run(name, repo -> repo.saveAll(name, rows("first", ids)));
    run(name, repo -> repo.saveAll(name, rows("second", ids)));
    run(
        name,
        repo -> {
          var found = repo.findAllById(name, ids, BulkRow.class);
          assertEquals(ids, List.copyOf(found.keySet()));
          assertEquals(rows("second", ids), found);
        });
    for (String id : List.of("row-0", "row-1249", "row-" + (MANY - 1))) {
      assertEquals(
          1L,
          repository()
              .findById(name, id, BulkRow.class, LockMode.OPTIMISTIC)
              .orElseThrow()
              .version());
    }
    run(name, repo -> repo.deleteAllById(name, ids.subList(1, ids.size())));
    assertContents(name, Map.of(ids.getFirst(), "second v1"));
  }

  /**
   * A read model the store refuses fails the call, and the call repeated with a storable one ends
   * with every row saved, whatever the failed one stored. A repository that {@linkplain
   * #runsEachCallInOneTransaction() runs each call in one transaction} stores none of its rows.
   */
  @Test
  public void aFailedSaveAllCanBeRepeated() {
    var name = freshName();
    run(name, repo -> repo.saveAll(name, rows("old", "a", "c")));
    var readModels = rows("new", "a", "b", "c");
    var withRefused = new LinkedHashMap<>(readModels);
    withRefused.put("b", new BulkRow("b", "U+0000: \u0000"));

    assertThrows(RuntimeException.class, () -> run(name, repo -> repo.saveAll(name, withRefused)));
    if (runsInBatch() || runsEachCallInOneTransaction()) {
      assertContents(name, Map.of("a", "old v0", "c", "old v0"));
    }

    run(name, repo -> repo.saveAll(name, readModels));
    run(
        name,
        repo ->
            assertEquals(
                readModels, repo.findAllById(name, List.of("a", "b", "c"), BulkRow.class)));
  }

  /** The rows of one call tie on {@code updated_at}, so a sort on it orders them by id. */
  @Test
  public void theRowsOfOneTransactionHaveOneUpdatedAt() {
    assumeTrue(
        runsInBatch() || runsEachCallInOneTransaction(), "a call is not one transaction here");
    var name = freshName();
    run(name, repo -> repo.saveAll(name, rows("x", "b", "c", "a")));
    var page =
        repository()
            .findAll(
                name,
                BulkRow.class,
                PageRequest.of(0, 10, Sort.by("updated_at", SortDirection.DESC)));
    assertEquals(List.of("a", "b", "c"), page.content().stream().map(BulkRow::id).toList());
  }

  /** The batch reads its own bulk writes, and its rollback leaves the rows as they were. */
  @Test
  public void bulkWritesRollBackWithTheBatch() {
    assumeTrue(supportsBatches(), "the suite cannot run a batch on the store");
    var name = freshName();
    repository().saveAll(name, rows("old", "kept", "deleted"));
    var boom = new IllegalStateException("projection failure");

    var thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                inBatch(
                    name,
                    repo -> {
                      repo.saveAll(name, rows("new", "kept", "added"));
                      repo.deleteAllById(name, List.of("deleted"));
                      assertEquals(
                          rows("new", "kept", "added"),
                          repo.findAllById(
                              name, List.of("kept", "deleted", "added"), BulkRow.class));
                      throw boom;
                    }));

    assertSame(boom, thrown);
    assertEquals(Map.of("kept", "old v0", "deleted", "old v0"), contents(repository(), name));
  }

  /** An after-commit action runs once, after the commit, and sees the rows of the bulk calls. */
  @Test
  public void anAfterCommitActionRunsOnceAndSeesTheBulkWrites() {
    assumeTrue(supportsBatches(), "the suite cannot run a batch on the store");
    var name = freshName();
    repository().saveAll(name, rows("old", "a", "deleted"));
    var runs = new AtomicInteger();
    var seen = new AtomicReference<Map<String, BulkRow>>();

    inBatch(
        name,
        repo -> {
          repo.afterCommit(
              () -> {
                runs.incrementAndGet();
                seen.set(
                    repository().findAllById(name, List.of("a", "b", "deleted"), BulkRow.class));
              });
          repo.saveAll(name, rows("new", "a", "b"));
          repo.deleteAllById(name, List.of("deleted"));
          assertEquals(0, runs.get(), "the batch is not committed yet");
        });

    assertEquals(1, runs.get());
    assertEquals(rows("new", "a", "b"), seen.get());
  }

  /** A storage outage whose cause is an {@link java.sql.SQLException}; see the class javadoc. */
  @Test
  public void aStorageOutageIsAStoreFailure_whenTheStorageThrowsAnSqlException() {
    assertStorageOutage(StorageFailure.CHECKED);
  }

  /** A storage outage whose data source throws an unchecked exception; see the class javadoc. */
  @Test
  public void aStorageOutageIsAStoreFailure_whenTheDataSourceThrowsUnchecked() {
    assertStorageOutage(StorageFailure.UNCHECKED);
  }

  private void assertStorageOutage(StorageFailure kind) {
    assumeTrue(supportsStorageOutage(), "the suite cannot fail the storage of the store");
    ProjectionRepository failing = storeWithFailingStorage(kind);
    var name = freshName();
    var ids = List.of("a", "b");
    assertStoreFailure(kind, "findAllById", () -> failing.findAllById(name, ids, BulkRow.class));
    assertStoreFailure(kind, "saveAll", () -> failing.saveAll(name, rows("x", ids)));
    assertStoreFailure(kind, "deleteAllById", () -> failing.deleteAllById(name, ids));
    // Neither of these reaches the storage, so neither meets the outage.
    assertEmptyCallsDoNothing(failing, name);
    assertIllegalArgumentsAreRefused(failing, name);
  }
}
