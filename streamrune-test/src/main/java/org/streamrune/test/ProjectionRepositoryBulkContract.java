package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.streamrune.test.StorageOutageAssertions.assertStoreFailure;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.LockMode;
import org.streamrune.core.PageRequest;
import org.streamrune.core.Sort;
import org.streamrune.core.SortDirection;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.crypto.CryptoShreddingModule;
import org.streamrune.test.ProjectionRepositoryQueryContract.SecretRow;

/**
 * What {@code findAllById}, {@code saveAll} and {@code deleteAllById} of a {@link
 * ProjectionRepository} promise, whether the repository inherits them or overrides them: they leave
 * the rows, contents and versions that the single-row calls leave, one save per row and call; a
 * found row is returned in the order of the first occurrence of its id and a missing one is absent;
 * a repeated id counts once; empty input does nothing; an illegal argument is refused before the
 * first write; a call that failed can be repeated; and inside a batch the writes commit or roll
 * back with it.
 *
 * <p>Implement {@link #repository()} to run the suite on a repository. Four optional hooks add what
 * not every repository has:
 *
 * <ul>
 *   <li>{@link #supportsBatches()} with {@link #inBatch}: the cases of a batch's transaction. With
 *       {@link #runsInBatch()} the other cases run on the transaction-scoped repository too: extend
 *       the suite once for the repository and once for its transaction-scoped view.
 *   <li>{@link #runsEachCallInOneTransaction()}: the interface lets a failed call outside a batch
 *       leave some of its rows stored; a repository that applies all rows of a call or none says so
 *       here and is held to it.
 *   <li>{@link #encryptsReadModels()} with {@link #forgetSubject}: a forgotten subject's component
 *       is redacted in its own row only.
 *   <li>{@link #supportsStorageOutage()} with {@link #storeWithFailingStorage(StorageFailure)}: a
 *       storage failure is the store's exception, and neither an empty nor an illegal call reaches
 *       the storage.
 * </ul>
 *
 * <p>The order in which a call locks its rows is not visible through the interface, so a store that
 * overrides the methods proves it in a test of its own. Run by {@code
 * InMemoryProjectionRepositoryBulkContractTest} (streamrune-test), {@code
 * JdbcProjectionRepositoryBulkContractTest} (streamrune-postgres), {@code
 * SqliteProjectionRepositoryBulkContractTest} (streamrune-sqlite) and, with the SQLite key store,
 * {@code SqliteCryptoBulkReadModelsTest} (streamrune-sqlite-crypto).
 */
public abstract class ProjectionRepositoryBulkContract {

  private static final AtomicInteger NAMES = new AtomicInteger();

  /** More rows than a store is likely to put into one statement. */
  private static final int MANY = 2_500;

  /** How long a store's clock may show one time before a later save has to have a later one. */
  private static final long CLOCK_TICK_LIMIT_NANOS = 2_000_000_000L;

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
   * <p>The suite provokes the failure with a read model that holds U+0000, in a short call and as
   * the last of thousands of rows. That proves the promise across the statements of a call only if
   * the store finds the character while it writes, as PostgreSQL does; a store that refuses it
   * before its first statement passes without proof. Nor can the suite make a {@code deleteAllById}
   * fail. A test of the store itself has to cover both.
   *
   * @return whether a call is one transaction
   */
  protected boolean runsEachCallInOneTransaction() {
    return false;
  }

  /**
   * Whether the store encrypts {@code Encrypted} components of read models and {@link
   * #forgetSubject} is implemented; {@code false} by default. The round trip of such a component is
   * checked either way.
   *
   * @return whether a forgotten subject's component is redacted
   */
  protected boolean encryptsReadModels() {
    return false;
  }

  /**
   * Deletes the key of a subject, as an erasure does. Called only when {@link
   * #encryptsReadModels()}, outside a batch.
   *
   * @param subjectId the subject
   */
  protected void forgetSubject(String subjectId) {
    throw new UnsupportedOperationException("the suite cannot forget a subject of the store");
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
          assertThrows(
              UnsupportedOperationException.class,
              () -> found.put("d", new BulkRow("d", "x")),
              "the map is unmodifiable");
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
    // A half of a surrogate pair has no UTF-8 form: a store would take it for "?".
    for (String illegal :
        new String[] {null, "", "  ", "c\uD83D", "\uDE00c", "\uD83Dc", "\uDE00\uD83D"}) {
      var withIllegal = Arrays.asList("a", "b", illegal);
      String what = "id '" + illegal + "'";
      refused(what, () -> repo.findAllById(name, withIllegal, BulkRow.class));
      refused(what, () -> repo.deleteAllById(name, withIllegal));
      refused(what, () -> repo.saveAll(name, rows("y", withIllegal)));
    }
    var withNullValue = new HashMap<>(rows("y", "a", "b"));
    withNullValue.put("z", null);
    refused("a null read model", () -> repo.saveAll(name, withNullValue));
    var twice = new IdentityHashMap<String, BulkRow>();
    twice.put(new String("a"), new BulkRow("a", "one"));
    twice.put(new String("a"), new BulkRow("a", "two"));
    refused("one id twice", () -> repo.saveAll(name, twice));
  }

  /**
   * The single-row calls refuse the ids the bulk calls refuse, with the same message: half of a
   * surrogate pair would read, write or delete the row of the id that holds {@code ?} in its place.
   * That row is an ordinary one.
   */
  @Test
  public void aSingleRowCallRefusesAnIdWithHalfASurrogatePair() {
    var name = freshName();
    run(name, repo -> repo.saveAll(name, rows("x", "a?b", "a??")));
    run(
        name,
        repo -> {
          var row = new BulkRow("a", "y");
          for (String half : new String[] {"a\uD83Db", "a\uDE00b", "a\uDE00\uD83D", "a\uD83D?"}) {
            refusedAsAHalf(() -> repo.save(name, half, row));
            refusedAsAHalf(() -> repo.save(name, half, row, 0));
            refusedAsAHalf(() -> repo.findById(name, half, BulkRow.class));
            refusedAsAHalf(() -> repo.findById(name, half, BulkRow.class, LockMode.OPTIMISTIC));
            refusedAsAHalf(() -> repo.delete(name, half));
            refusedAsAHalf(() -> repo.findAllById(name, List.of(half), BulkRow.class));
          }
        });
    assertContents(name, Map.of("a?b", "x v0", "a??", "x v0"));
    run(
        name,
        repo -> {
          assertTrue(repo.findById(name, "a?b", BulkRow.class).isPresent());
          repo.delete(name, "a?b");
        });
    assertContents(name, Map.of("a??", "x v0"));
  }

  private static void refusedAsAHalf(Runnable call) {
    var refused = assertThrows(IllegalArgumentException.class, call::run);
    assertEquals("id holds an unpaired surrogate", refused.getMessage());
  }

  private static void refused(String what, Runnable call) {
    assertThrows(IllegalArgumentException.class, call::run, what);
  }

  /**
   * An id that holds U+0000, which PostgreSQL cannot write, never stands for another row: a store
   * refuses it with an {@link IllegalArgumentException} or an {@link EventStoreException}, or keeps
   * a row of its own under it. The rows whose ids it resembles stay as they are.
   */
  @Test
  public void anIdHoldingUPlus0000NeverStandsForAnotherRow() {
    var name = freshName();
    var neighbours = List.of("a", "a?b", "ab");
    run(name, repo -> repo.saveAll(name, rows("x", neighbours)));
    String id = "a\u0000b";
    var row = new BulkRow("own", "y");

    boolean stored = accepted(() -> run(name, repo -> repo.saveAll(name, Map.of(id, row))));

    if (stored) {
      run(
          name,
          repo ->
              assertEquals(Map.of(id, row), repo.findAllById(name, List.of(id), BulkRow.class)));
    } else {
      accepted(
          () ->
              run(
                  name,
                  repo ->
                      assertEquals(Map.of(), repo.findAllById(name, List.of(id), BulkRow.class))));
    }
    boolean deleted = accepted(() -> run(name, repo -> repo.deleteAllById(name, List.of(id))));
    assertTrue(deleted || !stored, "a stored row can be deleted by its id");
    assertContents(name, Map.of("a", "x v0", "a?b", "x v0", "ab", "x v0"));
  }

  /** Whether the store took the call; a refusal is one of the two the contract allows. */
  private static boolean accepted(Runnable call) {
    try {
      call.run();
      return true;
    } catch (IllegalArgumentException | EventStoreException _) {
      return false;
    }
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
    // Far enough apart to fall into different statements of a store that splits a call.
    var asked = new ArrayList<>(ids);
    asked.add(MANY / 2, "missing");
    asked.add(ids.getFirst());
    asked.add(ids.get(1));
    run(name, repo -> repo.saveAll(name, rows("first", ids)));
    run(name, repo -> repo.saveAll(name, rows("second", ids)));
    run(
        name,
        repo -> {
          var found = repo.findAllById(name, asked, BulkRow.class);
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
    var deleted = new ArrayList<>(asked);
    deleted.removeIf(ids.getFirst()::equals);
    run(name, repo -> repo.deleteAllById(name, deleted));
    assertContents(name, Map.of(ids.getFirst(), "second v1"));
  }

  /**
   * Characters that mean something in SQL, in an array literal, in a pattern or in JSON are
   * ordinary characters of an id and of a value, and ids that differ only in them are different
   * rows.
   */
  @Test
  public void metacharactersInIdsAndValuesAreOrdinaryCharacters() {
    var bulk = freshName();
    var single = freshName();
    var ids =
        List.of(
            "a,b",
            "a",
            "b",
            "\"q\"",
            "q",
            "back\\slash",
            "backslash",
            "\\",
            "\"",
            "{}",
            "{a,b}",
            "NULL",
            "null",
            " lead",
            "lead",
            "trail ",
            "trail",
            "it's",
            "$1",
            "?",
            "%",
            "_",
            "[1]",
            "new\nline",
            "tab\tbed",
            "(a)",
            "::text",
            "--",
            "\\u0041",
            "A");
    var saved = new LinkedHashMap<String, BulkRow>();
    ids.forEach(id -> saved.put(id, new BulkRow(id, id + " \"\\,{}'\n\t NULL \\\" " + id)));
    run(single, repo -> saved.forEach((id, row) -> repo.save(single, id, row)));
    run(
        bulk,
        repo -> {
          repo.saveAll(bulk, saved);
          var found = repo.findAllById(bulk, ids, BulkRow.class);
          assertEquals(ids, List.copyOf(found.keySet()));
          assertEquals(saved, found);
        });
    assertContents(bulk, contents(repository(), single));

    var deleted =
        List.of(
            "a,b", "\"q\"", "back\\slash", "{}", "NULL", " lead", "trail ", "%", "_", "\\u0041");
    run(single, repo -> deleted.forEach(id -> repo.delete(single, id)));
    run(bulk, repo -> repo.deleteAllById(bulk, deleted));
    Map<String, String> left = contents(repository(), single);
    assertEquals(ids.size() - deleted.size(), left.size());
    assertContents(bulk, left);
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

  /**
   * A long call whose last row the store refuses leaves none of its rows, those of a statement that
   * had succeeded included.
   */
  @Test
  public void aLongSaveAllThatFailsAtItsLastRowLeavesNoRow() {
    assumeTrue(
        runsInBatch() || runsEachCallInOneTransaction(), "a call is not one transaction here");
    var name = freshName();
    run(name, repo -> repo.saveAll(name, rows("old", "row-0", "row-9")));
    var readModels = rows("new", IntStream.range(0, MANY).mapToObj(i -> "row-" + i).toList());
    readModels.put("zzz", new BulkRow("zzz", "U+0000: \u0000"));

    assertThrows(RuntimeException.class, () -> run(name, repo -> repo.saveAll(name, readModels)));

    assertContents(name, Map.of("row-0", "old v0", "row-9", "old v0"));
  }

  /** An update by {@code saveAll} is the row's last save, so it moves the row's updated_at. */
  @Test
  public void saveAllMovesTheUpdatedAtOfARowItUpdates() {
    var name = freshName();
    run(name, repo -> repo.saveAll(name, rows("old", "a", "b")));
    // Until the store's clock has moved on, the two saves tie and the id orders the rows.
    long deadline = System.nanoTime() + CLOCK_TICK_LIMIT_NANOS;
    List<String> byLastSave;
    do {
      run(name, repo -> repo.saveAll(name, rows("new", "a")));
      byLastSave = idsByUpdatedAt(name, SortDirection.ASC);
    } while (!byLastSave.equals(List.of("b", "a")) && System.nanoTime() < deadline);
    assertEquals(List.of("b", "a"), byLastSave);
  }

  private List<String> idsByUpdatedAt(ProjectionName name, SortDirection direction) {
    var request = PageRequest.of(0, 10, Sort.by("updated_at", direction));
    return repository().findAll(name, BulkRow.class, request).content().stream()
        .map(BulkRow::id)
        .toList();
  }

  /** The rows of one call tie on {@code updated_at}, so a sort on it orders them by id. */
  @Test
  public void theRowsOfOneTransactionHaveOneUpdatedAt() {
    assumeTrue(
        runsInBatch() || runsEachCallInOneTransaction(), "a call is not one transaction here");
    var name = freshName();
    run(name, repo -> repo.saveAll(name, rows("x", "b", "c", "a")));
    assertEquals(List.of("a", "b", "c"), idsByUpdatedAt(name, SortDirection.DESC));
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

  /** Inside one batch each kind of call sees what the other kind wrote before it. */
  @Test
  public void bulkAndSingleCallsOfABatchSeeEachOthersWrites() {
    assumeTrue(supportsBatches(), "the suite cannot run a batch on the store");
    var name = freshName();
    repository().saveAll(name, rows("old", "a", "b", "c", "d"));
    var ids = List.of("a", "b", "c", "d", "e");
    inBatch(
        name,
        repo -> {
          repo.save(name, "a", new BulkRow("a", "single"));
          repo.save(name, "e", new BulkRow("e", "single"));
          repo.delete(name, "b");
          var expected = rows("single", "a", "e");
          expected.putAll(rows("old", "c", "d"));
          assertEquals(expected, repo.findAllById(name, ids, BulkRow.class));

          repo.saveAll(name, rows("bulk", "a", "b"));
          repo.deleteAllById(name, List.of("c"));
          assertEquals("bulk", repo.findById(name, "a", BulkRow.class).orElseThrow().value());
          assertEquals("bulk", repo.findById(name, "b", BulkRow.class).orElseThrow().value());
          assertTrue(repo.findById(name, "c", BulkRow.class).isEmpty());
        });
    assertEquals(
        Map.of("a", "bulk v2", "b", "bulk v0", "d", "old v0", "e", "single v0"),
        contents(repository(), name));
  }

  /**
   * A batch may call the repository it was not handed, for rows it has not written itself: the call
   * returns, reads what was committed before the batch, and its rows are stored once the batch has
   * committed. Whether they are stored too when the batch rolls back is the store's matter: a call
   * on the repository itself is a transaction of its own on PostgreSQL and part of the batch on
   * SQLite.
   */
  @Test
  public void aBatchCanCallTheRepositoryItWasNotHanded() {
    assumeTrue(supportsBatches(), "the suite cannot run a batch on the store");
    var name = freshName();
    repository().saveAll(name, rows("old", "a", "b", "c"));

    inBatch(
        name,
        repo -> {
          repo.saveAll(name, rows("batch", "a"));
          assertEquals(
              rows("old", "b"), repository().findAllById(name, List.of("b"), BulkRow.class));
          repository().saveAll(name, rows("outside", "b", "d"));
          repository().deleteAllById(name, List.of("c"));
        });

    assertEquals(
        Map.of("a", "batch v1", "b", "outside v1", "d", "outside v0"),
        contents(repository(), name));
  }

  /** An {@code Encrypted} component survives the bulk calls, and the single-row calls read it. */
  @Test
  public void encryptedComponentsRoundTrip() {
    var name = freshName();
    var secrets = secrets();
    var ids = List.copyOf(secrets.keySet());
    run(
        name,
        repo -> {
          repo.saveAll(name, secrets);
          assertEquals(secrets, repo.findAllById(name, ids, SecretRow.class));
        });
    run(
        name,
        repo -> {
          assertEquals(secrets, repo.findAllById(name, ids, SecretRow.class));
          for (String id : ids) {
            assertEquals(secrets.get(id), repo.findById(name, id, SecretRow.class).orElseThrow());
          }
        });
  }

  /**
   * After one subject is forgotten, {@code findAllById} returns its row redacted, as {@code
   * findById} does, and the rows of the other subjects unchanged.
   */
  @Test
  public void aForgottenSubjectIsRedactedInItsOwnRowOnly() {
    assumeTrue(encryptsReadModels(), "the store does not encrypt read models");
    var name = freshName();
    var secrets = secrets();
    var ids = List.copyOf(secrets.keySet());
    run(name, repo -> repo.saveAll(name, secrets));

    forgetSubject(ids.get(1));

    var expected = new LinkedHashMap<>(secrets);
    expected.put(
        ids.get(1),
        new SecretRow(ids.get(1), CryptoShreddingModule.REDACTED, secrets.get(ids.get(1)).name()));
    run(
        name,
        repo -> {
          assertEquals(expected, repo.findAllById(name, ids, SecretRow.class));
          assertEquals(
              expected.get(ids.get(1)),
              repo.findById(name, ids.get(1), SecretRow.class).orElseThrow());
        });
  }

  /** Three rows of subjects no other test uses: a forgotten subject may stay forgotten. */
  private static Map<String, SecretRow> secrets() {
    var secrets = new LinkedHashMap<String, SecretRow>();
    int n = NAMES.incrementAndGet();
    for (String subject : List.of("c", "a", "b")) {
      String id = "subject-" + n + "-" + subject;
      secrets.put(id, new SecretRow(id, subject + "@example.com", "name of " + subject));
    }
    return secrets;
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
