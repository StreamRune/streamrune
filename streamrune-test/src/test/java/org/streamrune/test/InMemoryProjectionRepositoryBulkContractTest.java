package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.LockMode;
import org.streamrune.core.Page;
import org.streamrune.core.PageRequest;
import org.streamrune.core.Versioned;
import org.streamrune.core.projection.FieldEquals;
import org.streamrune.core.projection.ProjectionIndex;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.ProjectionName;

/**
 * The bulk contract on the in-memory repository, on its transaction-scoped view, and on both behind
 * a decorator that forwards every method but the three bulk ones, so that it inherits them.
 */
class InMemoryProjectionRepositoryBulkContractTest {

  private abstract static class OnTheInMemoryStore extends ProjectionRepositoryBulkContract {
    final InMemoryProjectionRepository store = new InMemoryProjectionRepository();

    /** The repository the suite sees in place of {@code repository}. */
    ProjectionRepository seen(ProjectionRepository repository) {
      return repository;
    }

    @Override
    protected ProjectionRepository repository() {
      return seen(store);
    }

    @Override
    protected boolean supportsBatches() {
      return true;
    }

    @Override
    protected void inBatch(ProjectionName name, Consumer<ProjectionRepository> work) {
      store.executeReplay(name, List.of(), view -> work.accept(seen(view)));
    }
  }

  @Nested
  class Repository extends OnTheInMemoryStore {
    @Override
    protected boolean runsEachCallInOneTransaction() {
      return true;
    }
  }

  @Nested
  class TransactionScopedView extends OnTheInMemoryStore {
    @Override
    protected boolean runsInBatch() {
      return true;
    }
  }

  @Nested
  class Decorator extends OnTheInMemoryStore {
    @Override
    ProjectionRepository seen(ProjectionRepository repository) {
      return new RowCountingDecorator(repository, new ArrayList<>());
    }

    @Override
    protected boolean supportsStorageOutage() {
      return true;
    }

    @Override
    protected ProjectionRepository storeWithFailingStorage(StorageFailure kind) {
      return seen(
          (ProjectionRepository)
              Proxy.newProxyInstance(
                  ProjectionRepository.class.getClassLoader(),
                  new Class<?>[] {ProjectionRepository.class},
                  (proxy, method, args) -> {
                    throw new EventStoreException("outage", new SQLException("unreachable"));
                  }));
    }
  }

  @Nested
  class DecoratorOfTheTransactionScopedView extends OnTheInMemoryStore {
    @Override
    ProjectionRepository seen(ProjectionRepository repository) {
      return new RowCountingDecorator(repository, new ArrayList<>());
    }

    @Override
    protected boolean runsInBatch() {
      return true;
    }
  }

  /** What a decorator adds to the single-row methods applies to every row of a bulk call. */
  @Test
  void aDecoratorThatForwardsNoBulkMethodSeesEveryRow() {
    var name = ProjectionName.of("decorated");
    var calls = new ArrayList<String>();
    var decorated = new RowCountingDecorator(new InMemoryProjectionRepository(), calls);

    decorated.saveAll(name, Map.of("b", 2, "a", 1));
    decorated.findAllById(name, List.of("b", "a"), Integer.class);
    decorated.deleteAllById(name, List.of("b", "a"));

    assertEquals(
        List.of("save a", "save b", "findById a", "findById b", "delete a", "delete b"), calls);
  }

  /** Records the single-row calls and forwards every method except the bulk ones. */
  private record RowCountingDecorator(ProjectionRepository delegate, List<String> calls)
      implements ProjectionRepository {

    @Override
    public <T> void save(ProjectionName name, String id, T readModel) {
      calls.add("save " + id);
      delegate.save(name, id, readModel);
    }

    @Override
    public <T> Optional<T> findById(ProjectionName name, String id, Class<T> type) {
      calls.add("findById " + id);
      return delegate.findById(name, id, type);
    }

    @Override
    public void delete(ProjectionName name, String id) {
      calls.add("delete " + id);
      delegate.delete(name, id);
    }

    @Override
    public <T> List<T> findAll(ProjectionName name, Class<T> type) {
      return delegate.findAll(name, type);
    }

    @Override
    public <T> Page<T> findAll(ProjectionName name, Class<T> type, PageRequest pageRequest) {
      return delegate.findAll(name, type, pageRequest);
    }

    @Override
    public <T> Page<T> findAllBy(
        ProjectionName name, Class<T> type, FieldEquals filter, PageRequest pageRequest) {
      return delegate.findAllBy(name, type, filter, pageRequest);
    }

    @Override
    public void declareIndex(ProjectionIndex index) {
      delegate.declareIndex(index);
    }

    @Override
    public <T> Optional<Versioned<T>> findById(
        ProjectionName name, String id, Class<T> type, LockMode lockMode) {
      return delegate.findById(name, id, type, lockMode);
    }

    @Override
    public <T> void save(ProjectionName name, String id, T readModel, long expectedVersion) {
      delegate.save(name, id, readModel, expectedVersion);
    }

    @Override
    public Object writeTargetIdentity() {
      return delegate.writeTargetIdentity();
    }

    @Override
    public void afterCommit(Runnable action) {
      delegate.afterCommit(action);
    }
  }
}
