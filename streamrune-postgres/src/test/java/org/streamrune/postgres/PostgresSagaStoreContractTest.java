package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.EventType;
import org.streamrune.test.SagaStoreContract;
import org.streamrune.test.StorageFailure;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

@Testcontainers
class PostgresSagaStoreContractTest extends SagaStoreContract {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("saga_store_contract");

  static PGSimpleDataSource dataSource;
  static ObjectMapper objectMapper;

  @BeforeAll
  static void initSchema() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(PG.getJdbcUrl());
    dataSource.setUser(PG.getUsername());
    dataSource.setPassword(PG.getPassword());
    objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    EventTypeRegistry typeRegistry =
        new EventTypeRegistry() {
          @Override
          public Class<?> resolveEventType(EventType eventType) {
            return Object.class;
          }

          @Override
          public Class<?> resolveStateType(String stateType) {
            return Object.class;
          }

          @Override
          public java.util.Collection<Class<?>> registeredTypes() {
            return java.util.List.of();
          }
        };
    new PostgresEventStoreFactory(dataSource, typeRegistry).create();
  }

  @Override
  protected SagaStore newStore() {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("DELETE FROM saga_dead_letters");
      stmt.execute("DELETE FROM saga_state");
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    return new PostgresSagaStore(dataSource, objectMapper);
  }

  @Override
  protected boolean supportsStorageOutage() {
    return true;
  }

  /** A store over a data source of its own that wraps the shared one and fails every borrow. */
  @Override
  protected SagaStore storeWithFailingStorage(StorageFailure kind) {
    var failing = new FaultInjectingDataSource(dataSource).failEveryCall(kind);
    return new PostgresSagaStore(failing, objectMapper);
  }

  /**
   * A mapper that escapes writes half of a surrogate pair as text {@code jsonb} refuses: the state
   * is refused, as a mapping failure, and the stored one stays.
   */
  @Test
  void aStateWithAnEscapedHalfOfASurrogatePairIsRefusedAndTheStoredOneStays() {
    var escaping = new ObjectMapper().registerModule(new JavaTimeModule());
    escaping.getFactory().enable(JsonGenerator.Feature.ESCAPE_NON_ASCII);
    var sagas = new PostgresSagaStore(dataSource, escaping);
    var half = new ContractState(SagaStatus.RUNNING, "x\uD83D");
    var pair = new ContractState(SagaStatus.RUNNING, "x\uD83D\uDE00");

    assertThatThrownBy(() -> sagas.create(ID, TYPE, half, SagaStatus.RUNNING))
        .isInstanceOf(SagaStateSerializationException.class);
    assertThat(sagas.load(ID, TYPE, ContractState.class)).isEmpty();
    sagas.create(ID, TYPE, pair, SagaStatus.RUNNING);
    assertThatThrownBy(() -> sagas.update(ID, TYPE, half, SagaStatus.RUNNING, 1))
        .isInstanceOf(SagaStateSerializationException.class);

    var stored = sagas.load(ID, TYPE, ContractState.class).orElseThrow();
    assertThat(stored.state().marker()).isEqualTo("x\uD83D\uDE00");
    assertThat(stored.version()).isEqualTo(1);
  }

  /** What PostgreSQL's {@code jsonb} refuses is a mapping failure before anything is written. */
  @Test
  void aStateWithU0000IsRefusedAndTheStoredOneStays() {
    var nul = new ContractState(SagaStatus.RUNNING, "x\0");

    assertThatThrownBy(() -> store.create(ID, TYPE, nul, SagaStatus.RUNNING))
        .isInstanceOf(SagaStateSerializationException.class);
    assertThat(store.load(ID, TYPE, ContractState.class)).isEmpty();
    store.create(ID, TYPE, new ContractState(SagaStatus.RUNNING, "x"), SagaStatus.RUNNING);
    assertThatThrownBy(() -> store.update(ID, TYPE, nul, SagaStatus.RUNNING, 1))
        .isInstanceOf(SagaStateSerializationException.class);

    var stored = store.load(ID, TYPE, ContractState.class).orElseThrow();
    assertThat(stored.state().marker()).isEqualTo("x");
    assertThat(stored.version()).isEqualTo(1);
  }
}
