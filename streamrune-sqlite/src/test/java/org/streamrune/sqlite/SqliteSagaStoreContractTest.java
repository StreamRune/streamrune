package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.saga.SagaStateSerializationException;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.test.EventStoreContract;
import org.streamrune.test.SagaStoreContract;
import org.streamrune.test.StorageFailure;

/**
 * The shared saga-store contract against {@code saga_state} of a database the event store's factory
 * migrated, a fresh file for each store.
 */
class SqliteSagaStoreContractTest extends SagaStoreContract {

  @TempDir Path dir;

  private final List<SqliteDatabase> handles = new ArrayList<>();
  private int files;

  @AfterEach
  void closeHandles() {
    handles.forEach(SqliteDatabase::close);
  }

  @Override
  protected SagaStore newStore() {
    return newStore(new ObjectMapper().registerModule(new JavaTimeModule()));
  }

  private SagaStore newStore(ObjectMapper mapper) {
    SqliteDatabase database =
        SqliteDatabase.open(TestDatabases.dataSource(dir.resolve("sagas-" + files++ + ".db")));
    handles.add(database);
    // The event store's factory applies the baseline that holds saga_state.
    new SqliteEventStoreFactory(database, EventStoreContract.Setup.defaults().registry()).create();
    return new SqliteSagaStore(database, mapper);
  }

  @Override
  protected boolean supportsStorageOutage() {
    return true;
  }

  /** A store on a database file of its own whose data source fails once the store is built. */
  @Override
  protected SagaStore storeWithFailingStorage(StorageFailure kind) {
    var outage = StorageOutages.eventStoreDatabase(dir.resolve("outage-" + files++ + ".db"));
    var store =
        new SqliteSagaStore(
            outage.database(), new ObjectMapper().registerModule(new JavaTimeModule()));
    outage.begin(kind);
    return store;
  }

  /**
   * A mapper that escapes writes half of a surrogate pair as text {@code jsonb} refuses: the state
   * is refused, as a mapping failure, and the stored one stays.
   */
  @Test
  void aStateWithAnEscapedHalfOfASurrogatePairIsRefusedAndTheStoredOneStays() {
    var escaping = new ObjectMapper().registerModule(new JavaTimeModule());
    escaping.getFactory().enable(JsonGenerator.Feature.ESCAPE_NON_ASCII);
    var sagas = newStore(escaping);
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

  /**
   * A row {@code 1.0.0} stored with U+0000: it loads, a write that carries the value is refused,
   * and the repair of the SQLite guide removes it.
   */
  @Test
  void aStoredStateWithU0000LoadsAndIsRepairedInPlace() throws SQLException {
    store.create(ID, TYPE, new ContractState(SagaStatus.RUNNING, "x"), SagaStatus.RUNNING);
    execute("UPDATE saga_state SET state_json = replace(state_json, '\"x\"', '\"x\\u0000\"')");

    var state = store.load(ID, TYPE, ContractState.class).orElseThrow().state();
    assertThat(state.marker()).isEqualTo("x\0");
    assertThatThrownBy(() -> store.update(ID, TYPE, state, SagaStatus.RUNNING, 1))
        .isInstanceOf(SagaStateSerializationException.class);

    execute(
        "UPDATE saga_state SET state_json = replace(state_json, '\\u0000', '')"
            + " WHERE saga_id IN (SELECT saga_id FROM saga_state"
            + " WHERE state_json GLOB '*\\u0000*')");
    var repaired = store.load(ID, TYPE, ContractState.class).orElseThrow().state();
    assertThat(repaired.marker()).isEqualTo("x");
    store.update(ID, TYPE, repaired, SagaStatus.RUNNING, 1);
  }

  /** Runs {@code sql} on the file of the store {@link #newStore()} built last. */
  private void execute(String sql) throws SQLException {
    var file = TestDatabases.dataSource(dir.resolve("sagas-" + (files - 1) + ".db"));
    try (Connection connection = file.getConnection();
        Statement statement = connection.createStatement()) {
      statement.executeUpdate(sql);
    }
  }
}
