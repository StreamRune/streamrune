package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * An outbox store, a command inbox and an event audit store handed to an event store: refused over
 * another database or schema, taken over a second pool to the same one.
 */
@Testcontainers
class CompanionStoresTest {

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("companion_stores");

  private static final EventTypeRegistry NO_TYPES = SimpleEventTypeRegistry.builder().build();

  private static DataSource eventStore;
  private static DataSource otherDatabase;
  private static DataSource otherSchema;

  /** The three stores an append writes for. */
  enum Companion {
    OUTBOX("outboxStore", "outbox_events") {
      @Override
      PostgresEventStore.Builder over(DataSource ds, PostgresEventStore.Builder builder) {
        return builder
            .outboxStore(new PostgresOutboxStore(ds))
            .outboxEventMapper(event -> List.of());
      }
    },
    INBOX("commandInbox", "command_inbox") {
      @Override
      PostgresEventStore.Builder over(DataSource ds, PostgresEventStore.Builder builder) {
        return builder.commandInbox(new PostgresCommandInbox(ds));
      }
    },
    AUDIT("eventAuditStore", "event_audit_log") {
      @Override
      PostgresEventStore.Builder over(DataSource ds, PostgresEventStore.Builder builder) {
        return builder.eventAuditStore(new PostgresEventAuditStore(ds));
      }
    };

    final String role;
    final String table;

    Companion(String role, String table) {
      this.role = role;
      this.table = table;
    }

    abstract PostgresEventStore.Builder over(DataSource ds, PostgresEventStore.Builder builder);
  }

  @BeforeAll
  static void migrate() throws Exception {
    eventStore = dataSource("companion_stores", "public");
    try (var conn = eventStore.getConnection();
        var st = conn.createStatement()) {
      st.execute("CREATE DATABASE another");
      st.execute("CREATE SCHEMA another");
    }
    otherDatabase = dataSource("another", "public");
    otherSchema = dataSource("companion_stores", "another");
    for (DataSource ds : List.of(eventStore, otherDatabase, otherSchema)) {
      new PostgresEventStoreFactory(ds, NO_TYPES).create();
    }
  }

  @ParameterizedTest
  @EnumSource(Companion.class)
  void aStoreOverAnotherDatabaseOrSchemaIsRefused(Companion companion) {
    for (DataSource elsewhere : List.of(otherDatabase, otherSchema)) {
      assertThatThrownBy(() -> companion.over(elsewhere, builder()).build())
          .isInstanceOf(IllegalStateException.class)
          .hasMessageStartingWith(companion.role + " is built over another DataSource")
          .hasMessageContaining(companion.table);
    }
  }

  @ParameterizedTest
  @EnumSource(Companion.class)
  void aSecondPoolOverTheSameDatabaseIsTaken(Companion companion) {
    var secondPool = dataSource("companion_stores", "public");
    // The sessions of the two pools print a timestamp differently.
    secondPool.setOptions("-c TimeZone=Asia/Tokyo");

    assertThatCode(() -> companion.over(secondPool, builder()).build()).doesNotThrowAnyException();
  }

  @Test
  void theSameDataSourceIsNotAsked() {
    var recorder = new RecordingDataSource(eventStore);

    Companion.OUTBOX
        .over(recorder, PostgresEventStore.builder().dataSource(recorder).typeRegistry(NO_TYPES))
        .build();

    assertThat(recorder.transcript()).isEmpty();
  }

  @Test
  void aDatabaseThatDoesNotAnswerIsNotRefused() {
    var down = new FaultInjectingDataSource(otherDatabase).failAfter(0);
    try (LogCapture log = LogCapture.attach(CompanionStores.class)) {
      assertThatCode(() -> Companion.INBOX.over(down, builder()).build())
          .doesNotThrowAnyException();
      assertThat(log.events(Level.WARN))
          .singleElement()
          .satisfies(e -> assertThat(e.getFormattedMessage()).contains("commandInbox"));
    }
  }

  @Test
  void theFactoryRefusesItToo() {
    var factory =
        new PostgresEventStoreFactory(eventStore, NO_TYPES)
            .commandInbox(new PostgresCommandInbox(otherDatabase));

    assertThatThrownBy(factory::create)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("commandInbox");
  }

  private static PostgresEventStore.Builder builder() {
    return PostgresEventStore.builder().dataSource(eventStore).typeRegistry(NO_TYPES);
  }

  private static PGSimpleDataSource dataSource(String database, String schema) {
    var ds = new PGSimpleDataSource();
    ds.setUrl(PG.getJdbcUrl());
    ds.setDatabaseName(database);
    ds.setUser(PG.getUsername());
    ds.setPassword(PG.getPassword());
    ds.setCurrentSchema(schema);
    return ds;
  }
}
