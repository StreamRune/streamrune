package org.streamrune.sqlite;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.StreamRuneMetrics;
import org.streamrune.core.UnstorableValueException;
import org.streamrune.core.backend.BackendContext;
import org.streamrune.core.backend.BackendStores;
import org.streamrune.core.backend.EventStoreOptions;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.MultiProjectionRunner;
import org.streamrune.test.EventStoreFixture;

/**
 * A value PostgreSQL's {@code jsonb} refuses, appended on SQLite: the event store refuses it as
 * PostgreSQL does, with the rules the SQLite read-model store applies, so no event in the log is
 * one a projection cannot copy into a read model, and a projection that copies every event keeps
 * up.
 */
@Timeout(120)
class SqliteUnstorableValueTest {

  private static final String SETTINGS =
      "journal_mode=WAL&synchronous=FULL&foreign_keys=true&busy_timeout=5000"
          + "&transaction_mode=IMMEDIATE&secure_delete=true";

  private static final AggregateType CUSTOMER = AggregateType.of("customer");
  private static final ProjectionName NAMES = ProjectionName.of("customer_names");
  private static final EventType RENAMED = new EventType("Renamed");
  private static final EventType PRICED = new EventType("Priced");

  /** A customer's name, free text a client sends. */
  public record Renamed(String customerId, String name) implements DomainEvent {}

  /** An amount a client sends. */
  public record Priced(String customerId, BigDecimal amount) implements DomainEvent {}

  /** The read model of an amount. */
  public record PriceView(BigDecimal amount) {}

  /** The read model: the name, copied. */
  public record NameView(String name) {}

  @TempDir Path dir;

  /** Copies the name into the read model, through the batch's repository. */
  static final class NamesProjection implements Projection {
    @Override
    public void process(List<EventEnvelope> batch) {
      throw new IllegalStateException("runs through the repository overload");
    }

    @Override
    public void process(List<EventEnvelope> batch, ProjectionRepository repository) {
      for (EventEnvelope envelope : batch) {
        Renamed renamed = (Renamed) envelope.event();
        repository.save(NAMES, renamed.customerId(), new NameView(renamed.name()));
      }
    }

    @Override
    public boolean writesThroughRepository() {
      return true;
    }
  }

  private static HikariDataSource pool(Path file) {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl("jdbc:sqlite:file:" + file + "?" + SETTINGS);
    config.setMaximumPoolSize(4);
    config.setPoolName("unstorable-value");
    return new HikariDataSource(config);
  }

  private static BackendStores open(HikariDataSource pool) {
    return new SqliteBackend()
        .open(
            new BackendContext(
                pool,
                null,
                Clock.systemUTC(),
                StreamRuneMetrics.NOOP,
                StreamRuneTracing.NOOP,
                true,
                true,
                true));
  }

  private static EventStore eventStore(BackendStores stores) {
    return stores
        .eventStoreFactory(
            new EventStoreOptions(
                SimpleEventTypeRegistry.builder()
                    .registerEvent(Renamed.class)
                    .registerEvent(Priced.class)
                    .build(),
                List.of(),
                List.of(),
                null,
                null,
                null,
                null,
                null,
                null,
                null))
        .create();
  }

  private static EventEnvelope renamed(StreamId stream, String id, String name) {
    return EventStoreFixture.event(stream, Version.initial(), RENAMED, new Renamed(id, name));
  }

  /**
   * One client's name with U+0000 is refused at the append; the next customer's event reaches the
   * read model of a {@code TRANSACTIONAL_LOCAL} projection with the default {@code HALT} strategy.
   */
  @Test
  void aNulIsRefusedAtTheAppend_soALaterEventReachesTheReadModel() throws Exception {
    try (HikariDataSource pool = pool(dir.resolve("halt.db"));
        BackendStores stores = open(pool)) {
      EventStore store = eventStore(stores);
      ReadModelStore readModels = stores.defaultReadModelStore();
      StreamId mallory = StreamId.of(CUSTOMER, AggregateId.of("mallory"));
      StreamId bob = StreamId.of(CUSTOMER, AggregateId.of("bob"));

      assertThatThrownBy(
              () ->
                  store.append(
                      mallory, List.of(renamed(mallory, "mallory", "x\u0000")), Version.initial()))
          .isInstanceOf(UnstorableValueException.class)
          .hasMessageContaining("the string at /name holds U+0000");
      store.append(bob, List.of(renamed(bob, "bob", "Bob")), Version.initial());

      MultiProjectionRunner runner =
          MultiProjectionRunner.builder()
              .eventStore(store)
              .subscriptionConfig(SubscriptionConfig.pollingOnly(Duration.ofMillis(50)))
              .leadership(stores.leadership(Duration.ofSeconds(30)))
              .appendSignal(stores.appendSignal())
              .register(
                  NAMES,
                  new NamesProjection(),
                  ProjectionErrorStrategy.HALT,
                  ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
                  readModels.checkpointTarget())
              .build();
      runner.start();
      try {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        Optional<NameView> bobView = Optional.empty();
        while (System.nanoTime() < deadline && bobView.isEmpty()) {
          Thread.sleep(50);
          bobView = readModels.repository().findById(NAMES, "bob", NameView.class);
        }
        assertThat(bobView).contains(new NameView("Bob"));
        assertThat(runner.status().get(NAMES).lastOffset()).isEqualTo(GlobalOffset.of(1));
      } finally {
        runner.close();
      }
    }
  }

  /**
   * An amount PostgreSQL's {@code numeric} cannot hold ({@code {"amount": 1e200000}} binds to it):
   * the read-model store refuses it, and so does the event store, at the append.
   */
  @Test
  void anAmountTheReadModelRefusesIsRefusedAtTheAppendToo() throws Exception {
    try (HikariDataSource pool = pool(dir.resolve("number.db"));
        BackendStores stores = open(pool)) {
      EventStore store = eventStore(stores);
      StreamId carol = StreamId.of(CUSTOMER, AggregateId.of("carol"));
      BigDecimal huge = new BigDecimal("1E+200000");

      assertThatThrownBy(
              () ->
                  stores
                      .defaultReadModelStore()
                      .repository()
                      .save(ProjectionName.of("prices"), "carol", new PriceView(huge)))
          .isInstanceOf(EventStoreException.class)
          .hasMessageContaining("more digits than PostgreSQL's numeric stores");
      assertThatThrownBy(
              () ->
                  store.append(
                      carol,
                      List.of(
                          EventStoreFixture.event(
                              carol, Version.initial(), PRICED, new Priced("carol", huge))),
                      Version.initial()))
          .isInstanceOf(UnstorableValueException.class)
          .hasMessageContaining("the number at /amount");
      assertThat(store.load(carol).events()).isEmpty();
    }
  }

  /**
   * A row 1.0.0 stored with half of a surrogate pair as an escape: the event reads back with the
   * half, the guide's statement finds it and no other row, and the guide's repair turns it into
   * {@code ?}. An append refuses such text.
   */
  @Test
  void theGuidesStatementsFindAndRepairAnEscapedHalfOfASurrogatePair() throws Exception {
    try (HikariDataSource pool = pool(dir.resolve("escape.db"));
        BackendStores stores = open(pool)) {
      EventStore store = eventStore(stores);
      StreamId dora = StreamId.of(CUSTOMER, AggregateId.of("dora"));
      List<String> names =
          List.of("x\\ud83d", "\\ud83d\\ude00", "\\\\ud83d", "b\\uDE00", "plain", "\\ud55c");
      for (int i = 0; i < names.size(); i++) {
        store.append(dora, List.of(renamed(dora, "dora", "n")), new Version(i));
      }
      try (Connection conn = pool.getConnection();
          PreparedStatement ps =
              conn.prepareStatement(
                  "UPDATE event_stream SET payload = ? WHERE global_offset = ?")) {
        for (int i = 0; i < names.size(); i++) {
          ps.setString(1, "{\"customerId\":\"dora\",\"name\":\"" + names.get(i) + "\"}");
          ps.setLong(2, i + 1L);
          ps.executeUpdate();
        }
      }

      assertThat(name(store, dora, 0)).isEqualTo("x\uD83D");
      assertThat(rowsWithAnEscapedHalf(pool)).containsExactly(1L, 4L);

      try (Connection conn = pool.getConnection();
          Statement statement = conn.createStatement()) {
        statement.executeUpdate(
            "UPDATE event_stream SET payload = replace(payload, '\\ud83d', '?')"
                + " WHERE global_offset = 1");
      }
      assertThat(name(store, dora, 0)).isEqualTo("x?");
      assertThat(rowsWithAnEscapedHalf(pool)).containsExactly(4L);
    }
  }

  private static String name(EventStore store, StreamId stream, int index) {
    return ((Renamed) store.load(stream).events().get(index).event()).name();
  }

  private static List<Long> rowsWithAnEscapedHalf(HikariDataSource pool) throws SQLException {
    List<Long> offsets = new ArrayList<>();
    try (Connection conn = pool.getConnection();
        Statement statement = conn.createStatement();
        ResultSet rs =
            statement.executeQuery(
                """
                SELECT DISTINCT e.global_offset
                FROM event_stream e, json_tree(e.payload) v
                WHERE e.payload GLOB '*\\u[dD][89a-fA-F]*'
                  AND (v.key GLOB '*' || char(65533) || '*'
                       OR v.atom GLOB '*' || char(65533) || '*')
                ORDER BY e.global_offset
                """)) {
      while (rs.next()) {
        offsets.add(rs.getLong(1));
      }
    }
    return offsets;
  }
}
