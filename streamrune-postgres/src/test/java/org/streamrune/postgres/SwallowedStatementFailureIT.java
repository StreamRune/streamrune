package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.streamrune.core.projection.ProjectionDeliveryMode.TRANSACTIONAL_LOCAL;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.agroal.api.AgroalDataSource;
import io.agroal.api.configuration.supplier.AgroalDataSourceConfigurationSupplier;
import io.agroal.api.security.NamePrincipal;
import io.agroal.api.security.SimplePassword;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeadLetterEntry;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.ProjectionDeadLetterReplayer;
import org.streamrune.runtime.ProjectionDeadLetterReplayer.ReplayResult;
import org.streamrune.test.EventStoreFixture;
import org.streamrune.test.InMemoryEventStore;
import org.streamrune.testsupport.PostgresTestImage;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * A projection that catches the exception of a failed statement and returns. PostgreSQL has failed
 * the transaction by then: it answers the COMMIT with a ROLLBACK, and the driver's {@code commit()}
 * returns normally. The range is therefore not applied, and neither a replay nor a batch may report
 * that it is.
 */
@Testcontainers
class SwallowedStatementFailureIT {

  private static final ProjectionName NAME = ProjectionName.of("swallow");

  /** jsonb refuses U+0000, so saving a row with this text fails on the server. */
  private static final String REFUSED = "a\u0000b";

  @Container
  static final PostgreSQLContainer PG =
      PostgresTestImage.container().withDatabaseName("streamrune_swallow_it");

  static PGSimpleDataSource plain;
  static HikariDataSource pooled;
  static AgroalDataSource agroal;

  /** Where the store's connections come from. */
  enum Source {
    PLAIN,
    HIKARI,
    /** The pool of Quarkus. */
    AGROAL,
    /** Connections whose {@code isWrapperFor} denies the driver's connection. */
    OPAQUE,
    /** Connections whose {@code isWrapperFor} throws. */
    WRAPPER_CHECK_THROWS,
    /** Connections that claim to wrap the driver's connection and whose {@code unwrap} throws. */
    UNWRAP_THROWS;

    DataSource dataSource() {
      return switch (this) {
        case PLAIN -> plain;
        case HIKARI -> pooled;
        case AGROAL -> agroal;
        case OPAQUE -> wrapped("isWrapperFor", () -> false);
        case WRAPPER_CHECK_THROWS -> wrapped("isWrapperFor", Source::refuse);
        case UNWRAP_THROWS -> wrapped("unwrap", Source::refuse);
      };
    }

    private static Object refuse() throws SQLException {
      throw new SQLException("this wrapper does not unwrap");
    }

    private static DataSource wrapped(String replaced, Callable<?> answer) {
      return forwarding(
          DataSource.class,
          plain,
          "getConnection",
          () -> forwarding(Connection.class, plain.getConnection(), replaced, answer));
    }

    /** {@code target} behind a proxy that answers the method {@code replaced} itself. */
    private static <T> T forwarding(Class<T> type, T target, String replaced, Callable<?> answer) {
      return type.cast(
          Proxy.newProxyInstance(
              type.getClassLoader(),
              new Class<?>[] {type},
              (_, method, args) -> {
                if (method.getName().equals(replaced)) {
                  return answer.call();
                }
                try {
                  return method.invoke(target, args);
                } catch (InvocationTargetException e) {
                  throw e.getCause();
                }
              }));
    }
  }

  @BeforeAll
  static void init() throws SQLException {
    plain = CrashItSupport.dataSource(PG, "swallow-it");
    org.flywaydb.core.Flyway.configure()
        .dataSource(plain)
        .locations(PostgresEventStoreFactory.EVENT_STORE_MIGRATION_LOCATION)
        .table(PostgresEventStoreFactory.EVENT_STORE_HISTORY_TABLE)
        .load()
        .migrate();
    ReadModelTestSchema.apply(plain);
    HikariConfig config = new HikariConfig();
    config.setDataSource(plain);
    config.setMaximumPoolSize(2);
    pooled = new HikariDataSource(config);
    agroal =
        AgroalDataSource.from(
            new AgroalDataSourceConfigurationSupplier()
                .connectionPoolConfiguration(
                    pool ->
                        pool.maxSize(2)
                            .connectionFactoryConfiguration(
                                factory ->
                                    factory
                                        .jdbcUrl(PG.getJdbcUrl())
                                        .principal(new NamePrincipal(PG.getUsername()))
                                        .credential(new SimplePassword(PG.getPassword())))));
  }

  @AfterAll
  static void closePool() {
    if (pooled != null) {
      pooled.close();
    }
    if (agroal != null) {
      agroal.close();
    }
  }

  @BeforeEach
  void clean() throws Exception {
    try (var c = plain.getConnection();
        var st = c.createStatement()) {
      st.execute("DELETE FROM readmodel_checkpoint");
      st.execute("DELETE FROM projection_dead_letters");
      st.execute("DROP TABLE IF EXISTS swallow_view");
    }
  }

  record Named(String id, String text) implements DomainEvent {}

  record View(@JsonProperty("id") String id, @JsonProperty("text") String text) {}

  /** Saves a row per event. A failed save goes to {@code onFailure}, which decides what follows. */
  private static final class SwallowingProjection implements Projection {
    final AtomicInteger failures = new AtomicInteger();
    final AtomicInteger committed = new AtomicInteger();
    volatile String replacement = REFUSED;

    @Override
    public boolean writesThroughRepository() {
      return true;
    }

    @Override
    public void process(List<EventEnvelope> batch) {
      throw new AssertionError("a transactional registration is handed the repository");
    }

    @Override
    public void process(List<EventEnvelope> batch, ProjectionRepository repository) {
      repository.afterCommit(committed::incrementAndGet);
      for (EventEnvelope envelope : batch) {
        Named event = (Named) envelope.event();
        String text = event.text().equals("refused") ? replacement : event.text();
        try {
          repository.save(NAME, event.id(), new View(event.id(), text));
        } catch (EventStoreException _) {
          failures.incrementAndGet();
        }
      }
    }
  }

  private static InMemoryEventStore events() {
    var events =
        new InMemoryEventStore(
            SimpleEventTypeRegistry.builder().registerEvent(Named.class).build());
    var stream = TestStreams.stream("s-1");
    events.append(
        stream,
        List.of(
            EventStoreFixture.event(
                stream, new Version(1), new EventType("Named"), new Named("good", "text")),
            EventStoreFixture.event(
                stream, new Version(2), new EventType("Named"), new Named("bad", "refused"))),
        new Version(0));
    return events;
  }

  private static long count(String sql) throws Exception {
    try (var c = plain.getConnection();
        var st = c.createStatement();
        var rs = st.executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  @ParameterizedTest
  @EnumSource(Source.class)
  void aReplayThatSwallowedAFailedStatementKeepsTheEntry(Source source) throws Exception {
    var repository = new JdbcProjectionRepository(source.dataSource());
    var deadLetters = new PostgresProjectionDeadLetterStore(source.dataSource());
    deadLetters.save(
        new ProjectionDeadLetterEntry(
            NAME,
            GlobalOffset.of(1),
            GlobalOffset.of(2),
            2,
            "java.lang.IllegalStateException",
            "boom",
            1,
            Instant.now()));
    var projection = new SwallowingProjection();
    var replayer = new ProjectionDeadLetterReplayer(events(), deadLetters, repository);

    ReplayResult swallowed = replayer.replay(NAME, projection, TRANSACTIONAL_LOCAL, 10);

    assertThat(projection.failures).hasValue(1);
    assertThat(count("SELECT count(*) FROM swallow_view")).as("rows applied").isZero();
    assertThat(deadLetters.read(NAME, 10)).as("entry kept").hasSize(1);
    assertThat(swallowed).isEqualTo(new ReplayResult(0, 1, 0));
    assertThat(projection.committed).as("after-commit actions").hasValue(0);

    // The cause is corrected: the kept entry is replayed and the whole range is applied.
    projection.replacement = "corrected";
    assertThat(replayer.replay(NAME, projection, TRANSACTIONAL_LOCAL, 10))
        .isEqualTo(new ReplayResult(1, 0, 0));
    assertThat(count("SELECT count(*) FROM swallow_view")).isEqualTo(2);
    assertThat(deadLetters.read(NAME, 10)).isEmpty();
    assertThat(projection.committed).hasValue(1);
  }

  @ParameterizedTest
  @EnumSource(Source.class)
  void aBatchThatSwallowedAFailedStatementFailsAndKeepsTheCheckpoint(Source source)
      throws Exception {
    var repository = new JdbcProjectionRepository(source.dataSource());
    var projection = new SwallowingProjection();
    List<EventEnvelope> batch = events().readGlobalStream(GlobalOffset.of(0), 10);
    repository.prepareReadModel(NAME);

    ThrowingCallable runBatch =
        () ->
            repository.executeAtomically(
                NAME,
                batch,
                GlobalOffset.of(2),
                0L,
                tx -> projection.process(batch, tx),
                new PostgresReadModelCheckpoints(source.dataSource()));

    assertThatThrownBy(runBatch).isInstanceOf(EventStoreException.class);

    assertThat(projection.failures).hasValue(1);
    assertThat(count("SELECT count(*) FROM swallow_view")).isZero();
    assertThat(count("SELECT coalesce(max(last_offset), 0) FROM readmodel_checkpoint")).isZero();
    assertThat(projection.committed).hasValue(0);

    // The cause is corrected: the batch and its checkpoint are committed.
    projection.replacement = "corrected";
    assertThatCode(runBatch).doesNotThrowAnyException();
    assertThat(count("SELECT count(*) FROM swallow_view")).isEqualTo(2);
    assertThat(count("SELECT max(last_offset) FROM readmodel_checkpoint")).isEqualTo(2);
    assertThat(projection.committed).hasValue(1);
  }
}
