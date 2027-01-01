package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.opentest4j.AssertionFailedError;
import org.streamrune.integration.BackendSelection;
import org.streamrune.integration.tck.IntegrationWiringContractTest.StubDataSource;
import org.streamrune.runtime.SagaCompensationRetrySweeper;

/**
 * The contract as a subclass on the SQLite backend runs it — {@code streamrune.backend=sqlite} on
 * every start with a database, {@link #supportsMultiInstance()} {@code false}, the backend name
 * {@code sqlite} — against {@link ReferenceApplication}, which reads the selection: each inherited
 * test passes. The tests declared here show that the single-instance cases still fail an
 * application that does not run on the selected backend, or that starts on SQLite with an explicit
 * single-active-consumer lease.
 */
class SingleInstanceIntegrationWiringContractTest extends IntegrationWiringContract {

  private boolean selectsSqlite = true;
  private Set<ReferenceApplication.Rule> broken = Set.of();

  @Override
  protected Application start(
      DataSource dataSource, Map<String, String> properties, Set<Class<?>> extraBeans) {
    Map<String, String> configuration =
        selectsSqlite ? SqliteTestDatabases.onSqlite(dataSource, properties) : properties;
    return ReferenceApplication.start(dataSource, configuration, extraBeans, broken);
  }

  @Override
  protected DataSource database() {
    return new StubDataSource();
  }

  @Override
  protected String healthCheckName() {
    return "streamrune";
  }

  @Override
  protected List<SagaCompensationRetrySweeper<?>> compensationRetrySweepers(
      Application application) {
    return ((ReferenceApplication) application).compensationRetrySweepers();
  }

  @Override
  protected Map<String, String> configurationDefaults(Application application) {
    return ((ReferenceApplication) application).configurationDefaults();
  }

  @Override
  protected boolean logsThatCommandValidationHasNothingToCheck() {
    return true;
  }

  @Override
  protected boolean checksConstraintsOfAPlainCommand() {
    return false;
  }

  @Override
  protected Duration patience() {
    return Duration.ofSeconds(2);
  }

  @Override
  protected boolean supportsMultiInstance() {
    return false;
  }

  @Override
  protected String backendName() {
    return "sqlite";
  }

  @Test
  void aStartOnADatabaseSelectsSqliteAndOneWithoutIsLeftAlone() {
    Map<String, String> properties = Map.of("streamrune.polling-interval", "50ms");
    assertEquals(
        Map.of("streamrune.polling-interval", "50ms", BackendSelection.PROPERTY, "sqlite"),
        SqliteTestDatabases.onSqlite(new StubDataSource(), properties));
    assertSame(properties, SqliteTestDatabases.onSqlite(null, properties));
  }

  @Test
  void aRunnerLeadingUnderALeaseFailsTheSingleInstanceHealthTest() {
    selectsSqlite = false;
    var failure =
        assertThrows(AssertionFailedError.class, this::healthCarriesTheDocumentedNameAndKeys);
    assertTrue(failure.getMessage().contains("UNGATED"), failure.getMessage());
  }

  @Test
  void anApplicationThatStartsWithAnExplicitLeaseOnSqliteFailsTheHealthTest() {
    broken = Set.of(ReferenceApplication.Rule.SINGLE_INSTANCE_REFUSES_A_LEASE);
    var failure =
        assertThrows(AssertionFailedError.class, this::healthCarriesTheDocumentedNameAndKeys);
    assertTrue(
        failure.getMessage().contains("the integration must refuse the start"),
        failure.getMessage());
  }

  @Test
  void anApplicationThatWiresNoAppendSignalFailsTheWakeUpTest() {
    broken = Set.of(ReferenceApplication.Rule.APPENDS_WAKE_SUBSCRIPTIONS);
    var failure = assertThrows(AssertionFailedError.class, this::anAppendWakesTheSubscriptions);
    assertTrue(failure.getMessage().contains("must wake"), failure.getMessage());
  }

  @Test
  void anApplicationThatWiresNoAppendSignalIntoTheRelayFailsTheRelayTest() {
    broken = Set.of(ReferenceApplication.Rule.APPENDS_WAKE_THE_RELAY);
    var failure = assertThrows(AssertionFailedError.class, this::anAppendWakesTheOutboxRelay);
    assertTrue(failure.getMessage().contains("must wake"), failure.getMessage());
  }

  @Test
  void aBundleOfAnotherBackendFailsTheBackendStoresTest() {
    selectsSqlite = false;
    var failure = assertThrows(AssertionFailedError.class, this::backendStoresBeanIsExposed);
    assertTrue(failure.getMessage().contains("sqlite"), failure.getMessage());
  }
}
