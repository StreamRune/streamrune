package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opentest4j.AssertionFailedError;
import org.streamrune.integration.tck.ReferenceApplication.Rule;
import org.streamrune.runtime.SagaCompensationRetrySweeper;

/**
 * The contract run against {@link ReferenceApplication}, which keeps every rule: each inherited
 * test passes. The tests declared here break one rule at a time and show that the contract's test
 * of that rule then fails, so no test of the contract passes an application that breaks its rule.
 */
class IntegrationWiringContractTest extends IntegrationWiringContract {

  private Set<Rule> broken = Set.of();
  private String checkName = "streamrune";

  @Override
  protected Application start(
      DataSource dataSource, Map<String, String> properties, Set<Class<?>> extraBeans) {
    return ReferenceApplication.start(dataSource, properties, extraBeans, broken);
  }

  @Override
  protected DataSource database() {
    return new StubDataSource();
  }

  @Override
  protected String healthCheckName() {
    return checkName;
  }

  /** The stub stands in for PostgreSQL: no server sends a NOTIFY or lists a session. */
  @Override
  protected boolean runsOnPostgresServer() {
    return false;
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

  /** The reference application models an integration without a Bean Validation provider. */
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

  /**
   * Every rule but the single-instance ones, whose tests assert them only on a single-instance
   * backend: {@link SingleInstanceIntegrationWiringContractTest} breaks those.
   */
  @ParameterizedTest
  @EnumSource(
      value = Rule.class,
      mode = EnumSource.Mode.EXCLUDE,
      names = {
        "SINGLE_INSTANCE_REFUSES_A_LEASE",
        "APPENDS_WAKE_SUBSCRIPTIONS",
        "APPENDS_WAKE_THE_RELAY"
      })
  void theTestOfARuleFailsOnAnApplicationThatBreaksIt(Rule rule) {
    broken = Set.of(rule);
    assertThrows(AssertionFailedError.class, testOf(rule));
  }

  @Test
  void aCheckNameTheProductionGuideDoesNotStateFailsTheHealthTest() {
    checkName = "streamRuneCheck";
    var failure =
        assertThrows(AssertionFailedError.class, this::healthCarriesTheDocumentedNameAndKeys);
    assertTrue(failure.getMessage().contains("streamRuneCheck"), failure.getMessage());
  }

  @Test
  void theGuidesStateWhatTheContractReads() {
    assertTrue(documentedCheckNames().containsAll(Set.of("streamRune", "streamrune")));
    assertEquals("Saga type X is delivered on every replica", documentedUngatedSagaWarning());
    Map<String, String> reference = configurationReference();
    assertEquals("7d", reference.get("streamrune.dead-letter.retention-max-age"));
    assertEquals("—", reference.get("streamrune.crypto.cache.expire-after-access"));
  }

  @Test
  void healthDetailsAreReadFlatWhetherNestedOrNot() {
    var nested =
        Map.<String, Object>of(
            "details", Map.of("subscription.p", Map.of("role", "LEADING"), "eventStore.x", 1));
    var flat = Map.<String, Object>of("details", Map.of("subscription.p.role", "LEADING"));
    assertEquals("LEADING", details(nested).get("subscription.p.role"));
    assertEquals(1, details(nested).get("eventStore.x"));
    assertEquals("LEADING", details(flat).get("subscription.p.role"));
    assertEquals(Map.of(), details(Map.of()));
  }

  private Executable testOf(Rule rule) {
    return switch (rule) {
      case OUTBOX_RELAY -> this::outboxEnabledWithoutRelayRefusesStart;
      case ONE_LEADERSHIP -> this::twoLeadershipBeansRefuseStart;
      case SNAPSHOT_PURGE_DECISION -> this::forgetServiceWithoutPurgeDecisionRefusesStart;
      case DEAD_LETTER_RETENTION -> this::deadLetterRetentionAboveInboxRetentionRefusesStart;
      case FAIL_CLOSED_IDENTITY -> this::failClosedIdentityAnswers403WithoutAnIdentity;
      case HEALTH_DETAILS -> this::healthCarriesTheDocumentedNameAndKeys;
      case HEALTH_READS_THE_HEAD -> this::healthReportsTheHeadOfTheEventStoreWithoutAnError;
      case UNGATED_SAGA_WARNING -> this::sagaRunnerWithoutLeadershipLogsTheDocumentedWarn;
      case ONE_RUNNER_OF_EACH_KIND -> this::anInjectedRunnerIsTheRunningOne;
      case RUNNERS_STOP_FIRST -> this::shutdownStopsRunnersBeforeTheEventStoreCloses;
      case DOCUMENTED_DEFAULTS -> this::configurationDefaultsEqualTheOracle;
      case ROUTE_CALLER_AUDITED -> this::aCommandDispatchedFromARouteIsAuditedAsTheCaller;
      case DENIAL_ANSWERS_403 -> this::aRefusedCommandAnswers403;
      case DENIAL_MAPPING_SWITCH -> this::theMappingOfDenialsCanBeSwitchedOff;
      case APPLICATION_DENIAL_HANDLER_WINS ->
          this::anApplicationHandlerOfAuthorizationExceptionWins;
      case APPLICATION_SUPERTYPE_HANDLER_WINS -> this::anApplicationHandlerOfASupertypeWins;
      case BUS_ANSWERS_BY_RUNNER_RULES ->
          this::theCommandBusAnswersAKeyedReSendByTheRetryRunnersRules;
      case JVM_CHECK_OPT_OUT_REACHES_THE_BUS -> this::theOptOutOfTheJvmCheckReachesTheCommandBus;
      case STORE_TRACED -> this::aCommandOnTheIntegrationsStoreIsTracedThroughTheOpenTelemetryBean;
      case EVENT_STORE_SWITCH -> this::theEventStoreSwitchRemovesTheStoresSpansOnly;
      case AREA_SWITCHES -> this::eachAreaSwitchRemovesExactlyThatArea;
      case MASTER_SWITCH -> this::theMasterSwitchOffStartsNoSpan;
      case APPLICATION_TRACING_WINS -> this::theApplicationsTracingBeanWins;
      case ONE_COMMAND_INTERCEPTOR -> this::theApplicationsCommandInterceptorIsNotDoubled;
      case GLOBAL_OPENTELEMETRY -> this::withoutABeanTheGlobalOpenTelemetryTraces;
      case NOOP_WITHOUT_OPENTELEMETRY -> this::withoutOpenTelemetryTheTracingIsNoop;
      case OPENTELEMETRY_SWITCHED_OFF -> this::anOpenTelemetrySwitchedOffBySdkSettingsStartsNoSpan;
      case ASYNC_CONTINUES_TRACE -> this::anAsyncCommandContinuesTheCallersTrace;
      case APPLICATION_LOCKER_TRACED -> this::anApplicationsLockerIsTracedOnItsOwnLocks;
      case TRACING_FAILURES_COUNTED -> this::aTracingThatThrowsFailsNothingAndIsCounted;
      case READABLE_VALUES -> this::anUnreadableValueRefusesStartNamingThePropertyAndTheValue;
      case MISSPELLED_NAMES -> this::aMisspelledPropertyNameRefusesStart;
      case ZERO_WITH_ITS_UNIT -> this::zeroWithItsUnitReachesTheRetentionCheck;
      case LOCK_TIMEOUT -> this::aNegativeLockTimeoutRefusesStart;
      case STOP_TIMEOUT_REACHES_THE_LOOPS -> this::theStopTimeoutReachesEveryBackgroundLoop;
      case STOP_TIMEOUT_FLOOR -> this::aStopTimeoutBelowOneMillisecondRefusesStart;
      case BARE_NUMBERS -> this::aDurationWithoutItsUnitRefusesStart;
      case SWITCHES -> this::aSwitchSpelledOtherThanTrueOrFalseRefusesStart;
      case GLOBAL_SAGA_PARALLELISM -> this::theGlobalSagaParallelismReachesARunnerThatNamedNothing;
      case BUILDER_SAGA_PARALLELISM ->
          this::aRunnerThatNamedItsParallelismKeepsItAgainstTheGlobalProperty;
      case SUBSCRIPTION_SAGA_PARALLELISM -> this::aSubscriptionPropertyWinsOverTheBuilder;
      case KNOWN_SAGA_SUBSCRIPTIONS ->
          this::anUnknownSagaSubscriptionNameRefusesStartListingTheKnownNames;
      case BACKEND_STORES_EXPOSED -> this::backendStoresBeanIsExposed;
      case DEFAULT_ALIAS_ROUTED -> this::defaultAliasRoutesToDefaultStore;
      case OUTBOX_IN_THE_APPEND -> this::userOutboxFromBackendStoresSharesTheAppendTransaction;
      case SINGLE_INSTANCE_REFUSES_A_LEASE -> this::healthCarriesTheDocumentedNameAndKeys;
      case STARTUP_LINE_COUNTS_RUNNING_PROJECTIONS ->
          this::theStartupLineCountsTheProjectionsTheIntegrationRuns;
      case STARTUP_LINE_LEAVES_OUT_REPLACED_MODES ->
          this::theStartupLineLeavesOutTheModeTheApplicationReplaced;
      case INLINE_PROJECTION_NEEDING_THE_BUS_REFUSED ->
          this::anInlineProjectionThatNeedsTheCommandBusRefusesStart;
      case CONTINUOUS_PROJECTIONS_EVICT -> this::aProjectionThatDeclaresItEvictsAfterEachBatch;
      case SCHEDULED_PROJECTIONS_EVICT ->
          this::aScheduledProjectionThatDeclaresItEvictsAfterEachBatch;
      case INLINE_PROJECTIONS_EVICT -> this::anInlineProjectionThatDeclaresItEvictsAfterEachBatch;
      case EVICTING_KEEPS_THE_ERROR_STRATEGY -> this::aDeclaredProjectionKeepsItsRegistration;
      case CONTINUOUS_PROJECTIONS_SIZED -> this::aContinuousProjectionRunsWithTheSizesItDeclares;
      case CONTINUOUS_SIZE_PROPERTIES ->
          this::theSizePropertiesOfAContinuousProjectionWinOverItsAnnotation;
      case SCHEDULED_PROJECTIONS_SIZED -> this::aScheduledProjectionRunsWithItsSizes;
      case ONE_SIZE_FOLLOWS_THE_OTHER -> this::aSizeThatIsNotGivenFollowsTheOther;
      case BATCH_ABOVE_THE_PAGE_REFUSED -> this::aBatchSizeAboveTheFetchSizeRefusesStart;
      case UNREADABLE_SIZES_REFUSED -> this::aSizeThatIsNoPositiveNumberRefusesStart;
      case INLINE_SIZES_WARNED -> this::theSizesOfAnInlineProjectionAreNotReadAndTheStartSaysSo;
      case DISABLED_SIZES_NOT_READ -> this::theSizesOfADisabledProjectionAreNotRead;
      case DECLARED_START_APPLIED -> this::aProjectionThatDeclaresTheHeadIsHandedNoHistory;
      case START_PROPERTY_WINS -> this::theStartPropertyOfAProjectionWinsOverItsAnnotation;
      case HISTORY_WITHOUT_A_START_REFUSED ->
          this::anExternalEffectWithoutAStartOnHistoryRefusesStart;
      case UNREADABLE_START_REFUSED -> this::aStartThatIsNoPositionRefusesStart;
      case INLINE_START_REFUSED -> this::aStartOfAnInlineProjectionRefusesStart;
      case DISABLED_START_NOT_READ -> this::theStartOfADisabledProjectionIsNotRead;
      case MISSING_INVALIDATOR_STARTS -> this::aDeclaredProjectionWithoutAnInvalidatorStartsAndRuns;
      case EVICTS_THE_QUERY_CACHE -> this::aProjectionThatDeclaresItEvictsTheCachedAnswer;
      case ONE_CACHE_INVALIDATOR -> this::twoCacheInvalidatorBeansRefuseStart;
      case INVALIDATOR_NEEDING_THE_BUS_REFUSED ->
          this::anInlineProjectionWhoseInvalidatorNeedsTheCommandBusRefusesStart;
      case CACHE_AWARE_PROJECTION_BEAN_IGNORED -> this::aCacheAwareProjectionBeanIsNotDiscovered;
      case APPENDS_WAKE_SUBSCRIPTIONS -> this::anAppendWakesTheSubscriptions;
      case APPENDS_WAKE_THE_RELAY -> this::anAppendWakesTheOutboxRelay;
      case APPLICATION_APPEND_SIGNAL_WINS -> this::anApplicationsAppendSignalReplacesTheBackends;
      case UPCASTERS_CHECKED -> this::anUpcasterTheEventStoreRefusesRefusesStart;
      case EVENT_TYPE_REGISTRY_DECLARED -> this::decidersWithoutAnEventTypeRegistryRefuseStart;
      case COMMAND_BUS_BUILT_AT_START -> this::decidersWithARegistryThatCannotNameEventsRefuseStart;
      case COMMAND_NAMES_APPLIED -> this::aCommandNamesBeanNamesTheCommandsOfTheIntegrationsBus;
      case COMMAND_TYPE_REGISTRY_APPLIED ->
          this::aCommandTypeRegistryBeanNamesTheCommandsOfTheIntegrationsBus;
      case ONE_SOURCE_OF_COMMAND_NAMES -> this::commandNamesBesideACommandTypeRegistryRefuseStart;
      case ONE_COMMAND_NAMES -> this::twoCommandNamesBeansRefuseStart;
      case IGNORED_COMMAND_NAMES_REFUSED ->
          this::aBeanThatTheApplicationsOwnBusWasNotBuiltWithRefusesStart;
      case EVERY_BUS_BUILT_WITH_THE_NAMES ->
          this::everyCommandBusOfTheApplicationIsBuiltWithTheCommandNamesBean;
      case BUSES_NAME_ALIKE -> this::twoCommandBusesThatNameACommandDifferentlyRefuseStart;
      case BUSES_SHARE_NO_NAME -> this::twoCommandBusesThatGiveOneNameToTwoClassesRefuseStart;
      case ONE_COMMAND_TYPE_REGISTRY -> this::twoCommandTypeRegistryBeansRefuseStart;
      case RUNNER_READS_THE_BUS_NAMES -> this::theRetryRunnerReadsTheNamesOfTheCommandBus;
      case UNCLAIMED_SAGA_TYPES_REFUSED ->
          this::aSagaOfATypeNoRunnerDrivesRefusesStartWithTheLineToAdd;
      case OTHER_SERVICE_TYPES_READ -> this::aSagaTypeListedAsAnotherServicesStarts;
      case TIMEOUT_RUNNERS_COMPARED -> this::aTimeoutRunnerOfASagaNoRunnerDrivesIsReported;
      case UNREADABLE_SAGA_STORE_REFUSED -> this::aSagaStoreThatCannotBeReadRefusesStart;
      case SAGA_STORES_READ_AFTER_THE_MIGRATION ->
          this::aFirstStartOnAFreshDatabaseReadsTheSagaStoresWithoutAWarning;
      case LEADERSHIP_READ_BY_THE_SAGA_TYPE_CHECK ->
          this::aSagaTypeWhoseLeaseAnotherProcessHoldsLiveStarts;
      case SAGA_TYPES_WATCHED -> this::theHealthCarriesTheWatchOverTheStoredSagaTypes;
      case UNCHECKED_CONSTRAINTS_REFUSED ->
          this::commandValidationRefusesACommandWhoseConstraintsWouldNotBeChecked;
      case VALIDATION_SWITCH_READ ->
          this::commandValidationSwitchedOffStartsWithAConstrainedCommand;
      case NO_VALIDATION_WARNING_WITHOUT_CONSTRAINTS ->
          this::commandValidationWithNothingToCheckStartsWithoutAWarning;
    };
  }

  /** A data source whose connections do nothing: the stand-in for a PostgreSQL database. */
  static class StubDataSource implements DataSource {

    @Override
    public Connection getConnection() {
      return (Connection)
          Proxy.newProxyInstance(
              Connection.class.getClassLoader(),
              new Class<?>[] {Connection.class},
              (proxy, method, args) -> method.getReturnType() == boolean.class ? false : null);
    }

    @Override
    public Connection getConnection(String username, String password) {
      return getConnection();
    }

    @Override
    public java.io.PrintWriter getLogWriter() {
      return null;
    }

    @Override
    public void setLogWriter(java.io.PrintWriter out) {}

    @Override
    public void setLoginTimeout(int seconds) {}

    @Override
    public int getLoginTimeout() {
      return 0;
    }

    @Override
    public java.util.logging.Logger getParentLogger() {
      return java.util.logging.Logger.getGlobal();
    }

    @Override
    public <T> T unwrap(Class<T> type) {
      throw new UnsupportedOperationException();
    }

    @Override
    public boolean isWrapperFor(Class<?> type) {
      return false;
    }
  }
}
