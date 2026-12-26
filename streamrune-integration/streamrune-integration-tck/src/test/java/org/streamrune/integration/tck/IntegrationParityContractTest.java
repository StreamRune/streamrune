package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.streamrune.integration.tck.ParityReferenceApplication.Rule;

/**
 * The contract run against {@link ParityReferenceApplication}, which keeps every rule: each
 * inherited test passes. The test declared here breaks one rule at a time and shows that the
 * contract's test of that rule then fails.
 */
class IntegrationParityContractTest extends IntegrationParityContract {

  private Set<Rule> broken = Set.of();
  private final List<ParityReferenceApplication> applications = new ArrayList<>();

  @Override
  protected IntegrationWiringContract integration() {
    return new Reference();
  }

  @AfterEach
  void stopWhatABrokenApplicationLeftRunning() {
    applications.forEach(ParityReferenceApplication::closeLeftSweepers);
  }

  @ParameterizedTest
  @EnumSource(Rule.class)
  void theTestOfARuleFailsOnAnApplicationThatBreaksIt(Rule rule) {
    broken = Set.of(rule);
    assertThrows(AssertionError.class, testOf(rule));
  }

  private Executable testOf(Rule rule) {
    return switch (rule) {
      case REPLAY_ON_THE_APPLICATIONS_BUS -> this::aDeadLetterIsReplayedOnTheApplicationsCommandBus;
      case ONE_COMMAND_INBOX -> this::twoCommandInboxesRefuseStart;
      case ONE_SNAPSHOT_POLICY -> this::twoSnapshotPoliciesRefuseStart;
      case PREFERRED_CRYPTO_ENGINE -> this::oneOfTwoCryptoEnginesCanBePreferred;
      case ONE_CRYPTO_ENGINE -> this::twoCryptoEnginesRefuseStart;
      case UNCHECKED_POOL_FAILURE_READS_DOWN ->
          this::aPoolThatFailsWithAnUncheckedExceptionReadsDown;
      case KEEP_ALIVE_INTERVAL -> this::aKeepAliveIntervalBelowOneMillisecondRefusesStart;
      case LAG_THRESHOLD -> this::aLagThresholdBelowOneRefusesStart;
      case KNOWN_PROJECTIONS -> this::aSettingOfAnUnknownProjectionRefusesStartListingTheKnownNames;
      case LOCALE_FREE_ERROR_STRATEGY -> this::anErrorStrategyIsReadUnderATurkishLocale;
      case OFFSET_STORE_NEEDED -> this::aProjectionWithoutAnOffsetStoreRefusesStart;
      case LEASES_GIVEN_UP_LAST -> this::theLeadershipClosesAfterTheCompensationSweepers;
      case REFUSED_START_STOPS_THE_SWEEPERS ->
          this::aStartRefusedAtTheSecondSweeperLeavesNoneRunning;
      case RELAY_INTERVAL -> this::theOutboxPollsAtTheBuildersInterval;
      case LOCKER_NOTICE -> this::aLeaseBesideTheInProcessLockerIsReported;
    };
  }

  /** The hooks that start the reference application; private, so JUnit runs none of its tests. */
  private final class Reference extends IntegrationWiringContract {

    @Override
    protected Application start(
        DataSource dataSource, Map<String, String> properties, Set<Class<?>> extraBeans) {
      var application = new ParityReferenceApplication(dataSource, properties, extraBeans, broken);
      applications.add(application);
      return application;
    }

    @Override
    protected DataSource database() {
      return new IntegrationWiringContractTest.StubDataSource();
    }

    @Override
    protected String healthCheckName() {
      return "streamrune";
    }

    @Override
    protected Map<String, String> configurationDefaults(Application application) {
      return ((ParityReferenceApplication) application).configurationDefaults();
    }

    @Override
    protected boolean checksConstraintsOfAPlainCommand() {
      return false;
    }

    @Override
    protected boolean logsThatCommandValidationHasNothingToCheck() {
      return true;
    }

    @Override
    protected Duration patience() {
      return Duration.ofSeconds(5);
    }
  }
}
