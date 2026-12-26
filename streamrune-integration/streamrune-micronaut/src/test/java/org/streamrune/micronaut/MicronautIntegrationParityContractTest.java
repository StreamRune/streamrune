package org.streamrune.micronaut;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.streamrune.integration.tck.IntegrationParityContract;
import org.streamrune.integration.tck.IntegrationWiringContract;

/**
 * The parity contract on Micronaut, started as {@link MicronautIntegrationWiringContractTest}
 * starts.
 */
@Execution(ExecutionMode.SAME_THREAD)
class MicronautIntegrationParityContractTest extends IntegrationParityContract {

  private final MicronautIntegrationWiringContractTest contract =
      new MicronautIntegrationWiringContractTest();

  @AfterAll
  static void stopPostgres() {
    MicronautIntegrationWiringContractTest.stopPostgres();
  }

  @Override
  protected IntegrationWiringContract integration() {
    return contract;
  }
}
