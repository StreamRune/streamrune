package org.streamrune.quarkus;

import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.streamrune.integration.tck.IntegrationParityContract;
import org.streamrune.integration.tck.IntegrationWiringContract;

/**
 * The parity contract on Quarkus, started as {@link QuarkusIntegrationWiringContractTest} starts.
 */
@Execution(ExecutionMode.SAME_THREAD)
class QuarkusIntegrationParityContractTest extends IntegrationParityContract {

  private final QuarkusIntegrationWiringContractTest contract =
      new QuarkusIntegrationWiringContractTest();

  @AfterAll
  static void stopPostgres() {
    QuarkusIntegrationWiringContractTest.stopPostgres();
  }

  @Override
  protected IntegrationWiringContract integration() {
    return contract;
  }

  @Override
  protected List<String> spellingsOfADottedName(String name) {
    return List.of("." + name + ".", ".\"" + name + "\".");
  }
}
