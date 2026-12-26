package org.streamrune.spring;

import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.streamrune.integration.tck.IntegrationParityContract;
import org.streamrune.integration.tck.IntegrationWiringContract;

/**
 * The parity contract on Spring Boot, started as {@link SpringIntegrationWiringContractTest}
 * starts.
 */
class SpringIntegrationParityContractTest extends IntegrationParityContract {

  private final SpringIntegrationWiringContractTest contract =
      new SpringIntegrationWiringContractTest();

  @AfterAll
  static void stopPostgres() {
    SpringIntegrationWiringContractTest.stopPostgres();
  }

  @Override
  protected IntegrationWiringContract integration() {
    return contract;
  }

  @Override
  protected List<String> spellingsOfADottedName(String name) {
    return List.of("." + name + ".", "[" + name + "].", ".[" + name + "].");
  }
}
