package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Path;
import java.util.Set;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** Reads the Flyway of the class path a second time, as the one of a BOM. */
class FlywayUnderTestTest {

  private static final String PROPERTY = "streamrune.test.managed-flyway.a-bom";
  private static final String POSTGRES_EXTENSION =
      "org.flywaydb.database.postgresql.PostgreSQLConfigurationExtension";

  @AfterEach
  void clearTheProperty() {
    System.clearProperty(PROPERTY);
  }

  @Test
  void aBuildThatPassesNoFlywayOfABomIsRefused() {
    assertThrows(IllegalStateException.class, FlywayUnderTest::all);
  }

  @Test
  void theFlywayOfABomIsLoadedFromItsOwnJars() throws Exception {
    System.setProperty(
        PROPERTY, jarOf(Flyway.class.getName()) + File.pathSeparator + jarOf(POSTGRES_EXTENSION));

    var flyways = FlywayUnderTest.all();

    assertEquals(2, flyways.size());
    var framework = flyways.get(0);
    try (var managed = flyways.get(1)) {
      assertTrue(framework.toString().endsWith(" of the framework"), framework.toString());
      assertTrue(managed.toString().endsWith(" of a-bom"), managed.toString());
      assertSame(Flyway.class, framework.type(Flyway.class.getName()));
      assertNotSame(Flyway.class, managed.type(Flyway.class.getName()));
      assertTrue(managed.plugins().contains(POSTGRES_EXTENSION));
      assertTrue(framework.plugins().containsAll(managed.plugins()));
      assertEquals(framework.typesOfTheCopy(), managed.typesOfTheCopy());
    }
  }

  @Test
  void aClosedFlywayOfABomLoadsNothingMore() throws Exception {
    System.setProperty(PROPERTY, jarOf(Flyway.class.getName()));
    var flyways = FlywayUnderTest.all();

    for (var flyway : flyways) {
      flyway.close();
    }

    assertSame(Flyway.class, flyways.get(0).type(Flyway.class.getName()));
    assertThrows(ClassNotFoundException.class, () -> flyways.get(1).type(Flyway.class.getName()));
  }

  @Test
  void theCopyReachesTheExtensionsWhatTheyHoldAndTheInterfacesThatIgnoreMethods() throws Exception {
    System.setProperty(PROPERTY, jarOf(Flyway.class.getName()));
    var flyway = FlywayUnderTest.all().get(0);

    assertTrue(flyway.reflectivelyCopiedExtensions().contains(POSTGRES_EXTENSION));
    assertEquals(
        Set.of(
            "getTransactional()",
            "setTransactional(org.flywaydb.database.postgresql.TransactionalModel)",
            "isTransactionalLock()",
            "setTransactionalLock(boolean)"),
        flyway.accessorsOfTheCopiedTypes().get(POSTGRES_EXTENSION));
    assertTrue(
        flyway
            .typesOfTheCopy()
            .containsAll(
                Set.of(
                    POSTGRES_EXTENSION,
                    "org.flywaydb.database.postgresql.TransactionalModel",
                    FlywayUnderTest.CONFIGURATION_EXTENSION)));
  }

  private static String jarOf(String type) throws Exception {
    var location = Class.forName(type).getProtectionDomain().getCodeSource().getLocation();
    return Path.of(location.toURI()).toString();
  }
}
