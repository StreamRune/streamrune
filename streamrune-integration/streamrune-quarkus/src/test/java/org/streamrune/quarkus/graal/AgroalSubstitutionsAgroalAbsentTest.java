package org.streamrune.quarkus.graal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

/**
 * The condition of the Agroal substitution on a classpath without Agroal, as in an application that
 * produces its own pool. Runs in {@code agroalAbsentTest}, on a classpath without the Agroal jars;
 * the main test task leaves it out.
 */
class AgroalSubstitutionsAgroalAbsentTest {

  @Test
  void preconditionAgroalIsReallyAbsent() {
    assertThatThrownBy(() -> Class.forName(AgroalAbsent.AGROAL_DATA_SOURCE))
        .isInstanceOf(ClassNotFoundException.class);
  }

  @Test
  void theSubstitutionAppliesWithoutAgroal() {
    assertThat(new AgroalAbsent().getAsBoolean()).isTrue();
  }

  @Test
  void theReplacedMethodsRefuseRatherThanReachAgroal() {
    assertThatThrownBy(() -> Target_AgroalAccess.maximumSize(null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("without Agroal");
    assertThatThrownBy(() -> Target_AgroalAccess.openForgetListenPool(null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("without Agroal");
  }
}
