package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class KeyStoreRequirementTest {

  private final IllegalStateException refusal = new IllegalStateException("no key store in /keys");

  @Test
  void theRefusalOfARequiredKeyStoreNamesTheProperty() {
    assertThatThrownBy(() -> KeyStoreRequirement.build(true, this::refuse))
        .hasMessage(
            "streamrune.crypto.filesystem.require-existing-store=true: no key store in /keys")
        .hasCause(refusal);
  }

  @Test
  void anotherRefusalStaysAsItIs() {
    assertThatThrownBy(() -> KeyStoreRequirement.build(false, this::refuse)).isSameAs(refusal);
    assertThat(KeyStoreRequirement.build(true, () -> "engine")).isEqualTo("engine");
  }

  private Object refuse() {
    throw refusal;
  }
}
