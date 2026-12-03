package org.streamrune.quarkus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The crypto configuration holds a credential and does not show it: SmallRye Config gives a mapping
 * a {@code toString()} of its values only when the interface declares one.
 */
class StreamRuneQuarkusCryptoPropertiesTest {

  @Test
  void theRenderingDoesNotShowTheVaultToken() {
    var props = TestProperties.crypto(Map.of("streamrune.crypto.vault.token", "s.the-token"));

    assertEquals("s.the-token", props.vault().token().orElseThrow());
    assertFalse(props.vault().toString().contains("s.the-token"), props.vault().toString());
    assertFalse(props.toString().contains("s.the-token"), props.toString());
  }
}
