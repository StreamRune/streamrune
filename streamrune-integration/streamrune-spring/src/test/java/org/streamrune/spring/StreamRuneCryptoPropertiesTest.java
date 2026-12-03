package org.streamrune.spring;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** The crypto configuration holds a credential and does not show it. */
class StreamRuneCryptoPropertiesTest {

  @Test
  void theRenderingShowsThatATokenIsSetAndNotTheToken() {
    var props = CryptoTestProps.builder().vaultToken("s.the-token").build();

    assertThat(props.vault())
        .hasToString("Vault[address=http://localhost:8200, token=<redacted>, engineMount=transit]");
    assertThat(props.toString()).doesNotContain("s.the-token");
    assertThat(CryptoTestProps.builder().build().vault())
        .hasToString("Vault[address=http://localhost:8200, token=null, engineMount=transit]");
  }
}
