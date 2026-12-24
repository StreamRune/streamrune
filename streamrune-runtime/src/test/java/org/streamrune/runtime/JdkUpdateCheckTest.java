package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

/**
 * {@link JdkUpdateCheck} on the versions it tells apart: a JDK 25 before {@code 25.0.3} gets one
 * {@code WARN} line that names the version to run, and any other version gets none.
 */
class JdkUpdateCheckTest {

  private final ListAppender<ILoggingEvent> log = new ListAppender<>();
  private Logger logger;

  @BeforeEach
  void captureTheLog() {
    logger = (Logger) LoggerFactory.getLogger(JdkUpdateCheck.class);
    log.start();
    logger.addAppender(log);
  }

  @AfterEach
  void releaseTheLog() {
    logger.detachAppender(log);
    log.stop();
  }

  @ParameterizedTest
  @ValueSource(strings = {"25+36", "25.0.1+8-LTS", "25.0.1+8-jvmci-b01", "25.0.2+10-LTS"})
  void aJdk25Before2503_isWarnedAbout_withTheVersionToRun(String version) {
    JdkUpdateCheck.warnIfAffected(Runtime.Version.parse(version), new AtomicBoolean());

    assertThat(log.list)
        .singleElement()
        .satisfies(
            event -> {
              assertThat(event.getLevel()).isEqualTo(Level.WARN);
              assertThat(event.getFormattedMessage())
                  .contains("JDK " + version)
                  .contains("JDK-8370887")
                  .contains("Run JDK 25.0.3 or later");
            });
  }

  @ParameterizedTest
  @ValueSource(strings = {"25.0.3+9", "25.0.5+8-LTS", "25.0.5.0.3+1-jvmci-25.5-b26", "26+35"})
  void aLaterVersion_isNotWarnedAbout(String version) {
    JdkUpdateCheck.warnIfAffected(Runtime.Version.parse(version), new AtomicBoolean());

    assertThat(log.list).isEmpty();
  }

  @Test
  void theWarningIsLoggedOnce() {
    var warned = new AtomicBoolean();

    JdkUpdateCheck.warnIfAffected(Runtime.Version.parse("25.0.1+8"), warned);
    JdkUpdateCheck.warnIfAffected(Runtime.Version.parse("25.0.1+8"), warned);

    assertThat(log.list).hasSize(1);
  }
}
