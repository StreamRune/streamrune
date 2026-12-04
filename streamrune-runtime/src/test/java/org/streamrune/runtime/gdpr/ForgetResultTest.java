package org.streamrune.runtime.gdpr;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.streamrune.core.types.SubjectId;
import org.streamrune.runtime.gdpr.ForgetResult.PurgeOutcome;

class ForgetResultTest {

  private static final SubjectId SUBJECT = SubjectId.of("ada@example.com");

  /** The subject id and a failure's text may be personal data, and the result may be logged. */
  @Test
  void toStringShowsTheSubjectsHashAndNoFailureText() {
    var result =
        new ForgetResult(
            SUBJECT,
            true,
            List.of(
                new PurgeOutcome("customer-view", true, null),
                new PurgeOutcome("or\nders", false, "no row of ada@example.com")),
            false);

    assertThat(result.toString())
        .doesNotContain("ada@example.com")
        .isEqualTo(
            "ForgetResult[subject-hash="
                + SUBJECT.redacted()
                + ", keyDeleted=true, purgeOutcomes=["
                + "PurgeOutcome[purgerName=customer-view, succeeded=true], "
                + "PurgeOutcome[purgerName=orders, succeeded=false]], queryCacheEvicted=false]");
  }
}
