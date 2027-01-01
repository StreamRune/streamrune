package org.streamrune.postgres;

import java.util.List;

/**
 * Result of schema validation containing any discovered issues.
 *
 * @param issues the issues found
 */
public record SchemaValidationResult(List<SchemaIssue> issues) {

  /**
   * Returns true if no ERROR-severity issues were found.
   *
   * @return {@code true} if no issue has the ERROR severity
   */
  public boolean isValid() {
    return issues.stream().noneMatch(i -> i.severity() == SchemaIssue.Severity.ERROR);
  }
}
