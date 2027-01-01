package org.streamrune.postgres;

/**
 * A single schema validation issue.
 *
 * @param severity how serious the issue is
 * @param table the table the issue concerns
 * @param message a description of the issue
 */
public record SchemaIssue(Severity severity, String table, String message) {

  /** How serious an issue is. */
  public enum Severity {
    /** The schema still passes validation. */
    WARNING,
    /** The schema fails validation. */
    ERROR
  }
}
