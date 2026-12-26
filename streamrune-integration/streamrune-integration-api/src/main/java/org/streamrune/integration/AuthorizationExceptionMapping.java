package org.streamrune.integration;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.Internal;

/**
 * The HTTP answer the Spring, Quarkus and Micronaut integrations give to an {@link
 * AuthorizationException} that no handler of the application maps: status {@value #STATUS}, content
 * type {@value #CONTENT_TYPE} and the body {@value #BODY}, the same on the three.
 *
 * <p><b>The answer of last resort.</b> It takes the place of the web framework's own answer to an
 * unhandled exception, {@code 500}, and of nothing else. A handler of the application that matches
 * the exception answers in its place: one for {@link AuthorizationException}, one for a supertype
 * ({@code DomainException}, {@code RuntimeException}, {@code Exception}, {@code Throwable}) or one
 * local to the controller.
 *
 * <p><b>One fixed text.</b> The message of the exception can name the role or the permission the
 * caller lacks, so it is logged at {@code DEBUG} and never part of the response.
 *
 * <p>{@value #PROPERTY} switches the answer off; unset, it is on.
 *
 * @hidden
 */
@Internal
public final class AuthorizationExceptionMapping {

  /** The property that switches the answer on or off, {@value}. */
  public static final String PROPERTY = "streamrune.web.authorization-exception-mapping.enabled";

  /** The status of the answer, {@value} ({@code Forbidden}). */
  public static final int STATUS = 403;

  /** The content type of the answer, {@value}. */
  public static final String CONTENT_TYPE = "text/plain;charset=UTF-8";

  /** The body of the answer, {@value}: one text for every denial. */
  public static final String BODY = "Forbidden";

  /** The wrappers {@link #denialOf} opens before it gives up; real ones are one or two deep. */
  private static final int MAX_WRAPPERS = 16;

  private AuthorizationExceptionMapping() {}

  /**
   * Reads a configured value: {@code true} or {@code false}, in lower case.
   *
   * @param value the configured text; {@code null}, when the property is not set, means {@code
   *     true}
   * @return whether the integration answers an unhandled denial with {@value #STATUS}
   * @throws IllegalArgumentException for any other text, a blank one included; the message names
   *     the property and the value
   */
  public static boolean enabled(String value) {
    if (value == null) {
      return true;
    }
    if (!ConfigurationSpelling.isSwitch(value)) {
      throw new IllegalArgumentException(ConfigurationSpelling.notASwitch(PROPERTY, value));
    }
    return "true".equals(value);
  }

  /**
   * The denial a failure reports: the failure itself, or the cause of a {@link CompletionException}
   * or {@link ExecutionException}, which a future wraps around the exception its task threw. An
   * exception of the application that carries a denial as its cause is the application's own answer
   * and is not opened.
   *
   * @param failure the exception a request ended with; {@code null} is no denial
   * @return the denial, or {@code null} when the failure reports none
   */
  public static AuthorizationException denialOf(Throwable failure) {
    Throwable current = failure;
    for (int opened = 0; opened < MAX_WRAPPERS && isWrapper(current); opened++) {
      current = current.getCause();
    }
    return current instanceof AuthorizationException denial ? denial : null;
  }

  private static boolean isWrapper(Throwable failure) {
    return failure instanceof CompletionException || failure instanceof ExecutionException;
  }
}
