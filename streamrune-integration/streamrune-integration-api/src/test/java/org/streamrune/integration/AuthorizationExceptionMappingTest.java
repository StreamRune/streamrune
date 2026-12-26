package org.streamrune.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.DomainException;

class AuthorizationExceptionMappingTest {

  private static final AuthorizationException DENIAL = new AuthorizationException("no");

  @Test
  void unsetIsOn_andTrueAndFalseAreRead() {
    assertTrue(AuthorizationExceptionMapping.enabled(null));
    assertTrue(AuthorizationExceptionMapping.enabled("true"));
    assertFalse(AuthorizationExceptionMapping.enabled("false"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"off", "on", "yes", "0", "TRUE", " true ", "maybe", ""})
  void anyOtherSpellingIsRefused_namingThePropertyAndTheValue(String value) {
    var refused =
        assertThrows(
            IllegalArgumentException.class, () -> AuthorizationExceptionMapping.enabled(value));
    assertEquals(
        AuthorizationExceptionMapping.PROPERTY
            + "="
            + value
            + ": a switch is true or false, in lower case",
        refused.getMessage());
  }

  @Test
  void aDenialIsFoundItselfAndInsideTheWrappersOfAFuture() {
    assertSame(DENIAL, AuthorizationExceptionMapping.denialOf(DENIAL));
    assertSame(
        DENIAL, AuthorizationExceptionMapping.denialOf(new CompletionException("x", DENIAL)));
    assertSame(DENIAL, AuthorizationExceptionMapping.denialOf(new ExecutionException(DENIAL)));
    assertSame(
        DENIAL,
        AuthorizationExceptionMapping.denialOf(
            new CompletionException(new ExecutionException(DENIAL))));
  }

  @Test
  void anythingElseIsNoDenial() {
    assertNull(AuthorizationExceptionMapping.denialOf(null));
    assertNull(AuthorizationExceptionMapping.denialOf(new DomainException("rule")));
    assertNull(AuthorizationExceptionMapping.denialOf(new CompletionException("x", null)));
    // The application wrapped the denial in an exception of its own: that one is its answer.
    assertNull(AuthorizationExceptionMapping.denialOf(new IllegalStateException(DENIAL)));
  }

  @Test
  void aCycleOfWrappersEnds() {
    var inner =
        new CompletionException("inner", null) {
          private Throwable next;

          @Override
          public synchronized Throwable getCause() {
            return next;
          }
        };
    inner.next = new CompletionException(inner);
    assertNull(AuthorizationExceptionMapping.denialOf(inner));
  }
}
