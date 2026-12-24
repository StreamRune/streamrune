package org.streamrune.integration;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.junit.jupiter.api.Test;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.DomainException;

class AuthorizationExceptionMappingTest {

  private static final AuthorizationException DENIAL = new AuthorizationException("no");

  @Test
  void unsetAndBlankSwitchTheAnswerOn() {
    assertTrue(AuthorizationExceptionMapping.enabled(null));
    assertTrue(AuthorizationExceptionMapping.enabled(" "));
  }

  @Test
  void everyRelaxedSpellingIsRead() {
    assertTrue(AuthorizationExceptionMapping.enabled(" On "));
    assertFalse(AuthorizationExceptionMapping.enabled("false"));
    assertFalse(AuthorizationExceptionMapping.enabled("OFF"));
  }

  @Test
  void anUnknownSpellingIsRefusedNamingThePropertyAndTheValue() {
    var refused =
        assertThrows(
            IllegalArgumentException.class, () -> AuthorizationExceptionMapping.enabled("maybe"));
    assertTrue(refused.getMessage().contains(AuthorizationExceptionMapping.PROPERTY));
    assertTrue(refused.getMessage().contains("maybe"));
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
