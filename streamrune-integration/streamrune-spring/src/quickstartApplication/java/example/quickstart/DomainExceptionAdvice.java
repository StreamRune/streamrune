package example.quickstart;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.streamrune.core.DomainException;

/** The exception handler of {@code docs/QUICKSTART.md}, section 8. */
@RestControllerAdvice
public class DomainExceptionAdvice {

  /**
   * Answers a command the decider rejected with {@code 409 Conflict}.
   *
   * @param exception the rejection
   * @return the response
   */
  @ExceptionHandler(DomainException.class)
  public ResponseEntity<String> conflict(DomainException exception) {
    return ResponseEntity.status(HttpStatus.CONFLICT).body(exception.getMessage());
  }
}
