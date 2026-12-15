package example.quickstart;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * The Spring Boot application of {@code docs/QUICKSTART.md}, section 8, as a consumer builds it:
 * {@code streamrune-spring}, {@code spring-boot-starter-web}, {@code spring-boot-starter-jdbc} and
 * {@code spring-boot-starter-actuator}, nothing else. {@link QuickstartApplicationTest} starts it,
 * places an order and reads it back.
 */
@SpringBootApplication
public class QuickstartApplication {

  /**
   * Starts the application.
   *
   * @param args the command-line arguments
   */
  public static void main(String[] args) {
    SpringApplication.run(QuickstartApplication.class, args);
  }
}
