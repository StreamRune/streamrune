package example.quickstart;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * The Spring Boot application of {@code docs/QUICKSTART.md}, section 8, as a consumer builds it:
 * {@code streamrune-spring}, {@code spring-boot-starter-web} and {@code spring-boot-starter-jdbc},
 * nothing else. {@link QuickstartApplicationTest} starts it and places an order.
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
