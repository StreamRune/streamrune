package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.micronaut.context.ApplicationContext;
import io.micronaut.context.annotation.Factory;
import io.micronaut.context.annotation.Primary;
import io.micronaut.context.annotation.Requires;
import jakarta.inject.Named;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Which of several beans of a type the integration takes, on a running container. */
class PrimaryBeanTest {

  private static final String PRIMARY = "primary-bean-test.primary";
  private static final String SECOND = "primary-bean-test.second";

  record Part(String name) {}

  @Factory
  static class Parts {

    @Singleton
    @Named("first")
    @Requires(property = SECOND)
    Part first() {
      return new Part("first");
    }

    @Singleton
    @Named("second")
    @Requires(property = SECOND, value = "true")
    Part second() {
      return new Part("second");
    }

    @Singleton
    @Primary
    @Requires(property = PRIMARY, value = "true")
    Part primary() {
      return new Part("primary");
    }
  }

  @Test
  void thePrimaryOneOfSeveralIsTaken() {
    try (var context = ApplicationContext.run(Map.of(SECOND, "true", PRIMARY, "true"))) {
      List<Part> parts = List.copyOf(context.getBeansOfType(Part.class));
      assertEquals(3, parts.size());
      assertEquals("primary", take(parts, context).name());
    }
  }

  @Test
  void severalWithoutAPrimaryOneAreRefused() {
    try (var context = ApplicationContext.run(Map.of(SECOND, "true"))) {
      List<Part> parts = List.copyOf(context.getBeansOfType(Part.class));
      var refusal = assertThrows(IllegalStateException.class, () -> take(parts, context));
      assertEquals("several: 2", refusal.getMessage());
    }
  }

  @Test
  void withoutAContainerSeveralAreRefusedAndOneIsTaken() {
    var part = new Part("only");
    assertSame(part, take(List.of(part), null));
    assertNull(take(List.of(), null));
    assertThrows(IllegalStateException.class, () -> take(List.of(part, new Part("b")), null));
  }

  private static Part take(List<Part> parts, ApplicationContext context) {
    return PrimaryBean.of(parts, context, Part.class, count -> "several: " + count);
  }
}
