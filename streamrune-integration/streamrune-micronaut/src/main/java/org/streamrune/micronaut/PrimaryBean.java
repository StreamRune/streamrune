package org.streamrune.micronaut;

import io.micronaut.context.BeanContext;
import io.micronaut.inject.BeanDefinition;
import java.util.List;
import java.util.function.Function;

/**
 * The one bean of a type of which an application can declare several. An injected {@link List}
 * holds every bean, whether or not one is {@code Primary}, so the bean definitions are asked which
 * of several is. {@code BeanContext.getBean} is not: without a primary bean it also chooses by
 * order and by the type a factory method declares, which says nothing about what the application
 * wants.
 */
final class PrimaryBean {

  private PrimaryBean() {}

  /**
   * The bean the application marks among {@code beans}.
   *
   * @param beans every bean of the type
   * @param context the container, or {@code null} for none: several beans are then refused
   * @param type the bean type
   * @param several the message when there are several and not exactly one is {@code Primary}, from
   *     their number
   * @param <T> the bean type
   * @return the one bean, the {@code Primary} one of several, or {@code null} for none
   * @throws IllegalStateException with {@code several} when there is no single {@code Primary} one
   */
  static <T> T of(
      List<T> beans, BeanContext context, Class<T> type, Function<Integer, String> several) {
    if (beans.size() <= 1) {
      return beans.isEmpty() ? null : beans.getFirst();
    }
    List<BeanDefinition<T>> primary =
        context == null
            ? List.of()
            : context.getBeanDefinitions(type).stream().filter(BeanDefinition::isPrimary).toList();
    if (primary.size() != 1) {
      throw new IllegalStateException(several.apply(beans.size()));
    }
    return context.getBean(primary.getFirst());
  }

  /**
   * The crypto engine among {@code engines}, as {@link #of}.
   *
   * @param purpose what an engine that is not chosen would leave as plaintext, a clause that starts
   *     with a comma
   */
  static org.streamrune.core.crypto.CryptoEngine cryptoEngine(
      List<org.streamrune.core.crypto.CryptoEngine> engines, BeanContext context, String purpose) {
    return of(
        engines,
        context,
        org.streamrune.core.crypto.CryptoEngine.class,
        count ->
            "Multiple CryptoEngine beans found ("
                + count
                + ") and none is @Primary; register exactly one or mark one @Primary"
                + purpose
                + ". Found: "
                + engines);
  }
}
