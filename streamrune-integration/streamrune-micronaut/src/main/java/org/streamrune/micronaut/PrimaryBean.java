package org.streamrune.micronaut;

import io.micronaut.context.BeanContext;
import io.micronaut.context.exceptions.NonUniqueBeanException;
import java.util.List;
import java.util.function.Function;

/**
 * The one bean of a type of which an application can declare several. An injected {@link List}
 * holds every bean, whether or not one is {@code Primary}, so the container is asked which of
 * several it chooses.
 */
final class PrimaryBean {

  private PrimaryBean() {}

  /**
   * The bean the container chooses among {@code beans}.
   *
   * @param beans every bean of the type
   * @param context the container, or {@code null} for none: several beans are then refused
   * @param type the bean type
   * @param several the message when there are several and none is chosen, from their number
   * @param <T> the bean type
   * @return the one bean, the {@code Primary} one of several, or {@code null} for none
   * @throws IllegalStateException with {@code several} when the container cannot choose
   */
  static <T> T of(
      List<T> beans, BeanContext context, Class<T> type, Function<Integer, String> several) {
    if (beans.size() <= 1) {
      return beans.isEmpty() ? null : beans.getFirst();
    }
    if (context != null) {
      try {
        return context.getBean(type);
      } catch (NonUniqueBeanException e) {
        throw new IllegalStateException(several.apply(beans.size()), e);
      }
    }
    throw new IllegalStateException(several.apply(beans.size()));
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
