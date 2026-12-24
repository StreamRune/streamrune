package org.streamrune.integration;

import org.streamrune.core.Internal;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.types.LogSanitizer;

/**
 * The exception messages the three framework integrations raise when projection discovery rejects
 * an application's configuration, and the log lines on a projection's query-cache eviction, in one
 * place so the wording and the sanitizing cannot drift between Spring, Quarkus and Micronaut.
 *
 * <p>Every application-supplied value interpolated here (a projection name from its {@code
 * ProjectionConfig}, an {@code error-strategy} string from the configuration, a bean's class name)
 * is untrusted text, and a startup failure message is rendered by every log appender and
 * orchestrator event that quotes it. Names therefore pass through {@link
 * LogSanitizer#sanitizeForLog(String)}, and free configuration text and class names through {@link
 * LogSanitizer#sanitizeFreeText(String)}; the messages stay readable for any ordinary name.
 *
 * @hidden
 */
@Internal
public final class ProjectionDiscoveryMessages {

  /**
   * The INFO line for a projection registered with the query-cache eviction its {@code
   * ProjectionConfig.invalidatesQueryCache()} declares; its argument is the projection's name.
   */
  public static final String EVICTS_QUERY_CACHE_INFO =
      "Projection '{}' notifies the CacheInvalidator bean after each processed batch"
          + " (invalidatesQueryCache = true)";

  /**
   * The INFO line for a projection that declares {@code ProjectionConfig.invalidatesQueryCache()}
   * in an application without a {@code CacheInvalidator} bean; its argument is the projection's
   * name.
   */
  public static final String NO_CACHE_INVALIDATOR_INFO =
      "Projection '{}' declares invalidatesQueryCache = true and runs without eviction: there is no"
          + " CacheInvalidator bean. streamrune.query-cache.enabled=true provides one (on Quarkus"
          + " when it is set at build time)";

  private ProjectionDiscoveryMessages() {}

  /**
   * Message for two projections declaring the same {@code @ProjectionConfig.name}.
   *
   * @param name the duplicated name
   * @return the message
   */
  public static String duplicateName(String name) {
    return "Duplicate @ProjectionConfig.name: '" + LogSanitizer.sanitizeForLog(name) + "'";
  }

  /**
   * Message for a SCHEDULED projection that declares no cron expression.
   *
   * @param name the projection's name
   * @return the message
   */
  public static String cronRequired(String name) {
    return "@ProjectionConfig.cron is required for SCHEDULED mode (projection '"
        + LogSanitizer.sanitizeForLog(name)
        + "')";
  }

  /**
   * Message for an {@code error-strategy} property that is not a known strategy.
   *
   * @param value the configured text
   * @param name the projection's name
   * @return the message
   */
  public static String invalidErrorStrategy(String value, String name) {
    return "Invalid error-strategy '"
        + LogSanitizer.sanitizeFreeText(value)
        + "' for projection '"
        + LogSanitizer.sanitizeForLog(name)
        + "'";
  }

  /**
   * Message for a projection bean that needs, directly or through the beans it injects, the bean
   * the integration builds from the projections of its mode: an {@code INLINE} projection that
   * needs the command bus, which carries the inline projections. The container cannot build either
   * first, so the projection could never run; the start is refused instead.
   *
   * @param name the projection's {@code @ProjectionConfig.name}
   * @param mode the projection's mode
   * @param dependency the integration's bean the projection needs, as the application injects it
   *     (e.g. {@code CommandBus}); framework text
   * @param remedy how an application of this integration resolves {@code dependency} when the
   *     projection uses it instead of when the container builds it; framework text
   * @return the message
   */
  public static String dependsOnWhatRunsIt(
      String name, ProjectionConfig.Mode mode, String dependency, String remedy) {
    return "Projection '"
        + LogSanitizer.sanitizeForLog(name)
        + "' ("
        + mode
        + ") needs "
        + dependency
        + ", directly or through a bean it injects, and "
        + dependency
        + " is built from the "
        + mode
        + " projections: neither can be built first, so the projection would never run. Resolve "
        + dependency
        + " when the projection uses it, not when it is built: "
        + remedy
        + ".";
  }

  /**
   * Message for an {@code INLINE} projection that declares {@code
   * ProjectionConfig.invalidatesQueryCache()} in an application whose {@code CacheInvalidator} bean
   * needs, directly or through the beans it injects, the command bus: the bus carries the inline
   * projection, which is registered with the invalidator, so the container can build neither first.
   *
   * @param name the projection's {@code @ProjectionConfig.name}
   * @param remedy how an application of this integration resolves the command bus when a bean uses
   *     it instead of when the container builds that bean; framework text
   * @return the message
   */
  public static String cacheInvalidatorNeedsTheCommandBus(String name, String remedy) {
    return "Projection '"
        + LogSanitizer.sanitizeForLog(name)
        + "' (INLINE) declares invalidatesQueryCache = true, and the CacheInvalidator bean needs"
        + " CommandBus, directly or through a bean it injects (the QueryAuthorizer of the query"
        + " cache, for example). CommandBus is built from the INLINE projections: neither can be"
        + " built first. In the bean that needs it, resolve CommandBus when the bean uses it, not"
        + " when it is built: "
        + remedy
        + ".";
  }

  /**
   * Message for a projection bean whose declared type does not show its {@code @ProjectionConfig}
   * and that needs, directly or through the beans it injects, the command bus: to find the {@code
   * INLINE} projections the bus carries, the integration creates such a bean while the bus is
   * built, so neither can be built first.
   *
   * @param beanType the bean's declared type
   * @param declaredBy the class that declares the bean: its producer's or factory's class, or the
   *     bean class itself
   * @param remedy how an application of this integration resolves the command bus when the
   *     projection uses it instead of when the container builds it; framework text
   * @return the message
   */
  public static String undeclaredProjectionNeedsTheCommandBus(
      String beanType, String declaredBy, String remedy) {
    return "The projection bean of type '"
        + LogSanitizer.sanitizeFreeText(beanType)
        + "' declared by '"
        + LogSanitizer.sanitizeFreeText(declaredBy)
        + "' needs CommandBus, directly or through a bean it injects, and its type does not show"
        + " its @ProjectionConfig: the integration creates the bean while it builds the command"
        + " bus, to read whether it is an INLINE projection, and neither can be built first."
        + " Declare the bean with its projection class as its type, or resolve CommandBus when the"
        + " projection uses it, not when it is built: "
        + remedy
        + ".";
  }
}
