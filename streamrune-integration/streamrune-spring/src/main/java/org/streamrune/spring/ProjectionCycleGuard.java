package org.streamrune.spring;

import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.BeanCurrentlyInCreationException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.EnvironmentAware;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.core.env.Environment;
import org.streamrune.core.ProjectionConfig;
import org.streamrune.core.projection.Projection;
import org.streamrune.integration.ProjectionDiscoveryMessages;
import org.streamrune.integration.RelaxedBoolean;

/**
 * Collects the projection beans {@link ProjectionAutoConfig} discovers, and refuses the start when
 * one of them cannot be built before the bean that registers it.
 *
 * <p>The auto-configuration builds the command bus's inline interceptor and the two runners from
 * the projection beans. A projection bean whose creation needs the bean being built cannot be
 * created then: an {@code INLINE} projection that injects the {@code CommandBus}, directly or
 * through another bean, is either in creation when the bus is built, or needs the bus while the bus
 * is in creation. {@code getBeansOfType} leaves such a bean out without an error, so the
 * registration would miss it and the projection would never run, while the application starts.
 *
 * <p>{@link #collect} creates each projection bean itself. When the container refuses one because a
 * bean it needs is in creation, the start is refused there if the bean's definition shows an
 * enabled {@code @ProjectionConfig} of a mode being discovered; a bean whose definition shows
 * another mode, which its own runner registers later, or a disabled one, is left out. A bean whose
 * definition does not show its configuration (a {@code @Bean} method whose return type is {@code
 * Projection}, a {@code FactoryBean}) is remembered, and refused when the container finishes
 * creating it, if it is an enabled projection of such a mode. The refusal carries the container's
 * failure, which shows the beans between the projection and the bean being built, as suppressed. A
 * {@code @Bean} method whose return type shows an enabled configuration of a discovered mode, that
 * needs the bean being built, and that returns {@code null}, is refused too: the container cannot
 * tell before it runs.
 */
final class ProjectionCycleGuard implements BeanPostProcessor, EnvironmentAware {

  private final Map<String, Remembered> remembered = new ConcurrentHashMap<>();
  private Environment environment;

  /**
   * A projection bean left out of one or more discoveries: for each mode they collected, why the
   * container refused it then.
   */
  private record Remembered(Map<ProjectionConfig.Mode, BeanCreationException> causes) {}

  @Override
  public void setEnvironment(Environment environment) {
    this.environment = environment;
  }

  /**
   * The projection beans of the context, by bean name, in definition order, as {@code
   * getBeansOfType(Projection.class)} returns them, refusing the start for a projection of {@code
   * modes} that cannot be created now.
   *
   * @param ctx the context the discovery runs in
   * @param modes the modes the discovery collects
   * @return the projection beans the container could create
   * @throws IllegalStateException when a projection bean that needs the bean being built has a
   *     definition that shows an enabled projection of one of {@code modes}
   */
  Map<String, Projection> collect(ApplicationContext ctx, Set<ProjectionConfig.Mode> modes) {
    ConfigurableListableBeanFactory factory =
        ((ConfigurableApplicationContext) ctx).getBeanFactory();
    var beans = new LinkedHashMap<String, Projection>();
    for (String name : ctx.getBeanNamesForType(Projection.class)) {
      Object bean;
      try {
        bean = ctx.getBean(name);
      } catch (BeanCreationException e) {
        if (!needsABeanInCreation(e, factory)) {
          throw e;
        }
        leftOut(ctx, name, modes, e);
        continue;
      }
      // A @Bean method that returned null leaves a NullBean, which is no Projection.
      if (bean instanceof Projection projection) {
        beans.put(name, projection);
      }
    }
    return beans;
  }

  /** Whether the container refused a bean because a bean it needs is in creation. */
  static boolean needsABeanInCreation(
      BeanCreationException e, ConfigurableListableBeanFactory factory) {
    if (!(e.getMostSpecificCause() instanceof BeanCurrentlyInCreationException inCreation)) {
      return false;
    }
    String beanName = inCreation.getBeanName();
    return beanName != null && factory.isCurrentlyInCreation(beanName);
  }

  private void leftOut(
      ApplicationContext ctx,
      String name,
      Set<ProjectionConfig.Mode> modes,
      BeanCreationException cause) {
    // Read from the definition's type: no FactoryBean is initialized to read it.
    ProjectionConfig declared = ctx.findAnnotationOnBean(name, ProjectionConfig.class, false);
    if (declared == null) {
      // Several discoveries can leave one bean out: it is remembered for each of their modes,
      // with the failure of the discovery of that mode.
      var causes =
          new EnumMap<ProjectionConfig.Mode, BeanCreationException>(ProjectionConfig.Mode.class);
      modes.forEach(mode -> causes.put(mode, cause));
      remembered.merge(
          name,
          new Remembered(causes),
          (earlier, later) -> {
            var merged = new EnumMap<>(later.causes());
            merged.putAll(earlier.causes());
            return new Remembered(merged);
          });
    } else if (modes.contains(declared.mode()) && enabled(environment, declared.name())) {
      throw refusal(declared, cause);
    }
  }

  @Override
  public Object postProcessAfterInitialization(Object bean, String beanName) {
    Remembered left = remembered.get(beanName);
    if (left == null || !(bean instanceof Projection)) {
      return bean;
    }
    ProjectionConfig config =
        AnnotationUtils.findAnnotation(bean.getClass(), ProjectionConfig.class);
    if (config != null
        && left.causes().containsKey(config.mode())
        && enabled(environment, config.name())) {
      throw refusal(config, left.causes().get(config.mode()));
    }
    return bean;
  }

  /**
   * Whether {@code streamrune.projections.<name>.enabled} leaves a projection enabled: absent or
   * blank, it is; otherwise as {@link RelaxedBoolean} reads it.
   *
   * @param env the configuration
   * @param name the projection's name
   * @return whether the projection is enabled
   */
  static boolean enabled(Environment env, String name) {
    return RelaxedBoolean.parse(
        ProjectionProperties.text(env, "streamrune.projections." + name + ".enabled"), true);
  }

  /**
   * The refusal, the root of the start's failure, with the container's failure suppressed on it: as
   * its cause, Spring Boot's analysis of a circular reference would replace the refusal's message
   * in what the start prints.
   */
  private static IllegalStateException refusal(
      ProjectionConfig config, BeanCreationException containerFailure) {
    var refusal = new IllegalStateException(message(config));
    refusal.addSuppressed(containerFailure);
    return refusal;
  }

  private static String message(ProjectionConfig config) {
    return config.mode() == ProjectionConfig.Mode.INLINE
        ? ProjectionDiscoveryMessages.dependsOnWhatRunsIt(
            config.name(),
            config.mode(),
            "CommandBus",
            "inject ObjectProvider<CommandBus> or a @Lazy CommandBus")
        : ProjectionDiscoveryMessages.dependsOnWhatRunsIt(
            config.name(),
            config.mode(),
            "a projection runner",
            "inject ObjectProvider<MultiProjectionRunner> or"
                + " ObjectProvider<ScheduledProjectionRunner>, for the runner it uses");
  }
}
