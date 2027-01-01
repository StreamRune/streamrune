package org.streamrune.core;

import java.lang.annotation.Annotation;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

/**
 * Static lookup for {@link RequireRole} and {@link RequirePermission} on command types.
 *
 * <p>Annotations are searched on the command class itself, then on its interfaces, then on its
 * superclass, breadth-first through the whole hierarchy. The nearest declaration wins, so an
 * annotation on the command class overrides one on the sealed command interface it implements. Two
 * different declarations at the same distance have no nearest one: {@link #conflictingDeclarations}
 * finds them, and the command bus refuses such a command at start. This supports the documented
 * pattern of annotating a sealed command interface once instead of every command record:
 *
 * <pre>{@code
 * @RequireRole("ADMIN")
 * sealed interface AdminCommand permits DeleteOrderCommand, RefundOrderCommand {}
 *
 * record DeleteOrderCommand(String orderId) implements AdminCommand {}
 * }</pre>
 *
 * @hidden
 */
@Internal
public final class AuthorizationAnnotations {

  private AuthorizationAnnotations() {}

  /**
   * Returns the {@link RequireRole} annotation nearest to the given type in its class hierarchy, or
   * {@code null} if neither the type nor any of its interfaces or superclasses declares one.
   *
   * @param commandType the command class to inspect, never {@code null}
   * @return the nearest {@link RequireRole}, or {@code null} if none is declared
   */
  public static RequireRole findRequireRole(Class<?> commandType) {
    return find(commandType, RequireRole.class);
  }

  /**
   * Returns the {@link RequirePermission} annotation nearest to the given type in its class
   * hierarchy, or {@code null} if neither the type nor any of its interfaces or superclasses
   * declares one.
   *
   * @param commandType the command class to inspect, never {@code null}
   * @return the nearest {@link RequirePermission}, or {@code null} if none is declared
   */
  public static RequirePermission findRequirePermission(Class<?> commandType) {
    return find(commandType, RequirePermission.class);
  }

  /**
   * Returns {@code true} if the given type carries {@link RequireRole} or {@link RequirePermission}
   * anywhere in its class hierarchy (the type itself, its interfaces, or its superclasses).
   *
   * @param commandType the command class to inspect, never {@code null}
   * @return {@code true} if an authorization annotation applies to the type
   */
  public static boolean requiresAuthorization(Class<?> commandType) {
    return findRequireRole(commandType) != null || findRequirePermission(commandType) != null;
  }

  /**
   * Returns the types that declare the nearest {@link RequireRole}, or the nearest {@link
   * RequirePermission}, of the given type when several do at the same distance with different
   * values; empty when the nearest declaration is unambiguous. The order of the values does not
   * matter: the caller needs one of them.
   *
   * @param commandType the command class to inspect, never {@code null}
   * @return the types that declare the conflicting values, or an empty list if there is no conflict
   */
  public static List<Class<?>> conflictingDeclarations(Class<?> commandType) {
    List<Class<?>> roles =
        conflicts(
            commandType,
            RequireRole.class,
            annotation -> new HashSet<>(Arrays.asList(annotation.value())));
    return roles.isEmpty()
        ? conflicts(
            commandType,
            RequirePermission.class,
            annotation -> new HashSet<>(Arrays.asList(annotation.value())))
        : roles;
  }

  private static <A extends Annotation> List<Class<?>> conflicts(
      Class<?> type, Class<A> annotationType, Function<A, Set<String>> values) {
    if (type == null) {
      throw new IllegalArgumentException("commandType is required");
    }
    Set<Class<?>> visited = new HashSet<>();
    Set<Class<?>> level = new LinkedHashSet<>(Set.of(type));
    while (!level.isEmpty()) {
      List<Class<?>> declaring = new ArrayList<>();
      Set<Set<String>> declared = new HashSet<>();
      Set<Class<?>> next = new LinkedHashSet<>();
      for (Class<?> current : level) {
        if (current == Object.class || !visited.add(current)) {
          continue;
        }
        A annotation = current.getDeclaredAnnotation(annotationType);
        if (annotation != null) {
          declaring.add(current);
          declared.add(values.apply(annotation));
        }
        Collections.addAll(next, current.getInterfaces());
        if (current.getSuperclass() != null) {
          next.add(current.getSuperclass());
        }
      }
      if (!declaring.isEmpty()) {
        return declared.size() > 1 ? List.copyOf(declaring) : List.of();
      }
      level = next;
    }
    return List.of();
  }

  private static <A extends Annotation> A find(Class<?> type, Class<A> annotationType) {
    if (type == null) {
      throw new IllegalArgumentException("commandType is required");
    }
    Deque<Class<?>> queue = new ArrayDeque<>();
    Set<Class<?>> visited = new HashSet<>();
    queue.add(type);
    while (!queue.isEmpty()) {
      Class<?> current = queue.poll();
      if (current == Object.class || !visited.add(current)) {
        continue;
      }
      A annotation = current.getDeclaredAnnotation(annotationType);
      if (annotation != null) {
        return annotation;
      }
      Collections.addAll(queue, current.getInterfaces());
      Class<?> superclass = current.getSuperclass();
      if (superclass != null) {
        queue.add(superclass);
      }
    }
    return null;
  }
}
