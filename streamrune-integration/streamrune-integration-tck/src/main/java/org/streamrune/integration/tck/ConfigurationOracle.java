package org.streamrune.integration.tck;

import java.lang.reflect.AnnotatedElement;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.RecordComponent;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Flattens an integration's configuration properties into the keys it binds and their defaults:
 * {@code Map<key, default>}, the default rendered by {@link DefaultRendering}. The doc-lint tests
 * of the three integrations compare the guides, the module READMEs and the configuration metadata
 * with this map, so the map has to be read from the properties exactly as the framework binds them:
 * each test builds its instance the way its framework does (Spring's {@code Binder} on an empty
 * source, SmallRye Config with no source, a started Micronaut context) and hands it here, so a
 * default set by a compact constructor or by an annotation on a nested type is the value the
 * framework produces, not a reading of annotations.
 *
 * <p>A record is walked through its components, an interface (a SmallRye {@code @ConfigMapping})
 * through its abstract methods without parameters. A component or method whose type is a record, or
 * an interface outside {@code java.*}, is a group: its own components become keys under its key.
 * Everything else is a key of its own. Where the key of a component comes from is the framework's
 * rule, given as a {@link KeyNaming}.
 */
public final class ConfigurationOracle {

  /** How a component or a method of a properties type becomes a key. */
  @FunctionalInterface
  public interface KeyNaming {

    /**
     * The full key of {@code element}, a record component or an interface method named {@code
     * javaName}, inside the group whose key is {@code parentKey}.
     *
     * @param parentKey the key of the group the element is in
     * @param element the record component or the interface method
     * @param javaName the Java name of the element
     * @return the full key of the element
     */
    String key(String parentKey, AnnotatedElement element, String javaName);

    /** {@code parentKey}, a dot, and {@code javaName} in {@link #kebab kebab case}. */
    KeyNaming KEBAB = (parentKey, element, javaName) -> parentKey + "." + kebab(javaName);
  }

  /**
   * A key an integration reads outside its properties types: the property of a bean condition, an
   * injected property, or a lookup in code. {@code impliedDefault} is the default the reading
   * implies (a condition that matches a missing property implies {@code true}), or {@code null}
   * when it implies none; {@code where} names the reading for a failure message.
   *
   * @param key the full key that is read
   * @param impliedDefault the default the reading implies, or {@code null} when it implies none
   * @param where the reading, for a failure message
   */
  public record ReadElsewhere(String key, String impliedDefault, String where) {}

  /**
   * The keys of the properties types and the keys read elsewhere, as one map, and every
   * disagreement between two readings of one key.
   *
   * @param keys the keys and their defaults
   * @param conflicts the disagreements, one message each
   */
  public record Merged(Map<String, String> keys, List<String> conflicts) {}

  private ConfigurationOracle() {}

  /**
   * Adds the keys read outside the properties types to {@code bound}, the keys of the properties
   * types. A key both bind and read keeps the bound default, and a reading that implies another
   * default is a conflict; a key only read takes the default its readings imply ({@link
   * DefaultRendering#NONE} when none does), and two readings that imply different defaults are a
   * conflict.
   *
   * @param bound the keys of the properties types and their defaults
   * @param reads the keys read outside the properties types
   * @return the merged keys and the conflicts
   */
  public static Merged merge(Map<String, String> bound, List<ReadElsewhere> reads) {
    Map<String, String> keys = new TreeMap<>(bound);
    Map<String, String> impliedBy = new TreeMap<>();
    List<String> conflicts = new ArrayList<>();
    for (ReadElsewhere read : reads) {
      String implied = read.impliedDefault();
      if (bound.containsKey(read.key())) {
        if (implied != null && !implied.equals(bound.get(read.key()))) {
          conflicts.add(
              read.where()
                  + ": "
                  + read.key()
                  + " defaults to '"
                  + implied
                  + "' there and to '"
                  + bound.get(read.key())
                  + "' in the properties");
        }
        continue;
      }
      String known = keys.get(read.key());
      if (known == null || (DefaultRendering.NONE.equals(known) && implied != null)) {
        keys.put(read.key(), implied == null ? DefaultRendering.NONE : implied);
        if (implied != null) {
          impliedBy.put(read.key(), read.where());
        }
      } else if (implied != null && !implied.equals(known)) {
        conflicts.add(
            read.where()
                + ": "
                + read.key()
                + " defaults to '"
                + implied
                + "' there and to '"
                + known
                + "' in "
                + impliedBy.get(read.key()));
      }
    }
    return new Merged(keys, conflicts);
  }

  /**
   * The keys and defaults of a record tree, named in {@link KeyNaming#KEBAB kebab case}.
   *
   * @param instance the record to walk
   * @param prefix the key of the record itself
   * @return the keys and their default values, sorted by key
   */
  public static Map<String, String> ofRecord(Object instance, String prefix) {
    return ofRecord(instance, prefix, KeyNaming.KEBAB);
  }

  /**
   * The keys and defaults of a record tree, named by {@code naming}.
   *
   * @param instance the record to walk
   * @param prefix the key of the record itself
   * @param naming how a component becomes a key
   * @return the keys and their default values, sorted by key
   * @throws IllegalArgumentException if the instance is not a record
   */
  public static Map<String, String> ofRecord(Object instance, String prefix, KeyNaming naming) {
    if (!instance.getClass().isRecord()) {
      throw new IllegalArgumentException(instance.getClass().getName() + " is not a record");
    }
    Map<String, String> keys = new TreeMap<>();
    walk(instance, instance.getClass(), prefix, naming, keys);
    return keys;
  }

  /**
   * The keys and defaults of {@code mapping}, an instance of the {@code @ConfigMapping} interface
   * {@code type} built by SmallRye Config, named by {@code naming}.
   *
   * @param mapping the instance built by SmallRye Config
   * @param type the interface the instance implements
   * @param prefix the key of the mapping itself
   * @param naming how a method becomes a key
   * @return the keys and their default values, sorted by key
   */
  public static Map<String, String> ofConfigMapping(
      Object mapping, Class<?> type, String prefix, KeyNaming naming) {
    if (!type.isInterface() || !type.isInstance(mapping)) {
      throw new IllegalArgumentException(
          "expected an instance of the interface " + type.getName() + ", got " + mapping);
    }
    Map<String, String> keys = new TreeMap<>();
    walk(mapping, type, prefix, naming, keys);
    return keys;
  }

  /**
   * Spring's canonical dashed form of a Java name, which is also SmallRye's kebab case: a dash
   * before every upper-case letter that starts a word, everything in lower case ({@code
   * snapshotEveryNEvents} becomes {@code snapshot-every-n-events}).
   *
   * @param javaName the Java name, such as {@code snapshotEveryNEvents}
   * @return the name in kebab case
   */
  public static String kebab(String javaName) {
    return javaName
        .replaceAll("([a-z0-9])([A-Z])", "$1-$2")
        .replaceAll("([A-Z])([A-Z][a-z])", "$1-$2")
        .toLowerCase(Locale.ROOT);
  }

  private static void walk(
      Object group, Class<?> type, String key, KeyNaming naming, Map<String, String> keys) {
    if (type.isRecord()) {
      for (RecordComponent component : type.getRecordComponents()) {
        Object value = group == null ? null : read(component.getAccessor(), group);
        visit(
            value,
            component.getType(),
            component.getGenericType(),
            naming.key(key, component, component.getName()),
            naming,
            keys);
      }
    } else {
      Method[] methods =
          Arrays.stream(type.getMethods())
              .filter(m -> Modifier.isAbstract(m.getModifiers()) && m.getParameterCount() == 0)
              .sorted(Comparator.comparing(Method::getName))
              .toArray(Method[]::new);
      for (Method method : methods) {
        Object value = group == null ? null : read(method, group);
        visit(
            value,
            method.getReturnType(),
            method.getGenericReturnType(),
            naming.key(key, method, method.getName()),
            naming,
            keys);
      }
    }
  }

  private static void visit(
      Object value,
      Class<?> type,
      Type genericType,
      String key,
      KeyNaming naming,
      Map<String, String> keys) {
    Class<?> groupType = groupType(type, genericType);
    if (groupType != null) {
      Object group = value instanceof Optional<?> optional ? optional.orElse(null) : value;
      walk(group, groupType, key, naming, keys);
      return;
    }
    String previous = keys.put(key, DefaultRendering.render(value));
    if (previous != null) {
      throw new IllegalStateException("two properties bind the key " + key);
    }
  }

  /**
   * The group type a component or method of {@code type} opens, or {@code null} for a key: a
   * record, an interface outside {@code java.*}, or such a type inside an {@link Optional}.
   */
  private static Class<?> groupType(Class<?> type, Type genericType) {
    if (type == Optional.class
        && genericType instanceof ParameterizedType parameterized
        && parameterized.getActualTypeArguments()[0] instanceof Class<?> element) {
      return groupType(element, element);
    }
    boolean group = type.isRecord() || (type.isInterface() && !type.getName().startsWith("java."));
    return group ? type : null;
  }

  private static Object read(Method accessor, Object target) {
    try {
      accessor.setAccessible(true);
      return accessor.invoke(target);
    } catch (IllegalAccessException e) {
      throw new IllegalStateException("cannot read " + accessor, e);
    } catch (InvocationTargetException e) {
      throw new IllegalStateException("reading " + accessor + " failed", e.getCause());
    }
  }
}
