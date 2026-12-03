package org.streamrune.core.gdpr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.types.SubjectId;

class SubjectExportTest {

  private static final SubjectId USER_1 = SubjectId.of("user-1");
  private static final Instant AT = Instant.parse("2026-04-16T10:00:00Z");

  private static SubjectExport export(Map<String, Object> sections) {
    return new SubjectExport(USER_1, AT, sections);
  }

  private static Object held(Object value) {
    return export(Map.of("profile", value)).sections().get("profile");
  }

  @Test
  void constructsWithSectionsCopy() {
    Map<String, Object> sections = new LinkedHashMap<>();
    sections.put("profile", Map.of("email", "x@y.z"));
    var export = export(sections);

    assertEquals(USER_1, export.subjectId());
    assertEquals(AT, export.requestedAt());
    assertEquals(Map.of("profile", Map.of("email", "x@y.z")), export.sections());

    // Mutating the source after construction must not affect the export.
    sections.put("orders", List.of());
    assertFalse(export.sections().containsKey("orders"));
  }

  @Test
  void sectionsKeepTheirOrder() {
    Map<String, Object> sections = new LinkedHashMap<>();
    for (String name : List.of("zeta", "alpha", "mid")) {
      sections.put(name, Map.of());
    }
    assertEquals(
        List.of("zeta", "alpha", "mid"), List.copyOf(export(sections).sections().keySet()));
  }

  @Test
  void theKeysInsideASectionKeepTheirOrder() {
    Map<String, Object> inner = new LinkedHashMap<>();
    for (String key : List.of("zeta", "alpha", "mid")) {
      inner.put(key, 1);
    }
    Map<?, ?> profile = (Map<?, ?>) held(inner);
    Map<?, ?> nested = (Map<?, ?>) ((List<?>) held(List.of(inner))).getFirst();

    assertEquals(List.of("zeta", "alpha", "mid"), List.copyOf(profile.keySet()));
    assertEquals(List.of("zeta", "alpha", "mid"), List.copyOf(nested.keySet()));
  }

  @Test
  void rejectsANullSectionName() {
    Map<String, Object> sections = new HashMap<>();
    sections.put(null, "text");

    assertThrows(NullPointerException.class, () -> export(sections));
    assertThrows(NullPointerException.class, () -> SubjectExport.sectionValue(null, "text"));
  }

  /** The message of a refusal reaches the audit row and the logs. */
  @Test
  void aRefusalNamesTheSectionWithoutItsControlCharacters() {
    for (Object refused : Arrays.asList(null, AT, Double.NaN, Map.of(1, "a"))) {
      var ex =
          assertThrows(
              IllegalArgumentException.class,
              () -> SubjectExport.sectionValue("or\nders", refused));
      assertTrue(ex.getMessage().contains("orders"), ex.getMessage());
      assertFalse(ex.getMessage().contains("\n"), ex.getMessage());
    }
  }

  @Test
  void sectionsMapIsImmutable() {
    var sections = export(Map.of("profile", Map.of())).sections();

    assertThrows(UnsupportedOperationException.class, () -> sections.put("orders", Map.of()));
  }

  @Test
  void nullSectionsBecomesEmptyMap() {
    var export = export(null);
    assertNotNull(export.sections());
    assertTrue(export.sections().isEmpty());
  }

  @Test
  void rejectsNullSubjectId() {
    assertThrows(NullPointerException.class, () -> new SubjectExport(null, AT, Map.of()));
  }

  @Test
  void blankSubjectIdIsRejectedBySubjectIdBeforeSubjectExportSeesIt() {
    // SubjectExport checks only for null: SubjectId's own constructor rejects a blank value, so a
    // blank subject id cannot be constructed, let alone passed in.
    assertThrows(IllegalArgumentException.class, () -> SubjectId.of("  "));
  }

  @Test
  void rejectsNullRequestedAt() {
    assertThrows(NullPointerException.class, () -> new SubjectExport(USER_1, null, Map.of()));
  }

  @Test
  void rejectsNullSectionValueWithClearMessage() {
    Map<String, Object> sections = new LinkedHashMap<>();
    sections.put("profile", null);

    var ex = assertThrows(IllegalArgumentException.class, () -> export(sections));
    assertTrue(
        ex.getMessage().contains("profile"),
        "exception message should identify offending key, was: " + ex.getMessage());
  }

  static List<Object> jsonScalars() {
    return List.of(
        "text",
        "",
        true,
        (byte) 1,
        (short) 2,
        3,
        9007199254740993L,
        1.5f,
        -2.5d,
        new BigInteger("123456789012345678901234567890"),
        new BigDecimal("19.90"));
  }

  @ParameterizedTest
  @MethodSource("jsonScalars")
  void holdsAJsonScalarAsItIs(Object scalar) {
    assertSame(scalar, held(scalar));
    assertEquals(List.of(scalar), held(List.of(scalar)));
  }

  @Test
  void keepsANullInsideASectionApartFromAMissingKey() {
    Map<String, Object> profile = new HashMap<>();
    profile.put("nickname", null);
    Map<?, ?> held = (Map<?, ?>) held(profile);

    assertTrue(held.containsKey("nickname"));
    assertNull(held.get("nickname"));
    assertNotEquals(held(Map.of()), held);
    assertEquals(Arrays.asList("a", null), held(Arrays.asList("a", null)));
  }

  @Test
  void copiesASectionDeeplyAndImmutably() {
    List<Object> lines = new ArrayList<>(List.of("Main 1"));
    Map<String, Object> address = new HashMap<>(Map.of("lines", lines));
    Map<String, Object> profile = new HashMap<>(Map.of("address", address));
    Map<?, ?> held = (Map<?, ?>) held(profile);

    lines.add("later");
    address.put("later", true);
    profile.put("later", true);

    assertEquals(Map.of("address", Map.of("lines", List.of("Main 1"))), held);
    @SuppressWarnings("unchecked")
    Map<String, Object> heldAddress = (Map<String, Object>) held.get("address");
    @SuppressWarnings("unchecked")
    List<Object> heldLines = (List<Object>) heldAddress.get("lines");
    assertThrows(UnsupportedOperationException.class, () -> heldAddress.put("x", 1));
    assertThrows(UnsupportedOperationException.class, () -> heldLines.add("x"));
  }

  @Test
  void holdsAnyCollectionAsAListInItsOrder() {
    assertEquals(List.of("b", "a"), held(new LinkedHashSet<>(List.of("b", "a"))));
  }

  @Test
  void equalDataMakesEqualExports() {
    assertEquals(
        export(Map.of("orders", List.of(Map.of("total", new BigDecimal("1.0"))))),
        export(Map.of("orders", new ArrayList<>(List.of(Map.of("total", new BigDecimal("1.0")))))));
  }

  record Line(String sku, BigDecimal price) {}

  record Order(String id, long points, Thread.State state, List<Line> lines, String note) {}

  /** What {@code SubjectDataCollector.collect} advises for a read model that is a record. */
  @Test
  void holdsARecordAMapperConvertedToAMap() {
    var order =
        new Order(
            "o-1", 7L, Thread.State.NEW, List.of(new Line("s-1", new BigDecimal("19.90"))), null);
    Object held = held(new ObjectMapper().convertValue(order, Map.class));

    Map<String, Object> expected = new HashMap<>();
    expected.put("id", "o-1");
    expected.put("points", 7L);
    expected.put("state", "NEW");
    expected.put("lines", List.of(Map.of("sku", "s-1", "price", new BigDecimal("19.90"))));
    expected.put("note", null);
    assertEquals(expected, held);
  }

  record Profile(String email) {}

  static List<Object> notJson() {
    return List.of(
        new ObjectMapper().createObjectNode().put("email", "secret@example.com"),
        new Profile("secret@example.com"),
        AT,
        UUID.randomUUID(),
        new AtomicLong(1),
        'c',
        new byte[] {1},
        new int[] {1},
        Thread.State.NEW,
        USER_1);
  }

  @ParameterizedTest
  @MethodSource("notJson")
  void refusesAValueThatIsNotJsonNamingItsTypeButNotItsContent(Object value) {
    for (Object section : List.of(value, List.of(value), Map.of("secret-key", value))) {
      var ex = assertThrows(IllegalArgumentException.class, () -> held(section));
      assertTrue(ex.getMessage().contains("profile"), ex.getMessage());
      assertTrue(ex.getMessage().contains(value.getClass().getName()), ex.getMessage());
      assertFalse(ex.getMessage().contains("secret"), ex.getMessage());
      assertFalse(ex.getMessage().contains("user-1"), ex.getMessage());
    }
  }

  @ParameterizedTest
  @ValueSource(doubles = {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY})
  void refusesANumberJsonCannotHold(double number) {
    assertThrows(IllegalArgumentException.class, () -> held(number));
    assertThrows(IllegalArgumentException.class, () -> held((float) number));
  }

  @Test
  void refusesAnObjectKeyThatIsNotAString() {
    Map<Object, Object> byNumber = Map.of(1, "a");
    Map<Object, Object> byNull = new HashMap<>();
    byNull.put(null, "a");

    var number = assertThrows(IllegalArgumentException.class, () -> held(byNumber));
    assertTrue(number.getMessage().contains("java.lang.Integer"), number.getMessage());
    var none = assertThrows(IllegalArgumentException.class, () -> held(byNull));
    assertTrue(none.getMessage().contains("null"), none.getMessage());
  }

  @Test
  void refusesASectionThatHoldsItself() {
    Map<String, Object> self = new HashMap<>();
    self.put("self", self);
    List<Object> list = new ArrayList<>();
    list.add(list);

    assertThrows(IllegalArgumentException.class, () -> held(self));
    var ex = assertThrows(IllegalArgumentException.class, () -> held(list));
    assertTrue(ex.getMessage().contains("profile"), ex.getMessage());
  }

  private static Object nested(int levels) {
    Object value = "leaf";
    for (int i = 0; i < levels; i++) {
      value = Collections.singletonList(value);
    }
    return value;
  }

  @Test
  void holdsASectionNestedUpToTheLimitAndRefusesADeeperOne() {
    Object deepest = nested(SubjectExport.MAX_DEPTH);
    assertEquals(deepest, held(deepest));

    Object deeper = nested(SubjectExport.MAX_DEPTH + 1);
    assertThrows(IllegalArgumentException.class, () -> held(deeper));
  }

  @Test
  void sectionValueOfNothingIsRefused() {
    assertThrows(IllegalArgumentException.class, () -> SubjectExport.sectionValue("profile", null));
  }

  /** A framework that fails to serialize the export may log it: the rendering carries no data. */
  @Test
  void toStringNamesTheSectionsButNotTheSubjectOrTheData() {
    Map<String, Object> sections = new LinkedHashMap<>();
    sections.put("profile", Map.of("email", "ada@example.com"));
    sections.put("or\nders", List.of("o-1"));
    String rendered = export(sections).toString();

    assertTrue(rendered.contains(USER_1.redacted()), rendered);
    assertTrue(rendered.contains("2026-04-16T10:00:00Z"), rendered);
    assertTrue(rendered.contains("profile"), rendered);
    assertFalse(rendered.contains("user-1"), rendered);
    assertFalse(rendered.contains("ada@example.com"), rendered);
    assertFalse(rendered.contains("o-1"), rendered);
    assertFalse(rendered.contains("\n"), rendered);
  }
}
