package org.streamrune.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.streamrune.core.ProjectionConfig;

class ProjectionDiscoveryMessagesTest {

  private static final String FORGED = "orders\n2026-10-04 WARN forged\r\u0085\u202e";

  @Test
  void ordinaryNamesKeepTheMessagesReadable() {
    assertEquals(
        "Duplicate @ProjectionConfig.name: 'orders'",
        ProjectionDiscoveryMessages.duplicateName("orders"));
    assertEquals(
        "@ProjectionConfig.cron is required for SCHEDULED mode (projection 'orders')",
        ProjectionDiscoveryMessages.cronRequired("orders"));
    assertEquals(
        "Invalid error-strategy 'shrug' for projection 'orders'",
        ProjectionDiscoveryMessages.invalidErrorStrategy("shrug", "orders"));
    assertEquals(
        "Projection 'orders' (INLINE) needs CommandBus, directly or through a bean it injects, and"
            + " CommandBus is built from the INLINE projections: neither can be built first, so"
            + " the projection would never run. Resolve CommandBus when the projection uses it,"
            + " not when it is built: inject Provider<CommandBus>.",
        ProjectionDiscoveryMessages.dependsOnWhatRunsIt(
            "orders", ProjectionConfig.Mode.INLINE, "CommandBus", "inject Provider<CommandBus>"));
    assertEquals(
        "The projection bean of type 'org.streamrune.core.projection.Projection' declared by"
            + " 'com.example.ProjectionBeans' needs CommandBus, directly or through a bean it"
            + " injects, and its type does not show its @ProjectionConfig: the integration creates"
            + " the bean while it builds the command bus, to read whether it is an INLINE"
            + " projection, and neither can be built first. Declare the bean with its projection"
            + " class as its type, or resolve CommandBus when the projection uses it, not when it"
            + " is built: inject Provider<CommandBus>.",
        ProjectionDiscoveryMessages.undeclaredProjectionNeedsTheCommandBus(
            "org.streamrune.core.projection.Projection",
            "com.example.ProjectionBeans",
            "inject Provider<CommandBus>"));
  }

  @Test
  void aForgedNameIsSanitizedInEveryMessage() {
    assertClean(ProjectionDiscoveryMessages.duplicateName(FORGED));
    assertClean(ProjectionDiscoveryMessages.cronRequired(FORGED));
    assertClean(ProjectionDiscoveryMessages.invalidErrorStrategy("ok", FORGED));
    assertClean(
        ProjectionDiscoveryMessages.dependsOnWhatRunsIt(
            FORGED, ProjectionConfig.Mode.INLINE, "CommandBus", "inject Provider<CommandBus>"));
    assertClean(
        ProjectionDiscoveryMessages.undeclaredProjectionNeedsTheCommandBus(FORGED, FORGED, "x"));
    assertClean(ProjectionDiscoveryMessages.cacheInvalidatorNeedsTheCommandBus(FORGED, "x"));
  }

  @Test
  void theInvalidatorRefusalNamesTheProjectionTheBusAndTheRemedy() {
    String message =
        ProjectionDiscoveryMessages.cacheInvalidatorNeedsTheCommandBus(
            "orders", "inject Provider<CommandBus>");

    assertTrue(message.startsWith("Projection 'orders' (INLINE)"), message);
    assertTrue(message.contains("the CacheInvalidator bean needs CommandBus"), message);
    assertTrue(message.endsWith("inject Provider<CommandBus>."), message);
  }

  @Test
  void aForgedStrategyValueIsSanitizedAsFreeText() {
    String message = ProjectionDiscoveryMessages.invalidErrorStrategy("halt\nforged", "p");

    assertClean(message);
    assertEquals("Invalid error-strategy 'halt forged' for projection 'p'", message);
  }

  @Test
  void aLongClassNameIsKeptWhole() {
    String type = "com.example." + "a".repeat(100) + ".OrdersProjection";

    assertTrue(
        ProjectionDiscoveryMessages.undeclaredProjectionNeedsTheCommandBus(type, type, "x")
            .contains(type));
  }

  private static void assertClean(String message) {
    assertFalse(message.chars().anyMatch(Character::isISOControl), message);
    assertFalse(message.contains("\u202e"), message);
  }
}
