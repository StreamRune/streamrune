package org.streamrune.integration;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandNames;
import org.streamrune.core.CommandTypeRegistry;
import org.streamrune.core.SimpleCommandTypeRegistry;

class CommandNamesWiringTest {

  record Place() {}

  record Cancel() {}

  private static final CommandTypeRegistry DEFAULT =
      SimpleCommandTypeRegistry.builder()
          .registerCommand(Place.class)
          .registerCommand(Cancel.class)
          .build();

  private static final CommandNames NAMES =
      CommandNames.builder().name("order.Place", Place.class).build();

  private static final CommandTypeRegistry EXPLICIT =
      SimpleCommandTypeRegistry.builder()
          .registerCommand("order.Place", Place.class)
          .registerCommand(Cancel.class)
          .build();

  private static CommandNamesWiring.Bus derived() {
    return new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), DEFAULT);
  }

  private static CommandNamesWiring.Bus withNames(CommandNames names) {
    return new CommandNamesWiring.Bus(Optional.of(names), Optional.empty(), EXPLICIT);
  }

  private static CommandNamesWiring.Bus withRegistry(CommandTypeRegistry registry) {
    return new CommandNamesWiring.Bus(Optional.empty(), Optional.of(registry), registry);
  }

  private static String refusal(Runnable check) {
    return assertThrows(IllegalStateException.class, check::run).getMessage();
  }

  @Test
  void anApplicationWithoutBeansAndBusesThatAgreeIsAccepted() {
    assertDoesNotThrow(() -> CommandNamesWiring.check(List.of(), List.of(), List.of()));
    assertDoesNotThrow(
        () -> CommandNamesWiring.check(List.of(derived(), derived()), List.of(), List.of()));
    assertDoesNotThrow(
        () -> CommandNamesWiring.check(List.of(withNames(NAMES)), List.of(NAMES), List.of()));
    assertDoesNotThrow(
        () ->
            CommandNamesWiring.check(
                List.of(withRegistry(EXPLICIT)), List.of(), List.of(EXPLICIT)));
  }

  @Test
  void aRegistryBeanWithoutACommandBusIsAccepted() {
    assertDoesNotThrow(() -> CommandNamesWiring.check(List.of(), List.of(), List.of(EXPLICIT)));
  }

  @Test
  void twoBeansOfOneKindAreRefused() {
    CommandNames other = CommandNames.builder().build();
    assertEquals(
        CommandNamesWiring.twoCommandNames(2),
        refusal(() -> CommandNamesWiring.check(List.of(), List.of(NAMES, other), List.of())));
    assertEquals(
        CommandNamesWiring.twoCommandTypeRegistries(2),
        refusal(() -> CommandNamesWiring.check(List.of(), List.of(), List.of(EXPLICIT, DEFAULT))));
    assertTrue(CommandNamesWiring.twoCommandNames(3).startsWith("3 CommandNames beans"));
  }

  @Test
  void aCommandNamesBeanBesideARegistryBeanIsRefused() {
    assertEquals(
        CommandNamesWiring.bothDeclared(),
        refusal(
            () ->
                CommandNamesWiring.check(
                    List.of(withNames(NAMES)), List.of(NAMES), List.of(EXPLICIT))));
  }

  @Test
  void aBeanABusWasNotBuiltWithIsRefused() {
    assertEquals(
        CommandNamesWiring.ignoredCommandNames(1, 1),
        refusal(() -> CommandNamesWiring.check(List.of(derived()), List.of(NAMES), List.of())));
    assertEquals(
        CommandNamesWiring.ignoredCommandNames(1, 2),
        refusal(
            () ->
                CommandNamesWiring.check(
                    List.of(withNames(NAMES), derived()), List.of(NAMES), List.of())));
    assertEquals(
        CommandNamesWiring.ignoredCommandTypeRegistry(2, 2),
        refusal(
            () ->
                CommandNamesWiring.check(
                    List.of(derived(), derived()), List.of(), List.of(EXPLICIT))));
  }

  @Test
  void aBusBuiltWithAnotherInstanceOfEqualNamesIgnoresTheBean() {
    CommandNames equal = CommandNames.builder().name("order.Place", Place.class).build();
    assertEquals(
        CommandNamesWiring.ignoredCommandNames(1, 1),
        refusal(
            () -> CommandNamesWiring.check(List.of(withNames(equal)), List.of(NAMES), List.of())));
  }

  @Test
  void theMessagesSayHowManyBusesIgnoreTheBean() {
    assertTrue(
        CommandNamesWiring.ignoredCommandNames(1, 1)
            .startsWith(
                "A CommandNames bean is declared, and the VirtualThreadCommandBus bean was not"
                    + " built with it"));
    assertTrue(
        CommandNamesWiring.ignoredCommandNames(1, 2)
            .contains("1 of the 2 VirtualThreadCommandBus beans was not built"));
    assertTrue(
        CommandNamesWiring.ignoredCommandTypeRegistry(2, 3)
            .contains("2 of the 3 VirtualThreadCommandBus beans were not built"));
  }

  @Test
  void twoBusesThatNameOneClassDifferentlyAreRefused() {
    String message =
        refusal(
            () ->
                CommandNamesWiring.check(
                    List.of(
                        new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), DEFAULT),
                        new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), EXPLICIT)),
                    List.of(),
                    List.of()));
    assertEquals(CommandNamesWiring.busesDisagree(Place.class, "Place", "order.Place"), message);
    assertTrue(message.contains(Place.class.getName()), message);
  }

  @Test
  void busesThatShareNoClassAreNotCompared() {
    CommandTypeRegistry placeOnly =
        SimpleCommandTypeRegistry.builder().registerCommand("order.Place", Place.class).build();
    CommandTypeRegistry cancelOnly =
        SimpleCommandTypeRegistry.builder().registerCommand("billing.Cancel", Cancel.class).build();
    assertDoesNotThrow(
        () ->
            CommandNamesWiring.requireAlike(
                List.of(
                    new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), placeOnly),
                    new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), cancelOnly))));
  }

  @Test
  void aBusViewRefusesNull() {
    assertThrows(
        NullPointerException.class,
        () -> new CommandNamesWiring.Bus(null, Optional.empty(), DEFAULT));
    assertThrows(
        NullPointerException.class,
        () -> new CommandNamesWiring.Bus(Optional.empty(), null, DEFAULT));
    assertThrows(
        NullPointerException.class,
        () -> new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), null));
  }
}
