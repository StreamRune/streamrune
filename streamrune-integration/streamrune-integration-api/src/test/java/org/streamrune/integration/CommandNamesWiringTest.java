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
  void aBusBuiltWithAnotherInstanceOfTheBeanSaysTheBeanIsNotASingleton() {
    CommandNames equal = CommandNames.builder().name("order.Place", Place.class).build();
    assertEquals(
        CommandNamesWiring.notASingleton("CommandNames"),
        refusal(
            () -> CommandNamesWiring.check(List.of(withNames(equal)), List.of(NAMES), List.of())));
    CommandTypeRegistry equalRegistry =
        SimpleCommandTypeRegistry.builder()
            .registerCommand("order.Place", Place.class)
            .registerCommand(Cancel.class)
            .build();
    assertEquals(
        CommandNamesWiring.notASingleton("CommandTypeRegistry"),
        refusal(
            () ->
                CommandNamesWiring.check(
                    List.of(withRegistry(equalRegistry)), List.of(), List.of(EXPLICIT))));
  }

  @Test
  void aBusBuiltWithOtherNamesThanTheBeanIgnoresTheBean() {
    CommandNames other = CommandNames.builder().name("order.PlaceOrder", Place.class).build();
    assertEquals(
        CommandNamesWiring.ignoredCommandNames(1, 1),
        refusal(
            () -> CommandNamesWiring.check(List.of(withNames(other)), List.of(NAMES), List.of())));
    assertEquals(
        CommandNamesWiring.ignoredCommandTypeRegistry(1, 1),
        refusal(
            () ->
                CommandNamesWiring.check(
                    List.of(withRegistry(DEFAULT)), List.of(), List.of(EXPLICIT))));
    CommandTypeRegistry throwing =
        new CommandTypeRegistry() {
          @Override
          public String commandTypeOf(Class<?> commandClass) {
            throw new UnsupportedOperationException("no names");
          }

          @Override
          public Optional<Class<?>> resolveCommandType(String commandType) {
            return Optional.empty();
          }

          @Override
          public boolean answersTo(Class<?> commandClass, String storedCommandType) {
            return false;
          }

          @Override
          public java.util.Collection<Class<?>> registeredTypes() {
            return EXPLICIT.registeredTypes();
          }
        };
    assertEquals(
        CommandNamesWiring.ignoredCommandTypeRegistry(1, 1),
        refusal(
            () ->
                CommandNamesWiring.requireEveryBusBuiltWith(
                    List.of(withRegistry(throwing)), List.of(), List.of(EXPLICIT))));
  }

  @Test
  void aCommandNamesBeanWithoutACommandBusIsRefused() {
    assertEquals(
        CommandNamesWiring.unusedCommandNames(),
        refusal(() -> CommandNamesWiring.check(List.of(), List.of(NAMES), List.of())));
  }

  @Test
  void twoBusesThatGiveOneNameToTwoClassesAreRefusedInEitherOrder() {
    CommandTypeRegistry placeAsCancel =
        SimpleCommandTypeRegistry.builder().registerCommand("Cancel", Place.class).build();
    CommandTypeRegistry cancel =
        SimpleCommandTypeRegistry.builder().registerCommand(Cancel.class).build();
    var one = new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), placeAsCancel);
    var other = new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), cancel);
    assertEquals(
        CommandNamesWiring.busesCollide("Cancel", Place.class, Cancel.class),
        refusal(() -> CommandNamesWiring.check(List.of(one, other), List.of(), List.of())));
    assertEquals(
        CommandNamesWiring.busesCollide("Cancel", Cancel.class, Place.class),
        refusal(() -> CommandNamesWiring.check(List.of(other, one), List.of(), List.of())));
  }

  @Test
  void aNameOneBusWritesThatTheOtherReadsAsAnAliasOfAnotherClassIsRefused() {
    CommandTypeRegistry writesCancel =
        SimpleCommandTypeRegistry.builder().registerCommand(Cancel.class).build();
    CommandTypeRegistry readsCancelAsPlace =
        SimpleCommandTypeRegistry.builder()
            .registerCommand(Place.class)
            .registerCommandAlias("Cancel", Place.class)
            .build();
    assertEquals(
        CommandNamesWiring.busesCollide("Cancel", Cancel.class, Place.class),
        refusal(
            () ->
                CommandNamesWiring.requireOneClassPerName(
                    List.of(
                        new CommandNamesWiring.Bus(
                            Optional.empty(), Optional.empty(), writesCancel),
                        new CommandNamesWiring.Bus(
                            Optional.empty(), Optional.empty(), readsCancelAsPlace)))));
  }

  @Test
  void anAliasTwoBusesKeepForTwoClassesIsRefused() {
    CommandTypeRegistry placeReadingOld =
        SimpleCommandTypeRegistry.builder()
            .registerCommand(Place.class)
            .registerCommandAlias("Old", Place.class)
            .build();
    CommandTypeRegistry cancelReadingOld =
        SimpleCommandTypeRegistry.builder()
            .registerCommand(Cancel.class)
            .registerCommandAlias("Old", Cancel.class)
            .build();
    var one =
        new CommandNamesWiring.Bus(
            Optional.of(CommandNames.builder().alias("Old", Place.class).build()),
            Optional.empty(),
            placeReadingOld);
    var other =
        new CommandNamesWiring.Bus(
            Optional.of(CommandNames.builder().alias("Old", Cancel.class).build()),
            Optional.empty(),
            cancelReadingOld);
    assertEquals(
        CommandNamesWiring.busesCollide("Old", Place.class, Cancel.class),
        refusal(() -> CommandNamesWiring.requireOneClassPerName(List.of(one, other))));
    // Explicit registries list no aliases: the same aliases on them are not compared.
    assertDoesNotThrow(
        () ->
            CommandNamesWiring.requireOneClassPerName(
                List.of(
                    new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), placeReadingOld),
                    new CommandNamesWiring.Bus(
                        Optional.empty(), Optional.empty(), cancelReadingOld))));
  }

  @Test
  void theReplayRegistryIsTheRegistryBeanElseTheOneBussElseRefused() {
    Class<?> decorator = Object.class;
    assertEquals(
        EXPLICIT,
        CommandNamesWiring.replayRegistry(decorator, List.of(DEFAULT, DEFAULT), List.of(EXPLICIT)));
    assertEquals(
        DEFAULT, CommandNamesWiring.replayRegistry(decorator, List.of(DEFAULT), List.of()));
    assertEquals(
        CommandNamesWiring.replayRegistryAmbiguous(decorator, 2),
        refusal(
            () ->
                CommandNamesWiring.replayRegistry(
                    decorator, List.of(DEFAULT, EXPLICIT), List.of())));
    assertEquals(
        CommandNamesWiring.noReplayRegistry(decorator),
        refusal(() -> CommandNamesWiring.replayRegistry(decorator, List.of(), List.of())));
    assertTrue(CommandNamesWiring.noReplayRegistry(decorator).contains("java.lang.Object"));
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
  void busesThatShareNoClassAndNoNameAreAccepted() {
    CommandTypeRegistry placeOnly =
        SimpleCommandTypeRegistry.builder().registerCommand("order.Place", Place.class).build();
    CommandTypeRegistry cancelOnly =
        SimpleCommandTypeRegistry.builder().registerCommand("billing.Cancel", Cancel.class).build();
    assertDoesNotThrow(
        () ->
            CommandNamesWiring.check(
                List.of(
                    new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), placeOnly),
                    new CommandNamesWiring.Bus(Optional.empty(), Optional.empty(), cancelOnly)),
                List.of(),
                List.of()));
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
