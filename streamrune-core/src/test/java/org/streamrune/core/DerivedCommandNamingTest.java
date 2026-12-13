package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.invoke.MethodHandles;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DerivedCommandNaming.Origin;
import org.streamrune.core.DerivedCommandNaming.Source;
import org.streamrune.test.UnregisteredSealedTypes;

class DerivedCommandNamingTest {

  sealed interface OrderCommand extends Command {
    record Place(String id) implements OrderCommand {}

    sealed interface Admin extends OrderCommand {
      record Close(String id) implements Admin {}

      record Reopen(String id) implements Admin {}
    }

    /** Implemented by the application's plugins: not listed by the walk. */
    non-sealed interface Extension extends OrderCommand {}

    /** A concrete, non-final leaf: its subclasses are not listed. */
    non-sealed class Custom implements OrderCommand {}
  }

  record GiftWrap(String id) implements OrderCommand.Extension {}

  static final class SpecialCustom extends OrderCommand.Custom {}

  record Refund(String id) implements Command {}

  interface PluginCommand extends Command {}

  record Plugin(String id) implements PluginCommand {}

  static final class Orders {
    record Cancel(String id) implements Command {}
  }

  static final class Billing {
    record Cancel(String id) implements Command {}
  }

  sealed interface BillingCommand extends Command {
    record Cancel(String id) implements BillingCommand {}
  }

  private static CommandNames none() {
    return CommandNames.builder().build();
  }

  @Test
  void aSealedRootNamesEveryConcreteClassOfItsHierarchyByTheDefaultRule() {
    var derived = DerivedCommandNaming.derive(List.of(OrderCommand.class), none());

    var registry = derived.registry();
    assertEquals("Place", registry.commandTypeOf(OrderCommand.Place.class));
    assertEquals("Close", registry.commandTypeOf(OrderCommand.Admin.Close.class));
    assertEquals("Custom", registry.commandTypeOf(OrderCommand.Custom.class));
    assertEquals(
        new Origin(Source.DEFAULT_RULE, null),
        derived.originByClass().get(OrderCommand.Place.class));
    assertEquals(
        List.of(OrderCommand.Extension.class, OrderCommand.Custom.class), derived.unenumerable());
  }

  @Test
  void anImplementationOfANonSealedLeafOrASubclassOfANonFinalLeafHasNoNameUntilItIsNamed() {
    var derived = DerivedCommandNaming.derive(List.of(OrderCommand.class), none());
    assertThrows(
        UnregisteredCommandClassException.class,
        () -> derived.registry().commandTypeOf(GiftWrap.class));
    assertThrows(
        UnregisteredCommandClassException.class,
        () -> derived.registry().commandTypeOf(SpecialCustom.class));

    var named =
        DerivedCommandNaming.derive(
            List.of(OrderCommand.class),
            CommandNames.builder()
                .name("GiftWrap", GiftWrap.class)
                .name("SpecialCustom", SpecialCustom.class)
                .build());
    assertEquals("GiftWrap", named.registry().commandTypeOf(GiftWrap.class));
    assertEquals("SpecialCustom", named.registry().commandTypeOf(SpecialCustom.class));
    assertEquals(new Origin(Source.NAME, null), named.originByClass().get(GiftWrap.class));
  }

  @Test
  void aConcreteRootNamesItselfAndAnInterfaceRootNamesNothing() {
    var derived =
        DerivedCommandNaming.derive(
            List.of(Refund.class, PluginCommand.class),
            CommandNames.builder().name("plugin", Plugin.class).build());

    assertEquals("Refund", derived.registry().commandTypeOf(Refund.class));
    assertEquals("plugin", derived.registry().commandTypeOf(Plugin.class));
    assertEquals(List.of(PluginCommand.class), derived.unenumerable());
  }

  @Test
  void aNameTakesPrecedenceOverANamingFunctionWhichTakesPrecedenceOverTheDefaultRule() {
    var names =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .name("order.open", OrderCommand.Place.class)
            .alias("Place", OrderCommand.Place.class)
            .build();

    var derived = DerivedCommandNaming.derive(List.of(OrderCommand.class, Refund.class), names);

    var registry = derived.registry();
    assertEquals("order.open", registry.commandTypeOf(OrderCommand.Place.class));
    assertEquals("order.Close", registry.commandTypeOf(OrderCommand.Admin.Close.class));
    assertEquals("Refund", registry.commandTypeOf(Refund.class));
    assertEquals(Optional.of(OrderCommand.Place.class), registry.resolveCommandType("Place"));
    assertEquals(
        new Origin(Source.NAMING, OrderCommand.class),
        derived.originByClass().get(OrderCommand.Admin.Close.class));
    assertEquals(
        "naming(" + OrderCommand.class.getName() + ")",
        derived.originByClass().get(OrderCommand.Admin.Close.class).describe());
    assertEquals(
        "CommandNames.name", derived.originByClass().get(OrderCommand.Place.class).describe());
    assertEquals("default rule", derived.originByClass().get(Refund.class).describe());
  }

  @Test
  void aNamingFunctionOfANestedSealedLevelNamesItsLeavesOnly() {
    var names =
        CommandNames.builder()
            .naming(OrderCommand.Admin.class, leaf -> "admin." + leaf.getSimpleName())
            .build();

    var registry = DerivedCommandNaming.derive(List.of(OrderCommand.class), names).registry();

    assertEquals("admin.Close", registry.commandTypeOf(OrderCommand.Admin.Close.class));
    assertEquals("Place", registry.commandTypeOf(OrderCommand.Place.class));
  }

  @Test
  void aClassReachedThroughTwoRegistrationsIsNamedOnce() {
    var derived =
        DerivedCommandNaming.derive(
            List.of(OrderCommand.class, OrderCommand.Admin.class, OrderCommand.Place.class),
            none());

    assertEquals("Close", derived.registry().commandTypeOf(OrderCommand.Admin.Close.class));
    assertEquals(
        1,
        derived.registry().registeredTypes().stream()
            .filter(OrderCommand.Place.class::equals)
            .count());
  }

  @Test
  void aNamingFunctionAndTheDefaultRuleThatGiveOneClassTwoNamesAreRefusedNamingBothRoots() {
    var names =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .build();

    var refused =
        assertThrows(
            IllegalStateException.class,
            () ->
                DerivedCommandNaming.derive(
                    List.of(OrderCommand.class, OrderCommand.Admin.class), names));

    assertEquals(
        OrderCommand.Admin.Close.class.getName()
            + " is named 'order.Close' through the registration of "
            + OrderCommand.class.getName()
            + " (naming("
            + OrderCommand.class.getName()
            + ")) and 'Close' through the registration of "
            + OrderCommand.Admin.class.getName()
            + " (default rule): a class has one canonical name. Give it one with"
            + " CommandNames.name, or the same naming function to both roots",
        refused.getMessage());
  }

  @Test
  void twoDefaultNamesForTwoClassesAreRefusedSayingWhichClassTakesTheExplicitName() {
    var refused =
        assertThrows(
            IllegalStateException.class,
            () ->
                DerivedCommandNaming.derive(
                    List.of(Orders.Cancel.class, Billing.Cancel.class), none()));

    assertEquals(
        "Command name 'Cancel' is derived for both "
            + Orders.Cancel.class.getName()
            + " and "
            + Billing.Cancel.class.getName()
            + ". Give the explicit name to the class that has never been stored under 'Cancel'"
            + " (normally the one you are adding), e.g. CommandNames.name(\"BillingCancel\", "
            + Billing.Cancel.class.getCanonicalName()
            + ".class). Giving it to the other hands the stored inbox rows and dead-letter entries"
            + " named 'Cancel' to the newcomer, and no alias can take them back.",
        refused.getMessage());
  }

  @Test
  void aNamingFunctionNameThatEqualsADefaultNameOfAnotherClassIsACollision() {
    var names = CommandNames.builder().naming(BillingCommand.class, leaf -> "Cancel").build();

    var refused =
        assertThrows(
            IllegalStateException.class,
            () ->
                DerivedCommandNaming.derive(
                    List.of(Orders.Cancel.class, BillingCommand.class), names));

    assertTrue(
        refused.getMessage().startsWith("Command name 'Cancel' is derived for both"),
        refused.getMessage());
  }

  @Test
  void aCollisionIsResolvedByANameForTheNewcomer() {
    var registry =
        DerivedCommandNaming.derive(
                List.of(Orders.Cancel.class, Billing.Cancel.class),
                CommandNames.builder().name("BillingCancel", Billing.Cancel.class).build())
            .registry();

    assertEquals("Cancel", registry.commandTypeOf(Orders.Cancel.class));
    assertEquals("BillingCancel", registry.commandTypeOf(Billing.Cancel.class));
  }

  @Test
  void aNameThatEqualsTheDefaultNameOfAnotherClassIsADuplicate() {
    var refused =
        assertThrows(
            IllegalStateException.class,
            () ->
                DerivedCommandNaming.derive(
                    List.of(Orders.Cancel.class, Refund.class),
                    CommandNames.builder().name("Cancel", Refund.class).build()));

    assertTrue(
        refused.getMessage().startsWith("Duplicate command name: 'Cancel' is already registered"),
        refused.getMessage());
  }

  @Test
  void aNameForAClassNoRegistrationCoversIsRefusedAsStale() {
    var refused =
        assertThrows(
            IllegalStateException.class,
            () ->
                DerivedCommandNaming.derive(
                    List.of(OrderCommand.class),
                    CommandNames.builder().name("refund", Refund.class).build()));

    assertTrue(
        refused
            .getMessage()
            .startsWith(
                "CommandNames.name(\"refund\", "
                    + Refund.class.getCanonicalName()
                    + ".class) covers "
                    + Refund.class.getName()
                    + ", which no decider registration of this command bus routes"),
        refused.getMessage());
    assertTrue(
        refused
            .getMessage()
            .endsWith("Registered command roots: [" + OrderCommand.class.getName() + "]"),
        refused.getMessage());
  }

  @Test
  void anAliasOrANamingRootNoRegistrationCoversIsRefusedAsStale() {
    var alias =
        assertThrows(
            IllegalStateException.class,
            () ->
                DerivedCommandNaming.derive(
                    List.of(OrderCommand.class),
                    CommandNames.builder().alias("OldRefund", Refund.class).build()));
    assertTrue(
        alias.getMessage().startsWith("CommandNames.alias(\"OldRefund\""), alias.getMessage());

    var naming =
        assertThrows(
            IllegalStateException.class,
            () ->
                DerivedCommandNaming.derive(
                    List.of(OrderCommand.Admin.class),
                    CommandNames.builder()
                        .naming(OrderCommand.class, Class::getSimpleName)
                        .build()));
    assertTrue(naming.getMessage().startsWith("CommandNames.naming("), naming.getMessage());
  }

  @Test
  void anAliasOfAClassWithoutANameIsRefused() {
    assertThrows(
        IllegalStateException.class,
        () ->
            DerivedCommandNaming.derive(
                List.of(OrderCommand.class),
                CommandNames.builder().alias("Wrap", GiftWrap.class).build()));
  }

  @Test
  void aSealedRootWhosePermittedSubclassesCannotBeReadIsRefused() {
    Class<?> unreadable = UnregisteredSealedTypes.sealedInterface(MethodHandles.lookup());

    assertThrows(
        IllegalStateException.class,
        () -> DerivedCommandNaming.derive(List.of(unreadable), none()));
  }

  @Test
  void theCoverageCheckListsTheRoutedClassesAnExplicitRegistryDoesNotName() {
    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerCommand("Place", OrderCommand.Place.class)
            .build();

    var unnamed =
        DerivedCommandNaming.unnamedBy(registry, List.of(OrderCommand.class, Refund.class));

    assertEquals(
        List.of(
            OrderCommand.Admin.Close.class,
            OrderCommand.Admin.Reopen.class,
            OrderCommand.Custom.class,
            Refund.class),
        unnamed);
    assertEquals(
        "The command type registry "
            + SimpleCommandTypeRegistry.class.getName()
            + " names no command for "
            + Refund.class.getName()
            + ", which the command bus routes to a decider: every command a decider is registered"
            + " for is named by the registry the bus is built with. Register each with"
            + " registerCommand(\"<name>\", <class>), or its sealed root with registerSealed, or"
            + " build the bus without commandTypeRegistry(...) so that it derives the names from"
            + " its decider registrations",
        DerivedCommandNaming.coverageMessage(registry, List.of(Refund.class)));
  }

  @Test
  void theCoverageCheckCountsARegistryThatCannotNameAClassAsNotNamingIt() {
    CommandTypeRegistry cannotName =
        new CommandTypeRegistry() {
          @Override
          public String commandTypeOf(Class<?> commandClass) {
            throw new UnsupportedOperationException("read only");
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
            return List.of();
          }
        };

    assertEquals(
        List.of(Refund.class), DerivedCommandNaming.unnamedBy(cannotName, List.of(Refund.class)));
    assertFalse(
        DerivedCommandNaming.unnamedBy(cannotName, List.of(PluginCommand.class)).size() > 0);
    assertThrows(
        IllegalArgumentException.class,
        () -> DerivedCommandNaming.coverageMessage(cannotName, List.of()));
  }

  @Test
  void anOriginCarriesANamingRootForTheNamingSourceOnly() {
    assertThrows(IllegalArgumentException.class, () -> new Origin(Source.NAMING, null));
    assertThrows(IllegalArgumentException.class, () -> new Origin(Source.NAME, Refund.class));
  }
}
