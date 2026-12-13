package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.invoke.MethodHandles;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.test.UnregisteredSealedTypes;

class CommandNamesTest {

  sealed interface OrderCommand
      permits OrderCommand.Place, OrderCommand.Fulfilment, OrderCommand.Extension {
    record Place(String orderId) implements OrderCommand {}

    sealed interface Fulfilment extends OrderCommand permits Ship, Deliver {}

    record Ship(String orderId) implements Fulfilment {}

    record Deliver(String orderId) implements Fulfilment {}

    non-sealed interface Extension extends OrderCommand {}
  }

  record CustomOrderCommand(String orderId) implements OrderCommand.Extension {}

  sealed interface OrdersCancel permits OrdersCancel.Cancel {
    record Cancel(String id) implements OrdersCancel {}
  }

  sealed interface BillingCancel permits BillingCancel.Cancel {
    record Cancel(String id) implements BillingCancel {}
  }

  record PlainCommand(String id) {}

  static sealed class Charge permits Charge.Partial {
    static final class Partial extends Charge {}
  }

  record OtherCommand(String id) {}

  abstract static class AbstractCommand {}

  interface CommandInterface {}

  @Test
  void anEmptySetNamesNothing() {
    var names = CommandNames.builder().build();
    assertEquals(Map.of(), names.names());
    assertEquals(Set.of(), names.namingRoots());
    assertEquals(Optional.empty(), names.namingRootOf(PlainCommand.class));
    assertEquals(Map.of(), names.aliases());
    assertEquals(Optional.empty(), names.nameOf(PlainCommand.class));
  }

  @Test
  void keepsWhatItWasGivenInOrder() {
    Function<Class<?>, String> naming = leaf -> "order." + leaf.getSimpleName();
    var names =
        CommandNames.builder()
            .name("Plain", PlainCommand.class)
            .name("Other", OtherCommand.class)
            .naming(OrderCommand.class, naming)
            .alias("FormerPlain", PlainCommand.class)
            .build();
    assertEquals(
        List.of(PlainCommand.class, OtherCommand.class), List.copyOf(names.names().keySet()));
    assertEquals("Plain", names.names().get(PlainCommand.class));
    assertEquals(List.of(OrderCommand.class), List.copyOf(names.namingRoots()));
    assertEquals(Map.of("FormerPlain", PlainCommand.class), names.aliases());
    assertThrows(
        UnsupportedOperationException.class, () -> names.names().put(CommandInterface.class, "X"));
  }

  // ── precedence ────────────────────────────────────────────────────────────

  @Test
  void aNameIsTheNameOfItsClass() {
    var names = CommandNames.builder().name("Plain", PlainCommand.class).build();
    assertEquals(Optional.of("Plain"), names.nameOf(PlainCommand.class));
    assertEquals(Optional.empty(), names.nameOf(OtherCommand.class));
  }

  @Test
  void aNamingFunctionNamesEveryLeafOfTwoSealedLevels() {
    var names =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .build();
    assertEquals(Optional.of("order.Place"), names.nameOf(OrderCommand.Place.class));
    assertEquals(Optional.of("order.Ship"), names.nameOf(OrderCommand.Ship.class));
    assertEquals(Optional.of("order.Deliver"), names.nameOf(OrderCommand.Deliver.class));
  }

  @Test
  void aNameTakesPrecedenceOverTheNamingFunctionOfItsRoot() {
    var names =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .name("ShipOrder", OrderCommand.Ship.class)
            .build();
    assertEquals(Optional.of("ShipOrder"), names.nameOf(OrderCommand.Ship.class));
    assertEquals(Optional.of("order.Place"), names.nameOf(OrderCommand.Place.class));
  }

  @Test
  void aNamingFunctionIsNotAskedForALeafThatHasAName() {
    var names =
        CommandNames.builder()
            .name("PlaceOrder", OrderCommand.Place.class)
            .naming(
                OrderCommand.class,
                leaf -> leaf == OrderCommand.Place.class ? null : "order." + leaf.getSimpleName())
            .build();
    assertEquals(Optional.of("PlaceOrder"), names.nameOf(OrderCommand.Place.class));
  }

  @Test
  void aNamingFunctionDoesNotNameTheImplementationsOfANonSealedLeaf() {
    var names =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .name("order.Custom", CustomOrderCommand.class)
            .build();
    assertEquals(Optional.empty(), names.nameOf(OrderCommand.Extension.class));
    assertEquals(Optional.of("order.Custom"), names.nameOf(CustomOrderCommand.class));
  }

  @Test
  void namingRootOfSaysWhichRootsFunctionGaveAName() {
    var names =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .name("ShipOrder", OrderCommand.Ship.class)
            .build();
    assertEquals(Optional.of(OrderCommand.class), names.namingRootOf(OrderCommand.Place.class));
    assertEquals(Optional.empty(), names.namingRootOf(OrderCommand.Ship.class));
    assertEquals(Optional.empty(), names.namingRootOf(PlainCommand.class));
    assertThrows(NullPointerException.class, () -> names.namingRootOf(null));
  }

  @Test
  void aConcreteSealedClassCanBeNamedAndIsNamedByTheNamingOfItsRoot() {
    var named = CommandNames.builder().name("FullCharge", Charge.class).build();
    assertEquals(Optional.of("FullCharge"), named.nameOf(Charge.class));
    var derived =
        CommandNames.builder()
            .naming(Charge.class, leaf -> "charge." + leaf.getSimpleName())
            .build();
    assertEquals(Optional.of("charge.Charge"), derived.nameOf(Charge.class));
    assertEquals(Optional.of("charge.Partial"), derived.nameOf(Charge.Partial.class));
  }

  @Test
  void theSuggestedFixOfACollisionWorks() {
    var e =
        assertThrows(
            IllegalStateException.class,
            () ->
                CommandNames.builder()
                    .naming(OrdersCancel.class, leaf -> "Cancel")
                    .naming(BillingCancel.class, leaf -> "Cancel")
                    .build());
    var fix =
        "CommandNames.name(\"BillingCancelCancel\", "
            + BillingCancel.Cancel.class.getCanonicalName()
            + ".class)";
    assertTrue(e.getMessage().contains(fix), e.getMessage());
    var names =
        CommandNames.builder()
            .naming(OrdersCancel.class, leaf -> "Cancel")
            .naming(BillingCancel.class, leaf -> "Cancel")
            .name("BillingCancelCancel", BillingCancel.Cancel.class)
            .build();
    assertEquals(Optional.of("BillingCancelCancel"), names.nameOf(BillingCancel.Cancel.class));
  }

  // ── duplicates ────────────────────────────────────────────────────────────

  @Test
  void aClassHasOneName() {
    var builder = CommandNames.builder().name("Plain", PlainCommand.class);
    var e =
        assertThrows(
            IllegalStateException.class, () -> builder.name("PlainCommand", PlainCommand.class));
    assertTrue(e.getMessage().contains("alias"), e.getMessage());
  }

  @Test
  void aNameIsGivenOnce() {
    var builder = CommandNames.builder().name("Plain", PlainCommand.class);
    var e =
        assertThrows(IllegalStateException.class, () -> builder.name("Plain", OtherCommand.class));
    assertTrue(e.getMessage().contains(PlainCommand.class.getName()), e.getMessage());
    assertTrue(e.getMessage().contains(OtherCommand.class.getName()), e.getMessage());
    assertThrows(IllegalStateException.class, () -> builder.alias("Plain", OtherCommand.class));
  }

  @Test
  void anAliasMayNotEqualTheNameOfItsClass() {
    var builder = CommandNames.builder().name("Plain", PlainCommand.class);
    var e =
        assertThrows(IllegalStateException.class, () -> builder.alias("Plain", PlainCommand.class));
    assertTrue(e.getMessage().contains("canonical name"), e.getMessage());
  }

  @Test
  void anAliasMayNotEqualTheNameANamingFunctionGivesItsClass() {
    var builder =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .alias("order.Place", OrderCommand.Place.class);
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(e.getMessage().contains("canonical name"), e.getMessage());
  }

  @Test
  void anAliasMayNotEqualTheNameANamingFunctionGivesAnotherClass() {
    var builder =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .alias("order.Place", PlainCommand.class);
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(e.getMessage().startsWith("Duplicate command name: 'order.Place'"), e.getMessage());
  }

  @Test
  void aNameMayNotEqualTheNameANamingFunctionGivesAnotherClass() {
    var builder =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .name("order.Ship", PlainCommand.class);
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(e.getMessage().startsWith("Duplicate command name: 'order.Ship'"), e.getMessage());
    assertTrue(e.getMessage().contains(OrderCommand.Ship.class.getName()), e.getMessage());
    assertTrue(e.getMessage().contains(PlainCommand.class.getName()), e.getMessage());
  }

  @Test
  void aRootGetsOneNamingFunction() {
    var builder = CommandNames.builder().naming(OrderCommand.class, Class::getSimpleName);
    var e =
        assertThrows(
            IllegalStateException.class,
            () -> builder.naming(OrderCommand.class, Class::getSimpleName));
    assertTrue(e.getMessage().contains(OrderCommand.class.getName()), e.getMessage());
  }

  // ── colliding and blank naming functions ──────────────────────────────────

  @Test
  void twoNamingFunctionsThatGiveTwoClassesOneNameCollide() {
    var builder =
        CommandNames.builder()
            .naming(OrdersCancel.class, leaf -> "Cancel")
            .naming(BillingCancel.class, leaf -> "Cancel");
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertEquals(
        "Command name 'Cancel' is derived for both "
            + OrdersCancel.Cancel.class.getName()
            + " and "
            + BillingCancel.Cancel.class.getName()
            + ". Give the explicit name to the class that has never been stored under 'Cancel'"
            + " (normally the one you are adding), e.g. CommandNames.name(\"BillingCancelCancel\", "
            + BillingCancel.Cancel.class.getCanonicalName()
            + ".class). Giving it to the other hands the stored inbox rows and dead-letter entries"
            + " named 'Cancel' to the newcomer, and no alias can take them back.",
        e.getMessage());
  }

  @Test
  void aNamingFunctionThatGivesTwoOfItsLeavesOneNameCollides() {
    var builder = CommandNames.builder().naming(OrderCommand.class, leaf -> "order");
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(
        e.getMessage().startsWith("Command name 'order' is derived for both"), e.getMessage());
  }

  @Test
  void aCollisionIsResolvedByANameForOneOfTheTwoClasses() {
    var names =
        CommandNames.builder()
            .naming(OrdersCancel.class, leaf -> "Cancel")
            .naming(BillingCancel.class, leaf -> "Cancel")
            .name("BillingCancel", BillingCancel.Cancel.class)
            .build();
    assertEquals(Optional.of("Cancel"), names.nameOf(OrdersCancel.Cancel.class));
    assertEquals(Optional.of("BillingCancel"), names.nameOf(BillingCancel.Cancel.class));
  }

  @Test
  void twoNamingFunctionsThatGiveOneClassTwoNamesAreRefusedNamingBothRoots() {
    var builder =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .naming(OrderCommand.Fulfilment.class, leaf -> "fulfilment." + leaf.getSimpleName());
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(e.getMessage().contains(OrderCommand.class.getName()), e.getMessage());
    assertTrue(e.getMessage().contains(OrderCommand.Fulfilment.class.getName()), e.getMessage());
    assertTrue(e.getMessage().contains(OrderCommand.Ship.class.getName()), e.getMessage());
  }

  @Test
  void twoNamingFunctionsThatAgreeOnAClassAreAccepted() {
    Function<Class<?>, String> naming = leaf -> "order." + leaf.getSimpleName();
    var names =
        CommandNames.builder()
            .naming(OrderCommand.class, naming)
            .naming(OrderCommand.Fulfilment.class, naming)
            .build();
    assertEquals(Optional.of("order.Ship"), names.nameOf(OrderCommand.Ship.class));
  }

  @Test
  void twoNamingFunctionsThatDisagreeOnAPinnedClassAreAccepted() {
    var names =
        CommandNames.builder()
            .naming(OrderCommand.class, leaf -> "order." + leaf.getSimpleName())
            .naming(OrderCommand.Fulfilment.class, leaf -> "fulfilment." + leaf.getSimpleName())
            .name("ShipOrder", OrderCommand.Ship.class)
            .name("DeliverOrder", OrderCommand.Deliver.class)
            .build();
    assertEquals(Optional.of("ShipOrder"), names.nameOf(OrderCommand.Ship.class));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "\t"})
  void aNamingFunctionThatReturnsABlankIsRefusedNamingTheClassAndTheRoot(String blank) {
    var builder = CommandNames.builder().naming(OrderCommand.class, leaf -> blank);
    var e = assertThrows(IllegalArgumentException.class, builder::build);
    assertTrue(e.getMessage().contains(OrderCommand.Place.class.getName()), e.getMessage());
    assertTrue(e.getMessage().contains(OrderCommand.class.getName()), e.getMessage());
    assertTrue(e.getMessage().contains("blank"), e.getMessage());
  }

  @Test
  void aNamingFunctionThatReturnsNullIsRefusedNamingTheClass() {
    var builder = CommandNames.builder().naming(OrderCommand.class, leaf -> null);
    var e = assertThrows(IllegalArgumentException.class, builder::build);
    assertTrue(e.getMessage().contains(OrderCommand.Place.class.getName()), e.getMessage());
  }

  @Test
  void aNamingFunctionIsHeldToTheNameRules() {
    var builder =
        CommandNames.builder().naming(OrderCommand.class, leaf -> "GDPR_" + leaf.getSimpleName());
    var e = assertThrows(IllegalArgumentException.class, builder::build);
    assertTrue(e.getMessage().contains("GDPR_"), e.getMessage());
  }

  // ── what can be named ─────────────────────────────────────────────────────

  @Test
  void aNameForASealedTypeThatIsNotALeafIsRefused() {
    var builder = CommandNames.builder();
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> builder.name("Fulfilment", OrderCommand.Fulfilment.class));
    assertTrue(e.getMessage().contains("never dispatched"), e.getMessage());
    assertThrows(IllegalArgumentException.class, () -> builder.name("Order", OrderCommand.class));
  }

  @Test
  void aNameOrAliasForATypeNoCommandIsAnInstanceOfExactlyIsRefused() {
    var builder = CommandNames.builder();
    assertThrows(
        IllegalArgumentException.class,
        () -> builder.name("Extension", OrderCommand.Extension.class));
    assertThrows(
        IllegalArgumentException.class, () -> builder.name("Abstract", AbstractCommand.class));
    assertThrows(
        IllegalArgumentException.class, () -> builder.alias("Interface", CommandInterface.class));
  }

  @Test
  void aNamingFunctionNeedsASealedRoot() {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> CommandNames.builder().naming(PlainCommand.class, Class::getSimpleName));
    assertTrue(e.getMessage().contains("name("), e.getMessage());
  }

  @Test
  void aNamingFunctionOverASealedRootWhosePermittedSubclassesCannotBeReadIsRefused() {
    Class<?> unreadable = UnregisteredSealedTypes.sealedInterface(MethodHandles.lookup());
    var builder = CommandNames.builder().naming(unreadable, Class::getSimpleName);
    assertThrows(IllegalStateException.class, builder::build);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"", "Place Order", "Place\u202eOrder", "Place\u0000Order", "1Place", "GDPR_X"})
  void aNameAndAnAliasAreHeldToTheNameRules(String name) {
    var builder = CommandNames.builder();
    assertThrows(IllegalArgumentException.class, () -> builder.name(name, PlainCommand.class));
    assertThrows(IllegalArgumentException.class, () -> builder.alias(name, PlainCommand.class));
  }

  @Test
  void aNameLongerThanTheColumnIsRefused() {
    var name = "A".repeat(CommandInbox.MAX_COMMAND_TYPE_LENGTH + 1);
    assertThrows(
        IllegalArgumentException.class,
        () -> CommandNames.builder().name(name, PlainCommand.class));
  }

  @Test
  void theBuilderRefusesNull() {
    var builder = CommandNames.builder();
    assertThrows(NullPointerException.class, () -> builder.name(null, PlainCommand.class));
    assertThrows(NullPointerException.class, () -> builder.name("Plain", null));
    assertThrows(NullPointerException.class, () -> builder.alias(null, PlainCommand.class));
    assertThrows(NullPointerException.class, () -> builder.alias("Plain", null));
    assertThrows(NullPointerException.class, () -> builder.naming(null, Class::getSimpleName));
    assertThrows(NullPointerException.class, () -> builder.naming(OrderCommand.class, null));
    assertThrows(NullPointerException.class, () -> CommandNames.builder().build().nameOf(null));
  }
}
