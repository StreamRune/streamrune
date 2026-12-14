package org.streamrune.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.invoke.MethodHandles;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.test.UnregisteredSealedTypes;

class SimpleCommandTypeRegistryTest {

  sealed interface OrderCommand
      permits OrderCommand.Place, OrderCommand.Fulfilment, OrderCommand.Extension {
    record Place(String orderId) implements OrderCommand {}

    sealed interface Fulfilment extends OrderCommand permits Ship, Deliver {}

    record Ship(String orderId) implements Fulfilment {}

    record Deliver(String orderId) implements Fulfilment {}

    non-sealed interface Extension extends OrderCommand {}
  }

  record CustomOrderCommand(String orderId) implements OrderCommand.Extension {}

  sealed interface ProductCommand permits ProductCommand.Place, ProductCommand.Base {
    record Place(String productId) implements ProductCommand {}

    abstract static non-sealed class Base implements ProductCommand {}
  }

  static final class Restock extends ProductCommand.Base {}

  sealed interface StockCommand permits StockCommand.Inbound, StockCommand.Outbound {
    sealed interface Inbound extends StockCommand permits Move {}

    sealed interface Outbound extends StockCommand permits Move {}

    record Move(String sku) implements Inbound, Outbound {}
  }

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

  sealed interface Flag permits Toggle {}

  enum Toggle implements Flag {
    ON {
      @Override
      public String toString() {
        return "on";
      }
    },
    OFF
  }

  enum Level {
    LOW,
    HIGH
  }

  record OtherCommand(String id) {}

  abstract static class AbstractCommand {}

  interface CommandInterface {}

  // ── naming and resolving ──────────────────────────────────────────────────

  @Test
  void namesAnExplicitlyRegisteredClassAndResolvesTheNameBack() {
    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerCommand("orders.place", PlainCommand.class)
            .build();
    assertEquals("orders.place", registry.commandTypeOf(PlainCommand.class));
    assertEquals(Optional.of(PlainCommand.class), registry.resolveCommandType("orders.place"));
  }

  @Test
  void registersAClassUnderItsSimpleName() {
    var registry = SimpleCommandTypeRegistry.builder().registerCommand(PlainCommand.class).build();
    assertEquals("PlainCommand", registry.commandTypeOf(PlainCommand.class));
  }

  @Test
  void anUnknownNameResolvesToNothing() {
    var registry = SimpleCommandTypeRegistry.builder().registerCommand(PlainCommand.class).build();
    assertEquals(Optional.empty(), registry.resolveCommandType("Unknown"));
  }

  @Test
  void anUnregisteredClassIsRefusedWithTheLineThatFixesIt() {
    var registry = SimpleCommandTypeRegistry.builder().registerCommand(PlainCommand.class).build();
    var e =
        assertThrows(
            UnregisteredCommandClassException.class,
            () -> registry.commandTypeOf(OtherCommand.class));
    assertSame(OtherCommand.class, e.type());
    assertTrue(e.getMessage().contains("CommandNames.name(\"OtherCommand\""), e.getMessage());
  }

  @Test
  void aSubclassOfARegisteredClassIsNotNamedByItsSuperclass() {
    var registry =
        SimpleCommandTypeRegistry.builder().registerCommand("Restock", Restock.class).build();
    assertThrows(
        UnregisteredCommandClassException.class,
        () -> registry.commandTypeOf(ProductCommand.Base.class));
  }

  @Test
  void anAliasResolvesToItsClassAndIsNeverWritten() {
    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerCommand("PlaceOrder", PlainCommand.class)
            .registerCommandAlias("SubmitOrder", PlainCommand.class)
            .build();
    assertEquals("PlaceOrder", registry.commandTypeOf(PlainCommand.class));
    assertEquals(Optional.of(PlainCommand.class), registry.resolveCommandType("SubmitOrder"));
  }

  @Test
  void answersToTheCanonicalNameAndEveryAliasOfExactlyThatClass() {
    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerCommand("PlaceOrder", PlainCommand.class)
            .registerCommandAlias("SubmitOrder", PlainCommand.class)
            .registerCommand("Other", OtherCommand.class)
            .build();
    assertTrue(registry.answersTo(PlainCommand.class, "PlaceOrder"));
    assertTrue(registry.answersTo(PlainCommand.class, "SubmitOrder"));
    assertFalse(registry.answersTo(PlainCommand.class, "Other"));
    assertFalse(registry.answersTo(PlainCommand.class, "Unknown"));
    assertFalse(registry.answersTo(Restock.class, "PlaceOrder"));
  }

  @Test
  void registeredTypesListsEveryNamedClassOnceInRegistrationOrder() {
    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerCommand(PlainCommand.class)
            .registerCommandAlias("FormerPlain", PlainCommand.class)
            .registerCommand(OtherCommand.class)
            .build();
    assertEquals(
        List.of(PlainCommand.class, OtherCommand.class), List.copyOf(registry.registeredTypes()));
    assertThrows(
        UnsupportedOperationException.class, () -> registry.registeredTypes().add(Restock.class));
  }

  @Test
  void theQueriesRefuseNull() {
    var registry = SimpleCommandTypeRegistry.builder().registerCommand(PlainCommand.class).build();
    assertThrows(NullPointerException.class, () -> registry.commandTypeOf(null));
    assertThrows(NullPointerException.class, () -> registry.resolveCommandType(null));
    assertThrows(NullPointerException.class, () -> registry.answersTo(null, "PlainCommand"));
    assertThrows(NullPointerException.class, () -> registry.answersTo(PlainCommand.class, null));
  }

  // ── duplicates and one canonical name per class ───────────────────────────

  @Test
  void aNameIsRegisteredOnce() {
    var builder = SimpleCommandTypeRegistry.builder().registerCommand("Place", PlainCommand.class);
    var e =
        assertThrows(
            IllegalStateException.class,
            () -> builder.registerCommand("Place", OtherCommand.class));
    assertTrue(e.getMessage().contains(PlainCommand.class.getName()), e.getMessage());
    assertTrue(e.getMessage().contains(OtherCommand.class.getName()), e.getMessage());
  }

  @Test
  void anAliasCannotTakeANameAlreadyRegistered() {
    var builder = SimpleCommandTypeRegistry.builder().registerCommand("Place", PlainCommand.class);
    assertThrows(
        IllegalStateException.class,
        () -> builder.registerCommandAlias("Place", OtherCommand.class));
  }

  @Test
  void aClassHasOneCanonicalName() {
    var builder = SimpleCommandTypeRegistry.builder().registerCommand("Place", PlainCommand.class);
    var e =
        assertThrows(
            IllegalStateException.class,
            () -> builder.registerCommand("PlaceOrder", PlainCommand.class));
    assertTrue(e.getMessage().contains("registerCommandAlias"), e.getMessage());
  }

  @Test
  void anAliasMayNotEqualTheCanonicalNameOfItsClass() {
    var builder = SimpleCommandTypeRegistry.builder().registerCommand("Place", PlainCommand.class);
    var e =
        assertThrows(
            IllegalStateException.class,
            () -> builder.registerCommandAlias("Place", PlainCommand.class));
    assertTrue(e.getMessage().contains("canonical name"), e.getMessage());
  }

  @Test
  void aCanonicalNameMayNotEqualAnAliasOfItsClass() {
    var builder =
        SimpleCommandTypeRegistry.builder().registerCommandAlias("Place", PlainCommand.class);
    var e =
        assertThrows(
            IllegalStateException.class,
            () -> builder.registerCommand("Place", PlainCommand.class));
    assertTrue(e.getMessage().contains("alias"), e.getMessage());
  }

  @Test
  void anAliasWithoutACanonicalNameIsRefusedAtBuild() {
    var builder =
        SimpleCommandTypeRegistry.builder().registerCommandAlias("FormerPlain", PlainCommand.class);
    var e = assertThrows(IllegalStateException.class, builder::build);
    assertTrue(e.getMessage().contains("FormerPlain"), e.getMessage());
    assertTrue(e.getMessage().contains(PlainCommand.class.getName()), e.getMessage());
  }

  // ── derived names that collide ────────────────────────────────────────────

  @Test
  void twoDerivedNamesCollideWithAMessageNamingBothClassesAndWhichTakesTheNewName() {
    var builder = SimpleCommandTypeRegistry.builder().registerSealed(OrdersCancel.class);
    var e =
        assertThrows(
            IllegalStateException.class, () -> builder.registerSealed(BillingCancel.class));
    assertEquals(
        "Command name 'Cancel' is derived for both "
            + OrdersCancel.Cancel.class.getName()
            + " and "
            + BillingCancel.Cancel.class.getName()
            + ". Give the explicit name to the class that has never been stored under 'Cancel'"
            + " (normally the one you are adding), e.g. CommandNames.name(\"BillingCancelCancel\", "
            + BillingCancel.Cancel.class.getCanonicalName()
            + ".class), or registerSealed("
            + BillingCancel.class.getCanonicalName()
            + ".class, leaf -> leaf == "
            + BillingCancel.Cancel.class.getCanonicalName()
            + ".class ? \"BillingCancelCancel\" : leaf.getSimpleName()) on an explicit registry."
            + " Giving it to the other hands the stored inbox rows"
            + " and dead-letter entries named 'Cancel' to the newcomer, and no alias can take them"
            + " back.",
        e.getMessage());
  }

  @Test
  void theSuggestedNameOfATopLevelClassIsQualifiedByItsPackage() {
    var builder = SimpleCommandTypeRegistry.builder().registerCommand(java.util.Date.class);
    var e =
        assertThrows(
            IllegalStateException.class, () -> builder.registerCommand(java.sql.Date.class));
    assertTrue(
        e.getMessage().contains("CommandNames.name(\"SqlDate\", java.sql.Date.class)"),
        e.getMessage());
  }

  @Test
  void theSuggestedFixForASealedLeafIsANamingFunctionAndItWorks() {
    var e =
        assertThrows(
            IllegalStateException.class,
            () ->
                SimpleCommandTypeRegistry.builder()
                    .registerSealed(OrdersCancel.class)
                    .registerSealed(BillingCancel.class));
    assertTrue(
        e.getMessage()
            .contains(
                "registerSealed("
                    + BillingCancel.class.getCanonicalName()
                    + ".class, leaf -> leaf == "
                    + BillingCancel.Cancel.class.getCanonicalName()
                    + ".class ? \"BillingCancelCancel\" : leaf.getSimpleName())"),
        e.getMessage());
    assertFalse(e.getMessage().contains("registerCommand("), e.getMessage());

    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerSealed(OrdersCancel.class)
            .registerSealed(
                BillingCancel.class,
                leaf ->
                    leaf == BillingCancel.Cancel.class
                        ? "BillingCancelCancel"
                        : leaf.getSimpleName())
            .build();
    assertEquals("Cancel", registry.commandTypeOf(OrdersCancel.Cancel.class));
    assertEquals("BillingCancelCancel", registry.commandTypeOf(BillingCancel.Cancel.class));
  }

  @Test
  void theSuggestedFixForALeafOfANamingFunctionIsToChangeThatFunction() {
    var e =
        assertThrows(
            IllegalStateException.class,
            () ->
                SimpleCommandTypeRegistry.builder()
                    .registerSealed(OrdersCancel.class, leaf -> "Cancel")
                    .registerSealed(BillingCancel.class, leaf -> "Cancel"));
    assertTrue(
        e.getMessage()
            .contains(
                "a naming function for registerSealed("
                    + BillingCancel.class.getCanonicalName()
                    + ".class, naming) that returns \"BillingCancelCancel\" for "
                    + BillingCancel.Cancel.class.getCanonicalName()
                    + ".class"),
        e.getMessage());
  }

  @Test
  void theSuggestedFixForAClassRegisteredOnItsOwnIsAnExplicitNameAndItWorks() {
    var e =
        assertThrows(
            IllegalStateException.class,
            () ->
                SimpleCommandTypeRegistry.builder()
                    .registerSealed(OrdersCancel.class)
                    .registerCommand(BillingCancel.Cancel.class));
    var fix =
        "registerCommand(\"BillingCancelCancel\", "
            + BillingCancel.Cancel.class.getCanonicalName()
            + ".class)";
    assertTrue(e.getMessage().contains(fix), e.getMessage());

    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerSealed(OrdersCancel.class)
            .registerCommand("BillingCancelCancel", BillingCancel.Cancel.class)
            .build();
    assertEquals("BillingCancelCancel", registry.commandTypeOf(BillingCancel.Cancel.class));
  }

  @Test
  void aDerivedNameThatEqualsAnExplicitOneIsAPlainDuplicate() {
    var builder = SimpleCommandTypeRegistry.builder().registerCommand("Cancel", PlainCommand.class);
    var e =
        assertThrows(
            IllegalStateException.class, () -> builder.registerSealed(BillingCancel.class));
    assertTrue(e.getMessage().startsWith("Duplicate command name: 'Cancel'"), e.getMessage());
  }

  @Test
  void twoSimpleNameRegistrationsCollideAsDerivedNames() {
    var builder = SimpleCommandTypeRegistry.builder().registerCommand(OrdersCancel.Cancel.class);
    var e =
        assertThrows(
            IllegalStateException.class, () -> builder.registerCommand(BillingCancel.Cancel.class));
    assertTrue(e.getMessage().contains("is derived for both"), e.getMessage());
  }

  // ── sealed hierarchies ────────────────────────────────────────────────────

  @Test
  void registersEveryLeafOfTwoSealedLevelsUnderItsSimpleName() {
    var registry = SimpleCommandTypeRegistry.builder().registerSealed(OrderCommand.class).build();
    assertEquals("Place", registry.commandTypeOf(OrderCommand.Place.class));
    assertEquals("Ship", registry.commandTypeOf(OrderCommand.Ship.class));
    assertEquals("Deliver", registry.commandTypeOf(OrderCommand.Deliver.class));
  }

  @Test
  void aNonSealedInterfaceLeafIsNeitherNamedNorRefused() {
    var registry = SimpleCommandTypeRegistry.builder().registerSealed(OrderCommand.class).build();
    assertEquals(
        List.of(OrderCommand.Place.class, OrderCommand.Ship.class, OrderCommand.Deliver.class),
        List.copyOf(registry.registeredTypes()));
    assertThrows(
        UnregisteredCommandClassException.class,
        () -> registry.commandTypeOf(CustomOrderCommand.class));
  }

  @Test
  void anAbstractLeafIsNeitherNamedNorRefusedAndItsImplementationsAreNamedOneByOne() {
    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerSealed(ProductCommand.class, leaf -> "product." + leaf.getSimpleName())
            .registerCommand("product.Restock", Restock.class)
            .build();
    assertEquals("product.Place", registry.commandTypeOf(ProductCommand.Place.class));
    assertEquals("product.Restock", registry.commandTypeOf(Restock.class));
    assertThrows(
        UnregisteredCommandClassException.class,
        () -> registry.commandTypeOf(ProductCommand.Base.class));
  }

  @Test
  void aLeafReachedThroughTwoSealedLevelsIsNamedOnce() {
    var registry = SimpleCommandTypeRegistry.builder().registerSealed(StockCommand.class).build();
    assertEquals("Move", registry.commandTypeOf(StockCommand.Move.class));
    assertEquals(List.of(StockCommand.Move.class), List.copyOf(registry.registeredTypes()));
  }

  @Test
  void aNamingFunctionKeepsTwoHierarchiesWithTheSameSimpleNamesApart() {
    var registry =
        SimpleCommandTypeRegistry.builder()
            .registerSealed(OrdersCancel.class, leaf -> "order." + leaf.getSimpleName())
            .registerSealed(BillingCancel.class, leaf -> "billing." + leaf.getSimpleName())
            .build();
    assertEquals("order.Cancel", registry.commandTypeOf(OrdersCancel.Cancel.class));
    assertEquals("billing.Cancel", registry.commandTypeOf(BillingCancel.Cancel.class));
  }

  @Test
  void aNamingFunctionThatGivesTwoLeavesOneNameIsRefusedAndRegistersNothing() {
    var builder = SimpleCommandTypeRegistry.builder();
    var e =
        assertThrows(
            IllegalStateException.class,
            () -> builder.registerSealed(OrderCommand.class, leaf -> "order"));
    assertTrue(e.getMessage().contains("is derived for both"), e.getMessage());
    var registry = builder.build();
    assertTrue(registry.registeredTypes().isEmpty());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "\t"})
  void aNamingFunctionThatReturnsABlankIsRefusedNamingTheLeaf(String blank) {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SimpleCommandTypeRegistry.builder()
                    .registerSealed(OrderCommand.class, leaf -> blank));
    assertTrue(e.getMessage().contains(OrderCommand.Place.class.getName()), e.getMessage());
  }

  @Test
  void aNamingFunctionThatReturnsNullIsRefusedNamingTheLeaf() {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SimpleCommandTypeRegistry.builder()
                    .registerSealed(OrderCommand.class, leaf -> null));
    assertTrue(e.getMessage().contains(OrderCommand.Place.class.getName()), e.getMessage());
  }

  @Test
  void aNamingFunctionIsHeldToTheNameSyntax() {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SimpleCommandTypeRegistry.builder()
                    .registerSealed(OrderCommand.class, leaf -> "order/" + leaf.getSimpleName()));
    assertTrue(e.getMessage().contains("U+002F"), e.getMessage());
  }

  @Test
  void aSealedRegistrationOfALeafThatAlreadyHasANameIsRefused() {
    var builder =
        SimpleCommandTypeRegistry.builder().registerCommand("PlaceOrder", OrderCommand.Place.class);
    assertThrows(IllegalStateException.class, () -> builder.registerSealed(OrderCommand.class));
  }

  @Test
  void refusesARootThatIsNotSealed() {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SimpleCommandTypeRegistry.builder().registerSealed(PlainCommand.class));
    assertTrue(e.getMessage().contains("registerCommand"), e.getMessage());
  }

  @Test
  void refusesASealedRootWhosePermittedSubclassesCannotBeRead() {
    Class<?> unreadable = UnregisteredSealedTypes.sealedInterface(MethodHandles.lookup());
    var e =
        assertThrows(
            IllegalStateException.class,
            () -> SimpleCommandTypeRegistry.builder().registerSealed(unreadable));
    assertTrue(e.getMessage().contains("command type registration"), e.getMessage());
  }

  @Test
  void aConcreteSealedClassIsNamedAndWalkedThrough() {
    var registry = SimpleCommandTypeRegistry.builder().registerSealed(Charge.class).build();
    assertEquals("Charge", registry.commandTypeOf(Charge.class));
    assertEquals("Partial", registry.commandTypeOf(Charge.Partial.class));
    assertEquals(
        "FullCharge",
        SimpleCommandTypeRegistry.builder()
            .registerCommand("FullCharge", Charge.class)
            .build()
            .commandTypeOf(Charge.class));
  }

  @Test
  void anEnumWhoseConstantsHaveClassBodiesIsRefusedWithAFixThatWorks() {
    Class<?> constantClass = Toggle.ON.getClass();
    var builder = SimpleCommandTypeRegistry.builder();
    for (var refusal :
        List.<org.junit.jupiter.api.function.Executable>of(
            () -> builder.registerSealed(Flag.class),
            () -> builder.registerCommand(Toggle.class),
            () -> builder.registerCommand("Toggle", Toggle.class),
            () -> builder.registerCommand("On", constantClass),
            () -> builder.registerCommandAlias("On", constantClass))) {
      var e = assertThrows(IllegalArgumentException.class, refusal);
      assertTrue(e.getMessage().contains(Toggle.class.getName()), e.getMessage());
      assertTrue(e.getMessage().contains("Remove the constant bodies"), e.getMessage());
    }
    assertEquals(
        "Level",
        SimpleCommandTypeRegistry.builder()
            .registerCommand(Level.class)
            .build()
            .commandTypeOf(Level.HIGH.getClass()));
  }

  @Test
  void registerCommandRefusesATypeNoCommandIsAnInstanceOfExactly() {
    var builder = SimpleCommandTypeRegistry.builder();
    assertThrows(
        IllegalArgumentException.class, () -> builder.registerCommand(CommandInterface.class));
    assertThrows(
        IllegalArgumentException.class, () -> builder.registerCommand(AbstractCommand.class));
    var sealed =
        assertThrows(
            IllegalArgumentException.class,
            () -> builder.registerCommand("Order", OrderCommand.class));
    assertTrue(sealed.getMessage().contains("registerSealed"), sealed.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () -> builder.registerCommandAlias("Order", OrderCommand.Fulfilment.class));
  }

  @Test
  void registerCommandRefusesAClassWithoutASimpleName() {
    Object anonymous = new Object() {};
    assertThrows(
        IllegalArgumentException.class,
        () -> SimpleCommandTypeRegistry.builder().registerCommand(anonymous.getClass()));
  }

  @Test
  void theBuilderRefusesNull() {
    var builder = SimpleCommandTypeRegistry.builder();
    assertThrows(NullPointerException.class, () -> builder.registerCommand(null));
    assertThrows(
        NullPointerException.class, () -> builder.registerCommand(null, PlainCommand.class));
    assertThrows(NullPointerException.class, () -> builder.registerCommand("Plain", null));
    assertThrows(
        NullPointerException.class, () -> builder.registerCommandAlias(null, PlainCommand.class));
    assertThrows(NullPointerException.class, () -> builder.registerCommandAlias("Plain", null));
    assertThrows(NullPointerException.class, () -> builder.registerSealed(null));
    assertThrows(
        NullPointerException.class, () -> builder.registerSealed(OrderCommand.class, null));
  }

  // ── name rules ────────────────────────────────────────────────────────────

  @ParameterizedTest
  @ValueSource(
      strings = {
        "PlaceOrder",
        "order.PlaceOrder",
        "order-place",
        "billing:v2:Charge",
        "_internal",
        "$Proxy",
        "BestellungÄndern",
        "注文",
        "Order2",
        "GDPR",
        "GDPRConsent"
      })
  void acceptsNamesInsideTheSyntax(String name) {
    var registry =
        SimpleCommandTypeRegistry.builder().registerCommand(name, PlainCommand.class).build();
    assertEquals(name, registry.commandTypeOf(PlainCommand.class));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "Place\u0000Order",
        "Place\u001bOrder",
        "Place\u009fOrder",
        "Place\u200bOrder",
        "Place\u202eOrder",
        "Place\ufeffOrder",
        "Place\u00adOrder",
        "Place Order",
        "Place\tOrder",
        "Place\nOrder",
        "order/place",
        "Place'Order",
        "Place\"Order",
        "Place,Order",
        "Place=Order"
      })
  void refusesACharacterOutsideTheSyntaxAfterTheFirst(String name) {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SimpleCommandTypeRegistry.builder().registerCommand(name, PlainCommand.class));
    var bad = name.codePointAt(5);
    assertTrue(e.getMessage().contains("U+%04X".formatted(bad)), e.getMessage());
    assertTrue(e.getMessage().contains(PlainCommand.class.getName()), e.getMessage());
  }

  @ParameterizedTest
  @ValueSource(
      ints = {
        0x3164, 0xFFA0, 0x115F, 0xFE0F, 0xFE00, 0xE0100, 0x034F, 0x17B4, 0x180B, 0x1D173, 0x1BCA0,
        0x061C, 0x2060
      })
  void refusesAnInvisibleDefaultIgnorableCodePointAnywhere(int codePoint) {
    assertTrue(CommandNameRules.isDefaultIgnorable(codePoint));
    var invisible = Character.toString(codePoint);
    var builder = SimpleCommandTypeRegistry.builder();
    var inside =
        assertThrows(
            IllegalArgumentException.class,
            () -> builder.registerCommand("Place" + invisible + "Order", PlainCommand.class));
    assertTrue(inside.getMessage().contains("U+%04X".formatted(codePoint)), inside.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () -> builder.registerCommand("Place" + invisible, PlainCommand.class));
    assertThrows(
        IllegalArgumentException.class,
        () -> builder.registerCommand(invisible + "Place", PlainCommand.class));
  }

  @ParameterizedTest
  @ValueSource(ints = {0x3164, 0xFFA0, 0x115F, 0xFE0F, 0xE0100, 0x034F, 0x17B4, 0x180B})
  void theInvisibleRuleRefusesLettersAndMarksTheIdentifierRulesAdmit(int codePoint) {
    assertTrue(Character.isJavaIdentifierPart(codePoint));
    assertFalse(Character.isIdentifierIgnorable(codePoint));
    assertTrue(CommandNameRules.isDefaultIgnorable(codePoint));
  }

  /** The last code point of every multi-point range of the property, written out by hand. */
  @ParameterizedTest
  @ValueSource(
      ints = {
        0x1160, 0x17B5, 0x180F, 0x200F, 0x202E, 0x206F, 0xFE0F, 0xFFF8, 0x1BCA3, 0x1D17A, 0xE0FFF
      })
  void theLastCodePointOfEveryDefaultIgnorableRangeIsRefused(int codePoint) {
    assertTrue(CommandNameRules.isDefaultIgnorable(codePoint));
    var name = "Place" + Character.toString(codePoint) + "Order";
    assertThrows(
        IllegalArgumentException.class,
        () -> SimpleCommandTypeRegistry.builder().registerCommand(name, PlainCommand.class));
  }

  /**
   * The code point just below and just above every multi-point range of the property, written out
   * by hand: outside the property, whatever the other name rules say of them.
   */
  @ParameterizedTest
  @ValueSource(
      ints = {
        0x115E, 0x1161, 0x17B3, 0x17B6, 0x180A, 0x1810, 0x200A, 0x2010, 0x2029, 0x202F, 0x205F,
        0x2070, 0xFDFF, 0xFE10, 0xFFEF, 0xFFF9, 0x1BC9F, 0x1BCA4, 0x1D172, 0x1D17B, 0xDFFFF, 0xE1000
      })
  void theCodePointsAroundEveryDefaultIgnorableRangeAreOutsideIt(int codePoint) {
    assertFalse(CommandNameRules.isDefaultIgnorable(codePoint));
  }

  /** Neighbours of a range that the identifier rules admit are accepted in a name. */
  @ParameterizedTest
  @ValueSource(ints = {0x115E, 0x1161, 0x17B3, 0x17B6, 0x1810, 0x1D172, 0x1D17B})
  void identifierCharactersBesideADefaultIgnorableRangeAreAccepted(int codePoint) {
    var name = "Place" + Character.toString(codePoint) + "Order";
    assertEquals(
        name,
        SimpleCommandTypeRegistry.builder()
            .registerCommand(name, PlainCommand.class)
            .build()
            .commandTypeOf(PlainCommand.class));
  }

  @ParameterizedTest
  @ValueSource(ints = {'A', 'z', '_', '$', 0x00C4, 0x6CE8, 0x0915, 0x093F, 0x0301, 0x1D400})
  void visibleLettersAndMarksAreNotDefaultIgnorable(int codePoint) {
    assertFalse(CommandNameRules.isDefaultIgnorable(codePoint));
  }

  @ParameterizedTest
  @ValueSource(strings = {"Cancel\uD800", "\uDC00Cancel", "Can\uDC00cel"})
  void refusesALoneSurrogate(String name) {
    assertThrows(
        IllegalArgumentException.class,
        () -> SimpleCommandTypeRegistry.builder().registerCommand(name, PlainCommand.class));
  }

  @ParameterizedTest
  @ValueSource(strings = {"1Place", ".Place", "-Place", ":Place", "\u200bPlace", "\u0000Place"})
  void refusesAFirstCharacterThatCannotStartAJavaIdentifier(String name) {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SimpleCommandTypeRegistry.builder().registerCommand(name, PlainCommand.class));
    assertTrue(e.getMessage().contains("starts with"), e.getMessage());
  }

  @Test
  void refusedNamesAreRenderedWithoutTheirControlCharacters() {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SimpleCommandTypeRegistry.builder()
                    .registerCommand("Place\u202eOrder\n", PlainCommand.class));
    assertFalse(e.getMessage().contains("\u202e"), e.getMessage());
    assertFalse(e.getMessage().contains("\n"), e.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "   "})
  void refusesABlankName(String name) {
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SimpleCommandTypeRegistry.builder().registerCommand(name, PlainCommand.class));
    assertTrue(e.getMessage().contains("blank"), e.getMessage());
  }

  @Test
  void acceptsANameOfExactlyTheColumnWidthCountedInCodePoints() {
    var name = "A" + "注".repeat(CommandInbox.MAX_COMMAND_TYPE_LENGTH - 1);
    var registry =
        SimpleCommandTypeRegistry.builder().registerCommand(name, PlainCommand.class).build();
    assertEquals(name, registry.commandTypeOf(PlainCommand.class));
    var supplementary = "A" + "𝐀".repeat(CommandInbox.MAX_COMMAND_TYPE_LENGTH - 1);
    assertEquals(
        supplementary,
        SimpleCommandTypeRegistry.builder()
            .registerCommand(supplementary, PlainCommand.class)
            .build()
            .commandTypeOf(PlainCommand.class));
  }

  @Test
  void refusesANameLongerThanTheColumn() {
    var name = "A".repeat(CommandInbox.MAX_COMMAND_TYPE_LENGTH + 1);
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SimpleCommandTypeRegistry.builder().registerCommand(name, PlainCommand.class));
    assertTrue(e.getMessage().contains("256"), e.getMessage());
    assertTrue(e.getMessage().contains("255"), e.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"GDPR_FORGET", "GDPR_", "gdpr_forget", "Gdpr_Forget"})
  void refusesTheReservedAuditPrefix(String name) {
    var builder = SimpleCommandTypeRegistry.builder();
    var e =
        assertThrows(
            IllegalArgumentException.class,
            () -> builder.registerCommand(name, PlainCommand.class));
    assertTrue(e.getMessage().contains("GDPR_"), e.getMessage());
    assertThrows(
        IllegalArgumentException.class,
        () -> builder.registerCommandAlias(name, PlainCommand.class));
  }

  @Test
  void anAliasIsHeldToTheNameSyntax() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            SimpleCommandTypeRegistry.builder()
                .registerCommandAlias("Place Order", PlainCommand.class));
  }
}
