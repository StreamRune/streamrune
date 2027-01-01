package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventDeserializationException;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventStore;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.crypto.Encrypted;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.test.EventStoreContract.Setup;

/**
 * What an {@link EventStore} hands to an {@link EventUpcaster} and what becomes of it, beside
 * {@link EventStoreContract}, which holds the cases of the schema version. A store that passes both
 * reads an event through an upcaster as the shipped stores do:
 *
 * <ul>
 *   <li>A value no step touches binds as it does without an upcaster: a decimal with every digit
 *       and trailing zero, a time to the nanosecond, a {@code byte[]}, an {@code @Encrypted} text.
 *       A component without a type of its own ({@code Object}, a JSON tree) receives the number
 *       type it receives without an upcaster.
 *   <li>A step receives a decimal as a {@link BigDecimal}, and an {@code @Encrypted} text as its
 *       ciphertext.
 *   <li>Every step receives a mutable map, whatever the step before it returned; a step that
 *       returns {@code null} fails the read with an {@link EventDeserializationException}.
 *   <li>A store is not built with an upcaster for a name its registry does not resolve, or with one
 *       whose current version is below 1: {@link IllegalStateException}.
 * </ul>
 *
 * <p>To run it on a store of your own, extend it and implement {@link #newStore(Setup)} and {@link
 * #reopen(EventStore, Setup)} as for {@link EventStoreContract}.
 */
public abstract class EventStoreUpcastingContract {

  private static final EventType INVOICE = new EventType("ContractInvoiceIssued");
  private static final EventType LOOSE = new EventType("ContractLooseEvent");
  private static final EventType WEIGHED = new EventType("ContractWeighed");
  private static final EventType MEASURED = new EventType("ContractMeasured");
  private static final EventType COUNTED = new EventType("ContractCounted");
  private static final EventType BINARY = new EventType("ContractBinary");
  private static final EventType SECRET = new EventType("ContractSecretInvoice");
  private static final StreamId STREAM =
      StreamId.of(AggregateType.of("contract_invoice"), AggregateId.of("invoice-1"));
  private static final Instant NANOSECONDS = Instant.parse("2026-01-02T03:04:05.123456789Z");

  /** More digits than a double holds, and a trailing zero. */
  private static final BigDecimal LONG_AMOUNT = new BigDecimal("12345678901234567.890");

  record Line(BigDecimal price, int quantity) {}

  record InvoiceIssued(
      BigDecimal amount,
      Instant issuedAt,
      Duration payableWithin,
      List<Line> lines,
      Map<String, BigDecimal> rates,
      String note)
      implements DomainEvent {}

  record LooseEvent(
      Object value,
      Number number,
      Map<String, Object> values,
      List<Object> list,
      JsonNode tree,
      Attributes attributes)
      implements DomainEvent {}

  /** Collects the properties it does not declare. */
  static final class Attributes {
    private final Map<String, Object> values = new HashMap<>();

    @JsonAnySetter
    void put(String name, Object value) {
      values.put(name, value);
    }

    @JsonAnyGetter
    Map<String, Object> values() {
      return values;
    }

    @Override
    public boolean equals(Object other) {
      return other instanceof Attributes attributes && values.equals(attributes.values);
    }

    @Override
    public int hashCode() {
      return values.hashCode();
    }

    @Override
    public String toString() {
      return values.toString();
    }
  }

  /** Accepts the number types a JSON reader produces by default, and no other. */
  record Weight(double kilograms) {

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    static Weight of(Object raw) {
      return switch (raw) {
        case Integer whole -> new Weight(whole);
        case Double decimal -> new Weight(decimal);
        default -> throw new IllegalArgumentException("not a weight: " + raw.getClass());
      };
    }

    @JsonValue
    Number json() {
      if (kilograms == Math.rint(kilograms)) {
        return (int) kilograms;
      }
      return kilograms;
    }
  }

  record Weighed(Weight net, Weight gross) implements DomainEvent {}

  record Measured(double ratio, float share, int count, long total, BigInteger sum)
      implements DomainEvent {}

  record CountedAsDecimal(BigDecimal count) implements DomainEvent {}

  record CountedAsWhole(long count) implements DomainEvent {}

  record BinaryEvent(byte[] bytes) implements DomainEvent {}

  record SecretInvoice(
      String subject,
      @Encrypted(subjectId = "subject") String email,
      BigDecimal amount,
      Instant issuedAt)
      implements DomainEvent {}

  private EventStore store;

  /** For a subclass that supplies the store under test through the hooks. */
  protected EventStoreUpcastingContract() {}

  /**
   * A new store over empty storage, built with {@code setup}, as {@link
   * EventStoreContract#newStore(Setup)} describes.
   *
   * @param setup the registry, crypto engine, upcasters and migrations of the store
   * @return the store
   */
  protected abstract EventStore newStore(Setup setup);

  /**
   * A new store over the same data as {@code store}, built with {@code setup}, as {@link
   * EventStoreContract#reopen(EventStore, Setup)} describes.
   *
   * @param store the store whose data the new one reads
   * @param setup the setup of the new store
   * @return the new store
   */
  protected abstract EventStore reopen(EventStore store, Setup setup);

  @BeforeEach
  void freshStore() {
    store = newStore(types());
  }

  // ── Values no step touches ────────────────────────────────────────────────────────────────

  /** A decimal amount reads back with every digit and its trailing zeros, through an upcaster. */
  @Test
  public void aDecimalKeepsEveryDigitAndTrailingZero() {
    for (String amount :
        List.of(
            "19.99", "10.50", "0.00", "-7.10", "12345678901234567.89", "0.123456789012345678")) {
      readsTheSameThroughAnUpcaster(invoice(new BigDecimal(amount), NANOSECONDS));
    }
  }

  /** A decimal in a list and in a map reads back with every digit and its trailing zero. */
  @Test
  public void aDecimalInAListAndInAMapKeepsEveryDigitAndTrailingZero() {
    readsTheSameThroughAnUpcaster(
        new InvoiceIssued(
            new BigDecimal("1.0"),
            NANOSECONDS,
            Duration.ofDays(14),
            List.of(new Line(new BigDecimal("2.50"), 3), new Line(LONG_AMOUNT, 1)),
            Map.of("CZK", new BigDecimal("24.310"), "BTC", new BigDecimal("0.000012345678901234")),
            "n"));
  }

  /** A time and a duration keep their nanoseconds through an upcaster. */
  @Test
  public void aTimeAndADurationKeepTheirNanoseconds() {
    readsTheSameThroughAnUpcaster(
        new InvoiceIssued(
            new BigDecimal("10.55"),
            NANOSECONDS,
            Duration.ofSeconds(1_209_600, 123_456_789),
            List.of(),
            Map.of(),
            "n"));
    readsTheSameThroughAnUpcaster(
        invoice(new BigDecimal("10.55"), Instant.parse("1903-04-05T06:07:08.000000001Z")));
  }

  /** A number with an exponent reads the same through an upcaster as without one. */
  @Test
  public void aNumberWithAnExponentReadsAsItDoesWithoutAnUpcaster() {
    for (String amount : List.of("1E+30", "1.50E+20", "1E-30", "0E+5", "9.99E+900", "1E-900")) {
      append(INVOICE, invoice(new BigDecimal(amount), NANOSECONDS));
      Object direct = only(store);

      assertEquals(direct, only(upcasting(INVOICE, 2, (data, from) -> data)), amount);
    }
  }

  /** A number of every type reads the same through an upcaster as without one. */
  @Test
  public void aNumberOfEveryTypeReadsAsItDoesWithoutAnUpcaster() {
    readsTheSameThroughAnUpcaster(
        MEASURED,
        new Measured(
            0.1, 0.1f, 42, 9_007_199_254_740_993L, new BigInteger("98765432109876543210")));
    readsTheSameThroughAnUpcaster(
        MEASURED,
        new Measured(
            Double.MAX_VALUE,
            Float.MIN_VALUE,
            Integer.MIN_VALUE,
            Long.MIN_VALUE,
            new BigInteger("-98765432109876543210")));
  }

  /** A decimal read as a whole number reads the same through an upcaster as without one. */
  @Test
  public void aDecimalReadAsAWholeNumberReadsAsItDoesWithoutAnUpcaster() {
    for (String count : List.of("9223372036854775808.0", "9007199254740993.0", "-7.50")) {
      append(COUNTED, new CountedAsDecimal(new BigDecimal(count)));
      Setup whole = countedAsWhole();
      DomainEvent direct = only(reopen(store, whole));

      EventStore upcasting =
          reopen(store, whole.withUpcasters(List.of(upcaster(COUNTED, 2, (data, from) -> data))));

      assertEquals(direct, only(upcasting), count);
    }
  }

  /** A component without a type of its own reads the same through an upcaster as without one. */
  @Test
  public void aComponentWithoutATypeOfItsOwnReadsAsItDoesWithoutAnUpcaster() {
    for (String number : List.of("10.50", "0.5", "12345678901234567.890", "1.5E+3", "7")) {
      var decimal = new BigDecimal(number);
      var tree = JsonNodeFactory.instance.objectNode();
      tree.set("price", JsonNodeFactory.instance.numberNode(decimal));
      var attributes = new Attributes();
      attributes.put("weight", decimal);
      append(
          LOOSE,
          new LooseEvent(
              decimal,
              decimal,
              Map.of("price", decimal, "list", List.of(decimal)),
              List.of(decimal, Map.of("price", decimal)),
              tree,
              attributes));
      DomainEvent direct = only(store);

      DomainEvent upcast = only(upcasting(LOOSE, 2, (data, from) -> data));

      assertEquals(direct, upcast, number);
    }
  }

  /** A creator that takes any value receives the value it receives without an upcaster. */
  @Test
  public void aCreatorThatTakesAnyValueReceivesTheOneItReceivesWithoutAnUpcaster() {
    readsTheSameThroughAnUpcaster(WEIGHED, new Weighed(new Weight(0.5), new Weight(3.0)));
  }

  /** Bytes pass through an upcaster unchanged. */
  @Test
  public void bytesAreUnchanged() {
    byte[] bytes = new byte[300];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) i;
    }
    append(BINARY, new BinaryEvent(bytes));

    var read = (BinaryEvent) only(upcasting(BINARY, 2, (data, from) -> data));

    assertArrayEquals(bytes, read.bytes());
  }

  /** An encrypted text is decrypted for the upcaster, and the values beside it are unchanged. */
  @Test
  public void anEncryptedTextIsDecryptedAndTheValuesBesideItAreUnchanged() {
    var secret = new SecretInvoice("subject-1", "ada@example.com", LONG_AMOUNT, NANOSECONDS);
    Setup crypto = secretTypes(new InMemoryCryptoEngine());
    store = newStore(crypto);
    append(SECRET, secret);
    Map<String, Object> received = new HashMap<>();

    EventStore upcasting =
        reopen(
            store,
            crypto.withUpcasters(
                List.of(
                    upcaster(
                        SECRET,
                        2,
                        (data, from) -> {
                          received.putAll(data);
                          return data;
                        }))));

    assertEquals(secret, only(upcasting));
    assertInstanceOf(String.class, received.get("email"));
    assertNotEquals("ada@example.com", received.get("email"), "a step receives the ciphertext");
  }

  // ── What a step receives and returns ──────────────────────────────────────────────────────

  /**
   * A step receives a decimal as a {@link java.math.BigDecimal} and a whole number as an integer.
   */
  @Test
  public void aStepReceivesADecimalAsABigDecimalAndAWholeNumberAsAnInteger() {
    append(
        INVOICE,
        new InvoiceIssued(
            LONG_AMOUNT,
            NANOSECONDS,
            Duration.ofDays(14),
            List.of(new Line(new BigDecimal("2.50"), 3)),
            Map.of(),
            "n"));
    Map<String, Object> received = new HashMap<>();

    only(
        upcasting(
            INVOICE,
            2,
            (data, from) -> {
              received.putAll(data);
              return data;
            }));

    assertEquals(LONG_AMOUNT, received.get("amount"));
    assertEquals(new BigDecimal("1767323045.123456789"), received.get("issuedAt"));
    var line = (Map<?, ?>) ((List<?>) received.get("lines")).getFirst();
    assertEquals(new BigDecimal("2.50"), line.get("price"));
    assertEquals(3, line.get("quantity"));
  }

  /** A value that an upcaster step computes is bound to the event. */
  @Test
  public void aValueAStepComputesIsBound() {
    append(INVOICE, invoice(new BigDecimal("10.50"), NANOSECONDS));

    var read =
        (InvoiceIssued)
            only(
                upcasting(
                    INVOICE,
                    2,
                    (data, from) -> {
                      data.put("amount", ((BigDecimal) data.get("amount")).add(LONG_AMOUNT));
                      data.put("note", null);
                      return data;
                    }));

    assertEquals(new BigDecimal("12345678901234578.390"), read.amount());
    assertEquals(NANOSECONDS, read.issuedAt());
  }

  /** A whole number that an upcaster step computes keeps every digit. */
  @Test
  public void aWholeNumberAStepComputesIsBoundWithEveryDigit() {
    append(COUNTED, new CountedAsDecimal(new BigDecimal("1767323045.123456789")));

    var read =
        (CountedAsWhole)
            only(
                reopen(
                    store,
                    countedAsWhole()
                        .withUpcasters(
                            List.of(
                                upcaster(
                                    COUNTED,
                                    2,
                                    (data, from) -> {
                                      var seconds = (BigDecimal) data.get("count");
                                      data.put("count", seconds.movePointRight(9));
                                      return data;
                                    })))));

    assertEquals(1_767_323_045_123_456_789L, read.count());
  }

  /** A whole number that an upcaster step computes and that does not fit is refused. */
  @Test
  public void aWholeNumberAStepComputesThatDoesNotFitIsRefused() {
    append(COUNTED, new CountedAsDecimal(new BigDecimal("0.5")));
    EventStore upcasting =
        reopen(
            store,
            countedAsWhole()
                .withUpcasters(
                    List.of(
                        upcaster(
                            COUNTED,
                            2,
                            (data, from) -> {
                              data.put("count", new BigDecimal("9223372036854775808"));
                              return data;
                            }))));

    assertThrows(EventDeserializationException.class, () -> only(upcasting));
  }

  /** A step may mutate its input after a step that returned an immutable map. */
  @Test
  public void aStepMayMutateItsInputAfterAStepThatReturnedAnImmutableMap() {
    append(INVOICE, invoice(new BigDecimal("10.50"), NANOSECONDS));

    var read =
        (InvoiceIssued)
            only(
                upcasting(
                    INVOICE,
                    3,
                    (data, from) -> {
                      if (from == 1) {
                        return Map.of("amount", data.get("amount"));
                      }
                      data.put("note", "from step " + from);
                      return data;
                    }));

    assertEquals(new BigDecimal("10.50"), read.amount());
    assertEquals("from step 2", read.note());
  }

  /** A step that returns null fails the read, and the failure names the event type. */
  @Test
  public void aStepThatReturnsNullFailsTheReadAndIsNamed() {
    append(INVOICE, invoice(new BigDecimal("10.50"), NANOSECONDS));
    EventStore upcasting = upcasting(INVOICE, 2, (data, from) -> null);

    var failure = assertThrows(EventDeserializationException.class, () -> only(upcasting));

    boolean named = false;
    for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
      named |= String.valueOf(cause.getMessage()).contains(INVOICE.value());
    }
    assertTrue(named, "the event type is named: " + failure);
  }

  // ── Upcasters a store is not built with ───────────────────────────────────────────────────

  /** An upcaster for a name that the registry does not know is refused. */
  @Test
  public void anUpcasterForANameTheRegistryDoesNotKnowIsRefused() {
    var typo = new EventType("ContractInvoiceIsued");

    var refused =
        assertThrows(IllegalStateException.class, () -> upcasting(typo, 2, (data, from) -> data));

    assertTrue(refused.getMessage().contains(typo.value()), refused.getMessage());
  }

  /** An upcaster for an alias of a registered type is accepted. */
  @Test
  public void anUpcasterForAnAliasIsAccepted() {
    var formerName = new EventType("ContractInvoiceSent");
    append(INVOICE, invoice(new BigDecimal("10.50"), NANOSECONDS));
    Setup renamed =
        Setup.defaults()
            .withRegistry(
                SimpleEventTypeRegistry.builder()
                    .registerEvent(formerName, InvoiceIssued.class)
                    .registerEventAlias(INVOICE.value(), InvoiceIssued.class)
                    .build());

    EventStore upcasting =
        reopen(
            store,
            renamed.withUpcasters(
                List.of(
                    upcaster(
                        INVOICE,
                        2,
                        (data, from) -> {
                          data.put("note", "upcast");
                          return data;
                        }))));

    assertEquals("upcast", ((InvoiceIssued) only(upcasting)).note());
  }

  /** An upcaster whose current version is below one is refused. */
  @Test
  public void anUpcasterWhoseCurrentVersionIsBelowOneIsRefused() {
    var refused =
        assertThrows(
            IllegalStateException.class, () -> upcasting(INVOICE, 0, (data, from) -> data));

    assertTrue(refused.getMessage().contains(INVOICE.value()), refused.getMessage());
  }

  // ── Fixtures ──────────────────────────────────────────────────────────────────────────────

  private static Setup types() {
    return Setup.defaults().withRegistry(registry().build());
  }

  /** Reads the count as a {@code long}. */
  private static Setup countedAsWhole() {
    return Setup.defaults()
        .withRegistry(
            SimpleEventTypeRegistry.builder().registerEvent(COUNTED, CountedAsWhole.class).build());
  }

  private static Setup secretTypes(InMemoryCryptoEngine crypto) {
    return Setup.defaults()
        .withRegistry(registry().registerEvent(SECRET, SecretInvoice.class).build())
        .withCrypto(crypto);
  }

  private static SimpleEventTypeRegistry.Builder registry() {
    return SimpleEventTypeRegistry.builder()
        .registerEvent(INVOICE, InvoiceIssued.class)
        .registerEvent(LOOSE, LooseEvent.class)
        .registerEvent(WEIGHED, Weighed.class)
        .registerEvent(MEASURED, Measured.class)
        .registerEvent(COUNTED, CountedAsDecimal.class)
        .registerEvent(BINARY, BinaryEvent.class);
  }

  private static InvoiceIssued invoice(BigDecimal amount, Instant issuedAt) {
    return new InvoiceIssued(amount, issuedAt, Duration.ofDays(14), List.of(), Map.of(), "n");
  }

  /**
   * Stores {@code event} at version 1 and reads it as it was, first without an upcaster and then
   * through one whose steps leave the payload alone.
   */
  private void readsTheSameThroughAnUpcaster(InvoiceIssued event) {
    readsTheSameThroughAnUpcaster(INVOICE, event);
  }

  private void readsTheSameThroughAnUpcaster(EventType type, DomainEvent event) {
    append(type, event);

    assertEquals(event, only(store), "read without an upcaster");
    assertEquals(event, only(upcasting(type, 2, (data, from) -> data)), "one step");
    assertEquals(event, only(upcasting(type, 3, (data, from) -> Map.copyOf(data))), "two steps");
  }

  /** Empties the storage and stores {@code event} as the only one, at version 1 of its type. */
  private void append(EventType type, DomainEvent event) {
    if (!store.load(STREAM).events().isEmpty()) {
      store = newStore(types());
    }
    var metadata =
        new EventMetadata(
            EventId.of("event-1"),
            CommandId.of("command-1"),
            null,
            CorrelationId.of("correlation-1"),
            null,
            null,
            NANOSECONDS);
    store.append(
        STREAM,
        List.of(
            new EventEnvelope(GlobalOffset.of(1), STREAM, new Version(1), type, event, metadata)),
        Version.initial());
  }

  /** The one stored event, the same on every read path. */
  private static DomainEvent only(EventStore store) {
    DomainEvent loaded = store.load(STREAM).events().getFirst().event();
    DomainEvent fromStream = store.readStream(STREAM, Version.initial(), 10).getFirst().event();
    List<EventEnvelope> global = store.readGlobalStream(GlobalOffset.initial(), 10);
    assertFalse(global.isEmpty());
    if (!(loaded instanceof BinaryEvent)) {
      // A record with an array is equal to itself only.
      assertEquals(loaded, fromStream, "readStream");
      assertEquals(loaded, global.getFirst().event(), "readGlobalStream");
    }
    return loaded;
  }

  private EventStore upcasting(EventType type, int currentVersion, Step step) {
    return reopen(store, types().withUpcasters(List.of(upcaster(type, currentVersion, step))));
  }

  private interface Step {
    Map<String, Object> apply(Map<String, Object> data, int fromVersion);
  }

  private static EventUpcaster upcaster(EventType type, int currentVersion, Step step) {
    return new EventUpcaster() {
      @Override
      public EventType eventType() {
        return type;
      }

      @Override
      public int currentVersion() {
        return currentVersion;
      }

      @Override
      public Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion) {
        return step.apply(eventData, fromVersion);
      }
    };
  }
}
