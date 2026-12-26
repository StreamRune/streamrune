package org.streamrune.outbox.rabbitmq;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEntrySpans;
import org.streamrune.core.outbox.OutboxPublisher.FailureKind;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.rabbitmq.RabbitMQContainer;

/**
 * The broker answers a publish to a missing exchange and a message above its size limit by closing
 * the channel, while the connection stays open. The publisher delivers the entries after it, and an
 * entry the broker can never take is reported as that entry's own failure.
 */
@Testcontainers
class RabbitMqChannelClosedByBrokerTest {

  /** Above the broker's default {@code max_message_size} of 16 MiB. */
  private static final int TOO_LARGE = 17 * 1024 * 1024;

  @Container
  static final RabbitMQContainer RABBIT = new RabbitMQContainer("rabbitmq:4-management-alpine");

  private Connection connection;
  private Channel admin;

  @BeforeEach
  void connect() throws Exception {
    var factory = new ConnectionFactory();
    factory.setHost(RABBIT.getHost());
    factory.setPort(RABBIT.getAmqpPort());
    factory.setUsername(RABBIT.getAdminUsername());
    factory.setPassword(RABBIT.getAdminPassword());
    factory.setNetworkRecoveryInterval(200);
    connection = factory.newConnection();
    admin = connection.createChannel();
  }

  @AfterEach
  void disconnect() throws Exception {
    connection.close();
  }

  @Test
  void deliversOnceTheMissingExchangeIsDeclared() throws Exception {
    var publisher = publisherTo("late-exchange");
    assertThrows(Exception.class, () -> publisher.publish(entry("e-1", "{}")));

    declare("late-exchange");
    Thread.sleep(2_000); // ten recovery intervals of the client

    assertTrue(connection.isOpen());
    assertDoesNotThrow(() -> publisher.publish(entry("e-1", "{}")));
  }

  @Test
  void theNewChannelTakesTheClosedOnesNumber_soRecoveryBringsNoIdleOneBack() throws Exception {
    var publisher = publisherTo("numbered-exchange");
    connection.createChannel(); // the number after the publisher's is taken
    assertThrows(Exception.class, () -> publisher.publish(entry("e-1", "{}")));
    declare("numbered-exchange");

    publisher.publish(entry("e-1", "{}"));

    assertNull(connection.createChannel(2), "number 2 is the publisher's again");
  }

  @Test
  void onAHeadersExchangeOnlyTheUnboundTypeWaits_untilThereIsAnAlternateExchange()
      throws Exception {
    admin.exchangeDeclare("by-type", "headers", true);
    admin.queueDeclare("bound-queue", true, false, false, null);
    admin.queueBind("bound-queue", "by-type", "", Map.of("X-Outbox-Payload-Type", "Bound"));
    var publisher = publisherTo("by-type");
    var bound = OutboxEntry.pending(OutboxEntryId.of("bound"), "{}", "Bound");
    var unbound = OutboxEntry.pending(OutboxEntryId.of("unbound"), "{}", "Unbound");

    var result = publisher.publishBatch(List.of(bound, unbound), null, OutboxEntrySpans.NONE);

    assertEquals(Set.of(bound.id()), result.confirmed());
    Exception failure = result.failed().get(unbound.id());
    assertEquals(FailureKind.TRANSPORT, publisher.classifyFailure(failure));
    for (String named : List.of("unbound", "by-type", "'key'", "'Unbound'", "alternate exchange")) {
      assertTrue(failure.getMessage().contains(named), failure.getMessage());
    }

    admin.exchangeDelete("by-type");
    admin.exchangeDeclare("unrouted", "fanout", true);
    admin.queueDeclare("unrouted-queue", true, false, false, null);
    admin.queueBind("unrouted-queue", "unrouted", "");
    admin.exchangeDeclare(
        "by-type", "headers", true, false, Map.of("alternate-exchange", "unrouted"));

    publisher.publish(unbound);

    assertEquals("Unbound", admin.basicGet("unrouted-queue", true).getProps().getType());
  }

  @Test
  void anOversizedMessageIsTheEntrysOwnFailure() throws Exception {
    declare("sized-exchange");
    var publisher = publisherTo("sized-exchange");
    var small = entry("small-1", "{}");
    var large = entry("large", "\"" + "x".repeat(TOO_LARGE) + "\"");

    var result = publisher.publishBatch(List.of(small, large), null, OutboxEntrySpans.NONE);

    assertTrue(result.confirmed().contains(small.id()));
    Exception failure = result.failed().get(large.id());
    assertEquals(FailureKind.ENTRY, publisher.classifyFailure(failure), "kind of " + failure);
  }

  @Test
  void deliversTheEntriesAfterAnOversizedMessage() throws Exception {
    declare("sized-exchange");
    var publisher = publisherTo("sized-exchange");
    assertThrows(
        Exception.class,
        () -> publisher.publish(entry("large", "\"" + "x".repeat(TOO_LARGE) + "\"")));
    Thread.sleep(2_000); // ten recovery intervals of the client

    assertTrue(connection.isOpen());
    assertDoesNotThrow(() -> publisher.publish(entry("small-2", "{}")));
  }

  @Test
  void aLowerLimitOfTheBrokerIsLearnedFromOneClosedChannel() throws Exception {
    declare("sized-exchange");
    var publisher = builderTo("sized-exchange").maxMessageSize(64 * 1024 * 1024).build();
    var before = entry("before", "{}");
    var large = entry("large", "\"" + "x".repeat(TOO_LARGE) + "\"");

    var result = publisher.publishBatch(List.of(before, large), null, OutboxEntrySpans.NONE);

    Exception failure = result.failed().get(large.id());
    assertEquals(FailureKind.ENTRY, publisher.classifyFailure(failure), "kind of " + failure);

    // The next one does not reach the broker, so the entries around it are delivered.
    var after = entry("after", "{}");
    var next = publisher.publishBatch(List.of(large, after), null, OutboxEntrySpans.NONE);
    assertEquals(Set.of(after.id()), next.confirmed());
    assertEquals(FailureKind.ENTRY, publisher.classifyFailure(next.failed().get(large.id())));
  }

  @Test
  void aMissingExchangeFailsTheBatchAtOnce_andItsEntriesWait() throws Exception {
    var publisher = builderTo("never-declared").confirmTimeout(Duration.ofSeconds(60)).build();
    var entry = entry("waits", "{}");

    var result =
        assertTimeout(
            Duration.ofSeconds(20),
            () -> publisher.publishBatch(List.of(entry), null, OutboxEntrySpans.NONE));

    Exception failure = result.failed().get(entry.id());
    assertEquals(FailureKind.IN_FLIGHT, publisher.classifyFailure(failure), "kind of " + failure);
    assertTrue(failure.getMessage().contains("no exchange 'never-declared'"), failure.getMessage());
  }

  @Test
  void aChannelOfTheCallersIsNotReopened_andTheFailureSaysWhatToDo() throws Exception {
    var publisher =
        RabbitMqOutboxPublisher.builder()
            .channel(connection.createChannel())
            .exchange("missing-for-channel")
            .routingKey("key")
            .confirmTimeout(Duration.ofSeconds(5))
            .build();
    assertThrows(Exception.class, () -> publisher.publish(entry("e-1", "{}")));

    Exception failure = assertThrows(Exception.class, () -> publisher.publish(entry("e-2", "{}")));

    assertEquals(FailureKind.TRANSPORT, publisher.classifyFailure(failure), "kind of " + failure);
    assertTrue(failure.getMessage().contains("connection(...)"), failure.getMessage());
    assertTrue(failure.getMessage().contains("no exchange"), failure.getMessage());
  }

  @Test
  void aLostConnectionComesBackThroughTheClientsRecovery() throws Exception {
    declare("recovered-exchange");
    var publisher = publisherTo("recovered-exchange");
    for (int i = 0; i < 5; i++) {
      publisher.publish(entry("before-" + i, "{}"));
    }

    RABBIT.execInContainer("rabbitmqctl", "close_all_connections", "test");

    // The recovered channel counts its messages from 1 again; every confirm finds its entry.
    long giveUp = System.nanoTime() + Duration.ofSeconds(30).toNanos();
    while (true) {
      try {
        publisher.publish(entry("after-0", "{}"));
        break;
      } catch (Exception e) {
        assertNotEquals(FailureKind.ENTRY, publisher.classifyFailure(e), "kind of " + e);
        assertTrue(System.nanoTime() < giveUp, "not recovered: " + e);
        Thread.sleep(200);
      }
    }
    var batch = List.of(entry("after-1", "{}"), entry("after-2", "{}"));
    assertEquals(2, publisher.publishBatch(batch, null, OutboxEntrySpans.NONE).confirmed().size());
    assertEquals(0, publisher.outstandingSize());
  }

  private RabbitMqOutboxPublisher publisherTo(String exchange) throws Exception {
    return builderTo(exchange).build();
  }

  private RabbitMqOutboxPublisher.Builder builderTo(String exchange) {
    return RabbitMqOutboxPublisher.builder()
        .connection(connection)
        .exchange(exchange)
        .routingKey("key")
        .confirmTimeout(Duration.ofSeconds(5));
  }

  private void declare(String exchange) throws Exception {
    admin.exchangeDeclare(exchange, "direct", true);
    admin.queueDeclare(exchange + "-queue", true, false, false, null);
    admin.queueBind(exchange + "-queue", exchange, "key");
  }

  private static OutboxEntry entry(String id, String payload) {
    return OutboxEntry.pending(OutboxEntryId.of(id), payload, "Event");
  }
}
