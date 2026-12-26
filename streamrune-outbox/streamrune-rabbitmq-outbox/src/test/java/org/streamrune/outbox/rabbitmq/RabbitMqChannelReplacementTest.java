package org.streamrune.outbox.rabbitmq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmListener;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.function.LongConsumer;
import org.junit.jupiter.api.Test;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEntrySpans;
import org.streamrune.core.outbox.OutboxPublisher.BatchResult;
import org.streamrune.core.outbox.OutboxPublisher.FailureKind;

/** The bookkeeping of a publisher whose channel closes and is replaced, on scripted channels. */
class RabbitMqChannelReplacementTest {

  private static final Duration AT_ONCE = Duration.ofSeconds(5);

  /** A channel that counts its publishes and lets the test act on each one. */
  private static final class ScriptedChannel {
    final Channel mock = mock(Channel.class);
    long next = 1;
    ConfirmListener confirms;
    ShutdownListener shutdown;
    LongConsumer onPublish = seq -> {};

    ScriptedChannel() throws IOException {
      when(mock.isOpen()).thenReturn(true);
      when(mock.getNextPublishSeqNo()).thenAnswer(_ -> next);
      doAnswer(
              call -> {
                confirms = call.getArgument(0);
                return null;
              })
          .when(mock)
          .addConfirmListener(any(ConfirmListener.class));
      doAnswer(
              call -> {
                shutdown = call.getArgument(0);
                return null;
              })
          .when(mock)
          .addShutdownListener(any());
      doAnswer(
              _ -> {
                onPublish.accept(next++);
                return null;
              })
          .when(mock)
          .basicPublish(
              anyString(), anyString(), anyBoolean(), any(AMQP.BasicProperties.class), any());
    }

    void ack(long seq) {
      try {
        confirms.handleAck(seq, false);
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }

    void ackUpTo(long seq) {
      try {
        confirms.handleAck(seq, true);
      } catch (IOException e) {
        throw new IllegalStateException(e);
      }
    }

    void close(String reason) {
      when(mock.isOpen()).thenReturn(false);
      shutdown.shutdownCompleted(shutdownOf(reason));
    }
  }

  private final ScriptedChannel first = new ScriptedChannel();
  private final ScriptedChannel second = new ScriptedChannel();
  private final Connection connection = mock(Connection.class);

  RabbitMqChannelReplacementTest() throws IOException {
    when(connection.isOpen()).thenReturn(true);
    when(connection.createChannel()).thenReturn(first.mock, second.mock);
  }

  @Test
  void aShutdownEndsTheWait_andOnlyTheUnconfirmedEntriesAreInFlight() throws Exception {
    var publisher = publisher().build();
    first.onPublish =
        seq -> {
          if (seq == 1) {
            first.ack(1);
          } else {
            first.close("NOT_FOUND - no exchange 'ex'");
          }
        };

    BatchResult result = publish(publisher, "a", "b", "c");

    assertEquals(Set.of(id("a")), result.confirmed());
    Exception unconfirmed = result.failed().get(id("b"));
    assertEquals(FailureKind.IN_FLIGHT, publisher.classifyFailure(unconfirmed));
    assertTrue(unconfirmed.getMessage().contains("no exchange 'ex'"), unconfirmed.getMessage());
    assertEquals(FailureKind.TRANSPORT, publisher.classifyFailure(result.failed().get(id("c"))));
    assertEquals(3, first.next, "the entry after the shutdown is not published");
    assertEquals(0, publisher.outstandingSize());
  }

  @Test
  void aLateConfirmOfTheOldChannelSettlesNothingOnTheNewOne() throws Exception {
    var publisher = publisher().confirmTimeout(Duration.ofMillis(200)).build();
    publish(publisher, "a"); // sequence number 1 of the first channel; never confirmed
    first.close("NOT_FOUND");
    second.onPublish = _ -> first.ack(1);

    BatchResult result = publish(publisher, "a");

    assertEquals(2, second.next, "published on the new channel");
    assertEquals(Set.of(), result.confirmed(), "the new channel confirmed nothing");
    assertEquals(FailureKind.IN_FLIGHT, publisher.classifyFailure(result.failed().get(id("a"))));
  }

  @Test
  void aRecoveredChannelThatCountsFromOneAgainConfirmsTheRightEntries() throws Exception {
    var publisher = publisher().build();
    first.onPublish =
        seq -> {
          if (seq == 3) {
            // Lost with 1..3 open, and brought back by the client before the batch goes on.
            first.shutdown.shutdownCompleted(shutdownOf("CONNECTION_FORCED"));
            first.next = 1;
          }
        };
    publish(publisher, "a", "b", "c");
    assertEquals(0, publisher.outstandingSize());

    first.onPublish = first::ack;
    BatchResult result = publish(publisher, "a", "b", "c", "d");

    assertEquals(4, result.confirmed().size());
    verify(connection, times(1)).createChannel();
  }

  @Test
  void aFailedReopeningKeepsEveryEntryWaiting_andTheNextPublishTriesAgain() throws Exception {
    var publisher = publisher().build();
    first.close("NOT_FOUND");
    when(connection.createChannel())
        .thenThrow(new IOException("refused"))
        .thenReturn(null, second.mock);

    for (int attempt = 0; attempt < 2; attempt++) {
      BatchResult refused = publish(publisher, "a", "b");
      assertEquals(Set.of(id("a"), id("b")), refused.failed().keySet());
      for (Exception failure : refused.failed().values()) {
        assertInstanceOf(RabbitMqOutboxPublisher.ChannelFailureException.class, failure);
        assertEquals(FailureKind.TRANSPORT, publisher.classifyFailure(failure));
      }
    }
    second.onPublish = second::ack;
    assertEquals(2, publish(publisher, "a", "b").confirmed().size());
  }

  @Test
  void aClosedConnectionIsLeftToTheClientsRecovery() throws Exception {
    var publisher = publisher().build();
    first.close("connection lost");
    when(connection.isOpen()).thenReturn(false);
    first.onPublish =
        _ -> {
          throw shutdownOf("connection lost");
        };

    BatchResult result = publish(publisher, "a");

    assertEquals(FailureKind.TRANSPORT, publisher.classifyFailure(result.failed().get(id("a"))));
    verify(connection, times(1)).createChannel();
  }

  @Test
  void anEntryAboveTheSizeLimitNeverReachesTheChannel() throws Exception {
    var publisher = publisher().maxMessageSize(4).build();
    first.onPublish = first::ack;
    // Three characters, five UTF-8 bytes: the limit counts bytes.
    var large = OutboxEntry.pending(id("large"), "\"\u20ac\"", "Event");
    var small = OutboxEntry.pending(id("small"), "1234", "Event");

    var result = publisher.publishBatch(List.of(large, small), null, OutboxEntrySpans.NONE);

    assertEquals(Set.of(small.id()), result.confirmed());
    Exception failure = result.failed().get(large.id());
    assertInstanceOf(RabbitMqOutboxPublisher.UnpublishableEntryException.class, failure);
    assertEquals(FailureKind.ENTRY, publisher.classifyFailure(failure));
    assertThrows(IllegalArgumentException.class, () -> publisher().maxMessageSize(0));
  }

  @Test
  void theBuilderTakesAConnectionOrAChannel() throws Exception {
    assertThrows(IllegalStateException.class, () -> publisher().channel(second.mock).build());
    verify(connection, never()).createChannel();
    assertThrows(
        NullPointerException.class, () -> RabbitMqOutboxPublisher.builder().exchange("ex").build());

    when(connection.createChannel()).thenReturn(null);
    assertThrows(IOException.class, () -> publisher().build());
  }

  @Test
  void anInterruptDuringTheWaitKeepsTheInterruptAsTheReason() throws Exception {
    var publisher = publisher().build();
    first.onPublish = _ -> Thread.currentThread().interrupt();

    var result =
        publisher.publishBatch(
            List.of(OutboxEntry.pending(id("a"), "{}", "Event")), null, OutboxEntrySpans.NONE);

    assertTrue(Thread.interrupted());
    assertSame(InterruptedException.class, result.failed().get(id("a")).getClass());
  }

  private RabbitMqOutboxPublisher.Builder publisher() {
    return RabbitMqOutboxPublisher.builder().connection(connection).exchange("ex");
  }

  /** Publishes one batch, which the default confirm timeout of 30 s must not end. */
  private static BatchResult publish(RabbitMqOutboxPublisher publisher, String... ids) {
    List<OutboxEntry> entries =
        List.of(ids).stream().map(i -> OutboxEntry.pending(id(i), "{}", "Event")).toList();
    return assertTimeoutPreemptively(
        AT_ONCE, () -> publisher.publishBatch(entries, null, OutboxEntrySpans.NONE));
  }

  private static OutboxEntryId id(String value) {
    return OutboxEntryId.of(value);
  }

  @Test
  void aNumberLeftByAnInterruptedWaitDiesWithTheChannel() throws Exception {
    var publisher = publisher().confirmTimeout(Duration.ofMillis(200)).build();
    first.next = 5;
    first.onPublish = _ -> Thread.currentThread().interrupt();
    publisher.publishBatch(
        List.of(OutboxEntry.pending(id("a"), "{}", "Event")), null, OutboxEntrySpans.NONE);
    assertTrue(Thread.interrupted());
    assertEquals(1, publisher.outstandingSize(), "number 5 still stands for the entry");

    // The connection is lost and recovered; the channel counts from 1 again, up to 9.
    first.shutdown.shutdownCompleted(shutdownOf("CONNECTION_FORCED"));
    first.next = 9;
    first.onPublish = _ -> first.ackUpTo(7);
    BatchResult result = publish(publisher, "a");

    assertEquals(Set.of(), result.confirmed(), "nobody confirmed number 9");
  }

  @Test
  void theNewChannelTakesTheNumberOfTheClosedOne() throws Exception {
    var publisher = publisher().build();
    when(first.mock.getChannelNumber()).thenReturn(7);
    when(connection.createChannel(7)).thenReturn(second.mock);
    second.onPublish = second::ack;
    first.close("NOT_FOUND");

    assertEquals(Set.of(id("a")), publish(publisher, "a").confirmed());
    verify(connection, times(1)).createChannel();
  }

  @Test
  void theBrokersSizeLimitIsLearnedAfterTheWaitEnded_andForgottenWithTheConnection()
      throws Exception {
    var publisher = publisher().confirmTimeout(Duration.ofMillis(50)).build();
    publish(publisher, "a"); // nobody waits for its confirm any more
    first.close("message size 9 is larger than configured max size 1");
    second.onPublish = second::ack;

    Exception refused = publish(publisher, "a").failed().get(id("a"));
    assertInstanceOf(RabbitMqOutboxPublisher.UnpublishableEntryException.class, refused);
    assertTrue(refused.getMessage().contains("limit of 1 bytes"), refused.getMessage());
    assertEquals(1, second.next, "not sent");

    second.shutdown.shutdownCompleted(new ShutdownSignalException(true, false, null, null));
    assertEquals(Set.of(id("a")), publish(publisher, "a").confirmed());
  }

  private static ShutdownSignalException shutdownOf(String text) {
    var reason =
        new AMQP.Channel.Close.Builder().replyCode(404).replyText(text).classId(0).methodId(0);
    return new ShutdownSignalException(false, false, reason.build(), null);
  }
}
