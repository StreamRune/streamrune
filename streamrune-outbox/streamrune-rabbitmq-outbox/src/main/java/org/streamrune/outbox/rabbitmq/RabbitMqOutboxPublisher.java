package org.streamrune.outbox.rabbitmq;

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ConfirmListener;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ReturnListener;
import com.rabbitmq.client.ShutdownSignalException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentNavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxEntrySpans;
import org.streamrune.core.outbox.OutboxPublisher;
import org.streamrune.core.tracing.TraceScope;

/**
 * {@link OutboxPublisher} that delivers outbox entries to a RabbitMQ exchange.
 *
 * <p>Publishes via {@link Channel#basicPublish} with:
 *
 * <ul>
 *   <li><b>Body:</b> {@link OutboxEntry#payload()} as UTF-8 bytes
 *   <li><b>Properties:</b> persistent delivery mode, {@code application/json} content type, {@code
 *       messageId} from entry ID, {@code type} from payload type
 *   <li><b>Headers:</b> {@code X-Outbox-Entry-Id} and {@code X-Outbox-Payload-Type}
 * </ul>
 *
 * <p>Publishes with <b>publisher confirms</b>. Two delivery paths are available, sharing one
 * confirm mechanism:
 *
 * <ul>
 *   <li>{@link #publishBatch(List, Instant, OutboxEntrySpans)} — batch path (override of the
 *       default). Publishes all entries first, then awaits a single async-confirm round for the
 *       whole batch. Only broker-confirmed AND routable entries are returned in {@link
 *       BatchResult#confirmed()}; nacked, timed-out, {@code basicPublish}-failed, and
 *       unroutable-(returned) entries are returned in {@link BatchResult#failed()} and will be
 *       retried. This reduces confirm round-trips from O(N) to O(1) for a batch of N entries.
 *   <li>{@link #publish(OutboxEntry)} — single-entry path, implemented as a singleton batch. A
 *       nack, unroutable return, connection failure, or confirm timeout propagates as an exception
 *       (see the method javadoc for the exact exception-to-{@link FailureKind} mapping) so the
 *       OutboxPoller retries instead of marking the entry delivered — and <b>the channel survives
 *       every failed confirm</b>. This path deliberately never calls {@link
 *       Channel#waitForConfirmsOrDie(long)}: that method closes the channel before throwing on a
 *       nack or timeout, and a client-initiated close is never reopened by automatic recovery.
 * </ul>
 *
 * <p>A single {@link ConfirmListener} is registered on each channel the publisher uses. It settles
 * confirms against a {@link ConcurrentNavigableMap} of that channel's outstanding (unconfirmed)
 * sequence numbers plus an immutable per-batch snapshot (entry ids, {@link CountDownLatch},
 * acked/nacked sets) published through a single volatile field — the connection's confirm callback
 * thread never reads a collection the publishing thread might still be mutating.
 *
 * <p><b>Unroutable messages are retried, never dropped.</b> Every publish sets the {@code
 * mandatory} flag and a {@link ReturnListener} is registered at build time. A message the broker
 * cannot route (no queue bound to the exchange/routing key yet — e.g. a producer that started
 * before the consumer declared its queue, or a removed/mistyped binding) is <em>positively
 * acked</em> in confirm mode yet silently discarded, so a plain confirm would mark it delivered and
 * lose the integration event. With {@code mandatory=true} the broker first {@code basic.return}s
 * such a message; the return listener records its entry id, so {@link #publishBatch} moves it to
 * {@link BatchResult#failed()} (retried) instead of {@link BatchResult#confirmed()}, and {@link
 * #publish} throws — preserving the outbox's at-least-once contract until a queue is bound. The
 * failure is {@link FailureKind#TRANSPORT}: the entry waits for a binding, however long that takes,
 * and does not become {@code FAILED}. On a direct, topic or fanout exchange a missing binding meets
 * every entry alike, since the exchange and the routing key are the publisher's. A headers exchange
 * can route by {@code X-Outbox-Payload-Type}: there the entries of an unbound type wait, each with
 * its stream behind it, while others are delivered. Two things end the wait: a queue bound for
 * them, or an alternate exchange on the exchange, which takes what no binding matches.
 *
 * <p><b>A closed channel.</b> The broker closes a channel, and leaves its connection open, when a
 * message goes to an exchange that does not exist, when it is larger than the broker's {@code
 * max_message_size}, and when the user may not write to the exchange. The amqp-client's automatic
 * recovery opens channels again after a lost <em>connection</em> only, never such a one. What the
 * publisher can recover from depends on what it is built with:
 *
 * <ul>
 *   <li>{@link Builder#connection(Connection)} — the publisher opens its own channel, and opens a
 *       new one at the next publish when the broker closed it. A lost connection comes back through
 *       the client's automatic recovery, when it is on (the client's default).
 *   <li>{@link Builder#channel(Channel)} — only a lost connection, through the client's automatic
 *       recovery. A channel the broker closed stays closed: every publish fails with a {@link
 *       ChannelFailureException} that names the reason, until the application builds a new
 *       publisher or the client recovers a lost connection, which opens the channel again.
 * </ul>
 *
 * <p>Opening a channel waits for the broker's answer, up to the client's channel RPC timeout: 10
 * minutes by default, and an interrupt does not end it. The client takes no timeout per call, so
 * set {@code ConnectionFactory.setChannelRpcTimeout} on the factory of the publisher's connection,
 * for example to 30 seconds. A broker that stopped reading over a resource alarm is the case where
 * it matters: the relay, and {@code OutboxPoller.close()}, stand still for that time.
 *
 * <p>Entries whose confirm was outstanding when a channel closed fail at once with an {@link
 * FailureKind#IN_FLIGHT} failure that names the reason, and are published again after the claim
 * lease. Each channel has its own bookkeeping, so a late confirm of an old channel settles nothing
 * published on the new one.
 *
 * <p><b>Message size.</b> An entry whose payload is larger than {@link Builder#maxMessageSize(int)}
 * (16 MiB by default, the default of RabbitMQ 4; 3.13 and earlier take 128 MiB) fails alone with
 * {@link UnpublishableEntryException} and never reaches the channel. A broker with a lower limit
 * says so when it closes the channel; the publisher then applies the broker's limit until the
 * connection is lost. After raising the limit of a running broker, close the connection or restart
 * the application. A publisher built with {@link Builder#channel(Channel)} keeps the limit when the
 * connection recovers, so only a restart of the application lifts it.
 *
 * <p>The channel must be <b>owned exclusively by this publisher</b>: sharing it with other
 * producers would couple their failures and latencies to this one.
 *
 * <p><b>The channel must stay in confirm mode, with the listeners {@link Builder#build()}
 * registered, for its whole lifetime.</b> A channel of an amqp-client {@code ConnectionFactory}
 * with automatic recovery enabled (the client's default) does: recovery re-applies {@code
 * confirmSelect} and re-registers the confirm and return listeners on the recovered channel. A
 * wrapper that silently replaces a closed channel with a fresh one does not — for example a Spring
 * AMQP {@code CachingConnectionFactory} channel proxy, which also turns automatic recovery off.
 * Messages published on such a replacement are never confirmed: each would time out, stay claimed,
 * and be published again after every claim lease. The publisher therefore checks the channel before
 * every publish: a channel that reports publish sequence number 0 (not in confirm mode) fails the
 * entry with {@link NotInConfirmModeException} without publishing it, and an unchecked exception
 * from the channel before the publish fails it with {@link ChannelFailureException}; both are
 * {@link FailureKind#TRANSPORT} (nothing was handed off) and repeat on every cycle until the
 * application rebuilds the publisher on a working channel. An unchecked exception thrown by {@code
 * basicPublish} itself is returned as a failure too, never thrown out of the batch. Give the
 * publisher an amqp-client connection, or a dedicated channel of one.
 *
 * <p>Does <b>not</b> declare exchanges or queues — that is an operational concern. Does <b>not</b>
 * close the channel or the connection it was given — their lifecycle is the caller's
 * responsibility. A channel it opened itself ends with its connection.
 */
public final class RabbitMqOutboxPublisher implements OutboxPublisher {

  /**
   * Default {@link Builder#publishBlockBudget(Duration) publish-block budget} — the assumed upper
   * bound on how long a single {@link Channel#basicPublish} can block before the message is handed
   * to the broker. See {@link #inFlightHorizon()}.
   */
  public static final Duration DEFAULT_PUBLISH_BLOCK_BUDGET = Duration.ofSeconds(30);

  /** Default {@link Builder#maxMessageSize(int) message size limit}: 16 MiB. */
  public static final int DEFAULT_MAX_MESSAGE_SIZE = 16 * 1024 * 1024;

  /** What the broker says when it closes a channel over a message above its own limit. */
  private static final Pattern BROKER_SIZE_LIMIT =
      Pattern.compile("message size \\d+ is larger than (?:configured )?max size (\\d{1,9})\\b");

  /** The connection to open channels on; {@code null} when the caller supplied the channel. */
  private final Connection connection;

  private final String exchange;
  private final String routingKey;
  private final Duration confirmTimeout;
  private final Duration publishBlockBudget;

  /** In UTF-8 bytes. */
  private final int maxMessageSize;

  /** The limit the broker named on this connection; {@link Integer#MAX_VALUE} while it has not. */
  private volatile int brokerMaxMessageSize = Integer.MAX_VALUE;

  /** The channel in use. Replaced only by the publishing thread, between two batches. */
  private volatile ConfirmedChannel current;

  /**
   * One channel and the confirm bookkeeping that belongs to it. Its listeners write only here, so
   * nothing a closed channel still reports can settle an entry published on its successor.
   */
  private static final class ConfirmedChannel {
    final Channel channel;

    // seqNo -> entry id for every published-but-not-yet-settled message. The publishing thread
    // writes (register-before-publish, publish-failure rollback, timeout sweep); the connection's
    // thread reads and removes on settle, and clears it when the channel shuts down. It is the
    // single source of truth settleConfirms consults.
    final ConcurrentNavigableMap<Long, OutboxEntryId> outstanding = new ConcurrentSkipListMap<>();

    // Per-batch state, bundled in one immutable holder behind a single volatile field. One
    // volatile read gives the confirm thread a mutually consistent snapshot of (ids, latch, acked,
    // nacked) — separate volatile fields could tear across a batch boundary. publishBatch writes
    // the fully-built holder BEFORE its first basicPublish, so the volatile write happens-before
    // every confirm the batch can trigger.
    volatile Batch currentBatch;

    // Entry ids the broker RETURNED as unroutable (mandatory publish, no queue bound). The return
    // listener populates it on the connection thread; publishBatch drains it to force the entry
    // into failed() instead of confirmed(). An unroutable message is basic.return'ed BEFORE it is
    // basic.ack'ed and both are dispatched in frame order on the same channel thread, so by the
    // time a confirm settles the id is already recorded here. Membership is drained per entry as
    // the result is built, so the set does not accumulate across calls.
    final Set<OutboxEntryId> returned = ConcurrentHashMap.newKeySet();

    ConfirmedChannel(Channel channel) {
      this.channel = channel;
    }

    /**
     * The channel shut down: no confirm of what it published arrives any more. Ends the batch's
     * wait at once, and drops the sequence numbers — a channel that automatic recovery brings back
     * counts from 1 again, so an old number would stand for a new message. The confirms received
     * before the shutdown are settled by now: the connection's thread delivers both in order.
     */
    void lost(ShutdownSignalException reason) {
      Batch batch = currentBatch;
      if (batch != null) {
        batch.lost = reason;
      }
      outstanding.clear();
      if (batch != null) {
        for (long open = batch.latch.getCount(); open > 0; open--) {
          batch.latch.countDown();
        }
      }
    }
  }

  /**
   * Per-batch confirm-tracking state, immutable but for the shutdown it may end with.
   *
   * <p>{@code ids} is the complete set of entry ids in the batch, built and frozen before the first
   * publish — entry ids are known up front, unlike publish seqNos, which are handed out per message
   * right before its {@code basicPublish}. It scopes settlement: a leftover seqNo from an earlier
   * batch (e.g. abandoned by an interrupt during the confirm wait) maps to an id outside this set,
   * and its late confirm must not count down this batch's latch.
   *
   * <p>{@code acked}/{@code nacked} are concurrent sets keyed by entry id; recording an id in
   * exactly one of them exactly once guards the latch against double count-down (a retried entry
   * can settle via both its stale and its fresh seqNo).
   */
  private static final class Batch {
    final Set<OutboxEntryId> ids;
    final CountDownLatch latch;
    final Set<OutboxEntryId> acked;
    final Set<OutboxEntryId> nacked;

    /** Why the channel shut down while this was its batch; {@code null} while it did not. */
    volatile ShutdownSignalException lost;

    Batch(
        Set<OutboxEntryId> ids,
        CountDownLatch latch,
        Set<OutboxEntryId> acked,
        Set<OutboxEntryId> nacked) {
      this.ids = ids;
      this.latch = latch;
      this.acked = acked;
      this.nacked = nacked;
    }
  }

  /**
   * A {@code mandatory} message the broker returned as unroutable (no queue bound to the
   * exchange/routing key). A distinct {@link IOException} subtype so {@link #classifyFailure} can
   * name it. The bindings are the broker's and not the message's, so the entry waits for one:
   * {@link FailureKind#TRANSPORT}. The broker discarded the message, so publishing it again
   * duplicates nothing.
   */
  static final class UnroutableException extends IOException {
    UnroutableException(String message) {
      super(message);
    }
  }

  /**
   * The publish may have reached the broker but its outcome is unknown, so the claim must be held
   * ({@link FailureKind#IN_FLIGHT}). Raised in two cases. First, {@code basicPublish} threw an
   * unchecked exception other than a connection shutdown (the original is the cause): a channel
   * wrapper raises such exceptions before it reaches a channel and the amqp-client its own before
   * writing a frame, but a metrics or observation collector the client calls after writing the
   * message can throw as well, so the phase is not provable. Second, the connection/channel died
   * while {@link #publish} was <em>awaiting the broker confirm</em> — i.e. strictly after {@code
   * basicPublish} handed the message off. A distinct subtype so {@link #classifyFailure} can split
   * the two phases of the same {@link ShutdownSignalException}: raised <em>by</em> {@code
   * basicPublish} nothing was handed off and re-arming is safe ({@link FailureKind#TRANSPORT}),
   * whereas raised while waiting for the confirm the broker may already hold the message, so the
   * claim must be held for lease-reclaim ({@link FailureKind#IN_FLIGHT}) exactly as on a confirm
   * timeout. classifyFailure alone cannot tell the phases apart — both throw the same type — so the
   * phase is recorded at the throw site.
   */
  static final class UnconfirmedPublishException extends IOException {
    UnconfirmedPublishException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /**
   * The broker <b>nacked</b> the publish: its {@code basic.nack} is the broker's own report that
   * <em>it</em> could not take responsibility for the message — RabbitMQ nacks when the queue
   * process hits an internal error, or on {@code reject-publish} overflow of a length-limited queue
   * — a <b>broker-side</b> condition that sweeps whatever happens to be in flight (often with
   * {@code multiple=true}), never a verdict about one message. Message-level problems surface
   * through other channels entirely (an over-limit message or a malformed frame is a channel
   * error). A distinct {@link IOException} subtype so {@link #classifyFailure} can bin it {@link
   * FailureKind#TRANSPORT}: the nack asserts the message was NOT enqueued, so an immediate re-arm
   * cannot duplicate, and — being broker-wide-transient shaped — it must never count toward
   * terminal {@code FAILED} (binned ENTRY like a bare {@code RuntimeException}, a transient
   * broker-wide alarm would mass-terminal-FAIL the whole in-flight set in ~maxAttempts cycles:
   * permanent gaps plus the {@code FAILED}-head same-aggregate reorder). The residual trade is a
   * nack condition that never clears retrying forever — a loud stall (the poller's aggregated
   * transport WARN fires every cycle), consistent with how {@code HttpOutboxPublisher} bins a
   * 5xx/429 and {@code KafkaOutboxPublisher} a retriable broker error response.
   */
  static final class NackedPublishException extends IOException {
    NackedPublishException(String message) {
      super(message);
    }
  }

  /**
   * The channel is not in publisher-confirm mode: {@link Channel#getNextPublishSeqNo()} returned 0.
   * Raised before {@code basicPublish}, so nothing was handed off — {@link FailureKind#TRANSPORT}.
   * It means the channel this publisher was built on has been replaced by one that never had {@code
   * confirmSelect} applied (see the class javadoc); it repeats until the publisher is rebuilt on a
   * channel that keeps confirm mode.
   */
  public static final class NotInConfirmModeException extends IOException {
    NotInConfirmModeException(String message) {
      super(message);
    }
  }

  /**
   * There was no working channel before this entry was published: the broker closed the channel the
   * publisher was built with, a new one could not be opened, or the channel failed with an
   * unchecked exception other than a connection shutdown — typically a channel wrapper that could
   * not obtain a working channel, which fails the first call of a publish. Also reported for the
   * entries of a batch that were not attempted because {@code basicPublish} failed that way for an
   * earlier entry. The original exception is the cause. Nothing was handed off — {@link
   * FailureKind#TRANSPORT}.
   */
  public static final class ChannelFailureException extends IOException {
    ChannelFailureException(String message, Throwable cause) {
      super(message, cause);
    }
  }

  /**
   * The entry cannot be published at all: its id (the AMQP {@code message-id}) or its payload type
   * (the AMQP {@code type}) is longer than the protocol's short-string limit of 255 UTF-8 bytes, or
   * its payload is larger than {@link Builder#maxMessageSize(int)}. The entry never reaches the
   * channel — the broker would close the channel over the payload, and the amqp-client would reject
   * it only after taking its publish sequence number, leaving the channel's numbering ahead of the
   * broker's confirms for the rest of its life. Also reported for a payload the broker refused by a
   * lower limit of its own. A property of the message: {@link FailureKind#ENTRY}.
   */
  public static final class UnpublishableEntryException extends IllegalArgumentException {
    UnpublishableEntryException(String message) {
      super(message);
    }
  }

  /** The AMQP short-string limit, in UTF-8 bytes. */
  private static final int SHORT_STRING_MAX_BYTES = 255;

  private static final String NOT_IN_CONFIRM_MODE = "not in publisher-confirm mode";

  /** Whether {@code value} is longer than an AMQP short string allows. */
  private static boolean exceedsShortString(String value) {
    // A UTF-16 code unit encodes to at most 3 UTF-8 bytes, so 85 characters always fit.
    return value.length() > SHORT_STRING_MAX_BYTES / 3
        && value.getBytes(StandardCharsets.UTF_8).length > SHORT_STRING_MAX_BYTES;
  }

  private RabbitMqOutboxPublisher(Builder builder) {
    this.connection = builder.connection;
    this.exchange = builder.exchange;
    this.routingKey = builder.routingKey;
    this.confirmTimeout = builder.confirmTimeout;
    this.publishBlockBudget = builder.publishBlockBudget;
    this.maxMessageSize = builder.maxMessageSize;
  }

  /**
   * Puts {@code channel} into confirm mode, registers the listeners and makes it the channel in
   * use.
   */
  private void use(Channel channel) throws IOException {
    channel.confirmSelect();
    if (channel.getNextPublishSeqNo() <= 0) {
      throw new IllegalStateException(
          "RabbitMQ channel is "
              + NOT_IN_CONFIRM_MODE
              + " after confirmSelect() (publish sequence number 0); pass the publisher a"
              + " plain amqp-client channel or connection");
    }
    var next = new ConfirmedChannel(channel);
    channel.addConfirmListener(
        new ConfirmListener() {
          @Override
          public void handleAck(long deliveryTag, boolean multiple) {
            settleConfirms(next, deliveryTag, multiple, true);
          }

          @Override
          public void handleNack(long deliveryTag, boolean multiple) {
            settleConfirms(next, deliveryTag, multiple, false);
          }
        });
    channel.addReturnListener(
        (replyCode, replyText, exchangeName, rKey, properties, body) ->
            handleReturn(next, properties));
    channel.addShutdownListener(
        reason -> {
          noteBrokerSizeLimit(reason);
          next.lost(reason);
        });
    current = next;
  }

  /**
   * Opens a new channel when the publisher opens its own and the broker closed the last one. Does
   * nothing while the connection is down: automatic recovery brings the channel back with it. The
   * connection is asked first, since a recovered one reads open only once its channels are.
   *
   * @return why no channel could be opened, or {@code null}
   */
  private Exception reopenIfClosed() {
    if (connection == null || !connection.isOpen() || current.channel.isOpen()) {
      return null;
    }
    try {
      // The closed channel is not aborted: its number is free, so another channel of the connection
      // may have it by now, and abort() would take that one out of automatic recovery. A new
      // channel under the same number takes its place there; under another number, the closed one
      // would come back beside it with the next recovery, used by nobody.
      Channel sameNumber = connection.createChannel(current.channel.getChannelNumber());
      use(sameNumber != null ? sameNumber : openChannel(connection));
      return null;
    } catch (IOException | RuntimeException e) {
      return new ChannelFailureException("could not open a new RabbitMQ channel: " + e, e);
    }
  }

  private static Channel openChannel(Connection connection) throws IOException {
    Channel channel = connection.createChannel();
    if (channel == null) {
      throw new IOException("the RabbitMQ connection has no free channel number");
    }
    return channel;
  }

  /**
   * Publishes one entry via the shared batch confirm path — {@link #publishBatch(List, Instant,
   * OutboxEntrySpans)} with a singleton list and no deadline — and maps the entry's outcome back
   * onto this method's throw-to-retry contract:
   *
   * <ul>
   *   <li>broker-confirmed and routable — returns normally;
   *   <li>broker nack — throws {@link NackedPublishException}, classified {@link
   *       FailureKind#TRANSPORT} (non-counting: the broker reported the message NOT enqueued — a
   *       broker-side condition, so re-arming cannot duplicate and a broker-wide alarm can never
   *       mass-terminal-FAIL the backlog), exactly matching {@link #publishBatch};
   *   <li>unroutable ({@code basic.return}ed) — throws {@link UnroutableException} ({@link
   *       FailureKind#TRANSPORT}: the entry waits for a binding);
   *   <li>confirm timeout — throws {@link TimeoutException} ({@link FailureKind#IN_FLIGHT}: the
   *       broker may already hold the message, so the claim is held for lease-reclaim);
   *   <li>channel or connection closed before the confirm — throws {@link
   *       UnconfirmedPublishException} carrying the close reason, at once and not after the confirm
   *       timeout: the confirm can never arrive, and the broker may hold the message ({@link
   *       FailureKind#IN_FLIGHT});
   *   <li>{@code basicPublish} failure — rethrows the original {@link IOException}/{@link
   *       ShutdownSignalException}: nothing was handed off, pre-hand-off {@link
   *       FailureKind#TRANSPORT}. A channel of the caller's that the broker closed is reported as
   *       {@link ChannelFailureException}, as is a new channel that could not be opened;
   *   <li>channel not in confirm mode — throws {@link NotInConfirmModeException} without
   *       publishing; an unchecked exception from the channel before the publish — throws {@link
   *       ChannelFailureException} caused by it; both pre-hand-off {@link FailureKind#TRANSPORT};
   *       an unchecked exception from {@code basicPublish} itself — throws {@link
   *       UnconfirmedPublishException} caused by it ({@link FailureKind#IN_FLIGHT}: whether the
   *       message was written is not provable);
   *   <li>id or payload type longer than an AMQP short string, or payload larger than {@link
   *       Builder#maxMessageSize(int)} — throws {@link UnpublishableEntryException} without
   *       touching the channel ({@link FailureKind#ENTRY});
   *   <li>interrupted — restores the interrupt flag and throws {@link InterruptedException}.
   * </ul>
   *
   * <p><b>The channel survives every failed confirm</b>. Waiting with {@link
   * Channel#waitForConfirmsOrDie(long)} would not do: it — verified against amqp-client 5.25.0 —
   * <em>closes the channel before throwing</em> on a nack ({@code close(200, "NACKS RECEIVED")} +
   * {@code IOException("nacks received")}) or a confirm timeout ({@code close(406, "TIMEOUT WAITING
   * FOR ACK")}). A client-initiated close is never reopened by automatic connection recovery, so
   * every subsequent publish on this publisher failed with {@code AlreadyClosedException} —
   * classified {@link FailureKind#TRANSPORT}, non-counting, retried forever — permanently stalling
   * the whole outbox backlog behind what logs reported as a transient broker outage. (The nack
   * itself IS non-counting TRANSPORT — see {@link NackedPublishException} — but the dead channel
   * turned one broker verdict into a permanent stall of everything after it.) Delegating to the
   * batch path removes the second, channel-killing confirm mechanism entirely: both SPI paths share
   * one listener-based settlement with per-entry attribution ({@link
   * Channel#waitForConfirms(long)}'s nack flag is channel-global and reset-on-read, so a late nack
   * from a previous timed-out publish would be misattributed to the current entry).
   *
   * <p>Same threading contract as {@link #publishBatch}: one publisher, one owning thread.
   */
  @Override
  public void publish(OutboxEntry entry) throws Exception {
    // An interrupted confirm wait comes back as this entry failed with the InterruptedException
    // (flag restored by publishBatch), which the `throw failure` below surfaces unchanged.
    BatchResult result = publishBatch(List.of(entry), null, OutboxEntrySpans.NONE);
    if (result.confirmed().contains(entry.id())) {
      return;
    }
    Exception failure = result.failed().get(entry.id());
    if (failure == null) {
      // Neither bucket: with a null deadline, publishBatch leaves an entry unattempted only when
      // the calling thread was already interrupted before its publish — nothing was handed off.
      // Keep the flag set and honor the SPI contract with the checked exception.
      if (Thread.currentThread().isInterrupted()) {
        throw new InterruptedException(
            "interrupted before the publish was attempted: " + entry.id().value());
      }
      // Defensive: publishBatch guarantees every attempted entry lands in exactly one bucket.
      throw new IllegalStateException(
          "publishBatch returned no outcome for entry " + entry.id().value());
    }
    Channel channel = current.channel;
    if (failure instanceof TimeoutException && !channel.isOpen()) {
      // The confirm wait timed out AND the channel is dead: the confirm can never arrive because
      // the connection died after basicPublish handed the message off — the broker may already
      // hold it. Report the post-hand-off phase precisely so classifyFailure keeps the claim
      // (IN_FLIGHT) with the actionable close reason as cause, instead of a bare timeout.
      ShutdownSignalException closeReason = channel.getCloseReason();
      throw new UnconfirmedPublishException(
          "RabbitMQ connection lost while awaiting the publisher confirm for "
              + entry.id().value()
              + " — the message may already be enqueued",
          closeReason != null ? closeReason : failure);
    }
    throw failure;
  }

  /**
   * Publishes all entries, then awaits a single batch of async broker confirms.
   *
   * <p>For each entry: captures the next publish sequence number, registers it in the outstanding
   * map, then calls {@code basicPublish}. If the channel fails for any entry — {@code basicPublish}
   * throws (an unchecked exception other than a shutdown as {@link UnconfirmedPublishException}),
   * an unchecked exception before it ({@link ChannelFailureException}), or the channel is not in
   * confirm mode ({@link NotInConfirmModeException}, checked before publishing) — that entry and
   * all subsequent unpublished entries are placed in {@link BatchResult#failed()}; no exception
   * escapes. An entry whose id or payload type exceeds an AMQP short string, or whose payload
   * exceeds {@link Builder#maxMessageSize(int)}, is failed alone with {@link
   * UnpublishableEntryException} and never reaches the channel.
   *
   * <p>When the channel shuts down during the batch, the wait ends at once: published entries whose
   * confirm did not arrive fail with {@link UnconfirmedPublishException} naming the close reason,
   * and the entries after them are not published.
   *
   * <p>After publishing, waits up to {@code confirmTimeout} for the broker to ack or nack every
   * sequence number in the batch. Acked entries go to {@link BatchResult#confirmed()}; nacked or
   * timed-out entries go to {@link BatchResult#failed()}.
   *
   * <p>If the calling thread is interrupted during the confirm wait, the method stops waiting and
   * returns what is known: entries the broker already acked are confirmed, nacked or unroutable
   * ones failed as usual, and every published entry still unsettled is failed with the {@link
   * InterruptedException} — the broker may already hold it, so the {@code OutboxPoller} keeps its
   * claim until the lease expires. The interrupt flag is left set. Entries not yet published when
   * the interrupt was seen are in neither bucket.
   *
   * <p>The confirm wait is bounded by the deadline as well: at most {@code min(confirmTimeout, time
   * until deadline)}. Bounding the confirm wait by the deadline keeps a slow broker from holding
   * the claim past its lease: entries unconfirmed by the deadline are returned in {@link
   * BatchResult#failed()} (retried) exactly as on a confirm timeout, and — being already published
   * — are at-least-once safe. A {@code null} deadline preserves the full {@code confirmTimeout}
   * wait.
   *
   * <p>Each entry's hand-off ({@code basicPublish}) runs inside the scope {@code
   * spans.start(entry)} returns; a hand-off that fails records the error on it. The confirm wait is
   * shared by the batch and is not part of any entry's span.
   *
   * @param entries the entries to deliver; must not be null; may be empty
   * @param deadline the instant by which the confirm wait must end; {@code null} for no deadline
   * @param spans starts the span of each entry's hand-off
   * @return the per-entry outcome
   */
  @Override
  public BatchResult publishBatch(
      List<OutboxEntry> entries, Instant deadline, OutboxEntrySpans spans) {
    if (entries.isEmpty()) {
      return new BatchResult(Set.of(), Map.of());
    }
    var failed = new LinkedHashMap<OutboxEntryId, Exception>();
    Exception noChannel = reopenIfClosed();
    if (noChannel != null) {
      for (OutboxEntry entry : entries) {
        failed.put(entry.id(), noChannel);
      }
      return new BatchResult(Set.of(), failed);
    }
    ConfirmedChannel on = current;
    Batch batch = startBatch(on, entries);
    List<OutboxEntry> published = publishAll(on, entries, deadline, spans, batch, failed);
    if (!published.isEmpty()) {
      awaitConfirms(on, published, deadline, batch, failed);
    }
    return batchResult(on, published, batch.acked, failed);
  }

  /** Sets up the per-batch tracking of {@code entries}, before the first of them is published. */
  private Batch startBatch(ConfirmedChannel on, List<OutboxEntry> entries) {
    // The batch's entry ids are all known up front, so the scoping set is built complete and
    // frozen BEFORE the first publish — the confirm thread never reads a collection this thread
    // is still mutating. (Publish seqNos cannot be pre-collected the same way:
    // getNextPublishSeqNo() must be called per message right before its basicPublish.)
    HashSet<OutboxEntryId> idsInBatch = HashSet.newHashSet(entries.size());
    for (OutboxEntry entry : entries) {
      idsInBatch.add(entry.id());
      // Mirror publish(): drain any stale return marker for this id BEFORE publishing, so the
      // post-confirm `returned` check only ever observes a basic.return produced by THIS batch. A
      // late return from a prior timed-out attempt of the same id would otherwise spuriously fail
      // an entry the broker delivers this time (one needless retry of an already-delivered entry).
      on.returned.remove(entry.id());
    }
    Set<OutboxEntryId> acked = Collections.newSetFromMap(new ConcurrentHashMap<>());
    Set<OutboxEntryId> nacked = Collections.newSetFromMap(new ConcurrentHashMap<>());
    var latch = new CountDownLatch(entries.size());
    // Single volatile write of the fully-built holder: happens-before every basicPublish below,
    // so every confirm this batch can trigger observes a consistent snapshot.
    Batch batch = new Batch(Set.copyOf(idsInBatch), latch, acked, nacked);
    on.currentBatch = batch;
    return batch;
  }

  /**
   * Hands every entry to the channel, in order, recording each failure in {@code failed} and
   * counting down the batch's latch for every entry no confirm will arrive for.
   *
   * @return the entries {@code basicPublish} accepted, in order
   */
  private List<OutboxEntry> publishAll(
      ConfirmedChannel on,
      List<OutboxEntry> entries,
      Instant deadline,
      OutboxEntrySpans spans,
      Batch batch,
      Map<OutboxEntryId, Exception> failed) {
    CountDownLatch latch = batch.latch;
    List<OutboxEntry> published = new ArrayList<>(entries.size());
    Exception publishError = null;
    boolean stopPublishing = false;
    for (OutboxEntry entry : entries) {
      // Bound the PUBLISH loop by the deadline (and honor a shutdown
      // interrupt), symmetric with the confirm wait in awaitConfirms and with the default
      // publishSequentially.
      // basicPublish blocks the calling thread while the broker is flow-controlled (a memory/disk
      // alarm); without this check the loop would keep attempting past the claim lease, so a second
      // relay would reclaim and re-publish the tail — a duplicate plus a same-aggregate reorder,
      // and A's poll thread stuck in basicPublish would also time out close()'s join. Once the
      // deadline is reached (or the thread is interrupted for shutdown), stop attempting: count
      // each remaining entry's latch slot down (no confirm will arrive for an unpublished entry)
      // and leave it in NEITHER bucket: nothing was handed off, so the poller releases it.
      if (!stopPublishing && publishError == null && publishWindowClosed(deadline)) {
        stopPublishing = true;
      }
      if (stopPublishing) {
        latch.countDown(); // not attempted; left in neither bucket for the poller to release
        continue;
      }
      if (publishError != null) {
        // Channel is dead after a publish failure; fail remaining entries with the same cause
        failed.put(entry.id(), publishError);
        latch.countDown(); // account for this entry in the latch
        continue;
      }
      Exception failure = handOffInItsSpan(on, batch, entry, spans);
      if (failure == null) {
        published.add(entry);
        continue;
      }
      failed.put(entry.id(), failure);
      latch.countDown(); // no confirm will arrive for this entry
      publishError = failureOfTheRemainingEntries(failure);
    }
    return published;
  }

  /** Whether the publish deadline is reached or the thread is interrupted for shutdown. */
  private static boolean publishWindowClosed(Instant deadline) {
    return (deadline != null && !Instant.now().isBefore(deadline))
        || Thread.currentThread().isInterrupted();
  }

  /** {@link #handOff Hands off} {@code entry} inside its span, recording the outcome on it. */
  private Exception handOffInItsSpan(
      ConfirmedChannel on, Batch batch, OutboxEntry entry, OutboxEntrySpans spans) {
    TraceScope scope = spans.start(entry);
    Exception failure;
    try {
      failure = handOff(on, batch, entry);
      if (failure == null) {
        scope.recordSuccess();
      } else {
        scope.recordError(failure);
      }
    } finally {
      scope.close();
    }
    return failure;
  }

  /**
   * The failure every entry after one whose hand-off failed with {@code failure} is failed with
   * unattempted, or {@code null} when the channel is untouched and the next entry is attempted.
   */
  private static Exception failureOfTheRemainingEntries(Exception failure) {
    if (failure instanceof UnconfirmedPublishException) {
      // basicPublish threw an unchecked exception: this entry is held, but the entries after it
      // are never attempted on the failed channel, which is provably before any hand-off.
      return new ChannelFailureException(
          "not published: the RabbitMQ channel failed an earlier publish of this batch",
          failure.getCause());
    }
    if (!(failure instanceof UnpublishableEntryException)) {
      // The channel itself failed (only an over-long entry leaves it untouched): cascade the
      // same cause to every remaining entry instead of attempting each on a dead channel.
      return failure;
    }
    return null;
  }

  /**
   * Waits for the broker to settle every published entry, failing in {@code failed} each one it did
   * not settle by the timeout, the deadline or an interrupt.
   */
  private void awaitConfirms(
      ConfirmedChannel on,
      List<OutboxEntry> published,
      Instant deadline,
      Batch batch,
      Map<OutboxEntryId, Exception> failed) {
    try {
      // Never wait past the poller's publish deadline (which is < the claim lease), so a
      // slow broker cannot hold the claim until a second relay reclaims and re-delivers. Floor at
      // 0 — an already-passed deadline degrades to a non-blocking poll of what has settled.
      long confirmWaitMillis = confirmTimeout.toMillis();
      if (deadline != null) {
        confirmWaitMillis =
            Math.clamp(Duration.between(Instant.now(), deadline).toMillis(), 0L, confirmWaitMillis);
      }
      boolean settled = batch.latch.await(confirmWaitMillis, TimeUnit.MILLISECONDS);
      if (batch.lost != null) {
        failLost(on, published, batch, failed);
      } else if (!settled) {
        failTimedOut(on, published, batch, failed);
      }
    } catch (InterruptedException e) {
      // Shutdown during the confirm wait: keep what the broker already settled (the poller must
      // record those acks before it stops) and report every unsettled published entry with the
      // interruption, which the poller holds as in flight. The caller builds the result as usual.
      Thread.currentThread().interrupt();
      for (OutboxEntry entry : published) {
        if (isUnsettled(batch, entry.id())) {
          failed.put(entry.id(), e);
        }
      }
    }
  }

  /**
   * The channel shut down: every published entry not settled by now stays unconfirmed. The broker
   * may hold it, so it fails as in flight — unless the broker closed the channel over a message
   * size, and the entry is above the limit it named: that one it can never take.
   */
  private void failLost(
      ConfirmedChannel on,
      List<OutboxEntry> published,
      Batch batch,
      Map<OutboxEntryId, Exception> failed) {
    ShutdownSignalException reason = batch.lost;
    int limit = sizeLimitNamedIn(reason);
    for (OutboxEntry entry : published) {
      if (!isUnsettled(batch, entry.id())) {
        continue;
      }
      int size = limit < Integer.MAX_VALUE ? payloadOf(entry).length : 0;
      failed.put(
          entry.id(),
          size > limit
              ? tooLarge(size, limit)
              : new UnconfirmedPublishException(
                  "RabbitMQ channel closed while awaiting the publisher confirm for "
                      + entry.id().value()
                      + " — the message may already be enqueued: "
                      + reason.getMessage(),
                  reason));
    }
    // A sequence number registered while the channel shut down may have missed the clean-up.
    on.outstanding.values().removeIf(batch.ids::contains);
  }

  /**
   * Keeps the limit the broker named when it closed the channel over a message size, so the next
   * such message does not cost another channel. The limit is forgotten with the connection: the
   * broker behind the next one may have another.
   */
  private void noteBrokerSizeLimit(ShutdownSignalException reason) {
    int limit = sizeLimitNamedIn(reason);
    if (limit < Integer.MAX_VALUE || reason.isHardError()) {
      brokerMaxMessageSize = limit;
    }
  }

  /** The message size limit in the broker's reason, or {@link Integer#MAX_VALUE}. */
  private static int sizeLimitNamedIn(ShutdownSignalException reason) {
    Matcher limit = BROKER_SIZE_LIMIT.matcher(String.valueOf(reason.getMessage()));
    return limit.find() ? Integer.parseInt(limit.group(1)) : Integer.MAX_VALUE;
  }

  private static UnpublishableEntryException tooLarge(int size, int limit) {
    return new UnpublishableEntryException(
        "outbox payload of "
            + size
            + " bytes is larger than the message size limit of "
            + limit
            + " bytes");
  }

  private static byte[] payloadOf(OutboxEntry entry) {
    return entry.payload().getBytes(StandardCharsets.UTF_8);
  }

  /**
   * Timeout: every published entry not settled by now is unconfirmed. Marks it failed and sweeps
   * its seqNo(s) out of {@code outstanding} by id -> seq reverse lookup, so a late confirm finds
   * nothing to settle (the Batch.ids gate in settleConfirms is the second line of defense should a
   * confirm race this sweep).
   */
  private void failTimedOut(
      ConfirmedChannel on,
      List<OutboxEntry> published,
      Batch batch,
      Map<OutboxEntryId, Exception> failed) {
    var timedOut = new HashSet<OutboxEntryId>();
    for (OutboxEntry entry : published) {
      if (isUnsettled(batch, entry.id())) {
        failed.put(entry.id(), new TimeoutException("broker did not confirm within timeout"));
        timedOut.add(entry.id());
      }
    }
    // Weakly consistent removeIf tolerates a settle racing this sweep; it also clears any
    // stale seqNo a retried id may have left behind in an earlier abandoned batch.
    on.outstanding.values().removeIf(timedOut::contains);
  }

  /** Whether the broker has neither acked nor nacked {@code id} in {@code batch}. */
  private static boolean isUnsettled(Batch batch, OutboxEntryId id) {
    return !batch.acked.contains(id) && !batch.nacked.contains(id);
  }

  /** The outcome of every published entry: confirmed when acked, otherwise failed. */
  private BatchResult batchResult(
      ConfirmedChannel on,
      List<OutboxEntry> published,
      Set<OutboxEntryId> acked,
      LinkedHashMap<OutboxEntryId, Exception> failed) {
    var confirmed = new LinkedHashSet<OutboxEntryId>();
    for (OutboxEntry entry : published) {
      // The broker positively ACKs an unroutable mandatory message (so it
      // would otherwise land in confirmed()), but it also basic.return'ed it first — recorded in
      // `returned`. Such an entry was never enqueued, so it must be FAILED (retried), not
      // confirmed. The return precedes the ack in frame order, so by now it is reliably visible.
      // Drain per id so the set does not accumulate across batches.
      if (on.returned.remove(entry.id())) {
        failed.putIfAbsent(
            entry.id(),
            new UnroutableException(
                "RabbitMQ returned message as unroutable (no queue bound to routing key '"
                    + routingKey
                    + "' on exchange '"
                    + exchange
                    + "' takes payload type '"
                    + entry.payloadType()
                    + "'); the entry waits until a queue is bound for it or the exchange has an"
                    + " alternate exchange: "
                    + entry.id().value()));
      } else if (acked.contains(entry.id())) {
        confirmed.add(entry.id());
        // The confirm may have raced the timeout sweep and been recorded just after the sweep
        // marked this entry failed — the ack wins; an entry must never appear in both buckets.
        failed.remove(entry.id());
      } else if (!failed.containsKey(entry.id())) {
        // Nacked but not already in failed (the nack handler added it to the batch's nacked set).
        // Typed so classifyFailure bins it non-counting TRANSPORT — a nack
        // is the broker failing to enqueue (broker-side, often a multiple=true fleet sweep), not a
        // verdict about this message; a bare RuntimeException fell through to the counting bin and
        // let a transient broker-wide alarm mass-terminal-FAIL the in-flight set.
        failed.put(
            entry.id(), new NackedPublishException("broker nacked message: " + entry.id().value()));
      }
    }
    return new BatchResult(confirmed, failed);
  }

  /**
   * Hands one entry to the channel. Returns {@code null} once {@code basicPublish} returned (the
   * entry's sequence number stays registered in {@code outstanding} for its confirm), or the
   * failure with nothing left registered: {@link UnpublishableEntryException} (the channel was not
   * touched), {@link NotInConfirmModeException} or {@link ChannelFailureException} (nothing was
   * published), the {@link IOException}/{@link ShutdownSignalException} {@code basicPublish} threw
   * or the shutdown the batch met before this entry (nothing was handed off), or an {@link
   * UnconfirmedPublishException} caused by any other unchecked exception it threw.
   */
  private Exception handOff(ConfirmedChannel on, Batch batch, OutboxEntry entry) {
    if (exceedsShortString(entry.id().value())) {
      return new UnpublishableEntryException(
          "outbox entry id is longer than the 255 UTF-8 bytes an AMQP message-id allows");
    }
    if (exceedsShortString(entry.payloadType())) {
      return new UnpublishableEntryException(
          "outbox payload type is longer than the 255 UTF-8 bytes an AMQP type allows");
    }
    byte[] payload = payloadOf(entry);
    int limit = Math.min(maxMessageSize, brokerMaxMessageSize);
    if (payload.length > limit) {
      return tooLarge(payload.length, limit);
    }
    ShutdownSignalException lost = batch.lost;
    if (lost != null) {
      // Automatic recovery may have the channel back by now. The batch still ends here: its wait
      // is over, so a confirm of this entry would find no one.
      return lost;
    }
    Channel channel = on.channel;
    long seq;
    try {
      seq = channel.getNextPublishSeqNo();
    } catch (ShutdownSignalException e) {
      return e;
    } catch (RuntimeException e) {
      return new ChannelFailureException("RabbitMQ channel failed before publishing: " + e, e);
    }
    if (seq <= 0) {
      // Publishing anyway would deliver a message whose confirm never arrives: it would time out,
      // stay claimed and be published again after every claim lease.
      return new NotInConfirmModeException(
          "RabbitMQ channel is "
              + NOT_IN_CONFIRM_MODE
              + " (publish sequence number 0) — it was replaced by a channel"
              + " without confirmSelect; nothing was published. Build the publisher on a"
              + " channel that keeps confirm mode, such as one of an auto-recovering amqp-client"
              + " connection");
    }
    // Register in outstanding BEFORE basicPublish so a confirm arriving on the connection thread
    // during or immediately after the publish always finds its seqNo registered.
    on.outstanding.put(seq, entry.id());
    try {
      channel.basicPublish(
          exchange,
          routingKey,
          // mandatory: an unroutable message is RETURNED (see the ReturnListener in build())
          true,
          buildProperties(entry),
          payload);
      return null;
    } catch (IOException | ShutdownSignalException e) {
      // basicPublish fails either with a checked IOException or, when the channel/connection is
      // already closed (broker restart, prior missing-exchange publish, a network blip mid
      // auto-recovery), an unchecked AlreadyClosedException (a ShutdownSignalException). Undo the
      // seq registration so it cannot linger in `outstanding` forever (no confirm will arrive for
      // a publish that failed, and after channel recreation the seq counter resets so a later
      // `multiple` ack never sweeps the stale seq).
      on.outstanding.remove(seq);
      return connection == null && isClosedByTheBroker(e) ? notReopened(e) : e;
    } catch (RuntimeException e) {
      // Any other unchecked failure, returned as a per-entry outcome so the batch result stays
      // complete. Whether the message was written is not provable (see
      // UnconfirmedPublishException), so the claim is held. Its seq is unregistered all the same:
      // the entry is settled as failed here, and a late confirm must not count its latch slot
      // down a second time.
      on.outstanding.remove(seq);
      return new UnconfirmedPublishException(
          "RabbitMQ channel failed the publish with "
              + e
              + " — the message may have been handed off",
          e);
    }
  }

  /** Whether the channel was closed on its own, by the broker, with the connection left open. */
  private static boolean isClosedByTheBroker(Exception e) {
    return e instanceof ShutdownSignalException shutdown
        && !shutdown.isHardError()
        && !shutdown.isInitiatedByApplication();
  }

  private static ChannelFailureException notReopened(Exception e) {
    return new ChannelFailureException(
        "the broker closed the RabbitMQ channel, and a channel passed to channel(...) is not opened"
            + " again; build the publisher with connection(...) to have it open a new one: "
            + e.getMessage(),
        e);
  }

  /**
   * Package-private for testing: the number of published-but-not-yet-settled sequence numbers still
   * registered in {@code outstanding}. A regression must leave this at zero once a batch has fully
   * settled — a leaked entry (e.g. a {@code basicPublish} throw that never removed its seq) shows
   * up here as a non-zero residual.
   */
  int outstandingSize() {
    return current.outstanding.size();
  }

  /**
   * Classifies a delivery failure for the poller's retry accounting, by <b>hand-off phase</b>. A
   * <em>pre</em>-hand-off connection loss ({@link ShutdownSignalException}, including {@code
   * AlreadyClosedException}) or a bare {@code basicPublish} {@link IOException} means the message
   * never reached the broker: a broker-wide {@link FailureKind#TRANSPORT} outage, re-armed
   * immediately and retried forever so a broker restart never terminal-fails the backlog. A broker
   * {@link NackedPublishException nack} is {@code TRANSPORT} too: the broker's own report that
   * <em>it</em> could not enqueue the message — a broker-side condition (queue-process error,
   * {@code reject-publish} overflow) that sweeps whatever is in flight, and a definitive "not
   * enqueued", so re-arming cannot duplicate. A <em>post</em>-hand-off failure — a confirm-wait
   * {@link java.util.concurrent.TimeoutException}, or an {@link UnconfirmedPublishException} (the
   * connection died while awaiting the confirm) — leaves a message the broker may already hold:
   * {@link FailureKind#IN_FLIGHT}, so the claim is held and only lease-reclaim redelivers; an
   * {@link UnconfirmedPublishException} also wraps an unchecked exception thrown by {@code
   * basicPublish}, whose phase is not provable. A {@link NotInConfirmModeException} or {@link
   * ChannelFailureException} is raised before anything was handed off, and an {@link
   * UnroutableException} (no queue bound) is the broker's word that it kept nothing: {@code
   * TRANSPORT}, so the entries wait until the channel or the binding is back. An {@link
   * UnpublishableEntryException} (an over-long id or payload type, a payload above the size limit)
   * is the per-{@link FailureKind#ENTRY} rejection that counts toward terminal {@code FAILED}. The
   * whole cause chain is inspected, and every {@code IOException} subtype is tested before its
   * supertype.
   */
  @Override
  public FailureKind classifyFailure(Exception failure) {
    // Bounded walk (depth 50) so a self-referential/cyclic cause chain
    // terminates instead of spinning forever, matching EventReadPath.hasCryptoCause.
    Throwable c = failure;
    for (int depth = 0; c != null && depth < 50; depth++, c = c.getCause()) {
      if (c instanceof UnpublishableEntryException) {
        return FailureKind.ENTRY;
      }
      if (c instanceof UnroutableException) {
        // A binding is missing, for every entry or, on a headers exchange, for those of one type:
        // counting it would walk all of them to FAILED.
        return FailureKind.TRANSPORT;
      }
      if (c instanceof NotInConfirmModeException || c instanceof ChannelFailureException) {
        // Raised before basicPublish handed anything off. Explicit, like the nack below, so the
        // classification never depends on the order of the supertype branches.
        return FailureKind.TRANSPORT;
      }
      if (c instanceof UnconfirmedPublishException) {
        // Post-hand-off connection loss: same hazard as the confirm timeout below, and it must be
        // tested before the ShutdownSignalException/IOException clause, which would otherwise
        // classify its own wrapped cause (and its IOException supertype) as pre-hand-off TRANSPORT.
        return FailureKind.IN_FLIGHT;
      }
      if (c instanceof NackedPublishException) {
        // The broker reported the message NOT enqueued — a broker-side
        // condition, never a property of the message. Non-counting, safe to re-arm. Explicit
        // (rather than leaning on the IOException supertype clause below) so the classification
        // survives any future reordering of the supertype branches.
        return FailureKind.TRANSPORT;
      }
      if (c instanceof TimeoutException) {
        // A confirm timeout means the message was already published (handed off)
        // but not yet confirmed — the broker may still deliver it. Do not release the claim; only
        // lease-reclaim may redeliver, after the in-flight publish resolves.
        return FailureKind.IN_FLIGHT;
      }
      if (c instanceof ShutdownSignalException || c instanceof IOException) {
        // basicPublish threw: the message was NOT handed off — safe to re-arm (no in-flight
        // message).
        return FailureKind.TRANSPORT;
      }
    }
    // Anything unrecognized counts toward the ladder.
    return FailureKind.ENTRY;
  }

  /**
   * In-flight horizon = {@link Builder#publishBlockBudget(Duration) publishBlockBudget} + {@code
   * confirmTimeout}.
   *
   * <p>The horizon is measured from the moment an attempt <b>starts</b> — that is what the {@code
   * OutboxPoller} gates attempt starts against ({@code lease - horizon}) and what its {@code
   * build()} guard compares the claim lease to — so it must span every phase in which a message can
   * still reach the broker. A RabbitMQ attempt has two, exactly like Kafka's {@code max.block.ms +
   * delivery.timeout.ms}:
   *
   * <ol>
   *   <li><b>Pre-hand-off ({@code publishBlockBudget}).</b> {@link Channel#basicPublish} writes the
   *       frames to the socket synchronously and the AMQP client applies <b>no timeout</b> to that
   *       write. While the broker is flow-controlled — a memory/disk high-watermark alarm issues
   *       {@code connection.blocked} and the broker stops reading the socket, or the broker is
   *       simply slower than the producer and TCP backpressure fills the send buffer — the calling
   *       thread parks inside {@code basicPublish} for as long as the condition lasts. Nothing is
   *       handed off yet and no confirm is pending, so {@code confirmTimeout} bounds none of it,
   *       and neither does the loop: that check runs <em>before</em> each publish, never during
   *       one.
   *   <li><b>Post-hand-off ({@code confirmTimeout}).</b> The published-but-unconfirmed window. A
   *       confirm timeout is the {@link FailureKind#IN_FLIGHT} case: the message reached the broker
   *       and may still be delivered.
   * </ol>
   *
   * <p>Reporting only phase 2 would understate the horizon by the whole of phase 1, so a lease
   * sized just above {@code confirmTimeout} passed the poller's {@code build()} guard and was still
   * short enough for a second relay to reclaim and re-publish an entry whose first publish was
   * merely buffered — a duplicate <b>and</b> a same-aggregate reorder, the one thing the ordering
   * contract forbids.
   *
   * <p><b>{@code publishBlockBudget} is an assumption, not an enforcement</b> — the AMQP client
   * offers no per-publish timeout to enforce it with. The one client-side mechanism that genuinely
   * bounds phase 1 is NIO mode: {@code ConnectionFactory.useNio()} with {@code
   * NioParams.setWriteEnqueuingTimeoutInMs(...)} makes an over-long write throw instead of park
   * (and that throw is already classified {@link FailureKind#TRANSPORT} — nothing was handed off,
   * so re-arming cannot duplicate). Size the budget at or above that timeout; on blocking-IO
   * connections size it at or above the longest broker alarm you are prepared to ride out, and
   * treat the claim lease as the real backstop.
   */
  @Override
  public Duration inFlightHorizon() {
    return publishBlockBudget.plus(confirmTimeout);
  }

  private AMQP.BasicProperties buildProperties(OutboxEntry entry) {
    return new AMQP.BasicProperties.Builder()
        .contentType("application/json")
        .deliveryMode(2)
        .messageId(entry.id().value())
        .type(entry.payloadType())
        .headers(
            Map.of(
                "X-Outbox-Entry-Id", entry.id().value(),
                "X-Outbox-Payload-Type", entry.payloadType()))
        .build();
  }

  /**
   * Returns a new builder for {@link RabbitMqOutboxPublisher}.
   *
   * @return a new builder
   */
  public static Builder builder() {
    return new Builder();
  }

  /** Builder for {@link RabbitMqOutboxPublisher}. */
  public static final class Builder {

    private Channel channel;
    private Connection connection;
    private int maxMessageSize = DEFAULT_MAX_MESSAGE_SIZE;
    private String exchange;
    private String routingKey = "";
    private Duration confirmTimeout = Duration.ofSeconds(30);
    private Duration publishBlockBudget = DEFAULT_PUBLISH_BLOCK_BUDGET;

    private Builder() {}

    /**
     * Sets the AMQP connection to publish on. {@link #build()} opens a channel of the publisher's
     * own on it, and the publisher opens a new one whenever the broker closes that channel: over a
     * missing exchange, a refused message or a missing permission. Recovery from a lost connection
     * is the client's: leave its automatic recovery on. Without it, a lost connection stops the
     * publisher until the application builds a new one. The publisher does not close the
     * connection. Give it a connection of its own, as RabbitMQ advises for publishers, with a
     * channel RPC timeout of about 30 seconds ({@code ConnectionFactory.setChannelRpcTimeout};
     * default 10 minutes), which bounds the wait for a new channel.
     *
     * @param connection the AMQP connection (required unless {@link #channel(Channel)} is set)
     * @return this builder
     */
    public Builder connection(Connection connection) {
      this.connection = Objects.requireNonNull(connection, "connection is required");
      return this;
    }

    /**
     * Sets the AMQP channel to use for publishing. Prefer {@link #connection(Connection)}: a
     * channel supplied here comes back after a lost connection, through the client's automatic
     * recovery, but not after the broker closed the channel itself. The channel is put into confirm
     * mode by {@link #build()}, must not be shared with other producers, and must keep confirm mode
     * and the listeners {@code build()} registers for its whole lifetime — use a channel of an
     * auto-recovering amqp-client connection, not a wrapper that replaces a closed channel with a
     * fresh one (see the class javadoc).
     *
     * @param channel the AMQP channel (required unless {@link #connection(Connection)} is set)
     * @return this builder
     */
    public Builder channel(Channel channel) {
      this.channel = Objects.requireNonNull(channel, "channel is required");
      return this;
    }

    /**
     * Sets the target exchange name.
     *
     * @param exchange the exchange name (required, not null or blank, at most 255 UTF-8 bytes)
     * @return this builder
     */
    public Builder exchange(String exchange) {
      Objects.requireNonNull(exchange, "exchange is required");
      if (exchange.isBlank()) {
        throw new IllegalArgumentException("exchange must not be blank");
      }
      if (exceedsShortString(exchange)) {
        throw new IllegalArgumentException("exchange must not be longer than 255 UTF-8 bytes");
      }
      this.exchange = exchange;
      return this;
    }

    /**
     * Sets the routing key. Defaults to empty string (suitable for fanout exchanges).
     *
     * @param routingKey the routing key (not null, at most 255 UTF-8 bytes)
     * @return this builder
     */
    public Builder routingKey(String routingKey) {
      Objects.requireNonNull(routingKey, "routingKey must not be null");
      if (exceedsShortString(routingKey)) {
        throw new IllegalArgumentException("routingKey must not be longer than 255 UTF-8 bytes");
      }
      this.routingKey = routingKey;
      return this;
    }

    /**
     * Sets how long each {@link #publish} or {@link #publishBatch} waits for the broker to confirm
     * the message(s). Defaults to 30 seconds.
     *
     * @param confirmTimeout the confirm timeout (required, positive)
     * @return this builder
     */
    public Builder confirmTimeout(Duration confirmTimeout) {
      Objects.requireNonNull(confirmTimeout, "confirmTimeout must not be null");
      if (confirmTimeout.isZero() || confirmTimeout.isNegative()) {
        throw new IllegalArgumentException("confirmTimeout must be positive");
      }
      this.confirmTimeout = confirmTimeout;
      return this;
    }

    /**
     * Sets the assumed upper bound on how long a single {@link Channel#basicPublish} may block
     * <em>before</em> the message is handed to the broker. Defaults to {@link
     * #DEFAULT_PUBLISH_BLOCK_BUDGET 30 seconds}.
     *
     * <p>This is the pre-hand-off half of {@link RabbitMqOutboxPublisher#inFlightHorizon()} (see
     * that javadoc for why it is needed and how to enforce it). It is a <b>sizing declaration</b>:
     * raising it raises the minimum claim lease {@code OutboxPoller.build()} accepts and tightens
     * the per-cycle publish deadline, so an under-sized lease fails at wiring instead of silently
     * duplicating. {@link Duration#ZERO} opts out — legitimate only when the write provably cannot
     * block (NIO mode with a {@code writeEnqueuingTimeoutInMs} that turns the block into a thrown,
     * {@link FailureKind#TRANSPORT}-classified exception).
     *
     * @param publishBlockBudget the pre-hand-off block budget (required, not null, not negative;
     *     zero opts out)
     * @return this builder
     */
    public Builder publishBlockBudget(Duration publishBlockBudget) {
      Objects.requireNonNull(publishBlockBudget, "publishBlockBudget must not be null");
      if (publishBlockBudget.isNegative()) {
        throw new IllegalArgumentException("publishBlockBudget must not be negative");
      }
      this.publishBlockBudget = publishBlockBudget;
      return this;
    }

    /**
     * Sets the largest payload to publish, in UTF-8 bytes. Defaults to {@link
     * #DEFAULT_MAX_MESSAGE_SIZE 16 MiB}, the default of {@code max_message_size} in RabbitMQ 4;
     * 3.13 and earlier take 128 MiB. A larger entry fails alone with {@link
     * UnpublishableEntryException}, which counts toward {@code FAILED}; sent to the broker it would
     * close the channel and take the entries around it down with it. Set it to the broker's value
     * when that one is configured.
     *
     * @param maxMessageSize the limit in bytes (positive)
     * @return this builder
     */
    public Builder maxMessageSize(int maxMessageSize) {
      if (maxMessageSize <= 0) {
        throw new IllegalArgumentException("maxMessageSize must be positive");
      }
      this.maxMessageSize = maxMessageSize;
      return this;
    }

    /**
     * Builds the {@link RabbitMqOutboxPublisher}, opens its channel when it was given a connection,
     * puts the channel into confirm mode via {@link Channel#confirmSelect()}, registers a {@link
     * ConfirmListener} that drives the per-batch async confirm tracking, and registers a {@link
     * ReturnListener} so an unroutable {@code mandatory} message is recorded and retried instead of
     * being silently marked delivered.
     *
     * @return a new {@link RabbitMqOutboxPublisher}
     * @throws IOException if opening the channel or enabling publisher confirms on it fails
     * @throws NullPointerException if neither {@link #connection(Connection)} nor {@link
     *     #channel(Channel)} is set, or no exchange
     * @throws IllegalStateException if both a connection and a channel are set, or if the channel
     *     still reports publish sequence number 0 after {@code confirmSelect()} — it is not in
     *     confirm mode, so no publish could be confirmed
     */
    public RabbitMqOutboxPublisher build() throws IOException {
      if (channel != null && connection != null) {
        throw new IllegalStateException("set either connection or channel, not both");
      }
      if (channel == null) {
        Objects.requireNonNull(connection, "connection or channel is required");
      }
      Objects.requireNonNull(exchange, "exchange is required");
      var publisher = new RabbitMqOutboxPublisher(this);
      publisher.use(channel != null ? channel : openChannel(connection));
      return publisher;
    }
  }

  /**
   * Called by the {@link ReturnListener} on the connection's I/O thread when the broker returns an
   * unroutable {@code mandatory} message. Records the entry id so the publishing path treats it as
   * a delivery failure (retried) rather than the delivered confirm that the broker still issues.
   *
   * @param on the channel that returned it
   * @param properties the returned message's AMQP properties, carrying the entry id in {@code
   *     messageId} (with the {@code X-Outbox-Entry-Id} header as a fallback)
   */
  private static void handleReturn(ConfirmedChannel on, AMQP.BasicProperties properties) {
    OutboxEntryId id = resolveEntryId(properties);
    if (id != null) {
      on.returned.add(id);
    }
  }

  /**
   * Resolves the {@link OutboxEntryId} of a returned message from its AMQP properties: {@code
   * messageId} first (set by {@link #buildProperties}), then the {@code X-Outbox-Entry-Id} header
   * as a fallback. Returns {@code null} if neither is present or usable, so a malformed return is
   * ignored rather than crashing the connection's return-dispatch thread.
   */
  private static OutboxEntryId resolveEntryId(AMQP.BasicProperties properties) {
    if (properties == null) {
      return null;
    }
    String candidate = properties.getMessageId();
    if (candidate == null || candidate.isBlank()) {
      Map<String, Object> headers = properties.getHeaders();
      Object headerValue = headers == null ? null : headers.get("X-Outbox-Entry-Id");
      candidate = headerValue == null ? null : headerValue.toString();
    }
    if (candidate == null || candidate.isBlank()) {
      return null;
    }
    return OutboxEntryId.of(candidate);
  }

  /**
   * Called by the {@link ConfirmListener} on the connection's I/O thread when the broker acks or
   * nacks one or more messages.
   *
   * @param on the channel the confirm arrived on
   * @param deliveryTag the highest sequence number being confirmed
   * @param multiple if {@code true}, all sequence numbers up to and including {@code deliveryTag}
   *     are confirmed
   * @param ack {@code true} for ack, {@code false} for nack
   */
  private static void settleConfirms(
      ConfirmedChannel on, long deliveryTag, boolean multiple, boolean ack) {
    ConcurrentNavigableMap<Long, OutboxEntryId> outstanding = on.outstanding;
    Batch batch = on.currentBatch;
    if (batch == null) {
      // No batch has ever been active — a confirm arrived before the first publish on this
      // publisher (both SPI paths settle through the batch machinery). Drop the bookkeeping.
      outstanding.headMap(deliveryTag, true).clear();
      return;
    }

    // Settle by ATOMIC CLAIM: only the thread that removes an entry from `outstanding` settles
    // it, and nothing is removed unconditionally. A get-then-remove-later (or iterate-then-
    // clear) would let this thread consume an entry that another path registered or already
    // claimed in between — removing it without settling it, i.e. a dropped confirm.
    if (multiple) {
      for (Map.Entry<Long, OutboxEntryId> e : outstanding.headMap(deliveryTag, true).entrySet()) {
        if (outstanding.remove(e.getKey(), e.getValue())) {
          settle(batch, e.getValue(), ack);
        }
      }
    } else {
      OutboxEntryId id = outstanding.remove(deliveryTag);
      if (id != null) {
        settle(batch, id, ack);
      }
    }
  }

  /** Settles on the channel in use. Package-private for testing. */
  void settleConfirms(long deliveryTag, boolean multiple, boolean ack) {
    settleConfirms(current, deliveryTag, multiple, ack);
  }

  /** Records a return on the channel in use. Package-private for testing. */
  void handleReturn(AMQP.BasicProperties properties) {
    handleReturn(current, properties);
  }

  /** Records one claimed confirm against the batch's accounting and latch. */
  private static void settle(Batch batch, OutboxEntryId id, boolean ack) {
    if (!batch.ids.contains(id)) {
      // Leftover seqNo from an earlier batch — its late confirm must not touch this latch.
      return;
    }
    // Set.add returns false when the id already settled (a retried entry can settle via both
    // its stale and its fresh seqNo): count the latch down at most once per entry, and never
    // let a late ack overturn an already-recorded nack (or vice versa).
    boolean firstSettlement =
        ack
            ? !batch.nacked.contains(id) && batch.acked.add(id)
            : !batch.acked.contains(id) && batch.nacked.add(id);
    if (firstSettlement) {
      batch.latch.countDown();
    }
  }
}
