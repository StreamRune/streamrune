package org.streamrune.test;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.EventTypeRegistry;
import org.streamrune.core.SimpleEventTypeRegistry;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;

/** The decimal numbers of an event are the same after a fixture file as before it. */
class EventStreamFixtureDecimalsTest {

  private static final StreamId INVOICE =
      StreamId.of(AggregateType.of("invoice"), AggregateId.of("1"));

  private static final EventTypeRegistry TYPES =
      SimpleEventTypeRegistry.builder().registerEvent(InvoiceIssued.class).build();

  record InvoiceIssued(String id, BigDecimal amount) implements DomainEvent {}

  @TempDir Path dir;

  private static InMemoryEventStore recorded(String amount) {
    var store = new InMemoryEventStore(TYPES);
    var event = new InvoiceIssued("1", new BigDecimal(amount));
    store.append(
        INVOICE,
        List.of(
            new EventEnvelope(
                GlobalOffset.initial(),
                INVOICE,
                Version.initial(),
                new EventType("InvoiceIssued"),
                event,
                new EventMetadata(
                    EventId.of("event-1"),
                    CommandId.of("command-1"),
                    null,
                    CorrelationId.of("correlation-1"),
                    null,
                    null,
                    Instant.parse("2026-01-01T00:00:00Z")))),
        Version.initial());
    assertEquals(event, only(store), "the store itself keeps the amount");
    return store;
  }

  private static DomainEvent only(InMemoryEventStore store) {
    return store.load(INVOICE).events().getFirst().event();
  }

  @ParameterizedTest
  @ValueSource(strings = {"19.99", "10.50", "12345678901234567.89"})
  void anEventReplayedFromAFileEqualsTheRecordedOne(String amount) throws Exception {
    Path file = dir.resolve("invoice.json");
    EventStreamFixtures.write(recorded(amount), file);

    var replayed = new InMemoryEventStore(TYPES);
    EventStreamFixtures.appendTo(replayed, EventStreamFixtures.read(file));

    assertEquals(new InvoiceIssued("1", new BigDecimal(amount)), only(replayed));
  }

  @ParameterizedTest
  @ValueSource(strings = {"19.99", "10.50", "12345678901234567.89"})
  void aReplayedStreamIsWrittenAsTheSameFile(String amount) throws Exception {
    Path file = dir.resolve("invoice.json");
    Path again = dir.resolve("again.json");
    EventStreamFixtures.write(recorded(amount), file);

    var replayed = new InMemoryEventStore(TYPES);
    EventStreamFixtures.appendTo(replayed, EventStreamFixtures.read(file));
    EventStreamFixtures.write(replayed, again);

    assertEquals(Files.readString(file), Files.readString(again));
  }
}
